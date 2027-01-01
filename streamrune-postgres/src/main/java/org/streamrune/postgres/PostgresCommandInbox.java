package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StopSignal;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.Connections;
import org.streamrune.runtime.jdbc.RetentionBatches;
import org.streamrune.runtime.jdbc.StoredValues;
import org.streamrune.runtime.jdbc.StreamKeys;

/**
 * PostgreSQL {@link CommandInbox}. {@link PostgresEventStore#appendWithKey} claims the key inside
 * the append transaction ({@link AppendFlight}); this class reads and prunes the rows.
 *
 * <p>A row stores no offsets. It names its stream, the final version and how many events the
 * command appended, and {@link #find} reads the offsets of those versions from {@code
 * event_stream}. Row and events commit together and events are never removed or renumbered, so the
 * offsets found are the ones the append assigned.
 */
public final class PostgresCommandInbox implements CommandInbox {

  private static final Logger log = LoggerFactory.getLogger(PostgresCommandInbox.class);

  // One statement, so the claim and the offsets of its events are read from one snapshot.
  private static final String FIND =
      "SELECT i.command_type, i.aggregate_type, i.aggregate_id, i.final_version, i.event_count,"
          + " i.processed_at,"
          + " ARRAY(SELECT e.global_offset FROM event_stream e"
          + " WHERE e.aggregate_type = i.aggregate_type AND e.aggregate_id = i.aggregate_id"
          + " AND e.version > i.final_version - i.event_count AND e.version <= i.final_version"
          + " ORDER BY e.version) AS global_offsets"
          + " FROM command_inbox i WHERE i.idempotency_key = ?";
  private static final String DELETE_BATCH =
      "DELETE FROM command_inbox WHERE idempotency_key IN ("
          + "  SELECT idempotency_key FROM command_inbox WHERE processed_at < ? "
          + "  ORDER BY processed_at LIMIT ?)";

  /** Rows deleted per chunk by {@link #deleteProcessedBefore}. */
  private static final int DELETE_BATCH_SIZE = 1000;

  /**
   * The rows one retention batch deletes: {@link #DELETE_BATCH_SIZE}, lowered only by tests that
   * run a purge over several batches without seeding thousands of rows.
   */
  private volatile int retentionBatchSize = DELETE_BATCH_SIZE;

  private final DataSource dataSource;

  /**
   * Creates an inbox on the data source.
   *
   * @param dataSource the data source of the inbox
   * @throws IllegalArgumentException if {@code dataSource} is {@code null}
   */
  public PostgresCommandInbox(DataSource dataSource) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    this.dataSource = dataSource;
  }

  /** The data source this store reads through, for {@link CompanionStores}. */
  DataSource dataSource() {
    return dataSource;
  }

  /**
   * {@inheritDoc}
   *
   * @throws EventStoreException if the read fails, or if {@code event_stream} does not hold the
   *     events the row stands for (as when the inbox was restored to a later point than the events)
   */
  @Override
  public Optional<InboxResult> find(IdempotencyKey key) {
    // The key is caller-supplied and this message is logged and persisted — sanitized.
    String failure =
        "Failed to read command inbox for key: " + LogSanitizer.sanitizeForLog(key.value());
    try (Connection conn = Connections.borrow(dataSource);
        PreparedStatement ps = conn.prepareStatement(FIND)) {
      ps.setString(1, key.value());
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next()
            ? Optional.of(StoredValues.decode(failure, () -> decoded(key, rs)))
            : Optional.empty();
      }
    } catch (java.sql.SQLException e) {
      throw new EventStoreException(failure, e);
    }
  }

  /** The result the current row records, or the refusal of a row whose events are missing. */
  private static InboxResult decoded(IdempotencyKey key, ResultSet rs) throws SQLException {
    List<GlobalOffset> offsets = new ArrayList<>();
    for (Long offset : (Long[]) rs.getArray("global_offsets").getArray()) {
      offsets.add(GlobalOffset.of(offset));
    }
    StreamId streamId = StreamKeys.read(rs);
    long finalVersion = rs.getLong("final_version");
    int eventCount = rs.getInt("event_count");
    if (offsets.size() != eventCount) {
      throw eventsMissing(key, streamId, finalVersion, eventCount, offsets.size());
    }
    return new InboxResult(
        key,
        rs.getString("command_type"),
        streamId,
        new Version(finalVersion),
        offsets,
        rs.getTimestamp("processed_at").toInstant());
  }

  /** The refusal of a row whose events its stream does not hold; every id in it is sanitized. */
  private static EventStoreException eventsMissing(
      IdempotencyKey key, StreamId streamId, long finalVersion, int eventCount, int found) {
    String recorded =
        eventCount == 1
            ? "1 event (version " + finalVersion
            : eventCount
                + " events (versions "
                + (finalVersion - eventCount + 1)
                + " to "
                + finalVersion;
    return new EventStoreException(
        "The command recorded under key '"
            + LogSanitizer.sanitizeForLog(key.value())
            + "' appended "
            + recorded
            + ") to stream '"
            + LogSanitizer.sanitizeForLog(streamId.value())
            + "', which holds "
            + found
            + " of them; restore the event store to one consistent point");
  }

  @Override
  public int deleteProcessedBefore(Instant cutoff, StopSignal stop) {
    Objects.requireNonNull(cutoff, "cutoff");
    // The loop runs while ANY row was deleted, not only on a full DELETE_BATCH_SIZE chunk. A chunk
    // deletes fewer than LIMIT although older aged rows remain whenever a concurrent writer removes
    // one of its snapshot candidates inside the DELETE window — EvalPlanQual skips the gone row —
    // and every instance runs its own retention sweeper with no cluster lock, so a second sweeper
    // is the ordinary source. The loop terminates: processed_at is stamped NOW() at claim, so no
    // new row is older than the past cutoff, and each non-empty chunk strictly shrinks that finite
    // set. Each chunk commits on its own, so a stop between chunks leaves whole chunks deleted.
    try {
      return RetentionBatches.deleteUntilDrainedOrStopped(
          stop,
          () ->
              PostgresTransactions.onBorrowed(
                  dataSource,
                  log,
                  "command inbox retention",
                  conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(DELETE_BATCH)) {
                      ps.setObject(1, Timestamp.from(cutoff));
                      ps.setInt(2, retentionBatchSize);
                      return ps.executeUpdate();
                    }
                  }));
    } catch (java.sql.SQLException e) {
      throw new EventStoreException("Failed to prune command inbox", e);
    }
  }

  /** Lowers the rows one retention batch deletes; for tests. */
  void retentionBatchSize(int rows) {
    if (rows <= 0) {
      throw new IllegalArgumentException("rows must be positive");
    }
    this.retentionBatchSize = rows;
  }
}
