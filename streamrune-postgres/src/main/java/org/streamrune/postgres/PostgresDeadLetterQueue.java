package org.streamrune.postgres;

import static org.streamrune.runtime.jdbc.StoreArguments.requireArgument;
import static org.streamrune.runtime.jdbc.StoreArguments.requirePositiveLimit;

import java.sql.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StopSignal;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.TraceId;
import org.streamrune.core.types.UserId;
import org.streamrune.runtime.jdbc.Connections;
import org.streamrune.runtime.jdbc.RetentionBatches;
import org.streamrune.runtime.jdbc.StorableJson;
import org.streamrune.runtime.jdbc.StoredValues;
import org.streamrune.runtime.jdbc.StreamKeys;

/**
 * PostgreSQL-backed {@link DeadLetterQueue}. Stores failed commands in a {@code dead_letter_queue}
 * table for later inspection, replay, or manual resolution.
 *
 * <p>Schema — created by the framework's baseline Flyway migration ({@code
 * V001__streamrune_baseline.sql}); this class never creates it:
 *
 * <pre>
 * CREATE TABLE dead_letter_queue (
 *     command_id       VARCHAR(255) PRIMARY KEY,
 *     command_type     VARCHAR(255) NOT NULL,
 *     payload          JSONB       NOT NULL,
 *     aggregate_type   VARCHAR(32),
 *     aggregate_id     VARCHAR(255),
 *     error_type       TEXT        NOT NULL,
 *     error_message    TEXT,
 *     attempts         INT         NOT NULL,
 *     first_attempt_at TIMESTAMPTZ NOT NULL,
 *     published_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 *     dlq_attempts     INT         NOT NULL DEFAULT 0,
 *     last_attempt_at  TIMESTAMPTZ,
 *     correlation_id   TEXT,
 *     user_id          TEXT,
 *     trace_id         TEXT,
 *     idempotency_key  VARCHAR(512),
 *     CONSTRAINT dead_letter_queue_stream_both_or_neither
 *         CHECK ((aggregate_type IS NULL) = (aggregate_id IS NULL)),
 *     CONSTRAINT dead_letter_queue_aggregate_type_syntax
 *         CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$')
 * );
 * CREATE INDEX idx_dlq_published_at ON dead_letter_queue (published_at DESC);
 * CREATE UNIQUE INDEX idx_dlq_idempotency_key
 *     ON dead_letter_queue (idempotency_key, command_type, aggregate_type, aggregate_id)
 *     NULLS NOT DISTINCT
 *     WHERE idempotency_key IS NOT NULL;
 * </pre>
 *
 * <p>The {@code correlation_id}/{@code user_id}/{@code trace_id} columns persist the originating
 * request context so {@link DeadLetterQueue.DeadLetterEntry} can rebind it on replay (events keep
 * their correlation, fail-closed authorization re-evaluates as the original user). All three are
 * nullable: commands that ran with no context bound store null and replay unbound.
 *
 * <p>The {@code idempotency_key} column (nullable) persists the caller-supplied {@code
 * IdempotencyKey} the command originally ran under, so the retry runner replays under the ORIGINAL
 * key rather than a synthetic {@code dlq-replay:<commandId>} key — reconciling a cross-instance
 * duplicate replay AND the client's at-least-once redelivery against the same command inbox row
 * (events produced exactly once). Commands that ran unkeyed store null and are replayed under the
 * synthetic key. {@link #findByIdempotencyKey(IdempotencyKey)} reads the entries stored under a key
 * through the unique partial index whose leading column it is.
 *
 * <p><b>One entry per command under a key.</b> That index is unique over the key, the command type
 * and the stream, and {@link #publish} inserts with {@code ON CONFLICT DO NOTHING} on it: a keyed
 * request for a command the table already holds under the key stores nothing, also when two
 * replicas publish it at the same moment. The caller finds the entry that holds the command with
 * {@link #findByIdempotencyKey}. A duplicate {@code command_id} is still refused by the primary
 * key.
 */
public final class PostgresDeadLetterQueue implements DeadLetterQueue {

  private static final Logger log = LoggerFactory.getLogger(PostgresDeadLetterQueue.class);

  private static final String COMMAND_ID_ARGUMENT = "commandId";

  private static final String INSERT =
      "INSERT INTO dead_letter_queue "
          + "(command_id, command_type, payload, aggregate_type, aggregate_id, "
          + "error_type, error_message, attempts, first_attempt_at, published_at, "
          + "correlation_id, user_id, trace_id, idempotency_key) "
          + "VALUES (?, ?, ?::jsonb, ?, ?, ?, ?, ?, ?, NOW(), ?, ?, ?, ?) "
          // The arbiter is the unique partial index idx_dlq_idempotency_key only: a keyed request
          // for a command already stored under the key inserts nothing, while a duplicate
          // command_id still fails on the primary key.
          + "ON CONFLICT (idempotency_key, command_type, aggregate_type, aggregate_id) "
          + "WHERE idempotency_key IS NOT NULL DO NOTHING";

  private static final String SELECT =
      "SELECT command_id, command_type, payload, aggregate_type, aggregate_id, "
          + "error_type, error_message, attempts, first_attempt_at, published_at, "
          + "dlq_attempts, last_attempt_at, correlation_id, user_id, trace_id, idempotency_key "
          + "FROM dead_letter_queue ORDER BY published_at DESC LIMIT ?";

  // command_id is the table's PRIMARY KEY, so this is an indexed point lookup — unlike the
  // DeadLetterQueue.find(CommandId) default, which scans read(Integer.MAX_VALUE) and would
  // materialize the entire DLQ (every payload included) into heap to find one row.
  private static final String SELECT_BY_ID =
      "SELECT command_id, command_type, payload, aggregate_type, aggregate_id, "
          + "error_type, error_message, attempts, first_attempt_at, published_at, "
          + "dlq_attempts, last_attempt_at, correlation_id, user_id, trace_id, idempotency_key "
          + "FROM dead_letter_queue WHERE command_id = ?";

  // Served by the unique partial index idx_dlq_idempotency_key (the key is its leading column): a
  // point lookup on the failure path of every keyed command the bus dead-letters.
  private static final String SELECT_BY_IDEMPOTENCY_KEY =
      "SELECT command_id, command_type, payload, aggregate_type, aggregate_id, "
          + "error_type, error_message, attempts, first_attempt_at, published_at, "
          + "dlq_attempts, last_attempt_at, correlation_id, user_id, trace_id, idempotency_key "
          + "FROM dead_letter_queue WHERE idempotency_key = ? ORDER BY published_at ASC";

  private static final String DELETE = "DELETE FROM dead_letter_queue WHERE command_id = ?";

  private static final String UPDATE_ATTEMPTS =
      "UPDATE dead_letter_queue SET dlq_attempts = ?, last_attempt_at = ? "
          + "WHERE command_id = ?";

  // FOR UPDATE SKIP LOCKED: two retry schedulers polling at the same moment do not pick up
  // the same rows (the second poller skips rows the first one has row-locked).
  //
  // ORDER BY the least-recently-active timestamp — COALESCE(last_attempt_at,
  // published_at) — ascending, NOT published_at. Due-ness (per-attempt exponential backoff) is
  // evaluated by DeadLetterRetryRunner in Java against these DB-stamped timestamps, and the runner
  // over-fetches this page. Ordering by last activity puts the entries most likely to be past their
  // backoff (least recently touched) first, so a recently-retried, still-backing-off entry cannot
  // sit at the head of the page and starve genuinely-due entries behind it. Never-attempted entries
  // (last_attempt_at IS NULL) fall back to published_at, preserving oldest-first among fresh
  // entries.
  private static final String COUNT_AWAITING_OPERATOR =
      "SELECT COUNT(*) FROM dead_letter_queue WHERE dlq_attempts < ? "
          + "AND ((? AND idempotency_key IS NULL) "
          + "OR (idempotency_key IS NOT NULL AND first_attempt_at < ?))";

  private static final String SELECT_RETRYABLE =
      "SELECT command_id, command_type, payload, aggregate_type, aggregate_id, "
          + "error_type, error_message, attempts, first_attempt_at, published_at, "
          + "dlq_attempts, last_attempt_at, correlation_id, user_id, trace_id, idempotency_key "
          + "FROM dead_letter_queue WHERE dlq_attempts < ? "
          + "AND (? OR idempotency_key IS NOT NULL) "
          + "AND (idempotency_key IS NULL OR CAST(? AS TIMESTAMPTZ) IS NULL "
          + "OR first_attempt_at >= CAST(? AS TIMESTAMPTZ)) "
          + "ORDER BY COALESCE(last_attempt_at, published_at) ASC LIMIT ? "
          + "FOR UPDATE SKIP LOCKED";

  // Batched ctid-based delete, mirroring PostgresSagaDeadLetterStore.deleteOlderThan /
  // PostgresCommandInbox.deleteProcessedBefore: repeatedly deletes up to DELETE_BATCH_SIZE
  // strictly-older rows until a chunk deletes nothing (see deleteOlderThan for why not "until a
  // chunk deletes fewer than DELETE_BATCH_SIZE").
  private static final String DELETE_OLDER_THAN =
      "DELETE FROM dead_letter_queue WHERE ctid IN ("
          + "SELECT ctid FROM dead_letter_queue WHERE published_at < ? "
          + "ORDER BY published_at ASC LIMIT ?)";

  private static final int DELETE_BATCH_SIZE = 1000;

  /**
   * The rows one retention batch deletes: {@link #DELETE_BATCH_SIZE}, lowered only by tests that
   * run a purge over several batches without seeding thousands of rows.
   */
  private volatile int retentionBatchSize = DELETE_BATCH_SIZE;

  private final DataSource dataSource;

  /**
   * Creates a queue over {@code dataSource}. The command payload arrives already serialized in
   * {@link DeadLetterPublishRequest#commandPayload()} and is stored as given, so the queue needs no
   * {@code ObjectMapper}.
   *
   * @param dataSource the data source of the queue
   * @throws IllegalArgumentException if {@code dataSource} is {@code null}
   */
  public PostgresDeadLetterQueue(DataSource dataSource) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    this.dataSource = dataSource;
  }

  @Override
  public void publish(DeadLetterPublishRequest request) {
    requireArgument(request, "request");
    String refusal = StorableJson.jsonbRefusal(request.commandPayload());
    if (refusal != null) {
      throw new UnstorableValueException(
          "Failed to publish to dead letter queue: "
              + LogSanitizer.sanitizeForLog(request.commandId().value())
              + ": "
              + refusal);
    }
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "dead letter publish",
          conn -> {
            try (PreparedStatement ps = conn.prepareStatement(INSERT)) {
              ps.setString(1, request.commandId().value());
              ps.setString(2, request.commandType());
              ps.setString(3, request.commandPayload());
              StreamKeys.bind(ps, 4, request.streamId());
              ps.setString(6, request.errorType());
              ps.setString(7, request.errorMessage());
              ps.setInt(8, request.attempts());
              ps.setTimestamp(9, Timestamp.from(request.timestamp()));
              ps.setString(
                  10, request.correlationId() != null ? request.correlationId().value() : null);
              ps.setString(11, request.userId() != null ? request.userId().value() : null);
              ps.setString(12, request.traceId() != null ? request.traceId().value() : null);
              ps.setString(
                  13, request.idempotencyKey() != null ? request.idempotencyKey().value() : null);
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to publish to dead letter queue: "
              + LogSanitizer.sanitizeForLog(request.commandId().value()),
          e);
    }
  }

  @Override
  public List<DeadLetterEntry> read(int limit) {
    requirePositiveLimit(limit);
    List<DeadLetterEntry> results = new ArrayList<>();
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT)) {
      ps.setInt(1, limit);
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          results.add(readEntry(rs));
        }
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read from dead letter queue", e);
    }
    return results;
  }

  /**
   * Indexed point lookup by {@code command_id} (the table's primary key) — overrides the {@link
   * DeadLetterQueue#find(CommandId)} default, which scans {@code read(Integer.MAX_VALUE)} and would
   * otherwise materialize the entire DLQ (every payload included) into heap just to find one row.
   */
  @Override
  public Optional<DeadLetterEntry> find(CommandId commandId) {
    requireArgument(commandId, COMMAND_ID_ARGUMENT);
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT_BY_ID)) {
      ps.setString(1, commandId.value());
      try (var rs = ps.executeQuery()) {
        return rs.next() ? Optional.of(readEntry(rs)) : Optional.empty();
      }
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to find dead letter queue entry: "
              + LogSanitizer.sanitizeForLog(commandId.value()),
          e);
    }
  }

  /**
   * The entries stored under {@code key}, oldest first, read through the partial index on {@code
   * idempotency_key}.
   */
  @Override
  public List<DeadLetterEntry> findByIdempotencyKey(IdempotencyKey key) {
    requireArgument(key, "key");
    List<DeadLetterEntry> results = new ArrayList<>();
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT_BY_IDEMPOTENCY_KEY)) {
      ps.setString(1, key.value());
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          results.add(readEntry(rs));
        }
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to find dead letter queue entries by key", e);
    }
    return results;
  }

  @Override
  public void discard(CommandId commandId) {
    requireArgument(commandId, COMMAND_ID_ARGUMENT);
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "dead letter discard",
          conn -> {
            try (PreparedStatement ps = conn.prepareStatement(DELETE)) {
              ps.setString(1, commandId.value());
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to discard from dead letter queue: "
              + LogSanitizer.sanitizeForLog(commandId.value()),
          e);
    }
  }

  @Override
  public void updateAttempts(CommandId commandId, int dlqAttempts, Instant lastAttemptAt) {
    requireArgument(commandId, COMMAND_ID_ARGUMENT);
    requireArgument(lastAttemptAt, "lastAttemptAt");
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "dead letter attempts update",
          conn -> {
            try (PreparedStatement ps = conn.prepareStatement(UPDATE_ATTEMPTS)) {
              ps.setInt(1, dlqAttempts);
              ps.setTimestamp(2, Timestamp.from(lastAttemptAt));
              ps.setString(3, commandId.value());
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to update DLQ attempts: " + LogSanitizer.sanitizeForLog(commandId.value()), e);
    }
  }

  @Override
  public List<DeadLetterEntry> readRetryable(
      int maxRetries, int limit, boolean includeUnkeyed, Instant keyedFirstAttemptAtOrAfter) {
    requirePositiveLimit(limit);
    List<DeadLetterEntry> results = new ArrayList<>();
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT_RETRYABLE)) {
      Timestamp cutoff =
          keyedFirstAttemptAtOrAfter == null ? null : Timestamp.from(keyedFirstAttemptAtOrAfter);
      ps.setInt(1, maxRetries);
      ps.setBoolean(2, includeUnkeyed);
      ps.setTimestamp(3, cutoff);
      ps.setTimestamp(4, cutoff);
      ps.setInt(5, limit);
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          results.add(readEntry(rs));
        }
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read retryable DLQ entries", e);
    }
    return results;
  }

  @Override
  public long countPending() {
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement("SELECT COUNT(*) FROM dead_letter_queue");
        var rs = ps.executeQuery()) {
      return rs.next() ? rs.getLong(1) : 0L;
    } catch (SQLException e) {
      throw new EventStoreException("Failed to count dead letter queue entries", e);
    }
  }

  /** The distinct stored command types, read from {@code dead_letter_queue}. */
  @Override
  public Set<String> storedCommandTypes() {
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement("SELECT DISTINCT command_type FROM dead_letter_queue");
        var rs = ps.executeQuery()) {
      Set<String> types = new HashSet<>();
      while (rs.next()) {
        types.add(rs.getString(1));
      }
      return types;
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read the stored dead letter command types", e);
    }
  }

  @Override
  public long countAwaitingOperator(
      int maxRetries, boolean countUnkeyed, Instant keyedFirstAttemptBefore) {
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(COUNT_AWAITING_OPERATOR)) {
      ps.setInt(1, maxRetries);
      ps.setBoolean(2, countUnkeyed);
      // NULL makes the keyed comparison false: no keyed entry counts.
      ps.setTimestamp(
          3, keyedFirstAttemptBefore == null ? null : Timestamp.from(keyedFirstAttemptBefore));
      try (var rs = ps.executeQuery()) {
        return rs.next() ? rs.getLong(1) : 0L;
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to count dead letter entries awaiting an operator", e);
    }
  }

  @Override
  public int deleteOlderThan(Instant cutoff, StopSignal stop) {
    if (cutoff == null) {
      throw new IllegalArgumentException("cutoff is required");
    }
    // The loop runs while ANY row was deleted, not only on a full DELETE_BATCH_SIZE chunk. The
    // outer DELETE matches by ctid, so a candidate the retry runner's updateAttempts rewrites
    // inside the DELETE window has moved to a new ctid and EvalPlanQual skips it, as it skips one a
    // concurrent discard or a second instance's sweeper removed. The chunk then deletes fewer than
    // LIMIT although aged rows remain — the runner works the least-recently-active entries, the
    // very rows this sweep selects first. The loop terminates: published_at is stamped NOW() at
    // publish, so no new row is older than the past cutoff, and each non-empty chunk strictly
    // shrinks that finite set. Each chunk commits on its own, so a stop between chunks leaves whole
    // chunks deleted.
    try {
      return RetentionBatches.deleteUntilDrainedOrStopped(
          stop,
          () ->
              PostgresTransactions.onBorrowed(
                  dataSource,
                  log,
                  "dead letter retention",
                  conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(DELETE_OLDER_THAN)) {
                      ps.setTimestamp(1, Timestamp.from(cutoff));
                      ps.setInt(2, retentionBatchSize);
                      return ps.executeUpdate();
                    }
                  }));
    } catch (SQLException e) {
      throw new EventStoreException("Failed to delete old dead letter queue entries", e);
    }
  }

  /** The entry of the current row; a stored value the types refuse is a store failure. */
  private DeadLetterEntry readEntry(ResultSet rs) throws SQLException {
    return StoredValues.decode(
        "Failed to decode a dead letter queue row", () -> decodedReadEntry(rs));
  }

  private DeadLetterEntry decodedReadEntry(ResultSet rs) throws SQLException {
    Instant firstAttemptAt = rs.getTimestamp("first_attempt_at").toInstant();
    Instant publishedAt = rs.getTimestamp("published_at").toInstant();
    int dlqAttempts = rs.getInt("dlq_attempts");
    Timestamp lastAttemptTs = rs.getTimestamp("last_attempt_at");
    Instant lastAttemptAt = lastAttemptTs != null ? lastAttemptTs.toInstant() : null;
    String correlationIdStr = rs.getString("correlation_id");
    String userIdStr = rs.getString("user_id");
    String traceIdStr = rs.getString("trace_id");
    String idempotencyKeyStr = rs.getString("idempotency_key");

    return new DeadLetterEntry(
        CommandId.of(rs.getString("command_id")),
        rs.getString("command_type"),
        rs.getString("payload"),
        // The decode door — the lenient constructors, never the ingress factories: a stored
        // stream carrying a control character must still read back, or this row would throw
        // inside every read page that reached it.
        StreamKeys.read(rs),
        rs.getString("error_type"),
        rs.getString("error_message"),
        rs.getInt("attempts"),
        firstAttemptAt,
        publishedAt,
        dlqAttempts,
        lastAttemptAt,
        correlationIdStr != null ? CorrelationId.of(correlationIdStr) : null,
        userIdStr != null ? UserId.of(userIdStr) : null,
        traceIdStr != null ? TraceId.of(traceIdStr) : null,
        // The DECODE door (the canonical constructor), never IdempotencyKey.of — the ingress
        // factory refuses control characters, and a stored key that carries one must read back
        // verbatim instead of throwing inside every page that reaches this row.
        idempotencyKeyStr != null ? new IdempotencyKey(idempotencyKeyStr) : null);
  }

  /** Lowers the rows one retention batch deletes; for tests. */
  void retentionBatchSize(int rows) {
    if (rows <= 0) {
      throw new IllegalArgumentException("rows must be positive");
    }
    this.retentionBatchSize = rows;
  }
}
