package org.streamrune.sqlite;

import static org.streamrune.runtime.jdbc.StoreArguments.requireArgument;
import static org.streamrune.runtime.jdbc.StoreArguments.requirePositiveLimit;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Clock;
import java.time.Instant;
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
import org.streamrune.runtime.jdbc.RetentionBatches;
import org.streamrune.runtime.jdbc.StorableJson;
import org.streamrune.runtime.jdbc.StoredValues;
import org.streamrune.runtime.jdbc.StreamKeys;

/**
 * The SQLite {@link DeadLetterQueue}: failed commands in the {@code dead_letter_queue} table of a
 * {@link SqliteDatabase}, with the semantics of {@code PostgresDeadLetterQueue}. The table belongs
 * to the event-store baseline, which {@link SqliteEventStoreFactory} migrates.
 *
 * <p><b>One entry per command under a key.</b> The baseline's unique partial index {@code
 * idx_dlq_idempotency_key} covers the key, the command type and the stream (through {@code
 * ifnull(..., '')}, since SQLite has no {@code NULLS NOT DISTINCT}), and {@link #publish} inserts
 * with {@code ON CONFLICT} naming exactly that index and {@code DO NOTHING}: a keyed request for a
 * command the table already holds under the key stores nothing and returns normally, also when it
 * carries the stored entry's own {@code commandId}, and also when two publishes race, since every
 * write holds SQLite's database-wide write lock from its {@code BEGIN IMMEDIATE} to its commit. Any
 * other duplicate {@code commandId} still fails on the primary key, with an {@link
 * EventStoreException}, and leaves the stored entry unchanged.
 *
 * <p><b>One clock.</b> {@code published_at} is the application {@link Clock}'s instant, in epoch
 * microseconds, read inside the publish's write transaction once the write lock is granted (on
 * Postgres the database's {@code NOW()} stamps it). Every other timestamp, and every bound of
 * {@link #readRetryable}, {@link #countAwaitingOperator} and {@link #deleteOlderThan}, is the
 * caller's. The two clocks need not agree: when this queue's clock runs behind the clock the
 * retention cutoff is taken from, a publish can stamp a row older than a cutoff already passed to
 * {@link #deleteOlderThan}, and that sweep may delete it too. It deletes only rows older than its
 * cutoff, as promised; on Postgres a cutoff later than the database's {@code NOW()} does the same.
 *
 * <p><b>Durable on return.</b> Every write, single statements included, runs as {@code BEGIN
 * IMMEDIATE} … {@code COMMIT} through the one SQLite write helper, so it is committed when it
 * returns. A connection on which the application left a transaction open is refused rather than
 * joined (its {@code BEGIN IMMEDIATE} fails), and a connection handed out in manual-commit mode is
 * refused with an {@link IllegalStateException} before anything is written, as every SQLite store
 * refuses it. A write waits for the write lock at most the connection's {@code busy_timeout} and
 * then fails with a {@link org.streamrune.core.StoreBusyException} naming {@code busy_timeout},
 * having written nothing. Reads run in autocommit and never wait for a writer.
 *
 * <p><b>No row locks.</b> {@link #readRetryable} is a plain read: on Postgres its {@code FOR UPDATE
 * SKIP LOCKED} locks last only for that one autocommitted statement and claim nothing, and SQLite
 * has no row locks; two runners that read the same entry replay it under its original key, which
 * the command inbox deduplicates, as on Postgres.
 *
 * <p><b>Retention.</b> {@link #deleteOlderThan} deletes in batches of {@value #DELETE_BATCH_SIZE}
 * rows, oldest first, each its own write transaction, until a batch deletes nothing or the caller's
 * stop signal asks to stop.
 *
 * <p><b>Failures.</b> A storage failure (a lost connection, the write lock not granted in time, a
 * constraint) is an {@link EventStoreException}. A {@code null} argument the interface requires,
 * and a non-positive {@code limit}, are refused with {@link IllegalArgumentException} before any
 * I/O. So is a payload PostgreSQL's {@code jsonb} refuses (text that is not JSON, U+0000, a number
 * {@code numeric} cannot hold, half of a surrogate pair as an escape), with {@link
 * UnstorableValueException}; the command bus checks the payload first and records a metadata-only
 * entry in its place.
 */
public final class SqliteDeadLetterQueue implements DeadLetterQueue {

  private static final Logger log = LoggerFactory.getLogger(SqliteDeadLetterQueue.class);

  private static final String COMMAND_ID_ARGUMENT = "commandId";

  private static final String COLUMNS =
      "command_id, command_type, payload, aggregate_type, aggregate_id, "
          + "error_type, error_message, attempts, first_attempt_at, published_at, "
          + "dlq_attempts, last_attempt_at, correlation_id, user_id, trace_id, idempotency_key";

  // The conflict target is the unique partial index idx_dlq_idempotency_key, named exactly: a keyed
  // request for a command already stored under the key inserts nothing, while any other duplicate
  // command_id still fails on the primary key. A target-less ON CONFLICT DO NOTHING would also
  // swallow that duplicate.
  private static final String INSERT =
      "INSERT INTO dead_letter_queue "
          + "(command_id, command_type, payload, aggregate_type, aggregate_id, "
          + "error_type, error_message, attempts, first_attempt_at, published_at, "
          + "correlation_id, user_id, trace_id, idempotency_key) "
          + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT (idempotency_key, command_type, ifnull(aggregate_type, ''), "
          + "ifnull(aggregate_id, '')) WHERE idempotency_key IS NOT NULL DO NOTHING";

  private static final String SELECT =
      "SELECT " + COLUMNS + " FROM dead_letter_queue ORDER BY published_at DESC LIMIT ?";

  // command_id is the primary key: an indexed point lookup.
  private static final String SELECT_BY_ID =
      "SELECT " + COLUMNS + " FROM dead_letter_queue WHERE command_id = ?";

  // "idempotency_key = ?" implies the partial index's "idempotency_key IS NOT NULL", so the planner
  // reads idx_dlq_idempotency_key, whose leading column the key is.
  private static final String SELECT_BY_IDEMPOTENCY_KEY =
      "SELECT "
          + COLUMNS
          + " FROM dead_letter_queue WHERE idempotency_key = ? ORDER BY published_at ASC";

  private static final String DELETE = "DELETE FROM dead_letter_queue WHERE command_id = ?";

  private static final String UPDATE_ATTEMPTS =
      "UPDATE dead_letter_queue SET dlq_attempts = ?, last_attempt_at = ? WHERE command_id = ?";

  // A NULL bound makes the keyed comparison NULL, so no keyed entry counts.
  private static final String COUNT_AWAITING_OPERATOR =
      "SELECT count(*) FROM dead_letter_queue WHERE dlq_attempts < ? "
          + "AND ((? AND idempotency_key IS NULL) "
          + "OR (idempotency_key IS NOT NULL AND first_attempt_at < ?))";

  // Least recently active first (see DeadLetterQueue#readRetryable). A plain read: no row lock
  // (Postgres: FOR UPDATE SKIP LOCKED, released when its autocommitted statement ends).
  private static final String SELECT_RETRYABLE =
      "SELECT "
          + COLUMNS
          + " FROM dead_letter_queue WHERE dlq_attempts < ? "
          + "AND (? OR idempotency_key IS NOT NULL) "
          + "AND (idempotency_key IS NULL OR ? IS NULL OR first_attempt_at >= ?) "
          + "ORDER BY coalesce(last_attempt_at, published_at) ASC LIMIT ?";

  private static final String COUNT_PENDING = "SELECT count(*) FROM dead_letter_queue";

  // One batch, by row id (Postgres: ctid), oldest first.
  private static final String DELETE_OLDER_THAN =
      "DELETE FROM dead_letter_queue WHERE rowid IN ("
          + "SELECT rowid FROM dead_letter_queue WHERE published_at < ? "
          + "ORDER BY published_at ASC LIMIT ?)";

  /** The rows one retention batch deletes at most. */
  static final int DELETE_BATCH_SIZE = 1000;

  /**
   * The rows one retention batch deletes: {@link #DELETE_BATCH_SIZE}, lowered only by tests that
   * run a purge over several batches without seeding thousands of rows.
   */
  private volatile int retentionBatchSize = DELETE_BATCH_SIZE;

  private final DataSource dataSource;
  private final SqliteWriter writer;
  private final Clock clock;

  /**
   * Creates the queue over {@code database}, stamping {@code published_at} with {@link
   * Clock#systemUTC()}.
   *
   * @param database the database whose {@code dead_letter_queue} table the queue keeps
   * @throws IllegalArgumentException if {@code database} is {@code null}
   */
  public SqliteDeadLetterQueue(SqliteDatabase database) {
    this(database, Clock.systemUTC());
  }

  /**
   * Creates the queue over {@code database}, stamping {@code published_at} with {@code clock}.
   *
   * @param database the database whose {@code dead_letter_queue} table the queue keeps
   * @param clock the clock of {@code published_at}; read inside the publish's write transaction, so
   *     it must return at once
   * @throws IllegalArgumentException if an argument is {@code null}
   */
  public SqliteDeadLetterQueue(SqliteDatabase database, Clock clock) {
    if (database == null) {
      throw new IllegalArgumentException("database is required");
    }
    if (clock == null) {
      throw new IllegalArgumentException("clock is required");
    }
    this.dataSource = database.dataSource();
    this.writer = database.writer();
    this.clock = clock;
  }

  /**
   * {@inheritDoc}
   *
   * @throws IllegalStateException if the write connection is in manual-commit mode, or the write is
   *     made from inside this thread's own projection batch on the same file (nothing is written)
   */
  @Override
  public void publish(DeadLetterPublishRequest request) {
    requireArgument(request, "request");
    String failure =
        "Failed to publish to dead letter queue: "
            + LogSanitizer.sanitizeForLog(request.commandId().value());
    String refusal = StorableJson.jsonbRefusal(request.commandPayload());
    if (refusal != null) {
      throw new UnstorableValueException(failure + ": " + refusal);
    }
    write(
        "dead letter publish",
        failure,
        conn -> {
          try (PreparedStatement ps = conn.prepareStatement(INSERT)) {
            ps.setString(1, request.commandId().value());
            ps.setString(2, request.commandType());
            ps.setString(3, request.commandPayload());
            StreamKeys.bind(ps, 4, request.streamId());
            ps.setString(6, request.errorType());
            ps.setString(7, request.errorMessage());
            ps.setInt(8, request.attempts());
            ps.setLong(9, SqliteTimestamps.toMicros(request.timestamp()));
            ps.setLong(10, SqliteTimestamps.toMicros(clock.instant()));
            ps.setString(
                11, request.correlationId() == null ? null : request.correlationId().value());
            ps.setString(12, request.userId() == null ? null : request.userId().value());
            ps.setString(13, request.traceId() == null ? null : request.traceId().value());
            ps.setString(
                14, request.idempotencyKey() == null ? null : request.idempotencyKey().value());
            return ps.executeUpdate(); // 0 = the keyed rule stored nothing
          }
        });
  }

  @Override
  public List<DeadLetterEntry> read(int limit) {
    requirePositiveLimit(limit);
    return SqliteQueries.list(
        dataSource,
        SqliteDeadLetterQueue::readEntry,
        SELECT,
        "Failed to read from dead letter queue",
        ps -> ps.setInt(1, limit));
  }

  /** Indexed point lookup by {@code command_id}, the table's primary key. */
  @Override
  public Optional<DeadLetterEntry> find(CommandId commandId) {
    requireArgument(commandId, COMMAND_ID_ARGUMENT);
    return SqliteQueries.list(
            dataSource,
            SqliteDeadLetterQueue::readEntry,
            SELECT_BY_ID,
            "Failed to find dead letter queue entry: "
                + LogSanitizer.sanitizeForLog(commandId.value()),
            ps -> ps.setString(1, commandId.value()))
        .stream()
        .findFirst();
  }

  /**
   * The entries stored under {@code key}, oldest first, read through the partial index on {@code
   * idempotency_key}.
   */
  @Override
  public List<DeadLetterEntry> findByIdempotencyKey(IdempotencyKey key) {
    requireArgument(key, "key");
    return SqliteQueries.list(
        dataSource,
        SqliteDeadLetterQueue::readEntry,
        SELECT_BY_IDEMPOTENCY_KEY,
        "Failed to find dead letter queue entries by key",
        ps -> ps.setString(1, key.value()));
  }

  /**
   * {@inheritDoc}
   *
   * @throws EventStoreException if the write fails, including when the write lock is not granted
   *     within {@code busy_timeout}
   * @throws IllegalStateException if the write connection is in manual-commit mode, or the write is
   *     made from inside this thread's own projection batch on the same file (nothing is written)
   */
  @Override
  public void discard(CommandId commandId) {
    requireArgument(commandId, COMMAND_ID_ARGUMENT);
    write(
        "dead letter discard",
        "Failed to discard from dead letter queue: "
            + LogSanitizer.sanitizeForLog(commandId.value()),
        conn -> {
          try (PreparedStatement ps = conn.prepareStatement(DELETE)) {
            ps.setString(1, commandId.value());
            return ps.executeUpdate();
          }
        });
  }

  /**
   * {@inheritDoc}
   *
   * @throws EventStoreException if the write fails, including when the write lock is not granted
   *     within {@code busy_timeout}
   * @throws IllegalStateException if the write connection is in manual-commit mode, or the write is
   *     made from inside this thread's own projection batch on the same file (nothing is written)
   */
  @Override
  public void updateAttempts(CommandId commandId, int dlqAttempts, Instant lastAttemptAt) {
    requireArgument(commandId, COMMAND_ID_ARGUMENT);
    requireArgument(lastAttemptAt, "lastAttemptAt");
    long lastAttemptMicros = SqliteTimestamps.toMicros(lastAttemptAt);
    write(
        "dead letter attempts update",
        "Failed to update DLQ attempts: " + LogSanitizer.sanitizeForLog(commandId.value()),
        conn -> {
          try (PreparedStatement ps = conn.prepareStatement(UPDATE_ATTEMPTS)) {
            ps.setInt(1, dlqAttempts);
            ps.setLong(2, lastAttemptMicros);
            ps.setString(3, commandId.value());
            return ps.executeUpdate();
          }
        });
  }

  @Override
  public List<DeadLetterEntry> readRetryable(
      int maxRetries, int limit, boolean includeUnkeyed, Instant keyedFirstAttemptAtOrAfter) {
    requirePositiveLimit(limit);
    return SqliteQueries.list(
        dataSource,
        SqliteDeadLetterQueue::readEntry,
        SELECT_RETRYABLE,
        "Failed to read retryable DLQ entries",
        ps -> {
          ps.setInt(1, maxRetries);
          ps.setBoolean(2, includeUnkeyed);
          setInstant(ps, 3, keyedFirstAttemptAtOrAfter);
          setInstant(ps, 4, keyedFirstAttemptAtOrAfter);
          ps.setInt(5, limit);
        });
  }

  @Override
  public long countPending() {
    return SqliteQueries.count(
        dataSource,
        COUNT_PENDING,
        "Failed to count dead letter queue entries",
        SqliteQueries.NO_PARAMETERS);
  }

  /** The distinct stored command types, read from {@code dead_letter_queue}. */
  @Override
  public Set<String> storedCommandTypes() {
    return Set.copyOf(
        SqliteQueries.list(
            dataSource,
            rs -> rs.getString(1),
            "SELECT DISTINCT command_type FROM dead_letter_queue",
            "Failed to read the stored dead letter command types",
            SqliteQueries.NO_PARAMETERS));
  }

  @Override
  public long countAwaitingOperator(
      int maxRetries, boolean countUnkeyed, Instant keyedFirstAttemptBefore) {
    return SqliteQueries.count(
        dataSource,
        COUNT_AWAITING_OPERATOR,
        "Failed to count dead letter entries awaiting an operator",
        ps -> {
          ps.setInt(1, maxRetries);
          ps.setBoolean(2, countUnkeyed);
          setInstant(ps, 3, keyedFirstAttemptBefore);
        });
  }

  /**
   * {@inheritDoc}
   *
   * <p>Batches of {@value #DELETE_BATCH_SIZE} rows, oldest first, each its own write transaction,
   * until a batch deletes nothing or {@code stop} asks to stop.
   *
   * @throws IllegalArgumentException if {@code cutoff} or {@code stop} is {@code null}
   * @throws EventStoreException if a batch fails, including when the write lock is not granted
   *     within {@code busy_timeout}; the batches before it stay deleted
   * @throws IllegalStateException if the write connection is in manual-commit mode, or the write is
   *     made from inside this thread's own projection batch on the same file (nothing is written)
   */
  @Override
  public int deleteOlderThan(Instant cutoff, StopSignal stop) {
    requireArgument(cutoff, "cutoff");
    long cutoffMicros = SqliteTimestamps.toMicros(cutoff);
    // Until a batch deletes nothing, as on Postgres. Each batch deletes rows older than the
    // cutoff; a publish whose clock runs behind the cutoff's can add such rows meanwhile, so the
    // loop ends once deleting outruns those publishes (not because the set can only shrink).
    return RetentionBatches.deleteUntilDrainedOrStopped(
        stop,
        () ->
            write(
                "dead letter retention",
                "Failed to delete old dead letter queue entries",
                conn -> {
                  try (PreparedStatement ps = conn.prepareStatement(DELETE_OLDER_THAN)) {
                    ps.setLong(1, cutoffMicros);
                    ps.setInt(2, retentionBatchSize);
                    return ps.executeUpdate();
                  }
                }));
  }

  /** Runs {@code work} as one write transaction, through {@link SqliteWriter#write}. */
  private <T> T write(String transaction, String failureMessage, SqliteTransactions.Work<T> work) {
    return writer.write(log, transaction, transaction, failureMessage, work);
  }

  private static void setInstant(PreparedStatement ps, int index, Instant instant)
      throws SQLException {
    if (instant == null) {
      ps.setNull(index, Types.INTEGER);
    } else {
      ps.setLong(index, SqliteTimestamps.toMicros(instant));
    }
  }

  /** The entry of the current row; a stored value the types refuse is a store failure. */
  private static DeadLetterEntry readEntry(ResultSet rs) throws SQLException {
    return StoredValues.decode(
        "Failed to decode a dead letter queue row", () -> decodedReadEntry(rs));
  }

  private static DeadLetterEntry decodedReadEntry(ResultSet rs) throws SQLException {
    long lastAttempt = rs.getLong("last_attempt_at");
    boolean neverRetried = rs.wasNull();
    String correlationId = rs.getString("correlation_id");
    String userId = rs.getString("user_id");
    String traceId = rs.getString("trace_id");
    String idempotencyKey = rs.getString("idempotency_key");
    return new DeadLetterEntry(
        CommandId.of(rs.getString("command_id")),
        rs.getString("command_type"),
        rs.getString("payload"),
        // The decode door: a stored stream must read back whatever ingress rules say today.
        StreamKeys.read(rs),
        rs.getString("error_type"),
        rs.getString("error_message"),
        rs.getInt("attempts"),
        SqliteTimestamps.fromMicros(rs.getLong("first_attempt_at")),
        SqliteTimestamps.fromMicros(rs.getLong("published_at")),
        rs.getInt("dlq_attempts"),
        neverRetried ? null : SqliteTimestamps.fromMicros(lastAttempt),
        correlationId == null ? null : CorrelationId.of(correlationId),
        userId == null ? null : UserId.of(userId),
        traceId == null ? null : TraceId.of(traceId),
        // The decode door (the canonical constructor), never IdempotencyKey.of: a stored key that
        // carries a control character must still read back.
        idempotencyKey == null ? null : new IdempotencyKey(idempotencyKey));
  }

  /** Lowers the rows one retention batch deletes; for tests. */
  void retentionBatchSize(int rows) {
    if (rows <= 0) {
      throw new IllegalArgumentException("rows must be positive");
    }
    this.retentionBatchSize = rows;
  }
}
