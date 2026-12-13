package org.streamrune.sqlite;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;
import org.streamrune.core.AggregateHistory;
import org.streamrune.core.AggregateState;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.SnapshotMigrationChain;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.core.upcasting.UpcasterChain;
import org.streamrune.runtime.GuardedTracing;
import org.streamrune.runtime.jdbc.Causes;
import org.streamrune.runtime.jdbc.Connections;
import org.streamrune.runtime.jdbc.EventAppendSupport;
import org.streamrune.runtime.jdbc.EventAppendSupport.EventRow;
import org.streamrune.runtime.jdbc.EventAppendSupport.SnapshotPayload;
import org.streamrune.runtime.jdbc.EventReadPath;
import org.streamrune.runtime.jdbc.EventReadPath.RawEventRow;
import org.streamrune.runtime.jdbc.EventReadPath.StoredSnapshot;
import org.streamrune.runtime.jdbc.StorableJson;
import org.streamrune.runtime.jdbc.StorableJson.CheckedEvent;
import org.streamrune.runtime.jdbc.StoreObjectMappers;
import org.streamrune.runtime.jdbc.StoredValues;
import org.streamrune.runtime.jdbc.StreamKeys;

/**
 * The SQLite {@link EventStore}: events, snapshots and the global stream in one database file, with
 * the semantics of {@code PostgresEventStore}. Built by {@link SqliteEventStoreFactory}.
 *
 * <p><b>Global offsets: a counter row, gap-free and commit-ordered.</b> An append runs in one write
 * transaction, which the store opens with an explicit {@code BEGIN IMMEDIATE} on an autocommit
 * connection, so it holds SQLite's single write lock from its first statement to its commit. Inside
 * it the append reserves its {@code n} offsets from the one-row counter, {@code UPDATE
 * global_offset_counter SET next_value = next_value + n WHERE id = 1 RETURNING next_value}, checks
 * the stream's head, inserts its events at the offsets {@code returned - n + 1 .. returned} with
 * each offset bound explicitly, and commits. Every write of the database is serialized by the write
 * lock, so appends commit in the order of their offsets: a committed offset {@code N} implies every
 * offset below {@code N} is committed, the global stream has no holes, and a reader that pages by
 * checkpoint needs no visibility gate. A rolled-back append (a version conflict, any failure, a
 * crash before its commit) rolls back its reservation with it, so the next append takes the same
 * offsets. {@code AUTOINCREMENT} is not used: SQLite consumes such an id even when the insert does
 * not happen. The column {@code global_offset} is the table's row id, which SQLite would number
 * itself for an insert that leaves it out; the trigger {@code event_stream_offset_from_counter}
 * refuses an event row above the counter.
 *
 * <p><b>Durability.</b> With the required {@code journal_mode=WAL} and {@code synchronous=FULL} a
 * committed append is on disk when its commit returns and survives a crash or a power loss; an
 * append that has not committed leaves no row and no counter advance.
 *
 * <p><b>One writer at a time, readers alongside.</b> Appends, snapshot saves and purges wait for
 * the write lock for at most the connection's {@code busy_timeout}; an append that does not get it
 * in time fails with a {@link org.streamrune.core.StoreBusyException} naming {@code busy_timeout}
 * and stores nothing. One made from inside this thread's own projection batch on the same file is
 * refused at once with an {@link IllegalStateException} naming that batch, with no {@link
 * java.sql.SQLException} in its chain, a misuse no retry heals. Reads run in autocommit and, under
 * WAL, never wait for a writer. A read borrows one connection from the {@link SqliteDatabase}'s
 * {@link DataSource} and returns it when it ends; a write runs on the handle's write connection,
 * one write of the file at a time ({@code SqliteWriter}). Connections must be handed out in
 * autocommit, the pool's default (see {@code SqliteTransactions}). There is no statement timeout:
 * SQLite has none.
 *
 * <p><b>Failures.</b> A version conflict, behind or beyond the head, is an {@link
 * OptimisticLockException}: the head check inside the write transaction finds it, and the unique
 * {@code (aggregate_type, aggregate_id, version)} constraint ({@code SQLITE_CONSTRAINT_UNIQUE}) is
 * mapped the same way as a second line. An offset collision on {@code global_offset} ({@code
 * SQLITE_CONSTRAINT_PRIMARYKEY}) means the counter fell behind the stored events: an {@link
 * EventStoreException} that says how to re-seed it, because a retry reserves the same offsets. The
 * read path classifies a stored event it cannot read exactly as {@code PostgresEventStore} does:
 * both take the classification, snapshot decision and deserialization from {@link EventReadPath}.
 * Both take the append's argument rules, the check of the events' type names against the registry
 * ({@link EventAppendSupport#requireReadableNames}, before the first event is serialized),
 * serialization, spans and the mapping of a failed append from {@link EventAppendSupport}; this
 * store answers which SQLite failure is which, and keeps its statements and its write transaction.
 *
 * <p><b>Timestamps.</b> The store stamps {@code created_at} of the event and snapshot rows with the
 * application {@link Clock} it was built with, as epoch microseconds; there is no database clock.
 *
 * <p><b>Outbox and command inbox, in the append transaction.</b> With a {@link SqliteOutboxStore}
 * and an {@link OutboxEventMapper} the append writes the entries the mapper derives from its events
 * (and those given to {@link #append(StreamId, List, Version, List)}) on its own connection, inside
 * its own write transaction, after the events; with a {@link SqliteCommandInbox}, {@link
 * #appendWithKey} claims the key first in that transaction and records the events' offsets in the
 * key's row after inserting them. Claim, events, offsets and entries commit together or not at all:
 * a version conflict, a failure or a crash before the commit leaves none of them. A key recorded
 * before is answered from its row, verified against the command type and the stream ({@link
 * CommandInbox.InboxResult#requireBoundTo}). The write lock serializes the claims, so of two
 * executions of one key the first to get the lock records it and the other finds the record. Each
 * entry carries the trace link of the event it was derived from (given entries: of the first
 * event), as on Postgres.
 *
 * <p><b>Event audit, in the append transaction.</b> With a {@link SqliteEventAuditStore} the
 * append, keyed or not, writes one {@code event_audit_log} row per event on its own connection,
 * inside its own write transaction, after the events and the outbox entries, as on Postgres: the
 * rows commit with the events or not at all, and an append that writes no event (an empty one, a
 * refused one, a key recorded before) writes none. Each row's stream and version are the append's
 * own arguments, as the event row's are, never the envelope's; its ids and instant come from the
 * event's metadata.
 *
 * <p><b>Append signal.</b> An append that stored events gives the database file's {@link
 * SqliteDatabase#appendSignal()} after its commit and after the write lock is released, so a
 * polling subscription reads at once. The signal only unparks waiting threads: it runs no listener
 * and no read on the appending thread; an exception or a lack of memory in it does not fail the
 * append. A process that stops between the commit and the signal loses the signal alone; the
 * subscriptions read when it starts again.
 *
 * <p><b>The saga forward fence.</b> {@link #appendWithKey(StreamId, List, Version, IdempotencyKey,
 * String, SagaOrigin)} with a saga origin reads the saga's {@code saga_state} row inside the
 * append's own write transaction, right after the inbox claim and before the offset reservation,
 * and refuses the append ({@link SagaForwardFencedException}, transaction rolled back) when the row
 * carries an episode stamp, is terminal, is of another saga type, or is absent ({@code SagaFence}).
 * There is no fence lock: the write lock the append holds from its {@code BEGIN IMMEDIATE} to its
 * commit is held by every write of a {@link SqliteSagaStore} too, so the append commits wholly
 * before a write that takes the saga out of its forward phase, or begins after it and reads what it
 * wrote. The rows are those of the database file {@link #sagaFenceStorageIdentity()} names.
 *
 * <p><b>Tracing.</b> With a {@link StreamRuneTracing} whose {@link TracingArea#EVENT_STORE} area is
 * on, the store starts the spans {@code PostgresEventStore} starts: {@value
 * TraceAttributes#EVENT_STORE_APPEND} with {@value TraceAttributes#EVENT_STORE_APPEND_SERIALIZE},
 * {@value TraceAttributes#EVENT_STORE_LOAD} with {@value TraceAttributes#EVENT_STORE_SNAPSHOT_LOAD}
 * and {@value TraceAttributes#EVENT_STORE_LOAD_DESERIALIZE}, {@value
 * TraceAttributes#EVENT_STORE_SNAPSHOT_SAVE}, and {@value TraceAttributes#EVENT_STORE_READ} as the
 * child of a current span for a read that returns events.
 */
public final class SqliteEventStore implements EventStore {

  private static final Logger log = LoggerFactory.getLogger(SqliteEventStore.class);

  /** What SQLite names in the message of a {@code global_offset} primary-key violation. */
  private static final String GLOBAL_OFFSET_COLUMN = "event_stream.global_offset";

  private static final String LOAD_SNAPSHOT =
      "SELECT version, state_type, state_payload, snapshot_version, purge_generation"
          + " FROM snapshot_store WHERE aggregate_type = ? AND aggregate_id = ?";

  // Table-wide existence probe; never reads state_payload, so it never decrypts anything.
  private static final String SNAPSHOT_STATE_TYPE_FOR_WARNING =
      "SELECT state_type FROM snapshot_store WHERE state_type IS NOT NULL LIMIT 1";

  private static final String LOAD_EVENTS =
      "SELECT global_offset, aggregate_type, aggregate_id, version, event_type, payload, metadata,"
          + " schema_version FROM event_stream"
          + " WHERE aggregate_type = ? AND aggregate_id = ? AND version > ? ORDER BY version";

  // Every offset is bound: global_offset is the row id, and an unbound one would be numbered by
  // SQLite instead of the counter.
  private static final String INSERT_EVENT =
      "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version, event_type,"
          + " payload, metadata, created_at, schema_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";

  // Reserves n dense offsets inside the append's write transaction; rolled back with it.
  /**
   * The SQLState of the {@code SQLException} that causes the failure of an append whose counter row
   * is missing; the PostgreSQL store's server reports the same fault with the same code.
   */
  static final String COUNTER_MISSING = "SR414";

  /**
   * The message of the failure of an append whose counter row holds a value no offset can have, a
   * row changed outside the event store.
   */
  private static final String COUNTER_INVALID =
      "global_offset_counter holds a value no offset can have; re-seed it with: UPDATE"
          + " global_offset_counter SET next_value = (SELECT COALESCE(max(global_offset), 0) FROM"
          + " event_stream) WHERE id = 1";

  private static final String RESERVE_OFFSETS =
      "UPDATE global_offset_counter SET next_value = next_value + ? WHERE id = 1"
          + " RETURNING next_value";

  // The strict optimistic-concurrency check, inside the write transaction: no other write can
  // change the head between this read and the commit. Uses the unique index on the stream key.
  private static final String STREAM_HEAD_VERSION =
      "SELECT COALESCE(MAX(version), 0) FROM event_stream"
          + " WHERE aggregate_type = ? AND aggregate_id = ?";

  private static final String READ_GLOBAL =
      "SELECT global_offset, aggregate_type, aggregate_id, version, event_type, payload, metadata,"
          + " schema_version FROM event_stream WHERE global_offset > ?"
          + " ORDER BY global_offset LIMIT ?";

  private static final String LAST_GLOBAL_OFFSET =
      "SELECT COALESCE(MAX(global_offset), 0) FROM event_stream";

  private static final String READ_STREAM =
      "SELECT global_offset, aggregate_type, aggregate_id, version, event_type, payload, metadata,"
          + " schema_version FROM event_stream"
          + " WHERE aggregate_type = ? AND aggregate_id = ? AND version > ? ORDER BY version LIMIT ?";

  // Writes only while the row still has the purge generation the command's load saw. The purge
  // (SqliteSnapshotStorePurger) writes the same row, and SQLite's write lock serializes the two: a
  // purge committed first makes the WHERE fail and the save writes nothing; a save committed first
  // is overwritten by the purge. purge_generation is never written here.
  private static final String UPSERT_SNAPSHOT_VERSIONED =
      "INSERT INTO snapshot_store (aggregate_type, aggregate_id, version, state_type,"
          + " state_payload, created_at, snapshot_version, purge_generation)"
          + " VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
          + " ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE SET"
          + " version = excluded.version,"
          + " state_type = excluded.state_type,"
          + " state_payload = excluded.state_payload,"
          + " snapshot_version = excluded.snapshot_version,"
          + " created_at = excluded.created_at"
          + " WHERE snapshot_store.purge_generation = excluded.purge_generation";

  private final DataSource dataSource;
  private final SqliteWriter writer;
  private final SqliteAppendSignal appendSignal;
  private final Path file;
  private final UpcasterChain upcasterChain;
  private final StreamRuneTracing tracing;
  private final boolean traced;
  private final Clock clock;
  private final SqliteOutboxStore outboxStore;
  private final OutboxEventMapper outboxEventMapper;
  private final SqliteCommandInbox commandInbox;
  private final SqliteEventAuditStore eventAuditStore;

  // The legacy-snapshot probe of an IGNORE_SNAPSHOT load runs at most once per store instance.
  private final AtomicBoolean legacySnapshotProbed = new AtomicBoolean(false);

  /**
   * The read path of this instance: snapshot decision and migration, event decoding, the load's
   * history and the contiguity guards, with their spans, logs (under this store's category) and
   * metrics. Owns this instance's once-per-stream version-gap warning state.
   */
  private final EventReadPath readPath;

  /**
   * The append side of this instance: argument rules, serialization, the append and snapshot-save
   * spans, outbox and audit entries and the mapping of a failed append, with its log line under
   * this store's category.
   */
  private final EventAppendSupport support;

  /** The one constructor, from {@link Builder#build()}. */
  private SqliteEventStore(Builder builder) {
    SqliteDatabase database = builder.database;
    ObjectMapper objectMapper = builder.objectMapper;
    EventTypeRegistry typeRegistry = builder.typeRegistry;
    StreamRuneMetrics metrics = builder.metrics;
    this.dataSource = Objects.requireNonNull(database, "database is required").dataSource();
    this.writer = database.writer();
    this.appendSignal = database.signalToGive();
    this.file = database.file();
    Objects.requireNonNull(objectMapper, "objectMapper is required");
    Objects.requireNonNull(typeRegistry, "typeRegistry is required");
    this.upcasterChain = Objects.requireNonNull(builder.upcasterChain, "upcasterChain is required");
    SnapshotMigrationChain migrations =
        Objects.requireNonNull(builder.snapshotMigrations, "snapshotMigrations is required");
    Objects.requireNonNull(metrics, "metrics is required");
    this.tracing =
        GuardedTracing.of(Objects.requireNonNull(builder.tracing, "tracing is required"), metrics);
    this.traced = this.tracing.enabled(TracingArea.EVENT_STORE);
    this.readPath =
        new EventReadPath(
            objectMapper,
            typeRegistry,
            this.upcasterChain,
            migrations,
            new EventReadPath.Telemetry(metrics, this.tracing, this.traced, log));
    this.support = new EventAppendSupport(objectMapper, typeRegistry, this.tracing, log);
    this.clock = Objects.requireNonNull(builder.clock, "clock is required");
    this.outboxStore = builder.outboxStore;
    this.outboxEventMapper = builder.outboxEventMapper;
    this.commandInbox = builder.commandInbox;
    this.eventAuditStore = builder.eventAuditStore;
  }

  /**
   * A builder of the store. Package-private: {@link SqliteEventStoreFactory} is the public entry
   * point, and it checks the settings across each other before it builds.
   *
   * @return a new builder
   */
  static Builder builder() {
    return new Builder();
  }

  // ── Load ──────────────────────────────────────────────────────────────────────────────────────

  @Override
  public AggregateHistory load(StreamId streamId) {
    return load(streamId, 0);
  }

  @Override
  public AggregateHistory load(StreamId streamId, int expectedSnapshotVersion) {
    return readPath.load(
        streamId, expectedSnapshotVersion, () -> loadHistory(streamId, expectedSnapshotVersion));
  }

  private AggregateHistory loadHistory(StreamId streamId, int expectedSnapshotVersion) {
    if (expectedSnapshotVersion == EventStore.IGNORE_SNAPSHOT) {
      return loadIgnoringSnapshot(streamId);
    }
    // The raw columns are read while the connection is open; deserialization (and any decrypt of
    // an @Encrypted field) runs after it is returned, as on Postgres.
    StoredSnapshot snapshot;
    List<RawEventRow> rawRows;
    try (var conn = Connections.borrow(dataSource)) {
      snapshot = readSnapshot(conn, streamId, expectedSnapshotVersion);
      rawRows = readRawEvents(conn, streamId, snapshot.version());
    } catch (SQLException e) {
      throw new EventStoreException("Failed to load stream: " + streamText(streamId), e);
    }

    return readPath.assembleHistory(
        streamId,
        snapshot,
        rawRows,
        expectedSnapshotVersion,
        after -> readRawEvents(streamId, after));
  }

  /**
   * Reads the stream's snapshot row and decides, without deserializing it, whether the load can
   * start from it (see {@link EventReadPath#decideSnapshot}). A stream without a row replays every
   * event.
   */
  private StoredSnapshot readSnapshot(Connection conn, StreamId streamId, int expectedVersion)
      throws SQLException {
    try (var ps = conn.prepareStatement(LOAD_SNAPSHOT)) {
      StreamKeys.bind(ps, 1, streamId);
      try (var rs = ps.executeQuery()) {
        return rs.next() ? readPath.decideSnapshot(rs, expectedVersion) : StoredSnapshot.NONE;
      }
    }
  }

  private List<RawEventRow> readRawEvents(Connection conn, StreamId streamId, Version after)
      throws SQLException {
    List<RawEventRow> rows = new ArrayList<>();
    try (var ps = conn.prepareStatement(LOAD_EVENTS)) {
      StreamKeys.bind(ps, 1, streamId);
      ps.setLong(3, after.value());
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          rows.add(EventReadPath.readRawRow(rs));
        }
      }
    }
    return rows;
  }

  /** The raw rows of a stream after {@code afterVersion}, on a connection of their own. */
  private List<RawEventRow> readRawEvents(StreamId streamId, Version afterVersion) {
    try (var conn = Connections.borrow(dataSource)) {
      return readRawEvents(conn, streamId, afterVersion);
    } catch (SQLException e) {
      throw new EventStoreException("Failed to load stream: " + streamText(streamId), e);
    }
  }

  /** The {@link EventStore#IGNORE_SNAPSHOT} load: every event, never a snapshot. */
  private AggregateHistory loadIgnoringSnapshot(StreamId streamId) {
    warnIfLegacySnapshotExists();
    return readPath.historyIgnoringSnapshot(streamId, readRawEvents(streamId, Version.initial()));
  }

  /**
   * Once per store instance, a WARN when {@code snapshot_store} still holds a snapshot while loads
   * ignore snapshots (a deployment switched to {@code SnapshotPolicy.never()}); best effort, a
   * failure is logged at DEBUG.
   */
  private void warnIfLegacySnapshotExists() {
    if (!legacySnapshotProbed.compareAndSet(false, true)) {
      return;
    }
    String stateType;
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SNAPSHOT_STATE_TYPE_FOR_WARNING);
        var rs = ps.executeQuery()) {
      if (!rs.next()) {
        return;
      }
      stateType = rs.getString("state_type");
    } catch (SQLException e) {
      log.debug("Could not probe snapshot_store for a legacy row: {}", e.toString());
      return;
    }
    log.warn(
        "snapshot_store still has at least one row (e.g. state type {}), but a load just ran"
            + " with SnapshotPolicy.never() (EventStore.IGNORE_SNAPSHOT) — under never() such"
            + " rows are never read and never overwritten (never() also disables new snapshots),"
            + " so they will sit there indefinitely. If this deployment switched from an active"
            + " snapshot policy to never(), consider purging the now-unused rows from"
            + " snapshot_store. This warning is logged once.",
        LogSanitizer.sanitizeForLog(stateType));
  }

  // ── Append ────────────────────────────────────────────────────────────────────────────────────

  @Override
  public AppendResult append(
      StreamId streamId, List<EventEnvelope> events, Version expectedVersion) {
    // The arguments are checked before the outbox mapper, application code, sees the events.
    Objects.requireNonNull(streamId, "streamId is required");
    Objects.requireNonNull(events, "events is required");
    Objects.requireNonNull(expectedVersion, "expectedVersion is required");
    return appendWithOutbox(
        streamId,
        events,
        expectedVersion,
        EventAppendSupport.outboxEntriesOf(events, outboxStore != null, outboxEventMapper));
  }

  /**
   * Appends {@code events} and {@code outboxEntries} in one write transaction: all of them commit,
   * or none does. Only the entries given here are written; the configured mapper is not applied to
   * these events, as on Postgres. The entries all take the trace link of the first event (one
   * append's events come from one command), replacing any link they carry.
   *
   * <p>Entries given with an empty {@code events} list are refused: they commit with the events,
   * and there are none to commit them with. An entry with no events to accompany it is saved alone
   * with {@link SqliteOutboxStore#save}, which commits on its own.
   *
   * @param streamId the stream to append to (required)
   * @param events the events to append (required)
   * @param expectedVersion the stream's version the append expects (required)
   * @param outboxEntries the entries to store with the events (required; may be empty); non-empty
   *     entries need an outbox store and at least one event
   * @return the events' offsets and the stream's new version
   * @throws IllegalStateException if {@code outboxEntries} is not empty and the store has no outbox
   *     store
   * @throws IllegalArgumentException if {@code outboxEntries} is not empty and {@code events} is
   *     empty
   * @throws NullPointerException if an argument is {@code null}
   */
  public AppendResult append(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      List<OutboxEntry> outboxEntries) {
    List<OutboxEntry> linked =
        outboxEntries == null || outboxEntries.isEmpty() || events == null || events.isEmpty()
            ? outboxEntries
            : EventAppendSupport.withTraceLink(
                outboxEntries, EventAppendSupport.traceLinkOf(events.getFirst()));
    return appendWithOutbox(streamId, events, expectedVersion, linked);
  }

  /** The append of {@code events} with {@code outboxEntries}, inside its span when traced. */
  private AppendResult appendWithOutbox(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      List<OutboxEntry> outboxEntries) {
    if (!traced
        || streamId == null
        || events == null
        || events.isEmpty()
        || expectedVersion == null
        || outboxEntries == null) {
      return appendEvents(streamId, events, expectedVersion, outboxEntries, false);
    }
    return support.tracedAppend(
        streamId,
        events.size(),
        expectedVersion,
        outboxEntries.size(),
        () -> appendEvents(streamId, events, expectedVersion, outboxEntries, true),
        result -> "APPENDED");
  }

  /**
   * The append: check the outbox entries (the strict channel's stream, their values) and the event
   * audit rows' times ({@link #refuseBeforeEncrypting}), the events' type names against the
   * registry and every event against the rules of a stored value ({@link StorableJson}), then
   * serialize (any {@code @Encrypted} field encrypted) before a connection is borrowed, then one
   * write transaction that reserves the offsets, checks the head, inserts the rows, writes the
   * outbox entries and the event audit rows, and commits.
   *
   * @param traced whether the append runs inside its span, so its serialization starts a child
   */
  private AppendResult appendEvents(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      List<OutboxEntry> outboxEntries,
      boolean traced) {
    Optional<AppendResult> noOp =
        EventAppendSupport.preamble(
            streamId,
            events,
            expectedVersion,
            outboxEntries,
            outboxStore != null,
            "Outbox entries were passed but no SqliteOutboxStore is configured on this event store."
                + " Configure a SqliteOutboxStore together with an OutboxEventMapper on the"
                + " factory.");
    if (noOp.isPresent()) {
      return noOp.get();
    }
    String shownStream = LogSanitizer.sanitizeForLog(streamId.value());
    List<EventAuditEntry> audit =
        refuseBeforeEncrypting(streamId, events, expectedVersion, outboxEntries);
    List<EventRow> rows;
    try {
      rows =
          support.serialize(
              streamId,
              events,
              traced,
              checked -> serializeRows(checked, shownStream, expectedVersion));
    } catch (JsonProcessingException e) {
      throw new EventStoreException("Failed to serialize event for stream: " + shownStream, e);
    }

    // On the handle's write connection, under the file's write mutex (SqliteWriter). Once the
    // COMMIT
    // returned the events are durable, and nothing after it reports the append as failed: a retry
    // of an unkeyed command would store its events twice. Closing the open transaction is the
    // single rollback point of every exit without a commit: a SQLException, the head check's
    // OptimisticLockException, a failed outbox write, any other Throwable.
    AppendResult appended;
    try {
      appended =
          writer.onWriteConnection(
              log,
              "append",
              conn -> {
                try (SqliteTransactions.OpenTransaction transaction =
                    SqliteTransactions.open(conn, "append")) {
                  List<GlobalOffset> offsets = insertEvents(conn, streamId, rows, expectedVersion);
                  if (!outboxEntries.isEmpty()) {
                    outboxStore.saveAll(outboxEntries, conn);
                  }
                  writeAuditEntries(conn, audit);
                  var result =
                      new AppendResult(
                          List.copyOf(offsets),
                          new Version(expectedVersion.value() + events.size()));
                  transaction.commit();
                  return result;
                }
              });
    } catch (SQLException e) {
      RuntimeException mapped =
          EventAppendSupport.appendConflict(
              e, SqliteAppendFailures.INSTANCE, shownStream, expectedVersion);
      throw mapped != null
          ? mapped
          : new EventStoreException("Failed to append events to stream: " + shownStream, e);
    }
    appendSignal.signal();
    return appended;
  }

  // ── Keyed append ──────────────────────────────────────────────────────────────────────────────

  /**
   * {@inheritDoc}
   *
   * <p>The six-argument method with no saga origin: unfenced.
   */
  @Override
  public IdempotentAppendResult appendWithKey(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      IdempotencyKey idempotencyKey,
      String commandType) {
    return appendWithKey(streamId, events, expectedVersion, idempotencyKey, commandType, null);
  }

  /**
   * The database file this store appends to: the fence reads the {@code saga_state} rows of a
   * {@link SqliteSagaStore} over the same file, whose {@code storageIdentity()} is that file.
   */
  @Override
  public Object sagaFenceStorageIdentity() {
    return file;
  }

  /**
   * {@inheritDoc}
   *
   * <p>Here the claim, the fence read ({@code SagaFence}, when {@code forwardOf} is given), the
   * events, the backfill of their offsets into the key's row and the outbox entries are one write
   * transaction on one connection (see the class javadoc). A key recorded before is answered from
   * its row after the transaction is rolled back and its connection returned, without reading the
   * fence, so a claim loser never holds one connection while it borrows another.
   */
  @Override
  public IdempotentAppendResult appendWithKey(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      IdempotencyKey idempotencyKey,
      String commandType,
      SagaOrigin forwardOf) {
    if (!traced
        || commandInbox == null
        || streamId == null
        || events == null
        || events.isEmpty()
        || expectedVersion == null) {
      return appendEventsWithKey(
          new KeyedAppend(
              streamId, events, expectedVersion, idempotencyKey, commandType, forwardOf),
          null,
          false);
    }
    // The rest of the arguments are checked before the outbox mapper, application code, sees the
    // events.
    Objects.requireNonNull(idempotencyKey, "idempotencyKey is required");
    CommandInbox.requireCommandType(commandType);
    List<OutboxEntry> outboxEntries =
        EventAppendSupport.outboxEntriesOf(events, outboxStore != null, outboxEventMapper);
    return support.tracedAppend(
        streamId,
        events.size(),
        expectedVersion,
        outboxEntries.size(),
        () ->
            appendEventsWithKey(
                new KeyedAppend(
                    streamId, events, expectedVersion, idempotencyKey, commandType, forwardOf),
                outboxEntries,
                true),
        result -> result.alreadyApplied() ? "DUPLICATE" : "APPENDED");
  }

  /**
   * The refusals an append makes before its events are serialized, as the PostgreSQL store makes
   * them: serializing encrypts every {@code @Encrypted} field, which can create the subject's key,
   * a write of its own that no rollback of the append undoes. Checked are the strict channel's
   * stream of every outbox entry, the values of the outbox entries and the time of every event
   * audit row.
   *
   * @return the event audit rows of {@code events}: none without an event audit store or without
   *     events. The stream and the versions are the append's arguments, as the inserted events'
   *     are, never the envelope's, so the audit rows mirror event_stream even when a caller's
   *     envelopes name another stream or version.
   */
  private List<EventAuditEntry> refuseBeforeEncrypting(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      List<OutboxEntry> outboxEntries) {
    if (!outboxEntries.isEmpty()) {
      outboxStore.requireStrictStreams(outboxEntries);
      StorableJson.requireStorable(outboxEntries);
    }
    if (eventAuditStore == null || events.isEmpty()) {
      return List.of();
    }
    List<EventAuditEntry> audit =
        EventAppendSupport.auditEntries(streamId, events, expectedVersion);
    SqliteEventAuditStore.requireStorable(audit);
    return audit;
  }

  /**
   * Writes the event audit rows {@code audit} on {@code conn}, inside the append's open write
   * transaction; nothing when there are none.
   */
  private void writeAuditEntries(Connection conn, List<EventAuditEntry> audit) {
    if (!audit.isEmpty()) {
      eventAuditStore.saveAll(audit, conn);
    }
  }

  /**
   * The arguments of one keyed append, as {@code appendWithKey} received them.
   *
   * @param forwardOf the saga whose forward command this is, or {@code null} for an unfenced append
   */
  private record KeyedAppend(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      IdempotencyKey idempotencyKey,
      String commandType,
      SagaOrigin forwardOf) {}

  /**
   * The keyed append: the checks of the outbox entries and the event audit rows ({@link
   * #refuseBeforeEncrypting}), the check of the events' type names against the registry, the checks
   * of the values ({@link StorableJson}) and the serialization first, before the key is claimed, so
   * a repetition whose names or values are refused fails with that refusal also when its key is
   * recorded; then claim, fence, events, backfill, outbox entries, event audit rows, commit, in one
   * write transaction.
   *
   * @param append the arguments of the append
   * @param mappedOutboxEntries the outbox entries of {@code events}, or {@code null} to derive them
   *     here
   * @param traced whether the append runs inside its span, so its serialization starts a child
   */
  private IdempotentAppendResult appendEventsWithKey(
      KeyedAppend append, List<OutboxEntry> mappedOutboxEntries, boolean traced) {
    if (commandInbox == null) {
      throw new UnsupportedOperationException(
          "This SqliteEventStore was built without a command inbox");
    }
    StreamId streamId = append.streamId();
    List<EventEnvelope> events = append.events();
    Version expectedVersion = append.expectedVersion();
    IdempotencyKey idempotencyKey = append.idempotencyKey();
    String commandType = append.commandType();
    SagaOrigin forwardOf = append.forwardOf();
    EventAppendSupport.requireKeyedArguments(
        streamId, events, expectedVersion, idempotencyKey, commandType);
    String shownStream = LogSanitizer.sanitizeForLog(streamId.value());
    List<OutboxEntry> outboxEntries =
        mappedOutboxEntries != null
            ? mappedOutboxEntries
            : EventAppendSupport.outboxEntriesOf(events, outboxStore != null, outboxEventMapper);
    List<EventAuditEntry> audit =
        refuseBeforeEncrypting(streamId, events, expectedVersion, outboxEntries);
    List<EventRow> rows;
    try {
      rows =
          support.serialize(
              streamId,
              events,
              traced,
              checked -> serializeRows(checked, shownStream, expectedVersion));
    } catch (JsonProcessingException e) {
      throw new EventStoreException("Failed to serialize event for stream: " + shownStream, e);
    }

    Version finalVersion = new Version(expectedVersion.value() + events.size());
    // null when the claim finds the key recorded: the transaction is rolled back and the file's
    // write mutex released before the recorded row is read. Closing the open transaction is the
    // single rollback point of every exit without a commit, the lost claim included. Nothing after
    // the COMMIT fails the append, as for the unkeyed one.
    IdempotentAppendResult result;
    try {
      result =
          writer.onWriteConnection(
              log,
              "keyed append",
              conn -> {
                try (SqliteTransactions.OpenTransaction transaction =
                    SqliteTransactions.open(conn, "keyed append")) {
                  if (!commandInbox.tryClaim(
                      idempotencyKey, commandType, streamId, finalVersion, conn)) {
                    return null;
                  }
                  // A refusal throws here before anything else is written; closing the transaction
                  // undoes the claim with the rest of it.
                  if (forwardOf != null) {
                    SagaFence.requireForward(conn, forwardOf);
                  }
                  // An empty command claims its key and appends nothing: like an empty append it
                  // does not consult the stream's head.
                  List<GlobalOffset> offsets =
                      rows.isEmpty()
                          ? List.of()
                          : insertEvents(conn, streamId, rows, expectedVersion);
                  commandInbox.backfillOffsets(idempotencyKey, offsets, conn);
                  if (!outboxEntries.isEmpty()) {
                    outboxStore.saveAll(outboxEntries, conn);
                  }
                  writeAuditEntries(conn, audit);
                  var committed =
                      new IdempotentAppendResult(List.copyOf(offsets), finalVersion, false);
                  transaction.commit();
                  return committed;
                }
              },
              Objects::nonNull);
    } catch (SQLException e) {
      throw EventAppendSupport.keyedAppendFailure(e, SqliteAppendFailures.INSTANCE, shownStream);
    }
    if (result == null) {
      // Fails closed unless the recorded row is this command's on this stream (see the interface).
      return EventAppendSupport.replayLostClaim(
          commandInbox, idempotencyKey, commandType, streamId);
    }
    if (!rows.isEmpty()) {
      appendSignal.signal();
    }
    return result;
  }

  private List<EventRow> serializeRows(
      List<CheckedEvent> events, String shownStream, Version expectedVersion)
      throws JsonProcessingException {
    List<EventRow> rows = new ArrayList<>(events.size());
    long version = expectedVersion.value();
    for (CheckedEvent event : events) {
      version++;
      // The schema version is asked after the payload and the metadata are serialized.
      rows.add(
          support.serializeRow(
              event,
              shownStream,
              version,
              () -> upcasterChain.currentVersion(event.envelope().eventType())));
    }
    return rows;
  }

  /**
   * Inside the caller's write transaction: reserves {@code rows.size()} offsets from the counter,
   * checks that the stream's head is {@code expectedVersion}, and inserts the rows at the reserved
   * offsets, each bound explicitly. Returns the offsets in row order.
   *
   * <p>A missing counter row is an operator's fault that fails every append until the row is seeded
   * again. SQLite reports no error for it, only an update that returned no row, so the store gives
   * the {@link EventStoreException} an {@code SQLException} with SQLState {@value #COUNTER_MISSING}
   * as its cause, as the PostgreSQL store does with its server's error: a saga's forward command
   * that meets it is retried later rather than compensated, so the saga goes on once the row is
   * back. A counter row that holds a value no offset can have fails the append as an {@link
   * EventStoreException} with the refusal as its direct cause and no {@code SQLException}: a retry
   * does not heal it.
   *
   * @throws OptimisticLockException if the stream's head is not {@code expectedVersion}
   */
  private List<GlobalOffset> insertEvents(
      Connection conn, StreamId streamId, List<EventRow> rows, Version expectedVersion)
      throws SQLException {
    int n = rows.size();
    long base;
    try (var reserve = conn.prepareStatement(RESERVE_OFFSETS)) {
      reserve.setInt(1, n);
      try (var rs = reserve.executeQuery()) {
        if (!rs.next()) {
          throw new EventStoreException(
              "global_offset_counter row missing: the event-store schema was not migrated, or the"
                  + " counter row was deleted. Re-seed it with: INSERT INTO global_offset_counter"
                  + " (id, next_value) SELECT 1, COALESCE(max(global_offset), 0) FROM event_stream",
              new SQLException(
                  "The update of global_offset_counter returned no row", COUNTER_MISSING));
        }
        base = rs.getLong(1) - n;
      }
    }

    try (var head = conn.prepareStatement(STREAM_HEAD_VERSION)) {
      StreamKeys.bind(head, 1, streamId);
      try (var rs = head.executeQuery()) {
        rs.next();
        EventAppendSupport.requireExpectedHead(streamId, expectedVersion, rs.getLong(1));
      }
    }

    long createdAt = SqliteTimestamps.toMicros(clock.instant());
    List<GlobalOffset> offsets = new ArrayList<>(n);
    try (var insert = conn.prepareStatement(INSERT_EVENT)) {
      for (int i = 0; i < n; i++) {
        long offset = base + i + 1;
        EventRow row = rows.get(i);
        insert.setLong(1, offset);
        StreamKeys.bind(insert, 2, streamId);
        insert.setLong(4, row.version());
        insert.setString(5, row.eventType());
        insert.setString(6, row.payloadJson());
        insert.setString(7, row.metadataJson());
        insert.setLong(8, createdAt);
        insert.setInt(9, row.schemaVersion());
        insert.addBatch();
        offsets.add(StoredValues.decode(COUNTER_INVALID, () -> GlobalOffset.of(offset)));
      }
      insert.executeBatch();
    }
    return offsets;
  }

  /**
   * True when {@code e}'s cause chain holds SQLite's {@code SQLITE_CONSTRAINT_PRIMARYKEY} naming
   * {@code event_stream.global_offset}: the counter has fallen at or below a stored offset. One
   * sided, as on Postgres: only a positively identified collision is taken out of the retryable
   * conflicts.
   */
  static boolean isGlobalOffsetCollision(SQLException e) {
    SQLiteException sqlite = Causes.find(e, SQLiteException.class);
    return sqlite != null
        && sqlite.getResultCode() == SQLiteErrorCode.SQLITE_CONSTRAINT_PRIMARYKEY
        && sqlite.getMessage() != null
        && sqlite.getMessage().contains(GLOBAL_OFFSET_COLUMN);
  }

  /**
   * True when {@code e}'s cause chain holds a conflict a retry can resolve: {@code
   * SQLITE_CONSTRAINT_UNIQUE} or a primary-key violation not identified as an offset collision (the
   * {@code (stream, version)} constraint behind the head check), or {@code SQLITE_BUSY_SNAPSHOT} (a
   * deferred transaction whose snapshot went stale, which {@code BEGIN IMMEDIATE} rules out; mapped
   * as Postgres maps its serialization failure).
   */
  static boolean isRetryableConflict(SQLException e) {
    SQLiteException sqlite = Causes.find(e, SQLiteException.class);
    if (sqlite == null) {
      return false;
    }
    SQLiteErrorCode code = sqlite.getResultCode();
    return code == SQLiteErrorCode.SQLITE_CONSTRAINT_UNIQUE
        || (code == SQLiteErrorCode.SQLITE_CONSTRAINT_PRIMARYKEY && !isGlobalOffsetCollision(e))
        || code == SQLiteErrorCode.SQLITE_BUSY_SNAPSHOT;
  }

  /**
   * True when {@code e}'s cause chain holds {@code SQLITE_LOCKED} or one of its extended codes: a
   * conflict with another statement or transaction on the same connection (or, with a shared cache,
   * the same cache), for which SQLite does not wait, whatever {@code busy_timeout} says.
   */
  static boolean isLocked(SQLException e) {
    SQLiteException sqlite = Causes.find(e, SQLiteException.class);
    if (sqlite == null) {
      return false;
    }
    SQLiteErrorCode code = sqlite.getResultCode();
    return code == SQLiteErrorCode.SQLITE_LOCKED
        || code == SQLiteErrorCode.SQLITE_LOCKED_SHAREDCACHE
        || code == SQLiteErrorCode.SQLITE_LOCKED_VTAB;
  }

  /**
   * The exception of a write SQLite refused for a lock, naming {@code what}, or {@code null} for
   * any other failure:
   *
   * <ul>
   *   <li>a lock not granted in time ({@link SqliteTransactions#isBusy}): a {@link
   *       StoreBusyException} with {@link #busyMessage} and {@code e} as its cause;
   *   <li>the refused thread's own projection batch holds the file's write lock ({@link
   *       SqliteTransactions#isHeldByOwnBatch}): an {@link IllegalStateException} with {@link
   *       #ownBatchMessage}, a misuse no retry heals. {@code e} is attached as suppressed, not as
   *       its cause, so that no classifier reads the {@code SQLException} as a condition of the
   *       storage;
   *   <li>{@code SQLITE_LOCKED} and its extended codes: an {@link EventStoreException} with {@link
   *       #lockedMessage} and {@code e} as its cause.
   * </ul>
   */
  static RuntimeException lockFailure(SQLException e, String what) {
    if (SqliteTransactions.isBusy(e)) {
      if (SqliteTransactions.isHeldByOwnBatch(e)) {
        IllegalStateException misuse = new IllegalStateException(ownBatchMessage(what));
        misuse.addSuppressed(e);
        return misuse;
      }
      return new StoreBusyException(busyMessage(what), e);
    }
    if (isLocked(e)) {
      return new EventStoreException(lockedMessage(what), e);
    }
    return null;
  }

  /**
   * The message of a store write refused at once because its own thread holds the file's write
   * lock: it was made from inside the updater of a projection batch or dead-letter replay on the
   * same database file, without joining the batch ({@code SqliteWriter}).
   */
  static String ownBatchMessage(String what) {
    return "The "
        + what
        + " was refused and stored nothing: this thread's own projection batch (or dead-letter"
        + " replay) holds the write lock of the database file. The write was made from inside the"
        + " batch's updater without joining the batch, so it could not run before the updater"
        + " returns. Inside an updater, write read models through the repository it is handed or"
        + " through the store's own ProjectionRepository, which join the batch; make any other"
        + " write to the same file (an append, a saga, outbox or checkpoint write) after the batch,"
        + " from a command handler or a saga step.";
  }

  /** The message of a write refused with SQLITE_LOCKED, which busy_timeout does not govern. */
  static String lockedMessage(String what) {
    return "SQLite refused the "
        + what
        + " with SQLITE_LOCKED: a table it needs is locked by another statement or transaction"
        + " of the same connection (or of the same shared cache). SQLite does not wait for that"
        + " lock, so busy_timeout does not apply; nothing was stored. Finish the other statement"
        + " (close its result set) or do not share the connection or the cache.";
  }

  /**
   * The message of a write that waited for SQLite's write lock longer than busy_timeout. The likely
   * cause comes first: StreamRune's stores never join an application's transaction, so one the
   * application holds on the same file (a Spring {@code @Transactional} method, for example) keeps
   * every store write waiting until busy_timeout runs out.
   */
  static String busyMessage(String what) {
    return "SQLite's write lock was not granted within the connection's busy_timeout, so the "
        + what
        + " stored nothing. Most likely an application transaction on the same database file holds"
        + " the write lock: StreamRune's stores never join an application's transaction (for"
        + " example a Spring @Transactional method on the same DataSource), so call them outside"
        + " it. Otherwise another connection of this process held the lock that long: a schema"
        + " migration or a stalled write. Retry later, or raise busy_timeout.";
  }

  /**
   * The message of a collision on {@code global_offset}: it names {@code global_offset_counter} and
   * the statement that re-seeds it.
   */
  static String globalOffsetDesyncMessage(String shownStream) {
    return "global_offset collision while appending to stream '"
        + shownStream
        + "': global_offset_counter.next_value has fallen at or below max(global_offset), so this"
        + " append reserved offsets that are already stored. This is NOT a version conflict and"
        + " retrying cannot resolve it: the reservation rolls back with the append, so every"
        + " attempt reserves the same used offsets. Re-seed the counter with: UPDATE"
        + " global_offset_counter SET next_value = (SELECT COALESCE(max(global_offset), 0) FROM"
        + " event_stream) WHERE id = 1";
  }

  private static String streamText(StreamId streamId) {
    return LogSanitizer.sanitizeForLog(streamId.value());
  }

  // ── Snapshots ─────────────────────────────────────────────────────────────────────────────────

  /**
   * {@inheritDoc}
   *
   * <p>The snapshot's {@code state_type} is the name the registry gives the state class ({@link
   * EventTypeRegistry#stateTypeOf}), which must resolve back to that class. The write is one
   * conditional upsert, atomic on its own: it stores the snapshot only while the stream's row still
   * has {@code snapshotPurgeGeneration} (or there is no row). {@link SqliteSnapshotStorePurger}
   * raises the generation of the same row, and SQLite's write lock serializes the two, so a save
   * from a state loaded before a purge writes nothing and returns {@code false}.
   */
  @Override
  public boolean saveSnapshot(
      StreamId streamId,
      Version version,
      AggregateState state,
      int snapshotVersion,
      long snapshotPurgeGeneration) {
    EventAppendSupport.requireSnapshotArguments(
        streamId, state, snapshotVersion, snapshotPurgeGeneration);
    Objects.requireNonNull(version, "version is required");
    if (!traced) {
      return writeSnapshot(streamId, version, state, snapshotVersion, snapshotPurgeGeneration);
    }
    return support.tracedSaveSnapshot(
        streamId,
        version,
        () -> writeSnapshot(streamId, version, state, snapshotVersion, snapshotPurgeGeneration));
  }

  private boolean writeSnapshot(
      StreamId streamId,
      Version version,
      AggregateState state,
      int snapshotVersion,
      long snapshotPurgeGeneration) {
    String shownStream = LogSanitizer.sanitizeForLog(streamId.value());
    // Serialized (and any @Encrypted field encrypted) before a connection is borrowed.
    SnapshotPayload snapshot = support.serializeSnapshot(state, shownStream);
    long createdAt = SqliteTimestamps.toMicros(clock.instant());

    // One statement in autocommit: SQLite runs it as one transaction of its own, which takes the
    // write lock when the statement starts (waiting at most busy_timeout) and commits all of it or
    // nothing. It runs on the handle's write connection, under the file's write mutex.
    int written;
    try {
      written =
          writer.writeStatement(
              log,
              "snapshot save",
              c -> {
                try (var ps = c.prepareStatement(UPSERT_SNAPSHOT_VERSIONED)) {
                  StreamKeys.bind(ps, 1, streamId);
                  ps.setLong(3, version.value());
                  ps.setString(4, snapshot.stateType());
                  ps.setString(5, snapshot.stateJson());
                  ps.setLong(6, createdAt);
                  ps.setInt(7, snapshotVersion);
                  ps.setLong(8, snapshotPurgeGeneration);
                  return ps.executeUpdate();
                }
              });
    } catch (SQLException e) {
      RuntimeException lockFailure = lockFailure(e, "snapshot save of stream " + shownStream);
      if (lockFailure != null) {
        throw lockFailure;
      }
      throw new EventStoreException("Failed to save snapshot for stream: " + shownStream, e);
    }
    if (written == 0) {
      return support.snapshotNotStored(shownStream, version, snapshotPurgeGeneration);
    }
    return true;
  }

  // ── Reads ─────────────────────────────────────────────────────────────────────────────────────

  /**
   * {@inheritDoc}
   *
   * <p>Offsets are committed in their order (see the class javadoc), so the read needs no
   * visibility gate. As on Postgres it returns only a contiguous run, as a defense against rows
   * deleted or restored outside the store: the run starts at the first row above {@code
   * afterOffset}, so a leading hole is paged over, and stops at the first hole inside the page.
   *
   * @throws IllegalArgumentException if {@code maxCount} is negative
   */
  @Override
  public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
    Objects.requireNonNull(afterOffset, "afterOffset is required");
    // SQLite reads LIMIT -1 as no limit at all: a negative maxCount is refused before the query.
    EventReadPath.requireMaxCount(maxCount);
    Instant started = traced ? Instant.now() : null;
    List<RawEventRow> rawRows = new ArrayList<>();
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(READ_GLOBAL)) {
      ps.setLong(1, afterOffset.value());
      ps.setInt(2, maxCount);
      var contiguity = readPath.globalContiguity(afterOffset);
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          if (!contiguity.admits(rs.getLong("global_offset"))) {
            break;
          }
          rawRows.add(EventReadPath.readRawRow(rs));
        }
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read global stream from offset: " + afterOffset, e);
    }
    return readPath.readEvents(rawRows, "GLOBAL", started);
  }

  /**
   * {@inheritDoc}
   *
   * <p>The highest stored offset. Appends commit in the order of their offsets, so no event at or
   * below it becomes readable later.
   */
  @Override
  public GlobalOffset lastGlobalOffset() {
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(LAST_GLOBAL_OFFSET);
        var rs = ps.executeQuery()) {
      rs.next();
      return StoredValues.decode(
          "Failed to read last global offset", () -> GlobalOffset.of(rs.getLong(1)));
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read last global offset", e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * @throws IllegalArgumentException if {@code maxCount} is negative
   */
  @Override
  public List<EventEnvelope> readStream(StreamId streamId, Version afterVersion, int maxCount) {
    Objects.requireNonNull(streamId, "streamId is required");
    Objects.requireNonNull(afterVersion, "afterVersion is required");
    // SQLite reads LIMIT -1 as no limit at all: a negative maxCount is refused before the query.
    EventReadPath.requireMaxCount(maxCount);
    Instant started = traced ? Instant.now() : null;
    List<RawEventRow> rawRows = new ArrayList<>();
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(READ_STREAM)) {
      StreamKeys.bind(ps, 1, streamId);
      ps.setLong(3, afterVersion.value());
      ps.setInt(4, maxCount);
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          rawRows.add(EventReadPath.readRawRow(rs));
        }
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read stream: " + streamText(streamId), e);
    }
    return readPath.readEvents(rawRows, "STREAM", started);
  }

  /**
   * The settings of one store, filled by {@link SqliteEventStoreFactory#create()}. Each setting is
   * required except the outbox store and its mapper (set together), the command inbox and the event
   * audit store, which are {@code null} for none.
   */
  static final class Builder {
    private SqliteDatabase database;
    private ObjectMapper objectMapper;
    private EventTypeRegistry typeRegistry;
    private UpcasterChain upcasterChain;
    private SnapshotMigrationChain snapshotMigrations;
    private StreamRuneMetrics metrics;
    private StreamRuneTracing tracing;
    private Clock clock;
    private SqliteOutboxStore outboxStore;
    private OutboxEventMapper outboxEventMapper;
    private SqliteCommandInbox commandInbox;
    private SqliteEventAuditStore eventAuditStore;

    private Builder() {}

    /** The open database handle whose data source the store borrows connections from. */
    Builder database(SqliteDatabase database) {
      this.database = database;
      return this;
    }

    /**
     * The mapper of events and snapshot states, from {@link
     * StoreObjectMappers#eventsAndSagas(CryptoEngine, StreamRuneMetrics)}.
     */
    Builder objectMapper(ObjectMapper objectMapper) {
      this.objectMapper = objectMapper;
      return this;
    }

    /** Resolves stored event and state types. */
    Builder typeRegistry(EventTypeRegistry typeRegistry) {
      this.typeRegistry = typeRegistry;
      return this;
    }

    /** The upcasters applied on read. */
    Builder upcasterChain(UpcasterChain upcasterChain) {
      this.upcasterChain = upcasterChain;
      return this;
    }

    /** The snapshot migrations applied on load. */
    Builder snapshotMigrations(SnapshotMigrationChain snapshotMigrations) {
      this.snapshotMigrations = snapshotMigrations;
      return this;
    }

    /** Records discarded snapshots. */
    Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = metrics;
      return this;
    }

    /** The tracing the spans start through. */
    Builder tracing(StreamRuneTracing tracing) {
      this.tracing = tracing;
      return this;
    }

    /** Stamps {@code created_at}. */
    Builder clock(Clock clock) {
      this.clock = clock;
      return this;
    }

    /** The outbox the append writes its entries to; set together with the outbox mapper. */
    Builder outboxStore(SqliteOutboxStore outboxStore) {
      this.outboxStore = outboxStore;
      return this;
    }

    /** Derives the outbox entries of each event. */
    Builder outboxEventMapper(OutboxEventMapper outboxEventMapper) {
      this.outboxEventMapper = outboxEventMapper;
      return this;
    }

    /** The inbox a keyed append claims its key in. */
    Builder commandInbox(SqliteCommandInbox commandInbox) {
      this.commandInbox = commandInbox;
      return this;
    }

    /** The store the append writes its event audit rows to. */
    Builder eventAuditStore(SqliteEventAuditStore eventAuditStore) {
      this.eventAuditStore = eventAuditStore;
      return this;
    }

    /** Builds the store; refuses a missing required setting with a {@link NullPointerException}. */
    SqliteEventStore build() {
      return new SqliteEventStore(this);
    }
  }
}
