package org.streamrune.postgres;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateHistory;
import org.streamrune.core.AggregateState;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.SnapshotMigration;
import org.streamrune.core.SnapshotMigrationChain;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.core.upcasting.UpcasterChain;
import org.streamrune.crypto.CryptoShreddingModule;
import org.streamrune.crypto.EncryptedTypeGuard;
import org.streamrune.runtime.GuardedMetrics;
import org.streamrune.runtime.GuardedTracing;
import org.streamrune.runtime.jdbc.EventAppendSupport;
import org.streamrune.runtime.jdbc.EventAppendSupport.EventRow;
import org.streamrune.runtime.jdbc.EventAppendSupport.SnapshotPayload;
import org.streamrune.runtime.jdbc.EventReadPath;
import org.streamrune.runtime.jdbc.EventReadPath.RawEventRow;
import org.streamrune.runtime.jdbc.EventReadPath.StoredSnapshot;
import org.streamrune.runtime.jdbc.StoreObjectMappers;
import org.streamrune.runtime.jdbc.StreamKeys;

/**
 * PostgreSQL-backed {@link EventStore} using JSONB for event payloads and metadata. Supports
 * optimistic locking via a unique constraint on {@code (aggregate_type, aggregate_id, version)}
 * ({@code event_stream_stream_version_key}) and optional snapshot storage for fast aggregate
 * rehydration.
 *
 * <p><b>All appends serialize on the global-offset counter.</b> {@code global_offset} is assigned
 * by reserving a dense block from the single-row {@code global_offset_sequence} counter inside the
 * append transaction. That reservation {@code UPDATE ... WHERE id = 1} takes a row-exclusive lock
 * on the single counter row and PostgreSQL holds it until the append transaction commits or rolls
 * back — so a second append, <em>even to a completely unrelated stream</em>, cannot reserve its
 * offsets until the first append fully commits. Every append's commit path (reserve → events →
 * outbox → audit → commit/fsync) is therefore globally serialized: this is the deliberate price of
 * a gap-free global offset, not a lock-free fast path. {@link #append} and {@link #appendWithKey}
 * send their whole transaction, the {@code COMMIT} included, as one batch ({@link AppendFlight}),
 * so no client round trip happens while it holds the counter row (a client that stalls in the
 * middle of the batch is bounded, see below). Consequences operators must size for:
 *
 * <ul>
 *   <li><b>Single-writer throughput ceiling.</b> Sustained global write throughput is bounded by
 *       the serial single-append commit rate (one critical section: the statement that writes the
 *       append's rows and the commit's WAL flush), <em>not</em> by appender concurrency or
 *       aggregate count. Adding app instances or threads does not raise the append ceiling; measure
 *       it on your own server.
 *   <li><b>Aggressive {@code lock_timeout}/{@code statement_timeout} surfaces as command
 *       failures.</b> Under high append concurrency, appends queued on the contended counter row
 *       can hit such a timeout, and appends waiting for a permit (below) the statement bound, and
 *       fail with an {@link EventStoreException} — expected on a serialization point, so set these
 *       timeouts with the serial append path in mind.
 *   <li><b>Unaffected: same-aggregate ordering and reads.</b> Per-stream ordering is enforced
 *       independently by the {@code UNIQUE (aggregate_type, aggregate_id, version)}
 *       optimistic-concurrency check, and all read/projection paths ({@link #readGlobalStream},
 *       {@link #load}, {@link #readStream}) never touch the counter and run fully in parallel with
 *       each other and with appends.
 * </ul>
 *
 * <p><b>Isolation: the append transaction runs at READ COMMITTED.</b> The gapless counter and the
 * {@code 23505} conflict mapping depend on READ COMMITTED semantics — a blocked counter {@code
 * UPDATE} must re-read the just-committed counter row and proceed when the holder commits. Under
 * REPEATABLE READ or SERIALIZABLE that same unblock instead aborts with {@code
 * serialization_failure} (SQLState {@code 40001}). {@link #append} and {@link #appendWithKey}
 * therefore pin READ COMMITTED with a transaction-scoped {@code SET TRANSACTION ISOLATION LEVEL}
 * issued as the first statement inside the transaction (see {@link AppendFlight}), so the design is
 * independent of the connection/server default (e.g. a server with {@code
 * default_transaction_isolation='repeatable read'} or a pool that sets it). As defense-in-depth a
 * {@code 40001} is additionally mapped to a retryable {@link OptimisticLockException} (see {@link
 * #isRetryableConflict}) rather than a dead-lettering {@link EventStoreException}.
 *
 * <p><b>Permits.</b> At most {@link Builder#maxConcurrentAppends(int)} (4 by default) appends of
 * one store, plain and keyed, are in the database at a time; a further one waits for a permit
 * before it borrows a connection, after its events are serialized, and gives it back once its
 * outcome is known and its connection is returned. The wait is limited by the statement bound
 * (below) and fails with an {@link EventStoreException}, caused by SQLState {@code 57014}, when it
 * runs out or the thread is interrupted.
 *
 * <p><b>Waiting for a key or a saga.</b> A keyed append takes its idempotency key's lock, and a
 * fenced one its saga's fence lock (below), only when it is free. Otherwise the server refuses the
 * flight, nothing of it is stored, and the append pauses — 1 ms, doubling to 50 ms, with jitter —
 * before it sends the whole flight again. During a pause it holds neither a permit nor a connection
 * nor a lock, so appends that wait for one key or one saga do not stop the others. They are not
 * free: each waiting append costs one flight per pause, up to every 50 ms, under a permit like any
 * other, so many of them leave fewer permits for the other appends of the store. Each refusal is
 * counted ({@code streamrune.events.append.retries}), the one after which the append gives up
 * included. One deadline covers all waits of an append, for permits and pauses: the statement
 * bound, from the start of its first wait. No flight starts after it; one in progress keeps its own
 * bound, so an append can take about twice the statement timeout. At the deadline the append fails
 * with an {@link EventStoreException} that names what it waited for and is caused by SQLState
 * {@code 57014}, like a statement that ran into the bound. Without a statement timeout there is no
 * deadline. An interrupt ends a pause the same way and stays set; a thread that is interrupted
 * already sends its flight once and does not pause. A claimed key is answered from the recorded
 * result.
 *
 * <p>The reservation runs after every event has already been serialized by {@link #serializeRows} —
 * which runs BEFORE the JDBC connection is even acquired, so neither the counter's row lock nor the
 * pooled connection itself is ever held across a potentially slow {@code @Encrypted} field
 * KMS/Vault round trip. A version conflict or any other abort rolls back the offset reservation
 * along with everything else, so the offsets are reused by the next append instead of leaving a
 * permanent hole — unlike a sequence-backed default, which is consumed before the {@code UNIQUE
 * (aggregate_type, aggregate_id, version)} check can fail the append.
 *
 * <p>The mechanics an append shares with the other JDBC event store (its spans, the per-event and
 * snapshot serialization, the argument rules, the strict head check and the mapping of a failed
 * append to its exception) live in {@link EventAppendSupport}; the transaction, the statements, the
 * NUL check of {@code jsonb} and the classification of PostgreSQL's errors stay here.
 *
 * <p>Because the counter's row lock is held until commit and released (and the reservation undone)
 * on rollback, a committed offset N implies every offset below N is already committed — the global
 * stream has no holes, and the only offset that can ever be missing is the single tail append
 * currently holding the counter. {@link #readGlobalStream(GlobalOffset, int)} exploits this
 * directly: it needs no visibility gate over transaction ids or {@code pg_snapshot_*} — it simply
 * selects committed rows above the checkpoint in offset order and, as a defense-in-depth guard,
 * stops at the first discontinuity inside a page (a hole at the start of a page — an offset that
 * will never appear — is paged over; see {@link #readGlobalStream(GlobalOffset, int)}). Because
 * delivery depends only on the contiguity of {@code event_stream} rows and never on any other
 * transaction in the database, an unrelated long-running transaction elsewhere can never stall it,
 * as a transaction-id watermark would, which withholds every reader until the oldest in-flight
 * transaction database-wide settles. Same-aggregate ordering is enforced independently by the
 * {@code UNIQUE (aggregate_type, aggregate_id, version)} optimistic-concurrency check.
 *
 * <p>Read paths ({@link #load}, {@link #readStream}, {@link #readGlobalStream}) apply the same
 * connection-scope discipline as writes, just in reverse: each collects raw column values (see
 * {@code RawEventRow}) while the connection is open, closes it, and only then deserializes —
 * decrypting any {@code @Encrypted} field through {@link EventReadPath} — so a slow KMS/Vault round
 * trip on the read side can never hold a pooled connection either.
 *
 * <p><b>Connections and the statement bound.</b> Every operation borrows one connection from the
 * {@link DataSource} it was built with and returns it when the operation ends (an append borrows
 * one for each flight it sends), and the NOTIFY of committed appends (below) borrows one for
 * itself; the store keeps no connection and no pool of its own, so the application's pool is the
 * only one to size. Each statement the store runs is bounded by {@link
 * Builder#statementTimeout(Duration)} (30 seconds by default): an append transaction starts with
 * {@code SET LOCAL statement_timeout}, which covers the outbox, inbox and audit writes made in that
 * transaction and ends with it; every other statement carries the bound as its JDBC query timeout.
 * Neither changes the connection's session, so the application's own {@code statement_timeout} is
 * back in force for the next borrower. A statement that runs past the bound fails with SQLState
 * {@code 57014}, surfaced as an {@link EventStoreException}.
 *
 * <p>An append transaction is also bounded as a whole: {@code SET LOCAL transaction_timeout}, one
 * second above the statement bound (SQLState {@code 25P04}). So a client that goes silent in the
 * middle of the batch — a process paused, or cut off from the database — has its session ended by
 * the server, which releases what the transaction holds: the global offset counter, the command's
 * key and a saga's shared fence lock. A saga-row write waiting behind a silent append waits for at
 * most one statement timeout and one second.
 *
 * <p><b>An unknown outcome.</b> A refused append, and one that failed with a server error that
 * leaves its session alive, stored nothing. A lost connection proves nothing: the server may commit
 * the append after its client stopped listening. The same holds for the driver's {@code
 * socketTimeout} when it is shorter than the statement bound plus the second the transaction gets
 * on top: it cuts the client off while the server still waits for the counter row and then commits.
 * Such an append fails with an {@link EventStoreException}, never as a version conflict, and is not
 * sent again by the store. Repeated with the same expected version it is refused if it was stored;
 * repeated with its key it is answered from the recorded result. An interrupt does not cut a sent
 * append off: it is held back while the append is in the database and set again afterwards.
 *
 * <p><b>NOTIFY.</b> Once an append committed and its connection is back with the pool, the store
 * wakes the listeners of the {@code streamrune_events} channel: at most one {@code pg_notify} every
 * 20 ms, with the newest committed offset, from a virtual thread that borrows one connection for
 * it. The NOTIFY is no part of the append's latency and may be sent after the append returned. It
 * is best effort: a failed one is logged at DEBUG and dropped, and the subscriptions' polling
 * delivers.
 *
 * <p><b>Tracing.</b> With a {@link StreamRuneTracing} whose {@link TracingArea#EVENT_STORE} area is
 * on ({@link Builder#tracing}), an append starts {@value TraceAttributes#EVENT_STORE_APPEND} with
 * the child {@value TraceAttributes#EVENT_STORE_APPEND_SERIALIZE}; a load starts {@value
 * TraceAttributes#EVENT_STORE_LOAD} with the children {@value
 * TraceAttributes#EVENT_STORE_SNAPSHOT_LOAD} (when the stream has a stored snapshot) and {@value
 * TraceAttributes#EVENT_STORE_LOAD_DESERIALIZE}; a snapshot write starts {@value
 * TraceAttributes#EVENT_STORE_SNAPSHOT_SAVE}; and a global or stream read that returns events,
 * under a span current on its thread, starts {@value TraceAttributes#EVENT_STORE_READ} as its
 * child, which covers its query and the events' deserialization ({@link
 * StreamRuneTracing#startChild}). A read that returns nothing starts no span, and neither does a
 * read with no span current, the poll of a subscription or a projection runner: its consumer's span
 * is the one trace of the poll.
 *
 * <p><b>The saga forward fence.</b> {@link #appendWithKey(StreamId, List, Version, IdempotencyKey,
 * String, SagaOrigin)} with a saga origin takes the saga's shared fence lock in the append
 * transaction — right after the inbox claim, before the offset counter — then reads the saga's
 * {@code saga_state} row, and refuses the append ({@link SagaForwardFencedException}, transaction
 * rolled back) when the row carries an episode stamp, is terminal, or is absent. Every write of
 * {@code PostgresSagaStore} that can bring a row to one of those states takes the exclusive form of
 * the lock before its statement, in its transaction ({@link SagaFenceLock}); the lock is held to
 * commit on both sides. So the append commits wholly before such a write, which waits for it; or it
 * is not granted the lock while the write holds it or waits for it, and is sent again (above) until
 * it reads the written row and is refused. The read is a statement of its own, after the lock is
 * granted, so READ COMMITTED gives it a snapshot that contains every write the lock excluded. The
 * rows are those of a {@code PostgresSagaStore} built over the same {@link DataSource} ({@link
 * #sagaFenceStorageIdentity()}).
 *
 * <p><b>Lock order.</b> An append takes its idempotency key's lock → its inbox row → its saga's
 * fence lock (shared) → the offset counter, and holds them to its commit. It waits for the counter,
 * and for an uncommitted write of its inbox row by a transaction that is no append (the retention's
 * delete): the two advisory locks are taken when they are free or not at all, and the key's lock
 * keeps every other append off its inbox row. Whatever it waits for before the counter it waits for
 * without the counter, so no append waits for a key or a saga while it holds the system-wide
 * counter. A fence-changing write takes the saga fence lock (exclusive) and then the row, and takes
 * neither a key nor the counter.
 */
public final class PostgresEventStore implements EventStore {

  private static final Logger log = LoggerFactory.getLogger(PostgresEventStore.class);

  /**
   * PostgreSQL {@code serialization_failure} — a concurrent append aborted on the shared
   * global-offset counter row under REPEATABLE READ/SERIALIZABLE. See {@link #append} for why the
   * append transaction pins READ COMMITTED (so this normally cannot arise) and why it is still
   * mapped to a retryable {@link OptimisticLockException} as defense-in-depth.
   */
  private static final String SQLSTATE_SERIALIZATION_FAILURE = "40001";

  private static final String LOAD_SNAPSHOT =
      "SELECT version, state_type, state_payload, snapshot_version, purge_generation"
          + " FROM snapshot_store WHERE aggregate_type = ? AND aggregate_id = ?";

  // Table-wide, not per-stream — the warning is about whether snapshot_store has ANY
  // leftover row, not about the specific stream that happened to trigger the (now one-shot-per-
  // instance) probe. LIMIT 1: existence-only, deliberately NOT state_payload, so it never pulls
  // (and never needs to decrypt) the actual snapshot content.
  private static final String SNAPSHOT_STATE_TYPE_FOR_WARNING =
      "SELECT state_type FROM snapshot_store WHERE state_type IS NOT NULL LIMIT 1";

  private static final String LOAD_EVENTS =
      "SELECT global_offset, aggregate_type, aggregate_id, version, event_type, payload, metadata,"
          + " schema_version FROM event_stream"
          + " WHERE aggregate_type = ? AND aggregate_id = ? AND version > ? ORDER BY version";

  // Gapless global reads: event_stream.global_offset is assigned from a commit-ordered counter
  // (global_offset_sequence) whose row lock is held until the append commits, and rolled back on
  // abort — so a committed offset N implies every offset < N is committed. The global stream
  // therefore has no holes; a missing offset can only be the single tail append currently holding
  // the counter. Reading needs no visibility gate: select the committed rows above the checkpoint
  // in offset order and deliver the contiguous prefix. No dependence on transaction ids /
  // pg_snapshot_*, so delivery never stalls behind any other transaction.
  private static final String READ_GLOBAL =
      "SELECT global_offset, aggregate_type, aggregate_id, version, event_type, payload, metadata,"
          + " schema_version FROM event_stream WHERE global_offset > ? "
          + "ORDER BY global_offset LIMIT ?";

  // Writes only while the row still has the purge generation the command's load saw. The purge
  // (PostgresSnapshotStorePurger) upserts the same primary key, so the unique index serializes the
  // two statements: a purge committed first makes the WHERE fail and the save writes nothing; a
  // save committed first is overwritten by the purge. purge_generation is never written here.
  private static final String UPSERT_SNAPSHOT_VERSIONED =
      "INSERT INTO snapshot_store (aggregate_type, aggregate_id, version, state_type,"
          + " state_payload, snapshot_version, purge_generation)"
          + " VALUES (?, ?, ?, ?, ?::jsonb, ?, ?)"
          + " ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE SET"
          + " version = EXCLUDED.version,"
          + " state_type = EXCLUDED.state_type,"
          + " state_payload = EXCLUDED.state_payload,"
          + " snapshot_version = EXCLUDED.snapshot_version,"
          + " created_at = NOW()"
          + " WHERE snapshot_store.purge_generation = EXCLUDED.purge_generation";

  // Rows fetched per driver round trip when loading a stream. pgjdbc honors fetchSize only
  // inside an explicit transaction (autocommit off); under autocommit it materializes the whole
  // result set before returning the first row, doubling peak memory for long streams.
  private static final int LOAD_FETCH_SIZE = 500;

  private final DataSource dataSource;
  private final UpcasterChain upcasterChain;
  private final PostgresEventAuditStore eventAuditStore;
  private final PostgresOutboxStore outboxStore;
  private final OutboxEventMapper outboxEventMapper;
  private final PostgresCommandInbox commandInbox;
  private final StatementTimeout statementTimeout;
  private final AppendNotifier notifier;
  private final AppendPermits permits;

  /** Counts the keyed appends sent again; guarded, so a defect in it fails no append. */
  private final StreamRuneMetrics metrics;

  /** The flights of this instance's appends, one per shape. */
  private final Map<AppendFlight.Shape, AppendFlight> flights = new ConcurrentHashMap<>();

  // Set on the FIRST call to warnIfLegacySnapshotExists, regardless of outcome, so the probe query
  // itself runs at most ONCE per store instance for its whole lifetime. With legacySnapshotWarned
  // (below) as the only early-return — set ONLY when a legacy row is FOUND — every single aggregate
  // load on the default never() deployment with zero snapshot_store rows (the common case: an app
  // that never configured snapshots) would pay an extra pool checkout + query, forever. This flag
  // decouples "have we probed" from "did we find anything", which is what makes the probe actually
  // one-shot.
  private final AtomicBoolean legacySnapshotProbed = new AtomicBoolean(false);

  // Set once this instance has warned that snapshot_store still has a row — a leftover
  // from before SnapshotPolicy switched to never(), never read again and never overwritten.
  // Scoped to this store instance so a long-lived process logs it once. Reaching the WARN below at
  // all already implies legacySnapshotProbed just transitioned false->true (single-probe
  // guarantee), so this second flag is redundant as a GUARD — kept for its documentation value and
  // as a direct, self-contained pin target (ignoreSnapshotWarnsOnceWhenALegacySnapshotRowIsFound
  // asserts on the WARN, not on the probe count).
  private final AtomicBoolean legacySnapshotWarned = new AtomicBoolean(false);

  /** The tracing the event-store spans start through; {@link StreamRuneTracing#NOOP} by default. */
  private final StreamRuneTracing tracing;

  /** Whether {@link #tracing} records the event-store area, read once. */
  private final boolean traced;

  /**
   * The read path of this instance: snapshot decision and migration, event decoding, the load's
   * history and the contiguity guards, with their spans, logs (under this store's category) and
   * metrics. Owns this instance's once-per-stream version-gap warning state.
   */
  private final EventReadPath readPath;

  /**
   * The append support of this instance: the append and snapshot-save spans, event and snapshot
   * serialization, and the shared argument rules and failure mapping, logging under this store's
   * category.
   */
  private final EventAppendSupport support;

  /**
   * The one constructor, from {@link Builder#build()}: derives the object mapper (unless the
   * builder holds one), the upcaster chain and the validated snapshot migration chain, then checks
   * every setting.
   */
  private PostgresEventStore(Builder builder) {
    ObjectMapper objectMapper =
        builder.objectMapper != null
            ? builder.objectMapper
            : StoreObjectMappers.eventsAndSagas(builder.cryptoEngine, builder.metrics);
    this.upcasterChain = new UpcasterChain(builder.upcasters);
    // Validates the chain here, at build time (fail fast on a misconfigured migration set rather
    // than on the first load).
    SnapshotMigrationChain migrations = SnapshotMigrationChain.of(builder.migrations);
    EventTypeRegistry typeRegistry = builder.typeRegistry;
    StreamRuneMetrics metrics = builder.metrics;
    if (builder.dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    if (typeRegistry == null) {
      throw new IllegalArgumentException("typeRegistry is required");
    }
    this.dataSource = builder.dataSource;
    this.eventAuditStore = builder.eventAuditStore;
    this.outboxStore = builder.outboxStore;
    this.outboxEventMapper = builder.outboxEventMapper;
    this.commandInbox = builder.commandInbox;
    Objects.requireNonNull(metrics, "metrics is required");
    this.statementTimeout = builder.statementTimeout;
    this.notifier = new AppendNotifier(this.dataSource, this.statementTimeout);
    this.permits = new AppendPermits(builder.maxConcurrentAppends, metrics);
    this.metrics = GuardedMetrics.of(metrics, PostgresEventStore.class.getName());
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
  }

  /**
   * Creates a new PostgresEventStore with auto-configured ObjectMapper and optional CryptoEngine
   * and Upcasters. The crypto-redaction metrics default to {@link StreamRuneMetrics#NOOP}; use
   * {@link #create(DataSource, EventTypeRegistry, CryptoEngine, List, StreamRuneMetrics)} to feed a
   * real collector.
   *
   * <p>Refuses an {@code @Encrypted} event or state type without a {@code cryptoEngine}, before it
   * touches the database; see {@link #create(DataSource, EventTypeRegistry, CryptoEngine, List,
   * StreamRuneMetrics)}.
   *
   * @param dataSource the JDBC data source (required)
   * @param typeRegistry event/state type registry (required)
   * @param cryptoEngine crypto engine for encryption; {@code null} only when no registered event or
   *     state type carries {@code @Encrypted}
   * @param upcasters list of upcasters for schema evolution (optional, can be null or empty)
   * @return configured PostgresEventStore
   * @throws IllegalArgumentException if {@code typeRegistry} is {@code null}
   * @throws IllegalStateException if {@code cryptoEngine} is {@code null} and a registered event or
   *     state type carries {@code @Encrypted}
   * @throws UnsupportedOperationException if {@code cryptoEngine} is {@code null} and {@code
   *     typeRegistry} does not implement {@link EventTypeRegistry#registeredTypes()}
   * @throws UnsupportedServerVersionException if the server is older than PostgreSQL 17
   */
  public static PostgresEventStore create(
      DataSource dataSource,
      EventTypeRegistry typeRegistry,
      CryptoEngine cryptoEngine,
      List<EventUpcaster> upcasters) {
    return create(dataSource, typeRegistry, cryptoEngine, upcasters, StreamRuneMetrics.NOOP);
  }

  /**
   * Creates a new PostgresEventStore with auto-configured ObjectMapper, optional CryptoEngine and
   * Upcasters, and a {@link StreamRuneMetrics} collector.
   *
   * <p>The metrics collector is threaded into {@link CryptoShreddingModule} so the crypto-redaction
   * signals ({@code streamrune.crypto.subject_redacted} and {@code keystore_systemic_failure})
   * actually fire on the event-replay/projection decrypt path — where a mass redaction (a
   * wiped/misconfigured key store) would otherwise be silent. Without this the documented
   * GDPR-outage alerting is permanently zero, because the event store built the mapper with the
   * NOOP-metrics constructor.
   *
   * <p>Refuses a server older than PostgreSQL 17 ({@link UnsupportedServerVersionException}) with
   * one read of the connection's server-version metadata, as {@link
   * PostgresEventStoreFactory#create()} does — this is the plain-Java entry point that does not go
   * through the factory.
   *
   * <p>Before that read it runs the same {@code @Encrypted} check as {@link
   * PostgresEventStoreFactory#create()}: without a {@code cryptoEngine} the mapper has no crypto
   * module and would write every {@code @Encrypted} component as plaintext into the append-only
   * log, with no key ever minted for a later erasure to delete. So when {@code cryptoEngine} is
   * {@code null}, a registered event or state type with an {@code @Encrypted} component (nested
   * records included) is refused with {@link IllegalStateException} naming every such field, and a
   * registry that cannot list its types is refused with the {@link UnsupportedOperationException}
   * of {@link EventTypeRegistry#registeredTypes()}. With an engine, the check only warns about a
   * property-level Jackson serializer override that would bypass encryption (see {@link
   * EncryptedTypeGuard}).
   *
   * @param dataSource the JDBC data source (required)
   * @param typeRegistry event/state type registry (required)
   * @param cryptoEngine crypto engine for encryption; {@code null} only when no registered event or
   *     state type carries {@code @Encrypted}
   * @param upcasters list of upcasters for schema evolution (optional, can be null or empty)
   * @param metrics the metrics collector for crypto-redaction observability; {@link
   *     StreamRuneMetrics#NOOP} for none, not {@code null}
   * @return configured PostgresEventStore
   * @throws IllegalArgumentException if {@code typeRegistry} is {@code null}
   * @throws IllegalStateException if {@code cryptoEngine} is {@code null} and a registered event or
   *     state type carries {@code @Encrypted}
   * @throws UnsupportedOperationException if {@code cryptoEngine} is {@code null} and {@code
   *     typeRegistry} does not implement {@link EventTypeRegistry#registeredTypes()}
   * @throws UnsupportedServerVersionException if the server is older than PostgreSQL 17
   */
  public static PostgresEventStore create(
      DataSource dataSource,
      EventTypeRegistry typeRegistry,
      CryptoEngine cryptoEngine,
      List<EventUpcaster> upcasters,
      StreamRuneMetrics metrics) {
    EventAppendSupport.validateCryptoConfig(typeRegistry, cryptoEngine);
    PostgresServerVersion.requireSupported(dataSource);

    return builder()
        .dataSource(dataSource)
        .typeRegistry(typeRegistry)
        .cryptoEngine(cryptoEngine)
        .upcasters(upcasters == null ? List.of() : upcasters)
        .metrics(metrics)
        .buildAfterCryptoCheck();
  }

  /**
   * Creates a builder for PostgresEventStore with sensible defaults.
   *
   * @return builder instance
   */
  public static Builder builder() {
    return new Builder();
  }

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
    // EventStore.IGNORE_SNAPSHOT means "never consult a snapshot at all" — the read-side
    // counterpart of SnapshotPolicy.never(). Skips the LOAD_SNAPSHOT query entirely rather than
    // reading-then-discarding, and takes a completely separate, simpler path: a snapshot left over
    // from before the policy switched to never() must never be deserialized (a stale schema, a
    // decrypt attempt against possibly-rotated keys) let alone fed to decide().
    if (expectedSnapshotVersion == EventStore.IGNORE_SNAPSHOT) {
      return loadIgnoringSnapshot(streamId);
    }
    // Raw snapshot columns read inside the connection; the snapshot state is deserialized (which
    // may trigger @Encrypted field KMS/Vault decryption via Jackson's CryptoShreddingModule) only
    // AFTER the connection is released below — see the class javadoc on why decrypt must never
    // run while a pooled connection is held.
    StoredSnapshot snapshot;
    List<RawEventRow> rawRows;

    try (var conn = dataSource.getConnection()) {
      // Read inside an explicit transaction so the driver streams the event rows in
      // LOAD_FETCH_SIZE batches instead of materializing the whole stream — see LOAD_FETCH_SIZE.
      conn.setAutoCommit(false);
      try {
        // Load snapshot if present, skipping if schema version is incompatible
        try (var ps = conn.prepareStatement(LOAD_SNAPSHOT)) {
          statementTimeout.applyTo(ps);
          StreamKeys.bind(ps, 1, streamId);
          try (var rs = ps.executeQuery()) {
            // Decided here, before LOAD_EVENTS, so a snapshot the load cannot use never narrows
            // the event read; its deserialization and migration run after the connection closed.
            snapshot =
                rs.next()
                    ? readPath.decideSnapshot(rs, expectedSnapshotVersion)
                    : StoredSnapshot.NONE;
          }
        }

        // Read raw events after snapshot version (Version.initial() = load all events). No
        // decryption here — just raw column values collected while the connection is open.
        rawRows = new ArrayList<>();

        try (var ps = conn.prepareStatement(LOAD_EVENTS)) {
          statementTimeout.applyTo(ps);
          ps.setFetchSize(LOAD_FETCH_SIZE);
          StreamKeys.bind(ps, 1, streamId);
          ps.setLong(3, snapshot.version().value());
          try (var rs = ps.executeQuery()) {
            while (rs.next()) {
              rawRows.add(EventReadPath.readRawRow(rs));
            }
          }
        }

        conn.commit();
      } catch (SQLException | RuntimeException e) {
        conn.rollback();
        throw e;
      } finally {
        // Restore auto-commit before the connection returns to the pool
        conn.setAutoCommit(true);
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to load stream: " + streamText(streamId), e);
    }

    // Deserialize (and decrypt, if any field is @Encrypted) AFTER the connection is released. A
    // discarded snapshot re-reads the whole stream on a connection of its own (readRawEvents).
    return readPath.assembleHistory(
        streamId,
        snapshot,
        rawRows,
        expectedSnapshotVersion,
        after -> readRawEvents(streamId, after));
  }

  /**
   * Reads the raw event rows of a stream after {@code afterVersion}, in its own short transaction
   * (fetch-size streaming, exactly like the main load read). Used by the snapshot-discard fallback
   * to re-read the FULL stream ({@code afterVersion == Version.initial()}) once the derived
   * snapshot cache has been discarded — the original read was narrowed to post-snapshot versions.
   */
  private List<RawEventRow> readRawEvents(StreamId streamId, Version afterVersion) {
    List<RawEventRow> rows = new ArrayList<>();
    try (var conn = dataSource.getConnection()) {
      conn.setAutoCommit(false);
      try {
        try (var ps = conn.prepareStatement(LOAD_EVENTS)) {
          statementTimeout.applyTo(ps);
          ps.setFetchSize(LOAD_FETCH_SIZE);
          StreamKeys.bind(ps, 1, streamId);
          ps.setLong(3, afterVersion.value());
          try (var rs = ps.executeQuery()) {
            while (rs.next()) {
              rows.add(EventReadPath.readRawRow(rs));
            }
          }
        }
        conn.commit();
      } catch (SQLException | RuntimeException e) {
        conn.rollback();
        throw e;
      } finally {
        conn.setAutoCommit(true);
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to load stream: " + streamText(streamId), e);
    }
    return rows;
  }

  /**
   * The {@link EventStore#IGNORE_SNAPSHOT} load path — full replay from the beginning, {@code
   * snapshotState} always {@code null}, no {@code snapshot_store} read beyond the best-effort
   * existence probe for {@link #warnIfLegacySnapshotExists}. Reuses {@link #readRawEvents}, the
   * same fetch-size-streamed full-stream read the snapshot-discard fallback already relies on.
   */
  private AggregateHistory loadIgnoringSnapshot(StreamId streamId) {
    warnIfLegacySnapshotExists();
    return readPath.historyIgnoringSnapshot(streamId, readRawEvents(streamId, Version.initial()));
  }

  /**
   * Best-effort, one-shot-per-instance WARN when {@code snapshot_store} still has ANY row after a
   * load ran with {@link EventStore#IGNORE_SNAPSHOT} — evidence that {@code SnapshotPolicy}
   * switched to {@code never()} on a deployment that had been actively snapshotting. Those rows are
   * harmless (never read, never overwritten — {@code maybeSnapshot} no-ops under {@code never()}
   * too) but sit there indefinitely; this only tells an operator they exist so they can choose to
   * purge them. Deliberately reads only {@code state_type}, never {@code state_payload} — this is a
   * diagnostic, not a load, and must never trigger a decrypt. Any failure of this probe is logged
   * at DEBUG and swallowed: it must never affect the load it rides along with.
   *
   * <p>{@code legacySnapshotProbed} makes this method run its query body AT MOST ONCE per store
   * instance, regardless of outcome. With {@code legacySnapshotWarned} as the only guard — set only
   * when a row is FOUND — every single aggregate load on the default {@code never()} deployment
   * with zero {@code snapshot_store} rows (an app that never configured snapshots, the common case
   * and the exact population with nothing to find) would pay an extra pool checkout outside the
   * read transaction plus this query, forever. The probe is table-wide rather than per-stream
   * ({@link #SNAPSHOT_STATE_TYPE_FOR_WARNING}): the warning is about the table, not about whichever
   * stream happened to trigger the one shot.
   */
  private void warnIfLegacySnapshotExists() {
    if (!legacySnapshotProbed.compareAndSet(false, true)) {
      return;
    }
    String stateType;
    try (var conn = dataSource.getConnection();
        var ps = conn.prepareStatement(SNAPSHOT_STATE_TYPE_FOR_WARNING)) {
      statementTimeout.applyTo(ps);
      try (var rs = ps.executeQuery()) {
        if (!rs.next()) {
          return;
        }
        stateType = rs.getString("state_type");
      }
    } catch (SQLException e) {
      log.debug("Could not probe snapshot_store for a legacy row: {}", e.toString());
      return;
    }
    if (legacySnapshotWarned.compareAndSet(false, true)) {
      log.warn(
          "snapshot_store still has at least one row (e.g. state type {}), but a load just ran"
              + " with SnapshotPolicy.never() (EventStore.IGNORE_SNAPSHOT) — under never() such"
              + " rows are never read and never overwritten (never() also disables new snapshots),"
              + " so they will sit there indefinitely. If this deployment switched from an active"
              + " snapshot policy to never(), consider purging the now-unused rows from"
              + " snapshot_store. This warning is logged once.",
          LogSanitizer.sanitizeForLog(stateType));
    }
  }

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
   * Appends events and outbox entries in one transaction (the transactional outbox pattern): either
   * the domain events and the outbox rows all commit, or none do. The outbox relay ({@code
   * OutboxPoller}) then publishes the committed entries with at-least-once semantics.
   *
   * <p><b>Empty appends.</b> An empty {@code events} list is the documented {@link
   * org.streamrune.core.EventStore#append} no-op ONLY when {@code outboxEntries} is empty too.
   * Entries passed alongside an empty events list are <b>refused</b> with {@link
   * IllegalArgumentException}: this method's contract is atomic co-commit WITH the events, and
   * there is nothing to co-commit with. An early return for empty events, before any transaction
   * opens, would discard the entries silently while the caller receives a success result —
   * permanent, undetectable loss of an explicitly-requested integration event. {@code
   * outbox_events} rows are self-contained (no event or offset reference), so an entry CAN
   * legitimately stand alone — persist it directly with {@link
   * org.streamrune.core.outbox.OutboxStore#save(org.streamrune.core.outbox.OutboxEntry)
   * OutboxStore.save(entry)}, one entry per call. That is a <em>standalone</em> write: the SPI has
   * no connection-accepting overload, and {@link PostgresOutboxStore#save} commits on its own
   * pooled connection, so such an entry co-commits with nothing (the write this method co-commits
   * with the events is part of the append's own statement, and enlisting an outbox write in a
   * caller-supplied transaction is not part of the SPI). Silently persisting the entries here in a
   * private transaction would hand the caller exactly that weaker guarantee under a method that
   * promises co-commit, with no way to tell the difference.
   *
   * <p><b>Trace link.</b> Every entry's {@link OutboxEntry#traceLink() traceLink} is the link of
   * the first event's metadata, its {@code spanContext}, via {@link SpanLink#of}: the events of one
   * append come from one command, so the relay's {@code outbox/publish} span links to that
   * command's span. A link the caller set on an entry is replaced; {@link SpanLink#NONE} when the
   * command was not traced.
   *
   * @param streamId the stream to append to (required)
   * @param events the events to append (required)
   * @param expectedVersion the expected current stream version for optimistic locking (required)
   * @param outboxEntries outbox entries to persist atomically with the events (required; may be
   *     empty). Non-empty entries require an outbox store — see {@link
   *     Builder#outboxStore(PostgresOutboxStore)} — and at least one event.
   * @return the append result with assigned global offsets and the new stream version
   * @throws IllegalStateException if outboxEntries is non-empty and no outbox store was configured
   * @throws IllegalArgumentException if outboxEntries is non-empty and events is empty
   * @throws NullPointerException if streamId, events, expectedVersion or outboxEntries is null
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
      return notified(appendEvents(streamId, events, expectedVersion, outboxEntries, false));
    }
    return support.tracedAppend(
        streamId,
        events.size(),
        expectedVersion,
        outboxEntries.size(),
        () -> notified(appendEvents(streamId, events, expectedVersion, outboxEntries, true)),
        result -> "APPENDED");
  }

  /**
   * The append.
   *
   * @param traced whether the append runs inside its span, so its serialization starts a child
   */
  private AppendResult appendEvents(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      List<OutboxEntry> outboxEntries,
      boolean traced) {
    // The empty-events no-op returns BEFORE any permit is taken; entries passed with no events are
    // refused rather than lost silently.
    Optional<AppendResult> noOp =
        EventAppendSupport.preamble(
            streamId,
            events,
            expectedVersion,
            outboxEntries,
            outboxStore != null,
            "Outbox entries were passed but no PostgresOutboxStore is configured on this event"
                + " store. Configure a PostgresOutboxStore together with an OutboxEventMapper: on the"
                + " builder or factory, or as the outbox bean pair of an integration");
    if (noOp.isPresent()) {
      return noOp.get();
    }

    String shownStream = LogSanitizer.sanitizeForLog(streamId.value());

    AppendFlight.Input in =
        prepare(streamId, events, expectedVersion, null, null, outboxEntries, shownStream, traced);
    long last;
    try {
      last = fly(in, AppendDeadline.start(statementTimeout), shownStream).last().orElseThrow();
    } catch (SQLException e) {
      throw new EventStoreException("Failed to append events to stream: " + shownStream, e);
    }
    return new AppendResult(
        blockEndingAt(last, events.size()), new Version(expectedVersion.value() + events.size()));
  }

  /**
   * Everything an append does before it waits for a permit and borrows a connection: the check of
   * the outbox entries, the serialization of the events (Jackson, including any {@code @Encrypted}
   * field KMS/Vault calls) and the audit entries. So a slow crypto round trip never holds what
   * another append could use, and the store refuses what it can refuse without the database.
   *
   * @param claim the claim of a keyed append, or {@code null}
   * @param forwardOf the saga whose forward command this is, or {@code null}
   */
  private AppendFlight.Input prepare(
      StreamId streamId,
      List<EventEnvelope> events,
      Version expectedVersion,
      AppendFlight.Claim claim,
      SagaOrigin forwardOf,
      List<OutboxEntry> outboxEntries,
      String shownStream,
      boolean traced) {
    // The flight writes the entries without this check (PostgresOutboxStore.requireStrictStreams).
    if (!outboxEntries.isEmpty()) {
      outboxStore.requireStrictStreams(outboxEntries);
    }
    List<EventRow> rows;
    try {
      rows =
          support.serialize(
              events.size(), traced, () -> serializeRows(streamId, events, expectedVersion));
    } catch (JsonProcessingException e) {
      throw new EventStoreException("Failed to serialize event for stream: " + shownStream, e);
    }
    // Stream id and versions of the audit entries are derived from the append parameters exactly
    // like those of the events — never trusted from the envelope — so audit rows always mirror what
    // is written to event_stream even when a direct caller passes envelopes whose streamId/version
    // fields diverge.
    List<EventAuditEntry> audit =
        eventAuditStore == null
            ? List.of()
            : EventAppendSupport.auditEntries(streamId, events, expectedVersion);
    return new AppendFlight.Input(
        streamId, expectedVersion, rows, claim, forwardOf, outboxEntries, audit);
  }

  /**
   * What became of one flight that returned.
   *
   * @param last the global offset of the last event stored; empty for an append without events, and
   *     for one that was refused
   * @param refused the refusal of a keyed append that its caller acts on once nothing is held any
   *     more; {@code null} when the append is stored
   */
  private record Flown(OptionalLong last, Refused refused) {

    boolean stored() {
      return refused == null;
    }
  }

  /** The refusals a keyed append does not fail with. */
  private enum Refused {

    /** The key is claimed: the recorded result is the answer. */
    KEY_CLAIMED(AppendFlight.KEY_CLAIMED, null, null),

    /** The key's lock is held: the flight is sent again. */
    KEY_BUSY(AppendFlight.KEY_BUSY, "key", "its idempotency key"),

    /** The saga's fence lock is held: the flight is sent again. */
    FENCE_BUSY(AppendFlight.FENCE_BUSY, "fence", "its saga's fence lock");

    private final String sqlState;

    /** The reason its retry is counted under. */
    private final String reason;

    /** What the append waits for, in a message. */
    private final String waitingFor;

    Refused(String sqlState, String reason, String waitingFor) {
      this.sqlState = sqlState;
      this.reason = reason;
      this.waitingFor = waitingFor;
    }

    /**
     * The refusal {@code e} reports, or {@code null}. A server error that {@link AppendFlight}
     * raises proves that the server skipped the rest of the flight, its {@code COMMIT} included.
     */
    static Refused in(SQLException e) {
      for (Refused refused : values()) {
        if (PostgresAppendFailures.hasSqlState(e, refused.sqlState)) {
          return refused;
        }
      }
      return null;
    }
  }

  /**
   * Sends one append once: waits for a permit, borrows a connection, sends the flight, rolls back
   * when it failed or was refused, gives the connection back and then the permit. Once this
   * returned or threw, the append holds nothing. A pending interrupt is held back from before the
   * borrow until the connection is returned, and one that arrives while the flight is in the
   * database as well ({@link AppendInterrupts}).
   *
   * <p>Once the flight returned the events are durable, and a failure of the post-commit connection
   * cleanup (the autoCommit restore, the close, on a connection that died right after the commit)
   * must NOT be reported as an append failure: the bus would then treat a committed command as
   * failed, dead-letter it, and a DLQ replay of an UNKEYED command (no inbox row to dedup) would
   * re-append duplicate domain events. The restore logs its failure at WARN ({@link
   * PostgresTransactions#restoreAutoCommitAfterCommit}), and so does the close of the connection,
   * which {@link PostgresTransactions#runAndClose} borrows and closes.
   *
   * @param deadline the append's, shared by all its flights
   * @throws SQLException if no connection could be borrowed, or the append failed in a way that is
   *     no conflict and no refusal
   */
  private Flown fly(AppendFlight.Input in, AppendDeadline deadline, String shownStream)
      throws SQLException {
    AppendFlight flight =
        flights.computeIfAbsent(in.shape(), shape -> AppendFlight.of(shape, statementTimeout));
    permits.acquire(deadline, shownStream);
    try {
      AppendInterrupts interrupts = new AppendInterrupts();
      try {
        return PostgresTransactions.runAndClose(
            dataSource,
            log,
            transactionOf(in),
            conn -> send(flight, conn, in, shownStream, interrupts),
            Flown::stored);
      } finally {
        interrupts.deliver();
      }
    } finally {
      permits.release();
    }
  }

  /** What the append's transaction is called in a log record. */
  private static String transactionOf(AppendFlight.Input in) {
    return in.claim() == null ? "append" : "keyed append";
  }

  /** The append's transaction on {@code conn}: one flight, and the rollback when it failed. */
  private static Flown send(
      AppendFlight flight,
      Connection conn,
      AppendFlight.Input in,
      String shownStream,
      AppendInterrupts interrupts)
      throws SQLException {
    conn.setAutoCommit(false);
    boolean committed = false;
    try {
      OptionalLong last = flight.send(conn, in, interrupts);
      committed = true;
      return new Flown(last, null);
    } catch (SQLException e) {
      // No rollback here — the finally below is the single rollback point (committed == false).
      // Only an append not known to be committed reaches this catch.
      Refused refused = in.claim() == null ? null : Refused.in(e);
      if (refused != null) {
        return new Flown(OptionalLong.empty(), refused);
      }
      RuntimeException mapped = failure(e, in, shownStream);
      if (mapped != null) {
        throw mapped;
      }
      throw e;
    } finally {
      // The SINGLE rollback point for every non-committed exit — a refusal, a SQLException, and any
      // OTHER Throwable (an Error such as OutOfMemoryError, or an unwrapped RuntimeException) that
      // leaves the flight, also while the server is in the middle of it. It must run BEFORE
      // restoring autoCommit: pgjdbc's setAutoCommit(true) COMMITS an open transaction, so without
      // this rollback a partial write could become durable while the caller sees a failure. It also
      // releases what a refused flight holds: its key's lock, when the saga's fence refused it. A
      // FAILED rollback must not be followed by that restore either, and the pool must not be left
      // to commit it on return (Agroal resets autoCommit with no rollback first): the transaction
      // may still be open, so the physical connection is aborted instead and autoCommit is left
      // alone (PostgresTransactions). An Error from the rollback propagates after the abort.
      String transaction = transactionOf(in);
      if (committed) {
        PostgresTransactions.restoreAutoCommitAfterCommit(conn, true, log, transaction);
      } else if (PostgresTransactions.rollbackOrAbort(conn, transaction)) {
        restoreAutoCommitQuietly(conn);
      }
    }
  }

  /**
   * The exception of an append that {@code e} ended, or {@code null} for a failure the caller wraps
   * as it is.
   *
   * <p>The shared mapping discriminates BEFORE the retryable mapping: a 23505 naming the
   * global_offset PRIMARY KEY is a desynced counter, not a version conflict, and no retry can
   * resolve it — see {@link #isGlobalOffsetCollision}. A keyed append reaches the same verdicts as
   * a plain one, so the classification does not depend on whether the caller passed a key. What is
   * left includes the failures whose outcome is unknown (a lost connection, a session the server
   * ended): they are never taken for a conflict. Repeating such an append is refused with a version
   * conflict if it was committed; a keyed one is answered from its inbox row.
   */
  private static RuntimeException failure(
      SQLException e, AppendFlight.Input in, String shownStream) {
    if (in.forwardOf() != null
        && PostgresAppendFailures.hasSqlState(e, AppendFlight.SAGA_NOT_FORWARD)) {
      return new SagaForwardFencedException(in.forwardOf());
    }
    RuntimeException refusal = PostgresAppendFailures.refusal(e, in.stream(), in.expected());
    if (refusal != null) {
      return refusal;
    }
    return in.claim() == null
        ? EventAppendSupport.appendConflict(
            e, PostgresAppendFailures.INSTANCE, shownStream, in.expected())
        : EventAppendSupport.keyedAppendFailure(e, PostgresAppendFailures.INSTANCE, shownStream);
  }

  /** The {@code count} offsets of the dense block that ends at {@code last}, in order. */
  private static List<GlobalOffset> blockEndingAt(long last, int count) {
    List<GlobalOffset> offsets = new ArrayList<>(count);
    for (long offset = last - count + 1; offset <= last; offset++) {
      offsets.add(GlobalOffset.of(offset));
    }
    return List.copyOf(offsets);
  }

  /** The permits of this store's appends. */
  AppendPermits appendPermits() {
    return permits;
  }

  /**
   * Restores autoCommit before the connection returns to the pool, after a successful rollback. A
   * failure is swallowed: re-throwing would only mask the real in-flight exception. (After a commit
   * the restore goes through {@link PostgresTransactions#restoreAutoCommitAfterCommit}, which logs
   * a failure at WARN: the events are durable, and a throw must not fail a durable append.)
   */
  private static void restoreAutoCommitQuietly(Connection conn) {
    try {
      conn.setAutoCommit(true);
    } catch (SQLException restoreEx) {
      log.debug(
          "Failed to restore autoCommit before returning connection to pool (benign — pool"
              + " resets on return): {}",
          restoreEx.getMessage());
    }
  }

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
   * The {@link DataSource} this store appends through: the fence reads the {@code saga_state} rows
   * of a {@code PostgresSagaStore} built over the same object, whose {@code storageIdentity()} is
   * that {@code DataSource}.
   */
  @Override
  public Object sagaFenceStorageIdentity() {
    return dataSource;
  }

  /**
   * {@inheritDoc}
   *
   * <p>Here the fence is the saga's shared fence lock and one primary-key read of its {@code
   * saga_state} row, in the append's flight, right after the inbox claim and before the offset
   * counter (see the class javadoc). A claim the inbox loses is answered from the winner's row
   * without reading the fence: the winner committed before. A refusal rolls back the inbox claim
   * with the rest of the transaction. While another transaction holds the key or the fence the
   * append is sent again, until its deadline (see the class javadoc).
   *
   * <p>Implementation note: a claim conflict (another execution already holds this idempotency key)
   * releases this append's permit and pooled connection BEFORE the lookback read of the winning
   * inbox row, so concurrent claim-losers never hold one connection while demanding a second — the
   * pool cannot self-starve under a duplicate-key storm.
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
   * The keyed append. Everything the append stores is prepared before its key is claimed, so a
   * repetition whose events or outbox entries are refused fails with that refusal, also when its
   * key is claimed; nothing is stored.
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
          "This PostgresEventStore was built without a command inbox");
    }
    StreamId streamId = append.streamId();
    List<EventEnvelope> events = append.events();
    Version expectedVersion = append.expectedVersion();
    IdempotencyKey idempotencyKey = append.idempotencyKey();
    String commandType = append.commandType();
    EventAppendSupport.requireKeyedArguments(
        streamId, events, expectedVersion, idempotencyKey, commandType);
    String shownStream = LogSanitizer.sanitizeForLog(streamId.value());
    List<OutboxEntry> outboxEntries =
        mappedOutboxEntries != null
            ? mappedOutboxEntries
            : EventAppendSupport.outboxEntriesOf(events, outboxStore != null, outboxEventMapper);
    IdempotentAppendResult result =
        appendOnce(
            prepare(
                streamId,
                events,
                expectedVersion,
                new AppendFlight.Claim(idempotencyKey, commandType),
                append.forwardOf(),
                outboxEntries,
                shownStream,
                traced),
            shownStream);
    if (!result.alreadyApplied()) {
      notifyListeners(result.globalOffsets());
    }
    return result;
  }

  /**
   * Sends a keyed append until it is stored, or answered by the append that claimed its key.
   *
   * <p>A flight does not wait for a lock. One whose key's lock or saga's fence lock another
   * transaction holds is refused by the server, so nothing of it is stored; once its connection and
   * its permit are back it pauses ({@link AppendBackOff}) and is sent again as a whole. All its
   * waits share one deadline. Only these two refusals are sent again: any other failure is the
   * caller's, also one whose outcome is unknown.
   *
   * <p>A claimed key belongs to a committed append: until then its appends hold the key's lock, and
   * the claim's insert waits for any other uncommitted row. The recorded row is read once this
   * append holds no connection and no permit, so claim losers never hold one connection while they
   * demand a second one from the same pool.
   */
  private IdempotentAppendResult appendOnce(AppendFlight.Input in, String shownStream) {
    AppendDeadline deadline = AppendDeadline.start(statementTimeout);
    AppendBackOff backOff =
        new AppendBackOff(deadline, ThreadLocalRandom.current(), AppendBackOff::sleep);
    while (true) {
      Flown flown;
      try {
        flown = fly(in, deadline, shownStream);
      } catch (SQLException e) {
        throw new EventStoreException("Failed idempotent append to stream: " + shownStream, e);
      }
      if (flown.stored()) {
        int count = in.rows().size();
        List<GlobalOffset> offsets =
            count == 0 ? List.of() : blockEndingAt(flown.last().orElseThrow(), count);
        return new IdempotentAppendResult(
            offsets, new Version(in.expected().value() + count), false);
      }
      Refused refused = flown.refused();
      if (refused == Refused.KEY_CLAIMED) {
        return replay(in);
      }
      metrics.recordAppendRetry(refused.reason);
      backOff.pause(refused.waitingFor, shownStream);
    }
  }

  /**
   * The answer of a keyed append whose key is claimed: the recorded row's. It fails closed unless
   * the row was recorded by the SAME command on the SAME stream: without that the claim loser would
   * be handed the winner's offsets and final version with {@code alreadyApplied=true}, a fabricated
   * success for a command whose events were never appended. {@link IllegalArgumentException} (not
   * {@link EventStoreException}) on purpose: the bus classifies it as deterministic, so a colliding
   * key is not retried or dead-lettered forever.
   *
   * <p>A row that is gone (retention pruned it between the refused flight and this read) fails with
   * {@link EventStoreException}; a repeated append claims the key anew. A pending interrupt is held
   * back here as well, so that an append whose thread carries one is answered too.
   */
  private IdempotentAppendResult replay(AppendFlight.Input in) {
    AppendInterrupts interrupts = new AppendInterrupts();
    try {
      return EventAppendSupport.replayLostClaim(
          commandInbox, in.claim().key(), in.claim().commandType(), in.stream());
    } finally {
      interrupts.deliver();
    }
  }

  /**
   * Serializes {@code events} (Jackson, including any {@code @Encrypted} field KMS/Vault calls)
   * into {@link EventRow}s ready for {@link AppendFlight}. Touches no JDBC connection — {@link
   * #prepare} invokes this BEFORE {@code dataSource.getConnection()} so a pooled connection is
   * never held across potentially slow encryption round trips. Returns an empty list immediately if
   * {@code events} is empty.
   */
  private List<EventRow> serializeRows(
      StreamId streamId, List<EventEnvelope> events, Version expectedVersion)
      throws JsonProcessingException {
    if (events.isEmpty()) {
      return List.of();
    }
    String shownStream = LogSanitizer.sanitizeForLog(streamId.value());

    List<EventRow> rows = new ArrayList<>(events.size());
    long version = expectedVersion.value();
    for (EventEnvelope envelope : events) {
      version++;
      // The schema version is asked before the event is serialized.
      int schemaVersion = upcasterChain.currentVersion(envelope.eventType());
      rows.add(
          support.serializeRow(
              envelope,
              version,
              () -> schemaVersion,
              (json, what) -> requireNoNulCharacter(json, what, shownStream)));
    }
    return rows;
  }

  /**
   * True iff {@code e} — or any exception reachable through its {@code getCause()} chain OR, for a
   * {@link java.sql.BatchUpdateException}, its {@code getNextException()} chain — is a PostgreSQL
   * conflict this store maps to a retryable {@link OptimisticLockException}:
   *
   * <ul>
   *   <li>{@code SR409}: the head check of {@link AppendFlight} refused the expected version.
   *   <li>{@code 23505} unique_violation on {@code UNIQUE (aggregate_type, aggregate_id, version)}:
   *       a concurrent append stored the version after the head was read. The {@code 23505} can be
   *       linked via {@code getNextException()} or {@code getCause()}, NOT necessarily the
   *       top-level {@code getSQLState()}. Checking only the top-level SQLState risks
   *       misclassifying a routine conflict as a hard {@link EventStoreException}: the command bus
   *       retries only {@code OptimisticLockException}, so it would dead-letter the conflict, and
   *       an unkeyed DLQ replay would re-append duplicate domain events. A {@code 23505} whose
   *       constraint cannot be read ({@link PostgresAppendFailures#constraintOf}) counts as this
   *       one for the same reason; one that names another constraint (the audit log's event id)
   *       does not: no retry resolves it.
   *   <li>{@code 40001} serialization_failure — a concurrent append aborted on the global-offset
   *       counter row under REPEATABLE READ/SERIALIZABLE (see {@link #append}). Retryable so the
   *       bus retries rather than dead-letters it. The append transaction pins READ COMMITTED, so
   *       this is defense-in-depth for any residual serialization failure.
   * </ul>
   */
  static boolean isRetryableConflict(SQLException e) {
    if (PostgresAppendFailures.hasSqlState(e, AppendFlight.VERSION_CONFLICT)
        || PostgresAppendFailures.hasSqlState(e, SQLSTATE_SERIALIZATION_FAILURE)) {
      return true;
    }
    if (!PostgresAppendFailures.hasSqlState(e, PostgresAppendFailures.UNIQUE_VIOLATION)) {
      return false;
    }
    String constraint = PostgresAppendFailures.constraintOf(e);
    return constraint == null
        || PostgresAppendFailures.names(constraint, PostgresAppendFailures.STREAM_VERSION_KEY);
  }

  /**
   * True iff {@code e} — or anything in its {@code getCause()} / {@code getNextException()} chains
   * — is a {@code 23505} that positively names {@link PostgresAppendFailures#GLOBAL_OFFSET_KEY},
   * the PRIMARY KEY on the explicitly-assigned {@code global_offset} (V001).
   *
   * <p>{@code event_stream} carries two unique constraints and only one of them is an
   * optimistic-concurrency conflict. {@code UNIQUE (aggregate_type, aggregate_id, version)} is a
   * version conflict: a retry reloads the aggregate and succeeds. A {@code global_offset} PK
   * collision means {@code global_offset_sequence.next_value} has fallen at or below {@code
   * max(global_offset)} — the block an append takes from the counter is rolled back together with
   * the failed append, so every retry takes the identical already-committed offsets and fails
   * identically. Retrying it burns the full retry budget with backoff on EVERY command in the
   * system and reports an optimistic conflict on a stream that has none; the desynced counter
   * appears in no message, metric or DLQ row.
   *
   * <p>The test is deliberately one-sided — only a POSITIVELY identified {@code event_stream_pkey}
   * is reclassified. A {@code 23505} whose constraint cannot be read keeps its retryable
   * classification, because the opposite default would dead-letter a routine version conflict and
   * an unkeyed DLQ replay of that would re-append duplicate domain events.
   */
  static boolean isGlobalOffsetCollision(SQLException e) {
    String constraint = PostgresAppendFailures.constraintOf(e);
    return constraint != null
        && PostgresAppendFailures.names(constraint, PostgresAppendFailures.GLOBAL_OFFSET_KEY);
  }

  /**
   * A stream id rendered for an exception message: it is caller-supplied text, so it passes through
   * {@link LogSanitizer#sanitizeForLog} before it is embedded (a message is rendered by every log
   * appender, admin console and error tracker that quotes it).
   */
  private static String streamText(StreamId streamId) {
    return LogSanitizer.sanitizeForLog(streamId.value());
  }

  /**
   * Operator-facing diagnosis for a {@link #isGlobalOffsetCollision} failure: names the desynced
   * counter and the exact remediation, instead of "version conflict on stream X".
   */
  static String globalOffsetDesyncMessage(String shownStream) {
    return "global_offset collision while appending to stream '"
        + shownStream
        + "': global_offset_sequence.next_value has fallen at or below max(global_offset), so this"
        + " append reserved offsets that are already committed. This is NOT a version conflict and"
        + " retrying cannot resolve it — the reservation rolls back with the append, so every"
        + " attempt reserves the same used offsets. Re-seed the counter with: UPDATE"
        + " global_offset_sequence SET next_value = (SELECT COALESCE(max(global_offset), 0) FROM"
        + " event_stream) WHERE id = 1";
  }

  /** Wakes the listeners for {@code appended}, whose connection is back with the pool. */
  private AppendResult notified(AppendResult appended) {
    notifyListeners(appended.globalOffsets());
    return appended;
  }

  /**
   * Wakes the listeners for an append that committed {@code offsets}. The {@link AppendNotifier}
   * sends the NOTIFY later, on a connection of its own. No-op for an append without events.
   */
  private void notifyListeners(List<GlobalOffset> offsets) {
    if (!offsets.isEmpty()) {
      notifier.committed(offsets.getLast());
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>The snapshot's {@code state_type} column stores the state class's <b>simple name</b>, so the
   * state class must be registered in the {@link EventTypeRegistry} under exactly that name, and
   * simple names must be unique across all registered state classes. Both rules are validated here,
   * before anything is written.
   *
   * <p>The write is one conditional upsert: it stores the snapshot only while the stream's {@code
   * snapshot_store} row still has {@code snapshotPurgeGeneration} (or has no row, which inserts one
   * with it). {@link PostgresSnapshotStorePurger} upserts the same row and raises its generation,
   * so the purge and this save are serialized by the primary key and a save from a state loaded
   * before the purge writes nothing. A refused save is logged at INFO and returns {@code false}.
   * The three- and four-argument {@code saveSnapshot} save with generation {@code 0} and throw
   * {@link IllegalStateException} when the stream's snapshot was ever purged (see {@link
   * EventStore#saveSnapshot(StreamId, Version, AggregateState, int)}).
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
    // Validate and serialize (Jackson, including any @Encrypted field KMS/Vault calls) BEFORE
    // acquiring a pooled connection, so a slow crypto round trip never holds a connection the pool
    // could otherwise hand to another caller.
    SnapshotPayload snapshot =
        support.serializeSnapshot(
            state, shownStream, (json, what) -> requireNoNulCharacter(json, what, shownStream));

    int written;
    try {
      written =
          PostgresTransactions.onBorrowed(
              dataSource,
              log,
              "snapshot save",
              conn -> {
                try (var ps = conn.prepareStatement(UPSERT_SNAPSHOT_VERSIONED)) {
                  statementTimeout.applyTo(ps);
                  StreamKeys.bind(ps, 1, streamId);
                  ps.setLong(3, version.value());
                  ps.setString(4, snapshot.stateType());
                  ps.setString(5, snapshot.stateJson());
                  ps.setInt(6, snapshotVersion);
                  ps.setLong(7, snapshotPurgeGeneration);
                  return ps.executeUpdate();
                }
              });
    } catch (SQLException e) {
      throw new EventStoreException("Failed to save snapshot for stream: " + shownStream, e);
    }
    if (written == 0) {
      return support.snapshotNotStored(shownStream, version, snapshotPurgeGeneration);
    }
    return true;
  }

  /**
   * {@inheritDoc}
   *
   * <p>Gap-freedom guarantee: {@code global_offset} is assigned from the gapless commit-ordered
   * counter ({@code global_offset_sequence}) — a committed offset N implies every offset below N is
   * already committed, so the only offset that can ever be missing is the single tail append still
   * holding the counter. This method reads without any visibility gate and, as a defense-in-depth
   * measure, returns only a contiguous run: the expected offset is seeded from the FIRST returned
   * row (a leading gap after {@code afterOffset} is paged over), and the scan stops at the first
   * INTERNAL discontinuity within the page, returning the prefix before it. Under normal operation
   * this never truncates a batch; a hole splits a page but never wedges the stream.
   */
  @Override
  public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
    EventReadPath.requireMaxCount(maxCount);
    Instant started = traced ? Instant.now() : null;
    List<RawEventRow> rawRows;
    try (var conn = dataSource.getConnection();
        var ps = conn.prepareStatement(READ_GLOBAL)) {
      statementTimeout.applyTo(ps);
      ps.setLong(1, afterOffset.value());
      ps.setInt(2, maxCount);
      rawRows = new ArrayList<>();
      // Contiguity guard — runs here, on the raw offsets, BEFORE any decrypt, so the guard's
      // ordering guarantee is unaffected by moving deserialization out of the connection scope.
      // The gapless append serializes offset assignment on the counter row (the reservation
      // UPDATE's row lock is held until the append commits), so a committed offset N proves every
      // offset < N has SETTLED — no lower offset is ever in-flight-and-about-to-commit beneath a
      // committed higher one, and appends never create holes. event_stream can still contain
      // PERMANENT holes, though: offsets skipped by a restore or import that left the counter
      // ahead of the data, or rows deleted out of band. Those offsets will never appear, so the
      // reader must PAGE OVER them, not stall. The expectation is seeded from the FIRST returned
      // row (skipping any gap between the checkpoint and where committed data resumes) and stops
      // only at an INTERNAL discontinuity within the page; the next poll re-seeds from its own
      // first row, so a hole splits a page but never wedges the stream. This cannot strand a
      // still-in-flight lower offset, because the serialized append guarantees none exists below a
      // committed one.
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
    // Deserialize (and decrypt, if any field is @Encrypted) AFTER the connection is released.
    return readPath.readEvents(rawRows, "GLOBAL", started);
  }

  private static final String LAST_GLOBAL_OFFSET =
      "SELECT COALESCE(MAX(global_offset), 0) FROM event_stream";

  /**
   * {@inheritDoc}
   *
   * <p>The highest committed offset. An append reserves its offsets from the single-row {@code
   * global_offset_sequence} counter inside its own transaction and holds that row's lock until it
   * commits, and a rolled-back append returns its reservation, so offsets are committed in the
   * order they are assigned: a committed offset implies every lower one is committed, and the next
   * append reserves only after its predecessor is visible. No event at or below the returned offset
   * becomes readable later.
   */
  @Override
  public GlobalOffset lastGlobalOffset() {
    try (var conn = dataSource.getConnection();
        var ps = conn.prepareStatement(LAST_GLOBAL_OFFSET)) {
      statementTimeout.applyTo(ps);
      try (var rs = ps.executeQuery()) {
        rs.next();
        return GlobalOffset.of(rs.getLong(1));
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read last global offset", e);
    }
  }

  private static final String READ_STREAM =
      "SELECT global_offset, aggregate_type, aggregate_id, version, event_type, payload, metadata,"
          + " schema_version FROM event_stream"
          + " WHERE aggregate_type = ? AND aggregate_id = ? AND version > ? ORDER BY version LIMIT ?";

  @Override
  public List<EventEnvelope> readStream(StreamId streamId, Version afterVersion, int maxCount) {
    Objects.requireNonNull(streamId, "streamId is required");
    EventReadPath.requireMaxCount(maxCount);
    Instant started = traced ? Instant.now() : null;
    List<RawEventRow> rawRows;
    try (var conn = dataSource.getConnection();
        var ps = conn.prepareStatement(READ_STREAM)) {
      statementTimeout.applyTo(ps);
      StreamKeys.bind(ps, 1, streamId);
      ps.setLong(3, afterVersion.value());
      ps.setInt(4, maxCount);
      rawRows = new ArrayList<>();
      try (var rs = ps.executeQuery()) {
        while (rs.next() && rawRows.size() < maxCount) {
          rawRows.add(EventReadPath.readRawRow(rs));
        }
      }
    } catch (SQLException e) {
      throw new EventStoreException("Failed to read stream: " + streamText(streamId), e);
    }
    // Deserialize (and decrypt, if any field is @Encrypted) AFTER the connection is released.
    return readPath.readEvents(rawRows, "STREAM", started);
  }

  /**
   * Rejects serialized JSON containing the Unicode NUL character. PostgreSQL {@code jsonb} cannot
   * store the NUL character in strings — without this check the INSERT fails with an opaque {@code
   * unsupported Unicode escape sequence} SQL error, naming neither the offending data nor the
   * limitation. Failing fast here gives the caller an actionable error instead.
   *
   * @param json the serialized JSON (Jackson escapes NUL as the six characters backslash-u0000)
   * @param what what the JSON represents, for the error message
   * @param shownStream the stream being written, for the error message
   * @throws EventStoreException if the JSON contains a NUL character
   */
  private static void requireNoNulCharacter(String json, String what, String shownStream) {
    if (containsNulEscape(json)) {
      throw new EventStoreException(
          "Serialized "
              + what
              + " for stream '"
              + shownStream
              + "' contains the Unicode NUL character (\\u0000), which PostgreSQL jsonb cannot"
              + " store — remove NUL characters from the data before persisting");
    }
  }

  /**
   * Returns whether the JSON text contains the escape sequence backslash-u0000 (a real NUL
   * character). The six literal characters backslash-u0000 inside a string value are serialized by
   * Jackson as {@code \\u0000} (escaped backslash) and are data, not a NUL — distinguished by
   * counting the consecutive backslashes before {@code u0000}: an odd count is a NUL escape.
   */
  private static boolean containsNulEscape(String json) {
    int idx = json.indexOf("\\u0000");
    while (idx >= 0) {
      int backslashes = 0;
      for (int i = idx; i >= 0 && json.charAt(i) == '\\'; i--) {
        backslashes++;
      }
      if (backslashes % 2 == 1) {
        return true;
      }
      idx = json.indexOf("\\u0000", idx + 1);
    }
    return false;
  }

  /** Builder for PostgresEventStore. */
  public static final class Builder {
    private DataSource dataSource;
    private EventTypeRegistry typeRegistry;
    private CryptoEngine cryptoEngine;
    private List<EventUpcaster> upcasters = List.of();
    private PostgresEventAuditStore eventAuditStore;
    private PostgresOutboxStore outboxStore;
    private OutboxEventMapper outboxEventMapper;
    private PostgresCommandInbox commandInbox;
    private List<SnapshotMigration> migrations;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private StatementTimeout statementTimeout = StatementTimeout.of(StatementTimeout.DEFAULT);
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private int maxConcurrentAppends = AppendPermits.DEFAULT;
    private ObjectMapper objectMapper;

    /** Sets the JDBC data source (required). */
    public Builder dataSource(DataSource ds) {
      this.dataSource = ds;
      return this;
    }

    /** Sets the event/state type registry (required). */
    public Builder typeRegistry(EventTypeRegistry registry) {
      this.typeRegistry = registry;
      return this;
    }

    /**
     * Sets the crypto engine for field-level encryption. Optional only when no registered event or
     * state type carries {@code @Encrypted}; {@link #build()} refuses such a type without one.
     */
    public Builder cryptoEngine(CryptoEngine engine) {
      this.cryptoEngine = engine;
      return this;
    }

    /**
     * Sets event upcasters for schema evolution. Optional; the default is none.
     *
     * @param upcasters the upcasters, empty for none; not {@code null}
     * @return this builder
     */
    public Builder upcasters(List<EventUpcaster> upcasters) {
      this.upcasters = Objects.requireNonNull(upcasters, "upcasters is required");
      return this;
    }

    /**
     * Registers snapshot migrations applied on load (optional). When a stored snapshot's schema
     * version differs from the version the command bus expects, a complete migration chain among
     * these steps upgrades the snapshot in place — only events after the snapshot then replay. A
     * gapped or absent chain discards the snapshot and replays from events, exactly like a plain
     * version mismatch (never a partial migration). Validated at {@link #build()} (no duplicate
     * {@code fromVersion}; {@code toVersion > fromVersion}).
     *
     * @param migrations the migration steps, in any order (may be {@code null} or empty)
     */
    public Builder migrations(List<SnapshotMigration> migrations) {
      this.migrations = migrations;
      return this;
    }

    /** Sets the event audit store for same-transaction audit writes (optional). */
    public Builder eventAuditStore(PostgresEventAuditStore store) {
      this.eventAuditStore = store;
      return this;
    }

    /**
     * Sets the outbox store for same-transaction outbox writes (optional). Must be set together
     * with {@link #outboxEventMapper}; providing only one of the two causes {@link #build()} to
     * throw {@link IllegalStateException}. To write only the entries passed to {@link
     * PostgresEventStore#append(StreamId, List, Version, List)}, set a mapper that returns no
     * entries ({@code event -> List.of()}).
     */
    public Builder outboxStore(PostgresOutboxStore outboxStore) {
      this.outboxStore = outboxStore;
      return this;
    }

    /**
     * Sets the mapper that derives outbox entries from appended events (optional). Must be set
     * together with {@link #outboxStore}; providing only one of the two causes {@link #build()} to
     * throw {@link IllegalStateException}.
     */
    public Builder outboxEventMapper(OutboxEventMapper outboxEventMapper) {
      this.outboxEventMapper = outboxEventMapper;
      return this;
    }

    /** Sets the command inbox for idempotent appends via {@code appendWithKey} (optional). */
    public Builder commandInbox(PostgresCommandInbox commandInbox) {
      this.commandInbox = commandInbox;
      return this;
    }

    /**
     * Sets the metrics collector. The store records its appends' waits for a permit ({@link
     * #maxConcurrentAppends(int)}) and the keyed appends it sends again, and its {@link
     * CryptoShreddingModule} the crypto-redaction signals of the decrypt path (event replay /
     * projection rebuild). Optional; defaults to {@link StreamRuneMetrics#NOOP}.
     *
     * @param metrics the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * Sets the bound on every statement the store runs. Default is 30 seconds: a statement blocked
     * on a lock or running away is cancelled by the server after this long, fails with SQLState
     * {@code 57014} and surfaces as an {@link EventStoreException}, instead of holding its
     * connection indefinitely. Pass {@link Duration#ZERO} to set no bound of the store's own, so
     * the session's {@code statement_timeout} (from the application's pool or database role)
     * applies unchanged.
     *
     * <p>An append transaction carries the bound as {@code SET LOCAL statement_timeout}, which also
     * covers the outbox, inbox and audit writes made in it; the transaction as a whole is bounded
     * one second above it, and an append's waits for a {@link #maxConcurrentAppends(int) permit},
     * for its key and for its saga together by it. Every other statement carries it as its JDBC
     * query timeout. Neither outlives the operation, so the connection goes back to the
     * application's pool exactly as it was borrowed.
     *
     * <p>A positive value shorter than one millisecond is rejected: the bound is a whole number of
     * milliseconds, such a value truncates to {@code 0}, and {@code 0} is PostgreSQL's spelling of
     * "no timeout at all".
     *
     * @param timeout the per-statement bound; {@link Duration#ZERO} sets none
     * @return this builder
     * @throws IllegalArgumentException if timeout is null, negative, positive and shorter than one
     *     millisecond, or longer than 2147483647 ms (the largest {@code statement_timeout})
     */
    public Builder statementTimeout(Duration timeout) {
      this.statementTimeout = StatementTimeout.of(timeout);
      return this;
    }

    /**
     * Sets how many appends of this store, plain and keyed, may be in the database at a time.
     * Default is 4. Every append needs the global offset counter, so more of them would queue
     * there, each with a connection of the pool; further calls wait for a permit instead, in the
     * order they came and before they borrow a connection, at most one {@link
     * #statementTimeout(Duration) statement timeout}. Two stores, also over one pool, each have
     * their own permits.
     *
     * @param permits the number of concurrent appends, at least 1
     * @return this builder
     * @throws IllegalArgumentException if permits is less than 1
     */
    public Builder maxConcurrentAppends(int permits) {
      this.maxConcurrentAppends = AppendPermits.requireValid(permits);
      return this;
    }

    /**
     * The tracing the store starts its spans through when its {@link TracingArea#EVENT_STORE} area
     * is on: {@value TraceAttributes#EVENT_STORE_APPEND} and {@value
     * TraceAttributes#EVENT_STORE_LOAD} with their children, {@value
     * TraceAttributes#EVENT_STORE_SNAPSHOT_SAVE}, and {@value TraceAttributes#EVENT_STORE_READ} for
     * a read that returns events. Optional; defaults to {@link StreamRuneTracing#NOOP}, which
     * traces nothing.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      return this;
    }

    /**
     * Builds the {@link PostgresEventStore}. Requires {@code dataSource} and {@code typeRegistry}.
     * {@code outboxStore} and {@code outboxEventMapper} must be configured together or not at all.
     * Does not touch the database.
     *
     * <p>Without a {@link #cryptoEngine(CryptoEngine) crypto engine}, refuses a registered event or
     * state type that carries {@code @Encrypted} (nested records included), because the store would
     * write those components as plaintext, and refuses a registry that cannot list its types. With
     * an engine it only warns about a property-level Jackson serializer override that would bypass
     * encryption. See {@link PostgresEventStore#create(DataSource, EventTypeRegistry, CryptoEngine,
     * List, StreamRuneMetrics)}.
     *
     * @throws IllegalStateException if exactly one of {@code outboxStore} / {@code
     *     outboxEventMapper} is set, or if no crypto engine is set and a registered event or state
     *     type carries {@code @Encrypted}
     * @throws IllegalArgumentException if {@code typeRegistry} or {@code dataSource} is missing
     * @throws UnsupportedOperationException if no crypto engine is set and the registry does not
     *     implement {@link EventTypeRegistry#registeredTypes()}
     */
    public PostgresEventStore build() {
      return build(true);
    }

    /**
     * {@link #build()} for {@link PostgresEventStoreFactory#create()} and {@link
     * PostgresEventStore#create(DataSource, EventTypeRegistry, CryptoEngine, List,
     * StreamRuneMetrics)}, which have already run the {@code @Encrypted} check ({@link
     * EventAppendSupport#validateCryptoConfig}) before they touched the database; running it again
     * would only repeat its warnings.
     */
    PostgresEventStore buildAfterCryptoCheck() {
      return build(false);
    }

    /**
     * The mapper of events and snapshot states, in place of the one derived from the crypto engine
     * and the metrics. Package-private: tests hand the store a mapper of their own, used as given,
     * and build with {@link #buildAfterCryptoCheck()}, since the check is about the derived mapper;
     * one without the crypto module writes every {@code @Encrypted} component as plaintext.
     */
    Builder objectMapper(ObjectMapper mapper) {
      this.objectMapper = mapper;
      return this;
    }

    private PostgresEventStore build(boolean checkCrypto) {
      if ((outboxStore == null) != (outboxEventMapper == null)) {
        throw new IllegalStateException(
            "outboxStore and outboxEventMapper must be set together (or neither). To write only"
                + " the entries passed to append(..., outboxEntries), set a mapper that returns no"
                + " entries.");
      }
      if (checkCrypto) {
        EventAppendSupport.validateCryptoConfig(typeRegistry, cryptoEngine);
      }
      return new PostgresEventStore(this);
    }
  }
}
