package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SnapshotMigration;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.core.upcasting.UpcasterChain;
import org.streamrune.runtime.GuardedTracing;
import org.streamrune.runtime.jdbc.EventAppendSupport;

/**
 * Factory for {@link PostgresEventStore}: checks the server version, applies and validates the
 * schema, and builds the store on the application's {@link DataSource}.
 *
 * <p>Usage:
 *
 * <pre>{@code
 * var factory = new PostgresEventStoreFactory(dataSource, typeRegistry);
 * PostgresEventStore store = factory.create(); // applies + validates the schema
 * // ...
 * store.close(); // before the DataSource is closed
 * }</pre>
 *
 * <p><b>The DataSource is used as given.</b> The store borrows one connection from {@code
 * dataSource} per operation and returns it when the operation ends. The factory builds no
 * connection pool of its own and changes none of the DataSource's settings, so the application's
 * pool (HikariCP, Agroal, or any other) is the only one to size, and its settings — prepared
 * statement threshold, auto-commit, timeouts — are the ones in force. Hand the factory a pooled
 * DataSource: a plain driver DataSource such as {@code PGSimpleDataSource} opens a new physical
 * connection for every operation. The factory owns nothing that needs closing; closing the
 * DataSource stays with the application that created it. Each store it creates is closed by its
 * owner, before the DataSource: a store in {@link AppendMode#GROUP_COMMIT group-commit mode} holds
 * its batcher thread until then, and {@link PostgresEventStore#close()} costs nothing in {@link
 * AppendMode#SINGLE_FLIGHT single-flight mode}. The {@code StreamRune} facade and the Spring,
 * Quarkus and Micronaut integrations close the stores they create.
 *
 * <p><b>Statement bound.</b> {@link #statementTimeout(Duration)} (30 seconds by default) bounds
 * every statement the store runs, per transaction or per statement, never on the session — see
 * {@link PostgresEventStore.Builder#statementTimeout(Duration)}.
 *
 * <p><b>Network timeout.</b> {@link #create()} reads the standard {@link
 * Connection#getNetworkTimeout()} of one borrowed connection and logs a WARN when it is 0, and,
 * with a statement bound, when it is not above the bound plus one second. The server's timeouts
 * cannot end the client's read on a connection whose peer is gone, and the PostgreSQL driver's TCP
 * keep-alive is off by default: a read that waits for the server's answer after the server
 * acknowledged the batch has nothing TCP would send again, so without a network timeout it may
 * never end, and the append holds its permit as long; in group-commit mode the store's one batcher
 * waits as long, and every append of the store with it. A shorter one cuts the client off while the
 * server may still commit. The check never fails the start.
 *
 * <p><b>final by design.</b> Like every other concrete adapter in this package, this factory is not
 * an extension point: configuration goes through its fluent setters, and behaviour that varies per
 * deployment (crypto engine, upcasters, snapshot migrations, outbox/inbox/audit stores) is injected
 * rather than overridden. Compose or implement {@link EventStoreFactory} directly instead of
 * subclassing.
 */
public final class PostgresEventStoreFactory implements EventStoreFactory {

  private static final Logger log = LoggerFactory.getLogger(PostgresEventStoreFactory.class);

  /** Freezes the one row of the global write lane ({@link #freezeTheLane()}). */
  static final String FREEZE_THE_LANE = "VACUUM (FREEZE) global_offset_lock";

  /**
   * Whether the lane's row is frozen: the table's {@code relfrozenxid} has passed the row's {@code
   * xmin}, which a vacuum sets only once every older row version of the table is frozen.
   */
  static final String LANE_FROZEN =
      "SELECT age(c.relfrozenxid) < age(l.xmin) FROM pg_class c, global_offset_lock l"
          + " WHERE c.oid = 'global_offset_lock'::regclass";

  /**
   * How long, in seconds, a start's {@code VACUUM} of the lane's row may wait for the row's page:
   * the statement's JDBC query timeout.
   */
  static final int FREEZE_BOUND_SECONDS = 2;

  /**
   * How long a start whose {@code VACUUM} froze nothing for want of an older snapshot goes on
   * trying before it reports the row. Replicas that start together on a new database wait for the
   * Flyway lock of the one that creates the row and try it again every second. The schema
   * initialization runs at READ COMMITTED whatever the default isolation is ({@link
   * ReadCommittedDataSource}), so each try takes a new snapshot, and the snapshots older than the
   * row are gone about a second after the baseline commits.
   */
  static final long FREEZE_SETTLE_MILLIS = 3_000;

  /** The pause between two tries of a start's {@code VACUUM} ({@link #FREEZE_SETTLE_MILLIS}). */
  static final long FREEZE_RETRY_PAUSE_MILLIS = 250;

  /**
   * What a connection's network timeout must exceed the statement bound by: the append's {@code
   * transaction_timeout} is this much above the bound.
   */
  static final Duration NETWORK_TIMEOUT_MARGIN = Duration.ofSeconds(1);

  /**
   * Classpath location of the event-store migration series. Deliberately NOT Flyway's default
   * {@code classpath:db/migration} — that belongs to the consuming application; see {@link
   * #initializeSchema()}.
   */
  static final String EVENT_STORE_MIGRATION_LOCATION = "classpath:db/streamrune-migration";

  /**
   * Flyway history table for the event-store series. Deliberately NOT Flyway's default {@code
   * flyway_schema_history}, so the framework's series and the application's never interleave in one
   * table; the crypto series is namespaced the same way.
   */
  static final String EVENT_STORE_HISTORY_TABLE = "flyway_schema_history_streamrune";

  /** Flyway history table for the crypto series, namespaced like the event-store one. */
  static final String CRYPTO_HISTORY_TABLE = "flyway_schema_history_crypto";

  private final DataSource dataSource;
  private final EventTypeRegistry typeRegistry;
  private CryptoEngine cryptoEngine;
  private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
  private List<EventUpcaster> upcasters = List.of();
  private List<SnapshotMigration> snapshotMigrations;
  private PostgresEventAuditStore eventAuditStore;
  private PostgresOutboxStore outboxStore;
  private OutboxEventMapper outboxEventMapper;
  private PostgresCommandInbox commandInbox;
  private boolean autoInitializeSchema = true;
  private boolean validateSchema = true;
  private Duration statementTimeout = StatementTimeout.DEFAULT;
  private StreamRuneTracing tracing = StreamRuneTracing.NOOP;

  /** {@code null} until set: the store's default. */
  private Integer maxConcurrentAppends;

  private AppendMode appendMode = AppendMode.SINGLE_FLIGHT;

  /** Told of every store {@link #create()} builds. */
  private Consumer<PostgresEventStore> created = store -> {};

  /**
   * Creates a new factory.
   *
   * @param dataSource the application's JDBC {@code DataSource}, used as given (required)
   * @param typeRegistry event/state type registry used by {@link PostgresEventStore} (required)
   * @throws IllegalArgumentException if either argument is {@code null}
   */
  public PostgresEventStoreFactory(DataSource dataSource, EventTypeRegistry typeRegistry) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    if (typeRegistry == null) {
      throw new IllegalArgumentException("typeRegistry is required");
    }
    this.dataSource = dataSource;
    this.typeRegistry = typeRegistry;
  }

  /**
   * Initializes the database schema required for the event store using the Flyway migrations
   * shipped at {@link #EVENT_STORE_MIGRATION_LOCATION}, recorded in {@link
   * #EVENT_STORE_HISTORY_TABLE}.
   *
   * <p><b>Why neither is the Flyway default.</b> Flyway's defaults are {@code
   * classpath:db/migration} and {@code flyway_schema_history}, which is exactly where a consuming
   * application puts its OWN migrations (Spring Boot's documented default), and this module
   * declares {@code api(flyway-core)} so Boot's Flyway auto-configuration activates transitively
   * whether or not the application asked for it. Sharing the location merged two independent series
   * into one version namespace — an application {@code V1__} and the framework's {@code V001__} are
   * the same {@code MigrationVersion}, so the run aborted with {@code Found more than one migration
   * with version 1} — and an application that numbered around the collision had its own DDL
   * executed by THIS method, under the framework DataSource and the least-privilege credentials
   * {@code docs/guide/production.md} prescribes. Namespacing both is the same fix the crypto series
   * (below) already carries for the same reason.
   *
   * <p>Refuses a server older than PostgreSQL 17 ({@link UnsupportedServerVersionException}) before
   * the first migration, as {@link #create()} does: an application that provisions the schema with
   * this method and builds the store without the factory never reaches {@code create()}'s check.
   *
   * @return this factory for method chaining
   * @throws UnsupportedServerVersionException if the server is older than PostgreSQL 17
   */
  public PostgresEventStoreFactory initializeSchema() {
    PostgresServerVersion.requireSupported(dataSource);
    migrateSchema();
    return this;
  }

  /**
   * The migrations of {@link #initializeSchema()}, after the caller checked the server version.
   *
   * <p>Both series are resolved before either is applied ({@link ShippedMigrationSeries} looks each
   * script up by name, so this also works in a GraalVM native image): a script missing from the
   * class path is refused with nothing written, instead of leaving the event-store series applied
   * and the crypto series not.
   *
   * <p>The read-model series is not among them: {@link PostgresReadModelStore#create} applies it to
   * the database that holds the read models, which need not be this one.
   */
  private void migrateSchema() {
    // Baselined at 0 like every framework series (see SeriesMigration): the schema may already
    // hold the application's own tables.
    SeriesMigration eventStore =
        SeriesMigration.prepare(
            ShippedMigrationSeries.EVENT_STORE, dataSource, EVENT_STORE_HISTORY_TABLE);
    SeriesMigration crypto = null;
    // When the configured crypto engine needs the shared crypto schema
    // (a Postgres-backed key store, or a durable JDBC tombstone store for KMS/Vault), auto-apply
    // the opt-in crypto migration too — on its OWN Flyway history table so that series (which
    // starts at V001, like the eventstore one) can never collide with it — so erasure works out of
    // the box through the shipped auto-config path, not only after the operator manually adds the
    // location.
    if (cryptoEngine != null && !cryptoEngine.requiredCryptoTables().isEmpty()) {
      // The crypto tables can already exist while
      // flyway_schema_history_crypto does not — the application provisioned them itself (the
      // README's copy-the-DDL route), or a tombstone-only KMS/Vault deployment created
      // forgotten_subjects out of band, or an operator pre-created a custom-named key table. The
      // crypto baseline therefore creates each of its tables only when absent (CREATE TABLE IF NOT
      // EXISTS), so ONE configuration fits every case: baseline "0" (tolerate a non-empty schema,
      // skip nothing) and apply the series. Missing tables are created, present ones are left as
      // they are, and SchemaValidator.validateCryptoTables at create() surfaces any column a
      // pre-provisioned table lacks. No classification of the schema happens here, so no
      // misclassification can record a wrong baseline.
      //
      // Every crypto migration after the baseline must likewise be idempotent and
      // presence-tolerant (IF EXISTS / IF NOT EXISTS): it runs against pre-provisioned schemas that
      // may already be fully current.
      crypto =
          SeriesMigration.prepare(ShippedMigrationSeries.CRYPTO, dataSource, CRYPTO_HISTORY_TABLE);
    }
    eventStore.migrate();
    freezeTheLane();
    if (crypto != null) {
      crypto.migrate();
    }
  }

  /**
   * Freezes the row of {@code global_offset_lock} unless it is frozen already, right after the
   * event-store series was applied, and checks that it was.
   *
   * <p>The row is locked by every append and never updated, so its {@code xmin} only ages; the
   * first anti-wraparound vacuum of the table has to freeze it, which needs the page's cleanup
   * lock, and the appends queued on the row keep that page pinned: under a lane that never idles
   * that vacuum waits. Freezing the row while the table is new takes nothing from anyone; later
   * vacuums find it frozen and need no cleanup lock for it.
   *
   * <p>{@code VACUUM} succeeds without freezing anything when the role does not own the table (it
   * only warns) or when another session of the database holds a snapshot older than the row, so the
   * row is checked before and after: it is frozen once the table's {@code relfrozenxid} has passed
   * the row's {@code xmin}. A {@code VACUUM} that froze nothing without a warning of the server (so
   * the role may vacuum the table, and a snapshot held it back) is run again every {@value
   * #FREEZE_RETRY_PAUSE_MILLIS} ms for up to {@value #FREEZE_SETTLE_MILLIS} ms: replicas that start
   * together on a new database hold such snapshots for about a second after the baseline commits
   * (see {@link #FREEZE_SETTLE_MILLIS}), and a peer that froze the row meanwhile ends the tries as
   * well. A role that does not own the table gets the server's warning and is not made to wait. A
   * row the start did not freeze is tried again by every later start. Any start may meet appends of
   * other instances queued on the row, so the {@code VACUUM} is bounded by {@value
   * #FREEZE_BOUND_SECONDS} seconds. {@code VACUUM} cannot run inside a transaction, so the bound is
   * the statement's JDBC query timeout, a cancel request, which a transaction pooler forwards to
   * the server connection running it: the start sets nothing on the session, which a pooler would
   * leave on a server connection that other clients use. A row still unfrozen, and any failure, the
   * bound included, is logged at WARN with the statement to run, and never fails the start: the
   * lane works with an unfrozen row. The bound is a cancel request the client sends, so a start
   * that is killed while its {@code VACUUM} waits leaves the {@code VACUUM} on the server until the
   * page is free for an instant; it then freezes the row and ends. The connection is put in
   * autocommit for the {@code VACUUM} and given back with its own setting.
   */
  private void freezeTheLane() {
    try (Connection conn = dataSource.getConnection()) {
      if (laneFrozen(conn)) {
        return;
      }
      boolean autoCommit = conn.getAutoCommit();
      conn.setAutoCommit(true);
      boolean frozen;
      try {
        frozen = freezeWhileSnapshotsSettle(conn);
      } finally {
        conn.setAutoCommit(autoCommit);
      }
      if (!frozen) {
        log.warn(
            "The row of global_offset_lock is not frozen: VACUUM froze nothing, because the role"
                + " does not own the table or another session of the database holds an older"
                + " snapshot. The next start tries again; or run '{}' as the owner of the table"
                + " while no long transaction is open",
            FREEZE_THE_LANE);
      }
    } catch (SQLException | RuntimeException e) {
      log.warn(
          "Could not freeze the row of global_offset_lock ({}); the next start tries again, or run"
              + " '{}' once as the owner of the table",
          LogSanitizer.sanitizeFreeText(e.toString()),
          FREEZE_THE_LANE);
    }
  }

  /**
   * Runs {@link #FREEZE_THE_LANE} until the row is frozen, the server skipped the table with a
   * warning, or {@link #FREEZE_SETTLE_MILLIS} have passed; whether the row is frozen.
   */
  private static boolean freezeWhileSnapshotsSettle(Connection conn) throws SQLException {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(FREEZE_SETTLE_MILLIS);
    while (true) {
      boolean skipped = vacuumTheLane(conn);
      if (laneFrozen(conn)) {
        return true;
      }
      if (skipped || System.nanoTime() - deadline >= 0 || !pauseBeforeTheNextTry()) {
        return false;
      }
    }
  }

  /**
   * Runs {@link #FREEZE_THE_LANE} on {@code conn}, in autocommit, bounded by {@link
   * #FREEZE_BOUND_SECONDS}; whether the server warned, as it does when it skips the table because
   * the role does not own it.
   */
  private static boolean vacuumTheLane(Connection conn) throws SQLException {
    try (var st = conn.createStatement()) {
      st.setQueryTimeout(FREEZE_BOUND_SECONDS);
      st.execute(FREEZE_THE_LANE);
      return st.getWarnings() != null;
    }
  }

  /** Waits {@link #FREEZE_RETRY_PAUSE_MILLIS}; {@code false} if the thread was interrupted. */
  private static boolean pauseBeforeTheNextTry() {
    try {
      Thread.sleep(FREEZE_RETRY_PAUSE_MILLIS);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Whether the row of {@code global_offset_lock} is frozen, or there is none to freeze (validation
   * reports a missing row).
   */
  static boolean laneFrozen(Connection conn) throws SQLException {
    try (var st = conn.createStatement();
        var rs = st.executeQuery(LANE_FROZEN)) {
      boolean frozen = !rs.next() || rs.getBoolean(1);
      if (!conn.getAutoCommit()) {
        conn.commit();
      }
      return frozen;
    }
  }

  /**
   * Enables or disables automatic schema initialization. When enabled (default), the schema is
   * automatically created when create() is called.
   *
   * <p>The migration runs on the DataSource as given. Behind a transaction-mode connection pooler
   * (PgBouncer) switch it off and apply the shipped series from a job that connects straight to
   * PostgreSQL: Flyway holds one server connection in its lock transaction and needs a second one
   * for the migration, so a pooler with a single server connection can never complete it, and
   * replicas starting together can starve the one holding the lock (see {@code
   * docs/guide/production.md}).
   *
   * @param autoInitialize true to auto-initialize, false to skip
   * @return this factory for method chaining
   */
  public PostgresEventStoreFactory autoInitializeSchema(boolean autoInitialize) {
    this.autoInitializeSchema = autoInitialize;
    return this;
  }

  /**
   * Enables or disables schema validation after migration. When enabled (default), the schema is
   * validated before creating the EventStore.
   *
   * @param validate true to validate schema, false to skip
   * @return this factory for method chaining
   */
  public PostgresEventStoreFactory validateSchema(boolean validate) {
    this.validateSchema = validate;
    return this;
  }

  /**
   * Sets the bound on every statement the created event store runs. Default is 30 seconds: a
   * statement blocked on a lock or running away is cancelled by the server after this long and the
   * operation fails with an {@code EventStoreException}, instead of holding its connection
   * indefinitely. Pass {@link Duration#ZERO} to set no bound of the store's own, so the session's
   * {@code statement_timeout} (from the application's pool or database role) applies unchanged.
   *
   * <p>The bound is applied per transaction ({@code SET LOCAL statement_timeout}) or per statement
   * (the JDBC query timeout), never on the session, so the connection goes back to the
   * application's pool exactly as it was borrowed — see {@link
   * PostgresEventStore.Builder#statementTimeout(Duration)}.
   *
   * <p>A positive value shorter than one millisecond is rejected rather than accepted: the bound is
   * a whole number of milliseconds, such a value truncates to {@code 0}, and {@code 0} is
   * PostgreSQL's spelling of "no timeout at all" — asking for the tightest bound would remove it.
   *
   * @param timeout the per-statement bound; {@link Duration#ZERO} sets none
   * @return this factory for method chaining
   * @throws IllegalArgumentException if timeout is null, negative, positive and shorter than one
   *     millisecond, or longer than 2147483647 ms (the largest {@code statement_timeout})
   */
  public PostgresEventStoreFactory statementTimeout(Duration timeout) {
    StatementTimeout.of(timeout);
    this.statementTimeout = timeout;
    return this;
  }

  /**
   * Sets how many appends of the created event store, plain and keyed, may be in the database at a
   * time. Default is 4; further calls wait for a permit before they borrow a connection, at most
   * one {@link #statementTimeout(Duration) statement timeout} — see {@link
   * PostgresEventStore.Builder#maxConcurrentAppends(int)}.
   *
   * @param permits the number of concurrent appends, at least 1
   * @return this factory for method chaining
   * @throws IllegalArgumentException if permits is less than 1
   */
  public PostgresEventStoreFactory maxConcurrentAppends(int permits) {
    this.maxConcurrentAppends = AppendPermits.requireValid(permits);
    return this;
  }

  /**
   * Sets how the created event store sends its appends to the database; default is {@link
   * AppendMode#SINGLE_FLIGHT}. See {@link PostgresEventStore.Builder#appendMode(AppendMode)}: in
   * {@link AppendMode#GROUP_COMMIT group-commit mode} the store holds a thread until it is closed,
   * and {@link #maxConcurrentAppends(int)} does not apply.
   *
   * @param appendMode the mode; not {@code null}
   * @return this factory for method chaining
   */
  public PostgresEventStoreFactory appendMode(AppendMode appendMode) {
    this.appendMode = Objects.requireNonNull(appendMode, "appendMode is required");
    return this;
  }

  /** Has {@code listener} told of every store {@link #create()} builds, once it is built. */
  PostgresEventStoreFactory whenCreated(Consumer<PostgresEventStore> listener) {
    this.created = Objects.requireNonNull(listener, "listener is required");
    return this;
  }

  /**
   * The tracing the store starts its spans through when its {@link TracingArea#EVENT_STORE} area is
   * on (see {@link PostgresEventStore.Builder#tracing(StreamRuneTracing)}). Optional; defaults to
   * {@link StreamRuneTracing#NOOP}, which traces nothing.
   *
   * @param tracing the tracing; not {@code null}
   * @return this factory for method chaining
   */
  public PostgresEventStoreFactory tracing(StreamRuneTracing tracing) {
    this.tracing = Objects.requireNonNull(tracing, "tracing is required");
    return this;
  }

  /**
   * Sets the crypto engine for encryption (optional).
   *
   * @param cryptoEngine the crypto engine for encrypted fields
   * @return this factory
   */
  public PostgresEventStoreFactory cryptoEngine(CryptoEngine cryptoEngine) {
    this.cryptoEngine = cryptoEngine;
    return this;
  }

  /**
   * Sets the {@link StreamRuneMetrics} collector. The event store records its appends' waits for a
   * permit ({@link #maxConcurrentAppends(int)}) and their refused flights, and its {@code
   * CryptoShreddingModule} the {@code streamrune.crypto.subject_redacted} / systemic-failure
   * signals of a mass crypto-redaction on the replay/projection decrypt path. Optional; defaults to
   * {@link StreamRuneMetrics#NOOP}.
   *
   * @param metrics the metrics collector; not {@code null}
   * @return this factory for method chaining
   */
  public PostgresEventStoreFactory metrics(StreamRuneMetrics metrics) {
    this.metrics = Objects.requireNonNull(metrics, "metrics is required");
    return this;
  }

  /**
   * Sets the event upcasters for schema evolution. Optional; the default is none.
   *
   * @param upcasters the upcasters, empty for none; not {@code null}
   * @return this factory for method chaining
   */
  public PostgresEventStoreFactory upcasters(List<EventUpcaster> upcasters) {
    this.upcasters = Objects.requireNonNull(upcasters, "upcasters is required");
    return this;
  }

  /**
   * Registers snapshot migrations applied on load (optional). This is the registration point for
   * the {@link SnapshotMigration} SPI: at startup, register the migrations that upgrade old
   * snapshot schema versions to the current one. On load, when a stored snapshot's schema version
   * differs from the expected version, a complete chain among these steps migrates the snapshot in
   * place (only later events replay); a gapped or absent chain discards the snapshot and replays
   * from events. Validated at {@link #create()} (no duplicate {@code fromVersion}; {@code toVersion
   * > fromVersion}).
   *
   * @param snapshotMigrations the migration steps, in any order (may be {@code null} or empty)
   * @return this factory for method chaining
   */
  public PostgresEventStoreFactory snapshotMigrations(List<SnapshotMigration> snapshotMigrations) {
    this.snapshotMigrations = snapshotMigrations;
    return this;
  }

  /**
   * Sets the event audit store for same-transaction audit writes (optional).
   *
   * @param eventAuditStore the event audit store for same-transaction writes
   * @return this factory
   */
  public PostgresEventStoreFactory eventAuditStore(PostgresEventAuditStore eventAuditStore) {
    this.eventAuditStore = eventAuditStore;
    return this;
  }

  /**
   * Sets the outbox store for dual-write async message publishing (optional).
   *
   * @param outboxStore the outbox store for same-transaction writes
   * @return this factory
   */
  public PostgresEventStoreFactory outboxStore(PostgresOutboxStore outboxStore) {
    this.outboxStore = outboxStore;
    return this;
  }

  /**
   * Sets the outbox event mapper for message serialization (optional).
   *
   * @param outboxEventMapper the mapper that derives the outbox entries
   * @return this factory
   */
  public PostgresEventStoreFactory outboxEventMapper(OutboxEventMapper outboxEventMapper) {
    this.outboxEventMapper = outboxEventMapper;
    return this;
  }

  /**
   * Sets the command inbox for idempotent appends via {@code appendWithKey} (optional).
   *
   * @param commandInbox the command inbox for idempotent appends
   * @return this factory
   */
  public PostgresEventStoreFactory commandInbox(PostgresCommandInbox commandInbox) {
    this.commandInbox = commandInbox;
    return this;
  }

  /**
   * Creates the event store: validates the crypto configuration and the upcasters, checks the
   * server version, migrates and validates the schema (each unless switched off), warns of a
   * missing network timeout or one too short for the statement bound, and builds the store on the
   * DataSource as given, with the configured statement bound.
   *
   * @throws IllegalStateException if no crypto engine is set and a registered event or state type
   *     carries {@code @Encrypted}, or if two upcasters are for one event type, one is for a type
   *     the registry does not know or one reports a current version below 1 — checked before the
   *     database is touched; or if the outbox store, the command inbox or the event audit store is
   *     over another database or schema ({@link PostgresEventStore.Builder#build()})
   * @throws UnsupportedOperationException if no crypto engine is set and the registry does not
   *     implement {@link EventTypeRegistry#registeredTypes()}
   * @throws UnsupportedServerVersionException if the PostgreSQL server is older than {@link
   *     PostgresServerVersion#MINIMUM_MAJOR_VERSION} — checked before anything is migrated, and not
   *     switchable with {@link #autoInitializeSchema(boolean)} or {@link #validateSchema(boolean)}
   * @return the event store; its owner closes it ({@link PostgresEventStore#close()})
   * @throws SchemaValidationException if schema validation finds an ERROR-severity issue
   */
  @Override
  public PostgresEventStore create() {
    // Fail fast, before touching the database, if any registered event/state type has an
    // @Encrypted field but no CryptoEngine was configured — otherwise Jackson would silently
    // serialize that field as plaintext (CryptoShreddingModule is only registered on the
    // ObjectMapper when cryptoEngine != null). The same check guards PostgresEventStore.create(...)
    // and PostgresEventStore.builder(); with an engine it still runs, to warn about a
    // property-level Jackson serializer override that would bypass encryption.
    EventAppendSupport.validateCryptoConfig(typeRegistry, cryptoEngine);
    // A bad upcaster set is a configuration error as well.
    new UpcasterChain(upcasters).requireRegistered(typeRegistry);

    // PostgreSQL 17 or newer. Refused before the first migration — an unsupported server is
    // never written to — and independent of the schema flags below, which govern the schema, not
    // the product. Every integration reaches this through the factory.
    PostgresServerVersion.requireSupported(dataSource);

    if (autoInitializeSchema) {
      migrateSchema();
    }

    if (validateSchema) {
      SchemaValidationResult result = SchemaValidator.validate(dataSource);
      // Surface WARNING-severity issues that isValid() intentionally tolerates (e.g. "schema
      // version ahead of expected", "Flyway history table not found"). These are non-fatal but
      // operationally significant — silently discarding them hides real drift, so log each one.
      for (SchemaIssue issue : result.issues()) {
        if (issue.severity() == SchemaIssue.Severity.WARNING) {
          log.warn("Schema validation warning [{}]: {}", issue.table(), issue.message());
        }
      }
      if (!result.isValid()) {
        throw new SchemaValidationException(result);
      }
      // Also validate the crypto-schema tables the active engine requires, with an
      // actionable "apply classpath:db/crypto-migration" message — so a self-managed schema missing
      // that migration fails fast here instead of on the first @Encrypted operation / GDPR forget.
      if (cryptoEngine != null) {
        SchemaValidationResult cryptoResult =
            SchemaValidator.validateCryptoTables(dataSource, cryptoEngine.requiredCryptoTables());
        if (!cryptoResult.isValid()) {
          throw new SchemaValidationException(cryptoResult);
        }
      }
    }

    warnOfAShortNetworkTimeout(dataSource, statementTimeout);

    PostgresEventStore.Builder builder =
        PostgresEventStore.builder()
            .dataSource(dataSource)
            .typeRegistry(typeRegistry)
            .cryptoEngine(cryptoEngine)
            .metrics(metrics)
            .upcasters(upcasters)
            .migrations(snapshotMigrations)
            .eventAuditStore(eventAuditStore)
            .outboxStore(outboxStore)
            .outboxEventMapper(outboxEventMapper)
            .commandInbox(commandInbox)
            .statementTimeout(statementTimeout)
            .appendMode(appendMode)
            .tracing(GuardedTracing.of(tracing, metrics));
    // Only a value set here reaches the builder, so that its WARN for group commit sees only an
    // explicit one.
    if (maxConcurrentAppends != null) {
      builder.maxConcurrentAppends(maxConcurrentAppends);
    }
    PostgresEventStore store = builder.buildAfterCryptoCheck();
    created.accept(store);
    return store;
  }

  /**
   * Logs a WARN when the network timeout of a connection borrowed from {@code dataSource} is 0, or
   * not above {@code statementTimeout} plus {@link #NETWORK_TIMEOUT_MARGIN}. A {@code
   * statementTimeout} of zero sets no bound of the store's own: an append then has no deadline
   * either, so appends that wait for a permit, or for the batcher, behind a hung one wait as long
   * as it does, and only the missing network timeout is warned of, without a number. The timeout is
   * read through the standard {@link Connection#getNetworkTimeout()}, which the PostgreSQL driver
   * answers with its {@code socketTimeout}. The line names the smallest whole number of seconds
   * above the bound plus the margin, since the driver's {@code socketTimeout} is set in seconds; it
   * also says that the setting bounds every statement on the pool. A failure to read the timeout is
   * logged at DEBUG with the exception's type and never fails the start.
   *
   * @param dataSource the application's DataSource
   * @param statementTimeout the store's statement bound
   */
  static void warnOfAShortNetworkTimeout(DataSource dataSource, Duration statementTimeout) {
    int networkTimeout;
    try (Connection connection = dataSource.getConnection()) {
      networkTimeout = connection.getNetworkTimeout();
    } catch (SQLException | RuntimeException e) {
      log.debug(
          "Could not read the network timeout of the event store's connections: {}",
          LogSanitizer.sanitizeFreeText(e.toString()));
      return;
    }
    if (statementTimeout.isZero()) {
      if (networkTimeout == 0) {
        log.warn(
            "The event store's connections have no network timeout and the store sets no"
                + " statement timeout: an append on a dead connection can wait for the server's"
                + " answer for good (the PostgreSQL JDBC driver's TCP keep-alive is off by"
                + " default), and the appends that wait for its permit, or in group-commit mode for"
                + " its batch, wait with it. Set a network timeout (socketTimeout on the PostgreSQL JDBC driver) above the"
                + " longest statement on that pool.");
      }
      return;
    }
    long needed = statementTimeout.plus(NETWORK_TIMEOUT_MARGIN).toMillis();
    long seconds = needed / 1000 + 1;
    if (networkTimeout == 0) {
      log.warn(
          "The event store's connections have no network timeout: an append on a dead connection"
              + " can wait for the server's answer for good (the PostgreSQL JDBC driver's TCP"
              + " keep-alive is off by default): as many such appends as there are permits stop"
              + " every append, and in group-commit mode one such batch does. Set a network"
              + " timeout of at least {} s"
              + " (socketTimeout={} on the PostgreSQL JDBC driver), above the statement timeout"
              + " plus one second; it bounds every statement on that pool, so keep it above the"
              + " longest of them too.",
          seconds,
          seconds);
    } else if (networkTimeout <= needed) {
      log.warn(
          "The event store's connections have a network timeout of {} ms, not above the statement"
              + " timeout plus one second ({} ms): the client can give up on an append the server"
              + " still commits, and its outcome is unknown. Set a network timeout of at least {} s"
              + " (socketTimeout={} on the PostgreSQL JDBC driver); it bounds every statement on"
              + " that pool, so keep it above the longest of them too.",
          networkTimeout,
          needed,
          seconds,
          seconds);
    }
  }

  /**
   * Creates the default read-model store on this factory's DataSource: a {@link
   * PostgresReadModelStore} named {@code postgres}, whose {@link JdbcProjectionRepository} is the
   * repository and the processor and whose checkpoints live in {@code readmodel_checkpoint}, read
   * through {@link PostgresReadModelCheckpoints}. {@link PostgresReadModelStore#checkpointTarget()}
   * is the pair a runner of its {@code TRANSACTIONAL_LOCAL} / {@code EXTERNAL_EFFECT} projections
   * reads and commits through.
   *
   * <p><b>Its own schema series.</b> The store applies the read-model series ({@code
   * db/readmodel-migration}, on its own history table) when this factory's {@link
   * #autoInitializeSchema(boolean) autoInitializeSchema} is on — the same switch as the event-store
   * series — and always validates it, so with the switch off the series must have been applied
   * out-of-band. The read-model tables ({@code <name>_view}) are created on first use.
   *
   * <p><b>Crypto-aware, mirroring the auto-configs.</b> The repository's {@link
   * com.fasterxml.jackson.databind.ObjectMapper} is built from THIS factory's own {@link
   * #cryptoEngine(CryptoEngine) cryptoEngine} and {@link #metrics(StreamRuneMetrics) metrics} via
   * {@link JdbcProjectionRepository#createObjectMapper(CryptoEngine, StreamRuneMetrics)} — the same
   * way the Spring/Quarkus/Micronaut default stores and the saga/DLQ stores build theirs. So when a
   * {@link CryptoEngine} is configured, an {@code @Encrypted} read-model field is ciphertext at
   * rest and within {@code forget(subjectId)} scope. With no {@code cryptoEngine} the mapper is
   * crypto-blind.
   *
   * @return the store, crypto-aware iff this factory has a {@link CryptoEngine}
   * @throws UnsupportedServerVersionException if the server is older than {@link
   *     PostgresServerVersion#MINIMUM_MAJOR_VERSION}
   * @throws SchemaValidationException if the read-model schema is missing or invalid
   */
  public PostgresReadModelStore createReadModelStore() {
    return PostgresReadModelStore.create(
        "postgres",
        dataSource,
        JdbcProjectionRepository.createObjectMapper(cryptoEngine, metrics),
        autoInitializeSchema,
        true);
  }
}
