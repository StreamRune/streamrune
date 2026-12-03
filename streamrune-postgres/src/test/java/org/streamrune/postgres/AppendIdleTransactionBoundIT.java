package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.SagaForwardFenceContract;
import org.streamrune.test.SagaForwardFenceContract.FenceEvent;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * A transaction left idle while it holds a saga's shared fence lock is ended by its own {@code SET
 * LOCAL idle_in_transaction_session_timeout}, so the exclusive lock a saga-row write asks for is
 * granted within that bound: on a direct connection, through a transaction-pooling PgBouncer, and
 * behind a peer that went silent without closing its socket.
 *
 * <p>An append sends its whole transaction at once, so the server waits for its client only when
 * part of that never arrives. Its {@code SET LOCAL transaction_timeout} ends the session then, and
 * with it the lock on the counter row every other append needs.
 *
 * <p>The {@code rawSql_…} methods test PostgreSQL (and the pooler) with the statements the stores
 * run; every wait is observed as elapsed time against the bound, and the end of the idle session is
 * read from {@code pg_stat_activity}.
 */
@Testcontainers
class AppendIdleTransactionBoundIT {

  private static final String DB = "srune";
  private static final String USER = "srune";
  private static final String PASSWORD = "srune";

  private static final Network NETWORK = Network.newNetwork();

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME)
          .withDatabaseName(DB)
          .withUsername(USER)
          .withPassword(PASSWORD)
          .withNetwork(NETWORK)
          .withNetworkAliases("pg");

  /** Transaction pooling, four server connections, SCRAM client auth. */
  @Container
  static final GenericContainer<?> PGBOUNCER =
      new GenericContainer<>(DockerImageName.parse("edoburu/pgbouncer:v1.23.1-p3"))
          .withNetwork(NETWORK)
          .withEnv("DB_HOST", "pg")
          .withEnv("DB_PORT", "5432")
          .withEnv("DB_USER", USER)
          .withEnv("DB_PASSWORD", PASSWORD)
          .withEnv("DB_NAME", DB)
          .withEnv("POOL_MODE", "transaction")
          .withEnv("AUTH_TYPE", "scram-sha-256")
          .withEnv("DEFAULT_POOL_SIZE", "4")
          .withEnv("MAX_CLIENT_CONN", "100")
          .withExposedPorts(5432)
          .dependsOn(PG)
          .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofSeconds(120)));

  private static final SagaType TYPE = SagaType.of("bound.IdleSaga");
  private static final SagaId ID = SagaId.of("idle-saga-1");

  /** The idle bound the raw methods set, and the slack a test allows on top of it. */
  private static final long BOUND_MILLIS = 1_000;

  private static final long SLACK_MILLIS = 1_000;

  /** The application name of the session that is cut off in its flight. */
  private static final String SILENT = "silent-append";

  private static final String LOCK_SHARED =
      "SELECT pg_advisory_xact_lock_shared("
          + SagaFenceLock.CLASS_ID
          + ", "
          + SagaFenceLock.objectId(TYPE, ID)
          + ")";

  private static final String PIN_AND_LOCK_EXCLUSIVE =
      "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; SELECT pg_advisory_xact_lock("
          + SagaFenceLock.CLASS_ID
          + ", "
          + SagaFenceLock.objectId(TYPE, ID)
          + ")";

  private static final String CLAIM =
      "UPDATE saga_state SET status = 'COMPENSATING', version = version + 1, updated_at = NOW(),"
          + " episode_version = version + 1, episode_claimed_at = NOW()"
          + " WHERE saga_id = ? AND saga_type = ? AND version = 1";

  static PGSimpleDataSource direct;

  private final List<Connection> opened = new ArrayList<>();
  private final List<AutoCloseable> closeables = new ArrayList<>();

  @BeforeAll
  static void schema() {
    direct = dataSource(PG.getHost(), PG.getMappedPort(5432), "bound-direct");
    new PostgresEventStoreFactory(direct, NO_EVENTS).create();
  }

  @BeforeEach
  void forwardRow() throws SQLException {
    try (Connection conn = direct.getConnection();
        Statement stmt = conn.createStatement()) {
      stmt.execute("TRUNCATE saga_state, event_stream, command_inbox");
      try (PreparedStatement ps =
          conn.prepareStatement(
              "INSERT INTO saga_state (saga_id, saga_type, status, state_json)"
                  + " VALUES (?, ?, 'RUNNING', '{}'::jsonb)")) {
        ps.setString(1, ID.value());
        ps.setString(2, TYPE.value());
        ps.executeUpdate();
      }
    }
  }

  @AfterEach
  void closeAll() throws Exception {
    for (Connection conn : opened) {
      try {
        conn.close();
      } catch (SQLException _) {
        // a connection the server ended
      }
    }
    opened.clear();
    for (AutoCloseable closeable : closeables) {
      closeable.close();
    }
    closeables.clear();
  }

  // ---------------------------------------------------------------------------------------------
  // the event store
  // ---------------------------------------------------------------------------------------------

  /**
   * The server gets a saga's forward append up to its fence read, or up to its {@code COMMIT}, and
   * then nothing more: the session waits for its client, holding the command's inbox key and the
   * saga's shared fence lock, and in the second case the counter row. The bound of the transaction,
   * one second above the statement timeout, ends the session; the key, the lock and the counter are
   * free again, so the same command through another node, which is sent again until then, commits,
   * and so does a claim of the saga. The append that was cut off fails.
   */
  @ParameterizedTest
  @ValueSource(strings = {"WITH head", "COMMIT"})
  void aFencedAppendCutOffInItsFlightIsEndedAtItsTransactionBound(String notArriving)
      throws Exception {
    CutOffProxy proxy =
        new CutOffProxy(
            PG.getHost(),
            PG.getMappedPort(5432),
            CutOffProxy.beforeParseOfTextStartingWith(notArriving));
    closeables.add(proxy);
    PostgresEventStore silentNode = eventStore(through(proxy), Duration.ofSeconds(1));
    PostgresEventStore otherNode = eventStore(direct, StatementTimeout.DEFAULT);
    IdempotencyKey key = IdempotencyKey.of("saga:" + ID.value() + ":1:0");

    CompletableFuture<IdempotentAppendResult> silent =
        CompletableFuture.supplyAsync(
            () -> fencedAppend(silentNode, key), Thread::startVirtualThread);
    proxy.cutOff().get(10, TimeUnit.SECONDS);
    awaitSilentSession(
        "holding the key and the fence"
            + (notArriving.equals("COMMIT") ? ", and the counter row" : ""),
        " AND EXISTS ("
            + advisoryLock(SagaFenceLock.INBOX_CLASS_ID, SagaFenceLock.objectId(key))
            + " AND l.mode = 'ExclusiveLock') AND EXISTS ("
            + advisoryLock(SagaFenceLock.CLASS_ID, SagaFenceLock.objectId(TYPE, ID))
            + " AND l.mode = 'ShareLock')",
        notArriving.equals("COMMIT"));
    long silentSince = System.nanoTime();
    Connection claimer = open(direct);
    claimer.setAutoCommit(false);
    CompletableFuture<Void> claim =
        CompletableFuture.runAsync(
            () -> {
              try {
                SagaFenceLock.lockExclusive(claimer, TYPE, ID, StatementTimeout.DISABLED);
                claimer.rollback();
              } catch (SQLException e) {
                throw new IllegalStateException(e);
              }
            },
            Thread::startVirtualThread);

    IdempotentAppendResult second = fencedAppend(otherNode, key);

    assertThat(second.alreadyApplied())
        .as("the key was free: the command is stored once")
        .isFalse();
    claim.get(10, TimeUnit.SECONDS);
    assertThat(Duration.ofNanos(System.nanoTime() - silentSince))
        .as("the same command, and the claim")
        .isLessThan(Duration.ofMillis(BOUND_MILLIS + 1_000 + SLACK_MILLIS));
    assertThat(proxy.errorAfterTheCut().get(3, TimeUnit.SECONDS))
        .as("the silent session")
        .isEqualTo("25P04");

    proxy.close();
    Throwable thrown = catchThrowable(() -> silent.get(30, TimeUnit.SECONDS));
    assertThat(thrown).isInstanceOf(ExecutionException.class);
    assertThat(thrown.getCause()).isExactlyInstanceOf(EventStoreException.class);
    assertThat(silentNode.appendPermits().available()).isEqualTo(AppendPermits.DEFAULT);
    assertThat(otherNode.readStream(TARGET, Version.initial(), 10)).hasSize(1);
  }

  /** The server has run everything up to the counter update and the rows, and gets no more. */
  @Test
  void aClientSilentAfterTheCounterUpdate_isEndedAtTheBound() throws Exception {
    aCutOffAppendIsEndedAtItsBound(CutOffProxy.beforeParseOf("COMMIT"), "v1", true);
  }

  @Test
  void aClientSilentAfterTheCounterUpdate_isEndedAtTheBoundInTheMiddleOfAMessage()
      throws Exception {
    aCutOffAppendIsEndedAtItsBound(CutOffProxy.insideParseOf("COMMIT"), "v1", true);
  }

  /** More than the driver's and the server's 8 kB buffers: the server has read a part already. */
  @Test
  void aClientSilentAfterTheCounterUpdate_isEndedAtTheBoundWithAPayloadOver8kB() throws Exception {
    String payload = "v".repeat(100_000);
    aCutOffAppendIsEndedAtItsBound(CutOffProxy.beforeParseOf("COMMIT"), payload, true);
    aCutOffAppendIsEndedAtItsBound(CutOffProxy.insideBindAfter(50_000), payload, false);
  }

  /**
   * A plain append under a statement bound of one second whose client is cut off at {@code cut}:
   * the server ends the session at the bound of the transaction, one second above the statement's,
   * and a second append succeeds within three seconds of the moment the session is seen waiting for
   * its client. The append that was cut off is not stored, and fails as an append whose outcome is
   * unknown.
   *
   * @param holdsTheCounter whether the server had already updated the counter row
   */
  private void aCutOffAppendIsEndedAtItsBound(
      CutOffProxy.Cut cut, String payload, boolean holdsTheCounter) throws Exception {
    CutOffProxy proxy = new CutOffProxy(PG.getHost(), PG.getMappedPort(5432), cut);
    closeables.add(proxy);
    PostgresEventStore silentNode = eventStore(through(proxy), Duration.ofSeconds(1));
    PostgresEventStore otherNode = eventStore(direct, StatementTimeout.DEFAULT);
    StreamId lost = TestStreams.stream("lost-" + UUID.randomUUID());
    StreamId second = TestStreams.stream("second-" + UUID.randomUUID());

    CompletableFuture<?> silent =
        CompletableFuture.supplyAsync(() -> plainAppend(silentNode, lost, payload));
    proxy.cutOff().get(10, TimeUnit.SECONDS);
    awaitSilentSession(
        holdsTheCounter ? "holding the counter row" : "in its transaction", "", holdsTheCounter);
    long cutAt = System.nanoTime();

    assertThat(plainAppend(otherNode, second, "v1").finalVersion()).isEqualTo(new Version(1));

    assertThat(Duration.ofNanos(System.nanoTime() - cutAt))
        .as("the second append")
        .isLessThan(Duration.ofSeconds(3));
    assertThat(proxy.errorAfterTheCut().get(3, TimeUnit.SECONDS))
        .as("the silent session")
        .isEqualTo("25P04");
    assertThat(otherNode.readStream(lost, Version.initial(), 10)).isEmpty();

    proxy.close();
    Throwable thrown = catchThrowable(() -> silent.get(30, TimeUnit.SECONDS));
    assertThat(thrown).isInstanceOf(ExecutionException.class);
    assertThat(thrown.getCause()).isExactlyInstanceOf(EventStoreException.class);
    assertThat(silentNode.appendPermits().available()).isEqualTo(AppendPermits.DEFAULT);
  }

  private static PGSimpleDataSource through(CutOffProxy proxy) {
    PGSimpleDataSource cutOff = new PGSimpleDataSource();
    cutOff.setUrl(proxy.jdbcUrl(DB));
    cutOff.setUser(USER);
    cutOff.setPassword(PASSWORD);
    cutOff.setApplicationName(SILENT);
    cutOff.setSocketTimeout(10);
    return cutOff;
  }

  /**
   * Waits until the server has run what it got of the flight that was cut off. {@link
   * CutOffProxy#cutOff()} says only that the rest is withheld: the statements before the cut may
   * still be on their way to the server, and an append that starts in between takes the locks
   * first.
   *
   * @param what what the session is then seen doing, for the failure's message
   * @param condition more conditions on the row {@code a} of {@code pg_stat_activity}; may be empty
   * @param counter whether the counter row is locked as well
   */
  private static void awaitSilentSession(String what, String condition, boolean counter) {
    // 'active': the server has begun the flight, and has not reached its Sync.
    String silent =
        "SELECT 1 FROM pg_stat_activity a WHERE a.application_name = '"
            + SILENT
            + "' AND a.state = 'active' AND a.xact_start IS NOT NULL"
            + " AND a.wait_event = 'ClientRead'"
            + condition;
    Awaitility.await("the silent session, waiting for its client, " + what)
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(10))
        .until(() -> isAnyRow(silent) && (!counter || counterIsLocked()));
  }

  /** The granted advisory lock of the backend {@code a}, as the start of a query. */
  private static String advisoryLock(int classId, int objectId) {
    return "SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND l.granted"
        + " AND l.locktype = 'advisory' AND l.classid::bigint = "
        + Integer.toUnsignedLong(classId)
        + " AND l.objid::bigint = "
        + Integer.toUnsignedLong(objectId);
  }

  private static boolean isAnyRow(String query) throws SQLException {
    try (Connection conn = direct.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(query)) {
      return rs.next();
    }
  }

  /** Whether another transaction holds the counter row. */
  private static boolean counterIsLocked() throws SQLException {
    return !isAnyRow("SELECT 1 FROM global_offset_sequence FOR UPDATE SKIP LOCKED");
  }

  private static AppendResult plainAppend(PostgresEventStore store, StreamId stream, String value) {
    return store.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream,
                new Version(1),
                SagaForwardFenceContract.EVENT_TYPE,
                new FenceEvent(value))),
        Version.initial());
  }

  // ---------------------------------------------------------------------------------------------
  // PostgreSQL and the pooler themselves
  // ---------------------------------------------------------------------------------------------

  @Test
  void rawSql_anIdleTransactionEndsAtItsSetLocalBound_direct() throws Exception {
    Connection holder = open(dataSource(PG.getHost(), PG.getMappedPort(5432), "idle-direct"));
    anIdleHolderOfTheSharedLockIsEndedAtItsBound(holder, "idle-direct", () -> {});
  }

  @Test
  void rawSql_anIdleTransactionEndsAtItsSetLocalBound_throughPgBouncer() throws Exception {
    Connection holder =
        open(dataSource(PGBOUNCER.getHost(), PGBOUNCER.getMappedPort(5432), "idle-pooled"));
    // A pooled server connection keeps the application name of the last client linked to it, so
    // only the holder's own backend is looked for.
    anIdleHolderOfTheSharedLockIsEndedAtItsBound(holder, null, () -> {});
  }

  @Test
  void rawSql_anIdleTransactionEndsAtItsSetLocalBound_behindABlackHole() throws Exception {
    SilentPeerProxy proxy = new SilentPeerProxy(PG.getHost(), PG.getMappedPort(5432));
    closeables.add(proxy);
    PGSimpleDataSource silent = new PGSimpleDataSource();
    silent.setUrl(proxy.jdbcUrl(DB));
    silent.setUser(USER);
    silent.setPassword(PASSWORD);
    silent.setApplicationName("idle-silent");
    silent.setSocketTimeout(10);
    Connection holder = open(silent);
    anIdleHolderOfTheSharedLockIsEndedAtItsBound(
        holder, "idle-silent", proxy::silenceOpenConnections);
  }

  /**
   * {@code holder} opens a transaction, sets the idle bound, takes the saga's shared fence lock and
   * goes idle; {@code cutOff} then runs. A direct connection asks for the exclusive lock and writes
   * the claim: both are granted within the bound plus the slack, and the holder's backend is gone.
   */
  private void anIdleHolderOfTheSharedLockIsEndedAtItsBound(
      Connection holder, String applicationName, Runnable cutOff) throws Exception {
    holder.setAutoCommit(false);
    int holderPid;
    try (Statement st = holder.createStatement()) {
      st.execute("SET LOCAL idle_in_transaction_session_timeout = " + BOUND_MILLIS);
      try (ResultSet rs = st.executeQuery("SELECT pg_backend_pid()")) {
        rs.next();
        holderPid = rs.getInt(1);
      }
      try (ResultSet rs = st.executeQuery(LOCK_SHARED)) {
        rs.next();
      }
    }
    long idleSince = System.nanoTime();
    cutOff.run();

    Connection claimer = open(dataSource(PG.getHost(), PG.getMappedPort(5432), "claimer"));
    claimer.setAutoCommit(false);
    CompletableFuture<Integer> claimed =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                try (Statement st = claimer.createStatement()) {
                  st.execute(PIN_AND_LOCK_EXCLUSIVE);
                }
                int updated;
                try (PreparedStatement ps = claimer.prepareStatement(CLAIM)) {
                  ps.setString(1, ID.value());
                  ps.setString(2, TYPE.value());
                  updated = ps.executeUpdate();
                }
                claimer.commit();
                return updated;
              } catch (SQLException e) {
                throw new IllegalStateException(e);
              }
            });
    int updated;
    try {
      updated = claimed.get(BOUND_MILLIS + SLACK_MILLIS + 10_000, TimeUnit.MILLISECONDS);
    } finally {
      terminate(holderPid); // a red run leaves no holder behind
    }
    long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - idleSince);
    assertThat(updated).as("the claim writes the row").isEqualTo(1);
    assertThat(elapsed)
        .as("the claim is granted within the idle bound plus the slack")
        .isLessThan(BOUND_MILLIS + SLACK_MILLIS);
    assertThat(backendAlive(holderPid)).as("the idle holder's backend is gone").isFalse();
    if (applicationName != null) {
      assertThat(backendsNamed(applicationName)).as("no backend of " + applicationName).isZero();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // support
  // ---------------------------------------------------------------------------------------------

  private static final StreamId TARGET =
      StreamId.of(AggregateType.of("bound_target"), AggregateId.of("target-1"));

  private static PostgresEventStore eventStore(DataSource source, Duration statementTimeout) {
    return PostgresEventStore.builder()
        .dataSource(source)
        .typeRegistry(FENCE_EVENTS)
        .commandInbox(new PostgresCommandInbox(source))
        .statementTimeout(statementTimeout)
        .build();
  }

  private static IdempotentAppendResult fencedAppend(PostgresEventStore store, IdempotencyKey key) {
    return store.appendWithKey(
        TARGET,
        List.of(
            EventStoreFixture.event(
                TARGET, new Version(1), SagaForwardFenceContract.EVENT_TYPE, new FenceEvent("v1"))),
        Version.initial(),
        key,
        "FenceCommand",
        SagaOrigin.dispatchedBy(TYPE, ID));
  }

  private static final EventTypeRegistry FENCE_EVENTS =
      new EventTypeRegistry() {
        @Override
        public Class<?> resolveEventType(EventType eventType) {
          return FenceEvent.class;
        }

        @Override
        public Class<?> resolveStateType(String stateType) {
          throw new IllegalArgumentException("no snapshots here: " + stateType);
        }

        @Override
        public Collection<Class<?>> registeredTypes() {
          return List.of(FenceEvent.class);
        }
      };

  private static final EventTypeRegistry NO_EVENTS =
      new EventTypeRegistry() {
        @Override
        public Class<?> resolveEventType(EventType eventType) {
          throw new IllegalArgumentException("no events here: " + eventType);
        }

        @Override
        public Class<?> resolveStateType(String stateType) {
          throw new IllegalArgumentException("no snapshots here: " + stateType);
        }

        @Override
        public Collection<Class<?>> registeredTypes() {
          return List.of();
        }
      };

  static PGSimpleDataSource dataSource(String host, int port, String applicationName) {
    PGSimpleDataSource ds = new PGSimpleDataSource();
    ds.setServerNames(new String[] {host});
    ds.setPortNumbers(new int[] {port});
    ds.setDatabaseName(DB);
    ds.setUser(USER);
    ds.setPassword(PASSWORD);
    ds.setApplicationName(applicationName);
    // through a transaction pooler that does not track prepared statements
    ds.setPrepareThreshold(0);
    return ds;
  }

  private Connection open(PGSimpleDataSource source) throws SQLException {
    Connection conn = source.getConnection();
    opened.add(conn);
    return conn;
  }

  private static boolean backendAlive(int pid) throws SQLException {
    try (Connection conn = direct.getConnection();
        PreparedStatement ps =
            conn.prepareStatement("SELECT count(*) FROM pg_stat_activity WHERE pid = ?")) {
      ps.setInt(1, pid);
      try (ResultSet rs = ps.executeQuery()) {
        rs.next();
        return rs.getInt(1) > 0;
      }
    }
  }

  private static int backendsNamed(String applicationName) throws SQLException {
    try (Connection conn = direct.getConnection();
        PreparedStatement ps =
            conn.prepareStatement(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = ?")) {
      ps.setString(1, applicationName);
      try (ResultSet rs = ps.executeQuery()) {
        rs.next();
        return rs.getInt(1);
      }
    }
  }

  private static void terminate(int pid) throws SQLException {
    try (Connection conn = direct.getConnection();
        PreparedStatement ps = conn.prepareStatement("SELECT pg_terminate_backend(?)")) {
      ps.setInt(1, pid);
      ps.executeQuery().close();
    }
  }
}
