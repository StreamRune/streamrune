package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.util.PSQLException;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@link PostgresEventStore#append} as one flight under a permit: a connection is borrowed only
 * with a permit in hand, every exit gives both back, and a failed append says what is known about
 * it: a refusal and a server error that leaves the session alive prove that nothing is stored, a
 * lost session proves nothing and is never a conflict.
 */
@Testcontainers
@Timeout(60)
class PostgresEventStorePlainAppendIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("plain_append");

  private static final EventType TYPE = new EventType("TestEvent");

  record TestEvent(String value) implements DomainEvent {}

  /** An event whose JSON serialization always fails: its one property throws. */
  static final class Unserializable implements DomainEvent {
    public String getBoom() {
      throw new IllegalStateException("cannot serialize");
    }
  }

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(TYPE, TestEvent.class)
          .registerEvent(Unserializable.class)
          .build();

  private static final StreamId X = TestStreams.stream("x");

  static PGSimpleDataSource real;

  private RecordingDataSource recorder;

  @BeforeAll
  static void schema() {
    real = new PGSimpleDataSource();
    real.setUrl(PG.getJdbcUrl());
    real.setUser(PG.getUsername());
    real.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(real, TYPES).create();
  }

  @BeforeEach
  void freshTables() throws SQLException {
    execute(
        "TRUNCATE event_stream, command_inbox, outbox_events, event_audit_log",
        "UPDATE global_offset_sequence SET next_value = 0");
    recorder = new RecordingDataSource(real);
  }

  @AfterEach
  void noConnectionIsLeft() {
    assertThat(recorder.openConnections()).isZero();
  }

  // ---------------------------------------------------------------- permits and connections

  @ParameterizedTest
  @ValueSource(ints = {AppendPermits.DEFAULT, 1, 7})
  void aConnectionIsBorrowedOnlyWithAPermit(int permits) throws Exception {
    AtomicInteger borrowed = new AtomicInteger();
    PostgresEventStore[] store = new PostgresEventStore[1];
    DataSource counting =
        Borrowing.forAppends(
            recorder,
            source -> {
              assertThat(store[0].appendPermits().available()).isLessThan(permits);
              borrowed.incrementAndGet();
              return source.getConnection();
            });
    PostgresEventStore.Builder builder = builder(counting);
    if (permits != AppendPermits.DEFAULT) {
      builder.maxConcurrentAppends(permits);
    }
    store[0] = builder.build();
    assertThat(store[0].appendPermits().available()).isEqualTo(permits);
    borrowed.set(0);

    int threads = 32;
    List<Future<AppendResult>> appends = new ArrayList<>();
    try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
      try (Connection holder = counterHeld()) {
        for (int i = 0; i < threads; i++) {
          StreamId stream = TestStreams.stream("s" + i);
          appends.add(pool.submit(() -> append(store[0], stream, 0)));
        }
        // Every append has started: the ones with a permit wait for the counter row.
        await().until(() -> store[0].appendPermits().waiting() == threads - permits);
        await().until(() -> recorder.openConnections() == permits);
        assertThat(borrowed).hasValue(permits);
      }
      for (Future<AppendResult> append : appends) {
        append.get(30, TimeUnit.SECONDS);
      }
    }

    assertThat(borrowed).hasValue(threads);
    assertThat(store[0].appendPermits().available()).isEqualTo(permits);
    assertThat(rows("SELECT max(global_offset) FROM event_stream"))
        .containsExactly(Integer.toString(threads));
  }

  @Test
  void aPermitThatDoesNotComeFreeInTime_failsTheAppendBeforeItBorrows() {
    PostgresEventStore store =
        builder(recorder).maxConcurrentAppends(1).statementTimeout(Duration.ofMillis(50)).build();
    store.appendPermits().acquire(AppendDeadline.start(StatementTimeout.DISABLED), "holder");
    recorder.clear();

    assertThatThrownBy(() -> append(store, X, 0))
        .isExactlyInstanceOf(StoreBusyException.class)
        .hasMessage("Append to stream 'test:x' gave up after 50 ms waiting for an append permit");

    assertThat(recorder.transcript()).isEmpty();
    store.appendPermits().release();
    assertThat(append(store, X, 0).finalVersion()).isEqualTo(new Version(1));
    assertThat(store.appendPermits().available()).isEqualTo(1);
  }

  @Test
  void anInterruptedWaitForAPermit_failsTheAppendBeforeItBorrows() throws Exception {
    PostgresEventStore store = builder(recorder).maxConcurrentAppends(1).build();
    store.appendPermits().acquire(AppendDeadline.start(StatementTimeout.DISABLED), "holder");
    recorder.clear();
    Throwable[] thrown = new Throwable[1];
    boolean[] flag = new boolean[1];
    Thread waiter =
        Thread.ofVirtual()
            .start(
                () -> {
                  thrown[0] = catchThrowable(() -> append(store, X, 0));
                  flag[0] = Thread.currentThread().isInterrupted();
                });
    await().until(() -> store.appendPermits().waiting() == 1);

    waiter.interrupt();
    waiter.join();

    assertThat(thrown[0])
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Append to stream 'test:x' was interrupted waiting for an append permit");
    assertThat(flag[0]).as("the interrupt is kept").isTrue();
    assertThat(recorder.transcript()).isEmpty();
    store.appendPermits().release();
    assertThat(store.appendPermits().available()).isEqualTo(1);
  }

  @Test
  void refusedAppendsGiveTheirPermitsBack() throws Exception {
    PostgresEventStore store = wired(recorder);
    int threads = 32;
    List<Future<Throwable>> outcomes = new ArrayList<>();
    try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int i = 0; i < threads; i++) {
        StreamId stream = TestStreams.stream("s" + i);
        long expected = i % 2 == 0 ? 0 : 5;
        outcomes.add(pool.submit(() -> catchThrowable(() -> append(store, stream, expected))));
      }
      for (int i = 0; i < threads; i++) {
        Throwable thrown = outcomes.get(i).get(30, TimeUnit.SECONDS);
        if (i % 2 == 0) {
          assertThat(thrown).isNull();
        } else {
          assertThat(thrown).isExactlyInstanceOf(OptimisticLockException.class);
        }
      }
    }

    assertStored(threads / 2, store);
  }

  @Test
  void anEmptyAppendTakesNoPermit() {
    PostgresEventStore store =
        builder(recorder).maxConcurrentAppends(1).statementTimeout(Duration.ofSeconds(1)).build();
    store.appendPermits().acquire(AppendDeadline.start(StatementTimeout.DISABLED), "holder");

    assertThat(store.append(X, List.of(), new Version(1)).finalVersion()).isEqualTo(new Version(1));
  }

  @Test
  void thePermitWaitIsRecordedOncePerAppend() {
    RecordingStreamRuneMetrics metrics = new RecordingStreamRuneMetrics();
    PostgresEventStore store = builder(recorder).metrics(metrics).build();

    append(store, X, 0);
    assertThatThrownBy(() -> append(store, X, 0)).isInstanceOf(OptimisticLockException.class);

    assertThat(metrics.count(MetricNames.EVENTS_APPEND_PERMIT_WAIT)).isEqualTo(2);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
  void fewerThanOnePermitIsRefused(int permits) {
    PostgresEventStore.Builder builder = PostgresEventStore.builder();
    PostgresEventStoreFactory factory = new PostgresEventStoreFactory(real, TYPES);
    String message = "maxConcurrentAppends must be at least 1; got: " + permits;

    assertThatThrownBy(() -> builder.maxConcurrentAppends(permits))
        .isExactlyInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
    assertThatThrownBy(() -> factory.maxConcurrentAppends(permits))
        .isExactlyInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  @Test
  void theFactoryHandsThePermitsToTheStore() {
    var nine =
        (PostgresEventStore)
            new PostgresEventStoreFactory(real, TYPES).maxConcurrentAppends(9).create();
    var untouched = (PostgresEventStore) new PostgresEventStoreFactory(real, TYPES).create();

    assertThat(nine.appendPermits().available()).isEqualTo(9);
    assertThat(untouched.appendPermits().available()).isEqualTo(AppendPermits.DEFAULT);
  }

  // ---------------------------------------------------------------- interrupts

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aThreadThatIsInterruptedBeforeItsAppend(boolean virtual) throws Exception {
    PostgresEventStore store = wired(recorder);

    AppendingThread append =
        new AppendingThread(
            virtual,
            () -> {
              Thread.currentThread().interrupt();
              return append(store, X, 0);
            });
    append.join();

    append.assertStored(store);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aThreadThatIsInterruptedBetweenItsLoadAndItsAppend(boolean virtual) throws Exception {
    PostgresEventStore store = wired(recorder);

    AppendingThread append =
        new AppendingThread(
            virtual,
            () -> {
              assertThat(store.load(X).version()).isEqualTo(Version.initial());
              Thread.currentThread().interrupt();
              return append(store, X, 0);
            });
    append.join();

    append.assertStored(store);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aThreadThatIsInterruptedWhileItsAppendWaitsForTheCounter(boolean virtual) throws Exception {
    PostgresEventStore store = wired(recorder);

    AppendingThread append;
    try (Connection holder = counterHeld()) {
      append = new AppendingThread(virtual, () -> append(store, X, 0));
      await().until(() -> !rows("SELECT 1 FROM pg_locks WHERE NOT granted").isEmpty());
      for (int i = 0; i < 3; i++) {
        append.thread.interrupt();
        assertThat(append.thread.join(Duration.ofMillis(50))).as("ended").isFalse();
      }
    }
    append.join();

    append.assertStored(store);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anInterruptedThreadWhoseAppendIsRefused(boolean virtual) throws Exception {
    PostgresEventStore store = wired(recorder);

    AppendingThread append =
        new AppendingThread(
            virtual,
            () -> {
              Thread.currentThread().interrupt();
              return append(store, X, 4);
            });
    append.join();

    assertThat(append.thrown)
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:x': expected version 4 but actual head is 0");
    assertThat(append.flag).as("the interrupt is kept").isTrue();
    assertStored(0, store);
  }

  /** An append on a thread of its own, and the interrupt status it left there. */
  private static final class AppendingThread {

    private final Thread thread;
    private AppendResult result;
    private Throwable thrown;
    private boolean flag;

    AppendingThread(boolean virtual, Callable<AppendResult> append) {
      Thread.Builder builder = virtual ? Thread.ofVirtual() : Thread.ofPlatform();
      thread =
          builder.start(
              () -> {
                thrown = catchThrowable(() -> result = append.call());
                flag = Thread.currentThread().isInterrupted();
              });
    }

    void join() throws InterruptedException {
      assertThat(thread.join(Duration.ofSeconds(30))).isTrue();
    }

    void assertStored(PostgresEventStore store) throws SQLException {
      assertThat(thrown).isNull();
      assertThat(result.finalVersion()).isEqualTo(new Version(1));
      assertThat(flag).as("the interrupt is kept").isTrue();
      PostgresEventStorePlainAppendIT.assertStored(1, store);
    }
  }

  // ---------------------------------------------------------------- pools and proxies

  /** Asking the connection first whether it may commit costs no round trip. */
  @Test
  void oneSyncPerAppend() throws Exception {
    try (var proxy = new SyncCountingProxy(PG.getHost(), PG.getMappedPort(5432))) {
      PGSimpleDataSource counted = new PGSimpleDataSource();
      counted.setUrl(proxy.jdbcUrl(PG.getDatabaseName()));
      counted.setUser(PG.getUsername());
      counted.setPassword(PG.getPassword());
      try (Connection conn = counted.getConnection()) {
        boolean[] started = new boolean[1];
        PostgresEventStore store =
            wired(
                Borrowing.forAppends(
                    recorder,
                    source -> started[0] ? Borrowing.keptOpen(conn) : source.getConnection()));
        started[0] = true;
        for (int version = 0; version < 12; version++) {
          long syncs = proxy.syncs();
          int queries = proxy.queries().size();
          long described = proxy.statementDescribes();

          append(store, X, version);

          assertThat(proxy.statementDescribes() - described).isZero();
          assertThat(proxy.syncs() - syncs).isEqualTo(1);
          assertThat(proxy.queries().subList(queries, proxy.queries().size()))
              .containsExactly("BEGIN");
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aPoolOfEitherAutoCommitMode(boolean autoCommit) throws SQLException {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setAutoCommit(autoCommit);
    config.setMaximumPoolSize(1);
    try (HikariDataSource pool = new HikariDataSource(config)) {
      PostgresEventStore store = wired(pool);

      append(store, X, 0);
      assertThatThrownBy(() -> append(store, X, 0)).isInstanceOf(OptimisticLockException.class);
      append(store, X, 1);

      assertThat(rows("SELECT version FROM event_stream ORDER BY version"))
          .containsExactly("1", "2");
      assertThat(rows("SELECT count(*) FROM outbox_events")).containsExactly("2");
      assertThat(rows("SELECT count(*) FROM event_audit_log")).containsExactly("2");
      try (Connection conn = pool.getConnection()) {
        assertThat(conn.getAutoCommit()).isEqualTo(autoCommit);
        assertThat(rows(conn, "SELECT pg_current_xact_id_if_assigned()::text"))
            .as("no transaction is left open")
            .containsExactly((String) null);
        conn.setAutoCommit(autoCommit);
      }
      assertThat(store.appendPermits().available()).isEqualTo(AppendPermits.DEFAULT);
    }
  }

  @Test
  void aConnectionThatCannotBeUnwrapped() throws SQLException {
    PostgresEventStore store =
        wired(
            Borrowing.forAppends(
                recorder, source -> Borrowing.refusingUnwrap(source.getConnection())));

    AppendResult result = append(store, X, 0);

    assertThat(result.globalOffsets()).containsExactly(GlobalOffset.of(1));
    assertThat(result.finalVersion()).isEqualTo(new Version(1));
    assertThat(rows("SELECT global_offset FROM event_stream")).containsExactly("1");
    assertThat(rows("SELECT count(*) FROM outbox_events")).containsExactly("1");
    assertThat(rows("SELECT count(*) FROM event_audit_log")).containsExactly("1");
    assertThatThrownBy(() -> append(store, X, 3))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:x': expected version 3 but actual head is 1");
    assertThat(store.appendPermits().available()).isEqualTo(AppendPermits.DEFAULT);
  }

  /** Where the connection leads is decided by the thread that appends. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aConnectionFetchedAtItsFirstStatement_isTheCallers(boolean virtual) throws Exception {
    execute("DROP SCHEMA IF EXISTS tenant CASCADE", "CREATE SCHEMA tenant");
    PGSimpleDataSource tenant = new PGSimpleDataSource();
    tenant.setUrl(PG.getJdbcUrl());
    tenant.setUser(PG.getUsername());
    tenant.setPassword(PG.getPassword());
    tenant.setCurrentSchema("tenant");
    new PostgresEventStoreFactory(tenant, TYPES).create();
    ThreadLocal<DataSource> route = ThreadLocal.withInitial(() -> recorder);
    PostgresEventStore store =
        wired(
            Borrowing.forAppends(recorder, _ -> Borrowing.lazy(() -> route.get().getConnection())));

    AppendingThread append =
        new AppendingThread(
            virtual,
            () -> {
              route.set(tenant);
              return append(store, X, 0);
            });
    append.join();

    assertThat(append.thrown).isNull();
    assertThat(rows("SELECT count(*) FROM tenant.event_stream")).containsExactly("1");
    assertThat(rows("SELECT count(*) FROM tenant.outbox_events")).containsExactly("1");
    assertStored(0, store);
  }

  // ---------------------------------------------------------------- refused: nothing is stored

  @Test
  void aVersionConflict() throws SQLException {
    PostgresEventStore store = wired(recorder);
    for (int version = 0; version < 3; version++) {
      append(store, X, version);
    }

    assertThatThrownBy(() -> append(store, X, 1))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:x': expected version 1 but actual head is 3")
        .hasNoCause();

    assertStored(3, store);
  }

  /** The head is checked before the counter is taken: a refused append never waits for it. */
  @Test
  void aVersionConflict_isRefusedWhileTheCounterIsHeld() throws SQLException {
    PostgresEventStore store = wired(recorder, Duration.ofSeconds(3));
    append(store, X, 0);
    append(store, X, 1);
    try (Connection holder = counterHeld()) {
      assertThatThrownBy(() -> append(store, X, 1))
          .isExactlyInstanceOf(OptimisticLockException.class)
          .hasMessage(
              "Version conflict on stream 'test:x': expected version 1 but actual head is 2")
          .hasNoCause();
    }

    assertStored(2, store);
  }

  @Test
  void aCounterBehindTheStoredOffsets() throws SQLException {
    PostgresEventStore store = wired(recorder);
    append(store, X, 0);
    execute("UPDATE global_offset_sequence SET next_value = 0");

    assertThatThrownBy(() -> append(store, X, 1))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessageStartingWith("global_offset collision while appending to stream 'test:x'");

    assertStored(1, store);
  }

  /** The audit key is no version conflict: no reload resolves it. */
  @Test
  void anEventIdThatIsAuditedAlready() throws SQLException {
    PostgresEventStore store = wired(recorder);
    EventEnvelope event = event(X, 1);
    store.append(X, List.of(event), Version.initial());
    StreamId other = TestStreams.stream("other");

    Throwable thrown = catchThrowable(() -> store.append(other, List.of(event), Version.initial()));

    assertThat(thrown)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to append events to stream: test:other");
    assertThat(thrown.getCause()).hasMessageContaining("event_audit_log_event_id_key");
    assertStored(1, store);
  }

  @Test
  void aStatementThatRunsIntoItsBound() throws SQLException {
    PostgresEventStore store = wired(recorder, Duration.ofMillis(500));
    try (Connection holder = counterHeld()) {
      Throwable thrown = catchThrowable(() -> append(store, X, 0));

      assertThat(thrown)
          .isExactlyInstanceOf(EventStoreException.class)
          .hasMessage("Failed to append events to stream: test:x");
      assertThat(thrown.getCause())
          .isInstanceOfSatisfying(
              PSQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("57014"));
    }
    assertStored(0, store);
    append(store, X, 0);
  }

  @Test
  void anEventThatCannotBeSerialized_borrowsNothing() throws SQLException {
    PostgresEventStore store = wired(recorder);
    recorder.clear();

    assertThatThrownBy(
            () ->
                store.append(
                    X,
                    List.of(
                        EventStoreFixture.event(
                            X,
                            new Version(1),
                            new EventType("Unserializable"),
                            new Unserializable())),
                    Version.initial()))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to serialize event for stream: test:x");

    assertThat(recorder.transcript()).isEmpty();
    assertStored(0, store);
  }

  @Test
  void anOutboxEntryWithoutItsStream_borrowsNothing() throws SQLException {
    PostgresEventStore store = wired(recorder);
    recorder.clear();
    OutboxEntry noStream = OutboxEntry.pending(OutboxEntryId.of("e"), "{}", "T");

    assertThatThrownBy(
            () -> store.append(X, List.of(event(X, 1)), Version.initial(), List.of(noStream)))
        .isExactlyInstanceOf(org.streamrune.core.outbox.OutboxOrderingViolationException.class);

    assertThat(recorder.transcript()).isEmpty();
    assertStored(0, store);
  }

  @Test
  void aConnectionThatCannotBeBorrowed() throws SQLException {
    boolean[] down = new boolean[1];
    PostgresEventStore store =
        wired(
            Borrowing.forAppends(
                recorder,
                source -> {
                  if (down[0]) {
                    throw new SQLException("no connection", "08001");
                  }
                  return source.getConnection();
                }));
    down[0] = true;

    Throwable thrown = catchThrowable(() -> append(store, X, 0));

    assertThat(thrown)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to append events to stream: test:x");
    assertThat(thrown.getCause()).hasMessage("no connection");
    down[0] = false;
    assertStored(0, store);
  }

  @Test
  void anErrorFromTheBorrow_keepsNoPermit() throws SQLException {
    boolean[] down = new boolean[1];
    PostgresEventStore store =
        wired(
            Borrowing.forAppends(
                recorder,
                source -> {
                  if (down[0]) {
                    throw new AssertionError("injected");
                  }
                  return source.getConnection();
                }));
    down[0] = true;

    assertThatThrownBy(() -> append(store, X, 0))
        .isExactlyInstanceOf(AssertionError.class)
        .hasMessage("injected");
    down[0] = false;
    assertStored(0, store);
  }

  /** Asked before its first statement, such a connection refuses nothing. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aConnectionFetchedAtItsFirstStatement_inATransactionItsOwnerEnds(boolean virtual)
      throws Exception {
    execute("CREATE TABLE IF NOT EXISTS app_work (id INT)", "TRUNCATE app_work");
    boolean[] enlisted = new boolean[1];
    PostgresEventStore store =
        wired(
            Borrowing.forAppends(
                recorder,
                source ->
                    enlisted[0]
                        ? Borrowing.lazy(() -> Borrowing.refusingCommit(withAppWork(source)))
                        : source.getConnection()));
    enlisted[0] = true;

    AppendingThread append = new AppendingThread(virtual, () -> append(store, X, 0));
    append.join();

    assertThat(append.thrown)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to append events to stream: test:x");
    assertThat(append.thrown.getCause())
        .hasMessage("Attempting to commit while taking part in a transaction");
    assertThat(rows("SELECT id FROM app_work")).isEmpty();
    enlisted[0] = false;
    assertStored(0, store);
  }

  /** A connection of {@code source} with an open transaction that wrote to {@code app_work}. */
  private static Connection withAppWork(DataSource source) throws SQLException {
    Connection conn = source.getConnection();
    conn.setAutoCommit(false);
    try (var st = conn.createStatement()) {
      st.execute("INSERT INTO app_work VALUES (1)");
    }
    return conn;
  }

  /** The append's own writes would be committed together with what the owner did before it. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aConnectionInATransactionItsOwnerEnds(boolean earlierWork) throws SQLException {
    execute("CREATE TABLE IF NOT EXISTS app_work (id INT)", "TRUNCATE app_work");
    boolean[] enlisted = new boolean[1];
    PostgresEventStore store =
        wired(
            Borrowing.forAppends(
                recorder,
                source -> {
                  if (!enlisted[0]) {
                    return source.getConnection();
                  }
                  return Borrowing.refusingCommit(
                      earlierWork ? withAppWork(source) : source.getConnection());
                }));
    enlisted[0] = true;

    Throwable thrown = catchThrowable(() -> append(store, X, 0));

    assertThat(thrown)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to append events to stream: test:x");
    assertThat(thrown.getCause())
        .hasMessage("Attempting to commit while taking part in a transaction");
    assertThat(rows("SELECT id FROM app_work")).isEmpty();
    enlisted[0] = false;
    assertStored(0, store);
  }

  @Test
  void anAuditTimeThatCannotBeStored() throws SQLException {
    PostgresEventStore store = wired(recorder);
    EventEnvelope event = event(X, 1, new TestEvent("v1"), Instant.MAX);

    Throwable thrown = catchThrowable(() -> store.append(X, List.of(event), Version.initial()));

    assertThat(thrown)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to save event audit entries")
        .hasCauseExactlyInstanceOf(ArithmeticException.class);
    assertThat(recorder.transcript())
        .containsOnlyOnce("#1 rollback")
        .doesNotContain("#1 commit")
        .endsWith("#1 rollback", "#1 autoCommit=true", "#1 close");
    assertStored(0, store);
  }

  /** The failed close is suppressed under the append's own failure. */
  @Test
  void aRefusedAppendWhoseConnectionFailsToClose() throws SQLException {
    PostgresEventStore store = wired(recorder);
    recorder.failNextClose(new SQLException("injected close failure"));

    Throwable thrown = catchThrowable(() -> append(store, X, 4));

    assertThat(thrown)
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:x': expected version 4 but actual head is 0");
    assertThat(thrown.getSuppressed()).singleElement().isInstanceOf(SQLException.class);
    assertStored(0, store);
  }

  // ---------------------------------------------------------------- the outcome is unknown

  /** Committed, and the answer is lost: a failure, and the repeated append is refused. */
  @Test
  void anAppendWhoseAnswerIsLost_isNoConflict_andItsRepetitionIsRefused() throws SQLException {
    PostgresEventStore store = wired(recorder);
    EventEnvelope event = event(X, 1);
    recorder.failNextCommitAfterItCommitted();

    assertThatThrownBy(() -> store.append(X, List.of(event), Version.initial()))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to append events to stream: test:x");

    assertStored(1, store);
    assertThatThrownBy(() -> store.append(X, List.of(event), Version.initial()))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:x': expected version 0 but actual head is 1");
    assertStored(1, store);
  }

  /** The server ends the session inside the append: nothing is stored, and a new append is. */
  @Test
  void aSessionTheServerEnded_isNoConflict_andItsRepetitionAppends() throws Exception {
    try (HikariDataSource pool = hikari("ended-append")) {
      PostgresEventStore store = wired(pool);
      EventEnvelope event = event(X, 1);
      Throwable thrown;
      try (Connection holder = counterHeld();
          var executor = Executors.newVirtualThreadPerTaskExecutor()) {
        Future<Throwable> failed =
            executor.submit(
                () -> catchThrowable(() -> store.append(X, List.of(event), Version.initial())));
        await().until(() -> !rows("SELECT 1 FROM pg_locks WHERE NOT granted").isEmpty());
        execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                + " WHERE application_name = 'ended-append' AND wait_event_type = 'Lock'");
        thrown = failed.get(10, TimeUnit.SECONDS);
      }

      assertThat(thrown)
          .isExactlyInstanceOf(EventStoreException.class)
          .hasMessage("Failed to append events to stream: test:x");
      assertThat(thrown.getCause())
          .as("the server's reason is not hidden by the failed rollback")
          .isInstanceOfSatisfying(
              SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("57P01"));
      assertStored(0, store);
      store.append(X, List.of(event), Version.initial());
      assertStored(1, store);
    }
  }

  /** As above, ended by the transaction's own bound: the statement and the commit both dawdle. */
  @Test
  void aTransactionThatRunsIntoItsBound_isNoConflict() throws Exception {
    execute(
        "CREATE FUNCTION doze() RETURNS trigger LANGUAGE plpgsql AS"
            + " 'BEGIN PERFORM pg_sleep(2.2); RETURN NEW; END'",
        "CREATE TRIGGER doze BEFORE INSERT ON event_stream"
            + " FOR EACH STATEMENT EXECUTE FUNCTION doze()",
        "CREATE CONSTRAINT TRIGGER doze_commit AFTER INSERT ON event_stream"
            + " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION doze()");
    try (HikariDataSource pool = hikari("bounded-append")) {
      PostgresEventStore store = wired(pool, Duration.ofSeconds(3));
      Throwable thrown = catchThrowable(() -> append(store, X, 0));

      assertThat(thrown)
          .isExactlyInstanceOf(EventStoreException.class)
          .hasMessage("Failed to append events to stream: test:x");
      assertThat(thrown.getCause())
          .isInstanceOfSatisfying(
              SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("25P04"));
      assertStored(0, store);
    } finally {
      execute("DROP FUNCTION doze() CASCADE");
    }
  }

  // ---------------------------------------------------------------- an Error

  /** The flight is prepared, then the JVM fails: the Error is the caller's, nothing is stored. */
  @Test
  void anErrorWhileTheFlightIsBound() throws SQLException {
    PostgresEventStore store =
        wired(Borrowing.forAppends(recorder, source -> failingArrays(source.getConnection())));

    assertThatThrownBy(() -> append(store, X, 0))
        .isExactlyInstanceOf(AssertionError.class)
        .hasMessage("injected array failure");

    assertThat(recorder.transcript())
        .containsOnlyOnce("#1 rollback")
        .doesNotContain("#1 commit")
        .endsWith("#1 rollback", "#1 autoCommit=true", "#1 close");
    assertStored(0, store);
  }

  private static Connection failingArrays(Connection real) {
    return (Connection)
        Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              if ("prepareStatement".equals(method.getName())) {
                return failingArraysOf((Connection) proxy, real.prepareStatement((String) args[0]));
              }
              if ("createArrayOf".equals(method.getName())) {
                throw new AssertionError("injected array failure");
              }
              return method.invoke(real, args);
            });
  }

  private static Object failingArraysOf(Connection owner, PreparedStatement real) {
    return Proxy.newProxyInstance(
        Connection.class.getClassLoader(),
        new Class<?>[] {PreparedStatement.class},
        (_, method, args) ->
            "getConnection".equals(method.getName()) ? owner : method.invoke(real, args));
  }

  // ----------------------------------------------------------------

  private static PostgresEventStore.Builder builder(DataSource source) {
    return PostgresEventStore.builder().dataSource(source).typeRegistry(TYPES);
  }

  private static PostgresEventStore wired(DataSource source) {
    return wired(source, StatementTimeout.DEFAULT);
  }

  /** A store with an outbox (one entry per event) and the event audit. */
  private static PostgresEventStore wired(DataSource source, Duration bound) {
    PostgresEventStore store =
        builder(source)
            .statementTimeout(bound)
            .outboxStore(new PostgresOutboxStore(real))
            .outboxEventMapper(
                event ->
                    List.of(
                        OutboxEntry.pending(
                            OutboxEntryId.of(event.metadata().eventId().value()),
                            "{}",
                            event.eventType().value(),
                            event.streamId())))
            .eventAuditStore(new PostgresEventAuditStore(real))
            .build();
    if (source instanceof RecordingDataSource recorder) {
      recorder.clear();
    }
    return store;
  }

  private static HikariDataSource hikari(String applicationName) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(2);
    config.addDataSourceProperty("ApplicationName", applicationName);
    return new HikariDataSource(config);
  }

  private static AppendResult append(PostgresEventStore store, StreamId stream, long expected) {
    return store.append(stream, List.of(event(stream, expected + 1)), new Version(expected));
  }

  private static EventEnvelope event(StreamId stream, long version) {
    return event(stream, version, new TestEvent("v" + version));
  }

  private static EventEnvelope event(StreamId stream, long version, DomainEvent event) {
    return event(stream, version, event, Instant.now());
  }

  private static EventEnvelope event(
      StreamId stream, long version, DomainEvent event, Instant occurredAt) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        stream,
        new Version(version),
        TYPE,
        event,
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("corr-1"),
            null,
            null,
            occurredAt));
  }

  /** A connection whose open transaction holds the counter row, until it is closed. */
  private static Connection counterHeld() throws SQLException {
    Connection holder = real.getConnection();
    holder.setAutoCommit(false);
    rows(holder, "SELECT 1 FROM global_offset_sequence FOR UPDATE");
    return holder;
  }

  /** {@code events} events with their outbox and audit entries, dense offsets, all permits free. */
  private static void assertStored(int events, PostgresEventStore store) throws SQLException {
    String count = Integer.toString(events);
    assertThat(rows("SELECT count(*) FROM event_stream")).containsExactly(count);
    assertThat(rows("SELECT count(*) FROM outbox_events")).containsExactly(count);
    assertThat(rows("SELECT count(*) FROM event_audit_log")).containsExactly(count);
    assertThat(store.appendPermits().available()).isEqualTo(AppendPermits.DEFAULT);
  }

  private static List<String> rows(String sql) throws SQLException {
    try (Connection conn = real.getConnection()) {
      return rows(conn, sql);
    }
  }

  private static List<String> rows(Connection conn, String sql) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (var st = conn.createStatement();
        var rs = st.executeQuery(sql)) {
      while (rs.next()) {
        rows.add(rs.getString(1));
      }
    }
    return rows;
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection conn = real.getConnection();
        var st = conn.createStatement()) {
      for (String sql : statements) {
        st.execute(sql);
      }
    }
  }
}
