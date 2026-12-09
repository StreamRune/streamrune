package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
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
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingViolationException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@link PostgresEventStore#appendWithKey} as one flight under a permit, fenced and not. A failed
 * append is sent once only and says what is known about it: after a server error that leaves the
 * session alive nothing is stored and the key is free; a lost answer proves nothing, is never taken
 * for a conflict or for "already applied", and the caller's repetition under the key settles it.
 * The waits for a key or a saga are {@link PostgresAppendWaitsIT}'s.
 */
@Testcontainers
@Timeout(60)
class PostgresEventStoreKeyedAppendIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("keyed_append");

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
  private static final IdempotencyKey K = IdempotencyKey.of("k");
  private static final SagaOrigin FORWARD =
      SagaOrigin.dispatchedBy(SagaType.of("keyed.Saga"), SagaId.of("saga-1"));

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
        "TRUNCATE event_stream, command_inbox, outbox_events, event_audit_log, saga_state",
        "UPDATE global_offset_sequence SET next_value = 0",
        "INSERT INTO saga_state (saga_id, saga_type, status, state_json)"
            + " VALUES ('saga-1', 'keyed.Saga', 'RUNNING', '{}')");
    recorder = new RecordingDataSource(real);
  }

  @AfterEach
  void noConnectionIsLeft() {
    assertThat(recorder.openConnections()).isZero();
  }

  // ---------------------------------------------------------------- permits and connections

  /** A keyed append without events claims its key in the database, so it needs a permit too. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1})
  void itWaitsForAPermitBeforeItBorrows(int events) {
    PostgresEventStore store =
        builder(recorder).maxConcurrentAppends(1).statementTimeout(Duration.ofMillis(200)).build();
    recorder.clear();
    store.appendPermits().acquire(AppendDeadline.start(StatementTimeout.DISABLED), "holder");
    List<EventEnvelope> list = events == 0 ? List.of() : List.of(event(1));

    assertThatThrownBy(() -> store.appendWithKey(X, list, Version.initial(), K, "Cmd"))
        .isExactlyInstanceOf(StoreBusyException.class)
        .hasMessageStartingWith("Append to stream 'test:x'")
        .hasMessageContaining("permit");

    assertThat(recorder.connectionsOpened()).isZero();
    store.appendPermits().release();
    store.appendWithKey(X, list, Version.initial(), K, "Cmd");
    assertThat(store.appendPermits().available()).isEqualTo(1);
  }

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

          append(store, version, IdempotencyKey.of("k" + version));

          assertThat(proxy.statementDescribes() - described).isZero();
          assertThat(proxy.syncs() - syncs).isEqualTo(1);
          assertThat(proxy.queries().subList(queries, proxy.queries().size()))
              .containsExactly("BEGIN");
        }
      }
    }
  }

  /** Nothing is committed for the owner of the transaction, and the append is not sent again. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aConnectionInATransactionItsOwnerEnds(boolean lazy) throws SQLException {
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
                  return lazy
                      ? Borrowing.lazy(() -> Borrowing.refusingCommit(withAppWork(source)))
                      : Borrowing.refusingCommit(withAppWork(source));
                }));
    enlisted[0] = true;
    int opened = recorder.connectionsOpened();

    Throwable thrown = catchThrowable(() -> append(store, 0, K));

    assertThat(thrown)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed idempotent append to stream: test:x");
    assertThat(thrown.getCause())
        .hasMessage("Attempting to commit while taking part in a transaction");
    assertThat(recorder.connectionsOpened() - opened).isEqualTo(1);
    assertThat(rows("SELECT id FROM app_work")).isEmpty();
    assertStored(0, store);
  }

  private static Connection withAppWork(DataSource source) throws SQLException {
    Connection conn = source.getConnection();
    conn.setAutoCommit(false);
    execute(conn, "INSERT INTO app_work VALUES (1)");
    return conn;
  }

  // ---------------------------------------------------------------- refused before a connection

  @Test
  void anEventThatCannotBeSerialized_borrowsNothing() throws SQLException {
    PostgresEventStore store = wired(recorder);

    assertThatThrownBy(
            () ->
                store.appendWithKey(
                    X,
                    List.of(
                        EventStoreFixture.event(
                            X,
                            new Version(1),
                            new EventType("Unserializable"),
                            new Unserializable())),
                    Version.initial(),
                    K,
                    "Cmd"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to serialize event for stream: test:x");

    assertThat(recorder.transcript()).isEmpty();
    assertStored(0, store);
  }

  @Test
  void anOutboxEntryWithoutItsStream_borrowsNothing() throws SQLException {
    PostgresEventStore store =
        builder(recorder)
            .outboxStore(new PostgresOutboxStore(real))
            .outboxEventMapper(
                _ -> List.of(OutboxEntry.pending(OutboxEntryId.of("o-1"), "{}", "TestEvent")))
            .build();
    recorder.clear();

    assertThatThrownBy(() -> append(store, 0, K))
        .isExactlyInstanceOf(OutboxOrderingViolationException.class);

    assertThat(recorder.transcript()).isEmpty();
    assertStored(0, store);
  }

  // ---------------------------------------------------------------- nothing is stored

  @Test
  void aVersionConflict_leavesTheKeyFree() throws SQLException {
    PostgresEventStore store = wired(recorder);
    append(store, 0, IdempotencyKey.of("first"));
    recorder.clear();

    assertThatThrownBy(() -> append(store, 3, K))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:x': expected version 3 but actual head is 1")
        .hasNoCause();

    assertThat(recorder.transcript())
        .containsOnlyOnce("#1 rollback")
        .endsWith("#1 rollback", "#1 autoCommit=true", "#1 close");
    assertStored(1, store);
    assertThat(append(store, 1, K).alreadyApplied()).isFalse();
  }

  /** The head is checked before the counter is taken: a refused append never waits for it. */
  @Test
  void aVersionConflict_isRefusedWhileTheCounterIsHeld() throws SQLException {
    PostgresEventStore store = wired(recorder, Duration.ofSeconds(3));
    append(store, 0, IdempotencyKey.of("first"));
    try (Connection holder = counterHeld()) {
      assertThatThrownBy(() -> append(store, 3, K))
          .isExactlyInstanceOf(OptimisticLockException.class)
          .hasMessage(
              "Version conflict on stream 'test:x': expected version 3 but actual head is 1")
          .hasNoCause();
      assertThatThrownBy(
              () ->
                  store.appendWithKey(
                      X, List.of(event(4)), new Version(3), IdempotencyKey.of("unfenced"), "Cmd"))
          .isExactlyInstanceOf(OptimisticLockException.class);
    }

    assertStored(1, store);
  }

  @Test
  void theCounterRowIsMissing() throws SQLException {
    PostgresEventStore store = wired(recorder);
    execute("DELETE FROM global_offset_sequence");
    try {
      assertThatThrownBy(() -> append(store, 0, K))
          .isExactlyInstanceOf(EventStoreException.class)
          .hasMessage("global_offset_sequence row missing")
          .cause()
          .isInstanceOf(SQLException.class)
          .extracting(cause -> ((SQLException) cause).getSQLState())
          .isEqualTo("SR414");
    } finally {
      execute("INSERT INTO global_offset_sequence (id, next_value) VALUES (1, 0)");
    }
    assertStored(0, store);
    assertThat(append(store, 0, K).alreadyApplied()).isFalse();
  }

  @Test
  void aStatementThatRunsIntoItsBound() throws SQLException {
    PostgresEventStore store = wired(recorder, Duration.ofMillis(500));
    int opened = recorder.connectionsOpened();
    try (Connection holder = counterHeld()) {
      Throwable thrown = catchThrowable(() -> append(store, 0, K));

      assertThat(thrown)
          .isExactlyInstanceOf(EventStoreException.class)
          .hasMessage("Failed idempotent append to stream: test:x");
      assertThat(thrown.getCause())
          .isInstanceOfSatisfying(
              PSQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("57014"));
    }
    assertThat(recorder.connectionsOpened() - opened).as("sent once").isEqualTo(1);
    assertStored(0, store);
    assertThat(append(store, 0, K).alreadyApplied()).isFalse();
  }

  // ---------------------------------------------------------------- the outcome is unknown

  /** Committed, and the answer is lost: a failure, and the repetition is answered by the inbox. */
  @Test
  void anAppendWhoseAnswerIsLost_isNotSentAgain_andItsRepetitionIsReplayed() throws SQLException {
    PostgresEventStore store = wired(recorder);
    recorder.failNextCommitAfterItCommitted();

    assertThatThrownBy(() -> append(store, 0, K))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed idempotent append to stream: test:x");

    assertThat(recorder.connectionsOpened()).isEqualTo(1);
    assertStored(1, store);
    assertThat(append(store, 0, K))
        .isEqualTo(new IdempotentAppendResult(List.of(GlobalOffset.of(1)), new Version(1), true));
    assertStored(1, store);
  }

  /** The server ends the session inside the append: nothing is stored, and the repetition is. */
  @Test
  void aSessionTheServerEnded_isNoConflict_andItsRepetitionAppends() throws Exception {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(2);
    config.addDataSourceProperty("ApplicationName", "ended-append");
    try (HikariDataSource pool = new HikariDataSource(config)) {
      PostgresEventStore store = wired(pool);
      Throwable thrown;
      try (Connection holder = counterHeld();
          var executor = Executors.newVirtualThreadPerTaskExecutor()) {
        Future<Throwable> failed = executor.submit(() -> catchThrowable(() -> append(store, 0, K)));
        await().until(() -> !rows("SELECT 1 FROM pg_locks WHERE NOT granted").isEmpty());
        execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                + " WHERE application_name = 'ended-append' AND wait_event_type = 'Lock'");
        thrown = failed.get(10, TimeUnit.SECONDS);
      }

      assertThat(thrown)
          .isExactlyInstanceOf(EventStoreException.class)
          .hasMessage("Failed idempotent append to stream: test:x");
      assertThat(thrown.getCause())
          .isInstanceOfSatisfying(
              SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("57P01"));
      assertStored(0, store);
      assertThat(append(store, 0, K).alreadyApplied()).isFalse();
      assertStored(1, store);
    }
  }

  // ----------------------------------------------------------------

  private static PostgresEventStore.Builder builder(DataSource source) {
    return PostgresEventStore.builder()
        .dataSource(source)
        .typeRegistry(TYPES)
        .commandInbox(new PostgresCommandInbox(source));
  }

  private static PostgresEventStore wired(DataSource source) {
    return wired(source, StatementTimeout.DEFAULT);
  }

  /** A store with an inbox, an outbox (one entry per event) and the event audit. */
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

  /** A fenced append of one event to {@link #X}. */
  private static IdempotentAppendResult append(
      PostgresEventStore store, long expected, IdempotencyKey key) {
    return store.appendWithKey(
        X, List.of(event(expected + 1)), new Version(expected), key, "Cmd", FORWARD);
  }

  private static EventEnvelope event(long version) {
    return event(version, new TestEvent("v" + version));
  }

  private static EventEnvelope event(long version, DomainEvent event) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        X,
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
            Instant.now()));
  }

  /** A connection whose open transaction holds the counter row, until it is closed. */
  private static Connection counterHeld() throws SQLException {
    Connection holder = real.getConnection();
    holder.setAutoCommit(false);
    execute(holder, "SELECT 1 FROM global_offset_sequence FOR UPDATE");
    return holder;
  }

  /** {@code events} events with their outbox, audit and inbox rows; all permits free. */
  private static void assertStored(int events, PostgresEventStore store) throws SQLException {
    for (String table :
        List.of("event_stream", "outbox_events", "event_audit_log", "command_inbox")) {
      assertThat(rows("SELECT count(*) FROM " + table))
          .as(table)
          .containsExactly(Integer.toString(events));
    }
    assertThat(store.appendPermits().available()).isEqualTo(AppendPermits.DEFAULT);
    assertThat(rows("SELECT 1 FROM pg_locks WHERE locktype = 'advisory'")).isEmpty();
  }

  private static List<String> rows(String sql) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Connection conn = real.getConnection();
        var st = conn.createStatement();
        var rs = st.executeQuery(sql)) {
      while (rs.next()) {
        rows.add(rs.getString(1));
      }
    }
    return rows;
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection conn = real.getConnection()) {
      for (String sql : statements) {
        execute(conn, sql);
      }
    }
  }

  private static void execute(Connection conn, String sql) throws SQLException {
    try (var st = conn.createStatement()) {
      st.execute(sql);
    }
  }
}
