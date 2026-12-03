package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@link PostgresEventStore#append} around the {@code global_offset_sequence} reservation:
 *
 * <ul>
 *   <li>a missing counter row fails BEFORE the commit (rollback, nothing stored, no spurious
 *       success report), and the counter cannot go below zero,
 *   <li>a failed append gives its connection back with autoCommit restored, and its permit,
 *   <li>a post-commit NOTIFY failure of any kind never fails the already-committed append, and
 *   <li>the isolation level and the bounds belong to the transaction, never to the session.
 * </ul>
 */
@Testcontainers
class PostgresEventStoreOffsetReservationIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("offset_reservation");

  private static final List<String> TABLES =
      List.of("event_stream", "outbox_events", "event_audit_log");

  record TestEvent(String value) implements DomainEvent {}

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(new EventType("TestEvent"), TestEvent.class)
          .build();

  static PGSimpleDataSource real;

  private RecordingDataSource recorder;
  private PostgresEventStore store;

  @BeforeAll
  static void schema() {
    real = new PGSimpleDataSource();
    real.setUrl(PG.getJdbcUrl());
    real.setUser(PG.getUsername());
    real.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(real, TYPES).create();
  }

  @BeforeEach
  void freshTablesAndStore() throws SQLException {
    execute(
        "TRUNCATE event_stream, outbox_events, event_audit_log;"
            + " DELETE FROM global_offset_sequence;"
            + " INSERT INTO global_offset_sequence (id, next_value) VALUES (1, 6)");
    recorder = new RecordingDataSource(real);
    store = store(recorder);
    recorder.clear();
  }

  @Test
  void appendFailsBeforeCommitWhenCounterRowIsMissing() throws SQLException {
    execute("DELETE FROM global_offset_sequence");
    StreamId stream = TestStreams.stream("missing-counter-row");

    assertThatThrownBy(() -> append(stream))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessageContaining("global_offset_sequence row missing");

    assertNothingStored();
    assertThat(recorder.transcript()).containsOnlyOnce("#1 rollback");
    assertThat(store.appendPermits().available()).isEqualTo(4);
  }

  /** The counter's own check: an append cannot commit an offset its caller refuses to read. */
  @Test
  void theCounterCannotGoBelowZero() throws SQLException {
    assertThatThrownBy(() -> execute("UPDATE global_offset_sequence SET next_value = -1"))
        .isInstanceOfSatisfying(
            SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));

    assertThat(rows("SELECT next_value FROM global_offset_sequence")).containsExactly("6");
    assertNothingStored();
  }

  @Test
  void appendRestoresAutoCommitOnErrorPathBeforeReturningConnection() throws SQLException {
    execute("DELETE FROM global_offset_sequence");

    assertThatThrownBy(() -> append(TestStreams.stream("restore-autocommit")))
        .isInstanceOf(EventStoreException.class);

    assertThat(recorder.transcript())
        .filteredOn(event -> !event.startsWith("#1 prepare "))
        .containsExactly(
            "open #1",
            "#1 autoCommit=false",
            "#1 commit",
            "#1 rollback",
            "#1 autoCommit=true",
            "#1 close");
  }

  @Test
  void appendSucceedsWhenPostCommitNotifyFails() throws SQLException {
    // NOTIFY is best-effort: any failure after commit must not fail the append. RuntimeException
    // (not SQLException) proves the catch is not limited to SQL errors. It borrows a connection of
    // its own, after the append gave its own back.
    AtomicReference<Integer> openWhenNotifyBorrowed = new AtomicReference<>();
    PostgresEventStore notifyFails =
        store(
            Borrowing.through(
                recorder,
                source -> {
                  if (AppendNotifier.THREAD_NAME.equals(Thread.currentThread().getName())) {
                    openWhenNotifyBorrowed.set(recorder.openConnections());
                    throw new IllegalStateException("listener wakeup failed");
                  }
                  return source.getConnection();
                }));
    recorder.clear();
    StreamId stream = TestStreams.stream("notify-fails");

    var result = notifyFails.append(stream, List.of(envelope(stream)), Version.initial());

    assertThat(result.globalOffsets()).containsExactly(GlobalOffset.of(7L));
    assertThat(result.finalVersion()).isEqualTo(new Version(1));
    assertThat(rows("SELECT global_offset FROM event_stream")).containsExactly("7");
    assertThat(recorder.transcript()).doesNotContain("#1 rollback");
    assertThat(recorder.sql()).noneMatch(sql -> sql.contains("pg_notify"));
    await()
        .untilAsserted(
            () ->
                assertThat(openWhenNotifyBorrowed)
                    .as("the append's connection is back when the NOTIFY borrows one")
                    .hasValue(0));
  }

  @Test
  void appendPinsIsolationOnTheTransaction_neverOnTheConnectionsSession() throws SQLException {
    // Connection.setTransactionIsolation is SET SESSION CHARACTERISTICS on pgjdbc —
    // a session-scoped change that outlives the transaction AND the connection's return to the
    // pool, silently downgrading every later borrower. The pin must be the transaction-scoped
    // statement instead, issued while the transaction is still empty so PostgreSQL accepts it.
    execute(
        "CREATE TABLE seen (name text, value text)",
        "CREATE FUNCTION see() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN"
            + " INSERT INTO seen SELECT name, setting FROM pg_settings WHERE name IN"
            + " (''transaction_isolation'', ''statement_timeout'', ''transaction_timeout'');"
            + " RETURN NULL; END'",
        "CREATE TRIGGER see AFTER INSERT ON event_stream EXECUTE FUNCTION see()");
    try (Connection session = real.getConnection()) {
      try (var st = session.createStatement()) {
        st.execute("SET default_transaction_isolation = 'repeatable read'");
        st.execute("SET statement_timeout = '50s'");
        st.execute("SET transaction_timeout = '60s'");
      }
      int level = session.getTransactionIsolation();
      List<String> before = settings(session);

      StreamId stream = TestStreams.stream("isolation-pin");
      DataSource pool = Borrowing.forAppends(real, _ -> Borrowing.keptOpen(session));
      store(pool).append(stream, List.of(envelope(stream)), Version.initial());

      assertThat(rows("SELECT name || '=' || value FROM seen"))
          .as("inside the append's transaction")
          .containsExactlyInAnyOrder(
              "transaction_isolation=read committed",
              "statement_timeout=30000",
              "transaction_timeout=31000");
      assertThat(settings(session)).as("the session's own").isEqualTo(before);
      assertThat(session.getTransactionIsolation())
          .isEqualTo(level)
          .isEqualTo(Connection.TRANSACTION_REPEATABLE_READ);
    } finally {
      execute("DROP FUNCTION see() CASCADE", "DROP TABLE seen");
    }
  }

  /** The statements of the pin come before every other one, on the append's own round trip. */
  @Test
  void theIsolationPinAndTheBoundsComeFirst() {
    append(TestStreams.stream("pin-first"));

    assertThat(recorder.sql())
        .singleElement()
        .satisfies(
            text ->
                assertThat(text)
                    .startsWith(
                        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;\n"
                            + "SET LOCAL statement_timeout = 30000;\n"
                            + "SET LOCAL transaction_timeout = 0;\n"
                            + "SET LOCAL transaction_timeout = 31000;\n")
                    .endsWith(";\nCOMMIT"));
  }

  // ---------------------------------------------------------------------------------------------

  private static PostgresEventStore store(DataSource source) {
    return PostgresEventStore.builder()
        .dataSource(source)
        .typeRegistry(TYPES)
        .outboxStore(new PostgresOutboxStore(real, Duration.ofMinutes(1)))
        .outboxEventMapper(
            event ->
                List.of(
                    OutboxEntry.pending(
                        OutboxEntryId.of(event.metadata().eventId().value()),
                        "{}",
                        "TestEvent",
                        event.streamId())))
        .eventAuditStore(new PostgresEventAuditStore(real))
        .build();
  }

  private List<GlobalOffset> append(StreamId stream) {
    return store.append(stream, List.of(envelope(stream)), Version.initial()).globalOffsets();
  }

  private static EventEnvelope envelope(StreamId stream) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        stream,
        new Version(1),
        new EventType("TestEvent"),
        new TestEvent("x"),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("corr-1"),
            null,
            null,
            Instant.now()));
  }

  private static void assertNothingStored() throws SQLException {
    for (String table : TABLES) {
      assertThat(rows("SELECT count(*) FROM " + table)).as(table).containsExactly("0");
    }
  }

  private static List<String> settings(Connection conn) throws SQLException {
    return rows(
        conn,
        "SELECT name || '=' || setting FROM pg_settings WHERE name IN ('transaction_isolation',"
            + " 'default_transaction_isolation', 'statement_timeout', 'transaction_timeout',"
            + " 'idle_in_transaction_session_timeout') ORDER BY name");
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
