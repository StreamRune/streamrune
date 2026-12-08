package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.Page;
import org.streamrune.core.PageRequest;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.sqlite.SqliteCrashPoints.Kill;
import org.streamrune.sqlite.SqliteCrashPoints.Point;
import org.streamrune.test.EventStoreContract;

/**
 * What the SQLite audit stores and queries add to the shared contracts: every write is durable on
 * return and refuses a connection that carries an application's open transaction or is in
 * manual-commit mode, waits for the write lock at most {@code busy_timeout}, and a write killed at
 * any point leaves the trail as before or as after it, with a rerun that converges; every read and
 * write turns a storage failure into an {@link EventStoreException}; instants are kept to the
 * microsecond; and the causation trace reads the causation index at each step.
 */
class SqliteAuditStoresTest {

  private static final Instant T0 = Instant.parse("2026-11-23T10:00:00.123456Z");
  private static final Instant FAR_PAST = Instant.parse("2000-01-01T00:00:00Z");
  private static final Instant FAR_FUTURE = Instant.parse("9999-01-01T00:00:00Z");
  private static final StreamId ORDER =
      StreamId.of(AggregateType.of("order"), AggregateId.of("order-1"));
  private static final UserId USER = UserId.of("user-1");

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private final List<SingleConnection> connections = new ArrayList<>();

  @AfterEach
  void close() throws SQLException {
    handles.forEach(SqliteDatabase::close);
    for (SingleConnection connection : connections) {
      connection.close();
    }
  }

  private SqliteDatabase open(DataSource dataSource) {
    SqliteDatabase database = SqliteDatabase.open(dataSource);
    handles.add(database);
    return database;
  }

  private SqliteDatabase migrated(String file, String override) {
    SqliteDatabase database =
        open(
            override.isEmpty()
                ? TestDatabases.dataSource(dir.resolve(file))
                : TestDatabases.dataSource(dir.resolve(file), override));
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    return database;
  }

  private static AuditEntry command(String commandId, Instant at) {
    return new AuditEntry(
        CommandId.of(commandId),
        "PlaceOrder",
        AggregateType.of("order"),
        AggregateId.of("order-1"),
        USER,
        at,
        AuditOutcome.SUCCESS,
        null,
        1,
        CorrelationId.of("corr-1"));
  }

  private static EventAuditEntry event(String eventId, String causedBy) {
    return new EventAuditEntry(
        EventId.of(eventId),
        EventType.of("OrderPlaced"),
        ORDER,
        new Version(1),
        CommandId.of("cmd-1"),
        CorrelationId.of("corr-1"),
        causedBy == null ? null : CausationId.of(causedBy),
        USER,
        T0);
  }

  private static long count(SqliteDatabase database, String table) throws SQLException {
    try (Connection conn = database.dataSource().getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("SELECT count(*) FROM " + table)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  /** The writes of both stores, over the stores {@code database} builds. */
  private static Map<String, Runnable> writes(SqliteDatabase database) {
    var audit = new SqliteAuditStore(database);
    var events = new SqliteEventAuditStore(database);
    Map<String, Runnable> writes = new LinkedHashMap<>();
    writes.put("audit save", () -> audit.save(command("c-1", T0)));
    writes.put("event audit save", () -> events.save(event("e-1", null)));
    writes.put("event audit saveAll", () -> events.saveAll(List.of(event("e-2", null))));
    return writes;
  }

  @Test
  void everyConstructorRefusesANullDatabase() {
    List<Function<SqliteDatabase, Object>> constructors =
        List.of(
            SqliteAuditStore::new,
            SqliteEventAuditStore::new,
            SqliteCommandAuditQuery::new,
            SqliteEventAuditQuery::new,
            SqliteComplianceReportQuery::new);
    for (Function<SqliteDatabase, Object> constructor : constructors) {
      assertThatThrownBy(() -> constructor.apply(null))
          .isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessage("database is required");
    }
  }

  /** An instant is kept to the microsecond, its nanoseconds rounded half up as on Postgres. */
  @Test
  void nanosecondsAreRoundedHalfUpToTheMicrosecond() {
    SqliteDatabase database = migrated("nanos.db", "");
    new SqliteAuditStore(database)
        .save(command("c-1", Instant.parse("2026-11-23T10:00:00.123456500Z")));

    assertThat(
            new SqliteCommandAuditQuery(database)
                .findByCommandId(CommandId.of("c-1"))
                .orElseThrow()
                .occurredAt())
        .isEqualTo(Instant.parse("2026-11-23T10:00:00.123457Z"));
  }

  /**
   * A write on a connection that carries a transaction the application opened is refused, not
   * joined: the application's later ROLLBACK undoes its own write only, and no audit row was
   * written through it.
   */
  @Test
  void everyWriteRefusesAConnectionCarryingAnApplicationTransaction() throws SQLException {
    SqliteDatabase plain = migrated("foreign.db", "");
    SingleConnection single = new SingleConnection(TestDatabases.dataSource(plain.file()));
    connections.add(single);
    Map<String, Runnable> writes = writes(open(single));
    try (Connection app = single.getConnection();
        Statement st = app.createStatement()) {
      st.execute("BEGIN");
      for (var write : writes.entrySet()) {
        assertThatThrownBy(write.getValue()::run)
            .as(write.getKey())
            .isExactlyInstanceOf(EventStoreException.class)
            .rootCause()
            .hasMessageContaining("cannot start a transaction within a transaction");
      }
      st.execute("ROLLBACK"); // still the application's transaction: the refusal left it open
    }

    assertThat(count(plain, "audit_log")).isZero();
    assertThat(count(plain, "event_audit_log")).isZero();
  }

  @Test
  void aConnectionInManualCommitModeIsRefusedBeforeAnythingIsWritten() throws SQLException {
    SqliteDatabase database = migrated("manual.db", "");
    var source = new SwitchableDataSource(TestDatabases.dataSource(database.file()));
    Map<String, Runnable> writes = writes(open(source));
    source.manualCommit();

    for (var write : writes.entrySet()) {
      assertThatThrownBy(write.getValue()::run)
          .as(write.getKey())
          .isExactlyInstanceOf(IllegalStateException.class)
          .hasMessage(SqliteTransactions.MANUAL_COMMIT_CONNECTION);
    }
    assertThat(count(database, "audit_log")).isZero();
    assertThat(count(database, "event_audit_log")).isZero();
  }

  /**
   * Every write waits for the write lock at most {@code busy_timeout} and then fails having written
   * nothing; every query reads alongside the writer that holds the lock.
   */
  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void everyWriteWaitsAtMostBusyTimeout_andQueriesDoNotWait() throws Exception {
    SqliteDatabase database = migrated("busy.db", "busy_timeout=200");
    new SqliteAuditStore(database).save(command("stored", T0));
    new SqliteEventAuditStore(database).save(event("stored", null));
    var commands = new SqliteCommandAuditQuery(database);
    var events = new SqliteEventAuditQuery(database);
    var reports = new SqliteComplianceReportQuery(database);

    try (Connection holder = TestDatabases.dataSource(database.file()).getConnection();
        Statement st = holder.createStatement()) {
      st.execute("BEGIN IMMEDIATE");
      for (var write : writes(database).entrySet()) {
        assertThatThrownBy(write.getValue()::run)
            .as(write.getKey())
            .isExactlyInstanceOf(StoreBusyException.class)
            .hasMessageContaining("busy_timeout");
      }
      assertThat(commands.findByCommandId(CommandId.of("stored"))).isPresent();
      assertThat(commands.findByUserId(USER, FAR_PAST, FAR_FUTURE, PageRequest.of(0, 5)).content())
          .hasSize(1);
      assertThat(events.traceFullCausationChain(EventId.of("stored"))).hasSize(1);
      assertThat(events.findByStreamId(ORDER, FAR_PAST, FAR_FUTURE, PageRequest.of(0, 5)).content())
          .hasSize(1);
      assertThat(reports.generate(FAR_PAST, FAR_FUTURE).totalCommands()).isEqualTo(1);
      st.execute("ROLLBACK");
    }

    assertThat(count(database, "audit_log")).as("nothing was written").isEqualTo(1);
    assertThat(count(database, "event_audit_log")).isEqualTo(1);
  }

  /**
   * An audit save killed inside its row leaves nothing; killed right after its COMMIT, the entry.
   * The trail is append-only, so a rerun after the COMMIT adds a second entry for the same command,
   * as a retry does, and findByCommandId answers the latest.
   */
  @Test
  void anAuditSaveKilledAtAnyPointLeavesNothingOrTheEntry() throws SQLException {
    Path file = dir.resolve("crash-audit.db");
    SqliteDatabase plain = migrated("crash-audit.db", "");
    SqliteCrashPoints crash = new SqliteCrashPoints(Kill.CLOSE_CONNECTION);
    var store = new SqliteAuditStore(open(crash.connections(TestDatabases.dataSource(file))));

    crash.arm(new Point("audit_log", 1));
    assertThatThrownBy(() -> store.save(command("c-1", T0)))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessageContaining("c-1");
    assertThat(count(plain, "audit_log")).as("killed inside its row").isZero();

    crash.arm(Point.AFTER_COMMIT);
    assertThatThrownBy(() -> store.save(command("c-1", T0)))
        .isExactlyInstanceOf(EventStoreException.class);
    assertThat(count(plain, "audit_log")).as("killed after its COMMIT").isEqualTo(1);

    store.save(command("c-1", T0.plusMillis(1)));
    assertThat(count(plain, "audit_log")).isEqualTo(2);
    assertThat(
            new SqliteCommandAuditQuery(plain)
                .findByCommandId(CommandId.of("c-1"))
                .orElseThrow()
                .occurredAt())
        .isEqualTo(T0.plusMillis(1));
  }

  /**
   * An event audit batch killed inside its second row leaves none of the batch; killed after its
   * COMMIT, all of it; its rerun is then refused as a duplicate and writes nothing more.
   */
  @Test
  void anEventAuditBatchKilledAtAnyPointLeavesNoneOrAll_andItsRerunConverges() throws SQLException {
    Path file = dir.resolve("crash-events.db");
    SqliteDatabase plain = migrated("crash-events.db", "");
    SqliteCrashPoints crash = new SqliteCrashPoints(Kill.CLOSE_CONNECTION);
    var store = new SqliteEventAuditStore(open(crash.connections(TestDatabases.dataSource(file))));
    List<EventAuditEntry> batch = List.of(event("e-1", null), event("e-2", "e-1"));

    crash.arm(new Point("event_audit_log", 2));
    assertThatThrownBy(() -> store.saveAll(batch)).isExactlyInstanceOf(EventStoreException.class);
    assertThat(count(plain, "event_audit_log")).as("killed inside its second row").isZero();

    crash.arm(Point.AFTER_COMMIT);
    assertThatThrownBy(() -> store.saveAll(batch)).isExactlyInstanceOf(EventStoreException.class);
    assertThat(count(plain, "event_audit_log")).as("killed after its COMMIT").isEqualTo(2);

    assertThatThrownBy(() -> store.saveAll(batch)).isExactlyInstanceOf(EventStoreException.class);
    assertThat(count(plain, "event_audit_log")).isEqualTo(2);
  }

  @Test
  void aStorageFailureIsAnEventStoreExceptionForEveryReadAndWrite() throws SQLException {
    SqliteDatabase database = migrated("missing.db", "");
    var source = new SwitchableDataSource(TestDatabases.dataSource(database.file()));
    SqliteDatabase failing = open(source);
    var commands = new SqliteCommandAuditQuery(failing);
    var events = new SqliteEventAuditQuery(failing);
    var reports = new SqliteComplianceReportQuery(failing);
    try (Connection conn = database.dataSource().getConnection();
        Statement st = conn.createStatement()) {
      st.execute("DROP TABLE audit_log");
      st.execute("DROP TABLE event_audit_log");
    }
    PageRequest page = PageRequest.of(0, 5);
    Map<String, Runnable> calls = new LinkedHashMap<>(writes(failing));
    calls.put("findByCommandId", () -> commands.findByCommandId(CommandId.of("c")));
    calls.put("findByUserId", () -> commands.findByUserId(USER, FAR_PAST, FAR_FUTURE, page));
    calls.put(
        "findByOutcome",
        () -> commands.findByOutcome(AuditOutcome.SUCCESS, FAR_PAST, FAR_FUTURE, page));
    calls.put(
        "findByCommandType", () -> commands.findByCommandType("T", FAR_PAST, FAR_FUTURE, page));
    calls.put("events by correlation", () -> events.findByCorrelationId(CorrelationId.of("c")));
    calls.put(
        "events by correlation, paged",
        () -> events.findByCorrelationId(CorrelationId.of("c"), page));
    calls.put("events by command", () -> events.findByCommandId(CommandId.of("c")));
    calls.put("events by command, paged", () -> events.findByCommandId(CommandId.of("c"), page));
    calls.put("events by causation", () -> events.findByCausationId(CausationId.of("c")));
    calls.put(
        "events by causation, paged", () -> events.findByCausationId(CausationId.of("c"), page));
    calls.put("events by stream", () -> events.findByStreamId(ORDER, FAR_PAST, FAR_FUTURE));
    calls.put(
        "events by stream, paged", () -> events.findByStreamId(ORDER, FAR_PAST, FAR_FUTURE, page));
    calls.put("events by user", () -> events.findByUserId(USER, FAR_PAST, FAR_FUTURE));
    calls.put("events by user, paged", () -> events.findByUserId(USER, FAR_PAST, FAR_FUTURE, page));
    calls.put("trace", () -> events.traceFullCausationChain(EventId.of("e")));
    calls.put("report", () -> reports.generate(FAR_PAST, FAR_FUTURE));
    calls.put("user report", () -> reports.generateForUser(USER, FAR_PAST, FAR_FUTURE));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventStoreException.class)
          .hasCauseInstanceOf(SQLException.class);
    }

    // The handle holds its write connection; a closed handle borrows one for every write, so the
    // pool's failure reaches the writes too.
    failing.close();
    source.failWith(() -> new IllegalStateException("pool closed"));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventStoreException.class)
          .hasCauseExactlyInstanceOf(SQLException.class)
          .hasRootCauseInstanceOf(IllegalStateException.class);
    }
  }

  /** A stored row the id types refuse on decode is a store failure, not an argument error. */
  @Test
  void aStoredRowTheIdTypesRefuseIsAStoreFailure() throws SQLException {
    SqliteDatabase database = migrated("decode.db", "");
    try (Connection conn = database.dataSource().getConnection();
        Statement st = conn.createStatement()) {
      st.execute(
          "INSERT INTO event_audit_log (event_id, event_type, aggregate_type, aggregate_id,"
              + " version, command_id, correlation_id, occurred_at)"
              + " VALUES ('', 'T', 'order', 'o-1', 1, 'c', 'corr', 0)");
      st.execute(
          "INSERT INTO audit_log (command_id, command_type, occurred_at, outcome)"
              + " VALUES ('c', 'T', 0, 'NOT_AN_OUTCOME')");
    }

    assertThatThrownBy(
            () -> new SqliteEventAuditQuery(database).findByCorrelationId(CorrelationId.of("corr")))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasCauseInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> new SqliteCommandAuditQuery(database).findByCommandId(CommandId.of("c")))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasCauseInstanceOf(IllegalArgumentException.class);
  }

  /**
   * Each step of the causation trace finds the children of the rows found so far through the
   * partial index on causation_id, not by scanning the trail.
   */
  @Test
  void theCausationTraceReadsTheCausationIndex() throws SQLException {
    SqliteDatabase database = migrated("plan.db", "");
    try (Connection conn = database.dataSource().getConnection();
        PreparedStatement ps =
            conn.prepareStatement("EXPLAIN QUERY PLAN " + SqliteEventAuditQuery.TRACE_CHAIN)) {
      ps.setString(1, "e-1");
      StringBuilder plan = new StringBuilder();
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          plan.append(rs.getString("detail")).append('\n');
        }
      }
      assertThat(plan.toString())
          .contains("USING INDEX idx_event_audit_causation_id")
          .doesNotContain("SCAN event_audit_log\n")
          .doesNotContain("SCAN e\n");
    }
  }

  /**
   * Entries with an equal timestamp come in row-id order and appear once across pages. The ids are
   * explicit and written in neither ascending nor descending order, so no insertion order and no
   * scan direction of an index on occurred_at yields the id order by itself.
   */
  @Test
  void entriesWithEqualOccurredAt_appearExactlyOnceAcrossPagesInIdOrder() throws SQLException {
    SqliteDatabase database = migrated("ties.db", "");
    long tied = SqliteTimestamps.toMicros(T0);
    long later = SqliteTimestamps.toMicros(T0.plusSeconds(1));
    try (Connection conn = database.dataSource().getConnection();
        PreparedStatement command =
            conn.prepareStatement(
                "INSERT INTO audit_log (id, command_id, command_type, user_id, occurred_at,"
                    + " outcome) VALUES (?, ?, 'Tied', 'tie-user', ?, 'SUCCESS')");
        PreparedStatement event =
            conn.prepareStatement(
                "INSERT INTO event_audit_log (id, event_id, event_type, aggregate_type,"
                    + " aggregate_id, version, command_id, correlation_id, user_id, occurred_at)"
                    + " VALUES (?, ?, 'E', 'order', 'tied', 1, 'tie-cmd', 'tie-corr', 'tie-user',"
                    + " ?)")) {
      for (int i : new int[] {3, 6, 1, 4, 0, 5, 2}) {
        for (PreparedStatement ps : List.of(command, event)) {
          ps.setLong(1, 1000 + i);
          ps.setString(2, "tie-0" + i);
          ps.setLong(3, i < 5 ? tied : later);
          ps.executeUpdate();
        }
      }
    }
    List<String> ids =
        List.of("tie-00", "tie-01", "tie-02", "tie-03", "tie-04", "tie-05", "tie-06");
    var commands = new SqliteCommandAuditQuery(database);
    var events = new SqliteEventAuditQuery(database);
    UserId user = UserId.of("tie-user");
    StreamId stream = StreamId.of(AggregateType.of("order"), AggregateId.of("tied"));
    Instant to = T0.plusSeconds(1);

    List<String> byUser = new ArrayList<>();
    List<String> byOutcome = new ArrayList<>();
    List<String> byType = new ArrayList<>();
    List<String> eventsByCorrelation = new ArrayList<>();
    List<String> eventsByStream = new ArrayList<>();
    List<String> eventsByUser = new ArrayList<>();
    for (int p = 0; p < 4; p++) {
      PageRequest request = PageRequest.of(p, 2);
      Page<AuditEntry> page = commands.findByUserId(user, T0, to, request);
      assertThat(page.totalElements()).isEqualTo(7);
      page.content().forEach(e -> byUser.add(e.commandId().value()));
      commands
          .findByOutcome(AuditOutcome.SUCCESS, T0, to, request)
          .content()
          .forEach(e -> byOutcome.add(e.commandId().value()));
      commands
          .findByCommandType("Tied", T0, to, request)
          .content()
          .forEach(e -> byType.add(e.commandId().value()));
      Page<EventAuditEntry> eventPage =
          events.findByCorrelationId(CorrelationId.of("tie-corr"), request);
      assertThat(eventPage.totalElements()).isEqualTo(7);
      eventPage.content().forEach(e -> eventsByCorrelation.add(e.eventId().value()));
      events
          .findByStreamId(stream, T0, to, request)
          .content()
          .forEach(e -> eventsByStream.add(e.eventId().value()));
      events
          .findByUserId(user, T0, to, request)
          .content()
          .forEach(e -> eventsByUser.add(e.eventId().value()));
    }
    assertThat(byUser).isEqualTo(ids);
    assertThat(byOutcome).isEqualTo(ids);
    assertThat(byType).isEqualTo(ids);
    assertThat(eventsByCorrelation).isEqualTo(ids);
    assertThat(eventsByStream).isEqualTo(ids);
    assertThat(eventsByUser).isEqualTo(ids);
  }

  /**
   * Each paged read is one statement, so its total and its rows come from one snapshot of the file;
   * a page beyond the last still carries the total.
   */
  @Test
  void eachPagedReadIsOneStatement_soItsTotalAndItsRowsComeFromOneSnapshot() {
    List<String> statements = new ArrayList<>();
    SqliteDatabase database =
        open(
            countingStatements(
                TestDatabases.dataSource(dir.resolve("one-statement.db")), statements));
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    new SqliteAuditStore(database).save(command("c-1", T0));
    new SqliteEventAuditStore(database).save(event("e-1", null));
    statements.clear();
    var commands = new SqliteCommandAuditQuery(database);
    var events = new SqliteEventAuditQuery(database);

    Page<AuditEntry> byUser = commands.findByUserId(USER, T0, T0, PageRequest.of(0, 10));
    Page<AuditEntry> byOutcome =
        commands.findByOutcome(AuditOutcome.SUCCESS, T0, T0, PageRequest.of(0, 10));
    Page<AuditEntry> beyond =
        commands.findByCommandType("PlaceOrder", T0, T0, PageRequest.of(3, 10));
    Page<EventAuditEntry> byStream = events.findByStreamId(ORDER, T0, T0, PageRequest.of(0, 10));
    Page<EventAuditEntry> eventsBeyond =
        events.findByCommandId(CommandId.of("cmd-1"), PageRequest.of(3, 10));

    assertThat(statements).as(statements.toString()).hasSize(5);
    assertThat(byUser.content()).hasSize(1);
    assertThat(byUser.totalElements()).isEqualTo(1);
    assertThat(byOutcome.totalElements()).isEqualTo(1);
    assertThat(beyond.content()).isEmpty();
    assertThat(beyond.totalElements()).isEqualTo(1);
    assertThat(byStream.content()).hasSize(1);
    assertThat(byStream.totalElements()).isEqualTo(1);
    assertThat(eventsBeyond.content()).isEmpty();
    assertThat(eventsBeyond.totalElements()).isEqualTo(1);
  }

  /**
   * {@code dataSource} with every statement its connections prepare added to {@code statements}.
   */
  private static DataSource countingStatements(DataSource dataSource, List<String> statements) {
    return (DataSource)
        java.lang.reflect.Proxy.newProxyInstance(
            SqliteAuditStoresTest.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              Object result = invoke(dataSource, method, args);
              if (!(result instanceof Connection conn)) {
                return result;
              }
              return java.lang.reflect.Proxy.newProxyInstance(
                  SqliteAuditStoresTest.class.getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (connProxy, connMethod, connArgs) -> {
                    if (connMethod.getName().equals("prepareStatement")) {
                      statements.add((String) connArgs[0]);
                    }
                    return invoke(conn, connMethod, connArgs);
                  });
            });
  }

  private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args)
      throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (java.lang.reflect.InvocationTargetException e) {
      throw e.getCause();
    }
  }

  /**
   * The page of a windowed read is read from the index on (occurred_at, id) in its order: the id
   * that breaks ties is in the index, so no term of the page's ORDER BY is sorted.
   */
  @Test
  void theOccurredAtIndexesEndWithTheId_soAPageIsReadInItsOrder() throws SQLException {
    SqliteDatabase database = migrated("order-plan.db", "");
    try (Connection conn = database.dataSource().getConnection()) {
      assertThat(plan(conn, SqliteCommandAuditQuery.FIND_BY_OUTCOME))
          .contains("USING INDEX idx_audit_occurred_at")
          .doesNotContain("TERM OF ORDER BY")
          .doesNotContain("PART OF ORDER BY");
      assertThat(
              plan(
                  conn,
                  "SELECT event_id FROM event_audit_log WHERE occurred_at >= ? AND occurred_at <= ?"
                      + " ORDER BY occurred_at, id LIMIT 10"))
          .contains("idx_event_audit_occurred_at")
          .doesNotContain("ORDER BY");
      assertThat(
              plan(
                  conn,
                  "SELECT event_id FROM event_audit_log WHERE aggregate_type = ? AND aggregate_id = ?"
                      + " AND occurred_at >= ? AND occurred_at <= ? ORDER BY occurred_at, id LIMIT 10"))
          .contains("idx_event_audit_stream")
          .doesNotContain("ORDER BY");
    }
  }

  private static String plan(Connection conn, String sql) throws SQLException {
    StringBuilder plan = new StringBuilder();
    try (PreparedStatement ps = conn.prepareStatement("EXPLAIN QUERY PLAN " + sql);
        ResultSet rs = ps.executeQuery()) {
      while (rs.next()) {
        plan.append(rs.getString("detail")).append('\n');
      }
    }
    return plan.toString();
  }
}
