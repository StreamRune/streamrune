package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * What the bulk contract cannot see of the JDBC repository's bulk methods: the order in which a
 * call locks its rows, the number of its statements, their plans, and the transaction around the
 * statements of a long call.
 */
@Testcontainers
class JdbcProjectionRepositoryBulkTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_bulk");

  private static final AtomicInteger NAMES = new AtomicInteger();
  private static final int LONG_CALL = 2_500;

  static PGSimpleDataSource dataSource;

  record View(String id, String value) {}

  @BeforeAll
  static void initSchema() {
    dataSource = dataSource("");
    ReadModelTestSchema.apply(dataSource);
  }

  /** A data source whose sessions start with {@code options}, for example {@code -c x=y}. */
  private static PGSimpleDataSource dataSource(String options) {
    var source = new PGSimpleDataSource();
    source.setUrl(PG.getJdbcUrl());
    source.setUser(PG.getUsername());
    source.setPassword(PG.getPassword());
    source.setOptions(options);
    return source;
  }

  private static ProjectionName freshName() {
    return ProjectionName.of("bulk_" + NAMES.incrementAndGet());
  }

  private static List<String> ids(int count) {
    return IntStream.range(0, count).mapToObj(i -> "row-%05d".formatted(i)).toList();
  }

  private static Map<String, View> views(String value, List<String> ids) {
    var views = new LinkedHashMap<String, View>();
    ids.forEach(id -> views.put(id, new View(id, value)));
    return views;
  }

  private static void execute(String sql) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(sql);
    }
  }

  private static List<String> column(Connection conn, String sql) throws SQLException {
    var values = new ArrayList<String>();
    try (var stmt = conn.createStatement();
        var rs = stmt.executeQuery(sql)) {
      while (rs.next()) {
        values.add(rs.getString(1));
      }
    }
    return values;
  }

  // ---- lock order ----

  private static final String NO_INDEX_SCAN =
      " -c enable_indexscan=off -c enable_indexonlyscan=off";

  /**
   * Session settings that leave the planner one way to scan the rows it locks and one to join.
   *
   * <p>A hash and a merge join read the whole table for the delete, and a bitmap scan cannot: it
   * needs a condition on the index. With every other scan off, PostgreSQL 17 falls back to a nested
   * loop and 18 to a sequential scan. The two joins therefore leave the index scan on beside the
   * bitmap scan. The rows to lock are still read by the bitmap scan, which is the cheaper one
   * there.
   */
  static Stream<Arguments> plans() {
    var scans =
        Map.of(
            "Seq Scan", NO_INDEX_SCAN + " -c enable_bitmapscan=off",
            "Bitmap Heap Scan", " -c enable_seqscan=off",
            "Index Scan using", " -c enable_seqscan=off -c enable_bitmapscan=off");
    var joins =
        Map.of(
            "Hash Join", " -c enable_mergejoin=off -c enable_nestloop=off",
            "Merge Join", " -c enable_hashjoin=off -c enable_nestloop=off",
            "Nested Loop", " -c enable_hashjoin=off -c enable_mergejoin=off");
    return scans.entrySet().stream()
        .flatMap(
            scan ->
                joins.entrySet().stream()
                    .map(
                        join ->
                            Arguments.of(
                                scan.getKey(),
                                join.getKey(),
                                scan.getValue()
                                    + join.getValue()
                                    + (scan.getKey().startsWith("Bitmap")
                                            && join.getKey().equals("Nested Loop")
                                        ? NO_INDEX_SCAN
                                        : ""))));
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("plans")
  void deleteAllByIdLocksInIdOrder_underEveryPlan(String scan, String join, String options)
      throws Exception {
    var planned = dataSource(options);
    var name = tableInDescendingHeapOrder();
    assertThat(plan(planned, JdbcProjectionRepository.DELETE_ALL, name, ids(10)))
        .as("the scan that feeds the locks, then the join of the delete")
        .containsPattern("(?s)LockRows.*" + scan + ".*" + join);

    assertLocksAscending(
        name, () -> new JdbcProjectionRepository(planned).deleteAllById(name, descending(10)));

    assertThat(new JdbcProjectionRepository(dataSource).findAll(name, View.class)).isEmpty();
  }

  @Test
  void saveAllLocksExistingRowsInIdOrder() throws Exception {
    // The array is sorted and unnest reads it in order, so no run shows this clause missing.
    assertThat(JdbcProjectionRepository.UPSERT_ALL).contains("WITH ORDINALITY", "ORDER BY u.ord");
    var name = tableInDescendingHeapOrder();
    var repo = new JdbcProjectionRepository(dataSource);
    assertLocksAscending(name, () -> repo.saveAll(name, views("new", descending(10))));
    assertThat(repo.findAllById(name, ids(10), View.class)).isEqualTo(views("new", ids(10)));
  }

  /** While another transaction holds the insert of one id, only smaller ids are inserted. */
  @Test
  void saveAllInsertsNewRowsInIdOrder() throws Exception {
    var name = freshName();
    var repo = new JdbcProjectionRepository(dataSource);
    repo.findAll(name, View.class); // creates the table
    String table = name.value() + "_view";
    String insert = "INSERT INTO " + table + " (id, data) VALUES ('%s', '{}')";
    // The blocker closes first: after a failed assertion the call goes on and the executor can
    // close.
    try (var executor = Executors.newSingleThreadExecutor();
        var blocker = dataSource.getConnection()) {
      blocker.setAutoCommit(false);
      blocker.createStatement().execute(insert.formatted("row-00005"));
      var call = executor.submit(() -> repo.saveAll(name, views("new", descending(10))));
      awaitBlockedOn(table);

      try (var probe = dataSource("-c lock_timeout=200ms").getConnection()) {
        probe.setAutoCommit(false);
        assertThatThrownBy(() -> probe.createStatement().execute(insert.formatted("row-00004")))
            .isInstanceOfSatisfying(
                SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("55P03"));
        probe.rollback();
        probe.createStatement().execute(insert.formatted("row-00006"));
        probe.rollback();
      }
      blocker.rollback();
      call.get(30, TimeUnit.SECONDS);
    }
    assertThat(repo.findAll(name, View.class)).hasSize(10);
  }

  private static List<String> descending(int count) {
    var ids = new ArrayList<>(ids(count));
    Collections.reverse(ids);
    return ids;
  }

  /** Ten rows whose order in the heap is the reverse of their id order. */
  private static ProjectionName tableInDescendingHeapOrder() throws SQLException {
    var name = freshName();
    var repo = new JdbcProjectionRepository(dataSource);
    descending(10).forEach(id -> repo.save(name, id, new View(id, "old")));
    try (var conn = dataSource.getConnection()) {
      assertThat(column(conn, "SELECT id FROM " + name.value() + "_view ORDER BY ctid"))
          .isEqualTo(descending(10));
    }
    return name;
  }

  /**
   * Updates the sixth of ten rows in an open transaction, runs {@code call} until it waits for that
   * lock, and asserts that it holds the locks of exactly the five rows before it. The call then
   * goes on over the committed update.
   */
  private static void assertLocksAscending(ProjectionName name, Runnable call) throws Exception {
    String table = name.value() + "_view";
    // The blocker closes first: after a failed assertion the call goes on and the executor can
    // close.
    try (var executor = Executors.newSingleThreadExecutor();
        var blocker = dataSource.getConnection()) {
      blocker.setAutoCommit(false);
      blocker
          .createStatement()
          .execute("UPDATE " + table + " SET version = version + 1 WHERE id = 'row-00005'");
      var running = executor.submit(call);
      awaitBlockedOn(table);

      try (var probe = dataSource.getConnection()) {
        assertThat(column(probe, "SELECT id FROM " + table + " ORDER BY id FOR UPDATE SKIP LOCKED"))
            .isEqualTo(ids(10).subList(6, 10));
      }
      blocker.commit();
      running.get(30, TimeUnit.SECONDS);
    }
  }

  private static void awaitBlockedOn(String table) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    try (var conn = dataSource.getConnection()) {
      while (column(
              conn,
              "SELECT pid FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%"
                  + table
                  + "%' AND pid <> pg_backend_pid()")
          .isEmpty()) {
        assertThat(System.nanoTime()).as("the call waits for the lock").isLessThan(deadline);
        Thread.sleep(10);
      }
    }
  }

  enum Opponent {
    UPSERT,
    DELETE
  }

  /** Two writers of the same 500 rows, given in opposite order, released together 200 times. */
  @ParameterizedTest
  @EnumSource(Opponent.class)
  void overlappingCallsDoNotDeadlock(Opponent opponent) throws Exception {
    var name = freshName();
    var repo = new JdbcProjectionRepository(dataSource);
    repo.saveAll(name, views("first", ids(500)));
    var together = new CyclicBarrier(2);
    Callable<Void> upserts =
        () -> {
          for (int round = 0; round < 200; round++) {
            together.await(30, TimeUnit.SECONDS);
            repo.saveAll(name, views("a" + round, ids(500)));
          }
          return null;
        };
    Callable<Void> opposite =
        () -> {
          for (int round = 0; round < 200; round++) {
            together.await(30, TimeUnit.SECONDS);
            switch (opponent) {
              case UPSERT -> repo.saveAll(name, views("b" + round, descending(500)));
              case DELETE -> repo.deleteAllById(name, descending(500));
            }
          }
          return null;
        };
    try (var executor = Executors.newFixedThreadPool(2)) {
      var first = executor.submit(upserts);
      var second = executor.submit(opposite);
      first.get(120, TimeUnit.SECONDS); // a deadlock is an EventStoreException caused by 40P01
      second.get(120, TimeUnit.SECONDS);
    }
  }

  // ---- statements and plans ----

  private static String plan(DataSource source, String sql, ProjectionName name, List<String> ids)
      throws SQLException {
    try (var conn = source.getConnection();
        var ps = conn.prepareStatement("EXPLAIN " + sql.formatted(name.value() + "_view"))) {
      ps.setArray(1, conn.createArrayOf("text", ids.toArray()));
      var lines = new ArrayList<String>();
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          lines.add(rs.getString(1));
        }
      }
      return String.join("\n", lines);
    }
  }

  /** The primary key serves a thousand ids of a large table, in the read and in the delete. */
  @Test
  void aThousandIdsAreLookedUpThroughThePrimaryKey() throws SQLException {
    var name = freshName();
    new JdbcProjectionRepository(dataSource).findAll(name, View.class); // creates the table
    String table = name.value() + "_view";
    execute(
        "INSERT INTO "
            + table
            + " (id, data) SELECT 'row-' || lpad(n::text, 5, '0'),"
            + " jsonb_build_object('id', n, 'value', repeat(md5(n::text), 12))"
            + " FROM generate_series(0, 99999) AS n");
    execute("ANALYZE " + table);
    var spread = IntStream.range(0, 1_000).mapToObj(i -> "row-%05d".formatted(i * 97)).toList();

    for (String sql :
        List.of(JdbcProjectionRepository.SELECT_BY_IDS, JdbcProjectionRepository.DELETE_ALL)) {
      String plan = plan(dataSource, sql, name, spread);
      assertThat(plan).contains(table + "_pkey").doesNotContain("Seq Scan");
    }
  }

  /** Counts every execution of a statement on the connections of {@code delegate}. */
  private static DataSource counting(DataSource delegate, AtomicInteger executions) {
    return proxy(
        DataSource.class,
        delegate,
        (method, result) ->
            method.equals("getConnection")
                ? proxy(
                    Connection.class,
                    (Connection) result,
                    (onConnection, statement) ->
                        onConnection.equals("prepareStatement")
                            ? proxy(
                                PreparedStatement.class,
                                (PreparedStatement) statement,
                                (onStatement, answer) -> {
                                  if (onStatement.startsWith("execute")) {
                                    executions.incrementAndGet();
                                  }
                                  return answer;
                                })
                            : statement)
                : result);
  }

  private interface Answer {
    Object of(String method, Object result);
  }

  private static <T> T proxy(Class<T> type, T delegate, Answer answer) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              try {
                return answer.of(method.getName(), method.invoke(delegate, args));
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            }));
  }

  /** A batch that reads, saves and deletes the rows of its events once each. */
  @Test
  void theStatementsOfABatchDoNotGrowWithItsRows() {
    var executions = new AtomicInteger();
    var repo = new JdbcProjectionRepository(counting(dataSource, executions));
    var name = freshName();
    repo.saveAll(name, views("old", ids(1_000)));
    var counts = new ArrayList<Integer>();
    long offset = 0;
    for (int rows : new int[] {0, 1, 200, 1_000}) {
      executions.set(0);
      repo.executeAtomically(
          name,
          List.of(),
          GlobalOffset.of(++offset),
          0L,
          tx -> {
            tx.findAllById(name, ids(rows), View.class);
            tx.saveAll(name, views("new", ids(rows)));
            tx.deleteAllById(name, ids(rows));
          },
          null);
      counts.add(executions.get());
    }
    int checkpoint = counts.getFirst();
    assertThat(checkpoint).as("the statements of the checkpoint alone").isPositive();
    assertThat(counts).containsExactly(checkpoint, checkpoint + 3, checkpoint + 3, checkpoint + 3);
  }

  /** Rows whose ids and JSON fill a statement to its byte limit, and one byte more. */
  @Test
  void documentsNearTheByteLimitAreStored() {
    var executions = new AtomicInteger();
    var repo = new JdbcProjectionRepository(counting(dataSource, executions));
    var name = freshName();
    repo.saveAll(name, Map.of("a", new View("a", "")));
    long overhead = 2 * ("a".length() + "{\"id\":\"a\",\"value\":\"\"}".length());
    int filler = (int) (ReadModelChunks.MAX_BYTES - overhead);
    for (int extra : new int[] {0, 1}) {
      var rows = Map.of("a", new View("a", ""), "b", new View("b", "x".repeat(filler + extra)));
      executions.set(0);
      repo.saveAll(name, rows);
      assertThat(executions.get()).isEqualTo(1 + extra);
      assertThat(repo.findAllById(name, List.of("a", "b"), View.class)).isEqualTo(rows);
    }
  }

  /** The bulk upsert stores byte for byte the JSON and the ids the single one stores. */
  @Test
  void arrayElementsAreStoredAsSingleParametersAre() throws SQLException {
    var repo = new JdbcProjectionRepository(dataSource);
    var single = freshName();
    var bulk = freshName();
    var rows = new LinkedHashMap<String, View>();
    for (char c = 1; c < 0x100; c++) {
      String id = "<" + c + ">" + c + c;
      rows.put(id, new View(id, c + "\\" + c + "\"" + c + ",{" + c + "}NULL"));
    }
    for (String id : List.of("NULL", "{}", "{\"a\",b}", "\\\\x41", "'); --", "\uD83D\uDE00")) {
      rows.put(id, new View(id, id));
    }
    rows.forEach((id, view) -> repo.save(single, id, view));
    repo.saveAll(bulk, rows);

    try (var conn = dataSource.getConnection()) {
      assertThat(
              column(
                  conn,
                  "SELECT count(*) FROM %s_view s JOIN %s_view b ON s.id = b.id AND s.data = b.data"
                      .formatted(single.value(), bulk.value())))
          .containsExactly(String.valueOf(rows.size()));
    }
    assertThat(repo.findAllById(bulk, rows.keySet(), View.class)).isEqualTo(rows);
    repo.deleteAllById(bulk, rows.keySet());
    assertThat(repo.findAll(bulk, View.class)).isEmpty();
  }

  @Test
  void anEmptyCallInABatchCreatesNoTable() throws SQLException {
    var name = freshName();
    new JdbcProjectionRepository(dataSource)
        .executeReplay(
            name,
            List.of(),
            tx -> {
              tx.saveAll(name, Map.of());
              tx.deleteAllById(name, List.of());
              tx.findAllById(name, List.of(), View.class);
            });
    try (var conn = dataSource.getConnection()) {
      assertThat(column(conn, "SELECT to_regclass('" + name.value() + "_view')"))
          .containsExactly((String) null);
    }
  }

  /**
   * An updater that swallowed a failure does not read the success of an empty call as a sign that
   * its transaction still lives: the call fails as one with a row does.
   */
  @Test
  void anEmptyCallInAFailedTransactionFails() {
    var name = freshName();
    var repo = new JdbcProjectionRepository(dataSource);
    repo.saveAll(name, views("old", List.of("a")));

    assertThatThrownBy(
            () ->
                repo.executeAtomically(
                    name,
                    List.of(),
                    GlobalOffset.of(1),
                    0L,
                    tx -> {
                      tx.saveAll(name, Map.of());
                      assertThatThrownBy(() -> tx.saveAll(name, views("U+0000: \0", List.of("a"))))
                          .isInstanceOf(EventStoreException.class);
                      assertEmptyCallsFailAsCallsWithARow(tx, name, "25P02");
                    },
                    null))
        .isInstanceOf(EventStoreException.class);
    assertThat(repo.findAllById(name, List.of("a"), View.class))
        .isEqualTo(views("old", List.of("a")));
  }

  @Test
  void anEmptyCallOnARepositoryKeptAfterItsBatchFails() {
    assertEmptyCallsFailAsCallsWithARow(keptAfterItsBatch(dataSource), KEPT, "08003");
    try (var pool = new HikariDataSource()) {
      pool.setDataSource(dataSource);
      // HikariCP's closed connection names no SQL state.
      assertEmptyCallsFailAsCallsWithARow(keptAfterItsBatch(pool), KEPT, null);
    }
  }

  private static final ProjectionName KEPT = ProjectionName.of("bulk_kept");

  private static ProjectionRepository keptAfterItsBatch(DataSource source) {
    var repo = new JdbcProjectionRepository(source);
    var kept = new AtomicReference<ProjectionRepository>();
    repo.executeReplay(KEPT, List.of(), kept::set);
    repo.prepareReadModel(KEPT);
    return kept.get();
  }

  private static void assertEmptyCallsFailAsCallsWithARow(
      ProjectionRepository tx, ProjectionName name, String sqlState) {
    for (var ids : List.of(List.<String>of(), List.of("a"))) {
      var calls =
          List.<Runnable>of(
              () -> tx.findAllById(name, ids, View.class),
              () -> tx.saveAll(name, views("new", ids)),
              () -> tx.deleteAllById(name, ids));
      for (Runnable call : calls) {
        assertThatThrownBy(call::run)
            .isInstanceOf(EventStoreException.class)
            .cause()
            .isInstanceOfSatisfying(
                SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo(sqlState));
      }
    }
  }

  /** As every single-row call does, although an empty call does nothing. */
  @Test
  void anEmptyCallRefusesANameThatIsNoTable() {
    var repo = new JdbcProjectionRepository(dataSource);
    var illegal = ProjectionName.of("Not-A-Table");
    assertEmptyCallsRefuse(repo, illegal);
    repo.executeReplay(freshName(), List.of(), tx -> assertEmptyCallsRefuse(tx, illegal));
  }

  private static void assertEmptyCallsRefuse(ProjectionRepository repo, ProjectionName name) {
    assertThatThrownBy(() -> repo.saveAll(name, Map.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> repo.deleteAllById(name, List.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> repo.findAllById(name, List.of(), View.class))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /** The delete's locking read raises the failure a single {@code delete} meets there too. */
  @Test
  void underRepeatableReadADeleteThatMeetsAChangedRowFailsAndDeletesNothing() throws Exception {
    var name = tableInDescendingHeapOrder();
    String table = name.value() + "_view";
    var repo =
        new JdbcProjectionRepository(
            dataSource("-c default_transaction_isolation=repeatable\\ read"));
    try (var executor = Executors.newSingleThreadExecutor();
        var blocker = dataSource.getConnection()) {
      blocker.setAutoCommit(false);
      blocker
          .createStatement()
          .execute("UPDATE " + table + " SET version = version + 1 WHERE id = 'row-00005'");
      var call = executor.submit(() -> repo.deleteAllById(name, ids(10)));
      awaitBlockedOn(table);
      blocker.commit();

      assertThatThrownBy(() -> call.get(30, TimeUnit.SECONDS))
          .cause()
          .isInstanceOf(EventStoreException.class)
          .cause()
          .isInstanceOfSatisfying(
              SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("40001"));
    }
    assertThat(new JdbcProjectionRepository(dataSource).findAll(name, View.class)).hasSize(10);
  }

  // ---- one transaction for a call of several statements ----

  /**
   * Hands out {@code connection} for every call and never closes or resets it, so a call finds the
   * connection as the one before left it.
   */
  private static DataSource poolOf(Connection connection) {
    return poolOf(connection, method -> {});
  }

  /** Runs before a method of the connection, by its name, and can fail it. */
  private interface BeforeCall {
    void of(String method) throws SQLException;
  }

  private static DataSource poolOf(Connection connection, BeforeCall before) {
    var pooled =
        (Connection)
            Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("close")) {
                    return null;
                  }
                  before.of(method.getName());
                  try {
                    return method.invoke(connection, args);
                  } catch (InvocationTargetException e) {
                    throw e.getCause();
                  }
                });
    return proxy(
        DataSource.class,
        dataSource,
        (method, result) -> {
          if (!method.equals("getConnection")) {
            return result;
          }
          try {
            ((Connection) result).close();
          } catch (SQLException e) {
            throw new IllegalStateException(e);
          }
          return pooled;
        });
  }

  /** The server knows nothing of such a failure, so only a rollback undoes the first statement. */
  @Test
  void aFailureBetweenTwoStatementsRollsTheFirstBack() throws SQLException {
    var name = freshName();
    var old = views("old", ids(LONG_CALL));
    new JdbcProjectionRepository(dataSource).saveAll(name, old);
    var arrays = new AtomicInteger();
    var failAt = new AtomicInteger();
    try (var connection = dataSource.getConnection()) {
      var repo =
          new JdbcProjectionRepository(
              poolOf(
                  connection,
                  method -> {
                    if (method.equals("createArrayOf")
                        && arrays.incrementAndGet() == failAt.get()) {
                      throw new SQLException("injected");
                    }
                  }));

      failAt.set(3); // a save binds two arrays per statement
      assertThatThrownBy(() -> repo.saveAll(name, views("new", ids(LONG_CALL))))
          .hasRootCauseMessage("injected");
      arrays.set(0);
      failAt.set(2); // a delete binds one
      assertThatThrownBy(() -> repo.deleteAllById(name, ids(LONG_CALL)))
          .hasRootCauseMessage("injected");
    }
    var stored = new JdbcProjectionRepository(dataSource);
    assertThat(stored.findAllById(name, ids(LONG_CALL), View.class)).isEqualTo(old);
  }

  @Test
  void aFailedCommitFailsTheCallAndLeavesNoRow() throws SQLException {
    var name = freshName();
    try (var connection = dataSource.getConnection()) {
      var repo =
          new JdbcProjectionRepository(
              poolOf(
                  connection,
                  method -> {
                    if (method.equals("commit")) {
                      throw new SQLException("injected");
                    }
                  }));
      assertThatThrownBy(() -> repo.saveAll(name, views("new", ids(LONG_CALL))))
          .isInstanceOf(EventStoreException.class)
          .hasRootCauseMessage("injected");
    }
    assertThat(new JdbcProjectionRepository(dataSource).findAll(name, View.class)).isEmpty();
  }

  @ParameterizedTest(name = "autoCommit={0}")
  @ValueSource(booleans = {true, false})
  void aFailureInALaterStatementRollsTheWholeCallBack(boolean autoCommit) throws SQLException {
    var name = freshName();
    var ids = new ArrayList<>(ids(LONG_CALL));
    ids.add("zzz");
    var old = views("old", ids);
    try (var connection = dataSource.getConnection()) {
      connection.setAutoCommit(autoCommit);
      ProjectionRepository repo = new JdbcProjectionRepository(poolOf(connection));
      repo.saveAll(name, old);
      String table = name.value() + "_view";
      execute(
          "CREATE FUNCTION refuse_%1$s() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN"
                  .formatted(table)
              + " RAISE EXCEPTION 'refused'; END $$");
      execute(
          "CREATE TRIGGER refuse BEFORE UPDATE OR DELETE ON %1$s FOR EACH ROW WHEN (OLD.id = 'zzz')"
                  .formatted(table)
              + " EXECUTE FUNCTION refuse_%1$s()".formatted(table));

      assertThatThrownBy(() -> repo.saveAll(name, views("new", ids)))
          .isInstanceOf(EventStoreException.class)
          .hasMessage(
              "Failed to save projections: "
                  + name.value()
                  + " (a statement of 501 rows, ids row-02000 to zzz)")
          .hasRootCauseInstanceOf(SQLException.class);
      assertThat(repo.findAllById(name, ids, View.class)).isEqualTo(old);

      assertThatThrownBy(() -> repo.deleteAllById(name, ids))
          .isInstanceOf(EventStoreException.class)
          .hasMessage(
              "Failed to delete projections: "
                  + name.value()
                  + " (a statement of 501 rows, ids row-02000 to zzz)")
          .hasRootCauseInstanceOf(SQLException.class);
      assertThat(repo.findAllById(name, ids, View.class)).isEqualTo(old);

      // The connection goes on in the mode the pool hands it out in.
      var kept = List.of("zzz");
      repo.deleteAllById(name, ids.subList(0, LONG_CALL));
      try (var conn = dataSource.getConnection()) {
        assertThat(column(conn, "SELECT id FROM " + table)).isEqualTo(kept);
      }
      assertThat(connection.getAutoCommit()).isEqualTo(autoCommit);
    }
  }
}
