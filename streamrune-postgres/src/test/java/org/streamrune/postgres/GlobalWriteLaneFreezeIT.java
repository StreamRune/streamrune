package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@code initializeSchema()} freezes the row of {@code global_offset_lock} after it applied the
 * baseline, and checks that the row is frozen: a {@code VACUUM} that another session's older
 * snapshot keeps from freezing it is tried again for a while and then reported, and the next start
 * freezes it; replicas that start together report nothing.
 */
@Testcontainers
class GlobalWriteLaneFreezeIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("lane_freeze");

  private static PGSimpleDataSource admin;

  private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
  private final Logger factoryLog =
      (Logger) LoggerFactory.getLogger(PostgresEventStoreFactory.class);

  @BeforeAll
  static void extension() throws SQLException {
    admin = dataSource(null);
    execute(admin, "CREATE EXTENSION IF NOT EXISTS pageinspect");
  }

  private Level configuredLevel;

  @BeforeEach
  void captureLogs() {
    logs.start();
    factoryLog.addAppender(logs);
    configuredLevel = factoryLog.getLevel();
    factoryLog.setLevel(Level.INFO);
  }

  @AfterEach
  void releaseLogs() {
    factoryLog.setLevel(configuredLevel);
    factoryLog.detachAppender(logs);
  }

  @Test
  void theStartThatCreatesTheLaneFreezesItsRow() throws SQLException {
    PGSimpleDataSource ds = schema("lane_fresh");

    factory(ds).initializeSchema();

    assertThat(frozen("lane_fresh")).isTrue();
    try (Connection conn = ds.getConnection()) {
      assertThat(PostgresEventStoreFactory.laneFrozen(conn)).isTrue();
    }
    assertThat(warnings()).isEmpty();
  }

  /**
   * A row an older snapshot keeps unfrozen: noted at INFO while the baseline is less than a minute
   * old, as replicas starting together hold such snapshots; reported at WARN by a start after that;
   * frozen by the next start once the snapshot is gone.
   */
  @Test
  void aRowAnOlderSnapshotKeptUnfrozen_isReported_andFrozenByTheNextStart() throws SQLException {
    PGSimpleDataSource ds = schema("lane_held");
    try (Connection held = admin.getConnection();
        Statement st = held.createStatement()) {
      held.setAutoCommit(false);
      st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
      st.execute("SELECT 1");

      factory(ds).initializeSchema();

      assertThat(frozen("lane_held")).as("VACUUM froze nothing under the older snapshot").isFalse();
      assertThat(warnings()).as("a baseline under a minute old").isEmpty();
      assertThat(infos())
          .singleElement()
          .asString()
          .startsWith("The row of global_offset_lock is not frozen yet");

      execute(
          admin,
          "UPDATE lane_held.flyway_schema_history_streamrune"
              + " SET installed_on = installed_on - interval '2 minutes'");
      logs.list.clear();

      factory(ds).initializeSchema();

      assertThat(frozen("lane_held")).isFalse();
      assertThat(warnings())
          .singleElement()
          .asString()
          .startsWith("The row of global_offset_lock is not frozen:")
          .contains("VACUUM (FREEZE) global_offset_lock");
      held.rollback();
    }
    logs.list.clear();

    factory(ds).initializeSchema();

    assertThat(frozen("lane_held")).as("the next start froze it").isTrue();
    assertThat(warnings()).isEmpty();
  }

  /**
   * The start's {@code VACUUM} is bounded: another session's open cursor pins the row's page, so
   * the {@code VACUUM} waits for the page's cleanup lock until its query timeout cancels it. The
   * start returns after the bound with one WARN, and the next start, with the page free, freezes
   * the row.
   */
  @Test
  // A separate thread: a VACUUM with no bound never returns while the page is pinned.
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aStartWhoseVacuumWaitsForThePageEndsAtItsBound() throws SQLException {
    PGSimpleDataSource ds = schema("lane_pinned");
    try (Connection held = admin.getConnection();
        Statement st = held.createStatement()) {
      held.setAutoCommit(false);
      st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
      st.execute("SELECT 1");
      factory(ds).initializeSchema();
      held.rollback();
    }
    assertThat(frozen("lane_pinned")).isFalse();
    logs.list.clear();

    long millis;
    try (Connection pin = admin.getConnection();
        Statement st = pin.createStatement()) {
      pin.setAutoCommit(false);
      st.execute("DECLARE pinned CURSOR FOR SELECT * FROM lane_pinned.global_offset_lock");
      st.execute("FETCH 1 FROM pinned");

      long started = System.nanoTime();
      factory(ds).initializeSchema();
      millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
      pin.rollback();
    }

    assertThat(millis)
        .isGreaterThanOrEqualTo(
            TimeUnit.SECONDS.toMillis(PostgresEventStoreFactory.FREEZE_BOUND_SECONDS))
        .isLessThan(15_000);
    assertThat(warnings())
        .singleElement()
        .asString()
        .startsWith("Could not freeze the row of global_offset_lock");
    assertThat(frozen("lane_pinned")).isFalse();
    logs.list.clear();

    factory(ds).initializeSchema();

    assertThat(frozen("lane_pinned")).isTrue();
    assertThat(warnings()).isEmpty();
  }

  /**
   * Replicas that start together on a new schema: the one that creates the row meets the others
   * waiting for the Flyway lock with snapshots older than the row, so its first {@code VACUUM}
   * freezes nothing. The row ends frozen and no start reports it.
   */
  @Test
  void replicasStartingTogetherFreezeTheRowAndReportNothing() throws Exception {
    startTogether("lane_together_", 5);
  }

  private void startTogether(String prefix, int runs) throws Exception {
    int replicas = 8;
    for (int run = 0; run < runs; run++) {
      String name = prefix + run;
      PGSimpleDataSource ds = schema(name);
      logs.list.clear();
      CyclicBarrier start = new CyclicBarrier(replicas);
      ExecutorService executor = Executors.newFixedThreadPool(replicas);
      try {
        List<Future<?>> starts = new ArrayList<>();
        for (int r = 0; r < replicas; r++) {
          starts.add(
              executor.submit(
                  () -> {
                    start.await(30, TimeUnit.SECONDS);
                    factory(ds).initializeSchema();
                    return null;
                  }));
        }
        for (Future<?> started : starts) {
          started.get(120, TimeUnit.SECONDS);
        }
      } finally {
        executor.shutdownNow();
      }

      assertThat(frozen(name)).as("run %d", run).isTrue();
      assertThat(warnings()).as("run %d", run).isEmpty();
    }
  }

  /**
   * A role that does not own the table cannot freeze the row: the server skips the table with a
   * warning, and the start reports the row at once instead of trying again.
   */
  @Test
  void aStartOfARoleThatDoesNotOwnTheTableReportsTheRowWithoutWaiting() throws SQLException {
    PGSimpleDataSource ds = schema("lane_not_owner");
    try (Connection held = admin.getConnection();
        Statement st = held.createStatement()) {
      held.setAutoCommit(false);
      st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
      st.execute("SELECT 1");
      factory(ds).initializeSchema();
      held.rollback();
    }
    assertThat(frozen("lane_not_owner")).isFalse();
    execute(
        admin,
        "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lane_runtime') THEN"
            + " CREATE ROLE lane_runtime LOGIN PASSWORD 'runtime'; END IF; END $$");
    execute(admin, "GRANT USAGE ON SCHEMA lane_not_owner TO lane_runtime");
    execute(
        admin,
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA lane_not_owner"
            + " TO lane_runtime");
    PGSimpleDataSource runtime = dataSource("lane_not_owner");
    runtime.setUser("lane_runtime");
    runtime.setPassword("runtime");
    logs.list.clear();

    long started = System.nanoTime();
    factory(runtime).initializeSchema();
    long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

    assertThat(frozen("lane_not_owner")).isFalse();
    assertThat(warnings())
        .singleElement()
        .asString()
        .startsWith("The row of global_offset_lock is not frozen");
    assertThat(millis).isLessThan(PostgresEventStoreFactory.FREEZE_SETTLE_MILLIS);
  }

  @Test
  void aFrozenRowIsLeftAlone() throws SQLException {
    PGSimpleDataSource ds = schema("lane_twice");
    factory(ds).initializeSchema();
    long vacuums = vacuums("lane_twice");

    factory(ds).initializeSchema();

    assertThat(vacuums("lane_twice")).isEqualTo(vacuums);
    assertThat(warnings()).isEmpty();
  }

  private List<String> infos() {
    return logs.list.stream()
        .filter(e -> e.getLevel() == Level.INFO)
        .map(ILoggingEvent::getFormattedMessage)
        .filter(m -> m.contains("global_offset_lock"))
        .toList();
  }

  private List<String> warnings() {
    return logs.list.stream()
        .filter(e -> e.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .filter(m -> m.contains("global_offset_lock"))
        .toList();
  }

  private static PostgresEventStoreFactory factory(PGSimpleDataSource ds) {
    return new PostgresEventStoreFactory(ds, SimpleEventTypeRegistry.builder().build());
  }

  /** Whether the lock row of {@code schema} is frozen, read from its page. */
  private static boolean frozen(String schema) throws SQLException {
    return scalar(
            "SELECT t_infomask & 768 FROM heap_page_items(get_raw_page('"
                + schema
                + ".global_offset_lock', 0)) WHERE lp_flags = 1")
        == 768;
  }

  /** The manual vacuums of the lock table of {@code schema}. */
  private static long vacuums(String schema) throws SQLException {
    return scalar(
        "SELECT vacuum_count FROM pg_stat_user_tables WHERE schemaname = '"
            + schema
            + "' AND relname = 'global_offset_lock'");
  }

  private static PGSimpleDataSource schema(String name) throws SQLException {
    execute(admin, "CREATE SCHEMA " + name);
    return dataSource(name);
  }

  private static PGSimpleDataSource dataSource(String schema) {
    PGSimpleDataSource ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl());
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    if (schema != null) {
      ds.setCurrentSchema(schema);
    }
    return ds;
  }

  private static long scalar(String sql) throws SQLException {
    try (Connection conn = admin.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static void execute(PGSimpleDataSource ds, String sql) throws SQLException {
    try (Connection conn = ds.getConnection();
        Statement st = conn.createStatement()) {
      st.execute(sql);
    }
  }
}
