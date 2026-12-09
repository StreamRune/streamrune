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
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
 * snapshot keeps from freezing it is reported, and the next start freezes it.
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

  @BeforeEach
  void captureLogs() {
    logs.start();
    factoryLog.addAppender(logs);
  }

  @AfterEach
  void releaseLogs() {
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
      assertThat(warnings())
          .singleElement()
          .asString()
          .startsWith("The row of global_offset_lock is not frozen")
          .contains("VACUUM (FREEZE) global_offset_lock");
      held.rollback();
    }
    logs.list.clear();

    factory(ds).initializeSchema();

    assertThat(frozen("lane_held")).as("the next start froze it").isTrue();
    assertThat(warnings()).isEmpty();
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
