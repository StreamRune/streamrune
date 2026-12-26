package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.stream.Stream;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@code V002} on checkpoint tables that hold rows: every projection that has a row began at the
 * first event, so its start is recorded as {@code 0}, also when it has processed nothing. Also the
 * ways an application that manages the schema itself applies it, as the production guide says.
 */
@Testcontainers
class CheckpointStartMigrationTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("checkpoint_start_migration");

  static Stream<Arguments> series() {
    return Stream.of(
        Arguments.of(ShippedMigrationSeries.EVENT_STORE, CheckpointTable.SUBSCRIPTION),
        Arguments.of(ShippedMigrationSeries.READ_MODEL, CheckpointTable.READ_MODEL));
  }

  @ParameterizedTest
  @MethodSource("series")
  void everyExistingRowHasTheFirstEventAsItsStart(
      ShippedMigrationSeries series, CheckpointTable table) throws Exception {
    var dataSource = schema("start_" + table.name().toLowerCase(Locale.ROOT));
    var flyway = series.configure(dataSource).table("history");
    flyway.target("1").load().migrate();
    execute(
        dataSource,
        "INSERT INTO "
            + table.tableName()
            + " (projection_name, last_offset, epoch) VALUES ('ahead', 7, 3), ('waiting', 0, 0)");

    flyway.target("latest").load().migrate();

    var fence = new PostgresCheckpointFence(table);
    var ahead = ProjectionName.of("ahead");
    var waiting = ProjectionName.of("waiting");
    assertEquals(Optional.of(GlobalOffset.initial()), fence.startOffset(dataSource, ahead));
    assertEquals(GlobalOffset.of(7), fence.lastOffset(dataSource, ahead));
    assertEquals(3L, fence.readEpoch(dataSource, ahead));
    assertEquals(Optional.of(GlobalOffset.initial()), fence.startOffset(dataSource, waiting));
    assertFalse(
        fence.begin(dataSource, waiting, GlobalOffset.of(9)),
        "a projection that waits for its first event reads it");

    var later = ProjectionName.of("later");
    fence.stampEpoch(dataSource, later, 1L);
    assertEquals(Optional.empty(), fence.startOffset(dataSource, later), "a row written since");
    assertTrue(fence.begin(dataSource, later, GlobalOffset.of(9)));
  }

  /**
   * A transaction that keeps the checkpoint table, as an open projection batch does, fails the
   * start of an application after a bounded wait instead of holding up every projection. The
   * failure says why, changes nothing, and the next start applies the migration. The bare script
   * keeps to the bound too, also on a connection that commits every statement.
   */
  @ParameterizedTest
  @MethodSource("series")
  @Timeout(60)
  void aStartThatDoesNotGetTheTableFailsAndTheNextOneMigrates(
      ShippedMigrationSeries series, CheckpointTable table) throws Exception {
    var dataSource = schema("locked_" + table.name().toLowerCase(Locale.ROOT));
    boolean eventStore = series == ShippedMigrationSeries.EVENT_STORE;
    String directory = eventStore ? "streamrune-migration" : "readmodel-migration";
    String history = eventStore ? "streamrune" : "readmodel";
    ownFlyway(dataSource, directory, history).target("1").load().migrate();
    execute(
        dataSource,
        "INSERT INTO "
            + table.tableName()
            + " (projection_name, last_offset, epoch) VALUES ('running', 0, 3)");
    Runnable start =
        eventStore
            ? () ->
                new PostgresEventStoreFactory(dataSource, SimpleEventTypeRegistry.builder().build())
                    .create()
            : () ->
                PostgresReadModelStore.create("locked", dataSource, new ObjectMapper(), true, true);
    String script = script(series, 1);

    try (var batch = dataSource.getConnection();
        var statement = batch.createStatement();
        var threads = Executors.newVirtualThreadPerTaskExecutor()) {
      batch.setAutoCommit(false);
      statement.execute(
          "UPDATE " + table.tableName() + " SET epoch = 4 WHERE projection_name = 'running'");

      var bareScript =
          threads.submit(() -> assertThrows(SQLException.class, () -> execute(dataSource, script)));
      var refused = assertThrows(FlywayException.class, start::run);

      assertTrue(
          refused.getMessage().contains("V002 got no lock on " + table.tableName()),
          refused::getMessage);
      assertEquals("55P03", bareScript.get().getSQLState());
      batch.commit(); // the running instance was not disturbed
    }
    var fence = new PostgresCheckpointFence(table);
    var running = ProjectionName.of("running");
    assertEquals(4L, fence.readEpoch(dataSource, running));

    start.run();

    assertEquals(Optional.of(GlobalOffset.initial()), fence.startOffset(dataSource, running));
  }

  /** The bound ends with the script's transaction: the connection goes back to a pool. */
  @ParameterizedTest
  @MethodSource("series")
  void theBoundDoesNotStayOnTheConnection(ShippedMigrationSeries series, CheckpointTable table)
      throws Exception {
    var dataSource = schema("bound_" + table.name().toLowerCase(Locale.ROOT));
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(script(series, 0));
      stmt.execute("SET lock_timeout = '3s'");

      stmt.execute(script(series, 1));

      try (var rows = stmt.executeQuery("SHOW lock_timeout")) {
        assertTrue(rows.next());
        assertEquals("3s", rows.getString(1));
      }
    }
  }

  /** An application with auto-initialization off that keeps to its own Flyway run. */
  @Test
  void theFlywayRunThatAppliedTheBaselineUpgradesASelfManagedSchema() throws Exception {
    var dataSource = schema("self_managed_flyway");
    var eventStore = ownFlyway(dataSource, "streamrune-migration", "streamrune");
    var readModel = ownFlyway(dataSource, "readmodel-migration", "readmodel");
    eventStore.target("1").load().migrate();
    readModel.target("1").load().migrate();
    assertFalse(SchemaValidator.validate(dataSource).isValid());
    assertFalse(SchemaValidator.validateReadModel(dataSource).isValid());

    eventStore.target("latest").load().migrate();
    readModel.target("latest").load().migrate();

    assertEquals(List.of(), SchemaValidator.validate(dataSource).issues());
    assertEquals(List.of(), SchemaValidator.validateReadModel(dataSource).issues());
  }

  /** The bare script adds the column and leaves the history at 1. */
  @Test
  void theBareScriptDoesNotUpgradeASchemaThatFlywayManages() throws Exception {
    var dataSource = schema("self_managed_script");
    var eventStore = ownFlyway(dataSource, "streamrune-migration", "streamrune");
    eventStore.target("1").load().migrate();

    execute(dataSource, script(ShippedMigrationSeries.EVENT_STORE, 1));

    assertEquals(
        List.of(
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                "flyway_schema_history_streamrune",
                "Database schema version (1) is behind expected version (2) — run migrations")),
        SchemaValidator.validate(dataSource).issues());
    var refused =
        assertThrows(FlywayException.class, () -> eventStore.target("latest").load().migrate());
    assertTrue(refused.getMessage().contains("already exists"), refused::getMessage);
  }

  @Test
  void theBareScriptIsEnoughForASchemaWithoutAHistoryTable() throws Exception {
    var dataSource = schema("no_history");
    execute(dataSource, script(ShippedMigrationSeries.EVENT_STORE, 0));
    execute(dataSource, script(ShippedMigrationSeries.EVENT_STORE, 1));

    var result = SchemaValidator.validate(dataSource);

    assertTrue(result.isValid(), () -> "Validation failed: " + result.issues());
    assertEquals(
        List.of(SchemaIssue.Severity.WARNING),
        result.issues().stream().map(SchemaIssue::severity).toList());
  }

  private static FluentConfiguration ownFlyway(
      PGSimpleDataSource dataSource, String directory, String history) {
    return Flyway.configure()
        .dataSource(dataSource)
        .locations("classpath:db/" + directory)
        .table("flyway_schema_history_" + history)
        .baselineOnMigrate(true)
        .baselineVersion("0");
  }

  private static String script(ShippedMigrationSeries series, int index) throws IOException {
    var path = "/" + series.scriptPaths().get(index);
    try (var in = CheckpointStartMigrationTest.class.getResourceAsStream(path)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private static PGSimpleDataSource schema(String name) throws SQLException {
    var admin = dataSource();
    execute(admin, "CREATE SCHEMA " + name);
    var dataSource = dataSource();
    dataSource.setCurrentSchema(name);
    return dataSource;
  }

  private static PGSimpleDataSource dataSource() {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    return dataSource;
  }

  private static void execute(PGSimpleDataSource dataSource, String sql) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(sql);
    }
  }
}
