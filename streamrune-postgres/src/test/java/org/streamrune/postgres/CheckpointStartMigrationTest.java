package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.Statement;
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
import org.junit.jupiter.api.io.TempDir;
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

  /**
   * A bound of the session that is stricter than the script's holds for the script, and the scripts
   * after it run under the session's bound, in one transaction too ({@code group}).
   */
  @ParameterizedTest
  @MethodSource("groupedSeriesAndBounds")
  @Timeout(60)
  void aScriptThatFollowsInTheTransactionHasTheSessionsBound(
      String directory, String table, String bound, String boundOfTheScript, @TempDir Path scripts)
      throws Exception {
    var dataSource = schema("bound_" + table + "_" + bound);
    dataSource.setOptions("-c lock_timeout=" + bound);
    Files.writeString(
        scripts.resolve("V003__later.sql"),
        "CREATE TABLE later AS SELECT current_setting('lock_timeout') AS bound;");
    var flyway =
        ownFlyway(dataSource, directory, "grouped")
            .locations("classpath:db/" + directory, "filesystem:" + scripts)
            .group(true);
    flyway.target("1").load().migrate();
    flyway.target("latest");

    try (var batch = dataSource.getConnection();
        var statement = batch.createStatement()) {
      batch.setAutoCommit(false);
      statement.execute("LOCK TABLE " + table + " IN ROW EXCLUSIVE MODE");
      var refused = assertThrows(FlywayException.class, () -> flyway.load().migrate());
      assertTrue(
          refused
              .getMessage()
              .contains("V002 got no lock on " + table + " within " + boundOfTheScript + " and"),
          refused::getMessage);
    }

    assertEquals(2, flyway.load().migrate().migrationsExecuted);
    assertEquals(bound, value(dataSource, "SELECT bound FROM later"));
  }

  static Stream<Arguments> groupedSeriesAndBounds() {
    return Stream.of(
        Arguments.of("streamrune-migration", "subscription_checkpoint", "1500ms", "1500ms"),
        Arguments.of("streamrune-migration", "subscription_checkpoint", "0", "10s"),
        Arguments.of("streamrune-migration", "subscription_checkpoint", "10001ms", "10s"),
        Arguments.of("readmodel-migration", "readmodel_checkpoint", "1500ms", "1500ms"),
        Arguments.of("readmodel-migration", "readmodel_checkpoint", "0", "10s"));
  }

  /**
   * Flyway commits the script on one connection and its history row on another. An application that
   * stops in between has the column without the row, and its next start runs the script again,
   * after consumers have recorded starts.
   */
  @ParameterizedTest
  @MethodSource("series")
  void aCrashBeforeTheHistoryRowIsHealedByTheNextRun_andKeepsTheStartsRecordedSince(
      ShippedMigrationSeries series, CheckpointTable table) throws Exception {
    var dataSource = schema("crash_" + table.name().toLowerCase(Locale.ROOT));
    boolean eventStore = series == ShippedMigrationSeries.EVENT_STORE;
    var flyway =
        ownFlyway(
            dataSource, eventStore ? "streamrune-migration" : "readmodel-migration", "crashed");
    flyway.target("1").load().migrate();
    var fence = new PostgresCheckpointFence(table);
    var old = ProjectionName.of("old");
    fence.stampEpoch(dataSource, old, 1L);
    execute(dataSource, script(series, 1));
    var atTheHead = ProjectionName.of("at-the-head");
    var notBegun = ProjectionName.of("not-begun");
    assertTrue(fence.begin(dataSource, atTheHead, GlobalOffset.of(7)));
    fence.stampEpoch(dataSource, notBegun, 1L);

    assertEquals(1, flyway.target("latest").load().migrate().migrationsExecuted);

    assertEquals(Optional.of(GlobalOffset.initial()), fence.startOffset(dataSource, old));
    assertEquals(Optional.of(GlobalOffset.of(7)), fence.startOffset(dataSource, atTheHead));
    assertEquals(Optional.empty(), fence.startOffset(dataSource, notBegun));
    assertEquals(0, flyway.load().migrate().migrationsExecuted);
  }

  /**
   * The scripts need no privilege beyond those on the tables: on a server where the administrator
   * withdrew {@code pg_settings} from {@code PUBLIC}, a plain role migrates as {@code 1.0.0} does.
   */
  @ParameterizedTest
  @MethodSource("series")
  void aRoleThatCannotReadPgSettingsMigrates(ShippedMigrationSeries series, CheckpointTable table)
      throws Exception {
    String role = "plain_" + table.name().toLowerCase(Locale.ROOT);
    try (var server = PostgresTestImage.container().withDatabaseName("plain_role")) {
      server.start();
      var admin = dataSource(server);
      execute(admin, "REVOKE SELECT ON pg_catalog.pg_settings FROM PUBLIC");
      execute(admin, "CREATE ROLE " + role + " LOGIN PASSWORD 'plain'");
      execute(admin, "CREATE SCHEMA " + role + " AUTHORIZATION " + role);
      var dataSource = dataSource(server);
      dataSource.setUser(role);
      dataSource.setPassword("plain");
      dataSource.setCurrentSchema(role);
      var refused =
          assertThrows(
              SQLException.class, () -> value(dataSource, "SELECT count(*) FROM pg_settings"));
      assertEquals("42501", refused.getSQLState());

      var flyway = series.configure(dataSource).table("history");
      flyway.target("1").load().migrate();
      var ahead = ProjectionName.of("ahead");
      var fence = new PostgresCheckpointFence(table);
      fence.saveUnlocked(dataSource, ahead, GlobalOffset.of(7));

      assertEquals(1, flyway.target("latest").load().migrate().migrationsExecuted);

      assertEquals(Optional.of(GlobalOffset.initial()), fence.startOffset(dataSource, ahead));
    }
  }

  /** The bound ends with the script: the connection goes back to a pool. */
  @ParameterizedTest
  @MethodSource("series")
  void theBoundDoesNotStayOnTheConnection(ShippedMigrationSeries series, CheckpointTable table)
      throws Exception {
    var dataSource = schema("reused_" + table.name().toLowerCase(Locale.ROOT));
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(script(series, 0));
      stmt.execute("SET lock_timeout = '3s'");
      for (int run = 1; run <= 2; run++) {
        stmt.execute(script(series, 1));
        assertEquals("3s", value(stmt, "SHOW lock_timeout"));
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

  /** The bare script adds the column and leaves the history at 1, until Flyway runs. */
  @Test
  void theBareScriptLeavesTheHistoryOfASchemaThatFlywayManagesToTheNextRun() throws Exception {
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

    eventStore.target("latest").load().migrate();

    assertEquals(List.of(), SchemaValidator.validate(dataSource).issues());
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

  /**
   * The script passes over a {@code start_offset} that is there already, so the validation is what
   * finds a column added by hand in another shape. A default is the shape that does harm without an
   * error: a takeover stamp then records the first event as the start of a consumer that has not
   * begun.
   */
  @ParameterizedTest
  @MethodSource("columnsOfAnotherShape")
  void aStartOffsetOfAnotherShapeIsRefused_andTheMessageSaysWhatToRun(
      ShippedMigrationSeries series, CheckpointTable table, String column, String found)
      throws Exception {
    var dataSource =
        schema(
            "shape_" + table.name().toLowerCase(Locale.ROOT) + "_" + Math.abs(column.hashCode()));
    var flyway = series.configure(dataSource).table("history");
    flyway.target("1").load().migrate();
    execute(dataSource, "ALTER TABLE " + table.tableName() + " ADD COLUMN start_offset " + column);
    flyway.target("latest").load().migrate();

    var issue = onlyIssueOf(series, dataSource, table);

    assertEquals(SchemaIssue.Severity.ERROR, issue.severity());
    assertTrue(issue.message().contains("Column start_offset is " + found), issue::message);
    execute(dataSource, repairIn(issue));
    assertEquals(List.of(), issuesOf(series, dataSource, table));
  }

  static Stream<Arguments> columnsOfAnotherShape() {
    return series()
        .flatMap(
            series ->
                Stream.of(
                        new String[] {"BIGINT NOT NULL DEFAULT 0", "bigint NOT NULL DEFAULT 0"},
                        new String[] {"BIGINT DEFAULT 0", "bigint DEFAULT 0"},
                        new String[] {"INTEGER", "integer"},
                        new String[] {"TEXT", "text"},
                        new String[] {"BIGINT GENERATED BY DEFAULT AS IDENTITY", "bigint NOT NULL"},
                        new String[] {
                          "BIGINT GENERATED ALWAYS AS (7) STORED", "bigint GENERATED ALWAYS AS ("
                        })
                    .map(
                        shape ->
                            Arguments.of(series.get()[0], series.get()[1], shape[0], shape[1])));
  }

  private static List<SchemaIssue> issuesOf(
      ShippedMigrationSeries series, PGSimpleDataSource dataSource, CheckpointTable table) {
    var result =
        series == ShippedMigrationSeries.EVENT_STORE
            ? SchemaValidator.validate(dataSource)
            : SchemaValidator.validateReadModel(dataSource);
    return result.issues().stream()
        .filter(issue -> issue.table().equals(table.tableName()))
        .toList();
  }

  private static SchemaIssue onlyIssueOf(
      ShippedMigrationSeries series, PGSimpleDataSource dataSource, CheckpointTable table) {
    var issues = issuesOf(series, dataSource, table);
    assertEquals(1, issues.size(), issues::toString);
    return issues.getFirst();
  }

  /** The statement the message tells the operator to run. */
  private static String repairIn(SchemaIssue issue) {
    String message = issue.message();
    int from = message.indexOf("ALTER TABLE");
    return message.substring(from, message.indexOf(';', from));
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

  private static String value(PGSimpleDataSource dataSource, String query) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      return value(stmt, query);
    }
  }

  private static String value(Statement statement, String query) throws SQLException {
    try (var rows = statement.executeQuery(query)) {
      assertTrue(rows.next());
      return rows.getString(1);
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
    return dataSource(PG);
  }

  private static PGSimpleDataSource dataSource(PostgreSQLContainer server) {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(server.getJdbcUrl());
    dataSource.setUser(server.getUsername());
    dataSource.setPassword(server.getPassword());
    return dataSource;
  }

  private static void execute(PGSimpleDataSource dataSource, String sql) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(sql);
    }
  }
}
