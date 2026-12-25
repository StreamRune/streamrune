package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class SchemaValidatorTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("schema_test");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void setUp() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
  }

  @Test
  void validSchemaPassesValidation() {
    Flyway.configure()
        .dataSource(dataSource)
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();

    var result = SchemaValidator.validate(dataSource);
    assertTrue(result.isValid(), () -> "Validation failed: " + result.issues());
    // The highest migration on the classpath must equal EXPECTED_VERSION: a fully migrated DB is
    // neither ahead (WARNING) nor behind (ERROR).
    // Pins EXPECTED_VERSION to the highest shipped script (V002).
    assertEquals(2, SchemaValidator.EXPECTED_VERSION);
    assertTrue(
        result.issues().stream().noneMatch(i -> i.message().contains("version")),
        () -> "A fully migrated DB must have no version mismatch: " + result.issues());
  }

  @Test
  void emptyDatabaseFailsValidation() throws Exception {
    // Use a separate schema to get a clean database
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS empty_schema");
      stmt.execute("SET search_path TO empty_schema");
    }

    var emptyDs = new PGSimpleDataSource();
    emptyDs.setUrl(PG.getJdbcUrl() + "&currentSchema=empty_schema");
    emptyDs.setUser(PG.getUsername());
    emptyDs.setPassword(PG.getPassword());

    var result = SchemaValidator.validate(emptyDs);
    assertFalse(result.isValid());

    // Should report missing tables
    var errors =
        result.issues().stream().filter(i -> i.severity() == SchemaIssue.Severity.ERROR).toList();
    assertFalse(errors.isEmpty());
    assertTrue(
        errors.stream().anyMatch(i -> "event_stream".equals(i.table())),
        "Should report missing event_stream table");
  }

  @Test
  void validateReadModelReportsMissingCheckpointTable() throws Exception {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS readmodel_empty");
    }
    var emptyDs = new PGSimpleDataSource();
    emptyDs.setUrl(PG.getJdbcUrl() + "&currentSchema=readmodel_empty");
    emptyDs.setUser(PG.getUsername());
    emptyDs.setPassword(PG.getPassword());

    var result = SchemaValidator.validateReadModel(emptyDs);

    assertFalse(result.isValid());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "readmodel_checkpoint".equals(i.table())),
        () -> "Should report the missing readmodel_checkpoint table: " + result.issues());
  }

  @Test
  void validateReadModelAcceptsTheShippedSeriesAndReportsAMissingColumn() throws Exception {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS readmodel_full");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=readmodel_full");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    ShippedMigrationSeries.READ_MODEL
        .configure(ds)
        .table("flyway_schema_history_readmodel")
        .load()
        .migrate();

    var ok = SchemaValidator.validateReadModel(ds);
    assertTrue(ok.isValid(), () -> "Shipped read-model series must validate: " + ok.issues());

    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("ALTER TABLE readmodel_checkpoint DROP COLUMN epoch, DROP COLUMN start_offset");
    }
    var broken = SchemaValidator.validateReadModel(ds);
    assertTrue(
        broken.issues().stream()
            .anyMatch(
                i ->
                    "readmodel_checkpoint".equals(i.table())
                        && i.message().contains("Missing column: epoch")),
        () -> "Should report the missing epoch column: " + broken.issues());
    assertTrue(
        broken.issues().stream()
            .anyMatch(
                i ->
                    "readmodel_checkpoint".equals(i.table())
                        && i.message()
                            .equals(
                                "Missing column: start_offset — apply"
                                    + " V002__readmodel_start_offset.sql of"
                                    + " classpath:db/readmodel-migration with the Flyway run that"
                                    + " applied V001, or by hand if the schema has no Flyway"
                                    + " history table of that series; check the event-store series"
                                    + " too")),
        () -> "Should report the missing start_offset column: " + broken.issues());
  }

  @Test
  void missingStartOffsetOfTheEventStoreNamesTheScriptToApply() throws Exception {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA event_store_at_v001");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=event_store_at_v001");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    ShippedMigrationSeries.EVENT_STORE
        .configure(ds)
        .table("flyway_schema_history_streamrune")
        .target("1")
        .load()
        .migrate();

    assertEquals(
        List.of(
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                "subscription_checkpoint",
                "Missing column: start_offset — apply V002__subscription_start_offset.sql of"
                    + " classpath:db/streamrune-migration with the Flyway run that applied V001, or"
                    + " by hand if the schema has no Flyway history table of that series; check the"
                    + " read-model series too"),
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                "flyway_schema_history_streamrune",
                "Database schema version (1) is behind expected version (2) — run migrations")),
        SchemaValidator.validate(ds).issues());
  }

  @Test
  void missingColumnReportsError() throws Exception {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS partial_schema");
      stmt.execute("SET search_path TO partial_schema");
      // Create event_stream without schema_version column
      stmt.execute(
          """
          CREATE TABLE event_stream (
              global_offset BIGSERIAL PRIMARY KEY,
              stream_id VARCHAR(255) NOT NULL,
              version BIGINT NOT NULL,
              event_type VARCHAR(255) NOT NULL,
              payload JSONB NOT NULL,
              metadata JSONB NOT NULL,
              created_at TIMESTAMPTZ DEFAULT NOW()
          )""");
    }

    var partialDs = new PGSimpleDataSource();
    partialDs.setUrl(PG.getJdbcUrl() + "&currentSchema=partial_schema");
    partialDs.setUser(PG.getUsername());
    partialDs.setPassword(PG.getPassword());

    var result = SchemaValidator.validate(partialDs);
    assertFalse(result.isValid());

    assertTrue(
        result.issues().stream()
            .anyMatch(
                i -> "event_stream".equals(i.table()) && i.message().contains("schema_version")),
        "Should report missing schema_version column");
    // A schema that still has stream_id but lacks the stream pair is reported; the extra column is
    // ignored.
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i -> "event_stream".equals(i.table()) && i.message().contains("aggregate_type")),
        "a pre-typed-stream schema is reported");
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i -> "event_stream".equals(i.table()) && i.message().contains("aggregate_id")),
        "a pre-typed-stream schema is reported");
    assertTrue(
        result.issues().stream().noneMatch(i -> i.message().contains("stream_id")),
        "an extra column is ignored, never required");
  }

  @Test
  void unresolvableSearchPathFailsClosedInsteadOfMatchingForeignSchemas() {
    // currentSchema pointing at a schema that does not exist: PostgreSQL accepts the search_path
    // (existence is not checked), but current_schema() is NULL. Validation must fail closed — a
    // null schema passed to DatabaseMetaData.getTables would match required tables in ANY schema
    // (e.g. a fully migrated public), reporting a database this connection cannot actually query
    // as valid.
    var brokenDs = new PGSimpleDataSource();
    brokenDs.setUrl(PG.getJdbcUrl() + "&currentSchema=no_such_schema");
    brokenDs.setUser(PG.getUsername());
    brokenDs.setPassword(PG.getPassword());

    var result = SchemaValidator.validate(brokenDs);

    assertFalse(result.isValid());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "<schema>".equals(i.table())
                        && i.message().contains("search_path")),
        () -> "Expected fail-closed <schema> error, got: " + result.issues());
  }

  @Test
  void flywayVersionMismatchReportsWarning() throws Exception {
    // After full migration, manually insert a future version into the namespaced history table
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("SET search_path TO public");
      stmt.execute(
          """
          INSERT INTO flyway_schema_history_streamrune
              (installed_rank, version, description, type, script, checksum, installed_by, execution_time, success)
          VALUES (99, '99', 'future migration', 'SQL', 'V099__future.sql', 0, 'test', 0, true)""");
    }

    var result = SchemaValidator.validate(dataSource);
    // Still valid (warning, not error) — but has a version mismatch warning
    assertTrue(result.isValid());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.WARNING
                        && i.message().contains("version")),
        "Should warn about version mismatch");

    // Clean up
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM flyway_schema_history_streamrune WHERE installed_rank = 99");
    }
  }

  @Test
  void schemaVersionBehindExpectedReportsError() throws Exception {
    // A database whose namespaced history is BEHIND EXPECTED_VERSION must fail validation on the
    // version check itself. Staged so that nothing ELSE can fail it: every required table and
    // column is present (built by the shipped migration under a throwaway history table), while
    // flyway_schema_history_streamrune records only Flyway's baseline marker at version 0 — the
    // history of a schema adopted by baselineOnMigrate whose shipped migration was never recorded
    // as applied. REQUIRED_COLUMNS and the lane row check are satisfied, so the
    // behind-version branch of checkFlywayVersion is the ONLY thing that can make this database
    // invalid, and the assertions pin that it is the sole ERROR — deleting that branch turns this
    // red, it cannot pass on an unrelated error.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS behind_version_schema");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=behind_version_schema");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("behind_version_schema")
        .locations("classpath:db/streamrune-migration")
        .table("throwaway_history")
        .load()
        .migrate();
    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DROP TABLE throwaway_history");
    }
    Flyway.configure()
        .dataSource(ds)
        .schemas("behind_version_schema")
        .table("flyway_schema_history_streamrune")
        .baselineVersion("0")
        .load()
        .baseline();

    var result = SchemaValidator.validate(ds);
    var errors =
        result.issues().stream().filter(i -> i.severity() == SchemaIssue.Severity.ERROR).toList();
    assertFalse(
        result.isValid(), () -> "A schema behind EXPECTED_VERSION must fail: " + result.issues());
    assertEquals(
        1, errors.size(), () -> "the behind-version ERROR must be the only one: " + errors);
    assertEquals("flyway_schema_history_streamrune", errors.getFirst().table());
    assertTrue(
        errors
            .getFirst()
            .message()
            .contains("(0) is behind expected version (" + SchemaValidator.EXPECTED_VERSION + ")"),
        () -> "Should report the schema version is behind expected: " + errors);
  }

  @Test
  void missingNewlyRequiredTableReportsError() throws Exception {
    // A DB that was migrated but is missing one of the REQUIRED_COLUMNS tables (saga_dead_letters,
    // command_inbox, dead_letter_queue) must be flagged.
    // Fully migrate a fresh schema, then drop dead_letter_queue and re-validate.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS missing_dlq_schema");
    }

    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=missing_dlq_schema");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("missing_dlq_schema")
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();

    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DROP TABLE dead_letter_queue");
    }

    var result = SchemaValidator.validate(ds);
    assertFalse(result.isValid(), () -> "Missing dead_letter_queue must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "dead_letter_queue".equals(i.table())),
        () -> "Should report missing dead_letter_queue table: " + result.issues());
  }

  private static PGSimpleDataSource migratedSchema(String currentSchema, String schema)
      throws Exception {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS \"" + schema + "\"");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=" + currentSchema.replace("\"", "%22"));
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    Flyway.configure()
        .dataSource(ds)
        .schemas(schema)
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();
    return ds;
  }

  private static void executeSql(PGSimpleDataSource ds, String... statements) throws Exception {
    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      for (String sql : statements) {
        stmt.execute(sql);
      }
    }
  }

  private static void assertRaiseFunctionReported(PGSimpleDataSource ds, String messagePart) {
    var result = SchemaValidator.validate(ds);
    assertFalse(result.isValid(), () -> "streamrune_raise problem must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "streamrune_raise".equals(i.table())
                        && i.message().contains(messagePart)),
        () -> "Should report streamrune_raise (" + messagePart + "): " + result.issues());
  }

  private static void assertIssue(PGSimpleDataSource ds, String table, String messagePart) {
    var result = SchemaValidator.validate(ds);
    assertFalse(result.isValid(), () -> table + " problem must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && table.equals(i.table())
                        && i.message().contains(messagePart)),
        () -> "Should report " + table + " (" + messagePart + "): " + result.issues());
  }

  /**
   * The saga type columns hold a saga's declared name: a CHECK applies the syntax, so a row a
   * hand-written statement could store and no saga could read is refused by the database.
   */
  @Test
  void theSagaTypeColumnsRefuseANameOutsideTheSyntax() throws Exception {
    var ds = migratedSchema("saga_type_check", "saga_type_check");
    for (String type : new String[] {"Order", "com.shop.OrderSaga$State", "a".repeat(101), ""}) {
      var stateRefused =
          org.junit.jupiter.api.Assertions.assertThrows(
              java.sql.SQLException.class,
              () ->
                  executeSql(
                      ds,
                      "INSERT INTO saga_state (saga_id, saga_type, status, state_json) VALUES ('s-1',"
                          + " '"
                          + type
                          + "', 'RUNNING', '{}')"));
      assertTrue(
          stateRefused.getMessage().contains("saga_state_saga_type_syntax")
              || stateRefused.getMessage().contains("value too long"),
          stateRefused.getMessage());
      var entryRefused =
          org.junit.jupiter.api.Assertions.assertThrows(
              java.sql.SQLException.class,
              () ->
                  executeSql(
                      ds,
                      "INSERT INTO saga_dead_letters (saga_type, event_offset, event_type,"
                          + " error_type) VALUES ('"
                          + type
                          + "', 1, 'Evt', 'x')"));
      assertTrue(
          entryRefused.getMessage().contains("saga_dead_letters_saga_type_syntax")
              || entryRefused.getMessage().contains("value too long"),
          entryRefused.getMessage());
    }
    executeSql(
        ds,
        "INSERT INTO saga_state (saga_id, saga_type, status, state_json) VALUES ('s-1',"
            + " 'order-fulfillment.v2_x', 'RUNNING', '{}')");
  }

  @Test
  void aSagaTypeColumnWithoutItsCheck_isReported() throws Exception {
    var ds = migratedSchema("saga_type_unchecked", "saga_type_unchecked");
    executeSql(ds, "ALTER TABLE saga_state DROP CONSTRAINT saga_state_saga_type_syntax");

    assertIssue(ds, "saga_state", "Missing CHECK constraint saga_state_saga_type_syntax");
  }

  @Test
  void aSagaTypeCheckOfTheNameWithAnotherDefinition_isReported() throws Exception {
    var ds = migratedSchema("saga_type_other_check", "saga_type_other_check");
    executeSql(
        ds,
        "ALTER TABLE saga_state DROP CONSTRAINT saga_state_saga_type_syntax",
        "ALTER TABLE saga_state ADD CONSTRAINT saga_state_saga_type_syntax"
            + " CHECK (length(saga_type) > 0)");

    assertIssue(ds, "saga_state", "CHECK constraint saga_state_saga_type_syntax is CHECK");
  }

  @Test
  void theSagaTypeCheckDefinitionIsReadAsTheBaselineWritesIt() {
    assertTrue(
        SchemaValidator.appliesTheSagaTypeSyntax(
            "CHECK (((saga_type)::text ~ '^[a-z][a-z0-9._-]{0,99}$'::text))"));
    assertFalse(
        SchemaValidator.appliesTheSagaTypeSyntax(
            "CHECK (((saga_type)::text ~ '^[a-z][a-z0-9._-]{0,254}$'::text))"));
    assertFalse(SchemaValidator.appliesTheSagaTypeSyntax(null));
  }

  @Test
  void aSagaTypeColumnOfAnotherWidth_isReported() throws Exception {
    var ds = migratedSchema("saga_type_wide", "saga_type_wide");
    executeSql(ds, "ALTER TABLE saga_dead_letters ALTER COLUMN saga_type TYPE VARCHAR(255)");

    assertIssue(ds, "saga_dead_letters", "a saga type name is VARCHAR(100)");
  }

  @Test
  void missingLaneRow_isReported() throws Exception {
    var ds = migratedSchema("\"Lane-Row\"", "Lane-Row");
    executeSql(ds, "DELETE FROM global_offset_lock");

    var issue = onlyIssue(ds);
    assertEquals(SchemaIssue.Severity.ERROR, issue.severity());
    assertEquals("global_offset_lock", issue.table());
    assertTrue(
        issue.message().endsWith("INSERT INTO \"Lane-Row\".global_offset_lock (id) VALUES (1)"),
        issue::message);
    executeSql(ds, "INSERT INTO global_offset_lock (id) VALUES (1)");
    assertTrue(SchemaValidator.validate(ds).isValid());
  }

  @Test
  void missingLaneFunction_isReported() throws Exception {
    // Looked up in the connection's current schema only, as streamrune_raise is.
    var ds = migratedSchema("missing_lane_schema,lane_decoy_schema", "missing_lane_schema");
    executeSql(
        ds,
        "CREATE SCHEMA IF NOT EXISTS lane_decoy_schema",
        "DROP FUNCTION missing_lane_schema.streamrune_take_offsets(integer)",
        "CREATE FUNCTION lane_decoy_schema.streamrune_take_offsets(p_count integer)"
            + " RETURNS bigint LANGUAGE sql VOLATILE SET enable_seqscan = off AS 'SELECT 1::bigint'");

    assertIssue(ds, "streamrune_take_offsets", "Required function missing");
  }

  /**
   * A STABLE re-creation would read the highest offset on the calling statement's snapshot; one
   * without the planner setting may keep a plan that reads the whole table for every append.
   */
  @Test
  void laneFunctionOfAnotherDeclaration_isReported() throws Exception {
    var ds = migratedSchema("lane_shape_schema", "lane_shape_schema");
    String shape = "must be a volatile function returning bigint, declared with SET enable_seqscan";
    executeSql(ds, "ALTER FUNCTION streamrune_take_offsets(integer) STABLE");
    assertIssue(ds, "streamrune_take_offsets", shape);
    executeSql(ds, "ALTER FUNCTION streamrune_take_offsets(integer) VOLATILE");
    assertTrue(SchemaValidator.validate(ds).isValid());

    executeSql(ds, "ALTER FUNCTION streamrune_take_offsets(integer) RESET enable_seqscan");
    assertIssue(ds, "streamrune_take_offsets", shape);
    executeSql(ds, "ALTER FUNCTION streamrune_take_offsets(integer) SET enable_seqscan = on");
    assertIssue(ds, "streamrune_take_offsets", shape);
    executeSql(ds, "ALTER FUNCTION streamrune_take_offsets(integer) SET enable_seqscan = off");
    assertTrue(SchemaValidator.validate(ds).isValid());

    executeSql(
        ds,
        "DROP FUNCTION streamrune_take_offsets(integer)",
        "CREATE FUNCTION streamrune_take_offsets(p_count integer) RETURNS integer LANGUAGE sql"
            + " VOLATILE SET enable_seqscan = off AS 'SELECT 1'");
    assertIssue(ds, "streamrune_take_offsets", shape);
  }

  /**
   * The role needs EXECUTE on the function, and SELECT and UPDATE on the lock table: {@code FOR
   * UPDATE} checks both, and only when the lock is reached, which is after the head check.
   */
  @Test
  void laneTheRoleCannotTake_isReported() throws Exception {
    var ds = migratedSchema("\"Lane-Grants\"", "Lane-Grants");
    executeSql(
        ds,
        "DROP ROLE IF EXISTS lane_grants_role",
        "CREATE ROLE lane_grants_role LOGIN PASSWORD 'pw'",
        "GRANT USAGE ON SCHEMA \"Lane-Grants\" TO lane_grants_role",
        "GRANT SELECT ON ALL TABLES IN SCHEMA \"Lane-Grants\" TO lane_grants_role",
        "REVOKE EXECUTE ON FUNCTION streamrune_take_offsets(integer) FROM PUBLIC");
    var restricted = new PGSimpleDataSource();
    restricted.setUrl(PG.getJdbcUrl() + "&currentSchema=%22Lane-Grants%22");
    restricted.setUser("lane_grants_role");
    restricted.setPassword("pw");

    String execute =
        "GRANT EXECUTE ON FUNCTION \"Lane-Grants\".streamrune_take_offsets(integer)"
            + " TO lane_grants_role";
    assertIssue(restricted, "streamrune_take_offsets", execute);
    String lock = "GRANT SELECT, UPDATE ON \"Lane-Grants\".global_offset_lock TO lane_grants_role";
    assertIssue(restricted, "global_offset_lock", lock);

    executeSql(ds, execute, "GRANT UPDATE ON global_offset_lock TO lane_grants_role");
    var granted = SchemaValidator.validate(restricted);
    assertTrue(
        granted.issues().stream()
            .noneMatch(
                i ->
                    "streamrune_take_offsets".equals(i.table())
                        || "global_offset_lock".equals(i.table())),
        () -> "A granted role must pass the lane checks: " + granted.issues());

    // UPDATE alone is not enough either.
    executeSql(ds, "REVOKE SELECT ON global_offset_lock FROM lane_grants_role");
    assertIssue(restricted, "global_offset_lock", lock);
  }

  /**
   * A readmodel_checkpoint in the schema that the connected role cannot read is left out of the
   * rewind check with a WARNING naming the grant, and a table of that name without checkpoint
   * columns is left out; neither fails the validation.
   */
  @Test
  void aCheckpointTableTheRoleCannotRead_isAWarning() throws Exception {
    var ds = migratedSchema("\"Rewind-Grants\"", "Rewind-Grants");
    Flyway.configure()
        .dataSource(ds)
        .schemas("Rewind-Grants")
        .locations("classpath:db/readmodel-migration")
        .table("flyway_schema_history_readmodel")
        .baselineOnMigrate(true)
        .baselineVersion("0")
        .load()
        .migrate();
    executeSql(
        ds,
        "DROP ROLE IF EXISTS rewind_grants_role",
        "CREATE ROLE rewind_grants_role LOGIN PASSWORD 'pw'",
        "GRANT USAGE ON SCHEMA \"Rewind-Grants\" TO rewind_grants_role",
        "GRANT SELECT, UPDATE ON ALL TABLES IN SCHEMA \"Rewind-Grants\" TO rewind_grants_role",
        "REVOKE SELECT ON readmodel_checkpoint FROM rewind_grants_role",
        "INSERT INTO readmodel_checkpoint (projection_name, last_offset) VALUES ('stock', 7)");
    var restricted = new PGSimpleDataSource();
    restricted.setUrl(PG.getJdbcUrl() + "&currentSchema=%22Rewind-Grants%22");
    restricted.setUser("rewind_grants_role");
    restricted.setPassword("pw");

    var result = SchemaValidator.validate(restricted);
    assertTrue(result.isValid(), () -> "Only a warning: " + result.issues());
    assertEquals(1, result.issues().size(), result.issues()::toString);
    var issue = result.issues().getFirst();
    assertEquals(SchemaIssue.Severity.WARNING, issue.severity());
    assertEquals("readmodel_checkpoint", issue.table());
    assertTrue(
        issue
            .message()
            .endsWith(
                "GRANT SELECT ON \"Rewind-Grants\".readmodel_checkpoint to the"
                    + " role to have them checked"),
        issue::message);

    executeSql(
        ds,
        "DROP TABLE readmodel_checkpoint",
        "CREATE TABLE readmodel_checkpoint (name text, position bigint)",
        "INSERT INTO readmodel_checkpoint VALUES ('stock', 7)");
    var foreign = SchemaValidator.validate(ds);
    assertTrue(foreign.isValid(), () -> "A foreign table is not checked: " + foreign.issues());
    assertTrue(foreign.issues().isEmpty(), foreign.issues()::toString);
  }

  /**
   * A checkpoint above the highest stored offset — the newest events deleted, or event_stream
   * restored from an older backup — fails validation, for subscription_checkpoint and for a
   * readmodel_checkpoint in the same schema; a checkpoint at the highest offset passes.
   */
  @Test
  void aCheckpointAboveTheHighestOffset_isReported() throws Exception {
    var ds = migratedSchema("\"Rewound\"", "Rewound");
    Flyway.configure()
        .dataSource(ds)
        .schemas("Rewound")
        .locations("classpath:db/readmodel-migration")
        .table("flyway_schema_history_readmodel")
        .baselineOnMigrate(true)
        .baselineVersion("0")
        .load()
        .migrate();
    executeSql(
        ds,
        "WITH c AS (SELECT streamrune_take_offsets(3) AS last)"
            + " INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
            + " event_type, payload, metadata)"
            + " SELECT c.last - 3 + g, 'test', 'rewound', g, 'E', '{}', '{}'"
            + " FROM c, generate_series(1, 3) g",
        "INSERT INTO subscription_checkpoint (projection_name, last_offset)"
            + " VALUES ('orders', 3), ('invoices', 2)",
        "INSERT INTO readmodel_checkpoint (projection_name, last_offset) VALUES ('stock', 3)");
    assertTrue(SchemaValidator.validate(ds).isValid());

    executeSql(ds, "DELETE FROM event_stream WHERE global_offset > 1");

    var issues = SchemaValidator.validate(ds).issues();
    assertEquals(2, issues.size(), issues::toString);
    SchemaIssue readModels = issues.get(0);
    SchemaIssue subscriptions = issues.get(1);
    assertEquals("readmodel_checkpoint", readModels.table());
    assertTrue(
        readModels
            .message()
            .startsWith("Checkpoints above the highest stored offset (1): stock at 3."),
        readModels::message);
    assertEquals("subscription_checkpoint", subscriptions.table());
    assertTrue(
        subscriptions
            .message()
            .startsWith(
                "Checkpoints above the highest stored offset (1): invoices at 2, orders at 3."),
        subscriptions::message);
    assertTrue(
        subscriptions
            .message()
            .endsWith("reset the named checkpoints to at most 1 (or rebuild those projections)"),
        subscriptions::message);

    executeSql(ds, "DELETE FROM event_stream");
    executeSql(
        ds,
        "UPDATE subscription_checkpoint SET last_offset = 0",
        "UPDATE readmodel_checkpoint SET last_offset = 0");
    assertTrue(SchemaValidator.validate(ds).isValid());
  }

  private static SchemaIssue onlyIssue(PGSimpleDataSource ds) {
    var issues = SchemaValidator.validate(ds).issues();
    assertEquals(1, issues.size(), issues::toString);
    return issues.getFirst();
  }

  @Test
  void missingRaiseFunction_isReported() throws Exception {
    // The function is looked up in the connection's current schema only. The decoy sits in a
    // second schema that IS on the search path, so a path-based lookup would find it.
    var ds = migratedSchema("missing_raise_schema,raise_decoy_schema", "missing_raise_schema");
    executeSql(
        ds,
        "CREATE SCHEMA IF NOT EXISTS raise_decoy_schema",
        "DROP FUNCTION missing_raise_schema.streamrune_raise(text, text, text)",
        "CREATE FUNCTION raise_decoy_schema.streamrune_raise(p_state text, p_message text,"
            + " p_detail text) RETURNS boolean LANGUAGE sql AS 'SELECT true'");

    assertRaiseFunctionReported(ds, "Required function missing");
  }

  @Test
  void raiseFunctionOfTheWrongShape_isReported() throws Exception {
    var ds = migratedSchema("raise_shape_schema", "raise_shape_schema");
    executeSql(
        ds,
        "DROP FUNCTION streamrune_raise(text, text, text)",
        "CREATE FUNCTION streamrune_raise(p_state text, p_message text, p_detail text)"
            + " RETURNS void LANGUAGE sql AS 'SELECT 1'");

    assertRaiseFunctionReported(ds, "returning boolean");
  }

  @Test
  void raiseFunctionThatIsNotVolatile_isReported() throws Exception {
    // An IMMUTABLE function with constant arguments raises when the statement is planned, although
    // its check passes. A STABLE one does not; it is refused as not the baseline's declaration.
    var ds = migratedSchema("raise_volatile_schema", "raise_volatile_schema");
    executeSql(ds, "ALTER FUNCTION streamrune_raise(text, text, text) IMMUTABLE");
    assertRaiseFunctionReported(ds, "must be a volatile function returning boolean");
    executeSql(ds, "ALTER FUNCTION streamrune_raise(text, text, text) STABLE");
    assertRaiseFunctionReported(ds, "must be a volatile function returning boolean");
  }

  @Test
  void raiseFunctionTheRoleCannotExecute_isReported() throws Exception {
    var ds = migratedSchema("\"Raise-Noexec\"", "Raise-Noexec");
    executeSql(
        ds,
        "DROP ROLE IF EXISTS raise_noexec_role",
        "CREATE ROLE raise_noexec_role LOGIN PASSWORD 'pw'",
        "GRANT USAGE ON SCHEMA \"Raise-Noexec\" TO raise_noexec_role",
        "GRANT SELECT ON ALL TABLES IN SCHEMA \"Raise-Noexec\" TO raise_noexec_role",
        "REVOKE EXECUTE ON FUNCTION streamrune_raise(text, text, text) FROM PUBLIC");

    var restricted = new PGSimpleDataSource();
    restricted.setUrl(PG.getJdbcUrl() + "&currentSchema=%22Raise-Noexec%22");
    restricted.setUser("raise_noexec_role");
    restricted.setPassword("pw");

    String grant =
        "GRANT EXECUTE ON FUNCTION \"Raise-Noexec\".streamrune_raise(text, text, text)"
            + " TO raise_noexec_role";
    assertRaiseFunctionReported(restricted, grant);
    executeSql(ds, grant);
    var granted = SchemaValidator.validate(restricted);
    assertTrue(
        granted.issues().stream().noneMatch(i -> "streamrune_raise".equals(i.table())),
        () -> "A granted role must pass the function check: " + granted.issues());
  }

  @Test
  void raiseFunctionInASchemaNeedingQuotes_isFound() throws Exception {
    var ds = migratedSchema("\"Tenant-A\"", "Tenant-A");

    var result = SchemaValidator.validate(ds);

    assertTrue(result.isValid(), () -> "A quoted schema name must validate: " + result.issues());
  }

  @Test
  void missingRuntimeRequiredColumnReportsError() throws Exception {
    // Columns the store SQL hard-depends on are required (here
    // command_inbox.event_count, read by PostgresCommandInbox.find). Fully
    // migrate a fresh schema, drop the column, and assert validation flags it.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS missing_col_schema");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=missing_col_schema");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("missing_col_schema")
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();

    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("ALTER TABLE command_inbox DROP COLUMN event_count");
    }

    var result = SchemaValidator.validate(ds);
    assertFalse(
        result.isValid(), () -> "Missing command_inbox.event_count must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "command_inbox".equals(i.table())
                        && i.message().contains("event_count")),
        () -> "Should report missing command_inbox.event_count column: " + result.issues());
  }

  @Test
  void missingSkipColumnReportsError() throws Exception {
    // Ordering modes: the three audited-skip columns (skipped_at, skipped_by, skip_reason) are
    // read by every outbox SELECT and written by skipFailed, so they are runtime-required. Fully
    // migrate a fresh schema, drop one of them, and assert validation flags it.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS missing_skip_col_schema");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=missing_skip_col_schema");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("missing_skip_col_schema")
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();

    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("ALTER TABLE outbox_events DROP COLUMN skip_reason");
    }

    var result = SchemaValidator.validate(ds);
    assertFalse(
        result.isValid(), () -> "Missing outbox_events.skip_reason must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "outbox_events".equals(i.table())
                        && i.message().contains("skip_reason")),
        () -> "Should report missing outbox_events.skip_reason column: " + result.issues());
  }

  @Test
  void missingTraceLinkColumnReportsError() throws Exception {
    // trace_id and span_id are read by every outbox SELECT and written by every outbox INSERT, so
    // they are runtime-required: a schema without one fails validation.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS missing_trace_col_schema");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=missing_trace_col_schema");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("missing_trace_col_schema")
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();
    assertTrue(SchemaValidator.validate(ds).isValid(), "the baseline has both columns");

    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("ALTER TABLE outbox_events DROP COLUMN span_id");
    }

    var result = SchemaValidator.validate(ds);
    assertFalse(
        result.isValid(), () -> "Missing outbox_events.span_id must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "outbox_events".equals(i.table())
                        && i.message().contains("span_id")),
        () -> "Should report missing outbox_events.span_id column: " + result.issues());
  }

  @Test
  void missingSagaDeadLetterTypeColumnReportsError() throws Exception {
    // saga_dead_letters.saga_type scopes every PostgresSagaDeadLetterStore statement to the
    // entry's own saga type; without it every publish and read fails at runtime, so its absence
    // must fail validation instead.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS missing_sdl_type_schema");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=missing_sdl_type_schema");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("missing_sdl_type_schema")
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();

    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("ALTER TABLE saga_dead_letters DROP COLUMN saga_type");
    }

    var result = SchemaValidator.validate(ds);
    assertFalse(
        result.isValid(),
        () -> "Missing saga_dead_letters.saga_type must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "saga_dead_letters".equals(i.table())
                        && i.message().contains("saga_type")),
        () -> "Should report missing saga_dead_letters.saga_type column: " + result.issues());
  }

  @Test
  void aSagaStateTableWithoutTheEpisodeCauseColumnIsReported() throws Exception {
    // saga_state.episode_cause_event_id is read by every saga load and written by every statement
    // that stamps a compensation episode; without it each of them fails at runtime, so its absence
    // must fail validation instead.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS missing_episode_cause_schema");
    }
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=missing_episode_cause_schema");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("missing_episode_cause_schema")
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();

    assertTrue(
        SchemaValidator.validate(ds).isValid(), "the baseline as shipped carries the column");

    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("ALTER TABLE saga_state DROP COLUMN episode_cause_event_id");
    }

    var result = SchemaValidator.validate(ds);
    assertFalse(
        result.isValid(),
        () -> "Missing saga_state.episode_cause_event_id must fail: " + result.issues());
    assertTrue(
        result.issues().stream()
            .anyMatch(
                i ->
                    i.severity() == SchemaIssue.Severity.ERROR
                        && "saga_state".equals(i.table())
                        && i.message().contains("episode_cause_event_id")),
        () -> "Should report the missing saga_state.episode_cause_event_id: " + result.issues());
  }

  @Test
  void factoryTolerantAndValidatorProducesWarningForSchemaAhead() throws Exception {
    // The factory validates by default and must NOT throw on a WARNING-only result (schema version
    // ahead of expected). It logs each WARNING (see PostgresEventStoreFactory.create) rather than
    // silently discarding it. We assert the validator surfaces the WARNING and the factory does not
    // throw on it. Uses its own fully migrated schema so it is independent of test-execution order.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS schema_ahead");
    }

    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + "&currentSchema=schema_ahead");
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());

    Flyway.configure()
        .dataSource(ds)
        .schemas("schema_ahead")
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .baselineOnMigrate(false)
        .load()
        .migrate();

    // Insert a version beyond EXPECTED_VERSION so the validator emits a schema-ahead WARNING.
    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(
          """
          INSERT INTO flyway_schema_history_streamrune
              (installed_rank, version, description, type, script, checksum, installed_by, execution_time, success)
          VALUES (98, '98', 'future migration', 'SQL', 'V098__future.sql', 0, 'test', 0, true)""");
    }

    var result = SchemaValidator.validate(ds);
    assertTrue(result.isValid(), () -> "Schema-ahead is a WARNING, not ERROR: " + result.issues());
    assertTrue(
        result.issues().stream().anyMatch(i -> i.severity() == SchemaIssue.Severity.WARNING),
        () -> "Schema-ahead must produce a WARNING issue the factory logs: " + result.issues());

    var factory =
        new PostgresEventStoreFactory(
            ds,
            new org.streamrune.core.EventTypeRegistry() {
              @Override
              public Class<?> resolveEventType(org.streamrune.core.types.EventType eventType) {
                return Object.class;
              }

              @Override
              public Class<?> resolveStateType(String stateType) {
                return Object.class;
              }

              @Override
              public java.util.Collection<Class<?>> registeredTypes() {
                // No @Encrypted-bearing types are exercised through this registry in this test;
                // report none explicitly rather than inheriting the throwing default.
                return java.util.List.of();
              }
            });
    assertDoesNotThrow(factory::create, "WARNING-only validation must not fail create()");
  }

  @Test
  void factoryValidatesSchemaByDefault() {
    // Factory with valid schema should not throw
    var factory =
        new PostgresEventStoreFactory(
            dataSource,
            new org.streamrune.core.EventTypeRegistry() {
              @Override
              public Class<?> resolveEventType(org.streamrune.core.types.EventType eventType) {
                return Object.class;
              }

              @Override
              public Class<?> resolveStateType(String stateType) {
                return Object.class;
              }

              @Override
              public java.util.Collection<Class<?>> registeredTypes() {
                // No @Encrypted-bearing types are exercised through this registry in this test;
                // report none explicitly rather than inheriting the throwing default.
                return java.util.List.of();
              }
            });
    assertDoesNotThrow(factory::create);
  }

  @Test
  void factorySkipsValidationWhenDisabled() {
    var factory =
        new PostgresEventStoreFactory(
                dataSource,
                new org.streamrune.core.EventTypeRegistry() {
                  @Override
                  public Class<?> resolveEventType(org.streamrune.core.types.EventType eventType) {
                    return Object.class;
                  }

                  @Override
                  public Class<?> resolveStateType(String stateType) {
                    return Object.class;
                  }

                  @Override
                  public java.util.Collection<Class<?>> registeredTypes() {
                    // No @Encrypted-bearing types are exercised through this registry in this
                    // test; report none explicitly rather than inheriting the throwing
                    // default.
                    return java.util.List.of();
                  }
                })
            .validateSchema(false);
    assertDoesNotThrow(factory::create);
  }
}
