package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.sqlite.SqliteSchemaSeriesTest.execute;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.sqlite.SqliteSchemaValidator.Issue;
import org.streamrune.sqlite.SqliteSchemaValidator.Severity;

/** {@link SqliteSchemaValidator} reports what {@code SchemaValidator} reports on Postgres. */
class SqliteSchemaValidatorTest {

  @TempDir Path dir;

  private SqliteDatabase db;
  private DataSource ds;

  @BeforeEach
  void open() {
    db = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("app.db")));
    ds = db.dataSource();
  }

  @AfterEach
  void close() {
    db.close();
  }

  @Test
  void aMigratedEventStoreHasNoIssues() {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);

    assertThat(validate()).isEmpty();
    assertThatCode(() -> db.validate(SqliteSchemaSeries.EVENT_STORE)).doesNotThrowAnyException();
  }

  @Test
  void anEmptyDatabaseReportsEveryRequiredTableAndTheMissingHistory() {
    List<Issue> issues = validate();

    assertThat(issues)
        .filteredOn(issue -> issue.severity() == Severity.ERROR)
        .extracting(Issue::table)
        .containsExactlyElementsOf(SqliteSchemaSeriesTest.BASELINE_TABLES);
    assertThat(issues)
        .filteredOn(issue -> issue.severity() == Severity.ERROR)
        .extracting(Issue::message)
        .containsOnly("Required table missing");
    assertThat(issues)
        .filteredOn(issue -> issue.severity() == Severity.WARNING)
        .containsExactly(
            new Issue(
                Severity.WARNING,
                "flyway_schema_history_streamrune",
                "Flyway history table not found — schema may not be managed by Flyway"));
  }

  @Test
  void eachMissingTableAndColumnIsReported() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(
        ds,
        "DROP TABLE projection_dead_letters",
        "ALTER TABLE saga_dead_letters DROP COLUMN first_replay_started_at",
        "ALTER TABLE outbox_events DROP COLUMN span_id",
        "ALTER TABLE outbox_events DROP COLUMN trace_id",
        "ALTER TABLE subscription_checkpoint DROP COLUMN start_offset");

    assertThat(validate())
        .containsExactly(
            new Issue(Severity.ERROR, "outbox_events", "Missing column: span_id"),
            new Issue(Severity.ERROR, "outbox_events", "Missing column: trace_id"),
            new Issue(Severity.ERROR, "projection_dead_letters", "Required table missing"),
            new Issue(
                Severity.ERROR, "saga_dead_letters", "Missing column: first_replay_started_at"),
            new Issue(
                Severity.ERROR,
                "subscription_checkpoint",
                "Missing column: start_offset — apply V002__subscription_start_offset.sql of"
                    + " classpath:db/sqlite-migration with the Flyway run that applied V001, or"
                    + " by hand if the schema has no Flyway history table of that series; check the"
                    + " read-model series too"));
    assertThatThrownBy(() -> db.validate(SqliteSchemaSeries.EVENT_STORE))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            """
            Schema validation failed:
              - [outbox_events] Missing column: span_id
              - [outbox_events] Missing column: trace_id
              - [projection_dead_letters] Required table missing
              - [saga_dead_letters] Missing column: first_replay_started_at
              - [subscription_checkpoint] Missing column: start_offset — apply \
            V002__subscription_start_offset.sql of classpath:db/sqlite-migration with the Flyway \
            run that applied V001, or by hand if the schema has no Flyway history table of that \
            series; check the read-model series too""");
  }

  @Test
  void theReadModelSeriesRequiresItsCheckpointTableAndColumns() throws Exception {
    db.migrate(SqliteSchemaSeries.READ_MODEL);
    assertThat(SqliteSchemaValidator.validate(ds, SqliteSchemaSeries.READ_MODEL)).isEmpty();

    execute(
        ds,
        "ALTER TABLE readmodel_checkpoint DROP COLUMN epoch",
        "ALTER TABLE readmodel_checkpoint DROP COLUMN start_offset");
    assertThat(SqliteSchemaValidator.validate(ds, SqliteSchemaSeries.READ_MODEL))
        .containsExactly(
            new Issue(Severity.ERROR, "readmodel_checkpoint", "Missing column: epoch"),
            new Issue(
                Severity.ERROR,
                "readmodel_checkpoint",
                "Missing column: start_offset — apply V002__readmodel_start_offset.sql of"
                    + " classpath:db/sqlite-readmodel-migration with the Flyway run that applied"
                    + " V001, or by hand if the schema has no Flyway history table of that series;"
                    + " check the event-store series too"));

    execute(ds, "DROP TABLE readmodel_checkpoint");
    assertThat(SqliteSchemaValidator.validate(ds, SqliteSchemaSeries.READ_MODEL))
        .containsExactly(
            new Issue(Severity.ERROR, "readmodel_checkpoint", "Required table missing"));
    assertThatThrownBy(() -> db.validate(SqliteSchemaSeries.READ_MODEL))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Schema validation failed:\n  - [readmodel_checkpoint] Required table missing");
  }

  /** An application with auto-initialization off that keeps to its own Flyway run. */
  @ParameterizedTest
  @EnumSource(names = {"EVENT_STORE", "READ_MODEL"})
  void theFlywayRunThatAppliedTheBaselineUpgradesASelfManagedSchema(SqliteSchemaSeries series) {
    FluentConfiguration flyway = ownFlyway(series);
    flyway.target("1").load().migrate();
    assertThatThrownBy(() -> db.validate(series)).isInstanceOf(IllegalStateException.class);

    flyway.target("latest").load().migrate();

    assertThat(SqliteSchemaValidator.validate(ds, series)).isEmpty();
  }

  /** The bare script adds the column and leaves the history at 1. */
  @ParameterizedTest
  @EnumSource(names = {"EVENT_STORE", "READ_MODEL"})
  void theBareScriptDoesNotUpgradeASchemaThatFlywayManages(SqliteSchemaSeries series)
      throws Exception {
    ownFlyway(series).target("1").load().migrate();
    String script = "/" + series.directory() + "/" + series.scripts().get(1);
    try (var in = getClass().getResourceAsStream(script);
        var connection = ds.getConnection();
        var statement = connection.createStatement()) {
      // The driver runs one statement per call.
      for (String sql : new String(in.readAllBytes(), StandardCharsets.UTF_8).split(";\\R")) {
        statement.execute(sql);
      }
    }

    assertThat(SqliteSchemaValidator.validate(ds, series))
        .singleElement()
        .satisfies(
            issue -> {
              assertThat(issue.severity()).isEqualTo(Severity.ERROR);
              assertThat(issue.table()).isEqualTo(series.historyTable());
              assertThat(issue.message()).contains("behind expected version (2)");
            });
  }

  private FluentConfiguration ownFlyway(SqliteSchemaSeries series) {
    return Flyway.configure()
        .dataSource(ds)
        .locations("classpath:" + series.directory())
        .table(series.historyTable());
  }

  @Test
  void namesMatchCaseInsensitivelyAsSqliteIdentifiersDo() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(
        ds,
        "DROP TABLE projection_dead_letters",
        "CREATE TABLE PROJECTION_DEAD_LETTERS (PROJECTION_NAME TEXT, FROM_OFFSET INTEGER,"
            + " TO_OFFSET INTEGER, ERROR_TYPE TEXT, ATTEMPTS INTEGER)");

    assertThat(validate()).isEmpty();
  }

  @Test
  void aMissingCounterRowIsAnError() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(ds, "DELETE FROM global_offset_counter");

    assertThat(validate())
        .singleElement()
        .satisfies(
            issue -> {
              assertThat(issue.severity()).isEqualTo(Severity.ERROR);
              assertThat(issue.table()).isEqualTo("global_offset_counter");
              assertThat(issue.message())
                  .startsWith("Missing the id=1 counter row")
                  .contains(
                      "INSERT INTO global_offset_counter (id, next_value) VALUES (1,"
                          + " COALESCE((SELECT max(global_offset) FROM event_stream), 0))");
            });
  }

  /** Each offset trigger missing from event_stream is an error naming it. */
  @Test
  void aMissingOffsetTriggerIsAnError() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(ds, "DROP TRIGGER event_stream_offset_from_counter_on_update");

    assertThat(validate())
        .singleElement()
        .satisfies(
            issue -> {
              assertThat(issue.severity()).isEqualTo(Severity.ERROR);
              assertThat(issue.table()).isEqualTo("event_stream");
              assertThat(issue.message())
                  .startsWith("Missing trigger: event_stream_offset_from_counter_on_update");
            });

    execute(ds, "DROP TRIGGER event_stream_offset_from_counter");
    assertThat(validate())
        .extracting(SqliteSchemaValidator.Issue::message)
        .anySatisfy(
            m -> assertThat(m).startsWith("Missing trigger: event_stream_offset_from_counter "))
        .hasSize(2);
  }

  /** A saga table created without the CHECK on its saga type column is an error naming it. */
  @Test
  void aSagaTableWithoutTheSagaTypeCheckIsAnError() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(ds, "ALTER TABLE saga_dead_letters RENAME TO saga_dead_letters_checked");
    execute(ds, "CREATE TABLE saga_dead_letters AS SELECT * FROM saga_dead_letters_checked");

    assertThat(validate())
        .singleElement()
        .satisfies(
            issue -> {
              assertThat(issue.severity()).isEqualTo(Severity.ERROR);
              assertThat(issue.table()).isEqualTo("saga_dead_letters");
              assertThat(issue.message())
                  .startsWith("Missing CHECK constraint saga_dead_letters_saga_type_syntax");
            });
  }

  /** A table formatted otherwise passes: the definition is compared without its whitespace. */
  @Test
  void aSagaTypeCheckFormattedOtherwise_passes_andOneOfAnotherDefinitionIsAnError()
      throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(
        ds,
        "DROP TABLE saga_dead_letters",
        "CREATE TABLE saga_dead_letters (id INTEGER PRIMARY KEY, saga_id TEXT, saga_type TEXT NOT"
            + " NULL, event_offset INTEGER NOT NULL, event_type TEXT NOT NULL, error_type TEXT NOT"
            + " NULL, error_message TEXT, faulted_at INTEGER NOT NULL, first_faulted_at INTEGER NOT"
            + " NULL, target_saga_id TEXT, first_replay_started_at INTEGER,"
            + " CONSTRAINT saga_dead_letters_saga_type_syntax\n CHECK (saga_type GLOB '[a-z]*'"
            + "\n AND saga_type NOT GLOB '*[^a-z0-9._-]*' AND length(saga_type) <= 100 AND"
            + " length(CAST(saga_type AS BLOB)) = length(saga_type)))");

    assertThat(validate())
        .noneMatch(
            issue ->
                issue.table().equals("saga_dead_letters")
                    && issue.message().contains("saga_type_syntax"));

    execute(
        ds,
        "DROP TABLE saga_dead_letters",
        "CREATE TABLE saga_dead_letters (id INTEGER PRIMARY KEY, saga_id TEXT, saga_type TEXT NOT"
            + " NULL, event_offset INTEGER NOT NULL, event_type TEXT NOT NULL, error_type TEXT NOT"
            + " NULL, error_message TEXT, faulted_at INTEGER NOT NULL, first_faulted_at INTEGER NOT"
            + " NULL, target_saga_id TEXT, first_replay_started_at INTEGER,"
            + " CONSTRAINT saga_dead_letters_saga_type_syntax CHECK (length(saga_type) > 0))");

    assertThat(validate())
        .anySatisfy(
            issue ->
                assertThat(issue.message())
                    .startsWith("Missing CHECK constraint saga_dead_letters_saga_type_syntax"));
  }

  @Test
  void aCounterBehindTheEventsIsAnError() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(
        ds,
        "UPDATE global_offset_counter SET next_value = 5",
        "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
            + " event_type, payload, metadata, created_at) VALUES (5, 'order', 'a', 1, 't', '{}',"
            + " '{}', 0)",
        "UPDATE global_offset_counter SET next_value = 4");

    assertThat(validate())
        .singleElement()
        .satisfies(
            issue -> {
              assertThat(issue.severity()).isEqualTo(Severity.ERROR);
              assertThat(issue.table()).isEqualTo("global_offset_counter");
              assertThat(issue.message())
                  .startsWith("next_value (4) is BEHIND max(event_stream.global_offset) (5)");
            });

    execute(ds, "UPDATE global_offset_counter SET next_value = 5");
    assertThat(validate()).isEmpty();
  }

  @Test
  void theCounterRowIsCheckedWithoutTheEventTable() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(ds, "DROP TABLE event_stream");

    assertThat(validate())
        .containsExactly(new Issue(Severity.ERROR, "event_stream", "Required table missing"));

    execute(ds, "DELETE FROM global_offset_counter");
    assertThat(validate()).extracting(Issue::table).contains("global_offset_counter");
  }

  @Test
  void aSchemaBehindTheExpectedVersionIsAnErrorAndAheadAWarning() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(ds, "UPDATE flyway_schema_history_streamrune SET success = 0 WHERE version = '002'");

    assertThat(validate())
        .containsExactly(
            new Issue(
                Severity.ERROR,
                "flyway_schema_history_streamrune",
                "Database schema version (1) is behind expected version (2) — run migrations"));

    execute(
        ds,
        "UPDATE flyway_schema_history_streamrune SET success = 1",
        "INSERT INTO flyway_schema_history_streamrune (installed_rank, version, description,"
            + " type, script, checksum, installed_by, execution_time, success)"
            + " VALUES (99, '7', 'later', 'SQL', 'V007__later.sql', 0, '', 0, 1)",
        "INSERT INTO flyway_schema_history_streamrune (installed_rank, version, description,"
            + " type, script, checksum, installed_by, execution_time, success)"
            + " VALUES (100, '9.1', 'dotted', 'SQL', 'V9_1__dotted.sql', 0, '', 0, 1)");
    assertThat(validate())
        .containsExactly(
            new Issue(
                Severity.WARNING,
                "flyway_schema_history_streamrune",
                "Database schema version (7) is ahead of expected version (2)"));
    assertThatCode(() -> db.validate(SqliteSchemaSeries.EVENT_STORE)).doesNotThrowAnyException();
  }

  @Test
  void anUnmanagedButCompleteSchemaOnlyWarns() throws Exception {
    db.migrate(SqliteSchemaSeries.EVENT_STORE);
    execute(ds, "DROP TABLE flyway_schema_history_streamrune");

    assertThat(validate())
        .containsExactly(
            new Issue(
                Severity.WARNING,
                "flyway_schema_history_streamrune",
                "Flyway history table not found — schema may not be managed by Flyway"));
    assertThatCode(() -> db.validate(SqliteSchemaSeries.EVENT_STORE)).doesNotThrowAnyException();
  }

  /**
   * The crypto series requires {@code forgotten_subjects}, which every crypto setup uses, so a
   * tombstone-only Vault or AWS KMS database validates; the key-store engine's two tables are
   * checked when present. Its scripts ship in streamrune-sqlite-crypto, where the migrated case is
   * checked.
   */
  @Test
  void theCryptoSeriesRequiresTheTombstoneTable_andChecksTheEnginesTablesWhenPresent()
      throws Exception {
    Issue noHistory =
        new Issue(
            Severity.WARNING,
            "flyway_schema_history_crypto",
            "Flyway history table not found — schema may not be managed by Flyway");
    assertThat(SqliteSchemaValidator.validate(ds, SqliteSchemaSeries.CRYPTO))
        .containsExactly(
            new Issue(Severity.ERROR, "forgotten_subjects", "Required table missing"), noHistory);

    execute(
        ds,
        "CREATE TABLE forgotten_subjects (subject_id TEXT PRIMARY KEY, forgotten_at INTEGER,"
            + " key_created_at INTEGER)");
    assertThat(SqliteSchemaValidator.validate(ds, SqliteSchemaSeries.CRYPTO))
        .as("a tombstone-only setup")
        .containsExactly(noHistory);

    execute(
        ds,
        "CREATE TABLE encryption_keys (subject_id TEXT PRIMARY KEY, key_bytes BLOB)",
        "CREATE TABLE erased_key_generations (subject_id TEXT PRIMARY KEY)");
    assertThat(SqliteSchemaValidator.validate(ds, SqliteSchemaSeries.CRYPTO))
        .containsExactly(
            new Issue(Severity.ERROR, "encryption_keys", "Missing column: created_at"),
            new Issue(Severity.ERROR, "encryption_keys", "Missing column: key_version"),
            new Issue(
                Severity.ERROR, "erased_key_generations", "Missing column: max_erased_version"),
            noHistory);
  }

  /**
   * The tables a crypto engine requires are checked by role: the fixed tables with their columns,
   * any other name as the engine's key table; the history table is not looked at.
   */
  @Test
  void theTablesACryptoEngineRequiresAreCheckedByRole() throws Exception {
    assertThat(
            SqliteSchemaValidator.validateCryptoTables(
                ds, Set.of("tenant_keys", "forgotten_subjects")))
        .containsExactly(
            new Issue(Severity.ERROR, "forgotten_subjects", "Required table missing"),
            new Issue(Severity.ERROR, "tenant_keys", "Required table missing"));

    execute(
        ds,
        "CREATE TABLE tenant_keys (subject_id TEXT PRIMARY KEY, key_bytes BLOB, created_at"
            + " INTEGER)",
        "CREATE TABLE forgotten_subjects (subject_id TEXT PRIMARY KEY, forgotten_at INTEGER,"
            + " key_created_at INTEGER)");
    assertThat(
            SqliteSchemaValidator.validateCryptoTables(
                ds, Set.of("tenant_keys", "forgotten_subjects")))
        .containsExactly(new Issue(Severity.ERROR, "tenant_keys", "Missing column: key_version"));
    assertThat(SqliteSchemaValidator.validateCryptoTables(ds, Set.of("forgotten_subjects")))
        .isEmpty();
  }

  @Test
  void anUnreachableDatabaseIsAConnectionError() {
    DataSource broken = TestDatabases.url("jdbc:sqlite:" + dir.resolve("missing/dir/x.db"));

    assertThat(SqliteSchemaValidator.validate(broken, SqliteSchemaSeries.EVENT_STORE))
        .singleElement()
        .satisfies(
            issue -> {
              assertThat(issue.severity()).isEqualTo(Severity.ERROR);
              assertThat(issue.table()).isEqualTo("<connection>");
              assertThat(issue.message()).startsWith("Failed to connect to database: ");
            });
  }

  @Test
  void anUnreachableDatabaseIsAConnectionErrorOfTheCryptoTableCheckToo() {
    DataSource broken = TestDatabases.url("jdbc:sqlite:" + dir.resolve("missing/dir/x.db"));

    assertThat(SqliteSchemaValidator.validateCryptoTables(broken, Set.of("forgotten_subjects")))
        .singleElement()
        .extracting(Issue::table)
        .isEqualTo("<connection>");
  }

  @Test
  void theFailureMessageListsOnlyErrors() {
    assertThat(
            SqliteSchemaValidator.failureMessage(
                List.of(
                    new Issue(Severity.WARNING, "w", "ignored"),
                    new Issue(Severity.ERROR, "a", "first"),
                    new Issue(Severity.ERROR, "b", "second"))))
        .isEqualTo("Schema validation failed:\n  - [a] first\n  - [b] second");
  }

  private List<Issue> validate() {
    return SqliteSchemaValidator.validate(ds, SqliteSchemaSeries.EVENT_STORE);
  }
}
