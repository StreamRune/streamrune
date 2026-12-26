package org.streamrune.postgres;

import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SagaType;

/**
 * Validates that the database schema matches the expected StreamRune schema. Checks required
 * tables, critical columns, the width and the syntax CHECK of the saga type columns, the row of the
 * global write lane and the privileges an append needs on it, the {@code streamrune_take_offsets}
 * and {@code streamrune_raise} functions and their EXECUTE privilege, that no checkpoint is above
 * the highest stored offset, and Flyway migration version.
 */
public final class SchemaValidator {

  /**
   * The highest event-store migration this build ships. A database whose namespaced history is
   * behind this fails validation; one ahead of it only warns.
   */
  static final int EXPECTED_VERSION = 2;

  private static final Map<String, Set<String>> REQUIRED_COLUMNS =
      Map.ofEntries(
          Map.entry(
              "event_stream",
              Set.of(
                  "global_offset",
                  "aggregate_type",
                  "aggregate_id",
                  "version",
                  "event_type",
                  "payload",
                  "metadata",
                  "schema_version")),
          Map.entry(
              "snapshot_store",
              Set.of(
                  "aggregate_type",
                  "aggregate_id",
                  "version",
                  "state_type",
                  "state_payload",
                  "snapshot_version",
                  "purge_generation")),
          Map.entry(
              "subscription_checkpoint",
              Set.of("projection_name", "last_offset", "epoch", "start_offset")),
          Map.entry(
              "subscription_leases", Set.of("consumer_name", "holder_id", "epoch", "lease_until")),
          // Every append locks this single row (the global write lane), so a self-managed schema
          // that lacks it (or a restore that missed the row) must fail validation here and not let
          // 100% of appends fail at runtime. Table presence is checked here; the id=1 row is
          // checked separately, because a table that is present but empty also breaks every
          // append.
          Map.entry("global_offset_lock", Set.of("id")),
          Map.entry(
              "saga_state",
              Set.of(
                  "saga_id",
                  "saga_type",
                  "status",
                  "state_json",
                  "version",
                  "episode_version",
                  // episode_claimed_at is read by every saga load SELECT and
                  // anchors the stale-compensation replay guard.
                  "episode_claimed_at",
                  // episode_cause_event_id is read by every saga load SELECT and written by every
                  // statement that stamps a compensation episode.
                  "episode_cause_event_id",
                  // The five recorded recovery facts, read by every saga
                  // load SELECT and written by the executor / runner / replayer.
                  "genesis_applied",
                  "pre_fault_status",
                  "dead_letter_pending",
                  "last_applied_offset",
                  "last_replayed_offset",
                  // The forward timeout query and every saga load read it.
                  "deadline_from")),
          Map.entry(
              "outbox_events",
              Set.of(
                  "entry_id",
                  "payload",
                  "payload_type",
                  "status",
                  "attempts",
                  "seq",
                  "aggregate_type",
                  "aggregate_id",
                  "claimed_at",
                  "claimed_by",
                  // Runtime-required outbox columns the validator omitted.
                  // processed_at (retention sweep + MARK_DELIVERED/MARK_FAILED) and
                  // next_retry_at (the claim statements / MARK_RETRY backoff scheduling).
                  "processed_at",
                  "next_retry_at",
                  // Ordering modes: the audited skip, read by every outbox SELECT.
                  "skipped_at",
                  "skipped_by",
                  "skip_reason",
                  // The link to the writing command's trace, read by every outbox SELECT and
                  // written by every outbox INSERT.
                  "trace_id",
                  "span_id")),
          Map.entry(
              "audit_log",
              Set.of(
                  "id",
                  "command_id",
                  "command_type",
                  "aggregate_type",
                  "aggregate_id",
                  "occurred_at",
                  "outcome")),
          Map.entry(
              "event_audit_log",
              Set.of(
                  "id",
                  "event_id",
                  "event_type",
                  "aggregate_type",
                  "aggregate_id",
                  "version",
                  "command_id",
                  "correlation_id")),
          Map.entry(
              "projection_dead_letters",
              Set.of("projection_name", "from_offset", "to_offset", "error_type", "attempts")),
          Map.entry(
              "saga_dead_letters",
              Set.of(
                  "saga_id",
                  // saga_type is read by every SELECT and scopes the targeted
                  // null-saga reads, the typed discard, the anchor and target writes, the retention
                  // guard and the conditional shield clear to the entry's own type.
                  "saga_type",
                  "event_offset",
                  "event_type",
                  "error_type",
                  "faulted_at",
                  // first_faulted_at is read by every SELECT, written once by the
                  // publish upsert, and anchors the retention sweep.
                  "first_faulted_at",
                  // target_saga_id is read by every SELECT, stamped by the
                  // replayer on TARGET_PENDING, and joined by the retention sweep so a null-saga
                  // entry whose resolved target saga is still FAULTED is never pruned.
                  "target_saga_id",
                  // first_replay_started_at is read by every SELECT, set by the publish of a
                  // poison raised after dispatch or by establishFirstReplayAnchor before an
                  // entry's first replay feed, and
                  // anchors the re-drive key-age guard (STALE_REDRIVE_BLOCKED) — a missing column
                  // silently disarms the duplicate-forward-dispatch refusal.
                  "first_replay_started_at")),
          Map.entry(
              "command_inbox",
              Set.of(
                  "idempotency_key",
                  "command_type",
                  "aggregate_type",
                  "aggregate_id",
                  "final_version",
                  "processed_at",
                  // event_count is written by every claim and read by PostgresCommandInbox.find.
                  "event_count")),
          Map.entry(
              "dead_letter_queue",
              Set.of(
                  "command_id",
                  "command_type",
                  "payload",
                  // The stream the command targeted; read by every DLQ read and the replay.
                  "aggregate_type",
                  "aggregate_id",
                  "error_type",
                  "attempts",
                  "first_attempt_at",
                  // Read by every DLQ read; published_at also orders read and readRetryable.
                  "published_at",
                  "dlq_attempts",
                  // idempotency_key drives replay-key correctness.
                  "idempotency_key")));

  /**
   * Runtime-required columns of the two fixed-name crypto tables — the crypto counterpart of {@link
   * #REQUIRED_COLUMNS}. {@code forgotten_subjects}: every tombstone write/read matches on {@code
   * subject_id} ({@code JdbcForgottenSubjectStore}, and {@code PostgresCryptoEngine} through the
   * shared {@code JdbcForgottenSubjects.isForgotten}); {@code forgotten_at} is read by {@code
   * JdbcForgottenSubjectStore.forgottenAt}; and {@code key_created_at} is WRITTEN by every
   * tombstone insert — the one statement of {@code JdbcForgottenSubjects.forget}, which a {@code
   * PostgresCryptoEngine} erasure and every {@code JdbcForgottenSubjectStore.forget} (the Vault
   * erasure included) run, names it, so a table missing it fails the GDPR erasure itself — exactly
   * the boot-green, fail-at-first-use mode this check exists to prevent. {@code
   * erased_key_generations}: {@code deleteKey}'s GREATEST-upsert and every mint's {@code
   * nextKeyVersion} read both columns. Key-table columns live in {@link #CRYPTO_KEY_TABLE_COLUMNS}
   * because that table's NAME is configurable.
   */
  private static final Map<String, Set<String>> CRYPTO_REQUIRED_COLUMNS =
      Map.of(
          "forgotten_subjects",
          Set.of("subject_id", "forgotten_at", "key_created_at"),
          "erased_key_generations",
          Set.of("subject_id", "max_erased_version"));

  /**
   * Runtime-required columns of the per-subject key table ({@code encryption_keys} by default; name
   * configurable via {@code streamrune.crypto.postgres.table-name}): every key SELECT reads {@code
   * key_bytes, key_version}, every mint INSERTs all three, and {@code deleteKey}'s generation
   * recording SELECTs {@code key_version} — a table missing {@code key_version} boots green on
   * presence checks and then fails 100% of encrypt/decrypt/deleteKey at runtime ({@code column
   * "key_version" does not exist}), the exact failure mode this validator exists to prevent.
   */
  private static final Set<String> CRYPTO_KEY_TABLE_COLUMNS =
      Set.of("subject_id", "key_bytes", "key_version");

  /**
   * The key-table name the shipped {@code db/crypto-migration} baseline creates. Spelled out rather
   * than imported because this module cannot depend on the crypto module, and because the baseline
   * hardcodes it too. Any OTHER reported key-table name is operator-owned — see {@link
   * #missingCryptoColumnMessage} and {@link #missingCryptoTableMessage}.
   */
  private static final String DEFAULT_CRYPTO_KEY_TABLE = "encryption_keys";

  /**
   * The crypto baseline's definition of every runtime-required crypto column, so a missing-column
   * error can hand the operator the exact {@code ALTER TABLE … ADD COLUMN} to run. Column names are
   * unique across the three crypto tables except {@code subject_id}, which every table defines the
   * same way.
   */
  private static final Map<String, String> CRYPTO_COLUMN_DDL =
      Map.of(
          "subject_id", "VARCHAR(255) PRIMARY KEY",
          "key_bytes", "BYTEA NOT NULL",
          "key_version", "SMALLINT NOT NULL",
          "forgotten_at", "TIMESTAMPTZ NOT NULL DEFAULT NOW()",
          "key_created_at", "TIMESTAMPTZ",
          "max_erased_version", "SMALLINT NOT NULL");

  /**
   * The tables the read-model series ({@code db/readmodel-migration}) creates, with the columns the
   * runtime reads and writes.
   */
  private static final Map<String, Set<String>> READ_MODEL_REQUIRED_COLUMNS =
      Map.of(
          "readmodel_checkpoint",
          Set.of("projection_name", "last_offset", "epoch", "start_offset"));

  /** The function the append raises its failed checks through. */
  private static final String RAISE_FUNCTION = "streamrune_raise";

  /** The table whose one row is the global write lane. */
  private static final String LANE_TABLE = "global_offset_lock";

  /** The function that takes the lane and numbers an append's block of offsets. */
  private static final String LANE_FUNCTION = "streamrune_take_offsets";

  /** The checkpoint tables the rewind check compares with the highest stored offset. */
  private static final List<String> CHECKPOINT_TABLES =
      List.of("subscription_checkpoint", "readmodel_checkpoint");

  /** How many checkpoints a rewind message names at most. */
  private static final int NAMED_CHECKPOINTS = 10;

  private SchemaValidator() {}

  /**
   * Validates the database schema against the expected StreamRune schema.
   *
   * @param dataSource the data source to validate
   * @return validation result with any discovered issues
   */
  public static SchemaValidationResult validate(DataSource dataSource) {
    var issues = new ArrayList<SchemaIssue>();
    try (var conn = dataSource.getConnection()) {
      DatabaseMetaData meta = conn.getMetaData();
      String schema = conn.getSchema();

      // Fail closed when the connection's schema cannot be determined: current_schema() is NULL
      // when the search_path names no existing schema (PostgreSQL accepts such a search_path
      // without error). A null schema pattern would make getTables/getColumns match ANY schema,
      // so a same-named table in a foreign schema (e.g. a fully migrated public) would validate
      // a database this connection cannot actually query.
      if (schema == null) {
        issues.add(
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                "<schema>",
                "Cannot determine current schema — the connection's search_path resolves to no"
                    + " existing schema; fix currentSchema/search_path before validating"));
        return new SchemaValidationResult(List.copyOf(issues));
      }

      // Check required tables and columns
      for (var entry : REQUIRED_COLUMNS.entrySet()) {
        String table = entry.getKey();
        Set<String> requiredCols = entry.getValue();

        if (!tableExists(meta, schema, table)) {
          issues.add(new SchemaIssue(SchemaIssue.Severity.ERROR, table, "Required table missing"));
          continue;
        }

        Set<String> actualCols = getColumns(meta, schema, table);
        for (String col : requiredCols) {
          if (!actualCols.contains(col)) {
            issues.add(
                new SchemaIssue(
                    SchemaIssue.Severity.ERROR,
                    table,
                    "Missing column: "
                        + col
                        + ("start_offset".equals(col)
                            ? " — apply V002__subscription_start_offset.sql of"
                                + " classpath:db/streamrune-migration with the Flyway run that"
                                + " applied V001, or by hand if the schema has no Flyway history"
                                + " table of that series; check the read-model series too"
                            : "")));
          }
        }
      }

      checkStartOffset(meta, schema, CheckpointTable.SUBSCRIPTION, issues);

      // The saga type columns hold a saga's declared name: VARCHAR(100) and the CHECK that applies
      // the SagaType syntax, so a row a hand-written statement or an older schema could store and
      // no saga type could read is refused by the database.
      for (String table : SAGA_TYPE_TABLES) {
        if (tableExists(meta, schema, table)) {
          checkSagaTypeColumn(conn, meta, schema, table, issues);
        }
      }

      // global_offset_lock must contain its id=1 row — a present-but-empty table still fails
      // every append with EventStoreException("global_offset_lock row missing"). The role needs
      // SELECT and UPDATE on it (FOR UPDATE checks both), which PostgreSQL checks only when the
      // lock is reached, after the head check: only here can it fail before the first append.
      if (tableExists(meta, schema, LANE_TABLE)) {
        checkLane(conn, schema, issues);
      }

      // The append takes the lane and its offsets through streamrune_take_offsets, looked up by
      // its exact signature in the current schema like streamrune_raise below.
      String laneProblem = laneFunctionProblem(conn, schema);
      if (laneProblem != null) {
        issues.add(new SchemaIssue(SchemaIssue.Severity.ERROR, LANE_FUNCTION, laneProblem));
      }

      // A checkpoint above the highest stored offset means event_stream was rewound: the next
      // appends would take offsets the checkpoint has already passed.
      if (tableExists(meta, schema, "event_stream")) {
        checkRewind(conn, meta, schema, issues);
      }

      // The append raises its failed checks through streamrune_raise. It is looked up by its exact
      // signature in the current schema, where the baseline creates it beside the tables: a
      // function of the same name in another schema does not count. It must also be callable by
      // this role, because PostgreSQL checks EXECUTE when a statement starts, not when the call is
      // reached.
      String raiseProblem = raiseFunctionProblem(conn, schema);
      if (raiseProblem != null) {
        issues.add(new SchemaIssue(SchemaIssue.Severity.ERROR, RAISE_FUNCTION, raiseProblem));
      }

      // Check Flyway version
      // The event-store series is recorded in its OWN history table, never Flyway's
      // default one — that belongs to the consuming application, and reading it here would compare
      // EXPECTED_VERSION against the application's own series.
      if (tableExists(meta, schema, PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE)) {
        checkFlywayVersion(conn, issues);
      } else {
        issues.add(
            new SchemaIssue(
                SchemaIssue.Severity.WARNING,
                PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE,
                "Flyway history table not found — schema may not be managed by Flyway"));
      }
    } catch (SQLException e) {
      issues.add(
          new SchemaIssue(
              SchemaIssue.Severity.ERROR,
              "<connection>",
              "Failed to connect to database: " + e.getMessage()));
    }
    return new SchemaValidationResult(List.copyOf(issues));
  }

  /**
   * Validates the read-model schema — the tables of the {@code db/readmodel-migration} series —
   * against the database a read-model store points at.
   *
   * <p>That series is a separate Flyway history from the event-store series and is applied to the
   * database that holds the read models, which need not be the event-store database, so {@link
   * #validate(DataSource)} does not check it. Only the presence of the tables and the columns the
   * runtime reads and writes is checked; there is no version check.
   *
   * @param dataSource the data source of the read-model database
   * @return validation result, with an ERROR issue per missing table or column
   */
  public static SchemaValidationResult validateReadModel(DataSource dataSource) {
    var issues = new ArrayList<SchemaIssue>();
    try (var conn = dataSource.getConnection()) {
      DatabaseMetaData meta = conn.getMetaData();
      String schema = conn.getSchema();
      if (schema == null) {
        issues.add(
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                "<schema>",
                "Cannot determine current schema — the connection's search_path resolves to no"
                    + " existing schema; fix currentSchema/search_path before validating"));
        return new SchemaValidationResult(List.copyOf(issues));
      }
      for (var entry : READ_MODEL_REQUIRED_COLUMNS.entrySet()) {
        String table = entry.getKey();
        if (!tableExists(meta, schema, table)) {
          issues.add(
              new SchemaIssue(
                  SchemaIssue.Severity.ERROR,
                  table,
                  "Required table missing — apply classpath:db/readmodel-migration as a SEPARATE"
                      + " Flyway history to the read-model database"));
          continue;
        }
        Set<String> actualCols = getColumns(meta, schema, table);
        for (String col : entry.getValue()) {
          if (!actualCols.contains(col)) {
            issues.add(
                new SchemaIssue(
                    SchemaIssue.Severity.ERROR,
                    table,
                    "Missing column: "
                        + col
                        + ("start_offset".equals(col)
                            ? " — apply V002__readmodel_start_offset.sql of"
                                + " classpath:db/readmodel-migration with the Flyway run that"
                                + " applied V001, or by hand if the schema has no Flyway history"
                                + " table of that series; check the event-store series too"
                            : "")));
          }
        }
      }
      checkStartOffset(meta, schema, CheckpointTable.READ_MODEL, issues);
    } catch (SQLException e) {
      issues.add(
          new SchemaIssue(
              SchemaIssue.Severity.ERROR,
              "<connection>",
              "Failed to connect to database: " + e.getMessage()));
    }
    return new SchemaValidationResult(List.copyOf(issues));
  }

  /**
   * Validates that the crypto-schema tables an active {@code CryptoEngine} requires (e.g. {@code
   * encryption_keys}, {@code forgotten_subjects}) exist.
   *
   * <p>These tables live in the opt-in {@code db/crypto-migration} Flyway location, which {@link
   * #validate(DataSource)} does not check. A deployment that manages its own schema and omits that
   * location boots clean, then throws {@code CryptoOperationException} on the first
   * {@code @Encrypted} operation and first GDPR forget. The event-store factory calls this so
   * startup instead fails fast with an actionable "apply classpath:db/crypto-migration" message.
   *
   * <p>The remediation text names the SEPARATE-HISTORY-TABLE requirement, not just the location.
   * {@code db/crypto-migration} is a second Flyway <em>history</em> (see {@link
   * PostgresEventStoreFactory#initializeSchema()}, which migrates it with {@code
   * .table("flyway_schema_history_crypto")}), NOT a second location on the main configuration:
   * Flyway locations share one version namespace and both series start at V001, so appending {@code
   * classpath:db/crypto-migration} to an existing {@code flyway.locations} aborts the operator's
   * own Flyway with {@code Found more than one migration with version 1} before any StreamRune code
   * runs. A message naming only the location steers operators into exactly that.
   *
   * @param dataSource the data source to validate
   * @param requiredTables the crypto tables the active engine requires (from {@code
   *     CryptoEngine.requiredCryptoTables()}); an empty set validates trivially
   * @return validation result, with an ERROR issue per missing table
   */
  public static SchemaValidationResult validateCryptoTables(
      DataSource dataSource, Set<String> requiredTables) {
    var issues = new ArrayList<SchemaIssue>();
    if (requiredTables == null || requiredTables.isEmpty()) {
      return new SchemaValidationResult(List.copyOf(issues));
    }
    try (var conn = dataSource.getConnection()) {
      DatabaseMetaData meta = conn.getMetaData();
      String schema = conn.getSchema();
      if (schema == null) {
        issues.add(
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                "<schema>",
                "Cannot determine current schema — fix currentSchema/search_path before validating"));
        return new SchemaValidationResult(List.copyOf(issues));
      }
      for (String table : requiredTables) {
        if (!tableExists(meta, schema, table)) {
          issues.add(
              new SchemaIssue(SchemaIssue.Severity.ERROR, table, missingCryptoTableMessage(table)));
          continue;
        }
        // Presence alone is not sufficient — a self-managed
        // schema built from incomplete DDL (or a table created from the minimal literal reading of
        // the missing-table error above) boots green on presence and then fails every crypto
        // operation at runtime. Pin the runtime-required columns per table, mirroring the
        // event-store REQUIRED_COLUMNS check.
        Set<String> requiredCols = requiredCryptoColumns(table, requiredTables);
        if (requiredCols == null) {
          continue; // unknown third-party table: presence-only, no basis for column claims
        }
        Set<String> actualCols = getColumns(meta, schema, table);
        for (String col : requiredCols) {
          if (!actualCols.contains(col)) {
            issues.add(
                new SchemaIssue(
                    SchemaIssue.Severity.ERROR, table, missingCryptoColumnMessage(table, col)));
          }
        }
      }
    } catch (SQLException e) {
      issues.add(
          new SchemaIssue(
              SchemaIssue.Severity.ERROR,
              "<connection>",
              "Failed to connect to database: " + e.getMessage()));
    }
    return new SchemaValidationResult(List.copyOf(issues));
  }

  /**
   * The runtime-required columns for a crypto table the active engine reported, or {@code null} for
   * presence-only validation. The two fixed-name tables map directly. A name outside them is
   * treated as the configurable KEY table only when the reported set carries the {@code
   * erased_key_generations} signature: {@code PostgresCryptoEngine} is the only shipped engine that
   * reports that table, and its set is exactly {@code {keyTable, forgotten_subjects,
   * erased_key_generations}} — so within such a set the remaining name IS the key table (the engine
   * reports the configured name precisely so boot validation can target it). Without that signature
   * (a third-party engine's own tables), there is no basis for column claims and the check stays
   * presence-only rather than raising bogus errors.
   *
   * <p>"The remaining name" is load-bearing and enforced: the inference holds only when EXACTLY ONE
   * reported name falls outside the fixed set. A set carrying a fourth table — a decorating {@code
   * CryptoEngine} adding its own, which {@code CachedCryptoEngine} makes possible by passing the
   * delegate's set straight through — would get the key-table columns applied to that table too,
   * producing three bogus {@code Missing column} ERRORs and a boot abort on a schema that is
   * actually complete. When the difference is ambiguous, every unknown name falls back to
   * presence-only: losing a column check in an exotic topology is strictly better than failing a
   * correct deployment's boot.
   */
  private static Set<String> requiredCryptoColumns(String table, Set<String> requiredTables) {
    Set<String> known = CRYPTO_REQUIRED_COLUMNS.get(table);
    if (known != null) {
      return known;
    }
    if (!requiredTables.contains("erased_key_generations")) {
      return null;
    }
    long unknownNames =
        requiredTables.stream().filter(t -> !CRYPTO_REQUIRED_COLUMNS.containsKey(t)).count();
    return unknownNames == 1 ? CRYPTO_KEY_TABLE_COLUMNS : null;
  }

  /**
   * The remediation for a missing crypto table, branched on whether the shipped crypto baseline
   * creates it.
   *
   * <p>For the three baseline tables it does, and it creates each one only when absent, so enabling
   * schema auto-initialization — or applying the location as its own Flyway configuration — creates
   * exactly the missing ones. The message names the SEPARATE history table, not just the location:
   * {@code db/crypto-migration} is a second Flyway <em>history</em>, and appending it to an
   * existing {@code flyway.locations} aborts that Flyway with {@code Found more than one migration
   * with version 1} (both series start at V001). Once {@code flyway_schema_history_crypto} records
   * the baseline it does not run again, so a table dropped after that must be created by hand.
   *
   * <p>Any other name — a custom key-table name ({@code streamrune.crypto.postgres.table-name}) or
   * a third-party engine's own table — is never created by the series, so no re-application can
   * help; the operator creates it.
   */
  private static String missingCryptoTableMessage(String table) {
    String head =
        "Required crypto table missing — the configured CryptoEngine needs it for durable GDPR"
            + " erasure. ";
    if (CRYPTO_REQUIRED_COLUMNS.containsKey(table) || DEFAULT_CRYPTO_KEY_TABLE.equals(table)) {
      return head
          + "Enable schema auto-initialization"
          + " (streamrune.event-store.schema.auto-initialize=true), which creates every missing"
          + " crypto table, or apply classpath:db/crypto-migration as a SEPARATE Flyway"
          + " configuration with table=flyway_schema_history_crypto (that series shares its version"
          + " numbers with the event-store series — both start at V001 — so appending the location"
          + " to your main flyway.locations fails with 'Found more than one migration with version"
          + " 1'), or copy the DDL into your own migration series — see"
          + " streamrune-postgres-crypto/README.md. If flyway_schema_history_crypto already records"
          + " that baseline, it will not run again: create the table from the README's DDL.";
    }
    return head
        + "'"
        + table
        + "' is not created by the shipped db/crypto-migration series — it is a CUSTOM key-table"
        + " name (streamrune.crypto.postgres.table-name) or another engine's own table — so"
        + " create it yourself (the key-table DDL is in streamrune-postgres-crypto/README.md).";
  }

  /**
   * The remediation for a missing crypto column: the exact {@code ALTER TABLE … ADD COLUMN} for the
   * table as reported.
   *
   * <p>No re-application of the shipped series can supply a column to a table that already exists:
   * its baseline creates each crypto table only when ABSENT and never alters one, so "apply the
   * series" would send the operator round a loop that cannot terminate — the boot abort persists.
   * That holds for the default-named tables and even more for a CUSTOM key-table name ({@code
   * streamrune.crypto.postgres.table-name}), which the series never touches at all (and the
   * README's copy-the-DDL block hardcodes {@code encryption_keys}), so that branch says so
   * explicitly. Before this validator checked columns at all, such a deployment at least failed on
   * its first encrypt with a message that named the real object; making the failure earlier must
   * not make the guidance wrong.
   *
   * <p>{@code forgotten_subjects} additionally says WHY it is demanding columns the running engine
   * may never read. {@link #CRYPTO_REQUIRED_COLUMNS} is keyed by table NAME, not by engine, and
   * that table is shared by every backend that reports it. Only the Vault engine READS {@code
   * forgotten_at} and {@code key_created_at}, but every backend's tombstone insert (the statement
   * of {@code JdbcForgottenSubjects.forget}) WRITES {@code key_created_at}, so a table without it
   * fails the erasure of every backend, and a table without {@code forgotten_at} fails the Vault
   * engine's. A shared table cannot be validated per engine without letting a schema pass here and
   * then fail an erasure, and this check's whole point is to fail closed; an operator reading a
   * boot abort over a column their engine never reads would otherwise conclude the error is wrong.
   */
  private static String missingCryptoColumnMessage(String table, String column) {
    String head =
        "Missing column: "
            + column
            + " — the configured CryptoEngine reads or writes it on every crypto operation, so the"
            + " deployment would boot green and then fail at first use. ";
    if ("forgotten_subjects".equals(table)) {
      head =
          "Missing column: "
              + column
              + " — forgotten_subjects is the GDPR erasure tombstone table, shared by every crypto"
              + " backend, and it is validated as a whole rather than per engine. Your engine may"
              + " never read this particular column (only the vault backend reads forgotten_at and"
              + " key_created_at), but every backend's tombstone insert writes key_created_at, so"
              + " a partial table boots green here and then fails the erasure — a GDPR operation"
              + " — at first use. Provision it in full. ";
    }
    String alter =
        "ALTER TABLE "
            + table
            + " ADD COLUMN "
            + column
            + " "
            + CRYPTO_COLUMN_DDL.getOrDefault(column, "<type>")
            + ";";
    if (CRYPTO_REQUIRED_COLUMNS.containsKey(table) || DEFAULT_CRYPTO_KEY_TABLE.equals(table)) {
      return head
          + "classpath:db/crypto-migration creates this table only when it is absent and never"
          + " alters an existing one, so re-applying it cannot add the column. Add it yourself: "
          + alter
          + " (the full DDL is in streamrune-postgres-crypto/README.md)";
    }
    return head
        + "'"
        + table
        + "' is a CUSTOM key-table name (streamrune.crypto.postgres.table-name), which the shipped"
        + " db/crypto-migration series never creates or alters, so re-applying the series cannot"
        + " fix this. Add the column yourself: "
        + alter
        + " (the full key-table DDL, and the same caveat, are in"
        + " streamrune-postgres-crypto/README.md)";
  }

  /**
   * The problem with {@code streamrune_raise(text, text, text)} in the given schema, or {@code
   * null} when it is a volatile boolean function this role may execute. Volatile is what the
   * baseline declares and what a function that raises is: an {@code IMMUTABLE} one is evaluated
   * when a statement that calls it with constant arguments is planned, so a check that passes would
   * raise too. A {@code STABLE} one is not, and is refused as another declaration than the
   * baseline's.
   */
  private static String raiseFunctionProblem(java.sql.Connection conn, String schema)
      throws SQLException {
    String signature = RAISE_FUNCTION + "(text, text, text)";
    try (var stmt =
        conn.prepareStatement(
            "SELECT p.prokind = 'f' AND p.prorettype = 'boolean'::regtype AND p.provolatile = 'v',"
                + " has_function_privilege(p.oid, 'EXECUTE'),"
                + " p.pronamespace::regnamespace::text,"
                + " quote_ident(current_user)"
                + " FROM pg_proc p"
                + " WHERE p.oid = to_regprocedure(quote_ident(?) || '.' || ?)")) {
      stmt.setString(1, schema);
      stmt.setString(2, signature);
      try (ResultSet rs = stmt.executeQuery()) {
        if (!rs.next()) {
          return "Required function missing: "
              + signature
              + " — re-create it from the CREATE FUNCTION statement of"
              + " db/streamrune-migration/V001__streamrune_baseline.sql in this schema";
        }
        if (!rs.getBoolean(1)) {
          return "Function "
              + signature
              + " must be a volatile function returning boolean — re-create it from the CREATE FUNCTION"
              + " statement of db/streamrune-migration/V001__streamrune_baseline.sql";
        }
        if (!rs.getBoolean(2)) {
          return "Function "
              + signature
              + " cannot be executed by the connected role — GRANT EXECUTE ON FUNCTION "
              + rs.getString(3)
              + "."
              + signature
              + " TO "
              + rs.getString(4);
        }
        return null;
      }
    }
  }

  /** The tables whose {@code saga_type} column holds a saga type name. */
  private static final List<String> SAGA_TYPE_TABLES = List.of("saga_state", "saga_dead_letters");

  private static final String SAGA_TYPE_CHECK_SQL =
      "SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c JOIN pg_class t ON c.conrelid = t.oid"
          + " JOIN pg_namespace n ON t.relnamespace = n.oid"
          + " WHERE n.nspname = ? AND t.relname = ? AND c.contype = 'c' AND c.conname = ?";

  /**
   * Checks that {@code table.saga_type} is {@code VARCHAR(}{@value SagaType#MAX_LENGTH}{@code )}
   * and carries the CHECK {@code <table>_saga_type_syntax} that applies {@link SagaType#SYNTAX}: a
   * constraint of that name whose definition is not a match of {@code saga_type} against that
   * pattern is reported as well.
   */
  private static void checkSagaTypeColumn(
      java.sql.Connection conn,
      DatabaseMetaData meta,
      String schema,
      String table,
      List<SchemaIssue> issues)
      throws SQLException {
    try (ResultSet rs = meta.getColumns(null, schema, table, "saga_type")) {
      if (rs.next() && rs.getInt("COLUMN_SIZE") != SagaType.MAX_LENGTH) {
        issues.add(
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                table,
                "Column saga_type is "
                    + rs.getString("TYPE_NAME")
                    + "("
                    + rs.getInt("COLUMN_SIZE")
                    + "); a saga type name is VARCHAR("
                    + SagaType.MAX_LENGTH
                    + ")"));
      }
    }
    String constraint = table + "_saga_type_syntax";
    try (var ps = conn.prepareStatement(SAGA_TYPE_CHECK_SQL)) {
      ps.setString(1, schema);
      ps.setString(2, table);
      ps.setString(3, constraint);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          issues.add(
              new SchemaIssue(
                  SchemaIssue.Severity.ERROR,
                  table,
                  "Missing CHECK constraint "
                      + constraint
                      + ": saga_type must match "
                      + SagaType.SYNTAX.pattern()));
        } else if (!appliesTheSagaTypeSyntax(rs.getString(1))) {
          issues.add(
              new SchemaIssue(
                  SchemaIssue.Severity.ERROR,
                  table,
                  "CHECK constraint "
                      + constraint
                      + " is "
                      + rs.getString(1)
                      + "; it must be a match of saga_type against "
                      + SagaType.SYNTAX.pattern()));
        }
      }
    }
  }

  /**
   * Checks that {@code start_offset} is what {@code V002} creates: a nullable {@code BIGINT}
   * without a default. {@code NULL} is how a row says that no start is recorded, and a takeover
   * stamp inserts a row without naming the column, so a default or {@code NOT NULL} turns a
   * consumer that has not begun into one that began at the first event. {@code V002} passes over a
   * column that exists, whatever its shape. A missing table or column is reported elsewhere.
   */
  private static void checkStartOffset(
      DatabaseMetaData meta, String schema, CheckpointTable table, List<SchemaIssue> issues)
      throws SQLException {
    String name = table.tableName();
    try (ResultSet rs = meta.getColumns(null, schema, name, "start_offset")) {
      if (!rs.next()) {
        return;
      }
      boolean bigint = rs.getInt("DATA_TYPE") == Types.BIGINT;
      boolean notNull = rs.getInt("NULLABLE") == DatabaseMetaData.columnNoNulls;
      String defaultValue = rs.getString("COLUMN_DEF");
      if (bigint && !notNull && defaultValue == null) {
        return;
      }
      String type = rs.getString("TYPE_NAME");
      boolean generated = "YES".equals(rs.getString("IS_GENERATEDCOLUMN"));
      // A serial column has a default, an identity column none.
      boolean identity = defaultValue == null && "YES".equals(rs.getString("IS_AUTOINCREMENT"));
      String source = "DEFAULT";
      if (generated) {
        source = "EXPRESSION";
      } else if (identity) {
        source = "IDENTITY";
      }
      issues.add(
          new SchemaIssue(
              SchemaIssue.Severity.ERROR,
              name,
              "Column start_offset is "
                  + switch (type) {
                    case "int8" -> "bigint";
                    case "int4" -> "integer";
                    default -> type;
                  }
                  + (notNull ? " NOT NULL" : "")
                  + described(generated, defaultValue)
                  + "; it must be a nullable BIGINT without a default, as V002 creates it, because"
                  + " NULL means that no start is recorded. Stop every instance and run: ALTER TABLE "
                  + name
                  + " ALTER COLUMN start_offset DROP "
                  + source
                  + ", ALTER COLUMN start_offset DROP NOT"
                  + " NULL"
                  + (bigint
                      ? ""
                      : ", ALTER COLUMN start_offset TYPE BIGINT USING start_offset::text::bigint")
                  + "; Then set start_offset to NULL on the row of every consumer that has not"
                  + " begun, and do step 3 of \"When the script was run by hand beside a history"
                  + " table\" in docs/guide/production.md"));
    }
  }

  /** The default or the generation expression of a column, as it is declared. */
  private static String described(boolean generated, String value) {
    if (value == null) {
      return "";
    }
    return generated ? " GENERATED ALWAYS AS (" + value + ")" : " DEFAULT " + value;
  }

  /**
   * Whether a CHECK definition, as {@code pg_get_constraintdef} renders it ({@code CHECK
   * (((saga_type)::text ~ '<pattern>'::text))}), is the regular-expression match of {@code
   * saga_type} against {@link SagaType#SYNTAX} and nothing else.
   */
  static boolean appliesTheSagaTypeSyntax(String definition) {
    if (definition == null) {
      return false;
    }
    String compact = definition.replaceAll("\\s+", "").replace("::text", "").replace("(", "");
    compact = compact.replace(")", "");
    return compact.equals("CHECKsaga_type~'" + SagaType.SYNTAX.pattern() + "'");
  }

  private static boolean tableExists(DatabaseMetaData meta, String schema, String table)
      throws SQLException {
    try (ResultSet rs = meta.getTables(null, schema, table, new String[] {"TABLE"})) {
      return rs.next();
    }
  }

  private static Set<String> getColumns(DatabaseMetaData meta, String schema, String table)
      throws SQLException {
    var columns = new java.util.HashSet<String>();
    try (ResultSet rs = meta.getColumns(null, schema, table, null)) {
      while (rs.next()) {
        columns.add(rs.getString("COLUMN_NAME"));
      }
    }
    return columns;
  }

  /**
   * Checks the row of {@code global_offset_lock}: the role may lock it ({@code SELECT} and {@code
   * UPDATE}, both of which {@code SELECT ... FOR UPDATE} needs) and the {@code id=1} row exists.
   * Without the privileges the row is not read: the read would fail.
   */
  private static void checkLane(java.sql.Connection conn, String schema, List<SchemaIssue> issues)
      throws SQLException {
    String table;
    try (var stmt =
        conn.prepareStatement(
            "SELECT has_table_privilege(c.oid, 'SELECT') AND has_table_privilege(c.oid, 'UPDATE'),"
                + " quote_ident(n.nspname) || '.' || quote_ident(c.relname), quote_ident(current_user)"
                + " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                + " WHERE c.oid = to_regclass(quote_ident(?) || '.' || ?)")) {
      stmt.setString(1, schema);
      stmt.setString(2, LANE_TABLE);
      try (ResultSet rs = stmt.executeQuery()) {
        if (!rs.next()) {
          return;
        }
        table = rs.getString(2);
        if (!rs.getBoolean(1)) {
          issues.add(
              new SchemaIssue(
                  SchemaIssue.Severity.ERROR,
                  LANE_TABLE,
                  "The connected role cannot lock the row of the global write lane, so every"
                      + " append would fail — GRANT SELECT, UPDATE ON "
                      + table
                      + " TO "
                      + rs.getString(3)));
          return;
        }
      }
    }
    try (var stmt = conn.createStatement();
        var rs = stmt.executeQuery("SELECT 1 FROM " + table + " WHERE id = 1")) {
      if (!rs.next()) {
        issues.add(
            new SchemaIssue(
                SchemaIssue.Severity.ERROR,
                LANE_TABLE,
                "Missing the id=1 row — every append locks it to take its global offsets, so"
                    + " every append would fail at runtime. Insert it with: INSERT INTO "
                    + table
                    + " (id) VALUES (1)"));
      }
    }
  }

  /**
   * The problem with {@code streamrune_take_offsets(integer)} in the given schema, or {@code null}
   * when it is the baseline's: a volatile function returning {@code bigint}, declared with {@code
   * SET enable_seqscan = off}, that this role may execute. A {@code STABLE} or {@code IMMUTABLE}
   * one would read the highest offset on the calling statement's snapshot, taken before the lock
   * was granted, and hand out offsets that another append has just committed; one without the
   * setting can keep a plan that reads the whole of {@code event_stream} for every append.
   */
  private static String laneFunctionProblem(java.sql.Connection conn, String schema)
      throws SQLException {
    String signature = LANE_FUNCTION + "(integer)";
    try (var stmt =
        conn.prepareStatement(
            "SELECT p.prokind = 'f' AND p.prorettype = 'bigint'::regtype AND p.provolatile = 'v'"
                + " AND COALESCE(p.proconfig && ARRAY['enable_seqscan=off', 'enable_seqscan=false',"
                + " 'enable_seqscan=0'], false),"
                + " has_function_privilege(p.oid, 'EXECUTE'),"
                + " p.pronamespace::regnamespace::text,"
                + " quote_ident(current_user)"
                + " FROM pg_proc p"
                + " WHERE p.oid = to_regprocedure(quote_ident(?) || '.' || ?)")) {
      stmt.setString(1, schema);
      stmt.setString(2, signature);
      try (ResultSet rs = stmt.executeQuery()) {
        if (!rs.next()) {
          return "Required function missing: "
              + signature
              + " — re-create it from the CREATE FUNCTION statement of"
              + " db/streamrune-migration/V001__streamrune_baseline.sql in this schema";
        }
        if (!rs.getBoolean(1)) {
          return "Function "
              + signature
              + " must be a volatile function returning bigint, declared with SET enable_seqscan ="
              + " off — re-create it from the CREATE FUNCTION statement of"
              + " db/streamrune-migration/V001__streamrune_baseline.sql";
        }
        if (!rs.getBoolean(2)) {
          return "Function "
              + signature
              + " cannot be executed by the connected role — GRANT EXECUTE ON FUNCTION "
              + rs.getString(3)
              + "."
              + signature
              + " TO "
              + rs.getString(4);
        }
        return null;
      }
    }
  }

  /**
   * Refuses a checkpoint above the highest stored offset: {@code subscription_checkpoint}, and
   * {@code readmodel_checkpoint} when it is in the same schema as {@code event_stream}.
   *
   * <p>An append numbers its events after the highest stored offset. When the newest rows of {@code
   * event_stream} are gone (deleted, or the table restored from a backup older than the
   * checkpoints), the next appends take offsets again that a checkpoint has already passed, and the
   * projection behind it would never read them. Every value is read in ONE statement, so the
   * highest offset and the checkpoints are of the same snapshot: a checkpoint committed by a
   * running replica is never compared with an older highest offset. The check sees a rewind only
   * while it is still visible at the start: not rows deleted while the application runs, nor a
   * rewind that new appends have passed by the next start.
   *
   * <p>A checkpoint table that the connected role cannot read (a read-model store of another role
   * in the same schema) is left out with a WARNING that names the grant; a table of that name
   * without the checkpoint columns is left out. A failure of the statement is an ERROR of its own,
   * after which the remaining checks still run.
   */
  private static void checkRewind(
      java.sql.Connection conn, DatabaseMetaData meta, String schema, List<SchemaIssue> issues)
      throws SQLException {
    String qualifier = quoteIdent(conn, schema) + ".";
    List<String> tables = new ArrayList<>();
    for (String table : CHECKPOINT_TABLES) {
      if (!tableExists(meta, schema, table)) {
        continue;
      }
      Set<String> columns = getColumns(meta, schema, table);
      if (!columns.contains("projection_name") || !columns.contains("last_offset")) {
        // subscription_checkpoint's missing columns are reported above; a readmodel_checkpoint
        // without them is no table of the read-model series.
        continue;
      }
      if (!canSelect(conn, qualifier + quoteIdent(conn, table))) {
        issues.add(
            new SchemaIssue(
                SchemaIssue.Severity.WARNING,
                table,
                "The connected role cannot read this table, so its checkpoints were not compared"
                    + " with the highest stored offset of event_stream — GRANT SELECT ON "
                    + qualifier
                    + quoteIdent(conn, table)
                    + " to the role to have them checked"));
        continue;
      }
      tables.add(table);
    }
    if (tables.isEmpty()) {
      return;
    }
    StringBuilder sql =
        new StringBuilder("WITH m AS (SELECT COALESCE(max(global_offset), 0) AS top FROM ")
            .append(qualifier)
            .append("event_stream)");
    for (int i = 0; i < tables.size(); i++) {
      sql.append(i == 0 ? " " : " UNION ALL ")
          .append("SELECT '")
          .append(tables.get(i))
          .append("' AS tab, k.projection_name, k.last_offset, m.top FROM ")
          .append(qualifier)
          .append(tables.get(i))
          .append(" k, m WHERE k.last_offset > m.top");
    }
    sql.append(" ORDER BY 1, 2");
    java.util.Map<String, List<String>> above = new java.util.LinkedHashMap<>();
    long top = 0;
    try (var stmt = conn.createStatement();
        var rs = stmt.executeQuery(sql.toString())) {
      while (rs.next()) {
        top = rs.getLong(4);
        above
            .computeIfAbsent(rs.getString(1), table -> new ArrayList<>())
            .add(LogSanitizer.sanitizeForLog(rs.getString(2)) + " at " + rs.getLong(3));
      }
    } catch (SQLException e) {
      // Its own issue; the checks after it still run.
      if (!conn.getAutoCommit()) {
        conn.rollback();
      }
      issues.add(
          new SchemaIssue(
              SchemaIssue.Severity.ERROR,
              String.join(", ", tables),
              "Cannot compare the checkpoints with the highest stored offset of event_stream: "
                  + LogSanitizer.sanitizeFreeText(e.getMessage())));
      return;
    }
    for (var entry : above.entrySet()) {
      List<String> named = entry.getValue();
      String shown =
          String.join(", ", named.subList(0, Math.min(named.size(), NAMED_CHECKPOINTS)))
              + (named.size() > NAMED_CHECKPOINTS
                  ? " and " + (named.size() - NAMED_CHECKPOINTS) + " more"
                  : "");
      issues.add(
          new SchemaIssue(
              SchemaIssue.Severity.ERROR,
              entry.getKey(),
              "Checkpoints above the highest stored offset ("
                  + top
                  + "): "
                  + shown
                  + ". event_stream lost its newest rows (deleted, or restored from a backup older"
                  + " than the checkpoints); the next appends would take those offsets again and"
                  + " these projections would never read them. Restore the missing events, or reset"
                  + " the named checkpoints to at most "
                  + top
                  + " (or rebuild those projections)"));
    }
  }

  /** Whether the connected role may read {@code table}, a quoted and qualified name. */
  private static boolean canSelect(java.sql.Connection conn, String table) throws SQLException {
    try (var stmt = conn.prepareStatement("SELECT has_table_privilege(?, 'SELECT')")) {
      stmt.setString(1, table);
      try (ResultSet rs = stmt.executeQuery()) {
        rs.next();
        return rs.getBoolean(1);
      }
    }
  }

  /** {@code identifier} quoted for SQL by the server. */
  private static String quoteIdent(java.sql.Connection conn, String identifier)
      throws SQLException {
    try (var stmt = conn.prepareStatement("SELECT quote_ident(?)")) {
      stmt.setString(1, identifier);
      try (ResultSet rs = stmt.executeQuery()) {
        rs.next();
        return rs.getString(1);
      }
    }
  }

  private static void checkFlywayVersion(java.sql.Connection conn, List<SchemaIssue> issues)
      throws SQLException {
    try (var stmt = conn.createStatement();
        var rs =
            stmt.executeQuery(
                "SELECT MAX(CAST(version AS INTEGER)) FROM "
                    + PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE
                    + " WHERE success = true AND version ~ '^[0-9]+$'")) {
      if (rs.next()) {
        int maxVersion = rs.getInt(1);
        if (maxVersion > EXPECTED_VERSION) {
          issues.add(
              new SchemaIssue(
                  SchemaIssue.Severity.WARNING,
                  PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE,
                  "Database schema version ("
                      + maxVersion
                      + ") is ahead of expected version ("
                      + EXPECTED_VERSION
                      + ")"));
        } else if (maxVersion < EXPECTED_VERSION) {
          issues.add(
              new SchemaIssue(
                  SchemaIssue.Severity.ERROR,
                  PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE,
                  "Database schema version ("
                      + maxVersion
                      + ") is behind expected version ("
                      + EXPECTED_VERSION
                      + ") — run migrations"));
        }
      }
    }
  }
}
