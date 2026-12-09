package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.EventAppendSupport;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The PostgreSQL classifier of a failed append, on failures a real database raises: a second row at
 * a stream's version is a retryable conflict and no collision, a second row at a {@code
 * global_offset} is a collision, a lock the database did not grant is never singled out, and the
 * desync message is the store's operator-facing text.
 */
@Testcontainers
class PostgresAppendFailuresTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("append_failures");

  private static final String INSERT =
      "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version, event_type,"
          + " payload, metadata) VALUES (?, 'account', ?, ?, 'Opened', '{}'::jsonb,"
          + " '{}'::jsonb)";

  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("account"), AggregateId.of("a-1"));

  private static final PostgresAppendFailures CLASSIFIER = PostgresAppendFailures.INSTANCE;

  static PGSimpleDataSource dataSource;

  record Opened(String value) {}

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    EventTypeRegistry registry =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return Opened.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return Opened.class;
          }

          @Override
          public Collection<Class<?>> registeredTypes() {
            return List.of(Opened.class);
          }
        };
    new PostgresEventStoreFactory(dataSource, registry).create();
  }

  @BeforeEach
  void clean() throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var st = conn.createStatement()) {
      st.execute("DELETE FROM event_stream");
    }
    insert(1, 1);
  }

  @Test
  void aSecondRowAtTheStreamsVersion_isRetryableAndNoCollision() {
    SQLException e = insertFailure(2, 1);

    assertThat(e.getSQLState()).isEqualTo("23505");
    assertThat(CLASSIFIER.isRetryableConflict(e)).isTrue();
    assertThat(CLASSIFIER.isGlobalOffsetCollision(e)).isFalse();
    assertThat(CLASSIFIER.lockFailure(e, "append to stream 'account:a-1'")).isNull();
    assertThat(EventAppendSupport.appendConflict(e, CLASSIFIER, "account:a-1", Version.initial()))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'account:a-1' at expected version 0")
        .hasCause(e);
  }

  @Test
  void aSecondRowAtAGlobalOffset_isACollision() {
    SQLException e = insertFailure(1, 2);

    assertThat(e.getSQLState()).isEqualTo("23505");
    assertThat(CLASSIFIER.isGlobalOffsetCollision(e)).isTrue();
    assertThat(CLASSIFIER.lockFailure(e, "append to stream 'account:a-1'")).isNull();
    assertThat(EventAppendSupport.keyedAppendFailure(e, CLASSIFIER, "account:a-1"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage(PostgresEventStore.globalOffsetCollisionMessage("account:a-1"))
        .hasCause(e);
  }

  @Test
  void aLockTheDatabaseDidNotGrant_isNeverSingledOut() throws SQLException {
    SQLException e;
    try (Connection holder = dataSource.getConnection();
        Connection waiter = dataSource.getConnection()) {
      holder.setAutoCommit(false);
      try (var st = holder.createStatement()) {
        st.execute("SELECT id FROM global_offset_lock WHERE id = 1 FOR UPDATE");
      }
      try (var st = waiter.createStatement()) {
        st.execute("SET lock_timeout = '50ms'");
        e =
            catchThrowableOfType(
                SQLException.class,
                () -> st.execute("SELECT id FROM global_offset_lock WHERE id = 1 FOR UPDATE"));
      } finally {
        holder.rollback();
      }
    }

    assertThat(e.getSQLState()).isEqualTo("55P03");
    assertThat(CLASSIFIER.lockFailure(e, "append to stream 'account:a-1'")).isNull();
    assertThat(CLASSIFIER.lockFailure(e, "idempotent append to stream 'account:a-1'")).isNull();
    assertThat(EventAppendSupport.appendConflict(e, CLASSIFIER, "account:a-1", Version.initial()))
        .as("the store wraps it as its plain append failure")
        .isNull();
    assertThat(EventAppendSupport.keyedAppendFailure(e, CLASSIFIER, "account:a-1"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed idempotent append to stream: account:a-1")
        .hasCause(e);
  }

  @Test
  void theCollisionMessage_isTheStoresText() {
    assertThat(CLASSIFIER.globalOffsetCollisionMessage("account:a-1"))
        .isEqualTo(
            "global_offset collision while appending to stream 'account:a-1': another"
                + " transaction stored a row at an offset of this append's block. The append took"
                + " its offsets after max(global_offset) under the global write lane, so the row"
                + " came from outside the store's appends: a row inserted into event_stream"
                + " without streamrune_take_offsets, or a hand-written call of it that broke its"
                + " preconditions (call it once per statement, from a CTE, and insert exactly as"
                + " many rows as its count). This is NOT a version conflict; nothing of the append"
                + " was stored, and sending it again takes the offsets after the row");
  }

  @Test
  void aUniqueViolationOfTheStreamsVersion_isRetryable() {
    SQLException e = insertFailure(2, 1);

    assertThat(PostgresAppendFailures.constraintOf(e)).isEqualTo("event_stream_stream_version_key");
    assertThat(CLASSIFIER.isRetryableConflict(e)).isTrue();
    assertThat(CLASSIFIER.isGlobalOffsetCollision(e)).isFalse();
  }

  @Test
  void aUniqueViolationOfTheGlobalOffset_isADesyncAndNotRetryable() {
    SQLException e = insertFailure(1, 2);

    assertThat(PostgresAppendFailures.constraintOf(e)).isEqualTo("event_stream_pkey");
    assertThat(CLASSIFIER.isGlobalOffsetCollision(e)).isTrue();
    assertThat(CLASSIFIER.isRetryableConflict(e)).isFalse();
  }

  /** What a {@code REINDEX INDEX CONCURRENTLY} leaves behind keeps refusing rows. */
  @ParameterizedTest
  @ValueSource(strings = {"_ccold", "_ccnew", "_ccold1", "_ccnew12"})
  void anIndexThatIsReplaced_isItsKey(String suffix) throws SQLException {
    renameIndexes("", suffix);
    try {
      SQLException version = insertFailure(2, 1);
      SQLException offset = insertFailure(1, 2);

      assertThat(PostgresAppendFailures.constraintOf(offset))
          .isEqualTo("event_stream_pkey" + suffix);
      assertThat(CLASSIFIER.isGlobalOffsetCollision(offset)).isTrue();
      assertThat(CLASSIFIER.isRetryableConflict(offset)).isFalse();
      assertThat(PostgresAppendFailures.constraintOf(version))
          .isEqualTo("event_stream_stream_version_key" + suffix);
      assertThat(CLASSIFIER.isRetryableConflict(version)).isTrue();
      assertThat(CLASSIFIER.isGlobalOffsetCollision(version)).isFalse();
    } finally {
      renameIndexes(suffix, "");
    }
  }

  private static void renameIndexes(String from, String to) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var st = conn.createStatement()) {
      for (String key : List.of("event_stream_pkey", "event_stream_stream_version_key")) {
        st.execute("ALTER INDEX " + key + from + " RENAME TO " + key + to);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "event_stream_pkey_cc",
        "event_stream_pkey_ccolder",
        "event_stream_pkey_ccold_x",
        "event_stream_pkey2",
        "xevent_stream_pkey",
        "event_stream_stream_version_key_backup"
      })
  void aNameThatOnlyLooksLikeAKey_isNeither(String constraint) {
    assertPlain(new SQLException("violates unique constraint \"" + constraint + "\"", "23505"));
  }

  @Test
  void aUniqueViolationOfAnotherNamedConstraint_isNeither() throws SQLException {
    SQLException e = auditFailure();

    assertThat(PostgresAppendFailures.constraintOf(e)).isEqualTo("event_audit_log_event_id_key");
    assertPlain(e);
  }

  /** The stream's id is in the DETAIL, never taken for the constraint. */
  @Test
  void aStreamNamedLikeTheGlobalOffsetKey_isAVersionConflict() throws SQLException {
    insert(5, "event_stream_pkey", 1);
    SQLException e =
        catchThrowableOfType(SQLException.class, () -> insert(6, "event_stream_pkey", 1));

    assertThat(CLASSIFIER.isGlobalOffsetCollision(e)).isFalse();
    assertThat(CLASSIFIER.isRetryableConflict(e)).isTrue();
  }

  @Test
  void aUniqueViolationWhoseConstraintCannotBeRead_isRetryable() {
    SQLException e = new SQLException("doppelter Schluesselwert", "23505");

    assertThat(PostgresAppendFailures.constraintOf(e)).isNull();
    assertThat(CLASSIFIER.isRetryableConflict(e)).isTrue();
    assertThat(CLASSIFIER.isGlobalOffsetCollision(e)).isFalse();
  }

  /** A driver exception that a proxy replaced: the name is read from the message. */
  @Test
  void theConstraintOfAWrappedFailure_isReadFromItsMessage() {
    SQLException audit =
        new SQLException(
            "ERROR: duplicate key value violates unique constraint"
                + " \"event_audit_log_event_id_key\"",
            "23505");
    SQLException desync =
        new SQLException("doppelter Schluessel \u00bbevent_stream_pkey\u00ab", "23505");

    assertPlain(audit);
    assertThat(CLASSIFIER.isGlobalOffsetCollision(desync)).isTrue();
    assertThat(CLASSIFIER.isRetryableConflict(desync)).isFalse();
  }

  @Test
  void theConstraintOfABatch_isTheOneOfItsServerError() throws SQLException {
    SQLException server = insertFailure(1, 2);
    var batch =
        new java.sql.BatchUpdateException(
            "Batch entry 0 was aborted", "23505", new int[] {java.sql.Statement.EXECUTE_FAILED});
    batch.setNextException(server);

    assertThat(PostgresAppendFailures.constraintOf(batch)).isEqualTo("event_stream_pkey");
  }

  @Test
  void anotherSqlState_hasNoConstraint() {
    assertThat(
            PostgresAppendFailures.constraintOf(
                new SQLException("unique constraint \"event_stream_pkey\"", "42P01")))
        .isNull();
  }

  @Test
  void theFlightsVersionConflict_isRetryable() {
    assertThat(CLASSIFIER.isRetryableConflict(new SQLException("version conflict", "SR409")))
        .isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"55P03", "57014", "25P04", "57P01", "08006", "SR414"})
  void aBoundOrALostSession_isPlain(String state) {
    assertPlain(new SQLException("failed", state));
  }

  /** What pgjdbc throws when the server ends the session in the middle of an append. */
  @Test
  void aFatalFollowedByAConnectionFailure_isPlain() {
    SQLException fatal = new SQLException("terminating connection", "25P04");
    fatal.setNextException(new SQLException("An I/O error occurred", "08006"));

    assertPlain(fatal);
  }

  @Test
  void theRefusalOfTheHeadCheck_namesTheHead() throws SQLException {
    SQLException e = raised("SELECT streamrune_raise('SR409', 'version conflict', '3')");

    assertThat(PostgresAppendFailures.refusal(e, STREAM, new Version(1)))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage(
            "Version conflict on stream 'account:a-1': expected version 1 but actual head is 3");
  }

  /** No DETAIL to read: the conflict is left to the mapping without the head. */
  @Test
  void theRefusalOfTheHeadCheckWithoutItsHead_isLeftToTheSharedMapping() {
    SQLException e = new SQLException("version conflict", "SR409");

    assertThat(PostgresAppendFailures.refusal(e, STREAM, new Version(1))).isNull();
    assertThat(EventAppendSupport.appendConflict(e, CLASSIFIER, "account:a-1", new Version(1)))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'account:a-1' at expected version 1");
  }

  @Test
  void theRefusalOfAMissingLaneRow_namesTheTable_andKeepsTheServersError() throws SQLException {
    SQLException e = raised("SELECT streamrune_raise('SR414', 'x', NULL)");

    assertThat(PostgresAppendFailures.refusal(e, STREAM, new Version(1)))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage(
            "global_offset_lock row missing — insert it again: INSERT INTO global_offset_lock (id)"
                + " VALUES (1)")
        .hasCause(e);
  }

  @Test
  void theRefusalOfAMisusedLaneFunction_keepsTheServersError() throws SQLException {
    SQLException e = raised("SELECT streamrune_take_offsets(0)");

    assertThat(e.getSQLState()).isEqualTo("SR415");
    assertThat(PostgresAppendFailures.refusal(e, STREAM, new Version(1)))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage(
            "streamrune_take_offsets was called against its preconditions (a count of at least 1,"
                + " READ COMMITTED)")
        .hasCause(e);
  }

  @Test
  void anotherFailure_isNoRefusal() {
    assertThat(PostgresAppendFailures.refusal(insertFailure(2, 1), STREAM, new Version(1)))
        .isNull();
  }

  private static void assertPlain(SQLException e) {
    assertThat(CLASSIFIER.isRetryableConflict(e)).isFalse();
    assertThat(CLASSIFIER.isGlobalOffsetCollision(e)).isFalse();
    assertThat(EventAppendSupport.appendConflict(e, CLASSIFIER, "account:a-1", Version.initial()))
        .as("the store wraps it as its plain append failure")
        .isNull();
  }

  private static SQLException raised(String sql) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var st = conn.createStatement()) {
      return catchThrowableOfType(SQLException.class, () -> st.execute(sql));
    }
  }

  private static SQLException auditFailure() throws SQLException {
    String insert =
        "INSERT INTO event_audit_log (event_id, event_type, aggregate_type, aggregate_id, version,"
            + " command_id, correlation_id, occurred_at)"
            + " VALUES ('e', 'Opened', 'account', 'a-1', 1, 'c', 'c', NOW())";
    try (Connection conn = dataSource.getConnection();
        var st = conn.createStatement()) {
      st.execute("DELETE FROM event_audit_log");
      st.execute(insert);
      return catchThrowableOfType(SQLException.class, () -> st.execute(insert));
    }
  }

  private static void insert(long globalOffset, long version) throws SQLException {
    insert(globalOffset, "a-1", version);
  }

  private static void insert(long globalOffset, String id, long version) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var ps = conn.prepareStatement(INSERT)) {
      ps.setLong(1, globalOffset);
      ps.setString(2, id);
      ps.setLong(3, version);
      ps.executeUpdate();
    }
  }

  private static SQLException insertFailure(long globalOffset, long version) {
    return catchThrowableOfType(SQLException.class, () -> insert(globalOffset, version));
  }
}
