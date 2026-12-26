package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link PostgresEventStore#isRetryableConflict(SQLException)} — the conflict
 * classifier that decides whether a caught SQLException is a retryable optimistic conflict (mapped
 * to {@code OptimisticLockException}) or a hard failure (dead-lettering {@code
 * EventStoreException}).
 *
 * <p>These lock the contract: a MULTI-event batch conflict surfaces as a {@link
 * BatchUpdateException} whose {@code 23505} PSQLException is linked via {@code getNextException()}
 * (not the top-level SQLState), and a {@code 40001} serialization_failure must also be treated as
 * retryable.
 */
class PostgresEventStoreConflictClassificationTest {

  @Test
  void topLevelUniqueViolationIsRetryable() {
    assertTrue(PostgresEventStore.isRetryableConflict(new SQLException("dup", "23505")));
  }

  @Test
  void topLevelSerializationFailureIsRetryable() {
    assertTrue(PostgresEventStore.isRetryableConflict(new SQLException("serialize", "40001")));
  }

  @Test
  void batchUpdateException_withNextExceptionUniqueViolation_isRetryable() {
    // Models pgjdbc: executeBatch() fails and links the failing sub-statement's 23505 PSQLException
    // via getNextException(); the BatchUpdateException's own SQLState may be null.
    BatchUpdateException batch =
        new BatchUpdateException("batch failed", null, new int[] {Statement.EXECUTE_FAILED});
    batch.setNextException(new SQLException("duplicate key value", "23505"));
    assertTrue(PostgresEventStore.isRetryableConflict(batch));
  }

  @Test
  void batchUpdateException_withNextExceptionSerializationFailure_isRetryable() {
    BatchUpdateException batch =
        new BatchUpdateException("batch failed", null, new int[] {Statement.EXECUTE_FAILED});
    batch.setNextException(new SQLException("could not serialize access", "40001"));
    assertTrue(PostgresEventStore.isRetryableConflict(batch));
  }

  @Test
  void nestedCauseUniqueViolationIsRetryable() {
    SQLException cause = new SQLException("dup", "23505");
    SQLException wrapper = new SQLException("wrapping");
    wrapper.initCause(cause);
    assertTrue(PostgresEventStore.isRetryableConflict(wrapper));
  }

  @Test
  void unrelatedSqlStateIsNotRetryable() {
    // 42P01 = undefined_table — a genuine failure that must dead-letter, not retry forever.
    assertFalse(PostgresEventStore.isRetryableConflict(new SQLException("no such table", "42P01")));
  }

  @Test
  void nullSqlStateIsNotRetryable() {
    assertFalse(PostgresEventStore.isRetryableConflict(new SQLException("no state")));
  }

  /** The flight's head check. */
  @Test
  void aRefusedHeadIsRetryable() {
    assertTrue(PostgresEventStore.isRetryableConflict(new SQLException("version", "SR409")));
  }

  @Test
  void aUniqueViolationOfTheStreamVersionKeyIsRetryable() {
    assertTrue(
        PostgresEventStore.isRetryableConflict(
            violation("event_stream_stream_version_key", "23505")));
  }

  /** The stored row is another one than the stream's next version: no reload resolves it. */
  @Test
  void aUniqueViolationOfAnotherKeyIsNotRetryable() {
    assertFalse(
        PostgresEventStore.isRetryableConflict(violation("event_audit_log_event_id_key", "23505")));
    assertFalse(PostgresEventStore.isRetryableConflict(violation("event_stream_pkey", "23505")));
  }

  /** The append may be committed, or its locks were not granted in time: not a conflict. */
  @Test
  void anUnknownOutcomeAndAnEndedStatementAreNotRetryable() {
    for (String state : List.of("08003", "08006", "25P04", "57P01", "57014", "55P03", "SR414")) {
      assertFalse(PostgresEventStore.isRetryableConflict(new SQLException("ended", state)), state);
    }
  }

  private static SQLException violation(String constraint, String state) {
    return new SQLException(
        "ERROR: duplicate key value violates unique constraint \"" + constraint + "\"", state);
  }

  /** PostgreSQL rolled the append back to end a deadlock: alike with and without group commit. */
  @Test
  void aDeadlockIsRetryable() {
    assertTrue(PostgresEventStore.isRetryableConflict(new SQLException("deadlock", "40P01")));
    var batch = new BatchUpdateException("batch", null, new int[] {Statement.EXECUTE_FAILED});
    batch.setNextException(new SQLException("deadlock detected", "40P01"));
    assertTrue(PostgresEventStore.isRetryableConflict(batch));
  }
}
