package org.streamrune.postgres;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.zip.CRC32C;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;

/**
 * The transaction-scoped advisory lock that orders a saga's forward commands against the writes
 * that take the saga out of its forward phase.
 *
 * <p>A fenced append ({@code PostgresEventStore.appendWithKey} with a saga origin) takes the
 * <em>shared</em> lock on the saga's key and then reads the saga's row; every {@code saga_state}
 * write that can stamp a compensation episode, end the saga or delete its row takes the
 * <em>exclusive</em> lock on the same key before its statement, in the same transaction ({@code
 * PostgresSagaStore}'s one fence-changing write path). Both are transaction-scoped locks: released
 * at commit or rollback, so they hold no session state and work behind a transaction-pooling
 * PgBouncer.
 *
 * <p><b>Who waits.</b> The write waits for the appends that hold the lock. The append never waits:
 * it tries the lock ({@link #TRY_LOCK_SHARED}), and when it is not granted its flight is refused
 * and sent again after a pause in which it holds nothing. The try is refused behind an exclusive
 * holder and also behind an exclusive request that waits, so a stream of forward appends cannot
 * hold a claim off. In return a saga whose exclusive lock is taken again and again without a pause
 * slows its own forward appends; a saga takes it a handful of times in its life.
 *
 * <p><b>The key.</b> The two-key form {@code (classid, objid)}: {@link #CLASS_ID} is reserved for
 * this lock, and {@code objid} is {@link #objectId(SagaType, SagaId)}, a CRC-32C of the saga type
 * and the saga id. PostgreSQL keeps the one-key ({@code bigint}) and the two-key advisory lock
 * spaces apart, so no one-key lock — the aggregate locks of {@code PgAdvisoryLocker}, the crypto
 * engine's key locks, Flyway's migration lock — can meet this one. Advisory locks are per database:
 * stores of two schemas in one database share the key space.
 *
 * <p><b>The two classes.</b> StreamRune takes two-key advisory locks of two classes and no other:
 * {@link #CLASS_ID}, the saga fence, and {@link #INBOX_CLASS_ID}, the idempotency keys. A keyed
 * {@link AppendFlight} tries the exclusive lock {@code (INBOX_CLASS_ID, objectId(key))} before it
 * claims its key and holds it to its end, so of several flights under one key only one reaches the
 * claim. The classes differ, so a key and a saga never share a lock. A flight tries both locks, the
 * key's first, and waits for neither: one that is not granted refuses it. Two keys whose hashes
 * collide refuse each other spuriously while one of them is in flight; the inbox row decides what a
 * key's answer is.
 *
 * <p><b>A collision is safe.</b> Two sagas whose keys collide (a 32-bit hash, so possible) share
 * one lock: a claim on one waits for an in-flight forward append of the other, and an append is
 * refused, and sent again, while the other's claim is written. That is a spurious wait of one
 * transaction, never a wrong answer: the fence's verdict comes from the saga's own row, read after
 * the lock is granted, and the lock is held by short transactions only (an append, one row write),
 * none of which waits for another saga lock while it holds one.
 *
 * <p>The hashes are part of the protocol between the event store and the saga store, and between
 * two event stores, also across two versions of an application during a rolling deployment; they
 * must not change.
 */
final class SagaFenceLock {

  /** The first key of every saga fence lock ("SRGF"); no other two-key advisory lock uses it. */
  static final int CLASS_ID = 0x53524746;

  /** The first key of every idempotency key's lock ("SRIK"); see the class javadoc. */
  static final int INBOX_CLASS_ID = 0x5352494B;

  /**
   * The expression that tries the shared fence lock for the transaction; its parameter is {@link
   * #objectId(SagaType, SagaId)}. It is false behind an exclusive holder and behind an exclusive
   * request that waits: it does not jump the queue.
   */
  static final String TRY_LOCK_SHARED = tryLockShared("?");

  /**
   * The expression that tries an idempotency key's lock for the transaction; its parameter is
   * {@link #objectId(IdempotencyKey)}.
   */
  static final String TRY_LOCK_KEY = tryLockKey("?");

  /** The isolation pin; the first statement of a fence-changing write's transaction. */
  private static final String PIN_READ_COMMITTED = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";

  /** The exclusive lock; the two keys are {@code int}s, written as literals. */
  private static final String LOCK_EXCLUSIVE = "SELECT pg_advisory_xact_lock(%d, %d)";

  private SagaFenceLock() {}

  /**
   * {@link #TRY_LOCK_SHARED} with {@code objectId} for its parameter: a parameter or a column that
   * holds {@link #objectId(SagaType, SagaId)}.
   */
  static String tryLockShared(String objectId) {
    return "pg_try_advisory_xact_lock_shared(" + CLASS_ID + ", " + objectId + ")";
  }

  /**
   * {@link #TRY_LOCK_KEY} with {@code objectId} for its parameter: a parameter or a column that
   * holds {@link #objectId(IdempotencyKey)}.
   */
  static String tryLockKey(String objectId) {
    return "pg_try_advisory_xact_lock(" + INBOX_CLASS_ID + ", " + objectId + ")";
  }

  /** The second key of the saga's fence lock: CRC-32C of the type, a line feed, and the id. */
  static int objectId(SagaType sagaType, SagaId sagaId) {
    return crc32c(sagaType.value() + "\n" + sagaId.value());
  }

  /** The second key of the idempotency key's lock: CRC-32C of the key. */
  static int objectId(IdempotencyKey key) {
    return crc32c(key.value());
  }

  private static int crc32c(String text) {
    CRC32C crc = new CRC32C();
    crc.update(text.getBytes(StandardCharsets.UTF_8));
    return (int) crc.getValue();
  }

  /**
   * Pins {@code conn}'s open transaction to READ COMMITTED, bounds how long it may sit idle, and
   * takes the exclusive lock in it, in one round trip; waits for every holder, for at most {@code
   * bound} (the statement's JDBC query timeout: a wait that outlasts it is cancelled with SQLState
   * {@code 57014}). The idle bound is {@code SET LOCAL idle_in_transaction_session_timeout}, the
   * same number of milliseconds: a client that goes silent between this statement and its commit —
   * holding the exclusive lock and, after its write, the row — has its session ended by the server
   * (SQLState {@code 25P03}), which releases both. Must be the first statement of the transaction
   * ({@code SET TRANSACTION} is refused after a query), so that the statements after it read the
   * rows as they are once the lock is granted. The pin and the idle bound end with the transaction;
   * a disabled {@code bound} sets neither bound.
   */
  static void lockExclusive(
      Connection conn, SagaType sagaType, SagaId sagaId, StatementTimeout bound)
      throws SQLException {
    try (Statement st = conn.createStatement()) {
      bound.applyTo(st);
      String lock =
          String.format(Locale.ROOT, LOCK_EXCLUSIVE, CLASS_ID, objectId(sagaType, sagaId));
      st.execute(
          bound.enabled()
              ? PIN_READ_COMMITTED + "; " + bound.idleInTransactionSql() + "; " + lock
              : PIN_READ_COMMITTED + "; " + lock);
    }
  }
}
