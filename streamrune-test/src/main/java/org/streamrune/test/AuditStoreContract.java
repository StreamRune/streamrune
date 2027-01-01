package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.audit.AuditStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.UserId;

/**
 * What every {@link AuditStore} must accept, taken from the interface's Javadoc. The store is a
 * write-only sink, so this suite pins what {@code save} takes without error: an entry of every
 * outcome, a query-origin entry, an anonymous one, a subject entry, a repeated {@code commandId} (a
 * retry adds an entry), and that a {@code null} entry fails with {@link NullPointerException}. What
 * {@code save} stored, and how it reads back, is pinned by {@link CommandAuditQueryContract}. There
 * is no in-memory command audit store: run by {@code PostgresAuditContractsTest} and {@code
 * SqliteAuditContractsTest}.
 */
public abstract class AuditStoreContract {

  private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123Z");

  /** Creates the contract suite. A subclass supplies the store under test. */
  public AuditStoreContract() {}

  /**
   * A fresh, empty store.
   *
   * @return a store over empty storage
   */
  protected abstract AuditStore newStore();

  /**
   * Whether the suite can build a store whose storage fails, with {@link
   * #storeWithFailingStorage(StorageFailure)}; {@code false} by default, since failing the storage
   * takes a hook into it that only the store's own test can give. For a store that returns {@code
   * true} the outage cases check that a call during a storage outage throws the store's exception
   * with an {@link java.sql.SQLException} in its cause chain, whether the storage failed with one
   * or with an unchecked exception (see {@link org.streamrune.core.EventStoreException}).
   *
   * @return whether {@link #storeWithFailingStorage(StorageFailure)} is implemented
   */
  protected boolean supportsStorageOutage() {
    return false;
  }

  /**
   * A store of its own whose every request for a connection fails as {@code kind} says. It never
   * shares a data source, a pool or a handle with the store under test, which the other cases go on
   * using. Called only when {@link #supportsStorageOutage()}.
   *
   * @param kind how the storage fails
   * @return a store whose storage fails
   */
  protected AuditStore storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  private AuditStore store;

  @BeforeEach
  void freshStore() {
    store = newStore();
  }

  private static AuditEntry command(String id, AuditOutcome outcome, int events, String error) {
    return new AuditEntry(
        CommandId.of(id),
        "PlaceOrder",
        AggregateType.of("order"),
        AggregateId.of("order-1"),
        UserId.of("user-1"),
        T0,
        outcome,
        error,
        events,
        CorrelationId.of("corr-1"));
  }

  @Test
  void acceptsASuccessEntryWithItsEventCount() {
    assertDoesNotThrow(() -> store.save(command("c-1", AuditOutcome.SUCCESS, 3, null)));
  }

  @Test
  void acceptsAFailureEntryWithItsErrorMessage() {
    assertDoesNotThrow(() -> store.save(command("c-1", AuditOutcome.FAILURE, 0, "boom")));
  }

  @Test
  void acceptsAVetoedEntryNamingTheRejectingInterceptor() {
    assertDoesNotThrow(
        () -> store.save(command("c-1", AuditOutcome.VETOED, 0, "QuotaInterceptor")));
  }

  @Test
  void acceptsAnAnonymousEntryWithoutCorrelation() {
    assertDoesNotThrow(
        () ->
            store.save(
                new AuditEntry(
                    CommandId.of("c-1"),
                    "PlaceOrder",
                    AggregateType.of("order"),
                    AggregateId.of("order-1"),
                    null,
                    T0,
                    AuditOutcome.SUCCESS,
                    null,
                    1,
                    null)));
  }

  /** A query is not a command: no command id, no aggregate. */
  @Test
  void acceptsAQueryOriginEntry() {
    assertDoesNotThrow(
        () ->
            store.save(
                new AuditEntry(
                    null,
                    "GetOrder",
                    null,
                    null,
                    UserId.of("user-1"),
                    T0,
                    AuditOutcome.SUCCESS,
                    null,
                    0,
                    CorrelationId.of("corr-1"))));
  }

  /** A GDPR entry names a subject (an id) and no aggregate type. */
  @Test
  void acceptsASubjectEntryWithAnIdAndNoAggregateType() {
    assertDoesNotThrow(
        () ->
            store.save(
                new AuditEntry(
                    CommandId.of("c-1"),
                    "ForgetSubject",
                    null,
                    AggregateId.of("subject-hash"),
                    UserId.of("dpo"),
                    T0,
                    AuditOutcome.SUCCESS,
                    null,
                    0,
                    null)));
  }

  /** The trail is append-only and a retry runs the same command again: a repeat is not an error. */
  @Test
  void acceptsTheSameCommandIdTwice() {
    store.save(command("c-1", AuditOutcome.FAILURE, 0, "first attempt"));

    assertDoesNotThrow(() -> store.save(command("c-1", AuditOutcome.SUCCESS, 1, null)));
  }

  @Test
  void aNullEntryIsRefusedWithANullPointerException() {
    assertThrows(NullPointerException.class, () -> store.save(null));
  }

  /**
   * During a storage outage that throws an {@link java.sql.SQLException}, every call throws the
   * store's exception with it in the cause chain.
   */
  @Test
  void aStorageOutageIsAStoreFailure_whenTheStorageThrowsAnSqlException() {
    assertStorageOutage(StorageFailure.CHECKED);
  }

  /**
   * During a storage outage whose data source throws an unchecked exception, every call throws the
   * store's exception with an {@link java.sql.SQLException} in the cause chain: the store converts
   * the failed borrow, so a caller reads it as a failure a retry may heal.
   */
  @Test
  void aStorageOutageIsAStoreFailure_whenTheDataSourceThrowsUnchecked() {
    assertStorageOutage(StorageFailure.UNCHECKED);
  }

  private void assertStorageOutage(StorageFailure kind) {
    assumeTrue(supportsStorageOutage(), "the suite cannot fail the storage of the store");
    AuditStore failing = storeWithFailingStorage(kind);
    assertStoreFailure(
        kind, "save", () -> failing.save(command("outage-1", AuditOutcome.SUCCESS, 1, null)));
  }
}
