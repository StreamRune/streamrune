package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.audit.EventAuditStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;

/**
 * What every {@link EventAuditStore} must honour, taken from the interface's Javadoc: an entry is
 * identified by its {@code eventId}, so persisting one that exists fails (never a silent
 * duplicate); {@code saveAll} is atomic (a failed batch leaves nothing behind) and an empty list is
 * a no-op; null arguments fail with {@link NullPointerException}. The store is write-only, so
 * "persisted" is observed through the store's own duplicate rule: an eventId that was persisted
 * fails to save again, one that was not saves. What the entries read back as is pinned by {@link
 * EventAuditQueryContract}. Run by {@code InMemoryEventAuditStoreContractTest}, {@code
 * PostgresAuditContractsTest} and {@code SqliteAuditContractsTest}.
 */
public abstract class EventAuditStoreContract {

  private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123Z");

  /** Creates the contract suite. A subclass supplies the store under test. */
  public EventAuditStoreContract() {}

  /**
   * A fresh, empty store.
   *
   * @return a store over empty storage
   */
  protected abstract EventAuditStore newStore();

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
  protected EventAuditStore storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  private EventAuditStore store;

  @BeforeEach
  void freshStore() {
    store = newStore();
  }

  private static EventAuditEntry entry(String eventId) {
    return new EventAuditEntry(
        EventId.of(eventId),
        EventType.of("OrderPlaced"),
        StreamId.of(AggregateType.of("order"), AggregateId.of("order-1")),
        new Version(1),
        CommandId.of("cmd-1"),
        CorrelationId.of("corr-1"),
        CausationId.of("cause-1"),
        UserId.of("user-1"),
        T0);
  }

  private static EventAuditEntry rootEntry(String eventId) {
    return new EventAuditEntry(
        EventId.of(eventId),
        EventType.of("OrderPlaced"),
        StreamId.of(AggregateType.of("order"), AggregateId.of("order-1")),
        new Version(1),
        CommandId.of("cmd-1"),
        CorrelationId.of("corr-1"),
        null,
        null,
        T0);
  }

  /** True when an entry with this eventId is persisted: saving it again fails. */
  private boolean persisted(String eventId) {
    try {
      store.save(entry(eventId));
      return false;
    } catch (EventStoreException _) {
      return true;
    }
  }

  // ---------------------------------------------------------------- save

  @Test
  void savePersistsAnEntry() {
    store.save(entry("e-1"));

    assertTrue(persisted("e-1"));
  }

  @Test
  void saveAcceptsARootEntryWithoutCausationOrUser() {
    assertDoesNotThrow(() -> store.save(rootEntry("e-1")));
    assertTrue(persisted("e-1"));
  }

  @Test
  void savingAnExistingEventIdFailsAndIsNeverASilentDuplicate() {
    store.save(entry("e-1"));

    assertThrows(EventStoreException.class, () -> store.save(entry("e-1")));
    assertThrows(EventStoreException.class, () -> store.saveAll(List.of(entry("e-1"))));
  }

  @Test
  void aNullEntryIsRefusedWithANullPointerException() {
    assertThrows(NullPointerException.class, () -> store.save(null));
  }

  /** Two writers racing the same eventId: exactly one persists it, the other gets the error. */
  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void twoConcurrentSavesOfOneEventIdPersistOneAndFailTheOther() throws Exception {
    for (int round = 0; round < 20; round++) {
      String id = "race-" + round;
      CyclicBarrier start = new CyclicBarrier(2);
      ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
      List<Thread> threads = new ArrayList<>();
      for (int writer = 0; writer < 2; writer++) {
        threads.add(
            Thread.ofVirtual()
                .start(
                    () -> {
                      try {
                        start.await();
                        store.save(entry(id));
                      } catch (Throwable t) {
                        failures.add(t);
                      }
                    }));
      }
      for (Thread thread : threads) {
        thread.join();
      }
      assertEquals(1, failures.size(), "round " + round + ": " + failures);
      assertTrue(failures.peek() instanceof EventStoreException, () -> "" + failures.peek());
      assertTrue(persisted(id), id);
    }
  }

  // ---------------------------------------------------------------- saveAll

  @Test
  void saveAllPersistsEveryEntryOfTheBatch() {
    store.saveAll(List.of(entry("e-1"), rootEntry("e-2"), entry("e-3")));

    assertTrue(persisted("e-1"));
    assertTrue(persisted("e-2"));
    assertTrue(persisted("e-3"));
  }

  @Test
  void anEmptyBatchIsANoOp() {
    assertDoesNotThrow(() -> store.saveAll(List.of()));
  }

  /** A null element is refused up front: no other entry of the batch is persisted. */
  @Test
  void aBatchContainingNullIsRefusedWithANullPointerExceptionAndPersistsNothing() {
    assertThrows(
        NullPointerException.class,
        () -> store.saveAll(Arrays.asList(entry("a"), null, entry("b"))));

    assertFalse(persisted("a"));
    assertFalse(persisted("b"));
  }

  @Test
  void aNullBatchIsRefusedWithANullPointerException() {
    assertThrows(NullPointerException.class, () -> store.saveAll(null));
  }

  /** A failed batch leaves no partial batch behind, whichever position the duplicate holds. */
  @Test
  void aBatchWithAnExistingEventIdFailsAndPersistsNoneOfItsEntries() {
    store.save(entry("existing"));

    assertThrows(
        EventStoreException.class,
        () -> store.saveAll(List.of(entry("first"), entry("existing"), entry("last"))));
    assertThrows(
        EventStoreException.class, () -> store.saveAll(List.of(entry("existing"), entry("after"))));

    assertFalse(persisted("first"));
    assertFalse(persisted("last"));
    assertFalse(persisted("after"));
  }

  /**
   * A batch refused for a duplicate eventId is an {@link EventStoreException} and takes nothing
   * from the batches saved before it: every entry of the earlier batch is still persisted.
   */
  @Test
  void aDuplicateEventIdAppendFailsWithAnEventStoreExceptionAndLeavesTheEarlierBatchIntact() {
    store.saveAll(List.of(entry("early-1"), entry("early-2"), entry("early-3")));

    assertThrows(
        EventStoreException.class,
        () -> store.saveAll(List.of(entry("late-1"), entry("early-2"), entry("late-2"))));

    assertTrue(persisted("early-1"));
    assertTrue(persisted("early-2"));
    assertTrue(persisted("early-3"));
    assertFalse(persisted("late-1"));
    assertFalse(persisted("late-2"));
  }

  @Test
  void aBatchRepeatingAnEventIdWithinItselfFailsAndPersistsNoneOfItsEntries() {
    assertThrows(
        EventStoreException.class,
        () -> store.saveAll(List.of(entry("a"), entry("b"), entry("a"))));

    assertFalse(persisted("a"));
    assertFalse(persisted("b"));
  }

  /**
   * Two batches sharing one eventId: exactly one batch persists, whole, and the other persists
   * nothing.
   */
  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void twoConcurrentBatchesSharingAnEventIdPersistExactlyOneWholeBatch() throws Exception {
    for (int r = 0; r < 20; r++) {
      int round = r;
      String shared = "shared-" + round;
      CyclicBarrier start = new CyclicBarrier(2);
      boolean[] succeeded = new boolean[2];
      ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
      List<Thread> threads = new ArrayList<>();
      for (int writer = 0; writer < 2; writer++) {
        int w = writer;
        threads.add(
            Thread.ofVirtual()
                .start(
                    () -> {
                      try {
                        start.await();
                        store.saveAll(
                            List.of(
                                entry(shared),
                                entry("own-" + round + "-" + w + "-a"),
                                entry("own-" + round + "-" + w + "-b")));
                        succeeded[w] = true;
                      } catch (Throwable t) {
                        failures.add(t);
                      }
                    }));
      }
      for (Thread thread : threads) {
        thread.join();
      }
      int winner = succeeded[0] ? 0 : 1;
      int loser = 1 - winner;
      assertTrue(succeeded[winner] ^ succeeded[loser], "round " + round + ": exactly one wins");
      assertEquals(1, failures.size(), "round " + round + ": " + failures);
      assertTrue(failures.peek() instanceof EventStoreException, () -> "" + failures.peek());
      assertTrue(persisted(shared), shared);
      assertTrue(persisted("own-" + round + "-" + winner + "-a"));
      assertTrue(persisted("own-" + round + "-" + winner + "-b"));
      assertFalse(persisted("own-" + round + "-" + loser + "-a"));
      assertFalse(persisted("own-" + round + "-" + loser + "-b"));
    }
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
    EventAuditStore failing = storeWithFailingStorage(kind);
    assertStoreFailure(kind, "save", () -> failing.save(entry("outage-1")));
    assertStoreFailure(
        kind, "saveAll", () -> failing.saveAll(List.of(entry("outage-2"), entry("outage-3"))));
  }
}
