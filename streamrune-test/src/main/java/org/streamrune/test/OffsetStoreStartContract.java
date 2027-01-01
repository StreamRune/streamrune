package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * What an {@link OffsetStore} that records where a projection begins promises about {@link
 * OffsetStore#beginAt}, {@link OffsetStore#startOffset} and {@link OffsetStore#discard}. Extend it
 * and implement {@link #newStore()} beside {@link OffsetStoreContract}, which every store honours.
 * A store that leaves the three methods to their defaults records no start and does not run this
 * suite.
 *
 * <p>The promises, as the {@link OffsetStore} javadoc states them:
 *
 * <ol>
 *   <li>The first {@link OffsetStore#beginAt} of a name that has never begun returns {@code true}
 *       and records its offset as the start and as the checkpoint, also when the name has a
 *       checkpoint at offset {@code 0} without a start.
 *   <li>A name that has begun keeps its start and its checkpoint, and {@code beginAt} returns
 *       {@code false}: a recorded start stands, a recorded start of {@code 0} included, and so does
 *       a checkpoint above {@code 0} without a start.
 *   <li>Of several concurrent calls for one name exactly one returns {@code true}, and its offset
 *       is the one recorded.
 *   <li>{@link OffsetStore#startOffset} reports the recorded start, and nothing while none is
 *       recorded. A save moves the checkpoint and leaves the start.
 *   <li>{@link OffsetStore#reset} records {@code 0} as the start.
 *   <li>{@link OffsetStore#discard} leaves a name that has never begun, and no other name.
 * </ol>
 */
public abstract class OffsetStoreStartContract {

  /** Creates the contract suite. A subclass supplies the store under test. */
  public OffsetStoreStartContract() {}

  /**
   * A fresh, empty store for each test.
   *
   * @return a store over empty storage
   */
  protected abstract OffsetStore newStore();

  /**
   * Whether the suite can build a store whose storage fails, with {@link
   * #storeWithFailingStorage(StorageFailure)}; {@code false} by default, as in {@link
   * OffsetStoreContract#supportsStorageOutage()}.
   *
   * @return whether {@link #storeWithFailingStorage(StorageFailure)} is implemented
   */
  protected boolean supportsStorageOutage() {
    return false;
  }

  /**
   * A store of its own whose every request for a connection fails as {@code kind} says, as in
   * {@link OffsetStoreContract#storeWithFailingStorage(StorageFailure)}. Called only when {@link
   * #supportsStorageOutage()}.
   *
   * @param kind how the storage fails
   * @return a store whose storage fails
   */
  protected OffsetStore storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  /** The name of the first projection of the cases. */
  protected static final ProjectionName ORDERS = ProjectionName.of("contract-orders");

  /** The name of the second projection of the cases. */
  protected static final ProjectionName CUSTOMERS = ProjectionName.of("contract-customers");

  /** The store under test. */
  protected OffsetStore store;

  @BeforeEach
  void freshStore() {
    store = newStore();
  }

  /** A name that has never begun has no start offset. */
  @Test
  public void aNameThatHasNeverBegunBeginsAtTheGivenOffset() {
    assertEquals(Optional.empty(), store.startOffset(ORDERS));

    assertTrue(store.beginAt(ORDERS, GlobalOffset.of(42)));

    assertBegan(42, 42);
  }

  /** A checkpoint at zero without a start has not begun. */
  @Test
  public void aCheckpointAtZeroWithoutAStartHasNotBegun() {
    store.saveOffset(ORDERS, GlobalOffset.initial());
    assertEquals(Optional.empty(), store.startOffset(ORDERS));

    assertTrue(store.beginAt(ORDERS, GlobalOffset.of(42)));

    assertBegan(42, 42);
  }

  /** A checkpoint with progress has begun, and has no recorded start. */
  @Test
  public void aCheckpointWithProgressHasBegun_andHasNoRecordedStart() {
    store.saveOffset(ORDERS, GlobalOffset.of(5));

    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(42)));

    assertEquals(GlobalOffset.of(5), store.getLastOffset(ORDERS));
    assertEquals(Optional.empty(), store.startOffset(ORDERS));
  }

  /** The first start of a name stands. */
  @Test
  public void theFirstStartStands() {
    assertTrue(store.beginAt(ORDERS, GlobalOffset.of(42)));

    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(50)));
    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(7)));
    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(42)), "the same offset again");

    assertBegan(42, 42);
  }

  /**
   * A projection that began on an empty store and was down while events were appended reads them
   * all: its start is recorded, so it does not begin a second time at a later head.
   */
  @Test
  public void aStartOnAnEmptyStoreStands_whenEventsArriveBeforeTheFirstSave() {
    assertTrue(store.beginAt(ORDERS, GlobalOffset.initial()));
    assertBegan(0, 0);

    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(10)));

    assertBegan(0, 0);
  }

  /** A save moves the checkpoint and leaves the start alone. */
  @Test
  public void aSaveMovesTheCheckpointAndLeavesTheStart() {
    store.beginAt(ORDERS, GlobalOffset.of(42));

    store.saveOffset(ORDERS, GlobalOffset.of(43));

    assertBegan(42, 43);
    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(60)));
    assertBegan(42, 43);
  }

  /** A reset records the first event as the start. */
  @Test
  public void resetRecordsTheFirstEventAsTheStart() {
    store.beginAt(ORDERS, GlobalOffset.of(42));
    store.saveOffset(ORDERS, GlobalOffset.of(43));

    store.reset(ORDERS);

    assertBegan(0, 0);
    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(43)), "the replay is not skipped");
    assertBegan(0, 0);
  }

  /** A reset of an unknown name records the first event as the start. */
  @Test
  public void resetOfAnUnknownNameRecordsTheFirstEventAsTheStart() {
    store.reset(ORDERS);

    assertBegan(0, 0);
    assertFalse(store.beginAt(ORDERS, GlobalOffset.of(42)));
  }

  /** A discarded name has never begun. */
  @Test
  public void aDiscardedNameHasNeverBegun() {
    store.beginAt(ORDERS, GlobalOffset.of(42));
    store.saveOffset(ORDERS, GlobalOffset.of(43));

    store.discard(ORDERS);

    assertEquals(GlobalOffset.initial(), store.getLastOffset(ORDERS));
    assertEquals(Optional.empty(), store.startOffset(ORDERS));
    assertTrue(store.beginAt(ORDERS, GlobalOffset.of(7)), "below the discarded checkpoint");
    assertBegan(7, 7);
  }

  /** A discard of an unknown name changes nothing. */
  @Test
  public void discardOfAnUnknownNameChangesNothing() {
    store.discard(ORDERS);

    assertEquals(GlobalOffset.initial(), store.getLastOffset(ORDERS));
    assertEquals(Optional.empty(), store.startOffset(ORDERS));
  }

  /** Starts are kept per name. */
  @Test
  public void startsAreKeptPerName() {
    store.beginAt(ORDERS, GlobalOffset.of(42));
    assertEquals(Optional.empty(), store.startOffset(CUSTOMERS));
    assertTrue(store.beginAt(CUSTOMERS, GlobalOffset.of(9)));

    store.discard(CUSTOMERS);

    assertBegan(42, 42);
    assertEquals(Optional.empty(), store.startOffset(CUSTOMERS));
  }

  /**
   * Several instances begin one name at the same moment, each at the head it read: one start is
   * recorded, the caller that recorded it knows, and every other one reads the same checkpoint.
   *
   * @throws Exception if a thread or a start fails
   */
  @Test
  public void ofConcurrentStartsExactlyOneIsRecorded() throws Exception {
    int instances = 8;
    int rounds = 10;
    ExecutorService pool = Executors.newFixedThreadPool(instances);
    try {
      for (int round = 0; round < rounds; round++) {
        ProjectionName name = ProjectionName.of("contract-race-" + round);
        var together = new CyclicBarrier(instances);
        List<Future<Boolean>> calls = new ArrayList<>();
        for (int i = 0; i < instances; i++) {
          GlobalOffset head = GlobalOffset.of(100L + i);
          calls.add(
              pool.submit(
                  () -> {
                    together.await(60, TimeUnit.SECONDS);
                    return store.beginAt(name, head);
                  }));
        }
        List<GlobalOffset> recorded = new ArrayList<>();
        for (int i = 0; i < instances; i++) {
          if (calls.get(i).get(60, TimeUnit.SECONDS)) {
            recorded.add(GlobalOffset.of(100L + i));
          }
        }
        assertEquals(1, recorded.size(), () -> "starts reported as recorded: " + recorded);
        assertEquals(Optional.of(recorded.getFirst()), store.startOffset(name));
        assertEquals(recorded.getFirst(), store.getLastOffset(name));
      }
    } finally {
      WorkerPools.stop(pool);
    }
  }

  /** During a storage outage that throws an {@link java.sql.SQLException}, every call fails. */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheStorageThrowsAnSqlException() {
    assertStorageOutage(StorageFailure.CHECKED);
  }

  /** During a storage outage whose data source throws an unchecked exception, every call fails. */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheDataSourceThrowsUnchecked() {
    assertStorageOutage(StorageFailure.UNCHECKED);
  }

  private void assertStorageOutage(StorageFailure kind) {
    assumeTrue(supportsStorageOutage(), "the suite cannot fail the storage of the store");
    OffsetStore failing = storeWithFailingStorage(kind);
    assertStoreFailure(kind, "beginAt", () -> failing.beginAt(ORDERS, GlobalOffset.of(1)));
    assertStoreFailure(kind, "startOffset", () -> failing.startOffset(ORDERS));
    assertStoreFailure(kind, "discard", () -> failing.discard(ORDERS));
  }

  private void assertBegan(long start, long checkpoint) {
    assertEquals(Optional.of(GlobalOffset.of(start)), store.startOffset(ORDERS), "the start");
    assertEquals(GlobalOffset.of(checkpoint), store.getLastOffset(ORDERS), "the checkpoint");
  }
}
