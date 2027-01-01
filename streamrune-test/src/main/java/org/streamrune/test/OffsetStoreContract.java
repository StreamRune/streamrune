package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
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
 * The contract every {@link OffsetStore} must honour. Run by {@code
 * InMemoryOffsetStoreContractTest} and {@code PostgresOffsetStoreContractTest}; extend it and
 * implement {@link #newStore()} to prove a custom store.
 *
 * <p>The promises, as the {@link OffsetStore} javadoc states them:
 *
 * <ol>
 *   <li>A name that never had an offset stored reads {@link GlobalOffset#initial()}.
 *   <li>A saved offset is read back; a later, greater offset replaces it.
 *   <li>Offsets are kept per name: a save or a reset under one name never moves another.
 *   <li>{@link OffsetStore#reset} rewinds a name to {@link GlobalOffset#initial()}, also from an
 *       offset the monotonic guard would never let {@code saveOffset} move back from, and forward
 *       saves resume after it. Every store implements it: the {@code UnsupportedOperationException}
 *       of the interface's default is not a permitted answer.
 *   <li>The monotonic guard: a save that would move a name's offset backward or leave it where it
 *       is changes nothing and throws nothing, also when several threads save at once: the offset
 *       read afterwards is the greatest one saved. The shipped stores apply it; a store without it
 *       overrides {@link #guardsAgainstRegression()} to return {@code false}, and the guard's cases
 *       are skipped.
 *   <li>A name as long as {@link ProjectionName} allows, {@value ProjectionName#MAX_LENGTH}
 *       characters counted in code points, ASCII or supplementary-plane, keeps its offset like any
 *       other.
 * </ol>
 */
public abstract class OffsetStoreContract {

  /** Creates the contract suite. A subclass supplies the store under test. */
  public OffsetStoreContract() {}

  /**
   * A fresh, empty store for each test.
   *
   * @return a store over empty storage
   */
  protected abstract OffsetStore newStore();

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
  protected OffsetStore storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  /**
   * Whether the store applies the monotonic guard of the {@link OffsetStore} javadoc: {@code true}
   * by default, as every shipped store does. Override it to return {@code false} for a store
   * without the guard.
   *
   * @return {@code true} by default, which runs the cases that need a monotonic guard
   */
  protected boolean guardsAgainstRegression() {
    return true;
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

  /**
   * A name at the longest allowed length keeps its offset, whether its characters are ASCII or
   * supplementary.
   */
  @Test
  public void aNameOfTheLongestLengthKeepsItsOffset() {
    ProjectionName ascii = ProjectionName.of("p".repeat(ProjectionName.MAX_LENGTH));
    ProjectionName supplementary =
        ProjectionName.of("\uD83D\uDE00".repeat(ProjectionName.MAX_LENGTH));

    store.saveOffset(ascii, GlobalOffset.of(7));
    store.saveOffset(supplementary, GlobalOffset.of(9));

    assertEquals(GlobalOffset.of(7), store.getLastOffset(ascii));
    assertEquals(GlobalOffset.of(9), store.getLastOffset(supplementary));
  }

  /** An unknown name reads the initial offset. */
  @Test
  public void anUnknownNameReadsTheInitialOffset() {
    assertEquals(GlobalOffset.initial(), store.getLastOffset(ORDERS));
  }

  /** A saved offset is read back. */
  @Test
  public void aSavedOffsetIsReadBack() {
    store.saveOffset(ORDERS, GlobalOffset.of(42));

    assertEquals(GlobalOffset.of(42), store.getLastOffset(ORDERS));
  }

  /** A greater offset replaces the saved one. */
  @Test
  public void aGreaterOffsetReplacesTheSavedOne() {
    store.saveOffset(ORDERS, GlobalOffset.of(10));
    store.saveOffset(ORDERS, GlobalOffset.of(50));

    assertEquals(GlobalOffset.of(50), store.getLastOffset(ORDERS));
  }

  /** A first save of the initial offset reads back as the initial offset. */
  @Test
  public void aFirstSaveOfTheInitialOffsetReadsTheInitialOffset() {
    store.saveOffset(ORDERS, GlobalOffset.initial());

    assertEquals(GlobalOffset.initial(), store.getLastOffset(ORDERS));
    store.saveOffset(ORDERS, GlobalOffset.of(1));
    assertEquals(GlobalOffset.of(1), store.getLastOffset(ORDERS));
  }

  /** Offsets are kept per name. */
  @Test
  public void offsetsAreKeptPerName() {
    store.saveOffset(ORDERS, GlobalOffset.of(100));
    store.saveOffset(CUSTOMERS, GlobalOffset.of(200));

    assertEquals(GlobalOffset.of(100), store.getLastOffset(ORDERS));
    assertEquals(GlobalOffset.of(200), store.getLastOffset(CUSTOMERS));
  }

  /** A reset rewinds a name to the initial offset. */
  @Test
  public void resetRewindsToTheInitialOffset() {
    store.saveOffset(ORDERS, GlobalOffset.of(500));

    store.reset(ORDERS);

    assertEquals(GlobalOffset.initial(), store.getLastOffset(ORDERS));
  }

  /** A save after a reset moves the offset forward again. */
  @Test
  public void forwardSavesResumeAfterAReset() {
    store.saveOffset(ORDERS, GlobalOffset.of(500));
    store.reset(ORDERS);

    store.saveOffset(ORDERS, GlobalOffset.of(10));

    assertEquals(GlobalOffset.of(10), store.getLastOffset(ORDERS));
  }

  /** A reset of an unknown name reads the initial offset. */
  @Test
  public void resetOfAnUnknownNameReadsTheInitialOffset() {
    store.reset(ORDERS);

    assertEquals(GlobalOffset.initial(), store.getLastOffset(ORDERS));
  }

  /** A reset leaves the offsets of the other names alone. */
  @Test
  public void resetLeavesOtherNamesAlone() {
    store.saveOffset(ORDERS, GlobalOffset.of(7));
    store.saveOffset(CUSTOMERS, GlobalOffset.of(9));

    store.reset(ORDERS);

    assertEquals(GlobalOffset.of(9), store.getLastOffset(CUSTOMERS));
  }

  /** A backward or sideways save changes nothing, where the store guards against regression. */
  @Test
  public void aBackwardOrSidewaysSaveChangesNothing() {
    assumeTrue(guardsAgainstRegression(), "the store applies no monotonic guard");
    store.saveOffset(ORDERS, GlobalOffset.of(300));

    store.saveOffset(ORDERS, GlobalOffset.of(200));

    assertEquals(GlobalOffset.of(300), store.getLastOffset(ORDERS));
    store.saveOffset(ORDERS, GlobalOffset.of(300));
    assertEquals(
        GlobalOffset.of(300), store.getLastOffset(ORDERS), "a sideways save throws nothing");
    store.saveOffset(ORDERS, GlobalOffset.of(301));
    assertEquals(GlobalOffset.of(301), store.getLastOffset(ORDERS), "forward saves still advance");
  }

  /**
   * A save of the initial offset does not rewind a name, where the store guards against regression.
   */
  @Test
  public void aSaveOfTheInitialOffsetDoesNotRewind() {
    assumeTrue(guardsAgainstRegression(), "the store applies no monotonic guard");
    store.saveOffset(ORDERS, GlobalOffset.of(5));

    store.saveOffset(ORDERS, GlobalOffset.initial());

    assertEquals(
        GlobalOffset.of(5), store.getLastOffset(ORDERS), "only reset rewinds a guarded store");
  }

  /**
   * Threads save rising offsets under one name at the same time, interleaved so that every thread
   * saves values below another thread's latest: the offset read afterwards is the greatest saved,
   * and a reader never sees it move backward meanwhile.
   *
   * @throws Exception if a thread or a save fails
   */
  @Test
  public void concurrentRisingSavesLeaveTheGreatestOffset() throws Exception {
    assumeTrue(guardsAgainstRegression(), "the store applies no monotonic guard");
    int threads = 8;
    int savesEach = 50;
    var start = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Future<?>> done = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        long first = t + 1L;
        done.add(
            pool.submit(
                () -> {
                  start.await();
                  for (int i = 0; i < savesEach; i++) {
                    store.saveOffset(ORDERS, GlobalOffset.of(first + (long) i * threads));
                  }
                  return null;
                }));
      }
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      start.countDown();
      long seen = 0;
      while (!done.stream().allMatch(Future::isDone)) {
        if (System.nanoTime() > deadline) {
          fail("the saves did not finish within 60 seconds");
        }
        long now = store.getLastOffset(ORDERS).value();
        assertTrue(now >= seen, "the offset moved backward from " + seen + " to " + now);
        seen = now;
      }
      for (var saves : done) {
        saves.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
      }
    } finally {
      WorkerPools.stop(pool);
    }

    assertEquals(GlobalOffset.of((long) threads * savesEach), store.getLastOffset(ORDERS));
  }

  /**
   * During a storage outage that throws an {@link java.sql.SQLException}, every call throws the
   * store's exception with it in the cause chain.
   */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheStorageThrowsAnSqlException() {
    assertStorageOutage(StorageFailure.CHECKED);
  }

  /**
   * During a storage outage whose data source throws an unchecked exception, every call throws the
   * store's exception with an {@link java.sql.SQLException} in the cause chain: the store converts
   * the failed borrow, so a caller reads it as a failure a retry may heal.
   */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheDataSourceThrowsUnchecked() {
    assertStorageOutage(StorageFailure.UNCHECKED);
  }

  private void assertStorageOutage(StorageFailure kind) {
    assumeTrue(supportsStorageOutage(), "the suite cannot fail the storage of the store");
    OffsetStore failing = storeWithFailingStorage(kind);
    assertStoreFailure(kind, "getLastOffset", () -> failing.getLastOffset(ORDERS));
    assertStoreFailure(kind, "saveOffset", () -> failing.saveOffset(ORDERS, GlobalOffset.of(1)));
    assertStoreFailure(kind, "reset", () -> failing.reset(ORDERS));
  }
}
