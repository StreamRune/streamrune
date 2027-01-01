package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * The behaviour every {@link ProjectionDeadLetterStore} must honour, taken from the interface's
 * Javadoc: a saved entry reads back unchanged, {@code read} and {@code readAll} order oldest first
 * ({@code failedAt}, then {@code fromOffset}) and honour their limit, {@code read} is scoped to one
 * projection while {@code readAll} is not, {@code discard} removes the entry named by projection
 * and starting offset, and {@code countPending} counts across projections. Run by {@code
 * InMemoryProjectionDeadLetterStoreContractTest}, {@code
 * PostgresProjectionDeadLetterStoreContractTest} and {@code
 * SqliteProjectionDeadLetterStoreContractTest}.
 *
 * <p>Also pinned: saving a batch that is already stored refreshes it (the upsert, attempts never
 * decreasing), null arguments and non-positive limits fail with {@link IllegalArgumentException},
 * and {@code failedAt} keeps microseconds.
 */
public abstract class ProjectionDeadLetterStoreContract {

  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
  private static final ProjectionName ORDERS = ProjectionName.of("orders");
  private static final ProjectionName STOCK = ProjectionName.of("stock");

  /** Creates the contract suite. A subclass supplies the store under test. */
  public ProjectionDeadLetterStoreContract() {}

  /**
   * A fresh, empty store.
   *
   * @return a store over empty storage
   */
  protected abstract ProjectionDeadLetterStore newStore();

  /**
   * Whether the suite can build a projection dead-letter store whose storage fails, with {@link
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
   * A projection dead-letter store of its own whose every request for a connection fails as {@code
   * kind} says. It never shares a data source, a pool or a handle with the store under test, which
   * the other cases go on using. Called only when {@link #supportsStorageOutage()}.
   *
   * @param kind how the storage fails
   * @return a projection dead-letter store whose storage fails
   */
  protected ProjectionDeadLetterStore storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  private ProjectionDeadLetterStore store;

  @BeforeEach
  void freshStore() {
    store = newStore();
  }

  private static ProjectionDeadLetterEntry entry(ProjectionName name, long from, Instant failedAt) {
    return new ProjectionDeadLetterEntry(
        name,
        GlobalOffset.of(from),
        GlobalOffset.of(from + 9),
        10,
        "java.lang.IllegalStateException",
        "boom",
        3,
        failedAt);
  }

  private static List<String> keys(List<ProjectionDeadLetterEntry> entries) {
    return entries.stream()
        .map(e -> e.projectionName().value() + "@" + e.fromOffset().value())
        .toList();
  }

  @Test
  void savedEntryReadsBackUnchanged() {
    ProjectionDeadLetterEntry saved = entry(ORDERS, 100, T0);
    store.save(saved);

    assertEquals(List.of(saved), store.read(ORDERS, 10));
    assertEquals(List.of(saved), store.readAll(10));
  }

  @Test
  void aNullErrorMessageReadsBackAsNull() {
    ProjectionDeadLetterEntry saved =
        new ProjectionDeadLetterEntry(
            ORDERS, GlobalOffset.of(5), GlobalOffset.of(5), 1, "java.lang.Error", null, 0, T0);
    store.save(saved);

    ProjectionDeadLetterEntry read = store.read(ORDERS, 10).getFirst();

    assertNull(read.errorMessage());
    assertEquals(saved, read);
  }

  @Test
  void readsOnAnEmptyStoreAreEmpty() {
    assertTrue(store.read(ORDERS, 10).isEmpty());
    assertTrue(store.readAll(10).isEmpty());
    assertEquals(0, store.countPending());
  }

  @Test
  void readIsScopedToOneProjectionWhileReadAllSpansAll() {
    store.save(entry(ORDERS, 1, T0));
    store.save(entry(STOCK, 2, T0.plusSeconds(1)));
    store.save(entry(ORDERS, 3, T0.plusSeconds(2)));

    assertEquals(List.of("orders@1", "orders@3"), keys(store.read(ORDERS, 10)));
    assertEquals(List.of("stock@2"), keys(store.read(STOCK, 10)));
    assertEquals(List.of("orders@1", "stock@2", "orders@3"), keys(store.readAll(10)));
  }

  @Test
  void theListsReadAndReadAllReturnAreImmutable() {
    ProjectionDeadLetterEntry saved = entry(ORDERS, 1, T0);
    store.save(saved);

    List<ProjectionDeadLetterEntry> filled = store.read(ORDERS, 10);
    List<ProjectionDeadLetterEntry> filledAll = store.readAll(10);
    List<ProjectionDeadLetterEntry> empty = store.read(STOCK, 10);

    assertThrows(UnsupportedOperationException.class, filled::clear);
    assertThrows(UnsupportedOperationException.class, () -> filled.add(saved));
    assertThrows(UnsupportedOperationException.class, filledAll::clear);
    assertThrows(UnsupportedOperationException.class, () -> filledAll.add(saved));
    assertThrows(UnsupportedOperationException.class, () -> empty.add(saved));
    assertEquals(1, store.countPending());
  }

  @Test
  void readOfAProjectionWithNoEntriesIsEmptyEvenWhenOthersHaveSome() {
    store.save(entry(ORDERS, 1, T0));

    assertTrue(store.read(STOCK, 10).isEmpty());
  }

  @Test
  void readsOrderOldestFailureFirstRegardlessOfSaveOrder() {
    store.save(entry(ORDERS, 30, T0.plusSeconds(30)));
    store.save(entry(ORDERS, 10, T0.plusSeconds(10)));
    store.save(entry(ORDERS, 20, T0.plusSeconds(20)));

    assertEquals(List.of("orders@10", "orders@20", "orders@30"), keys(store.read(ORDERS, 10)));
    assertEquals(List.of("orders@10", "orders@20", "orders@30"), keys(store.readAll(10)));
  }

  @Test
  void entriesFailedAtTheSameInstantOrderByFromOffset() {
    store.save(entry(ORDERS, 300, T0));
    store.save(entry(ORDERS, 100, T0));
    store.save(entry(ORDERS, 200, T0));

    assertEquals(List.of("orders@100", "orders@200", "orders@300"), keys(store.read(ORDERS, 10)));
    assertEquals(List.of("orders@100", "orders@200", "orders@300"), keys(store.readAll(10)));
  }

  @Test
  void aLimitedReadKeepsTheOldestEntries() {
    store.save(entry(ORDERS, 1, T0));
    store.save(entry(STOCK, 2, T0.plusSeconds(1)));
    store.save(entry(ORDERS, 3, T0.plusSeconds(2)));

    assertEquals(List.of("orders@1"), keys(store.read(ORDERS, 1)));
    assertEquals(List.of("orders@1", "stock@2"), keys(store.readAll(2)));
  }

  @Test
  void discardRemovesOnlyTheNamedProjectionAndOffset() {
    store.save(entry(ORDERS, 1, T0));
    store.save(entry(ORDERS, 2, T0.plusSeconds(1)));
    store.save(entry(STOCK, 1, T0.plusSeconds(2)));

    store.discard(ORDERS, GlobalOffset.of(1));

    assertEquals(List.of("orders@2", "stock@1"), keys(store.readAll(10)));
    assertEquals(2, store.countPending());
  }

  @Test
  void discardOfAnEntryThatIsNotThereLeavesTheStoreAsItWas() {
    store.save(entry(ORDERS, 1, T0));

    store.discard(ORDERS, GlobalOffset.of(99));
    store.discard(STOCK, GlobalOffset.of(1));

    assertEquals(List.of("orders@1"), keys(store.readAll(10)));
  }

  @Test
  void countPendingCountsEntriesAcrossAllProjections() {
    store.save(entry(ORDERS, 1, T0));
    store.save(entry(ORDERS, 2, T0));
    store.save(entry(STOCK, 1, T0));

    assertEquals(3, store.countPending());
  }

  @Test
  void savingABatchTheStoreAlreadyHoldsRefreshesItAndKeepsAttemptsMonotonic() {
    store.save(entry(ORDERS, 100, T0)); // attempts 3
    Instant later = T0.plusSeconds(60);

    store.save(
        new ProjectionDeadLetterEntry(
            ORDERS,
            GlobalOffset.of(100),
            GlobalOffset.of(149),
            50,
            "java.lang.Error",
            null,
            1,
            later));

    List<ProjectionDeadLetterEntry> stored = store.read(ORDERS, 10);
    assertEquals(1, stored.size());
    ProjectionDeadLetterEntry e = stored.getFirst();
    assertEquals(GlobalOffset.of(149), e.toOffset());
    assertEquals(50, e.batchSize());
    assertEquals("java.lang.Error", e.errorType());
    assertNull(e.errorMessage());
    assertEquals(later, e.failedAt());
    // stored attempts + 1 beats the caller's lower count
    assertEquals(4, e.attempts());
    assertEquals(1, store.countPending());

    // a caller count above stored + 1 wins
    store.save(
        new ProjectionDeadLetterEntry(
            ORDERS,
            GlobalOffset.of(100),
            GlobalOffset.of(149),
            50,
            "java.lang.Error",
            null,
            10,
            later));
    assertEquals(10, store.read(ORDERS, 10).getFirst().attempts());
  }

  @Test
  void aBatchWithTheSameOffsetUnderAnotherProjectionIsAnotherEntry() {
    store.save(entry(ORDERS, 100, T0));
    store.save(entry(STOCK, 100, T0));

    assertEquals(2, store.countPending());
  }

  @Test
  void nullArgumentsAreRejectedWithIllegalArgumentException() {
    assertThrows(IllegalArgumentException.class, () -> store.save(null));
    assertThrows(IllegalArgumentException.class, () -> store.read(null, 10));
    assertThrows(IllegalArgumentException.class, () -> store.discard(null, GlobalOffset.of(1)));
    assertThrows(IllegalArgumentException.class, () -> store.discard(ORDERS, null));
  }

  @Test
  void aNonPositiveLimitIsRejectedWithIllegalArgumentException() {
    assertThrows(IllegalArgumentException.class, () -> store.read(ORDERS, 0));
    assertThrows(IllegalArgumentException.class, () -> store.read(ORDERS, -1));
    assertThrows(IllegalArgumentException.class, () -> store.readAll(0));
    assertThrows(IllegalArgumentException.class, () -> store.readAll(-1));
  }

  @Test
  void aMillisecondFailedAtRoundTripsAndOrdersEntriesOneMillisecondApart() {
    Instant first = Instant.parse("2026-03-04T05:06:07.123Z");
    store.save(entry(ORDERS, 20, first.plusMillis(1)));
    store.save(entry(ORDERS, 10, first.plusMillis(1).plusMillis(1)));
    store.save(entry(ORDERS, 30, first));

    List<ProjectionDeadLetterEntry> read = store.read(ORDERS, 10);

    assertEquals(List.of("orders@30", "orders@20", "orders@10"), keys(read));
    assertEquals(first, read.getFirst().failedAt());
  }

  @Test
  void aMicrosecondFailedAtRoundTripsUnchanged_alsoThroughTheUpsert() {
    Instant first = Instant.parse("2026-03-04T05:06:07.123456Z");
    Instant again = Instant.parse("2026-03-04T05:06:08.654321Z");
    store.save(entry(ORDERS, 10, first));

    assertEquals(first, store.read(ORDERS, 10).getFirst().failedAt());

    store.save(entry(ORDERS, 10, again));

    assertEquals(again, store.readAll(10).getFirst().failedAt());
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
    ProjectionDeadLetterStore failing = storeWithFailingStorage(kind);
    assertStoreFailure(kind, "save", () -> failing.save(entry(ORDERS, 1, T0)));
    assertStoreFailure(kind, "read", () -> failing.read(ORDERS, 10));
    assertStoreFailure(kind, "readAll", () -> failing.readAll(10));
    assertStoreFailure(kind, "discard", () -> failing.discard(ORDERS, GlobalOffset.of(1)));
    assertStoreFailure(kind, "countPending", failing::countPending);
  }
}
