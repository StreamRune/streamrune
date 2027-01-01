package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.streamrune.core.StopSignal;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaDeadLetterStore.HoldResult;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.test.SagaStoreContract.ContractState;

/**
 * The dead-letter contract both shipped stores honour: stored facts win, the shield is the
 * retention rule. A saga type, saga id and event type as long as core allows, and an error type of
 * any length, are stored, found and discarded like any other.
 */
public abstract class SagaDeadLetterStoreContract {

  /** Creates the contract suite. A subclass supplies the stores under test. */
  public SagaDeadLetterStoreContract() {}

  /**
   * A fresh saga store (rows the dead-letter store consults for FAULTED / shield).
   *
   * @return a fresh saga store, which the dead-letter store consults for faulted and shielded rows
   */
  protected abstract SagaStore newSagaStore();

  /**
   * A fresh, empty dead-letter store consulting {@code sagaStore}.
   *
   * @param sagaStore the saga store that the dead-letter store consults
   * @return a fresh, empty dead-letter store
   */
  protected abstract SagaDeadLetterStore newStore(SagaStore sagaStore);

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
   * A dead-letter store of its own whose every request for a connection fails as {@code kind} says.
   * It never shares a data source, a pool or a handle with the store under test, which the other
   * cases go on using. Called only when {@link #supportsStorageOutage()}.
   *
   * @param kind how the storage fails
   * @return a dead-letter store whose storage fails
   */
  protected SagaDeadLetterStore storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  /**
   * The most rows one batch of the store's retention delete removes; the stop cases seed one row
   * more than this, so the delete needs a second batch. The default is 1000, the batch size of
   * every store the framework ships; a store with another batch size, or a test that lowers it to
   * keep the seeding cheap, overrides it.
   *
   * @return the batch size, 1000 by default
   */
  protected int retentionDeleteBatchSize() {
    return 1000;
  }

  /** The saga type of the cases, shared with the saga store contract. */
  protected static final SagaType TYPE = SagaStoreContract.TYPE;

  /** Another saga type, for the cases that tell types apart. */
  protected static final SagaType OTHER = SagaType.of("other");

  /** The id of the saga of the cases. */
  protected static final SagaId A = SagaId.of("dl-saga-a");

  /** The base instant of the cases. */
  protected static final Instant T0 = Instant.parse("2026-09-10T00:00:00Z");

  /** The saga store that the dead-letter store consults. */
  protected SagaStore sagaStore;

  /** The dead-letter store under test. */
  protected SagaDeadLetterStore store;

  @BeforeEach
  void fresh() {
    sagaStore = newSagaStore();
    store = newStore(sagaStore);
  }

  /**
   * Creates an entry of the saga at the offset, with its first fault at the faulted instant.
   *
   * @param sagaId the saga of the entry
   * @param offset the global offset of the entry
   * @param faultedAt the instant of the fault
   * @return the entry
   */
  protected static SagaDeadLetterEntry entry(SagaId sagaId, long offset, Instant faultedAt) {
    return new SagaDeadLetterEntry(
        sagaId,
        TYPE,
        GlobalOffset.of(offset),
        EventType.of("Evt"),
        "java.lang.RuntimeException",
        "boom",
        faultedAt);
  }

  /**
   * Creates a row of the saga, with the status, in the saga store.
   *
   * @param id the saga of the row
   * @param status the status of the row
   */
  protected void row(SagaId id, SagaStatus status) {
    sagaStore.create(id, TYPE, new ContractState(status, "m"), status);
  }

  /**
   * The store reports every saga type it holds entries of, named and null-saga entries alike, for
   * the startup check that refuses entries under a saga type no runner drives.
   */
  @Test
  public void storedSagaTypes_reportsEveryTypeItHoldsEntriesOf() {
    assertEquals(java.util.Set.of(), store.storedSagaTypes());
    store.publish(entry(A, 10L, T0));
    store.publish(entry(A, 11L, T0));
    store.publish(entry(null, 12L, T0));
    store.publish(
        new SagaDeadLetterEntry(
            null,
            OTHER,
            GlobalOffset.of(13L),
            EventType.of("Evt"),
            "java.lang.RuntimeException",
            "boom",
            T0));

    assertEquals(java.util.Set.of(TYPE.value(), OTHER.value()), store.storedSagaTypes());

    assertTrue(store.discard(null, OTHER, GlobalOffset.of(13L)));
    assertEquals(java.util.Set.of(TYPE.value()), store.storedSagaTypes());
  }

  /**
   * Publishing a named entry again refreshes its error details, and keeps its first fault and its
   * anchor.
   */
  @Test
  public void publish_named_refreshesErrorDetails_keepsFirstFaultedAtAnchorAndTarget() {
    store.publish(entry(A, 10L, T0));
    store.establishFirstReplayAnchor(A, TYPE, GlobalOffset.of(10L), T0.plusSeconds(5));
    store.publish(
        new SagaDeadLetterEntry(
            A,
            TYPE,
            GlobalOffset.of(10L),
            EventType.of("Evt"),
            "x.Other",
            "again",
            T0.plusSeconds(60)));
    SagaDeadLetterEntry e = store.findBySaga(A).getFirst();
    assertEquals(1, store.findBySaga(A).size());
    assertEquals("x.Other", e.errorType());
    assertEquals(T0.plusSeconds(60), e.faultedAt());
    assertEquals(T0, e.firstFaultedAt());
    assertEquals(T0.plusSeconds(5), e.firstReplayStartedAt());
  }

  /**
   * Publishing a null-saga entry again keeps its first fault, its anchor and its resolved target.
   */
  @Test
  public void publish_nullSaga_keepsFirstFaultedAtAnchorAndResolvedTarget_acrossRefreshes() {
    store.publish(entry(null, 20L, T0));
    store.establishFirstReplayAnchor(null, TYPE, GlobalOffset.of(20L), T0.plusSeconds(1));
    store.setResolvedTarget(TYPE, GlobalOffset.of(20L), A);
    store.publish(entry(null, 20L, T0.plusSeconds(90)));
    SagaDeadLetterEntry e = store.findNullSagaEntry(TYPE, GlobalOffset.of(20L)).orElseThrow();
    assertEquals(T0.plusSeconds(90), e.faultedAt());
    assertEquals(T0, e.firstFaultedAt());
    assertEquals(T0.plusSeconds(1), e.firstReplayStartedAt());
    assertEquals(A, e.targetSagaId());
  }

  /**
   * {@code entry(sagaId, offset, faultedAt)} carrying the first-replay anchor {@code anchor}.
   *
   * @param sagaId the saga of the entry
   * @param offset the global offset of the entry
   * @param faultedAt the instant of the fault
   * @param anchor the first-replay anchor
   * @return the entry with the anchor
   */
  protected static SagaDeadLetterEntry anchored(
      SagaId sagaId, long offset, Instant faultedAt, Instant anchor) {
    return new SagaDeadLetterEntry(
        sagaId,
        TYPE,
        GlobalOffset.of(offset),
        EventType.of("Evt"),
        "java.lang.RuntimeException",
        "boom",
        faultedAt,
        faultedAt,
        anchor,
        null);
  }

  /** The first insert stores a published anchor, through either publish. */
  @Test
  public void publish_storesAPublishedAnchorOnTheFirstInsert() {
    row(A, SagaStatus.RUNNING);
    store.publish(anchored(A, 10L, T0.plusSeconds(60), T0));
    store.publishShielded(anchored(A, 11L, T0.plusSeconds(60), T0.plusSeconds(1)));

    assertEquals(T0, entryOf(A, TYPE, 10L).firstReplayStartedAt());
    assertEquals(T0.plusSeconds(1), entryOf(A, TYPE, 11L).firstReplayStartedAt());
  }

  /** A stored anchor is not moved by a publish that carries another. */
  @Test
  public void publish_aStoredAnchorSurvivesAPublishCarryingAnother() {
    row(A, SagaStatus.RUNNING);
    store.publish(anchored(A, 10L, T0.plusSeconds(60), T0));
    store.publishShielded(anchored(A, 10L, T0.plusSeconds(90), T0.plusSeconds(30)));
    store.publish(entry(A, 10L, T0.plusSeconds(120)));

    SagaDeadLetterEntry e = entryOf(A, TYPE, 10L);
    assertEquals(T0, e.firstReplayStartedAt());
    assertEquals(T0.plusSeconds(120), e.faultedAt());
  }

  /**
   * An entry stored without an anchor takes the anchor a later publish carries (a poison raised
   * after its step dispatched, over an entry an earlier poison wrote), and a publish after that
   * does not move it.
   */
  @Test
  public void publish_aStoredNullTakesAPublishedAnchor_andKeepsIt() {
    row(A, SagaStatus.RUNNING);
    store.publishShielded(entry(A, 10L, T0.plusSeconds(60)));
    assertNull(entryOf(A, TYPE, 10L).firstReplayStartedAt());

    store.publishShielded(anchored(A, 10L, T0.plusSeconds(90), T0));
    assertEquals(T0, entryOf(A, TYPE, 10L).firstReplayStartedAt());

    store.publish(anchored(A, 10L, T0.plusSeconds(120), T0.plusSeconds(100)));
    store.establishFirstReplayAnchor(A, TYPE, GlobalOffset.of(10L), T0.plusSeconds(200));
    assertEquals(T0, entryOf(A, TYPE, 10L).firstReplayStartedAt());
  }

  /** Establishing the first replay anchor keeps the stored value. */
  @Test
  public void establishFirstReplayAnchor_storedValueWins() {
    store.publish(entry(A, 10L, T0));
    store.establishFirstReplayAnchor(A, TYPE, GlobalOffset.of(10L), T0.plusSeconds(1));
    store.establishFirstReplayAnchor(A, TYPE, GlobalOffset.of(10L), T0.plusSeconds(99));
    assertEquals(T0.plusSeconds(1), store.findBySaga(A).getFirst().firstReplayStartedAt());
  }

  /**
   * Finding the null-saga entries by resolved target gives the newest entry per offset, in
   * ascending offset order.
   */
  @Test
  public void findNullSagaEntriesByResolvedTarget_newestPerOffset_ascendingByOffset() {
    store.publish(entry(null, 31L, T0));
    store.publish(entry(null, 30L, T0));
    store.setResolvedTarget(TYPE, GlobalOffset.of(31L), A);
    store.setResolvedTarget(TYPE, GlobalOffset.of(30L), A);
    store.publish(entry(null, 30L, T0.plusSeconds(10))); // refresh keeps the target
    List<SagaDeadLetterEntry> folded = store.findNullSagaEntriesByResolvedTarget(TYPE, A);
    assertEquals(2, folded.size());
    assertEquals(30L, folded.getFirst().eventOffset().value());
    assertEquals(T0.plusSeconds(10), folded.getFirst().faultedAt());
    assertEquals(31L, folded.get(1).eventOffset().value());
  }

  /** An entry with the longest names and a long error type is stored, found and discarded. */
  @Test
  public void anEntryWithTheLongestNamesAndALongErrorType_isStoredFoundAndDiscarded() {
    SagaId longestId = SagaId.of("i".repeat(SagaId.MAX_LENGTH));
    SagaType longestType = SagaType.of("t".repeat(SagaType.MAX_LENGTH));
    EventType longestEvent = EventType.of("e".repeat(EventType.MAX_LENGTH));
    // The error type is diagnostic data with no length limit.
    String longErrorType = "com.example." + "x".repeat(1000);
    store.publish(
        new SagaDeadLetterEntry(
            longestId, longestType, GlobalOffset.of(10L), longestEvent, longErrorType, "boom", T0));

    var found = store.findBySaga(longestId);
    assertEquals(1, found.size());
    assertEquals(longErrorType, found.get(0).errorType());
    assertEquals(longestType, found.get(0).sagaType());
    assertEquals(longestEvent, found.get(0).eventType());
    assertTrue(store.discard(longestId, longestType, GlobalOffset.of(10L)));
    assertTrue(store.findBySaga(longestId).isEmpty());
  }

  /** A typed discard removes only the entry of the matching type. */
  @Test
  public void discard_typed_removesOnlyTheMatchingType() {
    store.publish(entry(A, 10L, T0));
    assertFalse(store.discard(A, SagaType.of("other"), GlobalOffset.of(10L)));
    assertTrue(store.discard(A, TYPE, GlobalOffset.of(10L)));
    assertTrue(store.findBySaga(A).isEmpty());
  }

  /**
   * The discard is type-scoped with no untyped mode: a {@code null} saga type is rejected, never
   * read as "any type" — which would delete a colliding foreign type's only quarantine record.
   * Nothing is removed, named or null-saga.
   */
  @Test
  public void discard_rejectsANullSagaType() {
    store.publish(entry(A, 10L, T0));
    store.publish(entry(null, 11L, T0));
    assertThrows(
        IllegalArgumentException.class, () -> store.discard(A, null, GlobalOffset.of(10L)));
    assertThrows(
        IllegalArgumentException.class, () -> store.discard(null, null, GlobalOffset.of(11L)));
    assertEquals(1, store.findBySaga(A).size());
    assertTrue(store.findNullSagaEntry(TYPE, GlobalOffset.of(11L)).isPresent());
  }

  /**
   * The null-saga lookup is type-scoped with no untyped mode: a {@code null} saga type is rejected,
   * never read as "any type" — which would hand one type's replayer another type's entry at the
   * same offset.
   */
  @Test
  public void findNullSagaEntry_rejectsANullSagaType() {
    store.publish(entry(null, 11L, T0));
    store.publish(foreignEntry(null, 11L));
    assertThrows(
        IllegalArgumentException.class, () -> store.findNullSagaEntry(null, GlobalOffset.of(11L)));
  }

  /**
   * The resolved-target fold is type-scoped with no untyped mode: a {@code null} saga type is
   * rejected, never read as "any type" — which would fold a foreign type's resolved entry into this
   * type's drain.
   */
  @Test
  public void findNullSagaEntriesByResolvedTarget_rejectsANullSagaType() {
    store.publish(entry(null, 30L, T0));
    store.setResolvedTarget(TYPE, GlobalOffset.of(30L), A);
    store.publish(foreignEntry(null, 31L));
    store.setResolvedTarget(OTHER, GlobalOffset.of(31L), A);
    assertThrows(
        IllegalArgumentException.class, () -> store.findNullSagaEntriesByResolvedTarget(null, A));
  }

  /**
   * The anchor write is type-scoped with no untyped mode: a {@code null} saga type is rejected
   * before anything is written — read as "any type" it would stamp a colliding foreign type's entry
   * (named, or null-saga at the same offset) with an anchor its own replayer never set, and the
   * key-age guard would then measure that entry against a replay that never happened.
   */
  @Test
  public void establishFirstReplayAnchor_rejectsANullSagaType_andWritesNothing() {
    store.publish(foreignEntry(A, 10L));
    store.publish(entry(null, 11L, T0));
    store.publish(foreignEntry(null, 11L));
    assertThrows(
        IllegalArgumentException.class,
        () -> store.establishFirstReplayAnchor(A, null, GlobalOffset.of(10L), T0.plusSeconds(1)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            store.establishFirstReplayAnchor(null, null, GlobalOffset.of(11L), T0.plusSeconds(1)));
    assertNull(store.findBySaga(A).getFirst().firstReplayStartedAt());
    assertNull(
        store.findNullSagaEntry(TYPE, GlobalOffset.of(11L)).orElseThrow().firstReplayStartedAt());
    assertNull(
        store.findNullSagaEntry(OTHER, GlobalOffset.of(11L)).orElseThrow().firstReplayStartedAt());
  }

  /**
   * The resolved-target write is type-scoped with no untyped mode: a {@code null} saga type is
   * rejected before anything is written — read as "any type" it would stamp a foreign type's
   * null-saga entry at the same offset with this type's target, which protects it from retention
   * and folds it into a drain it does not belong to.
   */
  @Test
  public void setResolvedTarget_rejectsANullSagaType_andWritesNothing() {
    store.publish(entry(null, 40L, T0));
    store.publish(foreignEntry(null, 40L));
    assertThrows(
        IllegalArgumentException.class,
        () -> store.setResolvedTarget(null, GlobalOffset.of(40L), A));
    assertNull(store.findNullSagaEntry(TYPE, GlobalOffset.of(40L)).orElseThrow().targetSagaId());
    assertNull(store.findNullSagaEntry(OTHER, GlobalOffset.of(40L)).orElseThrow().targetSagaId());
  }

  /**
   * The conditional shield clear has no untyped mode either: a {@code null} saga id or type is
   * rejected with {@code IllegalArgumentException} before anything is read or written, and the
   * shield stays set.
   */
  @Test
  public void clearShieldIfDrained_rejectsANullSagaIdOrType_andLeavesTheShield() {
    row(A, SagaStatus.RUNNING);
    sagaStore.setDeadLetterPending(A, TYPE, true);
    assertThrows(IllegalArgumentException.class, () -> store.clearShieldIfDrained(A, null));
    assertThrows(IllegalArgumentException.class, () -> store.clearShieldIfDrained(null, TYPE));
    assertTrue(sagaStore.load(A, TYPE, ContractState.class).orElseThrow().deadLetterPending());
  }

  /** An entry of {@link #OTHER}: a foreign type colliding with {@link #TYPE}'s id or offset. */
  private static SagaDeadLetterEntry foreignEntry(SagaId sagaId, long offset) {
    return new SagaDeadLetterEntry(
        sagaId,
        OTHER,
        GlobalOffset.of(offset),
        EventType.of("Evt"),
        "java.lang.RuntimeException",
        "boom",
        T0);
  }

  /** Deleting older than a cutoff never prunes the entries of a faulted or shielded owner. */
  @Test
  public void deleteOlderThan_neverPrunesEntriesOfAFaultedOrShieldedOwner() {
    row(A, SagaStatus.RUNNING);
    sagaStore.setDeadLetterPending(A, TYPE, true);
    store.publish(entry(A, 10L, T0));
    assertEquals(0, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
    sagaStore.setDeadLetterPending(A, TYPE, false);
    sagaStore.markFaulted(A, TYPE, 1L);
    assertEquals(0, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
  }

  /**
   * Deleting older than a cutoff prunes the entries of a healthy, unshielded owner and the
   * unroutable null-saga entries.
   */
  @Test
  public void deleteOlderThan_prunesEntriesOfAHealthyUnshieldedOwner_andUnroutableNullEntries() {
    row(A, SagaStatus.RUNNING);
    store.publish(entry(A, 10L, T0));
    store.publish(entry(null, 11L, T0)); // no target: unroutable garbage
    assertEquals(0, store.deleteOlderThan(T0.minusSeconds(1), StopSignal.NEVER));
    assertEquals(2, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
  }

  /** Deleting older than a cutoff starts no batch when the stop is already requested. */
  @Test
  public void deleteOlderThan_startsNoBatchWhenTheStopIsAlreadyRequested() {
    store.publish(entry(null, 11L, T0));
    var stop = new StopAfterConsultations(0);

    assertEquals(0, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), stop));

    assertEquals(1, stop.consulted(), "consulted once, before the first batch");
    assertTrue(store.findNullSagaEntry(TYPE, GlobalOffset.of(11L)).isPresent());
  }

  /**
   * Deleting older than a cutoff stops after the batch in flight, and the next call deletes the
   * rest.
   */
  @Test
  public void deleteOlderThan_stopsAfterTheBatchInFlight_andTheNextCallDeletesTheRest() {
    int batch = retentionDeleteBatchSize();
    for (int offset = 1; offset <= batch + 1; offset++) {
      store.publish(entry(null, offset, T0)); // unroutable null-saga entries: all prunable
    }
    Instant cutoff = T0.plus(Duration.ofDays(30));
    var stop = new StopAfterConsultations(1);

    assertEquals(batch, store.deleteOlderThan(cutoff, stop), "one whole batch");

    assertEquals(2, stop.consulted(), "consulted before each batch");
    assertEquals(1, store.deleteOlderThan(cutoff, StopSignal.NEVER), "the rest");
  }

  /** Deleting older than a cutoff rejects a null cutoff. */
  @Test
  public void deleteOlderThan_rejectsANullCutoff() {
    store.publish(entry(null, 11L, T0));

    assertThrows(IllegalArgumentException.class, () -> store.deleteOlderThan(null, () -> true));
    assertTrue(store.findNullSagaEntry(TYPE, GlobalOffset.of(11L)).isPresent());
  }

  /** Deleting older than a cutoff rejects a null stop signal. */
  @Test
  public void deleteOlderThan_rejectsANullStopSignal() {
    store.publish(entry(null, 11L, T0));

    assertThrows(
        IllegalArgumentException.class,
        () -> store.deleteOlderThan(T0.plus(Duration.ofDays(30)), null));
    assertTrue(store.findNullSagaEntry(TYPE, GlobalOffset.of(11L)).isPresent());
  }

  /** The retention guard sees a shield the row was BORN with, not only one set afterwards. */
  @Test
  public void deleteOlderThan_neverPrunesEntriesOfAnOwnerBornShielded() {
    store.publish(entry(A, 10L, T0)); // row-less residual first
    sagaStore.createGenesisPending(
        A, TYPE, new ContractState(SagaStatus.RUNNING, "m"), SagaStatus.RUNNING, true);
    assertEquals(0, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
    assertEquals(1L, store.countFaultedBacklog());
  }

  /** Deleting older than a cutoff never prunes a named entry whose saga has no row. */
  @Test
  public void deleteOlderThan_neverPrunesANamedEntryWhoseSagaHasNoRow() {
    store.publish(entry(A, 10L, T0)); // the row-less residual: initialState threw
    assertEquals(0, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
  }

  /**
   * Deleting older than a cutoff never prunes a resolved null-saga entry, whatever its target looks
   * like.
   */
  @Test
  public void deleteOlderThan_neverPrunesAResolvedNullEntry_whateverItsTargetLooksLike() {
    store.publish(entry(null, 40L, T0));
    store.setResolvedTarget(TYPE, GlobalOffset.of(40L), A); // target row absent: still resolved
    assertEquals(0, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
    row(A, SagaStatus.RUNNING); // healthy, unshielded target: still resolved
    assertEquals(0, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
    store.discard(null, TYPE, GlobalOffset.of(40L));
    store.publish(entry(null, 41L, T0)); // unresolved: garbage after the cutoff
    assertEquals(1, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
  }

  /**
   * The conditional clear — clears only where no named entry of this type and no null-saga entry
   * resolved to the saga exist at the store; a foreign type's entry, another saga's entry, an
   * already-clear flag and an absent row all leave it alone; returns whether it cleared.
   */
  @Test
  public void clearShieldIfDrained_clearsOnlyWhenNoNamedAndNoResolvedEntryExists() {
    row(A, SagaStatus.RUNNING);
    sagaStore.setDeadLetterPending(A, TYPE, true);
    store.publish(entry(A, 10L, T0));
    assertFalse(store.clearShieldIfDrained(A, TYPE), "a named entry of this type exists");
    assertTrue(shield(A));
    store.discard(A, TYPE, GlobalOffset.of(10L));
    store.publish(entry(null, 11L, T0));
    store.setResolvedTarget(TYPE, GlobalOffset.of(11L), A);
    assertFalse(store.clearShieldIfDrained(A, TYPE), "a null-saga entry resolved to A exists");
    assertTrue(shield(A));
    store.discard(null, TYPE, GlobalOffset.of(11L));
    store.publish(
        new SagaDeadLetterEntry(
            A,
            SagaType.of("other"),
            GlobalOffset.of(12L),
            EventType.of("Evt"),
            "java.lang.RuntimeException",
            "boom",
            T0)); // a foreign type's entry under the same id: not this type's backlog
    store.publish(entry(SagaId.of("dl-saga-b"), 13L, T0)); // another saga's entry: irrelevant
    assertTrue(store.clearShieldIfDrained(A, TYPE), "backlog empty for this type: cleared");
    assertFalse(shield(A));
    assertFalse(store.clearShieldIfDrained(A, TYPE), "already clear: nothing to do");
    assertFalse(store.clearShieldIfDrained(SagaId.of("dl-absent"), TYPE), "absent row: no-op");
  }

  private boolean shield(SagaId id) {
    return sagaStore.load(id, TYPE, ContractState.class).orElseThrow().deadLetterPending();
  }

  /** The entry and the owner's shield land in one call; an absent owner is a no-op. */
  @Test
  public void publishShielded_publishesTheEntryAndShieldsTheOwner_inOneCall() {
    row(A, SagaStatus.RUNNING);
    assertFalse(shield(A));
    store.publishShielded(entry(A, 10L, T0));
    assertEquals(1, store.findBySaga(A).size());
    assertTrue(shield(A), "the owner row is shielded by the publish itself");
    store.publishShielded(entry(A, 10L, T0.plusSeconds(5))); // idempotent refresh
    assertEquals(1, store.findBySaga(A).size());
    assertEquals(T0, store.findBySaga(A).getFirst().firstFaultedAt());
    assertTrue(shield(A));
  }

  /** Publishing a shielded entry whose owner has no row records the entry, and does not throw. */
  @Test
  public void publishShielded_absentOwnerRow_recordsTheEntry_andDoesNotThrow() {
    var rowless = SagaId.of("dl-rowless-shielded");
    store.publishShielded(entry(rowless, 11L, T0));
    assertEquals(1, store.findBySaga(rowless).size());
    assertTrue(sagaStore.load(rowless, TYPE, ContractState.class).isEmpty());
    assertEquals(
        0,
        store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER),
        "row-less: never pruned");
  }

  /** A hold's entry, as the runner records a correlated event it holds. */
  private static SagaDeadLetterEntry held(SagaId sagaId, SagaType type, long offset, Instant at) {
    return new SagaDeadLetterEntry(
        sagaId,
        type,
        GlobalOffset.of(offset),
        EventType.of("Evt"),
        "org.streamrune.runtime.SagaSkippedWhileFaultedException",
        "held",
        at);
  }

  /** A hold with no entry at its key writes its entry and shields the owner, in one call. */
  @Test
  public void publishShieldedIfAbsent_writesTheEntry_andShieldsTheOwner() {
    row(A, SagaStatus.RUNNING);
    assertInstanceOf(
        HoldResult.Written.class, store.publishShieldedIfAbsent(held(A, TYPE, 10L, T0)));
    SagaDeadLetterEntry e = store.findBySaga(A).getFirst();
    assertEquals(1, store.findBySaga(A).size());
    assertEquals("org.streamrune.runtime.SagaSkippedWhileFaultedException", e.errorType());
    assertEquals(T0, e.faultedAt());
    assertTrue(shield(A), "the owner row is shielded by the hold itself");
  }

  /**
   * A hold never replaces an entry of its saga type already stored at its key — the poison's own
   * cause above all: error type, message and fault instants are kept, and the shield is still
   * asserted.
   */
  @Test
  public void publishShieldedIfAbsent_keepsAStoredEntryOfTheSameType_andStillShields() {
    row(A, SagaStatus.RUNNING);
    store.publishShielded(entry(A, 10L, T0)); // the poison: java.lang.RuntimeException "boom"
    sagaStore.setDeadLetterPending(A, TYPE, false);

    HoldResult first = store.publishShieldedIfAbsent(held(A, TYPE, 10L, T0.plusSeconds(60)));
    assertInstanceOf(
        HoldResult.Kept.class,
        store.publishShieldedIfAbsent(held(A, TYPE, 10L, T0.plusSeconds(120))));
    SagaDeadLetterEntry handedBack = assertInstanceOf(HoldResult.Kept.class, first).entry();
    assertEquals("java.lang.RuntimeException", handedBack.errorType());
    assertEquals("boom", handedBack.errorMessage());
    assertEquals(T0, handedBack.faultedAt());

    SagaDeadLetterEntry e = store.findBySaga(A).getFirst();
    assertEquals(1, store.findBySaga(A).size());
    assertEquals("java.lang.RuntimeException", e.errorType());
    assertEquals("boom", e.errorMessage());
    assertEquals(T0, e.faultedAt());
    assertEquals(T0, e.firstFaultedAt());
    assertTrue(shield(A), "the shield is asserted although the entry was kept");
  }

  /** The poison path still refreshes over a held entry: a still-poison replay shows its failure. */
  @Test
  public void publishShielded_afterAHold_refreshesTheEntryWithThePoison() {
    row(A, SagaStatus.RUNNING);
    assertInstanceOf(
        HoldResult.Written.class, store.publishShieldedIfAbsent(held(A, TYPE, 10L, T0)));
    store.publishShielded(entry(A, 10L, T0.plusSeconds(30)));
    SagaDeadLetterEntry e = store.findBySaga(A).getFirst();
    assertEquals(1, store.findBySaga(A).size());
    assertEquals("java.lang.RuntimeException", e.errorType());
    assertEquals(T0.plusSeconds(30), e.faultedAt());
    assertEquals(T0, e.firstFaultedAt());
  }

  /**
   * The named key carries the saga type: a hold beside another type's entry at the same saga id and
   * offset writes its own entry and leaves the other type's entry exactly as stored.
   */
  @Test
  public void publishShieldedIfAbsent_besideAnotherTypesEntryAtTheKey_writesItsOwn_keepsTheOther() {
    row(A, SagaStatus.RUNNING);
    store.publish(foreignEntry(A, 10L)); // the other type's poison: RuntimeException "boom" at T0
    assertInstanceOf(
        HoldResult.Written.class,
        store.publishShieldedIfAbsent(held(A, TYPE, 10L, T0.plusSeconds(5))));
    assertEquals(2, store.findBySaga(A).size());
    SagaDeadLetterEntry own = entryOf(A, TYPE, 10L);
    assertEquals("org.streamrune.runtime.SagaSkippedWhileFaultedException", own.errorType());
    assertEquals(T0.plusSeconds(5), own.faultedAt());
    SagaDeadLetterEntry other = entryOf(A, OTHER, 10L);
    assertEquals("java.lang.RuntimeException", other.errorType());
    assertEquals("boom", other.errorMessage());
    assertEquals(T0, other.faultedAt());
    assertTrue(shield(A), "the hold shields its own type's row");
  }

  /**
   * With both types stored at the key, a hold keeps and hands back its own type's entry, never the
   * other type's — whichever type holds, and whichever entry was stored first.
   */
  @Test
  public void publishShieldedIfAbsent_withBothTypesStoredAtTheKey_handsBackItsOwnTypesEntry() {
    row(A, SagaStatus.RUNNING);
    store.publishShielded(entry(A, 10L, T0.plusSeconds(1))); // this type's poison
    store.publish(held(A, OTHER, 10L, T0.plusSeconds(2))); // the other type's newer hold
    SagaDeadLetterEntry kept =
        assertInstanceOf(
                HoldResult.Kept.class,
                store.publishShieldedIfAbsent(held(A, TYPE, 10L, T0.plusSeconds(3))))
            .entry();
    assertEquals(TYPE, kept.sagaType());
    assertEquals("java.lang.RuntimeException", kept.errorType());
    assertEquals(T0.plusSeconds(1), kept.faultedAt());
    SagaDeadLetterEntry keptOther =
        assertInstanceOf(
                HoldResult.Kept.class,
                store.publishShieldedIfAbsent(held(A, OTHER, 10L, T0.plusSeconds(4))))
            .entry();
    assertEquals(OTHER, keptOther.sagaType());
    assertEquals(T0.plusSeconds(2), keptOther.faultedAt());
    assertEquals(2, store.findBySaga(A).size());
    assertEquals(
        "org.streamrune.runtime.SagaSkippedWhileFaultedException",
        entryOf(A, OTHER, 10L).errorType());
  }

  /**
   * Two saga types at the same saga id and offset keep two entries: a publish of one never replaces
   * the other's, and a refresh of one changes only its own.
   */
  @Test
  public void publish_twoTypesAtTheSameSagaAndOffset_keepTwoEntries_aRefreshTouchesOnlyItsOwn() {
    store.publish(entry(A, 10L, T0));
    store.publish(foreignEntry(A, 10L));
    store.establishFirstReplayAnchor(A, OTHER, GlobalOffset.of(10L), T0.plusSeconds(7));
    store.publish(
        new SagaDeadLetterEntry(
            A,
            TYPE,
            GlobalOffset.of(10L),
            EventType.of("Evt"),
            "x.Again",
            "again",
            T0.plusSeconds(60)));
    assertEquals(2, store.findBySaga(A).size());
    assertEquals(2, store.findAll(10).size());
    SagaDeadLetterEntry own = entryOf(A, TYPE, 10L);
    assertEquals("x.Again", own.errorType());
    assertEquals(T0.plusSeconds(60), own.faultedAt());
    assertEquals(T0, own.firstFaultedAt());
    assertNull(own.firstReplayStartedAt(), "the other type's anchor is not this type's");
    SagaDeadLetterEntry other = entryOf(A, OTHER, 10L);
    assertEquals("java.lang.RuntimeException", other.errorType());
    assertEquals(T0, other.faultedAt());
    assertEquals(T0.plusSeconds(7), other.firstReplayStartedAt());
  }

  /**
   * At a saga id and offset both types hold, the anchor write and the discard reach only their own
   * type's entry, and the other type's entry does not count for this type's shield.
   */
  @Test
  public void discardAnchorAndClear_atASagaAndOffsetBothTypesHold_reachOnlyTheirOwnType() {
    row(A, SagaStatus.RUNNING);
    store.publishShielded(entry(A, 10L, T0));
    store.publish(foreignEntry(A, 10L));
    store.establishFirstReplayAnchor(A, TYPE, GlobalOffset.of(10L), T0.plusSeconds(3));
    assertEquals(T0.plusSeconds(3), entryOf(A, TYPE, 10L).firstReplayStartedAt());
    assertNull(entryOf(A, OTHER, 10L).firstReplayStartedAt());

    assertFalse(store.clearShieldIfDrained(A, TYPE), "this type's entry holds the shield");
    assertTrue(store.discard(A, TYPE, GlobalOffset.of(10L)));
    assertFalse(store.discard(A, TYPE, GlobalOffset.of(10L)), "already gone");
    assertEquals(OTHER, store.findBySaga(A).getFirst().sagaType());
    assertEquals(1, store.findBySaga(A).size());
    assertTrue(
        store.clearShieldIfDrained(A, TYPE), "the other type's entry is not this type's backlog");
    assertTrue(store.discard(A, OTHER, GlobalOffset.of(10L)));
    assertTrue(store.findBySaga(A).isEmpty());
  }

  /**
   * The discard and the anchor write address one entry by its key: a named entry by saga id, type
   * and offset, a null-saga entry by type and offset. Neither reaches another saga's entry, another
   * offset's, another type's, or the entry of the other shape at the same type and offset.
   */
  @Test
  public void discardAndAnchor_reachOnlyTheEntryAtTheirKey_namedAndNullSaga() {
    SagaId b = SagaId.of("dl-saga-b");
    GlobalOffset ten = GlobalOffset.of(10L);
    GlobalOffset eleven = GlobalOffset.of(11L);
    store.publish(entry(A, 10L, T0));
    store.publish(entry(b, 10L, T0)); // another saga, same type and offset
    store.publish(entry(A, 11L, T0)); // the same saga, another offset
    store.publish(entry(null, 10L, T0)); // no saga, same type and offset
    store.publish(entry(null, 11L, T0)); // no saga, another offset
    store.publish(foreignEntry(null, 10L)); // no saga, another type, same offset

    store.establishFirstReplayAnchor(A, TYPE, ten, T0.plusSeconds(1));
    assertEquals(T0.plusSeconds(1), entryOf(A, TYPE, 10L).firstReplayStartedAt());
    assertNull(entryOf(b, TYPE, 10L).firstReplayStartedAt());
    assertNull(entryOf(A, TYPE, 11L).firstReplayStartedAt());
    assertNull(store.findNullSagaEntry(TYPE, ten).orElseThrow().firstReplayStartedAt());

    store.establishFirstReplayAnchor(null, TYPE, ten, T0.plusSeconds(2));
    assertEquals(
        T0.plusSeconds(2), store.findNullSagaEntry(TYPE, ten).orElseThrow().firstReplayStartedAt());
    assertNull(store.findNullSagaEntry(TYPE, eleven).orElseThrow().firstReplayStartedAt());
    assertNull(store.findNullSagaEntry(OTHER, ten).orElseThrow().firstReplayStartedAt());
    assertNull(entryOf(b, TYPE, 10L).firstReplayStartedAt());

    assertTrue(store.discard(A, TYPE, ten));
    assertEquals(1, store.findBySaga(b).size());
    assertEquals(11L, store.findBySaga(A).getFirst().eventOffset().value());
    assertEquals(1, store.findBySaga(A).size());
    assertTrue(store.findNullSagaEntry(TYPE, ten).isPresent());

    assertTrue(store.discard(null, TYPE, ten));
    assertTrue(store.findNullSagaEntry(TYPE, ten).isEmpty());
    assertTrue(store.findNullSagaEntry(TYPE, eleven).isPresent());
    assertTrue(store.findNullSagaEntry(OTHER, ten).isPresent());
    assertEquals(1, store.findBySaga(b).size());
  }

  /**
   * Retention judges each of two types' entries at one saga id and offset by its own type's row:
   * this type's entry under a healthy unshielded row is pruned, the other type's entry, whose type
   * has no row, is the row-less residual and stays.
   */
  @Test
  public void deleteOlderThan_twoTypesAtTheSameSagaAndOffset_judgesEachByItsOwnRow() {
    row(A, SagaStatus.RUNNING);
    store.publish(entry(A, 10L, T0));
    store.publish(foreignEntry(A, 10L));
    assertEquals(1L, store.countFaultedBacklog());
    assertEquals(1, store.deleteOlderThan(T0.plus(Duration.ofDays(30)), StopSignal.NEVER));
    assertEquals(OTHER, store.findBySaga(A).getFirst().sagaType());
    assertEquals(1, store.findBySaga(A).size());
  }

  /** The one entry of {@code type} stored for {@code sagaId} at {@code offset}. */
  private SagaDeadLetterEntry entryOf(SagaId sagaId, SagaType type, long offset) {
    List<SagaDeadLetterEntry> found =
        store.findBySaga(sagaId).stream()
            .filter(e -> e.sagaType().equals(type) && e.eventOffset().value() == offset)
            .toList();
    assertEquals(1, found.size(), "one entry of the type at the key");
    return found.getFirst();
  }

  /**
   * Publishing a shielded entry if absent records an entry whose owner has no row, and rejects a
   * null saga.
   */
  @Test
  public void publishShieldedIfAbsent_absentOwnerRow_recordsTheEntry_andRejectsANullSaga() {
    var rowless = SagaId.of("dl-rowless-held");
    assertInstanceOf(
        HoldResult.Written.class, store.publishShieldedIfAbsent(held(rowless, TYPE, 11L, T0)));
    assertInstanceOf(
        HoldResult.Kept.class,
        store.publishShieldedIfAbsent(held(rowless, TYPE, 11L, T0.plusSeconds(1))));
    assertEquals(1, store.findBySaga(rowless).size());
    assertTrue(sagaStore.load(rowless, TYPE, ContractState.class).isEmpty());
    assertThrows(IllegalArgumentException.class, () -> store.publishShieldedIfAbsent(null));
    assertThrows(
        IllegalArgumentException.class,
        () -> store.publishShieldedIfAbsent(held(null, TYPE, 12L, T0)));
    assertTrue(store.findAll(10).stream().noneMatch(e -> e.eventOffset().value() == 12L));
  }

  /**
   * A hold of an event its owner row has applied records nothing — neither entry nor shield — and
   * says so; a later event is recorded as usual.
   */
  @Test
  public void publishShieldedIfAbsent_anEventTheRowHasApplied_writesNothing() {
    row(A, SagaStatus.RUNNING);
    sagaStore.applyEvent(
        A,
        TYPE,
        new ContractState(SagaStatus.RUNNING, "applied"),
        SagaStatus.RUNNING,
        1L,
        SagaStore.AppliedEvent.live(GlobalOffset.of(10L)));

    HoldResult applied = store.publishShieldedIfAbsent(held(A, TYPE, 10L, T0));
    assertEquals(
        10L, assertInstanceOf(HoldResult.AlreadyApplied.class, applied).lastAppliedOffset());
    assertInstanceOf(
        HoldResult.AlreadyApplied.class, store.publishShieldedIfAbsent(held(A, TYPE, 9L, T0)));
    assertTrue(store.findBySaga(A).isEmpty(), "no entry for an applied event");
    assertFalse(shield(A), "no shield either");

    assertInstanceOf(
        HoldResult.Written.class, store.publishShieldedIfAbsent(held(A, TYPE, 11L, T0)));
    assertEquals(1, store.findBySaga(A).size());
    assertTrue(shield(A));
  }

  /**
   * The faulted backlog counts the named entries of shielded, faulted or absent owners, and the
   * resolved null-saga entries.
   */
  @Test
  public void countFaultedBacklog_countsShieldedOrFaultedOwners_rowlessNamed_andResolvedNull() {
    row(A, SagaStatus.RUNNING);
    store.publish(entry(A, 10L, T0)); // healthy, unshielded: not counted
    assertEquals(0L, store.countFaultedBacklog());
    sagaStore.setDeadLetterPending(A, TYPE, true);
    assertEquals(1L, store.countFaultedBacklog());
    store.publish(entry(SagaId.of("dl-rowless"), 12L, T0)); // row-less named: counted
    store.publish(entry(null, 13L, T0)); // unresolved: not counted
    assertEquals(2L, store.countFaultedBacklog());
    store.setResolvedTarget(TYPE, GlobalOffset.of(13L), A); // resolved: counted
    assertEquals(3L, store.countFaultedBacklog());
  }

  /**
   * The convenience constructor of an entry defaults its first fault to the fault instant, and its
   * anchor and target to none.
   */
  @Test
  public void entry_convenienceConstructors_defaultFirstFaultedAtToFaultedAt() {
    SagaDeadLetterEntry e = entry(A, 10L, T0);
    assertEquals(T0, e.firstFaultedAt());
    assertNull(e.firstReplayStartedAt());
    assertNull(e.targetSagaId());
  }

  /**
   * Two concurrent holds of one event write it once: exactly one is Written, the rest Kept.
   *
   * @throws Exception if a thread or a store call fails
   */
  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  public void concurrentHoldsOfOneEventWriteItOnce() throws Exception {
    row(A, SagaStatus.RUNNING);
    int threads = 8;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int round = 0; round < 5; round++) {
        long offset = 100 + round;
        CyclicBarrier start = new CyclicBarrier(threads);
        List<Future<HoldResult>> futures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
          Instant at = T0.plusSeconds(t);
          futures.add(
              pool.submit(
                  () -> {
                    start.await();
                    return store.publishShieldedIfAbsent(held(A, TYPE, offset, at));
                  }));
        }
        List<HoldResult> results = new ArrayList<>();
        for (Future<HoldResult> future : futures) {
          results.add(future.get());
        }

        assertEquals(
            1, results.stream().filter(r -> r instanceof HoldResult.Written).count(), "written");
        assertEquals(
            threads - 1,
            results.stream().filter(r -> r instanceof HoldResult.Kept).count(),
            "kept");
        assertEquals(
            1, store.findBySaga(A).stream().filter(e -> e.eventOffset().value() == offset).count());
      }
    } finally {
      pool.shutdownNow();
    }
  }

  /** A {@code findAll} whose limit is not positive is refused before any I/O, on every store. */
  @Test
  public void findAll_rejectsANonPositiveLimit() {
    store.publish(entry(A, 10L, T0));

    assertThrows(IllegalArgumentException.class, () -> store.findAll(0));
    assertThrows(IllegalArgumentException.class, () -> store.findAll(-1));
    assertEquals(1, store.findAll(1).size());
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
    SagaDeadLetterStore failing = storeWithFailingStorage(kind);
    assertStoreFailure(kind, "publish", () -> failing.publish(entry(A, 10L, T0)));
    assertStoreFailure(kind, "publishShielded", () -> failing.publishShielded(entry(A, 11L, T0)));
    assertStoreFailure(
        kind, "publishShieldedIfAbsent", () -> failing.publishShieldedIfAbsent(entry(A, 12L, T0)));
    assertStoreFailure(kind, "findAll", () -> failing.findAll(10));
    assertStoreFailure(kind, "findBySaga", () -> failing.findBySaga(A));
    assertStoreFailure(kind, "discard", () -> failing.discard(A, TYPE, GlobalOffset.of(10L)));
    assertStoreFailure(
        kind,
        "establishFirstReplayAnchor",
        () -> failing.establishFirstReplayAnchor(A, TYPE, GlobalOffset.of(10L), T0));
    assertStoreFailure(
        kind, "setResolvedTarget", () -> failing.setResolvedTarget(TYPE, GlobalOffset.of(10L), A));
    assertStoreFailure(kind, "clearShieldIfDrained", () -> failing.clearShieldIfDrained(A, TYPE));
    assertStoreFailure(
        kind, "deleteOlderThan", () -> failing.deleteOlderThan(T0, StopSignal.NEVER));
    assertStoreFailure(kind, "countFaultedBacklog", failing::countFaultedBacklog);
  }
}
