package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.projection.PartitionPage;
import org.streamrune.core.projection.StreamPartition;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * Verifies the {@link EventStore} default methods fail fast instead of silently dropping the
 * snapshot schema version they promise to honor.
 */
class EventStoreDefaultMethodsTest {

  private static final AggregateType TYPE = AggregateType.of("cart");

  /** Minimal implementation that overrides only the abstract methods. */
  private static class MinimalEventStore implements EventStore {

    boolean loadCalled;

    @Override
    public AggregateHistory load(StreamId streamId) {
      loadCalled = true;
      return new AggregateHistory(null, List.of(), Version.initial(), Version.initial());
    }

    @Override
    public AppendResult append(
        StreamId streamId, List<EventEnvelope> events, Version expectedVersion) {
      throw new UnsupportedOperationException();
    }

    /** The saves the defaults delegate here: snapshot version and purge generation. */
    final List<String> saves = new java.util.ArrayList<>();

    /** What the purge-aware save answers. */
    boolean stored = true;

    @Override
    public boolean saveSnapshot(
        StreamId streamId,
        Version version,
        AggregateState state,
        int snapshotVersion,
        long snapshotPurgeGeneration) {
      saves.add(snapshotVersion + "/" + snapshotPurgeGeneration);
      return stored;
    }

    @Override
    public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
      return List.of();
    }

    @Override
    public List<EventEnvelope> readStream(StreamId streamId, Version afterVersion, int maxCount) {
      return List.of();
    }
  }

  private record DummyState() implements AggregateState {}

  @Test
  void versionedLoadDefault_delegatesWhenNoVersionCheckRequested() {
    var store = new MinimalEventStore();
    var history = store.load(StreamId.of(TYPE, AggregateId.of("s1")), 0);
    assertNotNull(history);
    assertTrue(store.loadCalled, "expectedSnapshotVersion == 0 must delegate to load(streamId)");
  }

  @Test
  void versionedLoadDefault_failsFastInsteadOfSkippingTheVersionCheck() {
    var store = new MinimalEventStore();
    var ex =
        assertThrows(
            UnsupportedOperationException.class,
            () -> store.load(StreamId.of(TYPE, AggregateId.of("s1")), 2));
    assertTrue(ex.getMessage().contains("snapshot schema versioning"), ex.getMessage());
    assertFalse(
        store.loadCalled, "the default must not silently return a possibly stale-schema snapshot");
  }

  @Test
  void versionedLoadDefault_rejectsExpectedSnapshotVersionBelowIgnoreSnapshot() {
    // IGNORE_SNAPSHOT (-1) is now a reserved, valid value — only values BELOW it (-2 and
    // lower) are rejected.
    var store = new MinimalEventStore();
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> store.load(StreamId.of(TYPE, AggregateId.of("s1")), -2));
    assertTrue(
        ex.getMessage()
            .contains("expectedSnapshotVersion must be >= " + EventStore.IGNORE_SNAPSHOT),
        ex.getMessage());
    assertFalse(store.loadCalled, "a rejected argument must not trigger a load");
  }

  @Test
  void versionedLoadDefault_ignoreSnapshotDelegatesLikeZero() {
    // SnapshotPolicy.never() (the DEFAULT policy VirtualThreadCommandBus uses) drives
    // every load through IGNORE_SNAPSHOT, so an implementation that never overrides this method —
    // and therefore has no real snapshot storage to begin with, so load(streamId) never returns a
    // snapshot anyway — must keep working out of the box, exactly as it already did for 0. Only an
    // implementation that DOES store snapshots (and so already overrides this method for >= 1)
    // needs to give IGNORE_SNAPSHOT its real, snapshot-skipping meaning.
    var store = new MinimalEventStore();
    var history = store.load(StreamId.of(TYPE, AggregateId.of("s1")), EventStore.IGNORE_SNAPSHOT);
    assertNotNull(history);
    assertTrue(store.loadCalled, "IGNORE_SNAPSHOT must delegate to load(streamId) by default");
  }

  @Test
  void unversionedSaveSnapshotDefault_savesAtSchemaVersionOneAndGenerationZero() {
    var store = new MinimalEventStore();
    store.saveSnapshot(StreamId.of(TYPE, AggregateId.of("s1")), new Version(3), new DummyState());
    assertEquals(List.of("1/0"), store.saves);
  }

  /**
   * Schema version 0 is the load's skip-the-check value: the default refuses it before the store.
   */
  @Test
  void versionedSaveSnapshotDefault_refusesSchemaVersionZero_beforeReachingTheStore() {
    var store = new MinimalEventStore();
    var stream = StreamId.of(TYPE, AggregateId.of("s1"));
    var refused =
        assertThrows(
            IllegalArgumentException.class,
            () -> store.saveSnapshot(stream, new Version(3), new DummyState(), 0));
    assertTrue(refused.getMessage().contains("snapshotVersion must be >= 1"));
    assertEquals(List.of(), store.saves);
  }

  @Test
  void versionedSaveSnapshotDefault_savesAtGenerationZero() {
    var store = new MinimalEventStore();
    store.saveSnapshot(
        StreamId.of(TYPE, AggregateId.of("s1")), new Version(3), new DummyState(), 2);
    assertEquals(List.of("2/0"), store.saves);
  }

  /**
   * A save at generation 0 that the store refuses means a forget purged the stream's snapshot: the
   * void overloads say so instead of returning as if the snapshot were stored.
   */
  @Test
  void versionedSaveSnapshotDefault_throwsWhenTheStoreRefusesBecauseOfAPurge() {
    var store = new MinimalEventStore();
    store.stored = false;
    var stream = StreamId.of(TYPE, AggregateId.of("s1"));
    var ex =
        assertThrows(
            IllegalStateException.class,
            () -> store.saveSnapshot(stream, new Version(3), new DummyState(), 2));
    assertTrue(ex.getMessage().contains("purged by a GDPR forget"), ex.getMessage());
    assertTrue(ex.getMessage().contains("snapshotPurgeGeneration()"), ex.getMessage());
    assertThrows(
        IllegalStateException.class,
        () -> store.saveSnapshot(stream, new Version(3), new DummyState()));
  }

  @Test
  void lastGlobalOffsetDefault_throwsUnsupportedOperation() {
    var store = new MinimalEventStore();
    var ex = assertThrows(UnsupportedOperationException.class, store::lastGlobalOffset);
    assertTrue(ex.getMessage().contains("lastGlobalOffset"), ex.getMessage());
  }

  // --- AppendResult ---

  @Test
  void appendResult_rejectsNullGlobalOffsets() {
    assertThrows(
        IllegalArgumentException.class, () -> new EventStore.AppendResult(null, Version.initial()));
  }

  @Test
  void appendResult_rejectsNullFinalVersion() {
    assertThrows(
        IllegalArgumentException.class, () -> new EventStore.AppendResult(List.of(), null));
  }

  @Test
  void appendResult_copiesGlobalOffsetsDefensively() {
    var mutable = new java.util.ArrayList<GlobalOffset>();
    mutable.add(GlobalOffset.of(1));
    var result = new EventStore.AppendResult(mutable, new Version(1));
    mutable.add(GlobalOffset.of(2));
    assertEquals(List.of(GlobalOffset.of(1)), result.globalOffsets());
    assertThrows(
        UnsupportedOperationException.class, () -> result.globalOffsets().add(GlobalOffset.of(3)));
  }

  // --- IdempotentAppendResult ---

  @Test
  void idempotentAppendResult_rejectsNullGlobalOffsets() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new EventStore.IdempotentAppendResult(null, Version.initial(), false));
  }

  @Test
  void idempotentAppendResult_rejectsNullFinalVersion() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new EventStore.IdempotentAppendResult(List.of(), null, false));
  }

  @Test
  void idempotentAppendResult_copiesGlobalOffsetsDefensively() {
    var mutable = new java.util.ArrayList<GlobalOffset>();
    mutable.add(GlobalOffset.of(5));
    var result = new EventStore.IdempotentAppendResult(mutable, new Version(2), false);
    mutable.add(GlobalOffset.of(99));
    assertEquals(List.of(GlobalOffset.of(5)), result.globalOffsets());
    assertThrows(
        UnsupportedOperationException.class, () -> result.globalOffsets().add(GlobalOffset.of(1)));
  }

  @Test
  void idempotentAppendResult_alreadyApplied_flagPreserved() {
    var fresh = new EventStore.IdempotentAppendResult(List.of(), Version.initial(), false);
    var replay = new EventStore.IdempotentAppendResult(List.of(), Version.initial(), true);
    assertFalse(fresh.alreadyApplied());
    assertTrue(replay.alreadyApplied());
  }

  @Test
  void appendWithKeyDefault_throwsUnsupportedOperation() {
    var store = new MinimalEventStore();
    var ex =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                store.appendWithKey(
                    StreamId.of(TYPE, AggregateId.of("s1")),
                    List.of(),
                    Version.initial(),
                    org.streamrune.core.types.IdempotencyKey.of("test-key"),
                    "com.example.Cmd"));
    assertTrue(ex.getMessage().contains("command inbox"), ex.getMessage());
  }

  // ---------------------------------------------------------------------------------------------
  // The saga forward fence
  // ---------------------------------------------------------------------------------------------

  /** A keyed store that overrides only the five-argument append, as test doubles do. */
  private static final class KeyedOnlyEventStore implements EventStore {

    final List<IdempotencyKey> appendedKeys = new java.util.ArrayList<>();

    @Override
    public IdempotentAppendResult appendWithKey(
        StreamId streamId,
        List<EventEnvelope> events,
        Version expectedVersion,
        IdempotencyKey idempotencyKey,
        String commandType) {
      appendedKeys.add(idempotencyKey);
      return new IdempotentAppendResult(List.of(), expectedVersion, false);
    }

    @Override
    public AggregateHistory load(StreamId streamId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public AppendResult append(
        StreamId streamId, List<EventEnvelope> events, Version expectedVersion) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void saveSnapshot(StreamId streamId, Version version, AggregateState state) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean saveSnapshot(
        StreamId streamId,
        Version version,
        AggregateState state,
        int snapshotVersion,
        long snapshotPurgeGeneration) {
      throw new UnsupportedOperationException("this test store keeps no snapshots");
    }

    @Override
    public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
      return List.of();
    }

    @Override
    public List<EventEnvelope> readStream(StreamId streamId, Version afterVersion, int maxCount) {
      return List.of();
    }
  }

  private static final SagaOrigin FORWARD_OF =
      SagaOrigin.dispatchedBy(SagaType.of("orders.fulfillment"), SagaId.of("saga-1"));

  @Test
  void appendWithKeyWithoutAForwardOrigin_delegatesToTheFiveArgumentMethod() {
    var store = new KeyedOnlyEventStore();
    var result =
        store.appendWithKey(
            StreamId.of(TYPE, AggregateId.of("s1")),
            List.of(),
            Version.initial(),
            IdempotencyKey.of("k-1"),
            "Cmd",
            null);

    assertEquals(List.of(IdempotencyKey.of("k-1")), store.appendedKeys);
    assertFalse(result.alreadyApplied());
  }

  @Test
  void appendWithKeyWithAForwardOrigin_isUnsupportedByDefault() {
    var store = new KeyedOnlyEventStore();
    var ex =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                store.appendWithKey(
                    StreamId.of(TYPE, AggregateId.of("s1")),
                    List.of(),
                    Version.initial(),
                    IdempotencyKey.of("k-1"),
                    "Cmd",
                    FORWARD_OF));
    assertEquals(
        KeyedOnlyEventStore.class.getName()
            + " cannot fence a saga's forward command: it reports no saga rows to read"
            + " (sagaFenceStorageIdentity() is null)",
        ex.getMessage());
    assertTrue(store.appendedKeys.isEmpty(), "nothing is appended unfenced");
  }

  @Test
  void sagaFenceStorageIdentity_isNullByDefault() {
    assertNull(new KeyedOnlyEventStore().sagaFenceStorageIdentity());
    assertNull(new MinimalEventStore().sagaFenceStorageIdentity());
  }

  @Test
  void theReadOfOnePartitionReturnsItsEventsAndTheEndOfWhatItRead() {
    var partition = new StreamPartition(2, 0);
    List<StreamId> streams = new ArrayList<>();
    for (int i = 0; streams.size() < 2; i++) {
      StreamId stream = StreamId.of(TYPE, AggregateId.of("cart-" + i));
      if (partition.contains(stream) == streams.isEmpty()) {
        streams.add(stream);
      }
    }
    List<EventEnvelope> events = List.of(stored(3, streams.get(0)), stored(7, streams.get(1)));
    EventStore store =
        new MinimalEventStore() {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
            return events.stream()
                .filter(e -> e.globalOffset().value() > afterOffset.value())
                .limit(maxCount)
                .toList();
          }
        };

    PartitionPage page = store.readGlobalStream(GlobalOffset.initial(), 10, partition);

    assertEquals(List.of(events.getFirst()), page.events());
    assertEquals(GlobalOffset.of(7), page.scannedTo(), "the event of the other partition counts");
    assertFalse(page.drained(), "only a read that finds nothing is at the end");
    assertEquals(
        new PartitionPage(List.of(), GlobalOffset.of(7), true),
        store.readGlobalStream(page.scannedTo(), 10, partition));
    assertEquals(
        new PartitionPage(List.of(), GlobalOffset.initial(), false),
        store.readGlobalStream(GlobalOffset.initial(), 0, partition));
  }

  private record CartEvent() implements DomainEvent {}

  private static EventEnvelope stored(long offset, StreamId stream) {
    return new EventEnvelope(
        GlobalOffset.of(offset),
        stream,
        new Version(1),
        new EventType("CartEvent"),
        new CartEvent(),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("partitioned-read"),
            null,
            null,
            Instant.EPOCH));
  }
}
