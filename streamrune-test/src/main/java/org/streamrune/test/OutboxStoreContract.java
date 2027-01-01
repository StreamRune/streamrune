package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.StopSignal;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxOrderingViolationException;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.SpanId;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.TraceId;

/**
 * The ordering-mode contract every {@link OutboxStore} must honour. Run by {@code
 * InMemoryOutboxStoreContractTest} and {@code PostgresOutboxStoreContractTest}, so the two shipped
 * stores cannot diverge in outcome: every status transition, both modes' head rules, the delete
 * guard (delete refuses FAILED), retention (never deletes FAILED), the strict null-aggregate
 * rejection, the refusal of an entry a backend cannot store, position-preserving replay, the
 * audited skip, the blockage sample, the read-only lookups, the trace link an entry carries, and
 * entry ids, payload types and skip operators as long as core allows ({@value
 * OutboxEntryId#MAX_LENGTH}, {@value OutboxEntry#MAX_PAYLOAD_TYPE_LENGTH} and {@value
 * OutboxStore#MAX_SKIPPED_BY_LENGTH} characters, counted in code points) stored and read back
 * unchanged, and a longer operator refused before anything is written. Cases where the mode matters
 * exist once per mode and share a helper, so a reader sees both behaviours side by side. {@link
 * OutboxStoreValueContract} holds the payloads with half of a surrogate pair.
 */
public abstract class OutboxStoreContract {

  /** Creates the contract suite. A subclass supplies the store under test. */
  public OutboxStoreContract() {}

  /**
   * A fresh, empty store enforcing {@code mode}.
   *
   * @param mode the ordering mode of the store
   * @return a new store enforcing the mode
   */
  protected abstract OutboxStore newStore(OutboxOrderingMode mode);

  /**
   * A second relay over the SAME data as {@code store}, enforcing {@code mode} — the operational
   * event of restarting a channel with a different mode over one table.
   *
   * @param store the store whose data the new store reads
   * @param mode the ordering mode of the new store
   * @return a store over the same data, enforcing the mode
   */
  protected abstract OutboxStore sameDataWithMode(OutboxStore store, OutboxOrderingMode mode);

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
  protected OutboxStore storeWithFailingStorage(StorageFailure kind) {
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

  /** The first aggregate of the cases. */
  protected static final StreamId A = StreamId.of(AggregateType.of("agg"), AggregateId.of("agg-A"));

  /** The second aggregate of the cases. */
  protected static final StreamId B = StreamId.of(AggregateType.of("agg"), AggregateId.of("agg-B"));

  /** The same id value as {@link #A}, under another aggregate type: a different stream. */
  protected static final StreamId A_OTHER_TYPE =
      StreamId.of(AggregateType.of("other"), AggregateId.of("agg-A"));

  /**
   * An entry that is pending, in the given stream.
   *
   * @param id the id of the entry
   * @param stream the stream of the entry
   * @return the pending entry
   */
  protected static OutboxEntry pending(String id, StreamId stream) {
    return OutboxEntry.pending(OutboxEntryId.of(id), "{\"k\":1}", "Event", stream);
  }

  /**
   * An entry that is pending, with no aggregate.
   *
   * @param id the id of the entry
   * @return the pending entry with no stream
   */
  protected static OutboxEntry pendingFree(String id) {
    return OutboxEntry.pending(OutboxEntryId.of(id), "{\"k\":1}", "Event");
  }

  /**
   * Claims up to 100 pending entries and returns their ids.
   *
   * @param store the store to read
   * @return the ids of the claimed entries, in the order they are loaded
   */
  protected static List<String> claimIds(OutboxStore store) {
    return store.loadPending(100).stream().map(e -> e.id().value()).toList();
  }

  /**
   * Returns the status of the entry with the given id.
   *
   * @param store the store to read
   * @param id the id of the entry
   * @return the status of the entry
   */
  protected static OutboxStatus statusOf(OutboxStore store, String id) {
    return store.findById(OutboxEntryId.of(id)).orElseThrow().status();
  }

  /**
   * Claims {@code id} (it must be the only claimable row) and marks it terminal FAILED.
   *
   * @param store the store to fail the row in
   * @param id the id of the row to fail
   */
  protected static void failHead(OutboxStore store, String id) {
    assertEquals(List.of(id), claimIds(store), "the head must be the only claimable row");
    assertTrue(store.markFailed(OutboxEntryId.of(id), 10, "poison", store.claimedBy()));
    assertEquals(OutboxStatus.FAILED, statusOf(store, id));
  }

  // ── Values a backend cannot store ──────────────────────────────────────────────────────

  /**
   * An entry whose payload PostgreSQL's {@code jsonb} refuses (U+0000, a number {@code numeric}
   * cannot hold, text that is not JSON) or whose payload type holds U+0000 is refused with {@link
   * UnstorableValueException}, the caller's input, before anything is written, by every store.
   */
  @Test
  public void anEntryABackendCannotStoreIsRefusedAndNothingIsStored() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    List<OutboxEntry> refused =
        List.of(
            OutboxEntry.pending(OutboxEntryId.of("nul"), "{\"a\":\"\\u0000\"}", "T", A),
            OutboxEntry.pending(OutboxEntryId.of("huge"), "{\"a\":1E+200000}", "T", A),
            OutboxEntry.pending(OutboxEntryId.of("text"), "not json", "T", A),
            OutboxEntry.pending(OutboxEntryId.of("type"), "{}", "T\u0000", A));

    for (OutboxEntry entry : refused) {
      assertThrows(UnstorableValueException.class, () -> store.save(entry));
    }

    assertTrue(store.findByStatus(OutboxStatus.PENDING, 10).isEmpty(), "nothing is stored");
    store.save(OutboxEntry.pending(OutboxEntryId.of("ok"), "{\"a\":\"x\"}", "T", A));
    assertEquals(1, store.findByStatus(OutboxStatus.PENDING, 10).size());
  }

  // ── Head-only claim, per mode ──────────────────────────────────────────────────────────

  /** Under strict ordering, a claim returns only the lowest-sequence head of each aggregate. */
  @Test
  public void claimReturnsOnlyTheLowestSeqHeadOfEachAggregate_strict() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    store.save(pending("a1", A));
    store.save(pending("a2", A));
    store.save(pending("b1", B));
    assertEquals(List.of("a1", "b1"), claimIds(store));
    assertTrue(claimIds(store).isEmpty(), "successors are gated behind IN_PROGRESS heads");
    assertTrue(store.markDelivered(OutboxEntryId.of("a1"), store.claimedBy()));
    assertEquals(List.of("a2"), claimIds(store));
  }

  /**
   * Under availability-first ordering, a claim returns the lowest-sequence head of each aggregate
   * and every row with no aggregate.
   */
  @Test
  public void claimReturnsOnlyTheLowestSeqHeadOfEachAggregate_availabilityFirst_freeNullRows() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    store.save(pending("a1", A));
    store.save(pending("a2", A));
    store.save(pendingFree("n1"));
    store.save(pendingFree("n2"));
    // One head per aggregate plus every free null-aggregate row, in seq order.
    assertEquals(List.of("a1", "n1", "n2"), claimIds(store));
  }

  /** A transient failure on the head holds the whole aggregate, in both modes. */
  @Test
  public void transientFailureOnTheHeadHoldsTheWholeAggregate_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("h1", A));
      store.save(pending("h2", A));
      assertEquals(List.of("h1"), claimIds(store), mode.name());
      assertTrue(
          store.markRetry(
              OutboxEntryId.of("h1"), 1, "broker down", Duration.ofHours(1), store.claimedBy()));
      assertTrue(claimIds(store).isEmpty(), mode + ": a backing-off head holds its aggregate");
    }
  }

  /** Once the head is eligible again, it is claimed before its successor, in both modes. */
  @Test
  public void onceTheHeadIsEligibleAgain_itIsClaimedBeforeItsSuccessor_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("h1", A));
      store.save(pending("h2", A));
      assertEquals(List.of("h1"), claimIds(store));
      // A non-positive backoff makes the head immediately eligible again (store clock).
      assertTrue(
          store.markRetry(
              OutboxEntryId.of("h1"), 1, "blip", Duration.ofSeconds(-1), store.claimedBy()));
      assertEquals(List.of("h1"), claimIds(store), mode + ": the head, not its successor");
    }
  }

  // ── The FAILED head: blocks in strict mode, is skipped past in availability-first mode ────

  /** Under strict ordering, a failed head blocks its successors until it is resolved. */
  @Test
  public void failedHead_blocksSuccessors_untilResolved_strict() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    store.save(pending("n0", A));
    store.save(pending("n1", A));
    store.save(pending("n2", A));
    store.save(pending("b1", B));
    assertEquals(List.of("n0", "b1"), claimIds(store));
    assertTrue(store.markDelivered(OutboxEntryId.of("b1"), store.claimedBy()));
    assertTrue(store.markFailed(OutboxEntryId.of("n0"), 10, "poison", store.claimedBy()));
    // Strict mode: a FAILED head keeps every later row of A unclaimable — poll after poll.
    assertTrue(claimIds(store).isEmpty(), "nothing of A while n0 is FAILED");
    assertTrue(claimIds(store).isEmpty(), "still nothing on the next poll");
    assertEquals(OutboxStatus.PENDING, statusOf(store, "n1"));
    assertEquals(OutboxStatus.PENDING, statusOf(store, "n2"));
  }

  /** Two streams that share an id value have independent heads under strict ordering. */
  @Test
  public void twoStreamsSharingAnIdValue_haveIndependentHeads_strict() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    store.save(pending("p1", A));
    store.save(pending("i1", A_OTHER_TYPE));
    store.save(pending("i2", A_OTHER_TYPE));
    assertEquals(List.of("p1", "i1"), claimIds(store), "one head per stream, not per id value");
    assertTrue(store.markFailed(OutboxEntryId.of("p1"), 10, "poison", store.claimedBy()));
    assertTrue(store.markDelivered(OutboxEntryId.of("i1"), store.claimedBy()));
    assertEquals(
        List.of("i2"), claimIds(store), "a FAILED head of one type never blocks another type");
    var sample = store.sampleBlockage();
    assertEquals(1, sample.failedAggregates());
  }

  /** The blockage sample counts two aggregate types that share an id value as two streams. */
  @Test
  public void sampleBlockage_countsTwoTypesSharingAnIdValueAsTwoStreams() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    store.save(pending("p1", A));
    store.save(pending("i1", A_OTHER_TYPE));
    assertEquals(List.of("p1", "i1"), claimIds(store));
    assertTrue(store.markFailed(OutboxEntryId.of("p1"), 10, "p", store.claimedBy()));
    assertTrue(store.markFailed(OutboxEntryId.of("i1"), 10, "p", store.claimedBy()));
    assertEquals(2, store.sampleBlockage().failedAggregates());
  }

  /**
   * Under availability-first ordering, a failed head does not gate its successors, and its replay
   * is delivered after them.
   */
  @Test
  public void failedHead_doesNotGateSuccessors_availabilityFirst_gapAndReorderUntilReplay() {
    // Today's Postgres pin terminalFailedHeadDoesNotGateSuccessors_gapAndReorderUntilReplay, now
    // the documented behaviour of the opt-in mode only.
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    store.save(pending("f5", A));
    store.save(pending("f6", A));
    failHead(store, "f5");
    assertEquals(List.of("f6"), claimIds(store), "f6 is delivered past the FAILED f5 (gap)");
    assertTrue(store.markDelivered(OutboxEntryId.of("f6"), store.claimedBy()));
    assertTrue(store.resetFailedToPending(OutboxEntryId.of("f5")));
    assertEquals(List.of("f5"), claimIds(store), "replay arrives after its successor (reorder)");
  }

  // ── Replay preserves position ───────────────────────────────────────────────────────────

  /**
   * Under strict ordering, a replay returns the head to pending at its original position, before
   * its successors.
   */
  @Test
  public void replay_returnsHeadToPending_atOriginalPosition_deliveredBeforeSuccessors_strict() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    store.save(pending("n0", A));
    store.save(pending("n1", A));
    failHead(store, "n0");
    assertTrue(store.resetFailedToPending(OutboxEntryId.of("n0")));
    var replayed = store.findById(OutboxEntryId.of("n0")).orElseThrow();
    assertEquals(OutboxStatus.PENDING, replayed.status());
    assertEquals(0, replayed.attempts());
    assertNull(replayed.lastError());
    assertNull(replayed.nextRetryAt());
    assertEquals(List.of("n0"), claimIds(store), "the replayed head goes first");
    assertTrue(store.markDelivered(OutboxEntryId.of("n0"), store.claimedBy()));
    assertEquals(List.of("n1"), claimIds(store), "then its successor");
  }

  /** A replay of a row that is not failed returns false, in both modes. */
  @Test
  public void replay_onNonFailed_returnsFalse_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("p1", A));
      assertFalse(store.resetFailedToPending(OutboxEntryId.of("p1")), mode + ": PENDING");
      assertFalse(store.resetFailedToPending(OutboxEntryId.of("absent")), mode + ": absent");
      assertEquals(OutboxStatus.PENDING, statusOf(store, "p1"));
    }
  }

  // ── The audited skip and the delete guard ──────────────────────────────────────

  /** Under strict ordering, a skip releases the successors and records an audit row. */
  @Test
  public void skip_releasesSuccessors_andRecordsAudit_strict() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    store.save(pending("n0", A));
    store.save(pending("n1", A));
    failHead(store, "n0");
    assertTrue(claimIds(store).isEmpty(), "blocked");
    Instant before = Instant.now().minusSeconds(5);

    assertTrue(store.skipFailed(OutboxEntryId.of("n0"), "ops-user", "payload rejected by schema"));

    var skipped = store.findById(OutboxEntryId.of("n0")).orElseThrow();
    assertEquals(OutboxStatus.SKIPPED, skipped.status());
    assertNotNull(skipped.skip(), "a SKIPPED row carries its audit");
    assertEquals("ops-user", skipped.skip().skippedBy());
    assertEquals("payload rejected by schema", skipped.skip().reason());
    assertTrue(skipped.skip().skippedAt().isAfter(before), "skippedAt is the store's now");
    assertNotNull(skipped.processedAt(), "the FAILED timestamp is kept");
    assertEquals(10, skipped.attempts(), "the ladder record is kept");
    assertEquals(List.of("n1"), claimIds(store), "the successor is claimable after the skip");
  }

  /** Ids and payload types of the longest length are stored and read back. */
  @Test
  public void idsAndPayloadTypesOfTheLongestLength_areStoredAndReadBack() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    String asciiId = "i".repeat(OutboxEntryId.MAX_LENGTH);
    String asciiType = "t".repeat(OutboxEntry.MAX_PAYLOAD_TYPE_LENGTH);
    String wideId = "\uD83D\uDE00".repeat(OutboxEntryId.MAX_LENGTH);
    String wideType = "\uD83D\uDE01".repeat(OutboxEntry.MAX_PAYLOAD_TYPE_LENGTH);
    store.save(OutboxEntry.pending(OutboxEntryId.of(asciiId), "{\"k\":1}", asciiType));
    store.save(OutboxEntry.pending(OutboxEntryId.of(wideId), "{\"k\":2}", wideType));

    assertEquals(asciiType, store.findById(OutboxEntryId.of(asciiId)).orElseThrow().payloadType());
    assertEquals(wideType, store.findById(OutboxEntryId.of(wideId)).orElseThrow().payloadType());
    var claimed = store.loadPending(10);
    assertEquals(2, claimed.size());
    for (OutboxEntry entry : claimed) {
      assertTrue(store.markDelivered(entry.id(), store.claimedBy()));
    }
    assertEquals(OutboxStatus.DELIVERED, statusOf(store, asciiId));
    assertEquals(OutboxStatus.DELIVERED, statusOf(store, wideId));
  }

  /** A skip records an operator of the longest length and refuses a longer one. */
  @Test
  public void skip_recordsAnOperatorOfTheLongestLength_andRefusesALongerOne() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    store.save(pending("n0", A));
    store.save(pending("m0", B));
    String ascii = "o".repeat(OutboxStore.MAX_SKIPPED_BY_LENGTH);
    String wide = "\uD83D\uDE00".repeat(OutboxStore.MAX_SKIPPED_BY_LENGTH);
    var claimed = claimIds(store);
    assertEquals(2, claimed.size());
    for (String id : claimed) {
      assertTrue(store.markFailed(OutboxEntryId.of(id), 10, "poison", store.claimedBy()));
    }

    assertThrows(
        IllegalArgumentException.class,
        () -> store.skipFailed(OutboxEntryId.of("n0"), ascii + "o", "too long"));
    assertEquals(OutboxStatus.FAILED, statusOf(store, "n0"), "a refused skip writes nothing");

    assertTrue(store.skipFailed(OutboxEntryId.of("n0"), ascii, "r"));
    assertTrue(store.skipFailed(OutboxEntryId.of("m0"), wide, "r"));
    assertEquals(ascii, store.findById(OutboxEntryId.of("n0")).orElseThrow().skip().skippedBy());
    assertEquals(wide, store.findById(OutboxEntryId.of("m0")).orElseThrow().skip().skippedBy());
  }

  /** Under availability-first ordering, a skip records an audit row and releases nothing. */
  @Test
  public void skip_recordsAudit_releasesNothing_availabilityFirst() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    store.save(pending("n0", A));
    store.save(pending("n1", A));
    failHead(store, "n0");
    assertEquals(List.of("n1"), claimIds(store), "nothing was blocked");
    assertTrue(store.markDelivered(OutboxEntryId.of("n1"), store.claimedBy()));
    assertTrue(store.skipFailed(OutboxEntryId.of("n0"), "ops-user", "never deliverable"));
    assertEquals(OutboxStatus.SKIPPED, statusOf(store, "n0"));
    assertTrue(claimIds(store).isEmpty(), "the skip records the decision; nothing to release");
  }

  /**
   * A skip of a failed row that is not the head marks it skipped and releases nothing, on legacy
   * availability-first data.
   */
  @Test
  public void skip_onNonHeadFailedRow_recordsAudit_releasesNothing_legacyAvailabilityFirstData() {
    // Only AVAILABILITY_FIRST can produce "a PENDING head backing off BELOW a FAILED row": n0
    // fails, n1 is claimed past it and fails too, n0 is replayed and then backs off.
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    store.save(pending("n0", A));
    store.save(pending("n1", A));
    failHead(store, "n0");
    failHead(store, "n1");
    assertTrue(store.resetFailedToPending(OutboxEntryId.of("n0")));
    assertEquals(List.of("n0"), claimIds(store));
    assertTrue(
        store.markRetry(OutboxEntryId.of("n0"), 1, "blip", Duration.ofHours(1), store.claimedBy()));
    assertTrue(claimIds(store).isEmpty(), "n0 backs off and holds A");

    assertTrue(store.skipFailed(OutboxEntryId.of("n1"), "ops-user", "stale"), "n1 is FAILED");

    assertEquals(OutboxStatus.SKIPPED, statusOf(store, "n1"));
    assertEquals(OutboxStatus.PENDING, statusOf(store, "n0"));
    assertTrue(claimIds(store).isEmpty(), "n0 is still the (backing-off) head; nothing released");
  }

  /** A skip of a row that is not failed returns false, in both modes. */
  @Test
  public void skip_onNonFailed_returnsFalse_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("p1", A));
      assertFalse(store.skipFailed(OutboxEntryId.of("p1"), "ops", "r"), mode + ": PENDING");
      assertFalse(store.skipFailed(OutboxEntryId.of("absent"), "ops", "r"), mode + ": absent");
      assertEquals(List.of("p1"), claimIds(store));
      assertFalse(store.skipFailed(OutboxEntryId.of("p1"), "ops", "r"), mode + ": IN_PROGRESS");
      assertTrue(store.markDelivered(OutboxEntryId.of("p1"), store.claimedBy()));
      assertFalse(store.skipFailed(OutboxEntryId.of("p1"), "ops", "r"), mode + ": DELIVERED");
    }
  }

  /**
   * A skip then a replay, or a replay then a skip, leaves exactly one resolution, in both modes.
   */
  @Test
  public void skipThenReplay_andReplayThenSkip_exactlyOneResolutionStands_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("x1", A));
      failHead(store, "x1");
      assertTrue(store.skipFailed(OutboxEntryId.of("x1"), "ops", "r"));
      assertFalse(store.resetFailedToPending(OutboxEntryId.of("x1")), "SKIPPED is terminal");
      assertEquals(OutboxStatus.SKIPPED, statusOf(store, "x1"));

      store.save(pending("x2", B));
      failHead(store, "x2");
      assertTrue(store.resetFailedToPending(OutboxEntryId.of("x2")));
      assertFalse(store.skipFailed(OutboxEntryId.of("x2"), "ops", "r"), "the entry is not FAILED");
      assertEquals(OutboxStatus.PENDING, statusOf(store, "x2"));
    }
  }

  /** A delete refuses a failed row and names skip and replay as the ways out, in both modes. */
  @Test
  public void delete_refusesFailedRow_namesSkipAndReplay_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("n0", A));
      store.save(pending("n1", A));
      failHead(store, "n0");
      var ex =
          assertThrows(
              IllegalStateException.class, () -> store.delete(OutboxEntryId.of("n0")), mode.name());
      assertTrue(ex.getMessage().contains("FAILED"), ex.getMessage());
      assertTrue(
          ex.getMessage().contains("skip") && ex.getMessage().contains("replay"),
          "must name the two audited exits: " + ex.getMessage());
      assertEquals(OutboxStatus.FAILED, statusOf(store, "n0"), "the row is untouched");
      if (mode == OutboxOrderingMode.STRICT_PER_AGGREGATE) {
        assertTrue(claimIds(store).isEmpty(), "n1 stays blocked");
      }
    }
  }

  /** A delete removes a row that is not failed, and an absent id is a no-op, in both modes. */
  @Test
  public void delete_nonFailedRow_removesIt_andAbsentId_isNoop_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("d1", A));
      store.delete(OutboxEntryId.of("d1"));
      assertTrue(store.findById(OutboxEntryId.of("d1")).isEmpty());
      assertTrue(claimIds(store).isEmpty());
      store.delete(OutboxEntryId.of("never-existed")); // no exception
    }
  }

  // ── The strict channel rejects a null aggregate at save time ───────────────────────────

  /**
   * Under strict ordering, saving a row with no aggregate id is rejected, and nothing is inserted.
   */
  @Test
  public void save_nullAggregateId_isRejected_strict_nothingInserted() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    var ex =
        assertThrows(
            OutboxOrderingViolationException.class, () -> store.save(pendingFree("free-1")));
    assertEquals(OutboxEntryId.of("free-1"), ex.entryId());
    assertEquals("Event", ex.payloadType());
    assertTrue(store.findById(OutboxEntryId.of("free-1")).isEmpty(), "nothing persisted");
    assertEquals(0, store.countByStatus(OutboxStatus.PENDING));
  }

  /** Under availability-first ordering, saving a row with no aggregate id is accepted. */
  @Test
  public void save_nullAggregateId_isAccepted_availabilityFirst() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    store.save(pendingFree("free-1"));
    assertEquals(List.of("free-1"), claimIds(store));
  }

  // ── Legacy rows after a mode switch over the same data ─────────────────────────────────

  /** Rows with no aggregate id still drain after a switch to strict ordering. */
  @Test
  public void nullAggregateLegacyRows_stillDrain_afterSwitchToStrict() {
    var af = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    af.save(pendingFree("legacy-1"));
    af.save(pending("a1", A));
    var strict = sameDataWithMode(af, OutboxOrderingMode.STRICT_PER_AGGREGATE);
    assertEquals(OutboxOrderingMode.STRICT_PER_AGGREGATE, strict.orderingMode());
    assertEquals(List.of("legacy-1", "a1"), claimIds(strict), "null_agg still drains in strict");
  }

  /**
   * A failed row below a pending row blocks after a switch to strict ordering, and a skip releases
   * it.
   */
  @Test
  public void failedRowBelowAPendingRow_blocksAfterSwitchToStrict_andIsReleasedBySkip() {
    var af = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    af.save(pending("n0", A));
    af.save(pending("n1", A));
    failHead(af, "n0");
    assertEquals(List.of("n1"), claimIds(af));
    assertTrue(
        af.markRetry(OutboxEntryId.of("n1"), 1, "blip", Duration.ofSeconds(-1), af.claimedBy()));
    var strict = sameDataWithMode(af, OutboxOrderingMode.STRICT_PER_AGGREGATE);
    assertTrue(claimIds(strict).isEmpty(), "n0 FAILED below n1 PENDING now blocks A");
    assertTrue(strict.skipFailed(OutboxEntryId.of("n0"), "ops", "legacy poison"));
    assertEquals(List.of("n1"), claimIds(strict));
  }

  // ── Blockage sample ───────────────────────────────────────────────────────────────────────────

  /**
   * The blockage sample counts the distinct failed aggregates that are not null, and its age covers
   * every failed row.
   */
  @Test
  public void sampleBlockage_countsDistinctNonNullFailedAggregates_ageCoversEveryFailedRow() {
    // Seed under AVAILABILITY_FIRST so a null-aggregate FAILED row can exist; sample under both.
    var af = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    var empty = af.sampleBlockage();
    assertEquals(0, empty.failedAggregates());
    assertNull(empty.oldestFailedAt());
    assertEquals(0, empty.nullAggregateFailed());

    af.save(pending("a1", A));
    af.save(pending("a2", A));
    af.save(pending("b1", B));
    af.save(pendingFree("free-1"));
    assertEquals(List.of("a1", "b1", "free-1"), claimIds(af));
    assertTrue(af.markFailed(OutboxEntryId.of("a1"), 10, "p", af.claimedBy()));
    assertTrue(af.markFailed(OutboxEntryId.of("free-1"), 10, "p", af.claimedBy()));
    assertTrue(af.markDelivered(OutboxEntryId.of("b1"), af.claimedBy()));
    assertEquals(List.of("a2"), claimIds(af)); // AF: a2 past the FAILED a1
    assertTrue(af.markFailed(OutboxEntryId.of("a2"), 10, "p", af.claimedBy()));

    for (var store : List.of(af, sameDataWithMode(af, OutboxOrderingMode.STRICT_PER_AGGREGATE))) {
      var s = store.sampleBlockage();
      assertEquals(1, s.failedAggregates(), "A once (two FAILED rows), the null row not at all");
      assertEquals(1, s.nullAggregateFailed(), "the legacy null-aggregate FAILED row");
      assertNotNull(s.oldestFailedAt(), "the age covers every FAILED row");
      var a1 = store.findById(OutboxEntryId.of("a1")).orElseThrow();
      assertFalse(s.oldestFailedAt().isAfter(a1.processedAt()), "oldest = first FAILED");
    }
  }

  // ── Retention ──────────────────────────────────────────────────────────────────────────

  /** Retention never deletes a failed row, and deletes only aged skipped rows, in both modes. */
  @Test
  public void retention_neverDeletesFailed_deletesAgedSkippedOnly_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("f1", A));
      store.save(pending("s1", B));
      assertEquals(List.of("f1", "s1"), claimIds(store));
      assertTrue(store.markFailed(OutboxEntryId.of("f1"), 10, "p", store.claimedBy()));
      assertTrue(store.markFailed(OutboxEntryId.of("s1"), 10, "p", store.claimedBy()));
      assertTrue(store.skipFailed(OutboxEntryId.of("s1"), "ops", "r"));

      assertEquals(
          0,
          store.deleteSkipped(Instant.now().minusSeconds(3600), StopSignal.NEVER),
          "cutoff in the past");
      assertEquals(
          1,
          store.deleteSkipped(Instant.now().plusSeconds(3600), StopSignal.NEVER),
          "aged SKIPPED pruned");
      assertTrue(store.findById(OutboxEntryId.of("s1")).isEmpty());
      assertEquals(OutboxStatus.FAILED, statusOf(store, "f1"), mode + ": FAILED is never swept");
      assertEquals(1, store.countByStatus(OutboxStatus.FAILED));
    }
  }

  /** Saves {@code count} free rows and claims each; returns their ids, all IN_PROGRESS. */
  private static List<OutboxEntryId> claimFreeRows(OutboxStore store, int count) {
    for (int i = 0; i < count; i++) {
      store.save(pendingFree("bulk-" + i));
    }
    List<OutboxEntryId> claimed = new ArrayList<>();
    List<OutboxEntry> page;
    while (!(page = store.loadPending(500)).isEmpty()) {
      page.forEach(e -> claimed.add(e.id()));
    }
    assertEquals(count, claimed.size(), "every row claimed");
    return claimed;
  }

  /** Retention starts no batch when the stop is already requested, for both deletes. */
  @Test
  public void retention_startsNoBatchWhenTheStopIsAlreadyRequested_bothDeletes() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    store.save(pendingFree("d1"));
    store.save(pendingFree("s1"));
    assertEquals(List.of("d1", "s1"), claimIds(store));
    assertTrue(store.markDelivered(OutboxEntryId.of("d1"), store.claimedBy()));
    assertTrue(store.markFailed(OutboxEntryId.of("s1"), 10, "p", store.claimedBy()));
    assertTrue(store.skipFailed(OutboxEntryId.of("s1"), "ops", "r"));
    Instant cutoff = Instant.now().plusSeconds(3600);
    var stopDelivered = new StopAfterConsultations(0);
    var stopSkipped = new StopAfterConsultations(0);

    assertEquals(0, store.deleteDelivered(cutoff, stopDelivered));
    assertEquals(0, store.deleteSkipped(cutoff, stopSkipped));

    assertEquals(1, stopDelivered.consulted(), "consulted once, before the first batch");
    assertEquals(1, stopSkipped.consulted(), "consulted once, before the first batch");
    assertEquals(OutboxStatus.DELIVERED, statusOf(store, "d1"));
    assertEquals(OutboxStatus.SKIPPED, statusOf(store, "s1"));
  }

  /** The delivered delete stops after the batch in flight, and the next call deletes the rest. */
  @Test
  public void deleteDelivered_stopsAfterTheBatchInFlight_andTheNextCallDeletesTheRest() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    int batch = retentionDeleteBatchSize();
    List<OutboxEntryId> claimed = claimFreeRows(store, batch + 1);
    assertEquals(batch + 1, store.markDeliveredAll(claimed, store.claimedBy()));
    Instant cutoff = Instant.now().plusSeconds(3600);
    var stop = new StopAfterConsultations(1);

    assertEquals(batch, store.deleteDelivered(cutoff, stop), "one whole batch");

    assertEquals(2, stop.consulted(), "consulted before each batch");
    assertEquals(1, store.countByStatus(OutboxStatus.DELIVERED));
    assertEquals(1, store.deleteDelivered(cutoff, StopSignal.NEVER), "the rest");
    assertEquals(0, store.countByStatus(OutboxStatus.DELIVERED));
  }

  /** The skipped delete stops after the batch in flight, and the next call deletes the rest. */
  @Test
  public void deleteSkipped_stopsAfterTheBatchInFlight_andTheNextCallDeletesTheRest() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    int batch = retentionDeleteBatchSize();
    for (OutboxEntryId id : claimFreeRows(store, batch + 1)) {
      assertTrue(store.markFailed(id, 10, "p", store.claimedBy()));
      assertTrue(store.skipFailed(id, "ops", "r"));
    }
    Instant cutoff = Instant.now().plusSeconds(3600);
    var stop = new StopAfterConsultations(1);

    assertEquals(batch, store.deleteSkipped(cutoff, stop), "one whole batch");

    assertEquals(2, stop.consulted(), "consulted before each batch");
    assertEquals(1, store.countByStatus(OutboxStatus.SKIPPED));
    assertEquals(1, store.deleteSkipped(cutoff, StopSignal.NEVER), "the rest");
    assertEquals(0, store.countByStatus(OutboxStatus.SKIPPED));
  }

  /** Retention rejects a null cutoff before it consults the stop, for both deletes. */
  @Test
  public void retention_rejectsANullCutoff_beforeConsultingTheStop_bothDeletes() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);

    assertThrows(NullPointerException.class, () -> store.deleteDelivered(null, () -> true));
    assertThrows(IllegalArgumentException.class, () -> store.deleteSkipped(null, () -> true));
  }

  /** Retention rejects a null stop signal, for both deletes. */
  @Test
  public void retention_rejectsANullStopSignal_bothDeletes() {
    var store = newStore(OutboxOrderingMode.AVAILABILITY_FIRST);
    Instant cutoff = Instant.now().plusSeconds(3600);

    assertThrows(IllegalArgumentException.class, () -> store.deleteDelivered(cutoff, null));
    assertThrows(IllegalArgumentException.class, () -> store.deleteSkipped(cutoff, null));
  }

  // ── Read-only lookups ─────────────────────────────────────────────────────────────────────────

  /** Finding a row by id is read-only, in both modes. */
  @Test
  public void findById_readOnly_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("r1", A));
      var found = store.findById(OutboxEntryId.of("r1")).orElseThrow();
      assertEquals(OutboxStatus.PENDING, found.status(), "a lookup never claims");
      assertEquals(A, found.streamId());
      assertNull(found.skip());
      assertEquals(List.of("r1"), claimIds(store), "still claimable after the lookup");
      assertTrue(store.findById(OutboxEntryId.of("absent")).isEmpty());
    }
  }

  /** Finding by status enumerates the skipped rows, oldest first, in both modes. */
  @Test
  public void findByStatus_enumeratesSkipped_oldestFirst_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("k1", A));
      store.save(pending("k2", B));
      assertEquals(List.of("k1", "k2"), claimIds(store));
      assertTrue(store.markFailed(OutboxEntryId.of("k1"), 10, "p", store.claimedBy()));
      assertTrue(store.markFailed(OutboxEntryId.of("k2"), 10, "p", store.claimedBy()));
      assertTrue(store.skipFailed(OutboxEntryId.of("k2"), "ops", "r"));
      assertTrue(store.skipFailed(OutboxEntryId.of("k1"), "ops", "r"));
      var skipped = store.findByStatus(OutboxStatus.SKIPPED, 10);
      assertEquals(List.of("k1", "k2"), skipped.stream().map(e -> e.id().value()).toList());
      assertTrue(skipped.stream().allMatch(e -> e.skip() != null));
      assertEquals(2, store.countByStatus(OutboxStatus.SKIPPED));
    }
  }

  // ── The link to the trace of the command that wrote the entry ─────────────────────────────────

  /** A link with valid W3C ids. */
  protected static final SpanLink TRACE_LINK =
      new SpanLink(TraceId.of("4bf92f3577b34da6a3ce929d0e0e4736"), SpanId.of("00f067aa0ba902b7"));

  /** A trace link is read back by every lookup and kept by every transition, in both modes. */
  @Test
  public void traceLink_isReadBackByEveryLookup_andKeptByEveryTransition_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(pending("t1", A).withTraceLink(TRACE_LINK));
      store.save(pending("t2", B).withTraceLink(TRACE_LINK));
      store.save(pending("t3", A_OTHER_TYPE));

      var claimed = store.loadPending(100);
      assertEquals(List.of("t1", "t2", "t3"), claimed.stream().map(e -> e.id().value()).toList());
      assertEquals(TRACE_LINK, claimed.getFirst().traceLink(), mode + ": the claim reads it");
      assertSame(SpanLink.NONE, claimed.get(2).traceLink(), mode + ": an entry saved without one");

      assertTrue(
          store.markRetry(
              OutboxEntryId.of("t1"), 1, "blip", Duration.ofSeconds(-1), store.claimedBy()));
      assertEquals(TRACE_LINK, linkOf(store, "t1"), mode + ": markRetry keeps it");
      assertEquals(List.of("t1"), claimIds(store));
      assertTrue(store.markFailed(OutboxEntryId.of("t1"), 10, "poison", store.claimedBy()));
      assertEquals(
          TRACE_LINK,
          store.findByStatus(OutboxStatus.FAILED, 10).getFirst().traceLink(),
          mode + ": findByStatus reads it");
      assertTrue(store.resetFailedToPending(OutboxEntryId.of("t1")));
      assertEquals(TRACE_LINK, linkOf(store, "t1"), mode + ": a replay keeps it");
      assertEquals(1, store.releaseClaims(store.loadPending(100), store.claimedBy()));
      assertEquals(TRACE_LINK, linkOf(store, "t1"), mode + ": releaseClaims keeps it");
      assertEquals(List.of("t1"), claimIds(store));
      assertTrue(store.markFailed(OutboxEntryId.of("t1"), 10, "poison", store.claimedBy()));
      assertTrue(store.skipFailed(OutboxEntryId.of("t1"), "ops", "r"));
      assertEquals(TRACE_LINK, linkOf(store, "t1"), mode + ": a skip keeps it");
      assertTrue(store.markDelivered(OutboxEntryId.of("t2"), store.claimedBy()));
      assertEquals(TRACE_LINK, linkOf(store, "t2"), mode + ": a delivery keeps it");
      assertTrue(store.markDelivered(OutboxEntryId.of("t3"), store.claimedBy()));
      assertSame(SpanLink.NONE, linkOf(store, "t3"), mode + ": no link appears on delivery");
    }
  }

  /**
   * A trace link with ids that are not W3C ids is not stored, and the entry is still delivered, in
   * both modes.
   */
  @Test
  public void
      traceLink_withIdsThatAreNotW3cIds_isNotStored_andTheEntryIsStillDelivered_bothModes() {
    for (var mode : OutboxOrderingMode.values()) {
      var store = newStore(mode);
      store.save(
          pending("m1", A)
              .withTraceLink(new SpanLink(TraceId.of("from-a-header"), SpanId.of("abc"))));

      var claimed = store.loadPending(100);
      assertEquals(List.of("m1"), claimed.stream().map(e -> e.id().value()).toList());
      assertSame(SpanLink.NONE, claimed.getFirst().traceLink(), mode.name());
      assertTrue(store.markDelivered(OutboxEntryId.of("m1"), store.claimedBy()));
      assertSame(SpanLink.NONE, linkOf(store, "m1"), mode.name());
    }
  }

  private static SpanLink linkOf(OutboxStore store, String id) {
    return store.findById(OutboxEntryId.of(id)).orElseThrow().traceLink();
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
    OutboxStore failing = storeWithFailingStorage(kind);
    assertStoreFailure(kind, "save", () -> failing.save(pending("outage-1", A)));
    assertStoreFailure(kind, "loadPending", () -> failing.loadPending(10));
    assertStoreFailure(
        kind,
        "markRetry",
        () ->
            failing.markRetry(
                OutboxEntryId.of("outage-1"),
                1,
                "boom",
                Duration.ofSeconds(1),
                failing.claimedBy()));
    assertStoreFailure(
        kind,
        "releaseClaims",
        () -> failing.releaseClaims(List.of(pending("outage-1", A)), failing.claimedBy()));
    assertStoreFailure(
        kind,
        "deleteSkipped",
        () -> failing.deleteSkipped(Instant.parse("2026-01-01T00:00:00Z"), StopSignal.NEVER));
    assertStoreFailure(kind, "findByStatus", () -> failing.findByStatus(OutboxStatus.PENDING, 10));
    assertStoreFailure(kind, "findById", () -> failing.findById(OutboxEntryId.of("outage-1")));
    assertStoreFailure(
        kind,
        "markDelivered",
        () -> failing.markDelivered(OutboxEntryId.of("outage-1"), failing.claimedBy()));
    assertStoreFailure(
        kind,
        "markDeliveredAll",
        () -> failing.markDeliveredAll(List.of(OutboxEntryId.of("outage-1")), failing.claimedBy()));
    assertStoreFailure(
        kind,
        "markFailed",
        () -> failing.markFailed(OutboxEntryId.of("outage-1"), 1, "boom", failing.claimedBy()));
    assertStoreFailure(
        kind,
        "resetFailedToPending",
        () -> failing.resetFailedToPending(OutboxEntryId.of("outage-1")));
    assertStoreFailure(
        kind,
        "skipFailed",
        () -> failing.skipFailed(OutboxEntryId.of("outage-1"), "operator", "outage"));
    assertStoreFailure(kind, "countByStatus", () -> failing.countByStatus(OutboxStatus.PENDING));
    assertStoreFailure(kind, "sampleBlockage", failing::sampleBlockage);
    assertStoreFailure(kind, "delete", () -> failing.delete(OutboxEntryId.of("outage-1")));
    assertStoreFailure(
        kind,
        "deleteDelivered",
        () -> failing.deleteDelivered(Instant.parse("2026-01-01T00:00:00Z"), StopSignal.NEVER));
  }
}
