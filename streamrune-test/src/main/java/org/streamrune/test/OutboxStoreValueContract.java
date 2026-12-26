package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.test.OutboxStoreContract.A;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;

/**
 * What an {@link OutboxStore} stores of an entry it is given, beside {@link OutboxStoreContract}:
 * the entry starts its delivery whatever delivery state it carries, and half of a surrogate pair in
 * a payload is refused. PostgreSQL's {@code jsonb} refuses the escape of such a half, so every
 * store does; the other values a backend cannot store are in {@link OutboxStoreContract}.
 *
 * <p>To run it on a store of your own, extend it and implement {@link #newStore} as for {@link
 * OutboxStoreContract}. The shipped stores run it as a nested class of their {@code
 * OutboxStoreContract} tests.
 */
public abstract class OutboxStoreValueContract {

  /** For a subclass that supplies the store under test through the hook. */
  protected OutboxStoreValueContract() {}

  /**
   * A fresh, empty store enforcing {@code mode}.
   *
   * @param mode the ordering mode
   * @return the store
   */
  protected abstract OutboxStore newStore(OutboxOrderingMode mode);

  /**
   * Half of a surrogate pair written as an escape, in a value or in a property name, is refused
   * with {@link UnstorableValueException} before anything is written. A whole pair is stored.
   */
  @Test
  public void halfASurrogatePairWrittenAsAnEscapeIsRefusedAndNothingIsStored() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);

    for (String payload : List.of("{\"a\":\"\\ud83d\"}", "{\"\\ude00\":1}")) {
      OutboxEntry entry = OutboxEntry.pending(OutboxEntryId.of("half"), payload, "T", A);
      assertThrows(UnstorableValueException.class, () -> store.save(entry), payload);
    }

    assertTrue(store.findByStatus(OutboxStatus.PENDING, 10).isEmpty(), "nothing is stored");
    store.save(OutboxEntry.pending(OutboxEntryId.of("ok"), "{\"a\":\"\\ud83d\\ude00\"}", "T", A));
    assertEquals(1, store.findByStatus(OutboxStatus.PENDING, 10).size());
  }

  /**
   * A saved entry starts its delivery: whatever status, attempts, error, times and skip record the
   * caller built it with, it is stored {@code PENDING} with none of them, and the next claim
   * returns it.
   */
  @Test
  public void aSavedEntryStartsAsANewOneWhateverDeliveryStateItCarries() {
    var store = newStore(OutboxOrderingMode.STRICT_PER_AGGREGATE);
    Instant now = Instant.now();
    Instant inAnHour = now.plus(Duration.ofHours(1));
    var skip = new OutboxEntry.SkipRecord(now, "operator", "obsolete");
    List<OutboxEntry> saved =
        List.of(
            entry("due-later", OutboxStatus.PENDING, 3, "timeout", now, inAnHour, null),
            entry("in-progress", OutboxStatus.IN_PROGRESS, 1, null, null, null, null),
            entry("delivered", OutboxStatus.DELIVERED, 1, null, now, null, null),
            entry("failed", OutboxStatus.FAILED, 10, "rejected", now, null, null),
            entry("skipped", OutboxStatus.SKIPPED, 10, "rejected", now, null, skip));

    saved.forEach(store::save);

    for (OutboxEntry entry : saved) {
      OutboxEntry stored = store.findById(entry.id()).orElseThrow();
      String id = entry.id().value();
      assertEquals(OutboxStatus.PENDING, stored.status(), id);
      assertEquals(0, stored.attempts(), id);
      assertNull(stored.lastError(), id);
      assertNull(stored.processedAt(), id);
      assertNull(stored.nextRetryAt(), id);
      assertNull(stored.skip(), id);
    }
    assertEquals(
        saved.stream().map(OutboxEntry::id).toList(),
        store.loadPending(10).stream().map(OutboxEntry::id).toList(),
        "every entry is claimed, in the order of the saves");
  }

  /** An entry of a stream of its own, with the delivery state given. */
  private static OutboxEntry entry(
      String id,
      OutboxStatus status,
      int attempts,
      String lastError,
      Instant processedAt,
      Instant nextRetryAt,
      OutboxEntry.SkipRecord skip) {
    return new OutboxEntry(
        OutboxEntryId.of(id),
        "{}",
        "T",
        StreamId.of(A.aggregateType(), AggregateId.of(id)),
        status,
        attempts,
        lastError,
        Instant.now(),
        processedAt,
        nextRetryAt,
        skip,
        SpanLink.NONE);
  }
}
