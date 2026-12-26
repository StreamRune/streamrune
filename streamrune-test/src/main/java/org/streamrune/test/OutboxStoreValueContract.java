package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.test.OutboxStoreContract.A;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;

/**
 * What an {@link OutboxStore} does with half of a surrogate pair in a payload, beside {@link
 * OutboxStoreContract}, which holds the other values a backend cannot store. PostgreSQL's {@code
 * jsonb} refuses the escape of such a half, so every store does.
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
}
