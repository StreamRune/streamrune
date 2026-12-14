package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;

class FaultInjectingOutboxStoreTest {

  private static OutboxEntry entry() {
    return OutboxEntry.pending(
        OutboxEntryId.of("entry-1"),
        "{}",
        "OrderPlaced",
        StreamId.of(AggregateType.of("order"), AggregateId.of("order-1")));
  }

  @Test
  void everyMethodOfTheInterfaceIsOverridden_theDefaultsIncluded() {
    ForwardingDecoratorChecks.assertEveryMethodOverridden(
        OutboxStore.class, FaultInjectingOutboxStore.class, 19);
  }

  @Test
  void everyMethodForwardsToTheSameMethodOfTheDelegate() {
    ForwardingDecoratorChecks.assertEveryMethodForwards(
        OutboxStore.class, FaultInjectingOutboxStore::new);
  }

  @Test
  void everyMethodConsultsTheScheduleUnderItsOwnName() {
    ForwardingDecoratorChecks.assertEveryMethodConsultsTheSchedule(
        OutboxStore.class, FaultInjectingOutboxStore::new);
  }

  @Test
  void failOnce_failsTheFirstSaveBeforeTheEntryIsWritten_andTheSecondSucceeds() {
    var outbox = new InMemoryOutboxStore();
    var forwarding = new FaultInjectingOutboxStore(outbox, FaultSchedule.none().failOnce("save"));

    assertThrows(InjectedFaultException.class, () -> forwarding.save(entry()));
    assertTrue(outbox.all().isEmpty(), "nothing was written");

    forwarding.save(entry());

    assertEquals(1L, outbox.countByStatus(OutboxStatus.PENDING));
  }

  @Test
  void crashAfter_leavesTheEntryWritten_andThrows() {
    var outbox = new InMemoryOutboxStore();
    var forwarding = new FaultInjectingOutboxStore(outbox, FaultSchedule.none().crashAfter("save"));

    assertThrows(InjectedFaultException.class, () -> forwarding.save(entry()));

    assertEquals(1, outbox.all().size(), "the write happened");
  }

  @Test
  void aSubclass_overridesOneCall_andTheRestKeepsTheDelegatesBehaviour() {
    var outbox = new InMemoryOutboxStore();
    var noBlockageSample =
        new FaultInjectingOutboxStore(outbox) {
          @Override
          public BlockageSample sampleBlockage() {
            throw new UnsupportedOperationException("this store cannot sample its blockage");
          }
        };

    noBlockageSample.save(entry());

    assertThrows(UnsupportedOperationException.class, noBlockageSample::sampleBlockage);
    assertEquals(1L, noBlockageSample.countByStatus(OutboxStatus.PENDING));
  }

  @Test
  void aScheduleNamingAMethodTheStoreLacks_isRefusedWhenTheDecoratorIsBuilt() {
    var misspelled = FaultSchedule.none().failOnce("markDeliverd");

    assertThrows(
        IllegalArgumentException.class,
        () -> new FaultInjectingOutboxStore(new InMemoryOutboxStore(), misspelled));
  }
}
