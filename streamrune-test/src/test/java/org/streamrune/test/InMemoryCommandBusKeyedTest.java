package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.IdempotencyKeyConflictException.RecordedName;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaRunner;

/** The keyed {@code execute} of {@link InMemoryCommandBus}: what the production bus answers. */
class InMemoryCommandBusKeyedTest {

  record Withdraw(String account, int amount) implements Command {}

  /** {@link Withdraw} after a rename of the class. */
  record TakeOut(String account, int amount) implements Command {}

  record Touch(String account) implements Command {}

  record Withdrawn(int amount) implements DomainEvent {}

  record Balance(int amount) implements AggregateState {}

  /** Withdraws from a balance of 10 what the account still holds. */
  private abstract static class AccountDecider<C extends Command>
      implements Decider<C, Balance, Withdrawn> {
    @Override
    public Balance initialState() {
      return new Balance(10);
    }

    @Override
    public Balance evolve(Balance state, Withdrawn event) {
      return new Balance(state.amount() - event.amount());
    }

    static List<Withdrawn> withdraw(int amount, Balance state) {
      if (amount > state.amount()) {
        throw new DomainException("insufficient balance");
      }
      return List.of(new Withdrawn(amount));
    }
  }

  private static final AggregateType ACCOUNT = AggregateType.of("account");
  private static final IdempotencyKey KEY = IdempotencyKey.of("withdraw-1");

  private final InMemoryCommandInbox inbox = new InMemoryCommandInbox();
  private final InMemoryEventStore eventStore =
      new InMemoryEventStore(
              SimpleEventTypeRegistry.builder().registerEvent(Withdrawn.class).build())
          .withCommandInbox(inbox);

  private int decisions;

  /** Runs once inside the next decision, before the state it was given is judged. */
  private Runnable duringDecision;

  private InMemoryCommandBus bus() {
    return builder().commandInbox(inbox).build();
  }

  private InMemoryCommandBus.Builder builder() {
    return InMemoryCommandBus.builder()
        .eventStore(eventStore)
        .register(
            new InMemoryCommandBus.DeciderRegistration<>(
                ACCOUNT,
                Withdraw.class,
                c -> AggregateId.of(c.account()),
                new AccountDecider<Withdraw>() {
                  @Override
                  public List<Withdrawn> decide(Withdraw command, Balance state) {
                    decisions++;
                    return withdraw(command.amount(), state);
                  }
                }))
        .register(
            new InMemoryCommandBus.DeciderRegistration<>(
                ACCOUNT,
                Touch.class,
                c -> AggregateId.of(c.account()),
                new AccountDecider<Touch>() {
                  @Override
                  public List<Withdrawn> decide(Touch command, Balance state) {
                    decisions++;
                    return List.of();
                  }
                }));
  }

  /** The bus of the release that renamed {@link Withdraw}, reading {@code names}. */
  private InMemoryCommandBus renamedBus(CommandNames names) {
    return InMemoryCommandBus.builder()
        .eventStore(eventStore)
        .commandInbox(inbox)
        .commandNames(names)
        .register(
            new InMemoryCommandBus.DeciderRegistration<>(
                ACCOUNT,
                TakeOut.class,
                c -> AggregateId.of(c.account()),
                new AccountDecider<TakeOut>() {
                  @Override
                  public List<Withdrawn> decide(TakeOut command, Balance state) {
                    Runnable meanwhile = duringDecision;
                    if (meanwhile != null) {
                      duringDecision = null;
                      meanwhile.run();
                    }
                    return withdraw(command.amount(), state);
                  }
                }))
        .build();
  }

  private static StreamId account(String id) {
    return StreamId.of(ACCOUNT, AggregateId.of(id));
  }

  private int eventsOf(String id) {
    return eventStore.load(account(id)).events().size();
  }

  @Test
  void aRepeatedKeyIsAnsweredWithTheRecordedOutcome_andTheDeciderRunsOnce() {
    var bus = bus();

    var first = bus.execute(new Withdraw("a", 7), KEY);
    var second = bus.execute(new Withdraw("a", 7), KEY);

    assertEquals(CommandBus.ShortCircuitReason.NONE, first.reason());
    assertNull(first.shortCircuitedBy());
    assertEquals(List.of(new Withdrawn(7)), first.events());
    assertEquals(1, first.envelopes().size());
    assertTrue(second.idempotentReplay());
    assertEquals(KEY.value(), second.shortCircuitedBy());
    assertTrue(second.events().isEmpty());
    assertTrue(second.envelopes().isEmpty());
    assertEquals(first.streamId(), second.streamId());
    assertEquals(first.finalVersion(), second.finalVersion());
    assertEquals(first.globalOffsets(), second.globalOffsets());
    assertEquals(1, decisions);
    assertEquals(1, eventsOf("a"));
  }

  @Test
  void aCommandWithoutEventsRecordsItsKey() {
    var bus = bus();

    var first = bus.execute(new Touch("a"), KEY);
    var second = bus.execute(new Touch("a"), KEY);

    assertFalse(first.shortCircuited());
    assertEquals(Version.initial(), first.finalVersion());
    assertTrue(second.idempotentReplay());
    assertEquals(1, decisions);
  }

  @Test
  void aRejectedCommandRecordsNothing_soTheKeyRunsAgain() {
    var bus = bus();

    assertThrows(DomainException.class, () -> bus.execute(new Withdraw("a", 11), KEY));
    assertTrue(inbox.find(KEY).isEmpty());

    assertFalse(bus.execute(new Withdraw("a", 3), KEY).shortCircuited());
    assertEquals(1, eventsOf("a"));
  }

  @Test
  void aKeyOfAnotherCommandOrStreamIsRefused_andNothingIsAppended() {
    var bus = bus();
    bus.execute(new Withdraw("a", 7), KEY);

    var otherStream =
        assertThrows(
            IdempotencyKeyConflictException.class, () -> bus.execute(new Withdraw("b", 7), KEY));
    var otherCommand =
        assertThrows(IdempotencyKeyConflictException.class, () -> bus.execute(new Touch("a"), KEY));

    assertEquals(RecordedName.KNOWN, otherStream.recordedName());
    assertEquals(RecordedName.KNOWN, otherCommand.recordedName());
    assertEquals(0, eventsOf("b"));
    assertEquals(1, decisions);
  }

  @Test
  void aRenamedCommandIsAnsweredThroughItsAlias_andRefusedAsUnknownWithoutOne() {
    bus().execute(new Withdraw("a", 7), KEY);
    var withAlias = CommandNames.builder().alias("Withdraw", TakeOut.class).build();

    assertTrue(renamedBus(withAlias).execute(new TakeOut("a", 7), KEY).idempotentReplay());
    var conflict =
        assertThrows(
            IdempotencyKeyConflictException.class,
            () -> renamedBus(null).execute(new TakeOut("a", 7), KEY));
    assertEquals(RecordedName.UNKNOWN, conflict.recordedName());
  }

  /**
   * Two buses over one store, one per thread, can both miss a key. The dispatch that comes second
   * is answered from the inbox wherever it notices: when the decider rejects the state the first
   * one left, and when the store finds the key recorded.
   */
  @Test
  void aKeyAnotherBusRecordsMeanwhileIsAnsweredFromTheInbox() {
    var withAlias = CommandNames.builder().alias("Withdraw", TakeOut.class).build();
    duringDecision = () -> bus().execute(new Withdraw("a", 7), KEY);
    assertTrue(renamedBus(withAlias).execute(new TakeOut("a", 7), KEY).idempotentReplay());

    var pinned = CommandNames.builder().name("Withdraw", TakeOut.class).build();
    var second = IdempotencyKey.of("withdraw-2");
    duringDecision = () -> bus().execute(new Withdraw("b", 7), second);
    assertTrue(renamedBus(pinned).execute(new TakeOut("b", 7), second).idempotentReplay());

    var third = IdempotencyKey.of("withdraw-3");
    duringDecision =
        () -> {
          bus().execute(new Withdraw("c", 7), third);
          throw new DomainException("already withdrawn");
        };
    assertTrue(renamedBus(pinned).execute(new TakeOut("c", 7), third).idempotentReplay());

    assertEquals(List.of(1, 1, 1), List.of(eventsOf("a"), eventsOf("b"), eventsOf("c")));
  }

  @Test
  void aKeyAnotherBusRecordsMeanwhileForAnotherCommandIsAStampedConflict() {
    duringDecision = () -> bus().execute(new Withdraw("a", 7), KEY);

    var conflict =
        assertThrows(
            IdempotencyKeyConflictException.class,
            () -> renamedBus(null).execute(new TakeOut("a", 7), KEY));

    assertEquals(RecordedName.UNKNOWN, conflict.recordedName());
    assertEquals(1, eventsOf("a"));
  }

  /** The caller cannot tell a rejection from a recorded success then, so it gets the failure. */
  @Test
  void aFailedLookupAfterARejectionPropagatesWithTheRejectionAttached() {
    var outage = new EventStoreException("inbox is down");
    var lookups = new int[1];
    CommandInbox failing =
        new CommandInbox() {
          @Override
          public java.util.Optional<InboxResult> find(IdempotencyKey key) {
            if (++lookups[0] == 2) {
              throw outage;
            }
            return inbox.find(key);
          }

          @Override
          public int deleteProcessedBefore(
              java.time.Instant cutoff, org.streamrune.core.StopSignal stop) {
            return inbox.deleteProcessedBefore(cutoff, stop);
          }
        };
    var bus = builder().commandInbox(failing).build();

    var thrown =
        assertThrows(EventStoreException.class, () -> bus.execute(new Withdraw("a", 11), KEY));

    assertSame(outage, thrown);
    assertEquals("insufficient balance", thrown.getSuppressed()[0].getMessage());
  }

  @Test
  void aBusWithoutAnInboxRefusesAKeyedCommand_andRunsAnUnkeyedOne() {
    var bus = builder().build();

    assertFalse(bus.supportsIdempotentExecution());
    var refused =
        assertThrows(
            UnsupportedOperationException.class, () -> bus.execute(new Withdraw("a", 7), KEY));
    assertTrue(refused.getMessage().contains("commandInbox(inbox)"), refused.getMessage());
    assertEquals(0, decisions);
    assertFalse(bus.execute(new Withdraw("a", 7)).shortCircuited());
    assertTrue(bus().supportsIdempotentExecution());
  }

  @Test
  void aNullKeyIsRefused_andSoIsAClosedBus() {
    var bus = bus();
    assertThrows(NullPointerException.class, () -> bus.execute(new Withdraw("a", 7), null));
    bus.close();
    assertThrows(IllegalStateException.class, () -> bus.execute(new Withdraw("a", 7), KEY));
    assertEquals(0, eventsOf("a"));
  }

  @Test
  void aSagasForwardCommandIsFencedAgainstTheSagasRow() {
    var sagas = new InMemorySagaStore();
    eventStore.withSagaStore(sagas);
    var bus = bus();
    assertEquals(sagas.storageIdentity(), bus.sagaFenceStorageIdentity());
    var gone = SagaOrigin.dispatchedBy(SagaType.of("transfer"), SagaId.of("transfer-1"));

    assertThrows(
        SagaForwardFencedException.class,
        () ->
            ScopedValue.where(
                    StreamRuneContext.SAGA_FORWARD, new StreamRuneContext.SagaForward(gone, KEY))
                .run(() -> bus.execute(new Withdraw("a", 7), KEY)));

    assertEquals(0, eventsOf("a"));
    assertTrue(inbox.find(KEY).isEmpty());
  }

  /** A saga runner with its forward fence on dispatches over this bus, once per command. */
  @Test
  void aSagaRunnerDispatchesItsCommandsOverTheBus() {
    var types =
        SimpleEventTypeRegistry.builder()
            .registerEvent(SagaFixtureTest.StockReserved.class)
            .build();
    var sagas = new InMemorySagaStore();
    var events = new InMemoryEventStore(types).withCommandInbox(inbox).withSagaStore(sagas);
    var stock = AggregateType.of("stock");
    var bus =
        InMemoryCommandBus.builder()
            .eventStore(events)
            .commandInbox(inbox)
            .register(
                new InMemoryCommandBus.DeciderRegistration<>(
                    stock,
                    SagaFixtureTest.ReserveStock.class,
                    c -> AggregateId.of(c.orderId()),
                    new Decider<
                        SagaFixtureTest.ReserveStock, Balance, SagaFixtureTest.StockReserved>() {
                      @Override
                      public Balance initialState() {
                        return new Balance(0);
                      }

                      @Override
                      public List<SagaFixtureTest.StockReserved> decide(
                          SagaFixtureTest.ReserveStock command, Balance state) {
                        return List.of(new SagaFixtureTest.StockReserved(command.orderId()));
                      }

                      @Override
                      public Balance evolve(Balance state, SagaFixtureTest.StockReserved event) {
                        return state;
                      }
                    }))
            .build();
    var saga = SagaId.of("order-saga-1");
    var runner =
        SagaRunner.<SagaFixtureTest.State>builder()
            .sagaStore(sagas)
            .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(sagas))
            .commandBus(bus)
            .parallelism(1)
            .decider(new SagaFixtureTest.OrderSaga())
            .startWhen(event -> event.event() instanceof SagaFixtureTest.OrderPlaced)
            .extractSagaId(event -> saga)
            .build();
    var placed =
        new EventEnvelope(
            GlobalOffset.of(1),
            StreamId.of(AggregateType.of("order"), AggregateId.of("1")),
            new Version(1),
            EventType.of("OrderPlaced"),
            new SagaFixtureTest.OrderPlaced("1"),
            EventStoreFixture.event(
                    account("1"), new Version(1), EventType.of("Withdrawn"), new Withdrawn(1))
                .metadata());

    runner.asEventListener().onEvents(List.of(placed));

    List<EventEnvelope> reserved = events.load(StreamId.of(stock, AggregateId.of("1"))).events();
    assertEquals(1, reserved.size());
    EventMetadata metadata = reserved.getFirst().metadata();
    assertEquals(saga, metadata.sagaOrigin().sagaId());
  }
}
