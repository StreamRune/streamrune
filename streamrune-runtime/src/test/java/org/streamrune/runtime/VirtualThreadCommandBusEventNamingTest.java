package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.TestEventTypes;

class VirtualThreadCommandBusEventNamingTest {

  private static final AggregateType COUNTER = new AggregateType("counter");
  private static final AggregateType PAYMENT = new AggregateType("payment");

  sealed interface CounterCommand extends Command {
    record Increment(String counterId) implements CounterCommand {}

    record Annotate(String counterId) implements CounterCommand {}
  }

  sealed interface CounterEvent extends DomainEvent {
    record Incremented(String counterId) implements CounterEvent {}

    record Annotated(String counterId) implements CounterEvent {}
  }

  record Pay(String paymentId) implements Command {}

  /** Its one event shares its simple name with {@code CounterEvent.Incremented}. */
  sealed interface PaymentEvent extends DomainEvent {
    record Incremented(String paymentId) implements PaymentEvent {}
  }

  record Count(int value) implements AggregateState {}

  /** Counts the append calls that reach the store. */
  static final class CountingStore extends FaultInjectingEventStore {
    final AtomicInteger appends = new AtomicInteger();

    CountingStore(EventStore delegate) {
      super(delegate);
    }

    @Override
    public AppendResult append(
        StreamId streamId, List<EventEnvelope> events, Version expectedVersion) {
      appends.incrementAndGet();
      return super.append(streamId, events, expectedVersion);
    }

    @Override
    public IdempotentAppendResult appendWithKey(
        StreamId streamId,
        List<EventEnvelope> events,
        Version expectedVersion,
        IdempotencyKey idempotencyKey,
        String commandType,
        SagaOrigin forwardOf) {
      appends.incrementAndGet();
      return super.appendWithKey(
          streamId, events, expectedVersion, idempotencyKey, commandType, forwardOf);
    }
  }

  private static VirtualThreadCommandBus bus(
      EventStore store, EventTypeRegistry registry, InMemoryCommandInbox inbox) {
    return VirtualThreadCommandBus.builder()
        .eventStore(store)
        .eventTypeRegistry(registry)
        .commandInbox(inbox)
        .register(
            COUNTER,
            CounterCommand.class,
            command ->
                switch (command) {
                  case CounterCommand.Increment c -> AggregateId.of(c.counterId());
                  case CounterCommand.Annotate c -> AggregateId.of(c.counterId());
                },
            DeciderFactory.<CounterCommand, Count, CounterEvent>of(
                () -> new Count(0),
                (command, state) ->
                    switch (command) {
                      case CounterCommand.Increment c ->
                          List.of(new CounterEvent.Incremented(c.counterId()));
                      case CounterCommand.Annotate c ->
                          List.of(new CounterEvent.Annotated(c.counterId()));
                    },
                (state, event) -> new Count(state.value() + 1)))
        .register(
            PAYMENT,
            Pay.class,
            command -> AggregateId.of(command.paymentId()),
            DeciderFactory.<Pay, Count, PaymentEvent>of(
                () -> new Count(0),
                (command, state) -> List.of(new PaymentEvent.Incremented(command.paymentId())),
                (state, event) -> new Count(state.value() + 1)))
        .build();
  }

  private static final EventTypeRegistry NAMES_NOTHING = SimpleEventTypeRegistry.builder().build();

  private static final EventTypeRegistry INCREMENTED_ONLY =
      SimpleEventTypeRegistry.builder().registerEvent(CounterEvent.Incremented.class).build();

  @Test
  void namesAnEventByTheRegistrysCanonicalNameAndTheStoreReadsItBack() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent("counter.incremented", CounterEvent.Incremented.class)
            .build();
    var store = new InMemoryEventStore(registry);
    try (var bus = bus(store, registry, new InMemoryCommandInbox())) {
      var result = bus.execute(new CounterCommand.Increment("c-1"));
      assertEquals(new EventType("counter.incremented"), result.envelopes().getFirst().eventType());
    }
    var loaded = store.load(StreamId.of(COUNTER, AggregateId.of("c-1"))).events();
    assertEquals(new CounterEvent.Incremented("c-1"), loaded.getFirst().event());
  }

  @Test
  void refusesAnUnnamedEventBeforeTheStoreIsCalled() {
    var store = new CountingStore(new InMemoryEventStore(NAMES_NOTHING));
    try (var bus = bus(store, NAMES_NOTHING, new InMemoryCommandInbox())) {
      var e =
          assertThrows(
              UnregisteredEventClassException.class,
              () -> bus.execute(new CounterCommand.Increment("c-1")));
      assertEquals(CounterEvent.Incremented.class, e.type());
      assertEquals(0, store.appends.get());
    }
  }

  @Test
  void anUnregisteredEventLeavesItsStreamLoadableAndUsable() {
    var store = new InMemoryEventStore(INCREMENTED_ONLY);
    var stream = StreamId.of(COUNTER, AggregateId.of("c-1"));
    try (var bus = bus(store, INCREMENTED_ONLY, new InMemoryCommandInbox())) {
      bus.execute(new CounterCommand.Increment("c-1"));
      assertThrows(
          UnregisteredEventClassException.class,
          () -> bus.execute(new CounterCommand.Annotate("c-1")));
      assertEquals(1, store.load(stream).events().size());
      bus.execute(new CounterCommand.Increment("c-1"));
    }
    assertEquals(2, store.load(stream).events().size());
  }

  @Test
  void aNestedEventSharingASimpleNameWithARegisteredOneIsRefused() {
    var store = new InMemoryEventStore(INCREMENTED_ONLY);
    try (var bus = bus(store, INCREMENTED_ONLY, new InMemoryCommandInbox())) {
      var e =
          assertThrows(UnregisteredEventClassException.class, () -> bus.execute(new Pay("p-1")));
      assertEquals(PaymentEvent.Incremented.class, e.type());
    }
    assertTrue(store.load(StreamId.of(PAYMENT, AggregateId.of("p-1"))).events().isEmpty());
  }

  @Test
  void twoNestedEventsWithOneSimpleNameRoundTripUnderTheirOwnNames() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerSealed(CounterEvent.class, leaf -> "counter." + leaf.getSimpleName())
            .registerSealed(PaymentEvent.class, leaf -> "payment." + leaf.getSimpleName())
            .build();
    var store = new InMemoryEventStore(registry);
    try (var bus = bus(store, registry, new InMemoryCommandInbox())) {
      bus.execute(new CounterCommand.Increment("c-1"));
      bus.execute(new Pay("p-1"));
      bus.execute(new Pay("p-1"));
    }
    assertEquals(
        CounterEvent.Incremented.class,
        store
            .load(StreamId.of(COUNTER, AggregateId.of("c-1")))
            .events()
            .getFirst()
            .event()
            .getClass());
    assertEquals(
        PaymentEvent.Incremented.class,
        store
            .load(StreamId.of(PAYMENT, AggregateId.of("p-1")))
            .events()
            .getFirst()
            .event()
            .getClass());
  }

  @Test
  void aKeyedCommandRefusedForAnUnnamedEventLeavesItsKeyUnclaimed() {
    var inbox = new InMemoryCommandInbox();
    var named =
        SimpleEventTypeRegistry.builder().registerEvent(CounterEvent.Incremented.class).build();
    var store = new CountingStore(new InMemoryEventStore(named).withCommandInbox(inbox));
    var key = IdempotencyKey.of("increment-c-1");
    try (var bus = bus(store, NAMES_NOTHING, inbox)) {
      assertThrows(
          UnregisteredEventClassException.class,
          () -> bus.execute(new CounterCommand.Increment("c-1"), key));
    }
    assertTrue(inbox.find(key).isEmpty());
    assertEquals(0, store.appends.get());

    try (var bus = bus(store, named, inbox)) {
      var result = bus.execute(new CounterCommand.Increment("c-1"), key);
      assertEquals(1, result.envelopes().size());
      assertEquals(1, store.appends.get());
    }
  }

  /** Resolves the counter's names and leaves {@code eventTypeOf} to its default. */
  static class ResolveOnlyRegistry implements EventTypeRegistry {
    @Override
    public Class<?> resolveEventType(EventType eventType) {
      return CounterEvent.Incremented.class;
    }

    @Override
    public Class<?> resolveStateType(String stateType) {
      return Count.class;
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return List.of(CounterEvent.Incremented.class, Count.class);
    }
  }

  @Test
  void aRegistryThatOnlyResolvesNamesIsRefusedWhenADeciderIsRegistered() {
    var registry = new ResolveOnlyRegistry();
    var store = new InMemoryEventStore(registry);

    var e =
        assertThrows(
            IllegalStateException.class, () -> bus(store, registry, new InMemoryCommandInbox()));

    assertTrue(e.getMessage().contains(ResolveOnlyRegistry.class.getName()), e.getMessage());
    assertTrue(
        e.getMessage().contains("eventTypeOf(Class) threw UnsupportedOperationException"),
        e.getMessage());
    assertInstanceOf(UnsupportedOperationException.class, e.getCause());
  }

  @Test
  void aRegistryThatOnlyResolvesNamesIsAcceptedWithoutADecider() {
    var registry = new ResolveOnlyRegistry();
    try (var bus =
        VirtualThreadCommandBus.builder()
            .eventStore(new InMemoryEventStore(registry))
            .eventTypeRegistry(registry)
            .build()) {
      assertEquals(registry, bus.eventTypeRegistry());
    }
  }

  @Test
  void theBuildCheckLeavesNoClassInARegistryThatNamesClassesOnDemand() {
    var registry = TestEventTypes.simpleNames();
    try (var bus = bus(new InMemoryEventStore(registry), registry, new InMemoryCommandInbox())) {
      assertTrue(registry.registeredTypes().isEmpty(), registry.registeredTypes().toString());
      bus.execute(new CounterCommand.Increment("c-1"));
      assertEquals(
          List.of(CounterEvent.Incremented.class), List.copyOf(registry.registeredTypes()));
    }
  }

  @Test
  void aRegistryThatNamesEveryClassPassesTheBuildCheck() {
    var registry =
        new ResolveOnlyRegistry() {
          @Override
          public EventType eventTypeOf(Class<?> eventClass) {
            return new EventType(eventClass.getSimpleName());
          }
        };
    var store = new InMemoryEventStore(registry);
    try (var bus = bus(store, registry, new InMemoryCommandInbox())) {
      var result = bus.execute(new CounterCommand.Increment("c-1"));
      assertEquals(new EventType("Incremented"), result.envelopes().getFirst().eventType());
    }
  }
}
