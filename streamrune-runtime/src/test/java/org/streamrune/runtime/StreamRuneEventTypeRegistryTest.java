package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.StreamId;
import org.streamrune.test.InMemoryEventStore;

/**
 * Pins how {@link StreamRune.Builder} resolves the one {@link EventTypeRegistry} it hands to the
 * event store settings and to the command bus.
 */
class StreamRuneEventTypeRegistryTest {

  private static final AggregateType COUNTER = AggregateType.of("counter");

  record Increment(String counterId) implements Command {}

  record Incremented(String counterId) implements DomainEvent {}

  record Count(int value) implements AggregateState {}

  private static StreamRune.Builder withCounter(StreamRune.Builder builder) {
    return builder.register(
        COUNTER,
        Increment.class,
        command -> AggregateId.of(command.counterId()),
        DeciderFactory.<Increment, Count, Incremented>of(
            () -> new Count(0),
            (command, state) -> List.of(new Incremented(command.counterId())),
            (state, event) -> new Count(state.value() + 1)));
  }

  private static EventTypeRegistry incrementedOnly() {
    return SimpleEventTypeRegistry.builder().registerEvent(Incremented.class).build();
  }

  @Test
  void aPreBuiltStoreNeedsAnEventTypeRegistry() {
    var builder =
        withCounter(StreamRune.builder().eventStore(new InMemoryEventStore(incrementedOnly())));
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().contains("eventTypeRegistry"), e.getMessage());
  }

  @Test
  void aRegistryThatOnlyResolvesNamesIsRefusedByBuild() {
    EventTypeRegistry names = incrementedOnly();
    EventTypeRegistry resolving =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return names.resolveEventType(eventType);
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return names.resolveStateType(stateType);
          }

          @Override
          public java.util.Collection<Class<?>> registeredTypes() {
            return names.registeredTypes();
          }
        };
    var created = new java.util.concurrent.atomic.AtomicInteger();
    var builder =
        withCounter(
            StreamRune.builder()
                .eventStoreFactory(
                    (StreamRune.ConfiguredEventStoreFactory)
                        settings -> {
                          created.incrementAndGet();
                          return new InMemoryEventStore(settings.typeRegistry());
                        })
                .eventTypeRegistry(resolving));
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(
        e.getMessage().contains("eventTypeOf(Class) threw UnsupportedOperationException"),
        e.getMessage());
    assertEquals(0, created.get(), "the refusal comes before any event store is created");
  }

  @Test
  void aRegistryConfiguredTwiceIsRefused() {
    var builder =
        withCounter(
            StreamRune.builder()
                .eventStoreFactory(
                    (StreamRune.ConfiguredEventStoreFactory)
                        settings -> new InMemoryEventStore(settings.typeRegistry()))
                .registerEventType("Incremented", Incremented.class)
                .eventTypeRegistry(incrementedOnly()));
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().contains("eventTypeRegistry"), e.getMessage());
  }

  @Test
  void aDeciderWithoutAnyRegistryIsRefused() {
    var builder =
        withCounter(
            StreamRune.builder()
                .eventStoreFactory(
                    (StreamRune.ConfiguredEventStoreFactory)
                        settings -> new InMemoryEventStore(settings.typeRegistry())));
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().contains("decider is registered"), e.getMessage());
    assertTrue(e.getMessage().contains("no event type is"), e.getMessage());
  }

  /**
   * A state type configures the facade's registry: the facade builds, and the first command whose
   * decider returns an event the registry does not name is refused before anything is written.
   */
  @Test
  void aDeciderWithStateTypesOnlyBuildsAndItsFirstCommandIsRefusedBeforeTheAppend() {
    var store = new AtomicReference<InMemoryEventStore>();
    try (var app =
        withCounter(
                StreamRune.builder()
                    .eventStoreFactory(
                        (StreamRune.ConfiguredEventStoreFactory)
                            settings -> {
                              store.set(new InMemoryEventStore(settings.typeRegistry()));
                              return store.get();
                            })
                    .registerStateType("Count", Count.class))
            .build()) {
      assertThrows(UnregisteredEventClassException.class, () -> app.execute(new Increment("c-1")));
      assertTrue(store.get().load(StreamId.of(COUNTER, AggregateId.of("c-1"))).events().isEmpty());
    }
  }

  @Test
  void theBusNamesEventsWithTheRegistryTheStoreReceives() {
    var received = new AtomicReference<EventTypeRegistry>();
    try (var app =
        withCounter(
                StreamRune.builder()
                    .eventStoreFactory(
                        (StreamRune.ConfiguredEventStoreFactory)
                            settings -> {
                              received.set(settings.typeRegistry());
                              return new InMemoryEventStore(settings.typeRegistry());
                            })
                    .registerEventType("counter.incremented", Incremented.class))
            .build()) {
      var result = app.execute(new Increment("c-1"));
      var named = result.envelopes().getFirst().eventType();
      assertEquals(new EventType("counter.incremented"), named);
      assertEquals(Incremented.class, received.get().resolveEventType(named));
      assertSame(received.get(), busRegistryOf(app));
    }
  }

  /**
   * Both settings-receiving forms, with the registry given to {@code eventTypeRegistry(...)} or
   * accumulated by {@code registerEventType}: the store's settings and the bus hold one instance.
   */
  @ParameterizedTest(name = "provider={0}, given={1}")
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  void theStoreSettingsAndTheBusShareOneRegistry(boolean provider, boolean given) {
    var received = new AtomicReference<EventTypeRegistry>();
    var builder = StreamRune.builder();
    if (provider) {
      builder.eventStoreFactoryProvider(
          settings -> {
            received.set(settings.typeRegistry());
            return () -> new InMemoryEventStore(settings.typeRegistry());
          });
    } else {
      builder.eventStoreFactory(
          (StreamRune.ConfiguredEventStoreFactory)
              settings -> {
                received.set(settings.typeRegistry());
                return new InMemoryEventStore(settings.typeRegistry());
              });
    }
    EventTypeRegistry givenRegistry = incrementedOnly();
    if (given) {
      builder.eventTypeRegistry(givenRegistry);
    } else {
      builder.registerEventType("Incremented", Incremented.class);
    }
    try (var app = withCounter(builder).build()) {
      app.execute(new Increment("c-1"));
      assertSame(received.get(), busRegistryOf(app));
      if (given) {
        assertSame(givenRegistry, received.get());
      }
    }
  }

  @Test
  void aFacadeWithoutDecidersBuildsWithoutAnyRegistry() {
    var received = new AtomicReference<EventTypeRegistry>();
    try (var app =
        StreamRune.builder()
            .eventStoreFactory(
                (StreamRune.ConfiguredEventStoreFactory)
                    settings -> {
                      received.set(settings.typeRegistry());
                      return new InMemoryEventStore(settings.typeRegistry());
                    })
            .build()) {
      assertTrue(received.get().registeredTypes().isEmpty(), "an empty registry");
      assertSame(received.get(), busRegistryOf(app));
    }
  }

  private static EventTypeRegistry busRegistryOf(StreamRune app) {
    return ((VirtualThreadCommandBus) app.commandBus()).eventTypeRegistry();
  }
}
