package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.EventType;

class SimpleEventTypeRegistryTest {

  record OrderCreated(String orderId) {}

  record OrderShipped(String orderId) {}

  record OrderState(String orderId, boolean shipped) {}

  @Test
  void resolvesRegisteredEventType() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent("OrderCreated", OrderCreated.class)
            .registerEvent("OrderShipped", OrderShipped.class)
            .build();
    assertEquals(OrderCreated.class, registry.resolveEventType(new EventType("OrderCreated")));
    assertEquals(OrderShipped.class, registry.resolveEventType(new EventType("OrderShipped")));
  }

  @Test
  void resolvesRegisteredStateType() {
    var registry =
        SimpleEventTypeRegistry.builder().registerState("OrderState", OrderState.class).build();
    assertEquals(OrderState.class, registry.resolveStateType("OrderState"));
  }

  @Test
  void throwsForUnknownEventType() {
    var registry =
        SimpleEventTypeRegistry.builder().registerEvent("OrderCreated", OrderCreated.class).build();
    var ex =
        assertThrows(
            UnknownEventTypeException.class,
            () -> registry.resolveEventType(new EventType("Unknown")));
    assertEquals("Unknown", ex.typeName());
    assertEquals(List.of("OrderCreated"), ex.registeredTypes());
    assertTrue(ex.getMessage().contains("Unknown"), ex.getMessage());
    assertTrue(ex.getMessage().contains("OrderCreated"), ex.getMessage());
    // Read-path callers must be able to catch it together with other store failures.
    assertInstanceOf(EventStoreException.class, ex);
  }

  @Test
  void throwsForUnknownStateType() {
    var registry =
        SimpleEventTypeRegistry.builder().registerState("OrderState", OrderState.class).build();
    var ex =
        assertThrows(UnknownEventTypeException.class, () -> registry.resolveStateType("Unknown"));
    assertEquals("Unknown", ex.typeName());
    assertEquals(List.of("OrderState"), ex.registeredTypes());
    assertTrue(ex.getMessage().contains("state type"), ex.getMessage());
  }

  @Test
  void registersEventClassUnderItsSimpleName() {
    var registry = SimpleEventTypeRegistry.builder().registerEvent(OrderCreated.class).build();
    assertEquals(
        OrderCreated.class,
        registry.resolveEventType(EventType.of(OrderCreated.class.getSimpleName())));
    assertEquals(OrderCreated.class, registry.resolveEventType(new EventType("OrderCreated")));
  }

  @Test
  void classRegistrationRejectsSimpleNameCollisionAtBuildTime() {
    var builder = SimpleEventTypeRegistry.builder().registerEvent(OrderCreated.class);
    assertThrows(
        IllegalStateException.class,
        () -> builder.registerEvent(Elsewhere.OrderCreated.class),
        "two classes sharing a simple name must collide when registered by class");
  }

  /** Simulates a same-simple-name event class from another package. */
  static class Elsewhere {
    record OrderCreated(String id) {}
  }

  @Test
  void registersEventUnderAnExplicitEventType() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent(new EventType("order.created.v2"), OrderCreated.class)
            .build();
    assertEquals(OrderCreated.class, registry.resolveEventType(new EventType("order.created.v2")));
  }

  @Test
  void eventTypeOverloadRejectsDuplicates() {
    var builder =
        SimpleEventTypeRegistry.builder().registerEvent(new EventType("X"), OrderCreated.class);
    assertThrows(
        IllegalStateException.class,
        () -> builder.registerEvent(new EventType("X"), OrderShipped.class));
  }

  static class Shipment {}

  static final class ExpressShipment extends Shipment {}

  @Test
  void namesAnEventClassByItsCanonicalName() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent("order.created", OrderCreated.class)
            .build();
    assertEquals(new EventType("order.created"), registry.eventTypeOf(OrderCreated.class));
  }

  @Test
  void anAliasIsResolvedAndNeverNamesItsClass() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent("order.created", OrderCreated.class)
            .registerEventAlias("OrderCreated", OrderCreated.class)
            .build();
    assertEquals(OrderCreated.class, registry.resolveEventType(new EventType("OrderCreated")));
    assertEquals(new EventType("order.created"), registry.eventTypeOf(OrderCreated.class));
    assertEquals(1, registry.registeredTypes().size());
  }

  @Test
  void aClassHasOneCanonicalName() {
    var builder =
        SimpleEventTypeRegistry.builder().registerEvent("order.created", OrderCreated.class);
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> builder.registerEvent("order.opened", OrderCreated.class));
    assertTrue(e.getMessage().contains("order.created"));
    assertTrue(e.getMessage().contains("order.opened"));
  }

  @Test
  void anAliasWithoutACanonicalNameFailsTheBuild() {
    var builder =
        SimpleEventTypeRegistry.builder().registerEventAlias("OrderCreated", OrderCreated.class);
    assertThrows(IllegalStateException.class, builder::build);
  }

  @Test
  void anAliasCannotTakeARegisteredName() {
    var builder =
        SimpleEventTypeRegistry.builder()
            .registerEvent("OrderCreated", OrderCreated.class)
            .registerEvent("OrderShipped", OrderShipped.class);
    assertThrows(
        IllegalStateException.class,
        () -> builder.registerEventAlias("OrderCreated", OrderShipped.class));
  }

  @Test
  void refusesToNameAnUnregisteredClass() {
    var registry = SimpleEventTypeRegistry.builder().registerEvent(OrderCreated.class).build();
    var e =
        assertThrows(
            UnregisteredEventClassException.class, () -> registry.eventTypeOf(OrderShipped.class));
    assertEquals(OrderShipped.class, e.type());
    assertTrue(e.getMessage().contains(OrderShipped.class.getName()));
  }

  @Test
  void namesTheExactClassAndNotASubclass() {
    var registry = SimpleEventTypeRegistry.builder().registerEvent(Shipment.class).build();
    assertThrows(
        UnregisteredEventClassException.class, () -> registry.eventTypeOf(ExpressShipment.class));
  }

  @Test
  void refusesAClassWithoutASimpleName() {
    Object anonymous = new Object() {};
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SimpleEventTypeRegistry.builder().registerEvent(anonymous.getClass()));
    assertTrue(e.getMessage().contains(anonymous.getClass().getName()));
  }

  @Test
  void refusesANameLongerThanTheColumn() {
    assertThrows(
        IllegalArgumentException.class,
        () -> SimpleEventTypeRegistry.builder().registerEvent("x".repeat(256), OrderCreated.class));
  }

  @Test
  void acceptsANameOfTheColumnsWidthInSupplementaryCharacters() {
    String name = "😀".repeat(EventType.MAX_LENGTH);
    var registry =
        SimpleEventTypeRegistry.builder().registerEvent(name, OrderCreated.class).build();
    assertEquals(new EventType(name), registry.eventTypeOf(OrderCreated.class));
  }

  @Test
  void refusesANameWithAControlCharacter() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SimpleEventTypeRegistry.builder().registerEvent("order\ncreated", OrderCreated.class));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SimpleEventTypeRegistry.builder().registerState("order\u0000state", OrderState.class));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SimpleEventTypeRegistry.builder()
                .registerEventAlias("order\u007Fcreated", OrderCreated.class));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SimpleEventTypeRegistry.builder()
                .registerEvent(new EventType("order\u0085created"), OrderCreated.class));
  }

  @Test
  void refusesABlankStateName() {
    assertThrows(
        IllegalArgumentException.class,
        () -> SimpleEventTypeRegistry.builder().registerState(" ", OrderState.class));
  }

  @Test
  void namesAStateClass() {
    var registry =
        SimpleEventTypeRegistry.builder().registerState("order-state", OrderState.class).build();
    assertEquals("order-state", registry.stateTypeOf(OrderState.class));
    assertEquals(OrderState.class, registry.resolveStateType("order-state"));
  }

  @Test
  void registersAStateClassUnderItsSimpleName() {
    var registry = SimpleEventTypeRegistry.builder().registerState(OrderState.class).build();
    assertEquals("OrderState", registry.stateTypeOf(OrderState.class));
  }

  @Test
  void refusesToNameAnUnregisteredStateClass() {
    var registry = SimpleEventTypeRegistry.builder().build();
    var e =
        assertThrows(
            UnregisteredEventClassException.class, () -> registry.stateTypeOf(OrderState.class));
    assertEquals(OrderState.class, e.type());
  }

  @Test
  void aRegistryThatOverridesNoNamingMethodRefusesToName() {
    EventTypeRegistry readOnly =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return OrderCreated.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return OrderState.class;
          }
        };
    var event =
        assertThrows(
            UnsupportedOperationException.class, () -> readOnly.eventTypeOf(OrderCreated.class));
    assertTrue(event.getMessage().contains(readOnly.getClass().getName()), event.getMessage());
    assertTrue(event.getMessage().contains("Override eventTypeOf(Class)"), event.getMessage());
    var state =
        assertThrows(
            UnsupportedOperationException.class, () -> readOnly.stateTypeOf(OrderState.class));
    assertTrue(state.getMessage().contains(readOnly.getClass().getName()), state.getMessage());
    assertTrue(state.getMessage().contains("Override stateTypeOf(Class)"), state.getMessage());
  }

  @Test
  void rejectsDuplicateEventType() {
    assertThrows(
        IllegalStateException.class,
        () ->
            SimpleEventTypeRegistry.builder()
                .registerEvent("OrderCreated", OrderCreated.class)
                .registerEvent("OrderCreated", OrderShipped.class)
                .build());
  }

  @Test
  void rejectsDuplicateStateType() {
    assertThrows(
        IllegalStateException.class,
        () ->
            SimpleEventTypeRegistry.builder()
                .registerState("OrderState", OrderState.class)
                .registerState("OrderState", OrderShipped.class)
                .build());
  }

  @Test
  void registeredTypesReturnsAllRegisteredEventAndStateClasses() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent("OrderCreated", OrderCreated.class)
            .registerEvent("OrderShipped", OrderShipped.class)
            .registerState("OrderState", OrderState.class)
            .build();

    assertEquals(
        java.util.Set.of(OrderCreated.class, OrderShipped.class, OrderState.class),
        java.util.Set.copyOf(registry.registeredTypes()));
  }

  @Test
  void registeredTypesDeduplicatesAClassRegisteredAsBothEventAndState() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent("OrderCreated", OrderCreated.class)
            .registerState("OrderCreated", OrderCreated.class)
            .build();

    assertEquals(
        java.util.List.of(OrderCreated.class), registry.registeredTypes().stream().toList());
  }

  @Test
  void registeredTypesIsEmptyForAnEmptyRegistry() {
    var registry = SimpleEventTypeRegistry.builder().build();
    assertTrue(registry.registeredTypes().isEmpty());
  }

  @Test
  void registeredTypesIsUnmodifiable() {
    var registry =
        SimpleEventTypeRegistry.builder().registerEvent("OrderCreated", OrderCreated.class).build();
    assertThrows(
        UnsupportedOperationException.class,
        () -> registry.registeredTypes().add(OrderShipped.class));
  }

  @Test
  void defaultRegisteredTypesThrowsForImplementationsThatDoNotOverrideIt() {
    // The no-op List.of() default used to let a custom EventTypeRegistry silently disable
    // the @Encrypted plaintext-PII startup guard (CryptoConfigValidator short-circuits on an empty
    // collection). The default must now fail loudly instead of returning an empty collection.
    EventTypeRegistry minimal =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            throw new UnknownEventTypeException("event type", eventType.value(), List.of());
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            throw new UnknownEventTypeException("state type", stateType, List.of());
          }
        };
    var ex = assertThrows(UnsupportedOperationException.class, minimal::registeredTypes);
    assertTrue(ex.getMessage().contains("registeredTypes"), ex.getMessage());
  }
}
