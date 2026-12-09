package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.invoke.MethodHandles;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.EventType;
import org.streamrune.test.UnregisteredSealedTypes;

class SimpleEventTypeRegistrySealedTest {

  sealed interface OrderEvent permits OrderEvent.Created, OrderEvent.Fulfilment {
    record Created(String orderId) implements OrderEvent {}

    sealed interface Fulfilment extends OrderEvent permits Shipped, Delivered {}

    record Shipped(String orderId) implements Fulfilment {}

    record Delivered(String orderId) implements Fulfilment {}
  }

  sealed interface PaymentEvent permits PaymentEvent.Created {
    record Created(String paymentId) implements PaymentEvent {}
  }

  sealed interface Open permits Open.Loose {
    non-sealed interface Loose extends Open {}
  }

  record Plain(String id) {}

  sealed interface StockEvent permits StockEvent.Inbound, StockEvent.Outbound {
    sealed interface Inbound extends StockEvent permits Moved {}

    sealed interface Outbound extends StockEvent permits Moved {}

    record Moved(String sku) implements Inbound, Outbound {}
  }

  @Test
  void registersEveryLeafOfEverySealedLevelUnderItsSimpleName() {
    var registry = SimpleEventTypeRegistry.builder().registerSealed(OrderEvent.class).build();
    assertEquals(new EventType("Created"), registry.eventTypeOf(OrderEvent.Created.class));
    assertEquals(new EventType("Shipped"), registry.eventTypeOf(OrderEvent.Shipped.class));
    assertEquals(new EventType("Delivered"), registry.eventTypeOf(OrderEvent.Delivered.class));
  }

  @Test
  void aNamingFunctionKeepsTwoHierarchiesWithTheSameSimpleNamesApart() {
    var registry =
        SimpleEventTypeRegistry.builder()
            .registerSealed(OrderEvent.class, leaf -> "order." + leaf.getSimpleName())
            .registerSealed(PaymentEvent.class, leaf -> "payment." + leaf.getSimpleName())
            .build();
    assertEquals(new EventType("order.Created"), registry.eventTypeOf(OrderEvent.Created.class));
    assertEquals(
        new EventType("payment.Created"), registry.eventTypeOf(PaymentEvent.Created.class));
  }

  @Test
  void twoHierarchiesWithTheSameSimpleNamesCollideWithoutANamingFunction() {
    var builder = SimpleEventTypeRegistry.builder().registerSealed(OrderEvent.class);
    assertThrows(IllegalStateException.class, () -> builder.registerSealed(PaymentEvent.class));
  }

  @Test
  void refusesARootThatIsNotSealed() {
    assertThrows(
        IllegalArgumentException.class,
        () -> SimpleEventTypeRegistry.builder().registerSealed(Plain.class));
  }

  @Test
  void refusesALeafWhoseImplementationsCannotBeListed() {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SimpleEventTypeRegistry.builder().registerSealed(Open.class));
    assertTrue(e.getMessage().contains(Open.Loose.class.getName()));
  }

  @Test
  void refusesASealedRootWhosePermittedSubclassesCannotBeRead() {
    Class<?> unreadable = UnregisteredSealedTypes.sealedInterface(MethodHandles.lookup());
    assertThrows(
        IllegalStateException.class,
        () -> SimpleEventTypeRegistry.builder().registerSealed(unreadable));
  }

  @Test
  void refusesANamingFunctionThatReturnsNoName() {
    var blank =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SimpleEventTypeRegistry.builder().registerSealed(PaymentEvent.class, leaf -> " "));
    assertTrue(blank.getMessage().contains(PaymentEvent.Created.class.getName()));
    assertThrows(
        IllegalArgumentException.class,
        () -> SimpleEventTypeRegistry.builder().registerSealed(PaymentEvent.class, leaf -> null));
  }

  @Test
  void refusesANamingFunctionThatNamesTwoLeavesAlike() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                SimpleEventTypeRegistry.builder().registerSealed(OrderEvent.class, leaf -> "same"));
    assertTrue(e.getMessage().contains(OrderEvent.Created.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains(OrderEvent.Shipped.class.getName()), e.getMessage());
  }

  @Test
  void aRefusedNameOfTheLastLeafLeavesTheBuilderAsItWas() {
    var builder = SimpleEventTypeRegistry.builder();
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                builder.registerSealed(
                    OrderEvent.class,
                    leaf -> leaf == OrderEvent.Delivered.class ? "delivered\n" : leaf.getName()));
    assertTrue(e.getMessage().contains(OrderEvent.Delivered.class.getName()), e.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            builder.registerSealed(
                OrderEvent.class,
                leaf -> leaf == OrderEvent.Delivered.class ? "x".repeat(256) : leaf.getName()));
    assertTrue(builder.build().registeredTypes().isEmpty());
  }

  @Test
  void aCollisionWithARegisteredNameLeavesTheBuilderAsItWas() {
    var builder =
        SimpleEventTypeRegistry.builder().registerEvent("Delivered", PaymentEvent.Created.class);
    var e =
        assertThrows(IllegalStateException.class, () -> builder.registerSealed(OrderEvent.class));
    assertTrue(e.getMessage().contains(OrderEvent.Delivered.class.getName()), e.getMessage());
    assertEquals(
        List.of(PaymentEvent.Created.class), List.copyOf(builder.build().registeredTypes()));
  }

  @Test
  void aLeafWithACanonicalNameIsRefusedAndNothingIsRegistered() {
    var builder =
        SimpleEventTypeRegistry.builder()
            .registerEvent("order.delivered", OrderEvent.Delivered.class);
    var e =
        assertThrows(IllegalStateException.class, () -> builder.registerSealed(OrderEvent.class));
    assertTrue(e.getMessage().contains("order.delivered"), e.getMessage());
    assertEquals(
        List.of(OrderEvent.Delivered.class), List.copyOf(builder.build().registeredTypes()));
  }

  @Test
  void registersALeafReachedThroughTwoSealedLevelsOnce() {
    var registry = SimpleEventTypeRegistry.builder().registerSealed(StockEvent.class).build();
    assertEquals(new EventType("Moved"), registry.eventTypeOf(StockEvent.Moved.class));
    assertEquals(1, registry.registeredTypes().size());
  }
}
