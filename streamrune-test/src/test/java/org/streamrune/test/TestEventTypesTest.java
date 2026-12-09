package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.types.EventType;

class TestEventTypesTest {

  record Placed(String id) {}

  static final class Outer {
    record Placed(String id) {}
  }

  record Cart(String id) {}

  @Test
  void namesAnyClassByItsSimpleNameAndResolvesWhatItNamed() {
    EventTypeRegistry registry = TestEventTypes.simpleNames();
    assertEquals(new EventType("Placed"), registry.eventTypeOf(Placed.class));
    assertEquals(Placed.class, registry.resolveEventType(new EventType("Placed")));
    assertTrue(registry.registeredTypes().contains(Placed.class));
  }

  @Test
  void doesNotResolveANameItNeverHandedOut() {
    assertThrows(
        UnknownEventTypeException.class,
        () -> TestEventTypes.simpleNames().resolveEventType(new EventType("Placed")));
  }

  @Test
  void refusesTwoClassesWithOneSimpleName() {
    EventTypeRegistry registry = TestEventTypes.simpleNames();
    registry.eventTypeOf(Placed.class);
    var e =
        assertThrows(IllegalStateException.class, () -> registry.eventTypeOf(Outer.Placed.class));
    assertTrue(e.getMessage().contains(Placed.class.getName()));
    assertTrue(e.getMessage().contains(Outer.Placed.class.getName()));
  }

  @Test
  void namesAndResolvesStateClasses() {
    EventTypeRegistry registry = TestEventTypes.simpleNames();
    assertEquals("Cart", registry.stateTypeOf(Cart.class));
    assertEquals(Cart.class, registry.resolveStateType("Cart"));
  }

  @Test
  void eachCallReturnsARegistryOfItsOwn() {
    TestEventTypes.simpleNames().eventTypeOf(Placed.class);
    assertTrue(TestEventTypes.simpleNames().registeredTypes().isEmpty());
  }

  @Test
  void simpleNameIsTheNameAlone() {
    assertEquals(new EventType("Placed"), TestEventTypes.simpleName(Placed.class));
  }

  @Test
  void namesOneClassAgainUnderTheSameName() {
    EventTypeRegistry registry = TestEventTypes.simpleNames();
    registry.eventTypeOf(Placed.class);
    assertEquals(new EventType("Placed"), registry.eventTypeOf(Placed.class));
    assertEquals(1, registry.registeredTypes().size());
  }

  @Test
  void doesNotResolveAStateNameItNeverHandedOut() {
    assertThrows(
        UnknownEventTypeException.class,
        () -> TestEventTypes.simpleNames().resolveStateType("Cart"));
  }

  @Test
  void refusesAClassWithoutASimpleName() {
    Class<?> anonymous = new Object() {}.getClass();
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> TestEventTypes.simpleNames().eventTypeOf(anonymous));
    assertTrue(e.getMessage().contains(anonymous.getName()));
    assertThrows(IllegalArgumentException.class, () -> TestEventTypes.simpleName(anonymous));
  }

  @Test
  void listsTheClassesInTheOrderTheyWereFirstNamed() {
    EventTypeRegistry registry = TestEventTypes.simpleNames();
    registry.stateTypeOf(Cart.class);
    registry.eventTypeOf(Placed.class);
    registry.eventTypeOf(Outer.class);
    registry.stateTypeOf(Cart.class);
    assertEquals(List.of(Cart.class, Placed.class, Outer.class), registry.registeredTypes());
  }
}
