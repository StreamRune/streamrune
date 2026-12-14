package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class UnregisteredCommandClassExceptionTest {

  record ShipOrder(String orderId) {}

  @Test
  void theRefusalNamesTheClassAndTheLineThatFixesIt() {
    var e = UnregisteredCommandClassException.forCommand(ShipOrder.class);
    assertSame(ShipOrder.class, e.type());
    assertTrue(e.getMessage().contains(ShipOrder.class.getName()), e.getMessage());
    assertTrue(
        e.getMessage()
            .contains(
                "CommandNames.name(\"ShipOrder\", "
                    + ShipOrder.class.getCanonicalName()
                    + ".class)"),
        e.getMessage());
    assertTrue(e.getMessage().contains("registerCommand"), e.getMessage());
  }

  sealed interface Flag permits Toggle {}

  enum Toggle implements Flag {
    ON {
      @Override
      public String toString() {
        return "on";
      }
    },
    OFF
  }

  @Test
  void theConstantOfAnEnumWithClassBodiesIsToldToRemoveTheBodies() {
    var e = UnregisteredCommandClassException.forCommand(Toggle.ON.getClass());
    assertSame(Toggle.ON.getClass(), e.type());
    assertTrue(e.getMessage().contains(Toggle.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains("Remove the constant bodies"), e.getMessage());
    assertFalse(e.getMessage().contains("CommandNames.name("), e.getMessage());
  }

  @Test
  void itIsAnIllegalStateNotAnIllegalArgument() {
    var e = UnregisteredCommandClassException.forCommand(ShipOrder.class);
    assertInstanceOf(IllegalStateException.class, e);
    assertFalse(IllegalArgumentException.class.isInstance(e));
  }

  @Test
  void aClassWithoutASimpleNameGetsAPlaceholderInTheFixLine() {
    var anonymous = new Object() {}.getClass();
    var e = UnregisteredCommandClassException.forCommand(anonymous);
    assertTrue(e.getMessage().contains("CommandNames.name(\"<name>\", "), e.getMessage());
    assertTrue(e.getMessage().contains(anonymous.getName()), e.getMessage());
  }

  @Test
  void aCallerMessageAndCauseAreKept() {
    var cause = new UnsupportedOperationException("cannot name");
    var withCause = new UnregisteredCommandClassException(ShipOrder.class, "refused", cause);
    assertEquals("refused", withCause.getMessage());
    assertSame(cause, withCause.getCause());
    assertSame(ShipOrder.class, withCause.type());
    var plain = new UnregisteredCommandClassException(ShipOrder.class, "refused");
    assertEquals("refused", plain.getMessage());
    assertSame(ShipOrder.class, plain.type());
  }

  @Test
  void refusesANullClass() {
    assertThrows(
        NullPointerException.class, () -> UnregisteredCommandClassException.forCommand(null));
    assertThrows(
        NullPointerException.class, () -> new UnregisteredCommandClassException(null, "m"));
    assertThrows(
        NullPointerException.class,
        () -> new UnregisteredCommandClassException(null, "m", new RuntimeException()));
  }
}
