package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class UnregisteredEventClassExceptionTest {

  record OrderState(String id) {}

  @Test
  void anEventRefusalPointsAtEventRegistration() {
    var e = UnregisteredEventClassException.forEvent(OrderState.class);
    assertEquals(OrderState.class, e.type());
    assertTrue(e.getMessage().contains("No event type name"), e.getMessage());
    assertTrue(e.getMessage().contains("registerEvent"), e.getMessage());
  }

  @Test
  void aStateRefusalPointsAtStateRegistration() {
    var e = UnregisteredEventClassException.forState(OrderState.class);
    assertTrue(e.getMessage().contains("No state type name"), e.getMessage());
    assertTrue(e.getMessage().contains("registerState"), e.getMessage());
    assertTrue(e.getMessage().contains(OrderState.class.getName()), e.getMessage());
  }

  @Test
  void theFactoriesRefuseANullClass() {
    assertThrows(NullPointerException.class, () -> UnregisteredEventClassException.forEvent(null));
    assertThrows(NullPointerException.class, () -> UnregisteredEventClassException.forState(null));
    assertThrows(
        NullPointerException.class, () -> new UnregisteredEventClassException(null, "message"));
  }

  @Test
  void aCauseIsKeptWithTheCallersMessage() {
    var cause = new UnsupportedOperationException("no write side");
    var e = new UnregisteredEventClassException(OrderState.class, "cannot name it", cause);
    assertEquals("cannot name it", e.getMessage());
    assertSame(cause, e.getCause());
    assertEquals(OrderState.class, e.type());
  }

  @Test
  void aCallerMessageIsKeptAsItIs() {
    var e = new UnregisteredEventClassException(OrderState.class, "refused by the store");
    assertEquals("refused by the store", e.getMessage());
    assertEquals(OrderState.class, e.type());
  }
}
