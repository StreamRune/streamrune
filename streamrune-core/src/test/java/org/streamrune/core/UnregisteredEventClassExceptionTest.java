package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class UnregisteredEventClassExceptionTest {

  record OrderState(String id) {}

  @Test
  void anEventRefusalPointsAtEventRegistration() {
    var e = new UnregisteredEventClassException("event", OrderState.class);
    assertEquals(OrderState.class, e.type());
    assertTrue(e.getMessage().contains("No event type name"), e.getMessage());
    assertTrue(e.getMessage().contains("registerEvent"), e.getMessage());
  }

  @Test
  void aStateRefusalPointsAtStateRegistration() {
    var e = new UnregisteredEventClassException("state", OrderState.class);
    assertTrue(e.getMessage().contains("No state type name"), e.getMessage());
    assertTrue(e.getMessage().contains("registerState"), e.getMessage());
    assertTrue(e.getMessage().contains(OrderState.class.getName()), e.getMessage());
  }

  @Test
  void refusesAKindThatIsNeitherEventNorState() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new UnregisteredEventClassException("command", OrderState.class));
    assertThrows(
        IllegalArgumentException.class,
        () -> new UnregisteredEventClassException((String) null, OrderState.class));
  }

  @Test
  void aCallerMessageIsKeptAsItIs() {
    var e = new UnregisteredEventClassException(OrderState.class, "refused by the store");
    assertEquals("refused by the store", e.getMessage());
    assertEquals(OrderState.class, e.type());
  }
}
