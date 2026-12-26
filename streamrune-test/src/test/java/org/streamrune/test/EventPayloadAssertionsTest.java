package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.types.EventType;
import org.streamrune.core.upcasting.EventUpcaster;

class EventPayloadAssertionsTest {

  record Placed(String orderId, String currency, Instant at) implements DomainEvent {}

  /** Writes a property it cannot read back: the getter is serialized, nothing binds it. */
  record Drifted(String orderId) implements DomainEvent {
    public String getSummary() {
      return "order " + orderId;
    }
  }

  @Test
  void anEventThatRoundTripsIsReturnedBound() {
    var event = new Placed("o-1", "EUR", Instant.parse("2026-01-01T00:00:00Z"));
    assertEquals(event, EventPayloadAssertions.assertRoundTrips(event));
  }

  @Test
  void anEventThatDoesNotReadWhatItWrites_fails() {
    var failure =
        assertThrows(
            AssertionError.class,
            () -> EventPayloadAssertions.assertRoundTrips(new Drifted("o-1")));
    assertTrue(failure.getMessage().contains("summary"), failure.getMessage());
  }

  @Test
  void anUpcasterThatWritesTheRightKeyBinds() {
    Placed upcast =
        EventPayloadAssertions.assertUpcastBinds(
            addingKey("currency"),
            Map.of("orderId", "o-1", "at", "2026-01-01T00:00:00Z"),
            1,
            Placed.class);
    assertEquals("EUR", upcast.currency());
  }

  @Test
  void anUpcasterThatWritesAMisspelledKey_failsAtTestTime() {
    var failure =
        assertThrows(
            AssertionError.class,
            () ->
                EventPayloadAssertions.assertUpcastBinds(
                    addingKey("curency"),
                    Map.of("orderId", "o-1", "at", "2026-01-01T00:00:00Z"),
                    1,
                    Placed.class));
    assertTrue(failure.getMessage().contains("does not bind to"), failure.getMessage());
    assertTrue(failure.getMessage().contains("curency"), failure.getMessage());
  }

  record Priced(BigDecimal price, BigDecimal vat) implements DomainEvent {}

  private static EventUpcaster computingVat(UnaryOperator<Object> vat) {
    return new EventUpcaster() {
      @Override
      public EventType eventType() {
        return new EventType("Priced");
      }

      @Override
      public int currentVersion() {
        return 2;
      }

      @Override
      public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
        eventData.put("vat", vat.apply(eventData.get("price")));
        return eventData;
      }
    };
  }

  @Test
  void storedJsonReachesTheUpcasterAsTheStoreReadsIt() {
    Priced upcast =
        EventPayloadAssertions.assertUpcastBinds(
            computingVat(price -> ((BigDecimal) price).movePointLeft(1)),
            "{\"price\":12345678901234567.890}",
            1,
            Priced.class);

    assertEquals(new BigDecimal("12345678901234567.890"), upcast.price());
    assertEquals(new BigDecimal("1234567890123456.7890"), upcast.vat());
  }

  @Test
  void aStepThatCastsADecimalToDouble_failsOnStoredJson() {
    var casting = computingVat(price -> (Double) price / 10);

    assertThrows(
        ClassCastException.class,
        () ->
            EventPayloadAssertions.assertUpcastBinds(
                casting, "{\"price\":10.50}", 1, Priced.class));
  }

  @Test
  void textThatIsNotAJsonObject_isRefused() {
    for (String text : List.of("null", "[1]", "{\"price\":")) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              EventPayloadAssertions.assertUpcastBinds(
                  computingVat(price -> price), text, 1, Priced.class));
    }
  }

  private static EventUpcaster addingKey(String key) {
    return new EventUpcaster() {
      @Override
      public EventType eventType() {
        return new EventType("Placed");
      }

      @Override
      public int currentVersion() {
        return 2;
      }

      @Override
      public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
        var next = new HashMap<>(eventData);
        next.putIfAbsent(key, "EUR");
        return next;
      }
    };
  }
}
