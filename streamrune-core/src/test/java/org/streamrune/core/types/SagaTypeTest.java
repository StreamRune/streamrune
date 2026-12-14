package org.streamrune.core.types;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.ValueInstantiationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SagaTypeTest {

  @Test
  void constructsWithValue() {
    assertEquals("order-fulfillment", new SagaType("order-fulfillment").value());
  }

  @Test
  void ofIsTheConstructor() {
    assertEquals(SagaType.of("order-fulfillment"), new SagaType("order-fulfillment"));
  }

  @Test
  void rejectsNull() {
    assertThrows(IllegalArgumentException.class, () -> new SagaType(null));
  }

  @ParameterizedTest
  @ValueSource(strings = {"a", "order-fulfillment", "billing.refund", "refund_v2", "a.b-c_d.9"})
  void acceptsNamesInTheSyntax(String name) {
    assertEquals(name, SagaType.of(name).value());
    assertTrue(SagaType.SYNTAX.matcher(name).matches());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        " ",
        "Order",
        "order Fulfillment",
        "orderFulfillment",
        "9lives",
        "-order",
        ".order",
        "_order",
        "order:fulfillment",
        "order/fulfillment",
        "org.shop.Sagas$OrderState",
        "zażółć",
        "order\u0000",
        "order​",
        "order\n",
      })
  void refusesNamesOutsideTheSyntax(String name) {
    var thrown = assertThrows(IllegalArgumentException.class, () -> SagaType.of(name));
    assertTrue(thrown.getMessage().contains(SagaType.SYNTAX.pattern()), thrown.getMessage());
    if (!name.isBlank()) {
      assertFalse(thrown.getMessage().contains(name), "the message does not echo the value");
    }
  }

  @Test
  void theLongestNameIsOneHundredCharacters() {
    assertEquals(100, SagaType.MAX_LENGTH);
    String longest = "a" + "b".repeat(99);
    assertEquals(longest, SagaType.of(longest).value());
    var thrown = assertThrows(IllegalArgumentException.class, () -> SagaType.of(longest + "c"));
    assertTrue(thrown.getMessage().contains("at most 100"), thrown.getMessage());
  }

  @Test
  void everyLeaseNameOfTheLongestNameFitsASubscriptionName() {
    String longest = "a".repeat(SagaType.MAX_LENGTH);
    assertEquals(
        "saga-compensation-retry:" + longest,
        SubscriptionName.of("saga-compensation-retry:" + longest).value());
  }

  @Test
  void toStringReturnsValue() {
    assertEquals("payment", SagaType.of("payment").toString());
  }

  @Test
  void serializesAsPlainStringAndRoundTrips() throws Exception {
    var mapper = new ObjectMapper();
    var type = SagaType.of("order-fulfillment");
    assertEquals("\"order-fulfillment\"", mapper.writeValueAsString(type));
    assertEquals(type, mapper.readValue("\"order-fulfillment\"", SagaType.class));
  }

  @Test
  void theJsonDecodeAppliesTheSyntax() {
    var mapper = new ObjectMapper();
    var thrown =
        assertThrows(
            ValueInstantiationException.class,
            () -> mapper.readValue("\"org.shop.OrderState\"", SagaType.class));
    assertTrue(thrown.getMessage().contains(SagaType.SYNTAX.pattern()), thrown.getMessage());
  }
}
