package org.streamrune.core.types;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.saga.SagaId;

/**
 * An id is never half of a surrogate pair away from another: UTF-8 writes every such half as {@code
 * ?}, so two unequal ids would share one row, one key or one stream.
 */
class UnpairedSurrogateTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  private static final List<String> HALVES =
      List.of("a\uD83D", "\uD83Da", "\uDE00a", "a\uDE00", "\uDE00\uD83D", "\uD83D\uD83D\uDE00");

  /** Each door of each type whose value is a key, a part of one, or a caller's identity. */
  static Stream<Arguments> doors() {
    return Stream.of(
        door("subjectId", SubjectId::new, SubjectId.class),
        door("subjectId", SubjectId::of, SubjectId.class),
        door("idempotencyKey", IdempotencyKey::new, IdempotencyKey.class),
        door("idempotencyKey", IdempotencyKey::of, IdempotencyKey.class),
        door("aggregateId", AggregateId::new, AggregateId.class),
        door("aggregateId", AggregateId::of, AggregateId.class),
        door("aggregateType", AggregateType::new, AggregateType.class),
        door("EventType name", EventType::new, EventType.class),
        door("projectionName", ProjectionName::new, ProjectionName.class),
        door("subscriptionName", SubscriptionName::new, SubscriptionName.class),
        door("commandId", CommandId::new, CommandId.class),
        door("eventId", EventId::new, EventId.class),
        door("correlationId", CorrelationId::new, CorrelationId.class),
        door("causationId", CausationId::new, CausationId.class),
        door("userId", UserId::new, UserId.class),
        door("SagaId value", SagaId::new, SagaId.class),
        door("OutboxEntryId value", OutboxEntryId::new, OutboxEntryId.class));
  }

  private static Arguments door(String name, Function<String, ?> door, Class<?> type) {
    return Arguments.of(name, door, type);
  }

  @ParameterizedTest(name = "{2} ({0})")
  @MethodSource("doors")
  void everyDoorRefusesAHalf(String name, Function<String, ?> door, Class<?> type) {
    for (String half : HALVES) {
      var refused = assertThrows(IllegalArgumentException.class, () -> door.apply(half));
      assertEquals(name + " holds an unpaired surrogate", refused.getMessage());
    }
  }

  @ParameterizedTest(name = "{2} ({0})")
  @MethodSource("doors")
  void jsonThatEscapesAHalfIsNotRead(String name, Function<String, ?> door, Class<?> type) {
    var refused =
        assertThrows(JsonMappingException.class, () -> JSON.readValue("\"a\\ud83d\"", type));
    assertTrue(refused.getMessage().contains(name + " holds an unpaired surrogate"), name);
  }

  @ParameterizedTest(name = "{2} ({0})")
  @MethodSource("doors")
  void pairsAndTheReplacementCharacterAreKept(
      String name, Function<String, ?> door, Class<?> type) {
    for (String text : List.of("a\uD83D\uDE00", "\uD83D\uDE00\uD83D\uDE01", "a?", "a\uFFFD")) {
      assertEquals(text, door.apply(text).toString());
    }
    assertNotEquals(door.apply("a\uD83D\uDE00"), door.apply("a\uD83D\uDE01"));
  }

  @Test
  void aScopedKeyRefusesAHalfInEitherPart() {
    for (String half : HALVES) {
      assertThrows(IllegalArgumentException.class, () -> IdempotencyKey.scopedTo(half, "k"));
      assertThrows(IllegalArgumentException.class, () -> IdempotencyKey.scopedTo("s", half));
    }
  }

  @Test
  void aSagaTypeIsAsciiAnyway() {
    for (String half : HALVES) {
      assertThrows(IllegalArgumentException.class, () -> SagaType.of(half));
    }
  }

  /** Two state classes under one stored name would be read as one of them. */
  @Test
  void aStateTypeNameRefusesAHalf() {
    record State() implements AggregateState {}
    var builder = SimpleEventTypeRegistry.builder();
    var refused =
        assertThrows(
            IllegalArgumentException.class, () -> builder.registerState("S\uD83D", State.class));
    assertEquals("state type name holds an unpaired surrogate", refused.getMessage());
  }

  /** The message never carries the value: it is untrusted input. */
  @Test
  void theRefusalDoesNotEchoTheValue() {
    var refused =
        assertThrows(IllegalArgumentException.class, () -> new SubjectId("alice@home\uD83D"));
    assertFalse(refused.getMessage().contains("alice"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "plain", "\uD83D\uDE00", "\uD83D\uDE00\uD83D\uDE00", "\uFFFF\uE000"})
  void theHelperAcceptsWellFormedText(String text) {
    assertDoesNotThrow(() -> IdConstraints.requirePairedSurrogates(text, "x"));
  }
}
