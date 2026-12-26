package org.streamrune.core.upcasting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.EventType;

/** Every step of an upcaster receives a mutable map, whatever the step before it returned. */
class UpcasterStepInputTest {

  private static final EventType TYPE = new EventType("OrderPlaced");

  @Test
  void aStepMayMutateItsInputAfterAStepThatReturnedAnImmutableMap() {
    var chain =
        chainTo3(
            (data, from) -> {
              if (from == 1) {
                return Map.of("id", data.get("id"), "currency", "CZK");
              }
              data.put("channel", "web");
              return data;
            });

    assertThat(chain.upcast(TYPE, Map.of("id", "o-1"), 1))
        .isEqualTo(Map.of("id", "o-1", "currency", "CZK", "channel", "web"));
  }

  @Test
  void aStepThatReturnsNullIsNamed() {
    var chain =
        chainTo3(
            (data, from) -> {
              if (from == 1) {
                return null;
              }
              data.put("channel", "web");
              return data;
            });

    assertThatThrownBy(() -> chain.upcast(TYPE, Map.of("id", "o-1"), 1))
        .hasMessageContaining("OrderPlaced");
  }

  private static UpcasterChain chainTo3(
      BiFunction<Map<String, Object>, Integer, Map<String, Object>> steps) {
    return new UpcasterChain(
        List.of(
            new EventUpcaster() {
              @Override
              public EventType eventType() {
                return TYPE;
              }

              @Override
              public int currentVersion() {
                return 3;
              }

              @Override
              public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
                return steps.apply(eventData, fromVersion);
              }
            }));
  }
}
