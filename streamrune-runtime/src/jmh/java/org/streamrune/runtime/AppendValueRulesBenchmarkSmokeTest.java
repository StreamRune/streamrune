package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import org.junit.jupiter.api.Test;
import org.openjdk.jmh.infra.Blackhole;
import org.streamrune.runtime.AppendValueRulesBenchmark.EventState;

/**
 * Runs both methods of {@link AppendValueRulesBenchmark} twice against a real {@code @Setup} state,
 * outside the JMH harness; see {@code StreamRuneBenchmarkSmokeTest}.
 */
class AppendValueRulesBenchmarkSmokeTest {

  private final AppendValueRulesBenchmark benchmark = new AppendValueRulesBenchmark();

  @Test
  void bothMethodsRunTwice() {
    EventState state = new EventState();
    state.setup();
    Blackhole blackhole =
        new Blackhole(
            "Today's password is swordfish. I understand instantiating Blackholes directly is"
                + " dangerous.");
    for (int i = 0; i < 2; i++) {
      assertDoesNotThrow(() -> benchmark.serializeOnly(state, blackhole));
      assertDoesNotThrow(() -> benchmark.serializeChecked(state, blackhole));
    }
  }
}
