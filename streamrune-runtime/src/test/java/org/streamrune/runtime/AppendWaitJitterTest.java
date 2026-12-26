package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.streamrune.core.subscription.SubscriptionConfig;

/** The polling interval with its jitter, as the poll loops wait for it. */
class AppendWaitJitterTest {

  private static final Duration LONGEST = Duration.ofSeconds(Long.MAX_VALUE);

  @Test
  void theJitterIsAddedToTheInterval() {
    var config = new SubscriptionConfig(false, Duration.ofMillis(500), Duration.ofMillis(100));

    for (int i = 0; i < 100; i++) {
      assertThat(AppendWait.withJitter(config))
          .isBetween(Duration.ofMillis(500), Duration.ofMillis(599));
    }
    assertThat(AppendWait.withJitter(SubscriptionConfig.pollingOnly(Duration.ofMillis(500))))
        .isBetween(Duration.ofMillis(500), Duration.ofSeconds(2));
  }

  @Test
  void anIntervalAboveALongOfMillisecondsIsTheLongestWait() {
    var config = new SubscriptionConfig(false, LONGEST, LONGEST);

    assertThat(AppendWait.withJitter(config)).isEqualTo(Duration.ofMillis(Long.MAX_VALUE));
  }
}
