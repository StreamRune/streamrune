package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class StartupSettingsTest {

  static Stream<Duration> usable() {
    return Stream.of(
        null, Duration.ZERO, Duration.ofSeconds(-1), Duration.ofMillis(1), Duration.ofSeconds(30));
  }

  @ParameterizedTest
  @MethodSource("usable")
  void aKeepAliveIntervalOfAMillisecondOrNoneIsAccepted(Duration interval) {
    assertThatCode(() -> StartupSettings.requireSseKeepAliveInterval(interval))
        .doesNotThrowAnyException();
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 999_999})
  void aPositiveKeepAliveIntervalBelowAMillisecondIsRefused(long nanos) {
    Duration interval = Duration.ofNanos(nanos);
    assertThatThrownBy(() -> StartupSettings.requireSseKeepAliveInterval(interval))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "streamrune.sse.keep-alive-interval must be at least 1ms, or zero or negative for no"
                + " keepalive; got: "
                + interval);
  }

  @Test
  void aLagThresholdIsAtLeastOne() {
    assertThatCode(() -> StartupSettings.requireLagThreshold(1)).doesNotThrowAnyException();
    assertThatThrownBy(() -> StartupSettings.requireLagThreshold(0))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("streamrune.subscription.health.lag-threshold must be at least 1, got: 0");
  }

  @Test
  void aStopTimeoutIsAtLeastOneMillisecond() {
    assertThat(StartupSettings.requireBackgroundStopTimeout(Duration.ofMillis(1)))
        .isEqualTo(Duration.ofMillis(1));
    for (Duration refused :
        List.of(Duration.ZERO, Duration.ofSeconds(-1), Duration.ofNanos(999_999))) {
      assertThatThrownBy(() -> StartupSettings.requireBackgroundStopTimeout(refused))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("streamrune.background.stop-timeout must be at least 1ms, got: " + refused);
    }
  }
}
