package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** How long a close waits, as an application or an integration names it, on every loop. */
class StopTimeoutTest {

  private static final Duration NAMED = Duration.ofMillis(1500);

  @ParameterizedTest
  @EnumSource
  void aLoopThatNamesNone_waits30Seconds(LoopHarness.Loop loop) {
    try (var harness = new LoopHarness(loop).noStopTimeout()) {
      assertThat(BackgroundStopTimeout.effectiveOf(harness.loop()))
          .isEqualTo(Duration.ofSeconds(30));
    }
  }

  @ParameterizedTest
  @EnumSource
  void aLoopWaitsWhatItsBuilderNames(LoopHarness.Loop loop) {
    try (var harness = new LoopHarness(loop).stopTimeout(NAMED)) {
      assertThat(BackgroundStopTimeout.effectiveOf(harness.loop())).isEqualTo(NAMED);
    }
  }

  @ParameterizedTest
  @EnumSource
  void oneMillisecondIsTheLeast(LoopHarness.Loop loop) {
    try (var harness = new LoopHarness(loop).stopTimeout(Duration.ofMillis(1))) {
      assertThat(BackgroundStopTimeout.effectiveOf(harness.loop())).isEqualTo(Duration.ofMillis(1));
    }
  }

  static Stream<Arguments> refused() {
    return Stream.of(LoopHarness.Loop.values())
        .flatMap(
            loop ->
                Stream.of(Duration.ZERO, Duration.ofSeconds(-1), Duration.ofNanos(999_999))
                    .map(bad -> Arguments.of(loop, bad)));
  }

  @ParameterizedTest
  @MethodSource
  void refused(LoopHarness.Loop loop, Duration bad) {
    try (var harness = new LoopHarness(loop).stopTimeout(bad)) {
      assertThatIllegalArgumentException()
          .isThrownBy(harness::loop)
          .withMessage("stopTimeout must be non-null and at least 1ms, got: " + bad);
    }
  }

  @ParameterizedTest
  @EnumSource
  void nullIsRefused(LoopHarness.Loop loop) {
    try (var harness = new LoopHarness(loop).stopTimeout(null)) {
      assertThatIllegalArgumentException()
          .isThrownBy(harness::loop)
          .withMessageStartingWith("stopTimeout must be non-null and at least 1ms")
          .withMessageEndingWith("got: null");
    }
  }

  @ParameterizedTest
  @EnumSource
  void aTimeoutAboveALongOfMilliseconds_endsWithTheThread(LoopHarness.Loop loop) {
    try (var harness = new LoopHarness(loop).stopTimeout(Duration.ofSeconds(Long.MAX_VALUE))) {
      harness.start();
      Thread thread = harness.awaitStep(1);
      harness.closeLoop();
      harness.closeLoop();
      assertThat(thread.isAlive()).isFalse();
      assertThat(harness.complaints()).isEmpty();
    }
  }

  @Test
  void theDefaultOfADeployment_reachesATimeoutRunnerThatNamesNone() {
    try (var none = new LoopHarness(LoopHarness.Loop.SAGA_TIMEOUT).noStopTimeout();
        var named =
            new LoopHarness(LoopHarness.Loop.SAGA_TIMEOUT).stopTimeout(Duration.ofSeconds(30))) {
      var runners =
          List.<SagaTimeoutRunner<?>>of(
              (SagaTimeoutRunner<?>) none.loop(), (SagaTimeoutRunner<?>) named.loop());

      assertThat(BackgroundStopTimeout.applyDefault(runners, NAMED)).isEqualTo(1);

      assertThat(BackgroundStopTimeout.effectiveOf(none.loop())).isEqualTo(NAMED);
      assertThat(BackgroundStopTimeout.effectiveOf(named.loop())).isEqualTo(Duration.ofSeconds(30));
    }
  }

  @Test
  void theDefaultOfADeployment_boundsTheCloseOfARunnerThatWasStartedBefore() {
    try (var harness = new LoopHarness(LoopHarness.Loop.SAGA_TIMEOUT).noStopTimeout()) {
      var hold = harness.hold();
      harness.onStep(_ -> hold.stay()).start();
      hold.awaitEntered();

      BackgroundStopTimeout.applyDefault(
          List.of((SagaTimeoutRunner<?>) harness.loop()), Duration.ofMillis(50));
      harness.closeLoop();

      assertThat(harness.complaints())
          .singleElement()
          .asString()
          .startsWith("SagaTimeoutRunner poll thread did not stop within 50ms of close()");
    }
  }

  @Test
  void theDefaultOfADeployment_isCheckedLikeABuildersValue_withoutARunnerToo() {
    assertThat(BackgroundStopTimeout.applyDefault(null, NAMED)).isZero();
    assertThatIllegalArgumentException()
        .isThrownBy(() -> BackgroundStopTimeout.applyDefault(List.of(), Duration.ZERO))
        .withMessageStartingWith("stopTimeout must be non-null and at least 1ms");
  }

  @Test
  void whatIsNoBackgroundLoopHasNoStopTimeout() {
    AutoCloseable other = () -> {};
    assertThatIllegalArgumentException()
        .isThrownBy(() -> BackgroundStopTimeout.effectiveOf(other))
        .withMessageEndingWith("has no stop timeout");
  }
}
