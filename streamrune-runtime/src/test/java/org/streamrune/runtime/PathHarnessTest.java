package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;

/** The harness brings the events to the projection on each path, and records what it was asked. */
class PathHarnessTest {

  @ParameterizedTest
  @EnumSource(Path.class)
  void theEventsReachTheProjectionOnThePath(Path path) throws Exception {
    try (var harness = new PathHarness(path).sizes(10, 2)) {
      harness.startWith(4);
      harness.awaitCheckpoint(4);

      assertThat(harness.deliveries())
          .extracting(Delivery::offsets)
          .containsExactly(List.of(1L, 2L), List.of(3L, 4L));
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1, 3L, 1, 4L, 1));
      assertThat(harness.calls(Op.COMMIT))
          .allSatisfy(
              call ->
                  assertThat(call.state())
                      .isEqualTo(
                          switch (path) {
                            case CATCH_UP -> "CATCHING_UP";
                            case LIVE -> "LIVE";
                            case SCHEDULED, POLLING -> "";
                          }));
      harness.stop();
      assertThat(harness.awaitEnd().thrown()).isNull();

      harness.append(1);
      harness.start();
      harness.awaitCheckpoint(5);
      assertThat(harness.deliveries().getLast().offsets()).containsExactly(5L);
    }
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void anIdempotentProjectionSavesItsCheckpointAfterTheBatch(Path path) throws Exception {
    try (var harness = new PathHarness(path).atLeastOnce()) {
      harness.offsetFaults.failOnce("saveOffset");
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.applied()).as("applied again").isEqualTo(Map.of(1L, 2, 2L, 2));
    }
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void aStepFailsACallOfTheRunner_andTheLogNamesTheProjection(Path path) throws Exception {
    try (var harness = new PathHarness(path)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              throw new IllegalStateException("scripted");
            }
          });
      harness.startWith(1);

      if (path == Path.POLLING) {
        assertThat(harness.awaitEnd().thrown()).hasMessage("scripted");
      } else {
        harness.awaitCheckpoint(1);
        assertThat(harness.log())
            .anyMatch(
                line ->
                    line.getThrowableProxy() != null
                        && "scripted".equals(line.getThrowableProxy().getMessage()));
      }
    }
  }

  @Test
  void aCronThatFiresOnce_sleepsUntilTheNextDay() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).firesOnce().leased()) {
      harness.startWith(1);
      harness.awaitThat(
          "asleep after the fire",
          () ->
              harness.checkpoint() == 1
                  && harness.state().equals("SLEEPING")
                  && Duration.between(harness.clock.instant(), harness.status().nextFireAt())
                      .equals(Duration.ofDays(1)));

      assertThat(harness.calls(Op.TRY_ACQUIRE)).hasSize(1);
    }
  }

  @Test
  void aStopWhileBusy_returnsWhileTheBatchIsInFlight() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP)) {
      var inFlight = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      harness.onBatch(
          delivery -> {
            inFlight.countDown();
            try {
              release.await();
            } catch (InterruptedException _) {
              Thread.currentThread().interrupt();
            }
          });
      harness.startWith(1);
      inFlight.await();

      Thread stopper = harness.stopWhileBusy();
      assertThat(harness.checkpoint()).isZero();
      release.countDown();

      assertThat(stopper.join(PathHarness.LIMIT)).isTrue();
      assertThat(harness.checkpoint()).isEqualTo(1);
    }
  }
}
