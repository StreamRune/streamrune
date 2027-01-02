package org.streamrune.runtime;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import org.awaitility.Awaitility;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/** The moment between the end of a start and the stop it runs itself, which no runner can hold. */
class ProjectionRunnerLifecycleTest {

  private final ProjectionRunnerLifecycle lifecycle =
      new ProjectionRunnerLifecycle("runner", LoggerFactory.getLogger(getClass()));
  private final List<String> launched = new ArrayList<>();
  private final List<String> ended = new ArrayList<>();

  /** Another stop ends the first start meanwhile, and the runner is started again. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theStopOfAStart_leavesTheNextStartAlone(boolean failing) throws Exception {
    var preparing = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    var atItsStop = new CountDownLatch(1);
    var stopNow = new CountDownLatch(1);
    var first =
        new FutureTask<>(
            () ->
                lifecycle.start(
                    start -> {
                      start.admit(() -> launched.add("first"));
                      preparing.countDown();
                      await(goOn);
                      if (failing) {
                        throw new IllegalStateException("application");
                      }
                    },
                    start -> {
                      atItsStop.countDown();
                      await(stopNow);
                      end(start);
                    }),
            null);
    Thread.ofPlatform().start(first);
    await(preparing);
    var stop = new FutureTask<>(() -> lifecycle.stop(this::end), null);
    Thread stopper = Thread.ofPlatform().start(stop);
    Awaitility.await() // until it has requested the stop, and waits for the start
        .atMost(Duration.ofSeconds(10))
        .until(() -> stopper.getState() == Thread.State.TIMED_WAITING);
    goOn.countDown();
    await(atItsStop);
    stop.get(10, SECONDS);

    lifecycle.start(
        next -> {
          next.admit(() -> launched.add("second"));
          stopNow.countDown();
          if (failing) {
            assertThatThrownBy(() -> first.get(10, SECONDS))
                .hasCauseInstanceOf(IllegalStateException.class);
          } else {
            get(first);
          }
          assertThat(next.admit(() -> launched.add("third"))).isTrue();
        },
        this::end);

    assertThat(ended).containsExactly("first");
    assertThat(launched).containsExactly("second", "third");
    assertThat(lifecycle.isStarted()).isTrue();
  }

  private void end(ProjectionRunnerLifecycle.Start start) {
    boolean requested =
        start.requestStop(
            () -> {
              ended.addAll(launched);
              launched.clear();
            });
    if (requested && start.awaitOver(10_000)) {
      start.release(() -> {});
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertThat(latch.await(10, SECONDS)).isTrue();
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  private static void get(FutureTask<?> task) {
    try {
      task.get(10, SECONDS);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }
}
