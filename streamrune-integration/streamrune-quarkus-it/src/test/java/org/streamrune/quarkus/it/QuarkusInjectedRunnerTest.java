package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandExecuted;
import org.streamrune.quarkus.StreamRuneLifecycle;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.InboxRetentionSweeper;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.OutboxRetentionSweeper;
import org.streamrune.runtime.ProjectionState;
import org.streamrune.runtime.SagaDeadLetterRetentionSweeper;
import org.streamrune.runtime.ScheduledProjectionRunner;

/**
 * A runner an application injects is the one the framework started: it reports what runs, refuses a
 * {@code reset} and a second {@code start} while it runs, and stops what runs.
 */
@QuarkusTest
@TestProfile(QuarkusInjectedRunnerTest.EveryRunner.class)
@QuarkusTestResource(PostgresResource.class)
class QuarkusInjectedRunnerTest {

  /** Every background runner of the framework, polling often. */
  public static class EveryRunner implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          RunnerApplication.ENABLED,
          "true",
          "streamrune.outbox.enabled",
          "true",
          "streamrune.dead-letter.enabled",
          "true",
          "streamrune.polling-interval",
          "50ms",
          "streamrune.polling-jitter",
          "10ms");
    }
  }

  private static final ProjectionName CONTINUOUS =
      ProjectionName.of(RunnerApplication.Continuous.NAME);
  private static final ProjectionName SCHEDULED =
      ProjectionName.of(RunnerApplication.Scheduled.NAME);

  /** Long enough for a rewound checkpoint to be read: many polls, and two ticks of the cron. */
  private static final Duration A_FEW_POLLS = Duration.ofSeconds(3);

  @Inject StreamRuneLifecycle lifecycle;
  @Inject CommandBus commands;
  @Inject RunnerApplication.Continuous continuous;
  @Inject RunnerApplication.Scheduled scheduled;

  @Inject MultiProjectionRunner projectionRunner;
  @Inject Instance<MultiProjectionRunner> projectionRunnerLookup;
  @Inject ScheduledProjectionRunner scheduledRunner;
  @Inject OutboxPoller outboxPoller;
  @Inject OutboxRetentionSweeper outboxSweeper;
  @Inject InboxRetentionSweeper inboxSweeper;
  @Inject SagaDeadLetterRetentionSweeper sagaDeadLetterSweeper;
  @Inject DeadLetterRetentionSweeper deadLetterSweeper;
  @Inject DeadLetterRetryRunner retryRunner;

  private final SoftAssertions softly = new SoftAssertions();
  private ContractCommandExecuted event;

  @BeforeEach
  void anEventBothProjectionsHaveProcessed() throws Exception {
    continuous.forget();
    scheduled.forget();
    event = execute();
    await(() -> continuous.handed().contains(event) && scheduled.handed().contains(event));
    await(
        () ->
            lifecycle.multiProjectionRunner().status().get(CONTINUOUS).state()
                == ProjectionState.LIVE);
  }

  @Test
  void everyInjectedRunnerIsTheOneTheFrameworkStarted() {
    softly.assertThat(projectionRunner).isSameAs(lifecycle.multiProjectionRunner());
    softly.assertThat(projectionRunnerLookup.get()).isSameAs(lifecycle.multiProjectionRunner());
    softly.assertThat(scheduledRunner).isSameAs(lifecycle.scheduledProjectionRunner());
    softly.assertThat(outboxPoller).isSameAs(lifecycle.outboxPoller());
    softly.assertThat(outboxSweeper).isSameAs(lifecycle.outboxRetentionSweeper());
    softly.assertThat(inboxSweeper).isSameAs(lifecycle.inboxRetentionSweeper());
    softly.assertThat(sagaDeadLetterSweeper).isSameAs(lifecycle.sagaDeadLetterRetentionSweeper());
    softly.assertThat(deadLetterSweeper).isSameAs(lifecycle.deadLetterRetentionSweeper());
    softly.assertThat(retryRunner).isSameAs(lifecycle.deadLetterRetryRunner());
    softly
        .assertThat(projectionRunner.status().get(CONTINUOUS).state())
        .isEqualTo(ProjectionState.LIVE);
    softly.assertAll();
  }

  @Test
  void aResetIsRefusedWhileTheProjectionsRun() throws Exception {
    softly
        .assertThat(catchThrowable(() -> projectionRunner.reset(CONTINUOUS)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("stop it before resetting");
    softly
        .assertThat(catchThrowable(() -> scheduledRunner.reset(SCHEDULED)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("stop it before resetting");
    Thread.sleep(A_FEW_POLLS);
    softly
        .assertThat(continuous.handed().stream().filter(event::equals))
        .as("deliveries of one event to the running continuous projection")
        .hasSize(1);
    softly
        .assertThat(scheduled.handed().stream().filter(event::equals))
        .as("deliveries of one event to the running scheduled projection")
        .hasSize(1);
    softly.assertAll();
  }

  @Test
  void aSecondStartIsRefused() throws Exception {
    // StreamRuneLifecycle recognises a runner the application started before it by "already
    // started", so each of the eight has to say it.
    Map<String, Runnable> starts =
        Map.of(
            "MultiProjectionRunner", projectionRunner::start,
            "ScheduledProjectionRunner", scheduledRunner::start,
            "OutboxPoller", outboxPoller::start,
            "OutboxRetentionSweeper", outboxSweeper::start,
            "InboxRetentionSweeper", inboxSweeper::start,
            "SagaDeadLetterRetentionSweeper", sagaDeadLetterSweeper::start,
            "DeadLetterRetentionSweeper", deadLetterSweeper::start,
            "DeadLetterRetryRunner", retryRunner::start);
    starts.forEach(
        (runner, start) ->
            softly
                .assertThat(catchThrowable(start::run))
                .as("second start of the %s", runner)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(runner + " already started"));
    softly.assertThat(threads("projection-" + CONTINUOUS.value())).isEqualTo(1);
    softly.assertThat(threads("scheduled-projection-" + SCHEDULED.value())).isEqualTo(1);
    softly.assertThat(threads("outbox-poller")).isEqualTo(1);
    softly.assertThat(threads("streamrune-dlq-retry")).isEqualTo(1);

    ContractCommandExecuted next = execute();
    await(() -> continuous.handed().contains(next) && scheduled.handed().contains(next));
    Thread.sleep(A_FEW_POLLS);
    softly
        .assertThat(continuous.handed().stream().filter(next::equals))
        .as("deliveries of one event to the continuous projection")
        .hasSize(1);
    softly
        .assertThat(scheduled.handed().stream().filter(next::equals))
        .as("deliveries of one event to the scheduled projection")
        .hasSize(1);
    softly.assertAll();
  }

  /** The rebuild the guide documents, on the injected runner. */
  @Test
  void stopResetAndStartReplayTheProjection() throws Exception {
    projectionRunner.stop();
    try {
      assertThat(threads("projection-" + CONTINUOUS.value()))
          .as("projection threads after stop()")
          .isZero();
      continuous.forget();
      projectionRunner.reset(CONTINUOUS);
    } finally {
      projectionRunner.start();
    }
    await(() -> continuous.handed().contains(event));
    assertThat(threads("projection-" + CONTINUOUS.value())).isEqualTo(1);
  }

  /** Executes a command of its own aggregate; returns the event it stores. */
  private ContractCommandExecuted execute() {
    String id = "injected-" + System.nanoTime();
    commands.execute(new ContractCommand(id));
    return new ContractCommandExecuted(id);
  }

  private static long threads(String name) throws IOException {
    return VirtualThreads.alive().values().stream().filter(name::equals).count();
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("the wait ends within 30 s").isLessThan(deadline);
      Thread.sleep(20);
    }
  }
}
