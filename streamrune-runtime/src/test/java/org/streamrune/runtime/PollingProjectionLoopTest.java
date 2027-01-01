package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.rowHeld;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * One call of the polling runner from its start to the end of the stream: what an interrupt of the
 * caller does to it, what it throws, what it logs, and what one call leaves to the next.
 */
@SuppressWarnings("deprecation") // the runner under test
class PollingProjectionLoopTest {

  // ---- an interrupt of the caller ---------------------------------------------------------------

  /** Only a wait ends at an interrupt, and there is none here. */
  @Test
  void aCallerThatIsInterruptedAlready_isCaughtUp_andStaysInterrupted() throws Exception {
    try (var harness = new PathHarness(Path.POLLING)) {
      harness.append(3);
      var handed = new ArrayList<Long>();
      PollingProjectionRunner runner = runnerOver(harness, new InMemoryOffsetStore());

      Thread.currentThread().interrupt();
      Throwable thrown = catchThrowable(() -> run(runner, harness, collecting(handed)));
      boolean interrupted = Thread.interrupted();

      assertThat(thrown).isNull();
      assertThat(interrupted).isTrue();
      assertThat(handed).containsExactly(1L, 2L, 3L);
      assertThat(harness.messages(Level.WARN)).isEmpty();
    }
  }

  /** What the runner waits for. */
  private enum Wait {
    HELD_ROW,
    CHECKPOINT_NOT_SAVED
  }

  /**
   * The caller gets its thread back, with the interrupt, and the next run reads the batch again.
   */
  @ParameterizedTest
  @EnumSource(Wait.class)
  void anInterruptDuringAWait_endsTheCall_andTheNextOneGoesOn(Wait wait) throws Exception {
    try (var harness = new PathHarness(Path.POLLING)) {
      var checkpoints = new InMemoryOffsetStore();
      var down = new AtomicBoolean(true);
      AtomicBatchProcessor processor =
          (name, batch, newOffset, epoch, updater, offsets) -> {
            if (down.get() && wait == Wait.HELD_ROW) {
              throw rowHeld();
            }
            AtomicBatchProcessor.nonAtomicAtLeastOnce()
                .executeAtomically(name, batch, newOffset, epoch, updater, offsets);
          };
      if (wait == Wait.CHECKPOINT_NOT_SAVED) {
        harness.offsetFaults.failAlways("saveOffset");
      }
      var runner =
          new PollingProjectionRunner(
              harness.events,
              new FaultInjectingOffsetStore(checkpoints, harness.offsetFaults),
              10,
              10,
              processor);
      harness.append(2);
      var handed = new ArrayList<Long>();
      var interruptedAtTheEnd = new AtomicBoolean();
      var thrown = new ArrayList<Throwable>();
      Thread caller =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      run(runner, harness, collecting(handed));
                    } catch (Throwable t) {
                      thrown.add(t);
                    }
                    interruptedAtTheEnd.set(Thread.currentThread().isInterrupted());
                  });
      harness.awaitThat("a wait", () -> !harness.messages(Level.WARN).isEmpty());
      caller.interrupt();
      assertThat(caller.join(PathHarness.LIMIT)).isTrue();

      assertThat(thrown).isEmpty();
      assertThat(interruptedAtTheEnd).isTrue();
      assertThat(checkpoints.getLastOffset(harness.name).value()).isZero();
      assertThat(harness.messages(Level.WARN))
          .as("only the waits, no line about the interrupt")
          .allMatch(line -> line.contains("reading") && line.contains("from the checkpoint"));

      down.set(false);
      harness.offsetFaults.reset();
      handed.clear();
      run(runner, harness, collecting(handed));
      assertThat(handed).containsExactly(1L, 2L);
      assertThat(checkpoints.getLastOffset(harness.name).value()).isEqualTo(2);
    }
  }

  /** Nothing is held back from the caller's interrupt, and nothing of the batch stays. */
  @Test
  void aBatchThatTheInterruptCutShort_isReadAgainByTheNextRun() throws Exception {
    try (var harness = new PathHarness(Path.POLLING)) {
      var inFlight = new CountDownLatch(1);
      harness.onWritten(
          delivery -> {
            if (delivery.number() == 1) {
              inFlight.countDown();
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                throw new IllegalStateException("cut short", e);
              }
            }
          });
      harness.startWith(2);
      inFlight.await();
      harness.stop();
      assertThat(harness.awaitEnd().thrown()).hasMessage("cut short");
      assertThat(harness.applied()).isEmpty();

      harness.start();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  // ---- a failure --------------------------------------------------------------------------------

  /** Where a call fails. */
  private enum Step {
    START,
    CHECKPOINT,
    PAGE,
    BATCH,
    ERROR_OF_THE_BATCH
  }

  /** The caller gets the failure itself at the first try, and calls again when it likes. */
  @ParameterizedTest
  @EnumSource(Step.class)
  void aCallThatFails_andTheNextOneOfTheSameRunner(Step step) throws Exception {
    try (var harness = new PathHarness(Path.POLLING)) {
      var checkpoints = new InMemoryOffsetStore();
      PollingProjectionRunner runner = runnerOver(harness, checkpoints);
      var failure =
          step == Step.ERROR_OF_THE_BATCH
              ? new AssertionError("scripted")
              : new IllegalStateException("scripted");
      var failing = new AtomicBoolean(true);
      harness.offsetFaults.throwing(() -> (RuntimeException) failure);
      harness.eventFaults.throwing(() -> (RuntimeException) failure);
      switch (step) {
        case START -> harness.offsetFaults.failOnce("beginAt");
        case CHECKPOINT -> harness.offsetFaults.failOnce("getLastOffset");
        case PAGE -> harness.eventFaults.failOnce("readGlobalStream");
        case BATCH, ERROR_OF_THE_BATCH -> {} // the projection throws
      }
      harness.append(3);
      var handed = new ArrayList<Long>();
      Projection projection =
          batch -> {
            if (step.ordinal() >= Step.BATCH.ordinal() && failing.getAndSet(false)) {
              sneaky(failure);
            }
            collecting(handed).process(batch);
          };
      ProjectionOptions options = ProjectionOptions.DEFAULT.startAt(StartPosition.BEGINNING);

      Throwable thrown =
          catchThrowable(
              () -> runner.run(harness.name, projection, AT_LEAST_ONCE_IDEMPOTENT, null, options));
      assertThat(thrown).isSameAs(failure);
      assertThat(handed).isEmpty();
      assertThat(checkpoints.getLastOffset(harness.name).value()).isZero();

      runner.run(harness.name, projection, AT_LEAST_ONCE_IDEMPOTENT, null, options);
      assertThat(handed).containsExactly(1L, 2L, 3L);
      assertThat(checkpoints.getLastOffset(harness.name).value()).isEqualTo(3);
      assertNoLineAboutTheFailure(harness);
    }
  }

  /** Kotlin and Scala code throws one without declaring it. */
  @Test
  void aCheckedExceptionOfTheProjection_isThrownAsItIs() throws Exception {
    try (var harness = new PathHarness(Path.POLLING)) {
      harness.append(1);
      var metrics = new RecordingStreamRuneMetrics();
      var runner =
          new PollingProjectionRunner(
              harness.events,
              new InMemoryOffsetStore(),
              10,
              10,
              AtomicBatchProcessor.nonAtomicAtLeastOnce(),
              metrics);
      var failure = new IOException("no such file");

      assertThat(catchThrowable(() -> run(runner, harness, batch -> sneaky(failure))))
          .isSameAs(failure);

      assertThat(metrics.count("projection.failed", harness.name.value())).isZero();
      assertThat(metrics.count("projection.duration", harness.name.value())).isEqualTo(1);
      assertNoLineAboutTheFailure(harness);
    }
  }

  @Test
  void anExceptionWhoseGetMessageThrows_isThrownAsItIs() throws Exception {
    try (var harness = new PathHarness(Path.POLLING)) {
      harness.append(1);
      var failure =
          new RuntimeException() {
            @Override
            public String getMessage() {
              throw new IllegalArgumentException("no message");
            }
          };
      PollingProjectionRunner runner = runnerOver(harness, new InMemoryOffsetStore());

      Throwable thrown = catchThrowable(() -> run(runner, harness, batch -> sneaky(failure)));

      assertThat(thrown == failure).as("the projection's own exception").isTrue();
    }
  }

  // ---- two callers ------------------------------------------------------------------------------

  /** The guards of the checkpoint decide between them; the one that loses gets the rejection. */
  @RepeatedTest(20)
  void twoCallersAtOnce_applyEachBatchOnce() throws Exception {
    try (var harness = new PathHarness(Path.POLLING).sizes(2, 1)) {
      harness.onBatch(delivery -> Thread.yield());
      harness.startWith(20);
      Thread first = harness.runThread();
      harness.start();
      assertThat(first.join(PathHarness.LIMIT)).isTrue();

      Throwable thrown = harness.awaitEnd().thrown();
      if (thrown != null) {
        assertThat(thrown).isInstanceOf(ProjectionCommitFencedException.class);
      }
      assertThat(harness.checkpoint()).isEqualTo(20);
      assertThat(harness.applied()).hasSize(20);
      assertThat(harness.applied().values()).allMatch(times -> times == 1);
    }
  }

  // ---- the waits --------------------------------------------------------------------------------

  /** Two waits, a commit, and a wait: the third one is as short as the first. */
  @Test
  void theWaits_startAgainAfterACommit_andNoLineSaysThatTheyAreOver() throws Exception {
    try (var harness = new PathHarness(Path.POLLING).sizes(10, 1)) {
      harness.onCommit(
          (commit, store) -> {
            if (List.of(1, 2, 4).contains(commit.number())) {
              throw rowHeld();
            }
            store.run();
          });
      harness.startWith(2);
      assertThat(harness.awaitEnd().thrown()).isNull();

      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
      assertThat(harness.calls(Op.READ_PAGE))
          .extracting(Call::offset)
          .containsExactly(0L, 0L, 0L, 1L, 2L);
      List<Long> waits =
          harness.messages(Level.WARN).stream().map(PollingProjectionLoopTest::wait).toList();
      assertThat(waits).hasSize(3);
      assertThat(waits.get(0)).isBetween(50L, 100L);
      assertThat(waits.get(1)).isBetween(100L, 200L);
      assertThat(waits.get(2)).isBetween(50L, 100L);
      assertThat(harness.messages(Level.INFO)).hasSize(1); // the delivery mode
    }
  }

  // ---- helpers ----------------------------------------------------------------------------------

  private static final Pattern WAIT = Pattern.compile("after (\\d+)ms");

  private static long wait(String line) {
    var matcher = WAIT.matcher(line);
    assertThat(matcher.find()).as(line).isTrue();
    return Long.parseLong(matcher.group(1));
  }

  private static PollingProjectionRunner runnerOver(
      PathHarness harness, InMemoryOffsetStore checkpoints) {
    return new PollingProjectionRunner(
        new FaultInjectingEventStore(harness.events, harness.eventFaults),
        new FaultInjectingOffsetStore(checkpoints, harness.offsetFaults),
        10,
        10,
        AtomicBatchProcessor.nonAtomicAtLeastOnce());
  }

  private static void run(
      PollingProjectionRunner runner, PathHarness harness, Projection projection) {
    runner.run(harness.name, projection, AT_LEAST_ONCE_IDEMPOTENT);
  }

  private static Projection collecting(List<Long> handed) {
    return batch -> batch.forEach(event -> handed.add(event.globalOffset().value()));
  }

  private static void assertNoLineAboutTheFailure(PathHarness harness) {
    assertThat(harness.log())
        .extracting(ILoggingEvent::getFormattedMessage)
        .allMatch(line -> line.contains("delivery mode") || line.contains("begins at the first"));
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneaky(Throwable failure) throws T {
    throw (T) failure;
  }
}
