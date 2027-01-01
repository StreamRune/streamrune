package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;

/** A stop ends the wait before the next try at once, whatever the wait is for. */
class ProjectionRetryWaitStopTest {
  @ParameterizedTest
  @CsvSource({
    "CATCH_UP,save",
    "CATCH_UP,reject",
    "SCHEDULED,save",
    "SCHEDULED,reject",
    "SCHEDULED,stamp"
  })
  void stopInterruptsTheWait(Path path, String fault) throws Exception {
    try (var h = new PathHarness(path).backoff(Duration.ofMinutes(1)).firesOnce()) {
      var worker = new AtomicReference<Thread>();
      switch (fault) {
        case "save" -> {
          h.atLeastOnce().onBatch(delivery -> worker.set(Thread.currentThread()));
          h.offsetFaults.failOnce("saveOffset");
        }
        case "reject" ->
            h.leased()
                .onCommit(
                    (commit, store) -> {
                      worker.set(Thread.currentThread());
                      throw new ProjectionCommitFencedException(Guard.OVERLAP, "rejected");
                    });
        case "stamp" ->
            h.leased()
                .onStamp(
                    epoch -> {
                      worker.set(Thread.currentThread());
                      throw new IllegalStateException("store offline");
                    });
      }
      h.startWith(1);
      String message =
          switch (fault) {
            case "save" -> "checkpoint save failed";
            case "reject" -> "atomic commit rejected";
            default -> "stamps the checkpoint row again";
          };
      h.awaitThat(
          "waiting after " + fault,
          () ->
              h.messages(fault.equals("save") ? Level.WARN : Level.INFO).stream()
                      .anyMatch(m -> m.contains(message))
                  && worker.get().getState() == Thread.State.TIMED_WAITING);
      long then = System.nanoTime();
      h.stop();
      assertThat(Duration.ofNanos(System.nanoTime() - then)).isLessThan(Duration.ofSeconds(5));
      assertThat(h.state()).isEqualTo("STOPPED");
      assertThat(h.checkpoint()).isZero();
      assertThat(h.allCalls(PathHarness.Op.COMMIT)).hasSize(fault.equals("stamp") ? 0 : 1);
    }
  }
}
