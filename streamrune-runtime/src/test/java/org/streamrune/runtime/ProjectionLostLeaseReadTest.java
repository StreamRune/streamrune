package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.EventDeserializationException;
import org.streamrune.runtime.PathHarness.Op;

/**
 * A lease that is lost during the last try of a page that cannot be read: the instance stands by,
 * and the page is read again under the next lease with a count of its own.
 */
class ProjectionLostLeaseReadTest {
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED", "LIVE"})
  void losingLeadershipOnTheLastReadLeavesThePageForTheNextTerm(Path path) throws Exception {
    try (var harness = ProjectionPathReadTest.oneByOne(path).leased()) {
      var reads = new AtomicInteger();
      harness.onRead(
          (after, atMost) -> {
            if (after != 1) return;
            int n = reads.incrementAndGet();
            if (n == 5) harness.leadership.revoke();
            if (n <= 5)
              throw new EventDeserializationException("type missing", new IllegalStateException());
          });
      harness.startWith(2);
      harness.awaitThat(
          "lost lease or halt",
          () ->
              harness.state().equals("ERROR")
                  || harness.allCalls(Op.TRY_ACQUIRE).stream().anyMatch(call -> call.epoch() == 0));
      assertThat(harness.checkpoint()).isEqualTo(1);
      assertThat(reads).hasValue(5);
      assertThat(harness.state()).as("%s - %s", path, harness.lastError()).isNotEqualTo("ERROR");
      harness.leadership.grant();
      harness.awaitCheckpoint(2);
    }
  }

  /** The line about the halt is written once the run is halted: a slow appender decides nothing. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void theLineAboutTheHalt_followsTheHalt(Path path) throws Exception {
    try (var harness = ProjectionPathReadTest.oneByOne(path).leased()) {
      var stateAtTheLine = new AtomicReference<String>();
      harness.onRead(
          (after, atMost) -> {
            if (after == 1) {
              throw new EventDeserializationException("type missing", new IllegalStateException());
            }
          });
      try (var _ =
          OnLogLine.containing(
              "halting on a read/deserialization poison",
              () -> stateAtTheLine.set(harness.state()))) {
        harness.startWith(2);
        harness.awaitThat("the line about the halt", () -> stateAtTheLine.get() != null);
      }
      assertThat(stateAtTheLine).hasValue("ERROR");
    }
  }
}
