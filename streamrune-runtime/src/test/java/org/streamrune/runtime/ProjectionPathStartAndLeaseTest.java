package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.test.InjectedFaultException;

/**
 * What a projection runner does before it reads its first page, on every path: the decision where
 * the projection starts, the lease and the stamp of the lease's epoch on the checkpoint.
 *
 * <p>Where the paths differ, the expected value is a {@code switch} over them.
 */
class ProjectionPathStartAndLeaseTest {

  // ---- the start --------------------------------------------------------------------------------

  /** Before the lease, and tried again on this thread until it is recorded. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aStatedStartThatCannotBeRecorded(Path path) throws Exception {
    try (var harness = new PathHarness(path).startAt(StartPosition.BEGINNING)) {
      if (path != Path.POLLING) {
        harness.leased();
      }
      harness.offsetFaults.failOnce("beginAt").failOnce("beginAt");
      harness.startWith(2);

      switch (path) {
        case CATCH_UP, SCHEDULED -> {
          harness.awaitCheckpoint(2);
          assertThat(ops(harness.calls(Op.RECORD_START, Op.TRY_ACQUIRE, Op.READ_PAGE)))
              .startsWith(
                  Op.RECORD_START, Op.RECORD_START, Op.RECORD_START, Op.TRY_ACQUIRE, Op.READ_PAGE);
          assertThat(harness.messages(Level.ERROR))
              .hasSize(2)
              .allMatch(line -> line.contains("could not decide where it starts"));
          if (path == Path.CATCH_UP) {
            assertThat(harness.calls(Op.RECORD_START))
                .extracting(Call::state)
                .containsExactly("PENDING", "STANDBY", "STANDBY");
          }
        }
        case LIVE -> {
          // The catch-up has decided: the live subscription is told no start and records none.
          harness.awaitCheckpoint(2);
          assertThat(harness.calls(Op.RECORD_START)).isEmpty();
          assertThat(harness.messages(Level.ERROR)).hasSize(2);
        }
        case POLLING -> {
          // The polling runner tries once and throws.
          assertThat(harness.awaitEnd().thrown()).isInstanceOf(InjectedFaultException.class);
          assertThat(ops(harness.calls(Op.RECORD_START, Op.READ_PAGE)))
              .containsExactly(Op.RECORD_START);
          assertThat(harness.messages(Level.ERROR)).isEmpty();
        }
      }
    }
  }

  /** A start that nobody stated is recorded on the way; without the record the events flow. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void anUnstatedStartThatCannotBeRecorded_delaysNothing(Path path) throws Exception {
    try (var harness = new PathHarness(path).firesOnce()) {
      harness.offsetFaults.failAlways("beginAt");
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.recordedStart()).isEmpty();
      assertThat(harness.deliveries()).extracting(Delivery::offsets).containsExactly(offsets(1, 2));
      assertThat(harness.messages(Level.WARN))
          .allMatch(line -> line.contains("could not record that it begins at the first event"))
          .hasSize(
              switch (path) {
                case CATCH_UP, SCHEDULED, POLLING -> 1;
                case LIVE -> 2; // the live subscription decides the start a second time
              });
    }
  }

  /** The polling runner hands a failed checkpoint read to its caller, before it reads an event. */
  @Test
  void aCheckpointThatThePollingRunnerCannotRead_isThrown() throws Exception {
    try (var harness = new PathHarness(Path.POLLING)) {
      harness.offsetFaults.failAlways("getLastOffset");
      harness.startWith(2);

      assertThat(harness.awaitEnd().thrown()).isInstanceOf(InjectedFaultException.class);
      assertThat(harness.calls(Op.READ_PAGE)).isEmpty();
    }
  }

  // ---- the lease --------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(Path.class)
  void aLeader_andItsRequestsForTheLease(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().sizes(2, 2)) {
      harness.startWith(6);

      switch (path) {
        case CATCH_UP, LIVE -> {
          harness.awaitThat("live", () -> harness.state().equals("LIVE"));
          harness.awaitCheckpoint(6);
          assertThat(harness.allCalls(Op.TRY_ACQUIRE)).hasSize(path == Path.CATCH_UP ? 1 : 0);
          assertThat(harness.leadership.attempts()).isEqualTo(1);
        }
        case SCHEDULED -> {
          // The scheduled runner keeps its lease from fire to fire, and asks once.
          harness.awaitThat("three fires", () -> harness.calls(Op.STAMP).size() >= 3);
          assertThat(harness.calls(Op.TRY_ACQUIRE)).hasSize(1);
          assertThat(harness.calls(Op.RESIGN)).isEmpty();
          assertThat(harness.checkpoint()).isEqualTo(6);
        }
        case POLLING -> {
          assertThat(harness.awaitEnd().thrown()).isNull();
          assertThat(harness.calls(Op.TRY_ACQUIRE, Op.LEASE_CHECK, Op.RESIGN)).isEmpty();
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aStandby_readsNothing_andSaysThatItStandsBy(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().pollingInterval(Duration.ofMillis(5))) {
      harness.leadership.deny();
      harness.startWith(2);
      harness.awaitThat("four tries", () -> harness.calls(Op.TRY_ACQUIRE).size() >= 4);
      harness.awaitThat(
          "standing by",
          () -> harness.state().equals(path == Path.CATCH_UP ? "STANDBY" : "SLEEPING"));
      harness.stop();

      assertThat(harness.calls(Op.STAMP, Op.READ_CHECKPOINT, Op.READ_PAGE, Op.COMMIT)).isEmpty();
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("is STANDBY"))
          .hasSize(1);
    }
  }

  // ---- the stamp --------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theEpochIsStampedBeforeTheFirstRead(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().sizes(2, 2)) {
      harness.startWith(4);
      harness.awaitCheckpoint(4);

      switch (path) {
        case CATCH_UP -> {
          assertThat(ops(harness.calls())).startsWith(Op.TRY_ACQUIRE, Op.STAMP);
          harness.awaitThat("live", () -> harness.state().equals("LIVE"));
          assertThat(harness.allCalls(Op.STAMP)).extracting(Call::epoch).containsExactly(1L);
        }
        case LIVE -> assertThat(harness.calls(Op.STAMP)).isEmpty(); // the catch-up has stamped
        default -> {
          assertThat(ops(harness.calls())).startsWith(Op.TRY_ACQUIRE, Op.STAMP);
          // The scheduled runner stamps at every fire, also an epoch that is stamped already.
          harness.awaitThat("three stamps", () -> harness.calls(Op.STAMP).size() >= 3);
          assertThat(harness.calls(Op.STAMP)).allMatch(call -> call.epoch() == 1);
          assertThat(ops(harness.calls(Op.TRY_ACQUIRE, Op.STAMP)))
              .startsWith(Op.TRY_ACQUIRE, Op.STAMP, Op.STAMP, Op.STAMP);
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void withoutALease_nothingIsStamped_andTheCommitsAreNotFenced(Path path) throws Exception {
    try (var harness = new PathHarness(path)) {
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.allCalls(Op.STAMP)).isEmpty();
      assertThat(harness.calls(Op.COMMIT)).extracting(Call::epoch).containsExactly(0L);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aStampThatFailed_isTriedAgainUnderTheSameLease(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().firesOnce()) {
      harness.onStamp(
          epoch -> {
            if (harness.calls(Op.STAMP).size() == 1) {
              throw new IllegalStateException("the stamp fails once");
            }
          });
      harness.startWith(2);

      if (path == Path.CATCH_UP) {
        harness.awaitCheckpoint(2);
        assertThat(ops(harness.calls(Op.TRY_ACQUIRE, Op.STAMP, Op.COMMIT, Op.RESIGN)))
            .containsExactly(Op.TRY_ACQUIRE, Op.STAMP, Op.TRY_ACQUIRE, Op.STAMP, Op.COMMIT);
        assertThat(harness.calls(Op.STAMP)).extracting(Call::epoch).containsExactly(1L, 1L);
        // The runner still holds its lease, and no line says that it lost it.
        assertThat(harness.messages(Level.INFO))
            .noneMatch(line -> line.contains("lost leadership"))
            .filteredOn(line -> line.contains("stamps the checkpoint row again in"))
            .hasSize(1);
      } else {
        // The same fire tries again; the next one is a day away here.
        harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));
        assertThat(ops(harness.calls(Op.TRY_ACQUIRE, Op.STAMP, Op.COMMIT)))
            .containsExactly(Op.TRY_ACQUIRE, Op.STAMP, Op.STAMP, Op.COMMIT);
        assertThat(harness.calls(Op.STAMP)).extracting(Call::epoch).containsExactly(1L, 1L);
        assertThat(harness.checkpoint()).isEqualTo(2);
        assertThat(harness.lastError()).isNull();
      }
      assertThat(harness.log())
          .filteredOn(line -> line.getLevel() == Level.WARN)
          .singleElement()
          .satisfies(
              line -> {
                assertThat(line.getFormattedMessage()).contains("could not stamp takeover epoch 1");
                assertThat(line.getThrowableProxy()).isNotNull();
              });
    }
  }

  static boolean sleepsUntilTheNextDay(PathHarness harness) {
    ScheduledProjectionStatus status = harness.status();
    return status.state() == ScheduledProjectionState.SLEEPING
        && Duration.between(harness.clock.instant(), status.nextFireAt())
            .equals(Duration.ofDays(1));
  }

  static List<Op> ops(List<Call> calls) {
    return calls.stream().map(Call::op).toList();
  }

  private static List<Long> offsets(long... offsets) {
    return LongStream.of(offsets).boxed().toList();
  }
}
