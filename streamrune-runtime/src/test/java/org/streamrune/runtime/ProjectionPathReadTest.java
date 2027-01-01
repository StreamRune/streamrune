package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.EventDeserializationException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.test.InjectedFaultException;

/**
 * What a projection runner does, on every path, when it cannot read its checkpoint or its next
 * page: what it counts, what it logs, how long it waits and when it gives up.
 *
 * <p>Every fault here starts after the first batch, so that it meets the path under test. Where the
 * paths differ, the expected value is a {@code switch} over them.
 */
class ProjectionPathReadTest {

  private static final Duration HOUR = Duration.ofHours(1);
  private static final Pattern WAIT = Pattern.compile("retrying in (\\d+) ms");

  /** A read of the loop, and the call that fails. */
  enum Read {
    CHECKPOINT("getLastOffset"),
    PAGE("readGlobalStream");

    private final String method;

    Read(String method) {
      this.method = method;
    }

    /** Fails the next {@code times} reads of this kind. */
    void fail(PathHarness harness, int times) {
      var faults = this == CHECKPOINT ? harness.offsetFaults : harness.eventFaults;
      for (int i = 0; i < times; i++) {
        faults.failOnce(method);
      }
    }
  }

  static Stream<Arguments> pathsAndReads() {
    return Stream.of(Path.values())
        .flatMap(path -> Stream.of(Read.values()).map(read -> Arguments.of(path, read)));
  }

  /** Looked at in the wait after the first failed read, which lasts longer than the test. */
  @ParameterizedTest
  @MethodSource("pathsAndReads")
  void aReadThatFailed(Path path, Read read) throws Exception {
    try (var harness = oneByOne(path).firesOnce().backoff(HOUR).pollingInterval(HOUR)) {
      afterTheFirstBatch(harness, () -> read.fail(harness, 1));
      harness.startWith(2);

      if (path == Path.POLLING) {
        // The polling runner hands the failure to its caller and logs nothing.
        assertThat(harness.awaitEnd().thrown()).isInstanceOf(InjectedFaultException.class);
        assertThat(harness.messages(Level.ERROR)).isEmpty();
        assertThat(harness.checkpoint()).isEqualTo(1);
        return;
      }
      harness.awaitThat("the failure is logged", () -> !harness.messages(Level.ERROR).isEmpty());

      ILoggingEvent error = only(harness, Level.ERROR);
      assertThat(error.getThrowableProxy()).as("with its stack trace").isNotNull();
      assertThat(error.getFormattedMessage())
          .contains("1 consecutive failure(s)")
          .contains(
              switch (path) {
                case CATCH_UP -> "failed to read the event store during catch-up";
                case LIVE -> "Poll loop 'subscription '";
                default -> "drain failed";
              });
      // Only a live runner adds a line that names the checkpoint, and only for a page.
      if (path == Path.LIVE && read == Read.PAGE) {
        ILoggingEvent warning = only(harness, Level.WARN);
        assertThat(warning.getFormattedMessage())
            .contains("cannot read the event stream after offset 1");
        assertThat(warning.getThrowableProxy()).isNull();
      } else {
        assertThat(harness.messages(Level.WARN)).isEmpty();
      }

      int counted =
          switch (path) {
            case CATCH_UP -> 1;
            // Live and scheduled count a page that failed, not a checkpoint.
            default -> read == Read.PAGE ? 1 : 0;
          };
      SubscriptionHealth health = healthOf(harness);
      assertThat(health.errorCount()).isEqualTo(counted);
      assertThat(health.status())
          .isEqualTo(
              counted == 0 ? SubscriptionHealth.Status.UP : SubscriptionHealth.Status.DEGRADED);
      assertThat(harness.state())
          .isEqualTo(
              switch (path) {
                case CATCH_UP -> "CATCHING_UP";
                case LIVE -> "LIVE";
                default -> "RUNNING";
              });
      assertThat(harness.lastError())
          .isEqualTo(
              switch (path) {
                case CATCH_UP, LIVE -> null; // names only what ended a run
                default -> error.getThrowableProxy().getMessage();
              });
      assertThat(harness.metrics.count("projection.failed")).isZero();
      assertThat(harness.checkpoint()).isEqualTo(1);
    }
  }

  /** The polling runner is not here: it throws at the first one. */
  static Stream<Arguments> pathsThatReadAgain() {
    return pathsAndReads().filter(arguments -> arguments.get()[0] != Path.POLLING);
  }

  @ParameterizedTest
  @MethodSource("pathsThatReadAgain")
  void readsThatFailInARow_untilOneSucceeds(Path path, Read read) throws Exception {
    Duration unit = Duration.ofMillis(20);
    Duration longest = Duration.ofMillis(50);
    try (var harness =
        oneByOne(path)
            .firesOnce()
            .pollingInterval(unit)
            .continuous(builder -> builder.readRetryBackoff(unit, longest))
            .scheduled(builder -> builder.drainRetryBackoff(unit, longest))) {
      afterTheFirstBatch(harness, () -> read.fail(harness, 3));
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.deliveries())
          .extracting(Delivery::offsets)
          .containsExactly(List.of(1L), List.of(2L));
      List<String> errors = harness.messages(Level.ERROR);
      assertThat(errors).hasSize(3);
      // Doubled from the unit up and spread over the upper half.
      assertThat(waitOf(errors.get(0))).isBetween(10L, 20L);
      assertThat(waitOf(errors.get(1))).isBetween(20L, 40L);
      switch (path) {
        case CATCH_UP, SCHEDULED -> assertThat(waitOf(errors.get(2))).isBetween(25L, 50L);
        // A live runner waits from its polling interval up to a minute, whatever the setting is.
        default -> assertThat(waitOf(errors.get(2))).isBetween(40L, 80L);
      }
      // One line per checkpoint, not per try.
      assertThat(harness.messages(Level.WARN))
          .hasSize(path == Path.LIVE && read == Read.PAGE ? 1 : 0);

      if (path == Path.CATCH_UP) {
        harness.awaitThat("live", () -> harness.state().equals("LIVE"));
        assertThat(harness.messages(Level.INFO)).noneMatch(line -> line.contains("recovered"));
      } else {
        // A catch-up goes on without a word; the others say that they have recovered.
        String recovered =
            path == Path.LIVE
                ? "recovered after 3 consecutive failure(s)"
                : "drain recovered after 3 failed attempt(s)";
        harness.awaitThat(
            "the recovery is logged",
            () ->
                harness.messages(Level.INFO).stream()
                        .filter(line -> line.contains(recovered))
                        .count()
                    == 1);
      }
      harness.awaitThat("a clean health entry", () -> healthOf(harness).errorCount() == 0);
      if (path == Path.SCHEDULED) {
        harness.awaitThat("the error is cleared", () -> harness.lastError() == null);
      }
    }
  }

  /** An event that no read can turn into an object. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aPageThatCanNeverBeRead(Path path) throws Exception {
    try (var harness = oneByOne(path)) {
      if (path != Path.POLLING) {
        harness.leased();
      }
      var reads = new AtomicInteger();
      harness.onRead(
          (after, atMost) -> {
            if (after == 1) {
              reads.incrementAndGet();
              throw unreadable();
            }
          });
      harness.startWith(2);
      Throwable thrown = harness.awaitEnd().thrown();

      assertThat(reads)
          .hasValue(
              switch (path) {
                case CATCH_UP, LIVE, SCHEDULED -> 5;
                case POLLING -> 1; // thrown at the first one
              });
      assertThat(harness.checkpoint()).isEqualTo(1);
      switch (path) {
        case CATCH_UP, LIVE -> {
          assertThat(thrown).isInstanceOf(ProjectionReadPoisonException.class);
          assertThat(harness.lastError()).isEqualTo(thrown.getMessage());
        }
        case SCHEDULED -> assertThat(harness.lastError()).contains(harness.name.value());
        case POLLING -> assertThat(thrown).isInstanceOf(EventDeserializationException.class);
      }
      if (path != Path.POLLING) {
        assertThat(harness.state()).isEqualTo("ERROR");
        awaitTheTerminalMark(harness);
        assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
        assertThat(harness.deadLetterEntries()).isEmpty();
      }
    }
  }

  /** Four unreadable pages, a read that fails for another reason, and an unreadable page again. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void anotherFailureBetweenTheUnreadablePages(Path path) throws Exception {
    try (var harness = oneByOne(path)) {
      var reads = new AtomicInteger();
      harness.onRead(
          (after, atMost) -> {
            if (after == 1) {
              int read = reads.incrementAndGet();
              if (read == 5) {
                throw new EventStoreException("the store is away");
              }
              if (read <= 6) {
                throw unreadable();
              }
            }
          });
      harness.startWith(2);

      switch (path) {
        case CATCH_UP, LIVE -> {
          // The count of unreadable pages starts again after the other failure.
          harness.awaitCheckpoint(2);
          assertThat(reads).hasValue(7);
        }
        default -> {
          // The scheduled runner goes on with its count: the fifth unreadable page ends it.
          harness.awaitEnd();
          assertThat(harness.state()).isEqualTo("ERROR");
          assertThat(reads).hasValue(6);
          assertThat(harness.checkpoint()).isEqualTo(1);
        }
      }
    }
  }

  private static EventDeserializationException unreadable() {
    return new EventDeserializationException("no such field", new IllegalStateException());
  }

  /** Pages and batches of one event. */
  static PathHarness oneByOne(Path path) {
    return new PathHarness(path).sizes(1, 1);
  }

  static void afterTheFirstBatch(PathHarness harness, Runnable step) {
    harness.onBatch(
        delivery -> {
          if (delivery.number() == 1) {
            step.run();
          }
        });
  }

  /** The health entry of the projection; fails when there is none. */
  static SubscriptionHealth healthOf(PathHarness harness) {
    List<SubscriptionHealth> entries = harness.health().health();
    assertThat(entries)
        .extracting(entry -> entry.name().value())
        .containsExactly(harness.name.value());
    return entries.getFirst();
  }

  /**
   * Waits until a runner that ended in ERROR has given its lease back and marked its health entry.
   * A scheduled runner does so after its state reads ERROR.
   */
  static void awaitTheTerminalMark(PathHarness harness) {
    harness.awaitThat("DOWN", () -> healthOf(harness).status() == SubscriptionHealth.Status.DOWN);
  }

  private static ILoggingEvent only(PathHarness harness, Level level) {
    List<ILoggingEvent> events =
        harness.log().stream().filter(event -> event.getLevel() == level).toList();
    assertThat(events).hasSize(1);
    return events.getFirst();
  }

  private static long waitOf(String line) {
    var wait = WAIT.matcher(line);
    assertThat(wait.find()).as(line).isTrue();
    return Long.parseLong(wait.group(1));
  }
}
