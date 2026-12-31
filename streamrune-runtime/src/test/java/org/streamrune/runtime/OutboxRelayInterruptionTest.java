package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.test.InMemoryOutboxStore;
import org.streamrune.test.MutableClock;

/**
 * What becomes of the messages when the relay is stopped, restarted or interrupted at each point of
 * its work. The same relay or another one then goes on after the claim lease. Whatever the point:
 *
 * <ul>
 *   <li>every message reaches the transport;
 *   <li>a message reaches it twice only if the first hand-off was not recorded, and then its entry
 *       was still claimed when the relay had stopped;
 *   <li>the messages of a stream reach it in their order, a repeated one before its successor.
 * </ul>
 *
 * <p>A batch cut short this way is not reported as one that ran into its publish deadline.
 *
 * <p>The store refuses every call made on an interrupted thread, as a JDBC call on a virtual thread
 * fails.
 */
class OutboxRelayInterruptionTest {

  /** Where the relay is when it happens. */
  private enum Point {
    SAMPLING_THE_GAUGES,
    CLAIMING,
    CLAIMED,
    BEFORE_A_HAND_OFF,
    AFTER_A_HAND_OFF,
    STORING_DELIVERIES,
    STORING_A_FAILURE,
    IDLE;

    boolean isInThePublisher() {
      return this == BEFORE_A_HAND_OFF || this == AFTER_A_HAND_OFF;
    }
  }

  /** What happens there. */
  private enum Happening {
    CLOSE,
    CLOSE_FROM_INSIDE,
    CLOSE_FROM_INSIDE_WHILE_ANOTHER_WAITS,
    RESTART_FROM_INSIDE,
    INTERRUPT_THAT_IS_NO_STOP
  }

  /** What the publisher does with an interrupt. */
  private enum OnInterrupt {
    REPORT_IT,
    SWALLOW_IT,
    THROW_IT
  }

  private record Scenario(
      Point point,
      int occurrence,
      Happening happening,
      OnInterrupt onInterrupt,
      boolean anotherRelayGoesOn) {}

  static Stream<Scenario> scenarios() {
    List<Scenario> all = new ArrayList<>();
    for (Point point : Point.values()) {
      int occurrences = point == Point.STORING_A_FAILURE ? 1 : 3;
      for (int occurrence = 1; occurrence <= occurrences; occurrence++) {
        for (Happening happening : Happening.values()) {
          for (OnInterrupt onInterrupt : OnInterrupt.values()) {
            if (point.isInThePublisher() || onInterrupt == OnInterrupt.REPORT_IT) {
              all.add(new Scenario(point, occurrence, happening, onInterrupt, false));
              all.add(new Scenario(point, occurrence, happening, onInterrupt, true));
            }
          }
        }
      }
    }
    return all.stream();
  }

  private static final Set<String> CLAIMS_AND_WRITES =
      Set.of("loadPending", "markDeliveredAll", "markRetry", "releaseClaims");

  private final MutableClock clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
  private final InMemoryOutboxStore stored = new InMemoryOutboxStore(clock);

  /** The ids the transport received, in order. */
  private final List<String> transport = new CopyOnWriteArrayList<>();

  private final List<String> callsOnAnInterruptedThread = new CopyOnWriteArrayList<>();
  private final AtomicInteger reached = new AtomicInteger();
  private final AtomicInteger emptyClaims = new AtomicInteger();
  private final CountDownLatch happened = new CountDownLatch(1);
  private final AtomicReference<Thread> relayThread = new AtomicReference<>();
  private final AtomicReference<Thread> closer = new AtomicReference<>();
  private final AtomicReference<OutboxPoller> relay = new AtomicReference<>();
  private Scenario scenario;

  private final Logger logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  @BeforeEach
  void captureTheLog() {
    log.start();
    logger.addAppender(log);
  }

  @AfterEach
  void releaseTheLog() {
    logger.detachAppender(log);
  }

  @ParameterizedTest
  @MethodSource("scenarios")
  void noMessageIsLostOrOutOfOrder(Scenario scenario) {
    this.scenario = scenario;
    for (int number = 1; number <= 3; number++) {
      save("a", number);
      save("b", number);
      save("c", number);
    }
    var first = relay();
    relay.set(first);
    try {
      first.start();
      LoopHarness.await("it happened", happened);
      awaitTheConsequence(first);
      first.close();
      assertThat(first.isStarted()).isFalse();

      if (scenario.happening != Happening.INTERRUPT_THAT_IS_NO_STOP) {
        assertThat(callsOnAnInterruptedThread).isEmpty();
      }
      List<String> sentBefore = List.copyOf(transport);
      Set<String> mayBeRepeated = new LinkedHashSet<>();
      for (OutboxEntry entry : stored.all()) {
        String id = entry.id().value();
        if (entry.status() == OutboxStatus.IN_PROGRESS && sentBefore.contains(id)) {
          mayBeRepeated.add(id);
        } else if (entry.status() != OutboxStatus.DELIVERED) {
          assertThat(sentBefore).as("sent and not recorded as sent").doesNotContain(id);
        }
      }

      save("a", 4);
      save("b", 4);
      save("d", 1);
      clock.advance(stored.claimLease().plusSeconds(1));
      var next = scenario.anotherRelayGoesOn ? relay() : first;
      relay.set(next);
      next.start();
      LoopHarness.awaitThat(
          "everything is delivered",
          () -> stored.countByStatus(OutboxStatus.DELIVERED) == stored.all().size());
      next.close();

      assertThat(Set.copyOf(transport)).hasSize(stored.all().size());
      Set<String> repeated = new LinkedHashSet<>();
      Set<String> seen = new LinkedHashSet<>();
      transport.stream().filter(id -> !seen.add(id)).forEach(repeated::add);
      assertThat(transport).hasSize(seen.size() + repeated.size());
      assertThat(mayBeRepeated).containsAll(repeated);
      for (String stream : List.of("a", "b", "c", "d")) {
        assertThat(transport.stream().filter(id -> id.startsWith(stream)))
            .as("stream %s", stream)
            .isSorted();
      }
      assertThat(log.list)
          .extracting(ILoggingEvent::getFormattedMessage)
          .noneMatch(line -> line.contains("per-batch deadline"));
    } finally {
      relay.get().close();
      first.close();
    }
  }

  /** The relay ends, or has nothing left to deliver when it goes on. */
  private void awaitTheConsequence(OutboxPoller first) {
    if (scenario.happening == Happening.RESTART_FROM_INSIDE) {
      LoopHarness.awaitEnd(relayThread.get());
    }
    if (closer.get() != null) {
      LoopHarness.awaitEnd(closer.get());
    }
    int claimsBefore = emptyClaims.get();
    LoopHarness.awaitThat(
        "the relay is at rest", () -> !first.isAlive() || emptyClaims.get() >= claimsBefore + 2);
    if (!first.isAlive()) {
      LoopHarness.awaitEnd(relayThread.get());
    }
  }

  private void save(String stream, int number) {
    stored.save(
        OutboxEntry.pending(
            OutboxEntryId.of(stream + number),
            "{}",
            "Event",
            StreamId.of(AggregateType.of("lamp"), AggregateId.of(stream))));
  }

  /** Two entries per batch, so the backlog takes several batches of one cycle. */
  private OutboxPoller relay() {
    return OutboxPoller.builder()
        .outboxStore(store())
        .publisher(new Publisher())
        .batchSize(2)
        .pollInterval(Duration.ofMillis(2))
        .retryPolicy(new RetryPolicy(10, Duration.ZERO, 1.0, false))
        .metrics(new OutboxPollerTest.RecordingMetrics())
        .appendSignal(new IdleSignal())
        .drainTicker(() -> 0L)
        .build();
  }

  // --- the points ---

  private void reach(Point point) {
    if (point == scenario.point && reached.incrementAndGet() == scenario.occurrence) {
      relayThread.set(Thread.currentThread());
      happen(relay.get());
      happened.countDown();
    }
  }

  private void happen(OutboxPoller relay) {
    switch (scenario.happening) {
      case CLOSE -> closeOutsideAndAwaitItsWait(relay);
      case CLOSE_FROM_INSIDE -> relay.close();
      case CLOSE_FROM_INSIDE_WHILE_ANOTHER_WAITS -> {
        closeOutsideAndAwaitItsWait(relay);
        relay.close();
      }
      case RESTART_FROM_INSIDE -> {
        relay.close();
        relay.start();
      }
      case INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
    }
  }

  /** Returns once the close has asked for the stop and waits for this thread. */
  private void closeOutsideAndAwaitItsWait(OutboxPoller relay) {
    Thread thread = Thread.ofPlatform().start(relay::close);
    closer.set(thread);
    while (thread.getState() != Thread.State.TIMED_WAITING) {
      assertThat(thread.isAlive()).as("the close waits").isTrue();
      Thread.onSpinWait();
    }
  }

  private OutboxStore store() {
    return (OutboxStore)
        Proxy.newProxyInstance(
            OutboxStore.class.getClassLoader(),
            new Class<?>[] {OutboxStore.class},
            (_, method, args) -> {
              String name = method.getName();
              if (Thread.currentThread().isInterrupted()) {
                if (CLAIMS_AND_WRITES.contains(name)) {
                  callsOnAnInterruptedThread.add(name);
                }
                throw new IllegalStateException(name + " on an interrupted thread");
              }
              switch (name) {
                case "countByStatus" -> {
                  if (args[0] == OutboxStatus.PENDING) {
                    reach(Point.SAMPLING_THE_GAUGES);
                  }
                }
                case "loadPending" -> reach(Point.CLAIMING);
                case "markDeliveredAll" -> reach(Point.STORING_DELIVERIES);
                case "markRetry" -> reach(Point.STORING_A_FAILURE);
                default -> {
                  // Nothing happens there.
                }
              }
              Object answer;
              try {
                answer = method.invoke(stored, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
              if (name.equals("loadPending")) {
                if (((List<?>) answer).isEmpty()) {
                  emptyClaims.incrementAndGet();
                }
                reach(Point.CLAIMED);
              }
              return answer;
            });
  }

  /** Hands one entry after the other to the transport; it rejects the first attempt of b2. */
  private final class Publisher implements OutboxPublisher {

    @Override
    public void publish(OutboxEntry entry) {
      throw new UnsupportedOperationException("publishBatch is overridden");
    }

    @Override
    public BatchResult publishBatch(
        List<OutboxEntry> entries, Instant deadline, OutboxEntrySpans spans) {
      Set<OutboxEntryId> confirmed = new LinkedHashSet<>();
      Map<OutboxEntryId, Exception> failed = new LinkedHashMap<>();
      for (OutboxEntry entry : entries) {
        reach(Point.BEFORE_A_HAND_OFF);
        if (isInterrupted()) {
          break;
        }
        if (entry.id().value().equals("b2") && entry.attempts() == 0) {
          failed.put(entry.id(), new IllegalStateException("rejected"));
          continue;
        }
        transport.add(entry.id().value());
        reach(Point.AFTER_A_HAND_OFF);
        if (isInterrupted()) {
          failed.put(entry.id(), new IllegalStateException(new InterruptedException()));
          break;
        }
        confirmed.add(entry.id());
      }
      return new BatchResult(confirmed, failed);
    }

    /** Whether an interrupt ends the batch and is reported; it stays set then. */
    private boolean isInterrupted() {
      if (!Thread.currentThread().isInterrupted()) {
        return false;
      }
      return switch (scenario.onInterrupt) {
        case REPORT_IT -> true;
        case SWALLOW_IT -> !Thread.interrupted();
        case THROW_IT -> {
          Thread.interrupted();
          throw new IllegalStateException("the client was closed", new InterruptedException());
        }
      };
    }

    @Override
    public FailureKind classifyFailure(Exception failure) {
      return FailureKind.ENTRY;
    }

    @Override
    public Duration inFlightHorizon() {
      return Duration.ofSeconds(10);
    }
  }

  /** Signals nothing, and tells when the relay is idle. */
  private final class IdleSignal implements AppendSignal {

    @Override
    public long current() {
      return 0;
    }

    @Override
    public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
      reach(Point.IDLE);
      Thread.sleep(timeout);
      return false;
    }

    @Override
    public Duration minWakeInterval() {
      return Duration.ZERO;
    }
  }
}
