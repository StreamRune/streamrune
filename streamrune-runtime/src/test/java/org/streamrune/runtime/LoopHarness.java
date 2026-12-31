package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * Drives one background {@link Loop} through its public lifecycle, over collaborators that do
 * nothing but run the test's {@link Step}.
 *
 * <p>Every cycle runs the step once, on the loop's own thread, at a point the interrupt of a stop
 * reaches: the publish of the outbox relay, the replayed command of the dead-letter retry runner,
 * the query of the two saga loops and the delete of a retention sweeper. The interval between two
 * cycles is an hour unless {@link #interval} sets it, so a loop does one step and then sleeps.
 *
 * <p>{@link #close()} releases every {@link Hold}, stops the loop and requires that no thread of it
 * is left.
 */
final class LoopHarness implements AutoCloseable {

  /** The background loops outside the projections. */
  enum Loop {
    OUTBOX_RELAY,
    DEAD_LETTER_RETRY,
    SAGA_TIMEOUT,
    COMPENSATION_RETRY,
    INBOX_RETENTION,
    OUTBOX_RETENTION,
    DEAD_LETTER_RETENTION,
    SAGA_DEAD_LETTER_RETENTION;

    boolean isRetention() {
      return switch (this) {
        case INBOX_RETENTION, OUTBOX_RETENTION, DEAD_LETTER_RETENTION, SAGA_DEAD_LETTER_RETENTION ->
            true;
        default -> false;
      };
    }

    /** Whether the loop takes a lease of its own. */
    boolean hasItsOwnLease() {
      return this == DEAD_LETTER_RETRY || this == COMPENSATION_RETRY;
    }
  }

  /** What a cycle does; {@code number} counts the steps from 1, over all threads. */
  @FunctionalInterface
  interface Step {
    void run(int number) throws Exception;
  }

  /** A point where a thread of the loop stays, whatever interrupts it, until it is released. */
  static final class Hold {
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch interrupted = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    /** Stays here; returns with the interrupt flag set when an interrupt arrived before. */
    void stay() {
      entered.countDown();
      boolean flag = false;
      while (true) {
        try {
          released.await();
          break;
        } catch (InterruptedException _) {
          flag = true;
          interrupted.countDown();
        }
      }
      if (flag) {
        Thread.currentThread().interrupt();
      }
    }

    void awaitEntered() {
      LoopHarness.await("a thread stays at the hold", entered);
    }

    void awaitInterrupted() {
      LoopHarness.await("the held thread is interrupted", interrupted);
    }

    void release() {
      released.countDown();
    }
  }

  /** The loop under test, behind one face. */
  private record Component(
      AutoCloseable loop,
      Runnable start,
      Runnable close,
      BooleanSupplier started,
      Consumer<BackgroundRelayHealthContributor> register) {}

  static final Duration HOUR = Duration.ofHours(1);

  /** The bound of every wait for another thread; below the 30 s a close waits by default. */
  static final Duration LIMIT = Duration.ofSeconds(20);

  final Loop loop;

  /** The lease service of the loops that have a lease of their own; it grants. */
  final ScriptedSubscriptionLeadership leadership = ScriptedSubscriptionLeadership.granting();

  private final Logger logger = (Logger) LoggerFactory.getLogger("org.streamrune.runtime");
  private final Level levelBefore = logger.getLevel();
  private final ListAppender<ILoggingEvent> log = new ListAppender<>();
  private final AtomicInteger steps = new AtomicInteger();
  private final List<Thread> stepThreads = new CopyOnWriteArrayList<>();
  private final List<Hold> holds = new CopyOnWriteArrayList<>();
  private final SagaStepLockFixture sagas = new SagaStepLockFixture();
  private volatile Step step = _ -> {};
  private Duration interval = HOUR;
  private Duration stopTimeout = StopTimeouts.DEFAULT;
  private boolean namesStopTimeout = true;
  private volatile Component component;

  LoopHarness(Loop loop) {
    this.loop = loop;
    logger.setLevel(Level.INFO);
    log.start();
    logger.addAppender(log);
  }

  // --- set up, before the start ---

  LoopHarness interval(Duration interval) {
    this.interval = interval;
    return this;
  }

  /** How long a close waits for the thread; 30 s, as in production, unless set. */
  LoopHarness stopTimeout(Duration timeout) {
    this.stopTimeout = timeout;
    return this;
  }

  /** Builds the loop as an application that says nothing about the stop timeout. */
  LoopHarness noStopTimeout() {
    this.namesStopTimeout = false;
    return this;
  }

  LoopHarness onStep(Step step) {
    this.step = step;
    return this;
  }

  Hold hold() {
    var hold = new Hold();
    holds.add(hold);
    return hold;
  }

  // --- the lifecycle ---

  LoopHarness start() {
    if (component == null) {
      component = build();
    }
    component.start().run();
    return this;
  }

  void closeLoop() {
    if (component == null) {
      component = build();
    }
    component.close().run();
  }

  boolean isStarted() {
    return component.started().getAsBoolean();
  }

  /** The object of the framework that runs the loop, built if it was not. */
  AutoCloseable loop() {
    if (component == null) {
      component = build();
    }
    return component.loop();
  }

  /** What the health check reads of the loop. */
  BackgroundRelayHealthContributor.ComponentHealth health() {
    var contributor = new BackgroundRelayHealthContributor();
    component.register().accept(contributor);
    return contributor.components().getFirst();
  }

  // --- what happened ---

  int steps() {
    return steps.get();
  }

  /** How many steps ran on {@code thread}. */
  long stepsOn(Thread thread) {
    return stepThreads.stream().filter(thread::equals).count();
  }

  /** Waits for the step of that number and returns the thread it ran on. */
  Thread awaitStep(int number) {
    awaitThat("step " + number, () -> stepThreads.size() >= number);
    return stepThreads.get(number - 1);
  }

  /** Whether this process holds the lease of the loop. */
  boolean holdsTheLease() {
    return leadership.current(leaseName()).isPresent();
  }

  /** The messages from WARN up, in the order they were logged. */
  List<String> complaints() {
    return events().stream()
        .filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN))
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  List<String> messages(Level level) {
    return events().stream()
        .filter(event -> event.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  private List<ILoggingEvent> events() {
    synchronized (log) { // the monitor an appender appends under
      return List.copyOf(log.list);
    }
  }

  // --- waiting ---

  static void await(String what, CountDownLatch latch) {
    try {
      assertThat(latch.await(LIMIT.toMillis(), TimeUnit.MILLISECONDS)).as(what).isTrue();
    } catch (InterruptedException interrupted) {
      throw new AssertionError("interrupted while waiting: " + what, interrupted);
    }
  }

  /**
   * An {@link Error} that ends the thread of a loop is not the test's: it does not end the wait.
   */
  static void awaitThat(String what, BooleanSupplier condition) {
    org.awaitility.Awaitility.await(what)
        .dontCatchUncaughtExceptions()
        .atMost(LIMIT)
        .pollDelay(Duration.ZERO)
        .pollInterval(Duration.ofMillis(2))
        .until(condition::getAsBoolean);
  }

  /** Closes on another thread, and lets the work at {@code hold} go on once the close waits. */
  static void closeDuring(Runnable close, Hold hold) {
    Thread closer = Thread.ofPlatform().start(close);
    awaitThat("the close waits", () -> closer.getState() == Thread.State.TIMED_WAITING);
    hold.release();
    awaitEnd(closer);
  }

  static void awaitEnd(Thread thread) {
    try {
      assertThat(thread.join(LIMIT)).as("%s ends", thread).isTrue();
    } catch (InterruptedException interrupted) {
      throw new AssertionError("interrupted while waiting for " + thread, interrupted);
    }
  }

  @Override
  public void close() {
    try {
      holds.forEach(Hold::release);
      if (component != null) {
        component.close().run();
      }
      for (Thread thread : Set.copyOf(stepThreads)) {
        // A thread the component has lost sight of is asleep until its next cycle.
        thread.interrupt();
        awaitEnd(thread);
      }
    } finally {
      logger.detachAppender(log);
      logger.setLevel(levelBefore);
      sagas.close();
    }
  }

  // --- the loops ---

  private <T> T stepThen(T answer) throws Exception {
    int number = steps.incrementAndGet();
    stepThreads.add(Thread.currentThread());
    step.run(number);
    return answer;
  }

  private SubscriptionName leaseName() {
    return SubscriptionName.of(
        loop == Loop.DEAD_LETTER_RETRY
            ? DeadLetterRetryRunner.CONSUMER_NAME.value()
            : "saga-compensation-retry:" + SagaStepLockFixture.TYPE.value());
  }

  private Component build() {
    return switch (loop) {
      case OUTBOX_RELAY -> outboxRelay();
      case DEAD_LETTER_RETRY -> deadLetterRetry();
      case SAGA_TIMEOUT -> sagaTimeout();
      case COMPENSATION_RETRY -> compensationRetry();
      case INBOX_RETENTION -> inboxRetention();
      case OUTBOX_RETENTION -> outboxRetention();
      case DEAD_LETTER_RETENTION -> deadLetterRetention();
      case SAGA_DEAD_LETTER_RETENTION -> sagaDeadLetterRetention();
    };
  }

  private Component outboxRelay() {
    var entry = OutboxEntryId.of("e1");
    OutboxStore store = mock(OutboxStore.class);
    when(store.claimedBy()).thenReturn("relay");
    when(store.orderingMode()).thenReturn(OutboxOrderingMode.AVAILABILITY_FIRST);
    when(store.claimLease()).thenReturn(Duration.ofMinutes(4));
    when(store.loadPending(anyInt()))
        .thenReturn(List.of(OutboxEntry.pending(entry, "{}", "Event")));
    when(store.markDeliveredAll(any(), any())).thenReturn(1);
    OutboxPublisher publisher = mock(OutboxPublisher.class);
    when(publisher.publishBatch(any(), any(), any()))
        .thenAnswer(_ -> stepThen(new OutboxPublisher.BatchResult(Set.of(entry), Map.of())));
    var builder =
        OutboxPoller.builder().outboxStore(store).publisher(publisher).pollInterval(interval);
    if (namesStopTimeout) {
      builder.stopTimeout(stopTimeout);
    }
    var relay = builder.build();
    return new Component(
        relay,
        relay::start,
        relay::close,
        relay::isStarted,
        health -> health.registerOutboxPoller(relay));
  }

  private Component deadLetterRetry() {
    var queue = new InMemoryDeadLetterQueue();
    var ids = new AtomicInteger();
    // Every replay leaves an entry for the next cycle.
    Runnable refill =
        () -> {
          String id = "c" + ids.incrementAndGet();
          publishDeadLetter(queue, id, IdempotencyKey.of(id));
        };
    refill.run();
    CommandBus bus = mock(CommandBus.class);
    when(bus.supportsIdempotentExecution()).thenReturn(true);
    when(bus.execute(any(Command.class), any(IdempotencyKey.class)))
        .thenAnswer(
            _ -> {
              refill.run();
              return stepThen(null);
            });
    var builder = deadLetterRunner(queue, bus).leadership(leadership).pollInterval(interval);
    if (namesStopTimeout) {
      builder.stopTimeout(stopTimeout);
    }
    var runner = builder.build();
    return new Component(
        runner,
        runner::start,
        runner::close,
        runner::isStarted,
        health -> health.registerDlqRetryRunner(runner));
  }

  /** A runner that knows its inbox is never pruned and replays every entry at once. */
  static DeadLetterRetryRunner.Builder deadLetterRunner(DeadLetterQueue queue, CommandBus bus) {
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(queue)
        .commandBus(bus)
        .objectMapper(new ObjectMapper())
        .policy(
            new DeadLetterRetryPolicy(
                3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY))
        .commandTypeRegistry(
            DeadLetterRetryRunnerTest.typesOf(DeadLetterRetryRunnerTest.TestCmd.class))
        .inboxRetentionMaxAge(Duration.ZERO);
  }

  /** Puts an entry into {@code queue}; {@code key} may be {@code null}. */
  static void publishDeadLetter(DeadLetterQueue queue, String id, IdempotencyKey key) {
    queue.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"value\":\"hello\"}",
            DeadLetterRetryRunnerTest.TestCmd.class.getSimpleName(),
            CommandId.of(id),
            StreamId.of(AggregateType.of("test"), AggregateId.of("s1")),
            "Err",
            "msg",
            1,
            Instant.now(),
            null,
            null,
            null,
            key));
  }

  private Component sagaTimeout() {
    SagaStore store = mock(SagaStore.class);
    when(store.findTimedOut(any(), any(), anyInt())).thenAnswer(_ -> stepThen(List.of()));
    var builder =
        SagaTimeoutRunner.<SagaStepLockFixture.State>builder()
            .decider(sagas.saga)
            .sagaStore(store)
            .commandBus(sagas.bus)
            .stepLock(new SagaStepLock())
            .pollInterval(interval);
    if (namesStopTimeout) {
      builder.stopTimeout(stopTimeout);
    }
    var runner = builder.build();
    return new Component(
        runner,
        runner::start,
        runner::close,
        runner::isStarted,
        health -> health.registerSagaTimeoutRunner(runner));
  }

  private Component compensationRetry() {
    SagaStore store = mock(SagaStore.class);
    when(store.storageIdentity()).thenReturn(sagas.sagaStore.storageIdentity());
    when(store.findCompensating(any(), any(), anyInt())).thenAnswer(_ -> stepThen(List.of()));
    var builder =
        SagaCompensationRetrySweeper.<SagaStepLockFixture.State>builder()
            .sagaRunner(sagas.runner)
            .sagaStore(store)
            .leadership(leadership)
            .retryInterval(interval)
            .giveUpAfter(HOUR);
    if (namesStopTimeout) {
      builder.stopTimeout(stopTimeout);
    }
    var sweeper = builder.build();
    return new Component(
        sweeper,
        sweeper::start,
        sweeper::close,
        sweeper::isStarted,
        health -> health.registerSagaCompensationRetrySweeper(sweeper));
  }

  private Component inboxRetention() {
    CommandInbox inbox = mock(CommandInbox.class);
    when(inbox.deleteProcessedBefore(any(), any())).thenAnswer(_ -> stepThen(0));
    var clock = Clock.systemUTC();
    return retention(
        namesStopTimeout
            ? new InboxRetentionSweeper(
                inbox, HOUR, interval, clock, StreamRuneMetrics.NOOP, stopTimeout)
            : new InboxRetentionSweeper(inbox, HOUR, interval, clock, StreamRuneMetrics.NOOP));
  }

  private Component outboxRetention() {
    OutboxStore store = mock(OutboxStore.class);
    when(store.deleteDelivered(any(), any())).thenAnswer(_ -> stepThen(0));
    var clock = Clock.systemUTC();
    return retention(
        namesStopTimeout
            ? new OutboxRetentionSweeper(
                store, HOUR, Duration.ZERO, interval, clock, StreamRuneMetrics.NOOP, stopTimeout)
            : new OutboxRetentionSweeper(
                store, HOUR, Duration.ZERO, interval, clock, StreamRuneMetrics.NOOP));
  }

  private Component deadLetterRetention() {
    DeadLetterQueue queue = mock(DeadLetterQueue.class);
    when(queue.deleteOlderThan(any(), any())).thenAnswer(_ -> stepThen(0));
    var clock = Clock.systemUTC();
    return retention(
        namesStopTimeout
            ? new DeadLetterRetentionSweeper(
                queue, HOUR, interval, clock, StreamRuneMetrics.NOOP, stopTimeout)
            : new DeadLetterRetentionSweeper(queue, HOUR, interval, clock, StreamRuneMetrics.NOOP));
  }

  private Component sagaDeadLetterRetention() {
    SagaDeadLetterStore store = mock(SagaDeadLetterStore.class);
    when(store.deleteOlderThan(any(), any())).thenAnswer(_ -> stepThen(0));
    var clock = Clock.systemUTC();
    return retention(
        namesStopTimeout
            ? new SagaDeadLetterRetentionSweeper(
                store, HOUR, interval, clock, StreamRuneMetrics.NOOP, stopTimeout)
            : new SagaDeadLetterRetentionSweeper(
                store, HOUR, interval, clock, StreamRuneMetrics.NOOP));
  }

  private static Component retention(RetentionSweeper sweeper) {
    return new Component(
        sweeper,
        sweeper::start,
        sweeper::close,
        sweeper::isStarted,
        health -> health.registerRetentionSweeper(sweeper));
  }
}
