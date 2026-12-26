package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.TestEventTypes;

/**
 * A polling subscription woken by an append signal. Every subscription here polls once an hour, so
 * a delivery within the test's patience is the signal's doing; the points where a signal, an append
 * and the subscription's own steps can meet each have a test.
 */
class PollingEventSubscriptionWakeUpTest {

  private static final Duration HOUR = Duration.ofHours(1);
  private static final Duration PATIENCE = Duration.ofSeconds(20);
  private static final String NAME = "orders";
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("o-1"));

  record Placed(int n) implements DomainEvent {}

  private static final SimpleEventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent("Placed", Placed.class).build();

  private final InMemoryEventStore events = new InMemoryEventStore(TYPES);
  private final CountingStore store = new CountingStore(events);
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final ManualAppendSignal signal = new ManualAppendSignal();
  private final List<Integer> delivered = new CopyOnWriteArrayList<>();
  private final List<PollingEventSubscription> subscriptions = new ArrayList<>();
  private final AtomicInteger appended = new AtomicInteger();

  @AfterEach
  void closeEverySubscription() {
    subscriptions.forEach(PollingEventSubscription::close);
  }

  // ---------------------------------------------------------------- the wake-up

  @Test
  void aSignalledAppendIsDeliveredOnThePollingThread_notOnTheSignallingOne() throws Exception {
    AtomicReference<Thread> deliveredOn = new AtomicReference<>();
    started(b -> b.listener(page -> deliver(page, () -> deliveredOn.set(Thread.currentThread()))));
    signal.awaitIdle(1);

    appendAndSignal();

    awaitDelivered(1);
    assertThat(deliveredOn.get().getName()).isEqualTo("streamrune-poll-" + NAME);
  }

  @Test
  void everyFurtherAppendWakesTheSubscriptionAgain() throws Exception {
    started(b -> b);
    for (int n = 1; n <= 5; n++) {
      signal.awaitIdle(1);
      appendAndSignal();
      awaitDelivered(n);
    }
    assertThat(delivered).containsExactly(1, 2, 3, 4, 5);
  }

  /** The append commits and signals after the read that found nothing has looked at the store. */
  @Test
  void aSignalBetweenTheLastEmptyReadAndTheWait_isNotLost() {
    store.afterFirstEmptyRead = this::appendAndSignal;

    started(b -> b);

    awaitDelivered(1);
  }

  @Test
  void aSignalDuringADrainIsServedByTheDrainOrThePollAfterIt() {
    append();
    AtomicBoolean once = new AtomicBoolean(true);
    started(
        b ->
            b.listener(
                page ->
                    deliver(
                        page,
                        () -> {
                          if (once.getAndSet(false)) {
                            appendAndSignal();
                          }
                        })));

    awaitDelivered(2);
  }

  /** A wake-up that a poll has served is not served again: the next wait is a real wait. */
  @Test
  void theSubscriptionIsIdleAgainAfterTheWakeUpItServed() throws Exception {
    started(b -> b);
    signal.awaitIdle(1);
    appendAndSignal();
    awaitDelivered(1);
    signal.awaitIdle(1);
    int reads = store.reads.get();

    Thread polling = pollThread();
    await().atMost(PATIENCE).until(() -> polling.getState() == Thread.State.TIMED_WAITING);

    assertThat(signal.waiting()).isEqualTo(1);
    assertThat(store.reads.get()).isEqualTo(reads);
  }

  @Test
  void twoPollsAreTheMinimumIdleTimeApartHoweverManyAppendsAreSignalled() throws Exception {
    List<Long> pollStarts = new CopyOnWriteArrayList<>();
    store.onRead = () -> pollStarts.add(System.nanoTime());
    // Signals with no events: every poll is one empty read.
    AtomicBoolean signalling = new AtomicBoolean(true);
    Thread appender =
        Thread.ofVirtual()
            .start(
                () -> {
                  while (signalling.get()) {
                    signal.signal();
                    Thread.yield();
                  }
                });
    try {
      started(b -> b);
      await().atMost(PATIENCE).until(() -> pollStarts.size() >= 6);
    } finally {
      signalling.set(false);
      appender.join();
    }
    for (int i = 1; i < 6; i++) {
      assertThat(pollStarts.get(i) - pollStarts.get(i - 1))
          .isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(ManualAppendSignal.MIN_IDLE_MS));
    }
  }

  /**
   * A signal whose source paces itself (a hybrid subscription's notifications) is waited on for the
   * whole interval right after the poll that caught up: no minimum idle time is slept first, so a
   * notification that comes a moment after that poll is served at once.
   */
  @Test
  void aSignalWithoutAMinimumIsWaitedOnAtOnce() throws Exception {
    List<Duration> waits = new CopyOnWriteArrayList<>();
    AppendSignal immediate =
        new AppendSignal() {
          @Override
          public Duration minWakeInterval() {
            return Duration.ZERO;
          }

          @Override
          public long current() {
            return signal.current();
          }

          @Override
          public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
            waits.add(timeout);
            return signal.awaitChange(seen, timeout);
          }
        };
    PollingEventSubscription subscription = builder().appendSignal(immediate).build();
    subscriptions.add(subscription);
    subscription.start();
    signal.awaitIdle(1);

    assertThat(waits).containsExactly(HOUR);
    assertThat(AppendWait.floorOf(immediate, HOUR)).isZero();
    assertThat(AppendWait.floorOf(signal, HOUR))
        .isEqualTo(Duration.ofMillis(ManualAppendSignal.MIN_IDLE_MS));

    appendAndSignal();

    awaitDelivered(1);
  }

  /** With such a signal already changed, the wait returns without sleeping at all. */
  @Test
  void aSignalWithoutAMinimumThatChangedEndsTheWaitWithoutAnySleep() throws Exception {
    AppendSignal changed =
        new AppendSignal() {
          @Override
          public Duration minWakeInterval() {
            return Duration.ZERO;
          }

          @Override
          public long current() {
            return 1;
          }

          @Override
          public boolean awaitChange(long seen, Duration timeout) {
            return seen != 1;
          }
        };
    Thread.currentThread().interrupt();
    try {
      // A sleep of the minimum idle time would throw on the interrupt; the immediate signal
      // sleeps nothing and answers from its value.
      assertThat(AppendWait.await(changed, 0, HOUR)).isTrue();
    } finally {
      assertThat(Thread.interrupted()).isTrue();
    }
  }

  /**
   * A paced signal (PostgreSQL's, which wakes every loop of the process on each NOTIFY) sets the
   * floor of the idle wait to its own minimum wake interval: a loop reads again on a change no
   * sooner than that after its last read, and the interval caps it.
   */
  @Test
  void aPacedSignalLeavesItsOwnMinimumBetweenTwoWakeDrivenReads() throws Exception {
    AppendSignal paced = paced(Duration.ofMillis(200));
    assertThat(AppendWait.floorOf(paced, HOUR)).isEqualTo(Duration.ofMillis(200));
    assertThat(AppendWait.floorOf(paced, Duration.ofMillis(50))).isEqualTo(Duration.ofMillis(50));
    assertThat(AppendWait.floorOf(paced(Duration.ofMillis(-1)), HOUR)).isZero();

    long seen = paced.current();
    signal.signal();
    long started = System.nanoTime();
    assertThat(AppendWait.await(paced, seen, HOUR)).isTrue();
    assertThat(System.nanoTime() - started).isGreaterThanOrEqualTo(150_000_000L);
  }

  private AppendSignal paced(Duration minWakeInterval) {
    return new AppendSignal() {
      @Override
      public Duration minWakeInterval() {
        return minWakeInterval;
      }

      @Override
      public long current() {
        return signal.current();
      }

      @Override
      public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
        return signal.awaitChange(seen, timeout);
      }
    };
  }

  @Test
  void aPollingIntervalBelowTheMinimumIdleTimeStaysTheInterval() {
    started(b -> b.config(new SubscriptionConfig(false, Duration.ofMillis(2), Duration.ZERO)));

    append();

    awaitDelivered(1);
  }

  @Test
  void aSlowSubscriptionDoesNotHoldUpAnotherOne() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    List<Integer> slow = new CopyOnWriteArrayList<>();
    started(b -> b);
    started(
        b ->
            b.subscriptionName(SubscriptionName.of("slow"))
                .listener(
                    page -> {
                      awaitLatch(release);
                      page.forEach(e -> slow.add(((Placed) e.event()).n()));
                    }));
    signal.awaitIdle(2);
    try {
      appendAndSignal();
      awaitDelivered(1);
      signal.awaitIdle(1);
      appendAndSignal();
      awaitDelivered(2);
      assertThat(slow).isEmpty();
    } finally {
      release.countDown();
    }
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(slow).containsExactly(1, 2));
  }

  // ---------------------------------------------------------------- the safety net

  /** The process stops between the commit and the signal: the event is stored, nobody is told. */
  @Test
  void anAppendWhoseSignalIsLostIsReadByTheNextSubscription() {
    append();

    started(b -> b);

    awaitDelivered(1);
  }

  @Test
  void anAppendWhoseSignalIsLostIsReadAtThePollingInterval() {
    started(
        b -> b.config(new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(5))));

    append();

    awaitDelivered(1);
  }

  @Test
  void aSubscriptionWithoutASignalPollsOnItsInterval() {
    PollingEventSubscription subscription =
        builder()
            .config(new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ZERO))
            .build();
    subscriptions.add(subscription);
    subscription.start();

    append();

    awaitDelivered(1);
  }

  // ---------------------------------------------------------------- what a signal must not wake

  @Test
  void aSignalDoesNotShortenTheFailureBackoff() {
    AtomicInteger attempts = new AtomicInteger();
    AtomicReference<Thread> polling = new AtomicReference<>();
    append();
    PollingEventSubscription subscription =
        started(
            b ->
                b.listener(
                    page -> {
                      attempts.incrementAndGet();
                      polling.set(Thread.currentThread());
                      throw new IllegalStateException("poison");
                    }));
    await().atMost(PATIENCE).until(() -> subscription.consecutiveFailures() == 1);
    await().atMost(PATIENCE).until(() -> polling.get().getState() == Thread.State.TIMED_WAITING);

    // In its backoff the subscription does not wait on the signal at all.
    assertThat(signal.waits()).isZero();
    appendAndSignal();
    assertThat(signal.waits()).isZero();
    assertThat(polling.get().getState()).isEqualTo(Thread.State.TIMED_WAITING);
    assertThat(attempts).hasValue(1);
  }

  @Test
  void aStandbyDoesNotWaitOnTheSignal_andIsNotWokenByIt() {
    RecordingLeadership leadership = new RecordingLeadership();
    PollingEventSubscription subscription = started(b -> b.leadership(leadership));
    await().atMost(PATIENCE).until(() -> leadership.tryAcquires(NAME) == 1);
    Thread polling = pollThread();
    await().atMost(PATIENCE).until(() -> polling.getState() == Thread.State.TIMED_WAITING);

    appendAndSignal();

    assertThat(signal.waits()).isZero();
    assertThat(polling.getState()).isEqualTo(Thread.State.TIMED_WAITING);
    assertThat(store.reads).hasValue(0);
    assertThat(subscription.consecutiveFailures()).isZero();
  }

  @Test
  void aLeaderIsWoken() throws Exception {
    RecordingLeadership leadership = new RecordingLeadership();
    leadership.grant(NAME);
    started(b -> b.leadership(leadership));
    signal.awaitIdle(1);

    appendAndSignal();

    awaitDelivered(1);
  }

  @Test
  void pauseEndsTheWaitAtOnce_nothingIsReadWhilePaused_andResumeReadsWhatWasAppended()
      throws Exception {
    PollingEventSubscription subscription = started(b -> b);
    signal.awaitIdle(1);
    Thread polling = pollThread();

    subscription.pause();
    assertThat(polling.join(PATIENCE)).isTrue();
    assertThat(signal.waiting()).isZero();
    int reads = store.reads.get();
    appendAndSignal();
    assertThat(store.reads).hasValue(reads);
    assertThat(delivered).isEmpty();

    subscription.resume();
    awaitDelivered(1);
    signal.awaitIdle(1);
    appendAndSignal();
    awaitDelivered(2);
  }

  @Test
  void closeEndsTheWaitAtOnceAndLeavesNothingBehind() throws Exception {
    PollingEventSubscription subscription = started(b -> b);
    signal.awaitIdle(1);

    assertTimeoutPreemptively(PATIENCE, subscription::close);

    assertThat(signal.waiting()).isZero();
    int reads = store.reads.get();
    appendAndSignal();
    assertThat(store.reads).hasValue(reads);
    assertThat(delivered).isEmpty();
  }

  @Test
  void aCloseThatRacesASignalEndsTheThread_andTheNextSubscriptionReadsWhatIsLeft()
      throws Exception {
    for (int round = 1; round <= 50; round++) {
      PollingEventSubscription subscription = started(b -> b);
      signal.awaitIdle(1);
      CountDownLatch go = new CountDownLatch(1);
      Thread appender =
          Thread.ofPlatform()
              .start(
                  () -> {
                    awaitLatch(go);
                    appendAndSignal();
                  });
      go.countDown();
      assertTimeoutPreemptively(PATIENCE, subscription::close);
      appender.join();
      assertThat(signal.waiting()).isZero();
    }

    started(b -> b);

    awaitDelivered(50);
    assertThat(delivered).doesNotHaveDuplicates();
  }

  /** A wake-up drain on another thread leaves the poll thread's own wait intact. */
  @Test
  void aTriggeredPollServesTheSignalOnTheCallersThread_andThePollThreadGoesIdleAgain()
      throws Exception {
    PollingEventSubscription subscription = started(b -> b);
    signal.awaitIdle(1);
    append();

    assertThat(subscription.triggerImmediatePoll()).isEqualTo(1);
    appendAndSignal();

    awaitDelivered(2);
    signal.awaitIdle(1);
  }

  // ---------------------------------------------------------------- wiring

  @Test
  void aSubscriptionOfASagaRunnerTakesTheRunnersSignal_suppliedAfterItStarted() throws Exception {
    SagaRunner<Ignoring> runner = ignoringSaga();
    ManualAppendSignal ofTheRunner = new ManualAppendSignal();
    PollingEventSubscription subscription =
        builder().listener(null).sagaRunner(runner).config(polling(Duration.ofMillis(50))).build();
    subscriptions.add(subscription);
    subscription.start();

    SagaAppendSignal.supply(List.of(runner), ofTheRunner);
    ofTheRunner.awaitIdle(1);
    append();
    ofTheRunner.signal();

    await()
        .atMost(PATIENCE)
        .until(() -> offsets.getLastOffset(ProjectionName.of(NAME)).value() == 1);
    assertThat(ofTheRunner.waits()).isPositive();
  }

  @Test
  void theSignalTheBuilderNamesWinsOverTheRunners() throws Exception {
    SagaRunner<Ignoring> runner = ignoringSaga();
    ManualAppendSignal ofTheRunner = new ManualAppendSignal();
    SagaAppendSignal.supply(List.of(runner), ofTheRunner);

    started(b -> b.listener(null).sagaRunner(runner));

    signal.awaitIdle(1);
    assertThat(ofTheRunner.waits()).isZero();
  }

  @Test
  void theProjectionRunnersHandTheSignalToTheLiveSubscription() throws Exception {
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(store)
            .offsetStore(offsets)
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .subscriptionConfig(polling(HOUR))
            .appendSignal(signal)
            .register(
                ProjectionName.of("by_hand"),
                page -> deliver(page, () -> {}),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    runner.start();
    try {
      signal.awaitIdle(1);
      appendAndSignal();
      awaitDelivered(1);
    } finally {
      runner.stop();
    }
    assertThat(signal.waiting()).isZero();
  }

  @Test
  void theSseFeedIsWokenByTheSignal() throws Exception {
    try (var publisher = new SseEventPublisher();
        var feed = new SseEventFeed(store, publisher, HOUR, signal)) {
      publisher.subscribe(STREAM, envelope -> delivered.add(((Placed) envelope.event()).n()));
      feed.start();
      signal.awaitIdle(1);

      appendAndSignal();

      awaitDelivered(1);
    }
    assertThat(signal.waiting()).isZero();
  }

  @Test
  void aNullSignalIsRefused() {
    assertThatThrownBy(() -> PollingEventSubscription.builder().appendSignal(null))
        .hasMessage("appendSignal is required");
    assertThatThrownBy(() -> ContinuousProjectionRunner.builder().appendSignal(null))
        .hasMessage("appendSignal is required");
    assertThatThrownBy(() -> MultiProjectionRunner.builder().appendSignal(null))
        .hasMessage("appendSignal is required");
    assertThatThrownBy(() -> new SseEventFeed(store, new SseEventPublisher(), HOUR, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("appendSignal is required");
    assertThatThrownBy(() -> SagaAppendSignal.supply(List.of(), null))
        .hasMessage("signal is required");
  }

  @Test
  void theNoopSignalNeverChangesAndWaitsTheWholeTimeout() throws Exception {
    assertThat(AppendSignal.NOOP.current()).isZero();
    long start = System.nanoTime();
    assertThat(AppendSignal.NOOP.awaitChange(7, Duration.ofMillis(20))).isFalse();
    assertThat(System.nanoTime() - start).isGreaterThanOrEqualTo(20_000_000L);
  }

  // ---------------------------------------------------------------- fixtures

  private PollingEventSubscription started(
      java.util.function.UnaryOperator<PollingEventSubscription.Builder> with) {
    PollingEventSubscription subscription = with.apply(builder().appendSignal(signal)).build();
    subscriptions.add(subscription);
    subscription.start();
    return subscription;
  }

  private PollingEventSubscription.Builder builder() {
    return PollingEventSubscription.builder()
        .subscriptionName(SubscriptionName.of(NAME))
        .eventStore(store)
        .offsetStore(offsets)
        .listener(page -> deliver(page, () -> {}))
        .config(polling(HOUR))
        .fetchSize(10);
  }

  private static SubscriptionConfig polling(Duration interval) {
    return new SubscriptionConfig(false, interval, Duration.ZERO);
  }

  private void deliver(List<EventEnvelope> page, Runnable then) {
    page.forEach(e -> delivered.add(((Placed) e.event()).n()));
    then.run();
  }

  private void awaitDelivered(int count) {
    await().atMost(PATIENCE).until(() -> delivered.size() >= count);
    assertThat(delivered).hasSize(count);
  }

  private synchronized void append() {
    int n = appended.incrementAndGet();
    events.append(STREAM, List.of(envelope(n)), new Version(n - 1L));
  }

  private void appendAndSignal() {
    append();
    signal.signal();
  }

  /** The polling thread: the one thread that has read the store or asked for the lease. */
  private Thread pollThread() {
    return subscriptions.getLast().pollingThread();
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      assertThat(latch.await(20, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static EventEnvelope envelope(int n) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        STREAM,
        new Version(n),
        new EventType("Placed"),
        new Placed(n),
        new EventMetadata(
            EventId.of("evt-" + n),
            CommandId.of("cmd-" + n),
            null,
            CorrelationId.of("corr"),
            null,
            null,
            Instant.now()));
  }

  /** Counts the global reads, and runs a hook once after the first one that found nothing. */
  private static final class CountingStore extends FaultInjectingEventStore {
    private final AtomicInteger reads = new AtomicInteger();
    private volatile Runnable afterFirstEmptyRead;
    private volatile Runnable onRead;

    CountingStore(EventStore delegate) {
      super(delegate);
    }

    @Override
    public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
      reads.incrementAndGet();
      Runnable read = onRead;
      if (read != null) {
        read.run();
      }
      List<EventEnvelope> page = super.readGlobalStream(afterOffset, maxCount);
      Runnable hook = afterFirstEmptyRead;
      if (page.isEmpty() && hook != null) {
        afterFirstEmptyRead = null;
        hook.run();
      }
      return page;
    }
  }

  record Ignoring(SagaStatus status) implements SagaState {}

  /** A saga no event concerns: its subscription only moves its checkpoint. */
  private static SagaRunner<Ignoring> ignoringSaga() {
    var rows = new InMemorySagaStore();
    var bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(TestEventTypes.simpleNames())
            .eventStore(new InMemoryEventStore(TYPES))
            .commandInbox(new InMemoryCommandInbox())
            .build();
    return SagaRunner.<Ignoring>builder()
        .decider(
            new SagaDecider<Ignoring>() {
              @Override
              public SagaType sagaType() {
                return SagaType.of("ignoring");
              }

              @Override
              public Class<Ignoring> stateType() {
                return Ignoring.class;
              }

              @Override
              public Ignoring initialState(SagaId sagaId) {
                return new Ignoring(SagaStatus.STARTED);
              }

              @Override
              public Ignoring evolve(Ignoring current, EventEnvelope event) {
                return current;
              }

              @Override
              public List<SagaCommand> handle(Ignoring current, EventEnvelope event) {
                return List.of();
              }
            })
        .startWhen(e -> false)
        .extractSagaId(e -> SagaId.of("saga-1"))
        .correlateByEventData((streamId, e) -> Optional.empty())
        .sagaStore(rows)
        .commandBus(bus)
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(rows))
        .leadership(SubscriptionLeadership.NOOP)
        .forwardFence(false)
        .build();
  }
}
