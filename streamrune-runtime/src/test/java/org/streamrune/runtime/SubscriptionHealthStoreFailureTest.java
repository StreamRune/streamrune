package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.streamrune.core.StreamRuneMetrics.NOOP;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionHealth.Status;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.test.TestEventTypes;

/**
 * A subscription whose checkpoint or whose stream head cannot be read is reported with what is
 * known of it; the health sample does not fail, and the other subscriptions are reported as usual.
 */
class SubscriptionHealthStoreFailureTest {

  private static final SubscriptionName ORDERS = SubscriptionName.of("orders");
  private static final SubscriptionName REPORTING = SubscriptionName.of("reporting");
  private static final Duration READ_LIMIT = Duration.ofMillis(300);
  private static final Duration STUCK_AFTER = Duration.ofSeconds(30);

  private final Logger logger =
      (Logger) LoggerFactory.getLogger(SubscriptionHealthContributor.class);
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
  @ValueSource(strings = {"getLastOffset", "startOffset"})
  void aCheckpointStoreThatDoesNotAnswer_isOneSubscriptionsProblem(String read) {
    var events = new InMemoryEventStore(TestEventTypes.simpleNames(), null);
    var contributor = new SubscriptionHealthContributor(events, new InMemoryOffsetStore(), 100);
    contributor.register(ORDERS, running());
    contributor.register(
        REPORTING,
        running(),
        new FaultInjectingOffsetStore(new InMemoryOffsetStore(), outage(read)),
        "reporting-db");

    assertThatCode(contributor::health).doesNotThrowAnyException();
    assertThat(contributor.health())
        .hasSize(2)
        .filteredOn(h -> h.name().equals(ORDERS))
        .singleElement()
        .extracting(SubscriptionHealth::status)
        .isEqualTo(SubscriptionHealth.Status.UP);
  }

  @ParameterizedTest
  @ValueSource(strings = "lastGlobalOffset")
  void aHeadThatCannotBeRead_isNotAFailedSample(String read) {
    var events =
        new FaultInjectingEventStore(
            new InMemoryEventStore(TestEventTypes.simpleNames(), null), outage(read));
    var contributor = new SubscriptionHealthContributor(events, new InMemoryOffsetStore(), 100);
    contributor.register(ORDERS, running());

    assertThatCode(contributor::health).doesNotThrowAnyException();
  }

  /** Every subscription is measured against one head, read after every checkpoint. */
  @Test
  void theHeadIsReadOncePerCall() {
    var order = new CopyOnWriteArrayList<String>();
    var contributor = contributor(store(order), offsets(order), NOOP);
    for (int i = 0; i < 5; i++) {
      contributor.register(SubscriptionName.of("projection-" + i), running());
    }

    contributor.health();

    assertThat(order).hasSize(6).endsWith("head").containsOnlyOnce("head");
  }

  @Test
  void aRecordedStartIsReadOnce_untilTheNameIsRegisteredAgain() {
    var reads = new AtomicInteger();
    var offsets = mock(OffsetStore.class);
    when(offsets.getLastOffset(any())).thenReturn(GlobalOffset.of(0));
    when(offsets.startOffset(any()))
        .thenAnswer(
            _ -> reads.incrementAndGet() == 1 ? Optional.empty() : Optional.of(GlobalOffset.of(7)));
    var contributor = contributor(emptyStore(), offsets, NOOP);
    contributor.register(ORDERS, running());

    assertThat(contributor.health().getFirst().startOffset()).isNull();
    for (int i = 0; i < 5; i++) {
      assertThat(contributor.health().getFirst().startOffset()).isEqualTo(GlobalOffset.of(7));
    }
    assertThat(reads).as("no start is asked for again, a recorded one is not").hasValue(2);

    contributor.register(ORDERS, running());
    contributor.health();
    assertThat(reads).hasValue(3);
  }

  /** The last known lag stays, the entry reads DEGRADED and one WARN names the cause. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anOutageHoldsTheLag_andEndsWithIt(boolean ofTheHead) {
    var down = new AtomicBoolean();
    var events = mock(EventStore.class);
    var offsets = mock(OffsetStore.class);
    when(events.lastGlobalOffset()).thenAnswer(_ -> answer(down.get() && ofTheHead, 42));
    when(offsets.getLastOffset(any())).thenAnswer(_ -> answer(down.get() && !ofTheHead, 2));
    var metrics = new RecordingStreamRuneMetrics();
    var contributor = contributor(events, offsets, metrics);
    contributor.register(ORDERS, running());
    contributor.register(REPORTING, running());
    assertThat(contributor.health()).allMatch(h -> h.lag() == 40 && h.status() == Status.UP);

    down.set(true);
    for (int i = 0; i < 3; i++) {
      assertThat(contributor.health())
          .hasSize(2)
          .allMatch(h -> h.lag() == 40 && h.status() == Status.DEGRADED);
    }
    assertThat(warnings())
        .singleElement()
        .asString()
        .contains("the database is away", ofTheHead ? "head" : "orders");

    down.set(false);
    assertThat(contributor.health()).allMatch(h -> h.status() == Status.UP);
    down.set(true);
    contributor.health();
    assertThat(warnings()).as("a new episode").hasSize(2);
  }

  /** A read that hangs costs the call its limit, however many subscriptions and calls there are. */
  @Test
  void aStoreThatHangsCostsTheLimit_andOneStatement() throws Exception {
    var release = new CountDownLatch(1);
    var statements = new AtomicInteger();
    var hanging = mock(OffsetStore.class);
    when(hanging.getLastOffset(any()))
        .thenAnswer(
            _ -> {
              statements.incrementAndGet();
              release.await();
              return GlobalOffset.of(0);
            });
    var contributor = contributor(emptyStore(), new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, running());
    for (int i = 0; i < 20; i++) {
      contributor.register(
          SubscriptionName.of("reporting-" + i), running(), hanging, "reporting-db");
    }

    long before = System.nanoTime();
    for (int i = 0; i < 3; i++) {
      assertThat(contributor.health())
          .hasSize(21)
          .allSatisfy(
              h ->
                  assertThat(h.status())
                      .isEqualTo(h.name().equals(ORDERS) ? Status.UP : Status.DEGRADED));
    }
    Duration took = Duration.ofNanos(System.nanoTime() - before);

    assertThat(took).isLessThan(READ_LIMIT.multipliedBy(20));
    assertThat(statements).hasValue(1);
    release.countDown();
    await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> contributor.health().stream().allMatch(h -> h.status() == Status.UP));
  }

  /**
   * The peers of the first connections are gone, so their reads never return. The entry recovers
   * once the database answers new ones, few of them wait at any time, and the answer ends the rest.
   */
  @Test
  void aStoreIsAskedAgainBesideReadsThatNeverReturn() {
    var back = new AtomicBoolean();
    var parked = new AtomicInteger();
    var mostParked = new AtomicInteger();
    var offsets = mock(OffsetStore.class);
    when(offsets.getLastOffset(any()))
        .thenAnswer(
            _ -> {
              if (!back.get()) {
                mostParked.accumulateAndGet(parked.incrementAndGet(), Math::max);
                try {
                  new CountDownLatch(1).await();
                } finally {
                  parked.decrementAndGet();
                }
              }
              return GlobalOffset.of(0);
            });
    var contributor =
        new SubscriptionHealthContributor(
            emptyStore(),
            offsets,
            100,
            NOOP,
            new HealthReads(Duration.ofMillis(30), Duration.ofMillis(40)),
            System::nanoTime);
    contributor.register(ORDERS, running());

    for (int i = 0; i < 20; i++) {
      assertThat(contributor.health().getFirst().status()).isEqualTo(Status.DEGRADED);
    }
    assertThat(mostParked).hasValue(HealthReads.MAX_OUTSTANDING);

    back.set(true);
    await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> contributor.health().getFirst().status() == Status.UP);
    await().atMost(Duration.ofSeconds(5)).until(() -> parked.get() == 0);
  }

  /** One WARN at once, then one every few minutes with the calls in between. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aLongOutageIsLoggedAgain(boolean ofTheHead) {
    var clock = new AtomicLong();
    var events = mock(EventStore.class);
    var offsets = mock(OffsetStore.class);
    when(events.lastGlobalOffset()).thenAnswer(_ -> answer(ofTheHead, 42));
    when(offsets.getLastOffset(any())).thenAnswer(_ -> answer(!ofTheHead, 2));
    var contributor = contributor(events, offsets, NOOP, clock::get);
    contributor.register(ORDERS, running());

    for (int i = 0; i < 4; i++) {
      contributor.health();
    }
    assertThat(warnings()).hasSize(1);
    clock.addAndGet(Duration.ofMinutes(FailureLogLimiter.INTERVAL_MINUTES).toNanos());
    contributor.health();

    assertThat(warnings()).hasSize(2).last().asString().contains("4 health call(s)");
  }

  @Test
  void aDegradedEntrySaysWhy() {
    var events = mock(EventStore.class);
    var offsets = mock(OffsetStore.class);
    var answers = new AtomicInteger();
    when(events.lastGlobalOffset()).thenAnswer(_ -> answer(answers.get() == 1, 500));
    when(offsets.getLastOffset(any())).thenAnswer(_ -> answer(answers.get() == 0, 2));
    var contributor = contributor(events, offsets, NOOP);
    contributor.register(ORDERS, running());

    assertThat(contributor.health().getFirst().reason())
        .isEqualTo("the checkpoint cannot be read (org.streamrune.core.EventStoreException)");
    answers.set(1);
    assertThat(contributor.health().getFirst().reason())
        .isEqualTo(
            "the head of the event store cannot be read"
                + " (org.streamrune.core.EventStoreException)");
    answers.set(2);
    contributor.recordError(ORDERS);
    assertThat(contributor.health().getFirst().reason())
        .isEqualTo("1 failed deliveries or reads in a row; the lag is at or above 100");
  }

  @Test
  void anEntryThatIsUpHasNoReason() {
    var contributor = contributor(emptyStore(), new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, running());

    assertThat(contributor.health().getFirst().reason()).isNull();
  }

  /** The store is a component of the application too: none of its methods may end the call. */
  @Test
  void anEventStoreWithoutAHashCodeIsRead() {
    var events =
        (EventStore)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {EventStore.class},
                (_, method, _) -> {
                  if (method.getName().equals("lastGlobalOffset")) {
                    return GlobalOffset.of(5);
                  }
                  throw new UnsupportedOperationException(method.getName());
                });
    var contributor = contributor(events, new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, running());

    assertThat(contributor.health().getFirst().lag()).isEqualTo(5);
  }

  @Test
  void aCountOfFailedReadsAtItsLimitDoesNotOverflow() {
    SubscriptionLifecycle failing =
        mock(SubscriptionLifecycle.class, withSettings().extraInterfaces(ReadFailureAware.class));
    when(failing.state()).thenReturn(SubscriptionLifecycleState.RUNNING);
    when(((ReadFailureAware) failing).consecutiveReadFailures()).thenReturn(Integer.MAX_VALUE);
    var contributor = contributor(emptyStore(), new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, failing);
    contributor.recordError(ORDERS);

    assertThat(contributor.health().getFirst().errorCount()).isEqualTo(Integer.MAX_VALUE);
  }

  /** An answer that comes after the head was read may be ahead of it; it is not used. */
  @Test
  void aCheckpointThatComesTooLateIsNotComparedWithTheHead() {
    var release = new CountDownLatch(1);
    var late = mock(OffsetStore.class);
    var events = mock(EventStore.class);
    when(late.getLastOffset(any()))
        .thenAnswer(
            _ -> {
              release.await();
              return GlobalOffset.of(9);
            });
    when(events.lastGlobalOffset())
        .thenAnswer(
            _ -> {
              release.countDown();
              Thread.sleep(50);
              return GlobalOffset.of(5);
            });
    var contributor = contributor(events, new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, running());
    contributor.register(REPORTING, running(), late, "reporting-db");

    contributor.health();

    assertThat(warnings()).noneMatch(warning -> warning.contains("ahead of"));
  }

  /** What a component of the application throws or returns is its own entry's problem. */
  @Test
  void aComponentThatFailsReadsDegraded_andIsLoggedOnce() {
    var broken = mock(SubscriptionLifecycle.class);
    when(broken.state())
        .thenThrow(new IllegalStateException("closed"))
        .thenThrow(new NoClassDefFoundError("gone"))
        .thenReturn(null)
        .thenReturn(SubscriptionLifecycleState.RUNNING);
    var contributor = contributor(emptyStore(), new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, broken);

    for (int i = 0; i < 3; i++) {
      assertThat(contributor.health().getFirst().status()).isEqualTo(Status.DEGRADED);
    }
    assertThat(warnings()).singleElement().asString().contains("State probe", "orders");
    assertThat(contributor.health().getFirst().status()).isEqualTo(Status.UP);
  }

  @Test
  void aLeaseThatReportsNoRole_isNotReported() {
    var contributor = contributor(emptyStore(), new InMemoryOffsetStore(), NOOP);
    SubscriptionLifecycle roleless =
        mock(SubscriptionLifecycle.class, withSettings().extraInterfaces(LeaseRoleAware.class));
    when(roleless.state()).thenReturn(SubscriptionLifecycleState.RUNNING);
    contributor.register(ORDERS, roleless);

    assertThat(contributor.health().getFirst().role()).isEqualTo(LeaseRole.NOT_REPORTED);
  }

  /** The caller keeps its interrupt, and the store its connection. */
  @Test
  void anInterruptedCallAnswersAtOnce() {
    var contributor = contributor(emptyStore(), new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, running());

    Thread.currentThread().interrupt();
    List<SubscriptionHealth> health = contributor.health();

    assertThat(Thread.interrupted()).isTrue();
    assertThat(health).hasSize(1);
  }

  /** A check shows the head the subscriptions are compared with, and also without any. */
  @Test
  void aReportCarriesTheHead_readOnceForBoth() {
    var order = new CopyOnWriteArrayList<String>();
    EventStore events = store(order);
    var contributor = contributor(events, offsets(order), NOOP);

    assertThat(contributor.report(events)).isEqualTo(new HealthReport(List.of(), 5, null));
    assertThat(order).containsExactly("head");

    order.clear();
    contributor.register(ORDERS, running());
    HealthReport report = contributor.report(events);

    assertThat(report.subscriptions()).singleElement().matches(h -> h.status() == Status.UP);
    assertThat(report.head()).isEqualTo(5);
    assertThat(order).containsExactly("checkpoint", "head");
  }

  /** The store a check shows may be another one than the contributor's. */
  @Test
  void aReportCarriesTheHeadOfTheStoreItIsAskedFor() {
    var contributor =
        contributor(emptyStore(), offsets(new CopyOnWriteArrayList<>()), StreamRuneMetrics.NOOP);
    contributor.register(ORDERS, running());

    HealthReport report = contributor.report(store(new CopyOnWriteArrayList<>()));

    assertThat(report.head()).isEqualTo(5);
    assertThat(report.subscriptions())
        .singleElement()
        .matches(h -> h.reason().equals("the checkpoint is ahead of the event store"));
  }

  @Test
  void aReportSaysWhyThereIsNoHead() {
    var events = mock(EventStore.class);
    var contributor = contributor(events, new InMemoryOffsetStore(), NOOP);

    when(events.lastGlobalOffset()).thenThrow(new EventStoreException("the database is down"));
    assertThat(contributor.report(events).headError()).isEqualTo("the database is down");

    reset(events);
    when(events.lastGlobalOffset()).thenThrow(new IllegalStateException());
    assertThat(contributor.report(events).headError())
        .isEqualTo(IllegalStateException.class.getName());

    reset(events);
    when(events.lastGlobalOffset()).thenThrow(new UnsupportedOperationException("no head"));
    assertThat(contributor.report(events)).isEqualTo(new HealthReport(List.of(), 0, null));
  }

  @Test
  void aHeadThatHangsCostsAReportTheLimit() {
    var release = new CountDownLatch(1);
    var events = mock(EventStore.class);
    when(events.lastGlobalOffset())
        .thenAnswer(
            _ -> {
              release.await();
              return GlobalOffset.of(0);
            });
    var contributor = contributor(events, new InMemoryOffsetStore(), NOOP);
    contributor.register(ORDERS, running());

    long before = System.nanoTime();
    HealthReport report = contributor.report(events);
    Duration took = Duration.ofNanos(System.nanoTime() - before);
    release.countDown();

    assertThat(took).isLessThan(READ_LIMIT.multipliedBy(10));
    assertThat(report.headError()).isEqualTo("no answer in time");
    assertThat(report.subscriptions())
        .singleElement()
        .matches(h -> h.reason().contains("no answer in time"));
  }

  private static GlobalOffset answer(boolean down, long offset) {
    if (down) {
      throw new EventStoreException("the database is away");
    }
    return GlobalOffset.of(offset);
  }

  private static SubscriptionHealthContributor contributor(
      EventStore events, OffsetStore offsets, StreamRuneMetrics metrics) {
    return contributor(events, offsets, metrics, System::nanoTime);
  }

  private static SubscriptionHealthContributor contributor(
      EventStore events, OffsetStore offsets, StreamRuneMetrics metrics, LongSupplier nanoTime) {
    return new SubscriptionHealthContributor(
        events, offsets, 100, metrics, new HealthReads(READ_LIMIT, STUCK_AFTER), nanoTime);
  }

  private static EventStore emptyStore() {
    return new InMemoryEventStore(TestEventTypes.simpleNames(), null);
  }

  private static EventStore store(List<String> order) {
    var events = mock(EventStore.class);
    when(events.lastGlobalOffset())
        .thenAnswer(
            _ -> {
              order.add("head");
              return GlobalOffset.of(5);
            });
    return events;
  }

  private static OffsetStore offsets(List<String> order) {
    var offsets = mock(OffsetStore.class);
    when(offsets.getLastOffset(any()))
        .thenAnswer(
            _ -> {
              order.add("checkpoint");
              return GlobalOffset.of(5);
            });
    return offsets;
  }

  private List<String> warnings() {
    return log.list.stream()
        .filter(event -> event.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  private static FaultSchedule outage(String method) {
    return FaultSchedule.none()
        .throwing(() -> new EventStoreException("canceling statement due to statement timeout"))
        .failAlways(method);
  }

  private static SubscriptionLifecycle running() {
    SubscriptionLifecycle subscription = mock(SubscriptionLifecycle.class);
    when(subscription.state()).thenReturn(SubscriptionLifecycleState.RUNNING);
    return subscription;
  }
}
