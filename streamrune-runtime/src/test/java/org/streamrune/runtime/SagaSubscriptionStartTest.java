package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.throwable;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.SagaStepLockFixture.Advanced;
import org.streamrune.runtime.SagaStepLockFixture.Opened;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InjectedFaultException;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A saga's subscription does not begin at the first event of a store with history unless its
 * builder says so: it delivers nothing, records nothing and stops with a message that names the two
 * positions. Every other saga subscription starts as one without a position does.
 */
class SagaSubscriptionStartTest {

  private static final SubscriptionName NAME = SubscriptionName.of("order-saga");
  private static final ProjectionName KEY = ProjectionName.of("order-saga");

  private static final Instant NOW = Instant.now().truncatedTo(ChronoUnit.MILLIS);

  /** An event of history: older than every subscription of this test by more than the margin. */
  private static final Instant BEFORE = NOW.minus(Duration.ofHours(2));

  private final Logger log = (Logger) LoggerFactory.getLogger(SubscriptionStart.class);
  private final Logger subscriptionLog =
      (Logger) LoggerFactory.getLogger(PollingEventSubscription.class);
  private final Logger loopLog = (Logger) LoggerFactory.getLogger(ResilientPollLoop.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  private final ScriptedSubscriptionLeadership leadership = new ScriptedSubscriptionLeadership();
  private final SagaStepLockFixture process = new SagaStepLockFixture();
  private final SagaStepLockFixture leased =
      new SagaStepLockFixture(leadership, Duration.ofHours(1));
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final List<AutoCloseable> opened = new ArrayList<>();

  @BeforeEach
  void captureTheLog() {
    appender.start();
    log.addAppender(appender);
    subscriptionLog.addAppender(appender);
    loopLog.addAppender(appender);
  }

  @AfterEach
  void closeEverything() throws Exception {
    log.detachAppender(appender);
    subscriptionLog.detachAppender(appender);
    loopLog.detachAppender(appender);
    for (AutoCloseable subscription : opened) {
      subscription.close();
    }
    process.close();
    leased.close();
  }

  @Test
  void withHistory_noCheckpointAndNoPosition_itStops_andDeliversNothing() {
    process.append(new Opened("1"), BEFORE);
    process.append(new Opened("2"), BEFORE);
    var health = new SubscriptionHealthContributor(process.eventStore, offsets);
    var subscription = subscription(process, offsets, b -> b.healthContributor(health));

    subscription.start();

    await().until(() -> subscription.state() == SubscriptionLifecycleState.STOPPED);
    assertThat(subscription.startRefusal())
        .get(throwable(SubscriptionStartRefusedException.class))
        .hasMessageContaining("Saga subscription 'order-saga' has no recorded start")
        .hasMessageContaining(
            "the event store holds events up to offset 2, the oldest recorded at " + BEFORE)
        .hasMessageContaining("Nothing was delivered")
        .hasMessageContaining(
            "startAt(StartPosition.HEAD) handles only events appended from now on")
        .hasMessageContaining("startAt(StartPosition.BEGINNING) handles every stored event")
        .hasMessageContaining("save its offset with OffsetStore.saveOffset");
    assertThat(health.health())
        .singleElement()
        .satisfies(entry -> assertThat(entry.status()).isEqualTo(SubscriptionHealth.Status.DOWN));
    assertThat(process.eventStore.lastGlobalOffset().value()).isEqualTo(2);
    assertThat(offsets.startOffset(KEY)).isEmpty();
    assertThat(offsets.getLastOffset(KEY)).isEqualTo(GlobalOffset.initial());
  }

  @Test
  void afterARefusal_theCorrectedApplicationStarts_atTheHeadOrAtTheFirstEvent() {
    process.append(new Opened("1"), BEFORE);
    refused(process, offsets, b -> b);

    subscription(process, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();
    assertThat(process.storedOrder("1")).isEmpty();

    var second = new InMemoryOffsetStore();
    subscription(process, second, b -> b.startAt(StartPosition.BEGINNING)).pollOnce();
    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void aRestoredStoreWithoutItsCheckpoints_isRefused_andGoesOnFromASavedOffset() {
    var before = subscription(process, offsets, b -> b);
    before.pollOnce();
    long handled = process.append(new Opened("1"), BEFORE).globalOffset().value();
    before.pollOnce();
    process.append(new Opened("2"), BEFORE);
    var restored = new InMemoryOffsetStore();

    refused(process, restored, b -> b);
    restored.saveOffset(KEY, GlobalOffset.of(handled));
    subscription(process, restored, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
    assertThat(process.storedOrder("2")).containsExactly("Reserved");
  }

  @Test
  void onAnEmptyStore_itStarts_andGoesOnAfterARestart_withEventsStoredInBetween() {
    subscription(process, offsets, b -> b).pollOnce();
    process.append(new Opened("1"), BEFORE);

    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void withACheckpoint_itStartsAsBefore_whetherItsRowIsMarkedOrNot() {
    long first = process.append(new Opened("1"), BEFORE).globalOffset().value();
    process.append(new Opened("2"), BEFORE);
    offsets.saveOffset(KEY, GlobalOffset.of(first));

    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).isEmpty();
    assertThat(process.storedOrder("2")).containsExactly("Reserved");
  }

  @Test
  void withARowAt0ThatHasAStart_itStarts() {
    // What the migration leaves of a row at 0, and what a reset leaves of any.
    process.append(new Opened("1"), BEFORE);
    offsets.reset(KEY);

    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void aStoreThatDoesNotAnswer_isNoRefusal_theSubscriptionAsksAgain() {
    var outage = FaultSchedule.none().failOnce("readGlobalStream");
    var subscription =
        subscription(
            process, new FaultInjectingEventStore(process.eventStore, outage), offsets, b -> b);

    assertThatThrownBy(subscription::pollOnce).isInstanceOf(InjectedFaultException.class);
    assertThat(subscription.startRefusal()).isEmpty();
    subscription.pollOnce();
    process.append(new Opened("1"));
    subscription.pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void anAcceptedStartThatCouldNotBeRecorded_isNotRefusedLater() {
    var refusing = FaultSchedule.none().failAt("beginAt", 1);
    var subscription =
        subscription(process, new FaultInjectingOffsetStore(offsets, refusing), b -> b);
    subscription.pollOnce();
    process.append(new Opened("1"), BEFORE);

    subscription.pollOnce();

    assertThat(subscription.startRefusal()).isEmpty();
    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void anotherInstanceThatRecordsItsStartMeanwhile_isNoRefusal() {
    var store =
        new FaultInjectingEventStore(process.eventStore) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            if (offsets.beginAt(KEY, GlobalOffset.initial())) {
              process.append(new Opened("1"), BEFORE);
            }
            return super.readGlobalStream(after, limit);
          }
        };

    subscription(process, store, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void onAStoreThatReportsNoHead_theStoredEventsDecide() {
    var store =
        new FaultInjectingEventStore(process.eventStore) {
          @Override
          public GlobalOffset lastGlobalOffset() {
            throw new UnsupportedOperationException("no head");
          }
        };
    subscription(process, store, new InMemoryOffsetStore(), b -> b).pollOnce();
    process.append(new Opened("1"), BEFORE);

    var subscription = subscription(process, store, offsets, b -> b);

    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class)
        .hasMessageContaining("the event store holds events, the oldest recorded at " + BEFORE);
  }

  @Test
  void aStandby_isNotRefused_andTakesOverTheCheckpointOfTheLeader() {
    leased.append(new Opened("1"), BEFORE);
    var subscription = subscription(leased, offsets, b -> b);
    subscription.start();
    await().until(() -> leadership.attempts() > 2);
    assertThat(subscription.isRunning()).isTrue();

    // The leader, of 1.0.0 say, saves its page and leaves.
    offsets.saveOffset(KEY, leased.eventStore.lastGlobalOffset());
    leadership.grant();
    leased.append(new Opened("2"), BEFORE);

    leased.awaitRow("2");
    assertThat(subscription.startRefusal()).isEmpty();
  }

  @Test
  void aRefusedLeader_givesItsLeaseBack() {
    leadership.grant();
    leased.append(new Opened("1"), BEFORE);
    var subscription = subscription(leased, offsets, b -> b);

    subscription.start();

    await().until(() -> leadership.resignations() > 0);
    assertThat(subscription.state()).isEqualTo(SubscriptionLifecycleState.STOPPED);
  }

  @Test
  void atTheHead_anEventOfASagaThatBeganBefore_isDroppedAndCounted() {
    process.append(new Opened("1"));
    var subscription = subscription(process, offsets, b -> b.startAt(StartPosition.HEAD));
    subscription.pollOnce();

    process.append(new Advanced("1"));
    process.append(new Opened("2"));
    process.append(new Advanced("2"));
    subscription.pollOnce();

    assertThat(process.droppedEventSamples).containsExactly("state");
    assertThat(process.storedOrder("1")).isEmpty();
    assertThat(process.storedOrder("2")).containsExactly("Reserved", "Shipped");
  }

  @Test
  void eventsOfThisProcess_appendedBeforeTheFirstPoll_areHandled_withOneWarning() {
    process.append(new Opened("1"));
    process.append(new Opened("2"));

    subscription(process, offsets, b -> b).pollOnce();
    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
    assertThat(process.storedOrder("2")).containsExactly("Reserved");
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.initial());
    assertThat(lines(Level.WARN))
        .singleElement()
        .asString()
        .contains(
            "Saga subscription 'order-saga' states no start and begins at the first event",
            "events up to offset 2",
            "startAt(StartPosition.BEGINNING) or startAt(StartPosition.HEAD)");
  }

  @Test
  void anEventInsideTheMargin_isNoHistory() {
    process.append(new Opened("1"), NOW.minus(SubscriptionStart.HISTORY_MARGIN).plusSeconds(1));

    subscription(process, offsets, b -> b.clock(Clock.fixed(NOW, ZoneOffset.UTC))).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void anEventJustPastTheMargin_isHistory() {
    process.append(new Opened("1"), NOW.minus(SubscriptionStart.HISTORY_MARGIN).minusSeconds(1));

    refused(process, offsets, b -> b.clock(Clock.fixed(NOW, ZoneOffset.UTC)));
  }

  @Test
  void aSubscriptionBuiltLateInTheProcess_isNotStartedOnWhatTheProcessAppendedBefore() {
    process.append(new Opened("1"), NOW);
    var twoHoursLater = Clock.fixed(NOW.plus(Duration.ofHours(2)), ZoneOffset.UTC);

    refused(process, offsets, b -> b.clock(twoHoursLater));

    assertThat(process.storedOrder("1")).isEmpty();
  }

  @Test
  void anApplicationOnAClockOfThePast_startsOnItsOwnEvents() {
    Instant past = Instant.parse("2020-01-01T00:00:00Z");
    process.append(new Opened("1"), past);

    subscription(process, offsets, b -> b.clock(Clock.fixed(past, ZoneOffset.UTC))).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void aFirstEventThisReplicaCannotRead_isRefused_andTheMessageNamesTheChoice() {
    process.append(new Opened("1"));
    var unreadable =
        failingRead(new UnknownEventTypeException("event type", "order-opened", List.of()));
    var subscription = subscription(process, unreadable, offsets, b -> b);

    for (int failure = 1; failure < SubscriptionStart.UNREADABLE_FIRST_EVENT_BOUND; failure++) {
      assertThatThrownBy(subscription::pollOnce).isInstanceOf(UnknownEventTypeException.class);
      assertThat(subscription.consecutiveReadFailures()).isEqualTo(failure);
    }
    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class)
        .hasMessageContaining("cannot read the first stored event")
        .hasMessageContaining("startAt(StartPosition.HEAD)")
        .hasMessageContaining("startAt(StartPosition.BEGINNING)")
        .hasCauseInstanceOf(UnknownEventTypeException.class);
    assertThat(subscription.state()).isEqualTo(SubscriptionLifecycleState.STOPPED);
    assertThat(offsets.startOffset(KEY)).isEmpty();
  }

  @Test
  void aDecisionThatFails_countsAsAFailedRead_untilOneSucceeds() {
    process.append(new Opened("1"));
    var outage = FaultSchedule.none().failOnce("readGlobalStream");
    var subscription =
        subscription(
            process, new FaultInjectingEventStore(process.eventStore, outage), offsets, b -> b);

    assertThatThrownBy(subscription::pollOnce).isInstanceOf(InjectedFaultException.class);
    assertThat(subscription.consecutiveReadFailures()).isEqualTo(1);

    subscription.pollOnce();
    assertThat(subscription.consecutiveReadFailures()).isZero();
    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void aSagaBehindAStreamSubscription_isRefusedToo() {
    process.append(new Opened("1"), BEFORE);
    var subscription =
        StreamEventSubscription.builder()
            .subscriptionName(NAME)
            .streamId(
                process
                    .eventStore
                    .readGlobalStream(GlobalOffset.initial(), 1)
                    .getFirst()
                    .streamId())
            .eventStore(process.eventStore)
            .offsetStore(offsets)
            .listener(process.runner.asEventListener())
            .build();
    opened.add(subscription);

    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class);
    assertThat(process.storedOrder("1")).isEmpty();
  }

  @Test
  void anOldOldestEvent_isRefused_whateverThisProcessAppendsBeforeTheFirstPoll() {
    process.append(new Opened("1"), BEFORE);
    process.append(new Opened("2"));

    refused(process, offsets, b -> b);

    assertThat(process.storedOrder("2")).isEmpty();
  }

  @Test
  void anEventFromTheFuture_isNoHistory() {
    // A clock that runs ahead, or a test that sets one.
    process.append(new Opened("1"), Instant.now().plus(Duration.ofDays(3650)));

    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void anEventWithAPlaceholderForItsTime_isHistory() {
    process.append(new Opened("1"), Instant.EPOCH);

    refused(process, offsets, b -> b);
  }

  @Test
  void theReadOfTheOldestEventFails_isTriedAgain_andDecidesThen() {
    process.append(new Opened("1"), BEFORE);
    var outage = FaultSchedule.none().failOnce("readGlobalStream");
    var subscription =
        subscription(
            process, new FaultInjectingEventStore(process.eventStore, outage), offsets, b -> b);

    assertThatThrownBy(subscription::pollOnce).isInstanceOf(InjectedFaultException.class);
    assertThat(subscription.startRefusal()).isEmpty();
    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class);
    assertThat(process.storedOrder("1")).isEmpty();
  }

  @Test
  void aSecondInstance_afterTheFirstRecordedItsStart_isNotAsked_howeverOldTheEventsAre() {
    subscription(process, offsets, b -> b).pollOnce();
    process.append(new Opened("1"), BEFORE);
    var reads = FaultSchedule.none();

    subscription(process, new FaultInjectingEventStore(process.eventStore, reads), offsets, b -> b)
        .pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
    assertThat(lines(Level.WARN)).isEmpty();
  }

  @Test
  void theRefusal_isOneErrorLine_whicheverThreadPolls() {
    process.append(new Opened("1"), BEFORE);
    var polledByItsThread = subscription(process, offsets, b -> b);
    polledByItsThread.start();
    await().until(() -> polledByItsThread.state() == SubscriptionLifecycleState.STOPPED);
    polledByItsThread.close(); // waits for the poll thread
    assertThat(lines(Level.ERROR)).singleElement().asString().contains("Nothing was delivered");

    appender.list.clear();
    refused(process, offsets, b -> b);
    assertThat(lines(Level.ERROR)).singleElement().asString().contains("Nothing was delivered");
  }

  @Test
  void aWakeUpAfterARefusal_readsNothing() {
    process.append(new Opened("1"), BEFORE);
    var reads = new AtomicInteger();
    var counting =
        new FaultInjectingEventStore(process.eventStore) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            reads.incrementAndGet();
            return super.readGlobalStream(after, limit);
          }
        };
    var subscription = subscription(process, counting, offsets, b -> b);
    assertThatThrownBy(subscription::triggerImmediatePoll)
        .isInstanceOf(SubscriptionStartRefusedException.class);
    int before = reads.get();

    assertThat(subscription.triggerImmediatePoll()).isZero();

    assertThat(reads).hasValue(before);
    assertThat(subscription.startRefusal()).isPresent();
  }

  @Test
  void aRunnerWiredAsAListener_isASagaToo() {
    process.append(new Opened("1"), BEFORE);
    var subscription =
        PollingEventSubscription.builder()
            .subscriptionName(NAME)
            .eventStore(process.eventStore)
            .offsetStore(offsets)
            .listener(process.runner.asEventListener())
            .build();
    opened.add(subscription);

    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class);
  }

  private EventStore failingRead(RuntimeException failure) {
    return new FaultInjectingEventStore(process.eventStore) {
      @Override
      public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
        throw failure;
      }
    };
  }

  private List<String> lines(Level level) {
    return appender.list.stream()
        .filter(line -> line.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  private void refused(
      SagaStepLockFixture process,
      OffsetStore offsetStore,
      UnaryOperator<PollingEventSubscription.Builder> settings) {
    var subscription = subscription(process, offsetStore, settings);
    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class);
  }

  private PollingEventSubscription subscription(
      SagaStepLockFixture process,
      OffsetStore offsetStore,
      UnaryOperator<PollingEventSubscription.Builder> settings) {
    return subscription(process, process.eventStore, offsetStore, settings);
  }

  private PollingEventSubscription subscription(
      SagaStepLockFixture process,
      EventStore eventStore,
      OffsetStore offsetStore,
      UnaryOperator<PollingEventSubscription.Builder> settings) {
    var subscription =
        settings
            .apply(
                PollingEventSubscription.builder()
                    .subscriptionName(NAME)
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .sagaRunner(process.runner)
                    .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(10))))
            .build();
    opened.add(subscription);
    return subscription;
  }
}
