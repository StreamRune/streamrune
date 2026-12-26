package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.throwable;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InjectedFaultException;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * Where a polling, a leased and a stream subscription start: at the first event or at the head,
 * what they record, and what a crash, a second instance or a lost lease between two steps leaves
 * behind. The polls run on the test's own thread wherever the case does not need the polling
 * thread.
 */
class SubscriptionStartTest {

  record Happened(int number) implements DomainEvent {}

  private static final SubscriptionName NAME = SubscriptionName.of("order-mails");
  private static final ProjectionName KEY = ProjectionName.of("order-mails");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("1"));
  private static final StreamId OTHER_STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("2"));

  private final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build());
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final List<Long> delivered = new CopyOnWriteArrayList<>();
  private final List<AutoCloseable> opened = new ArrayList<>();
  private final Logger log = (Logger) LoggerFactory.getLogger(SubscriptionStart.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
  private Level levelBefore;

  @BeforeEach
  void captureTheLog() {
    levelBefore = log.getLevel();
    log.setLevel(Level.INFO);
    appender.start();
    log.addAppender(appender);
  }

  @AfterEach
  void closeEverything() throws Exception {
    for (AutoCloseable subscription : opened) {
      subscription.close();
    }
    log.detachAppender(appender);
    log.setLevel(levelBefore);
  }

  // ---- the head ------------------------------------------------------------------------------

  @Test
  void head_deliversNoStoredEvent_andEveryLaterOne() {
    append(3);
    var subscription = polling(events, offsets, b -> b.startAt(StartPosition.HEAD));

    assertThat(subscription.pollOnce()).isZero();
    append(2);
    assertThat(subscription.pollOnce()).isEqualTo(2);

    assertThat(delivered).containsExactly(4L, 5L);
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.of(3));
    assertThat(lines(Level.INFO))
        .singleElement()
        .asString()
        .contains("'order-mails' begins at the head", "after offset 3");
    assertThat(lines(Level.WARN)).isEmpty();
  }

  @Test
  void head_appliesOnce_aRestartGoesOnFromTheCheckpoint_silently() {
    append(3);
    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();
    append(2);

    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(4L, 5L);
    assertThat(lines(Level.WARN)).isEmpty();
  }

  @Test
  void head_onAnEmptyStore_deliversTheEventsAppendedWhileItWasDown() {
    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.initial());
    append(2);

    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(1L, 2L);
  }

  @Test
  void head_onASubscriptionThatBeganAtTheFirstEvent_changesNothing_andNamesBothReadings() {
    append(3);
    polling(events, offsets, b -> b).pollOnce();
    append(1);

    var restarted = polling(events, offsets, b -> b.startAt(StartPosition.HEAD));
    restarted.pollOnce();
    restarted.pollOnce();

    assertThat(delivered).containsExactly(1L, 2L, 3L, 4L);
    assertThat(lines(Level.WARN)).isEmpty();
    assertThat(lines(Level.INFO))
        .singleElement()
        .asString()
        .contains(
            "startAt(HEAD)", "the first event, or the head of an empty event store", "checkpoint 3")
        .doesNotContain("discard");
  }

  @Test
  void head_onACheckpointWithoutARecordedStart_changesNothing_andWarns() {
    append(3);
    offsets.saveOffset(KEY, GlobalOffset.of(1));

    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(2L, 3L);
    assertThat(lines(Level.WARN))
        .singleElement()
        .asString()
        .contains(
            "without a recorded start",
            "checkpoint 1",
            "The option was not applied",
            "stop every instance",
            "OffsetStore.discard(\"order-mails\")");
  }

  @Test
  void head_afterDiscard_appliesAgain() {
    append(3);
    polling(events, offsets, b -> b).pollOnce();
    delivered.clear();
    offsets.discard(KEY);

    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).isEmpty();
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.of(3));
  }

  @Test
  void head_afterAResetOf100_startKeptAndCheckpointAt0_replaysFromTheFirstEvent() {
    append(5);
    // 1.0.0 resets with an UPDATE of last_offset alone: the start stays at 3.
    var resetBy100 =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public Optional<GlobalOffset> startOffset(ProjectionName name) {
            return Optional.of(GlobalOffset.of(3));
          }

          @Override
          public boolean beginAt(ProjectionName name, GlobalOffset start) {
            return false;
          }
        };

    polling(events, resetBy100, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(lines(Level.WARN)).isEmpty();
  }

  // ---- crash points and races ------------------------------------------------------------------

  @Test
  void crash_afterTheHeadIsRead_beforeItIsStored_leavesNothing_andTheNextRunTakesALaterHead() {
    append(3);
    var dying =
        polling(
            events,
            new FaultInjectingOffsetStore(offsets, FaultSchedule.none().failOnce("beginAt")),
            b -> b.startAt(StartPosition.HEAD));
    assertThatThrownBy(dying::pollOnce).isInstanceOf(InjectedFaultException.class);
    assertThat(offsets.startOffset(KEY)).isEmpty();
    append(2);

    var next = polling(events, offsets, b -> b.startAt(StartPosition.HEAD));
    next.pollOnce();
    append(1);
    next.pollOnce();

    assertThat(delivered).containsExactly(6L);
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.of(5));
  }

  @Test
  void crash_afterTheStartIsStored_beforeAnyDelivery_theNextRunGoesOnFromThatHead() {
    append(3);
    var dying =
        polling(
            events,
            new FaultInjectingOffsetStore(offsets, FaultSchedule.none().crashAfter("beginAt")),
            b -> b.startAt(StartPosition.HEAD));
    assertThatThrownBy(dying::pollOnce).isInstanceOf(InjectedFaultException.class);
    append(2);

    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(4L, 5L);
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.of(3));
  }

  @Test
  void anEventAppendedBetweenTheHeadReadAndTheRecord_isDelivered() {
    append(3);
    var appendsBeforeTheRecord = beforeBeginAt(() -> append(1));

    polling(events, appendsBeforeTheRecord, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(4L);
  }

  @Test
  void twoInstances_withHead_theFirstRecordedHeadStands() {
    append(3);
    var second =
        beforeBeginAt(
            () -> {
              append(2);
              polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();
            });

    polling(events, second, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.of(5));
    assertThat(delivered).isEmpty();
    append(1);
    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();
    assertThat(delivered).containsExactly(6L);
  }

  @Test
  void twoInstances_oneWithoutHead_whoeverRecordsFirstDecides_andTheOtherSaysSo() {
    append(3);
    var second = beforeBeginAt(() -> polling(events, offsets, b -> b).pollOnce());

    polling(events, second, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(1L, 2L, 3L);
    assertThat(lines(Level.WARN)).isEmpty();
    assertThat(lines(Level.INFO)).singleElement().asString().contains("began at offset 0");
  }

  @Test
  void a100Leader_thatSavedItsFirstPage_keepsItsPosition() {
    append(4);
    // 1.0.0 saves a checkpoint and names no start.
    var second = beforeBeginAt(() -> offsets.saveOffset(KEY, GlobalOffset.of(2)));

    polling(events, second, b -> b.startAt(StartPosition.HEAD)).pollOnce();

    assertThat(delivered).containsExactly(3L, 4L);
    assertThat(lines(Level.WARN)).singleElement().asString().contains("checkpoint 2");
  }

  @Test
  void aStandby_recordsAStatedStart_andDeliversNothing() {
    append(3);
    var standby =
        polling(
            events,
            offsets,
            b -> b.startAt(StartPosition.HEAD).leadership(new ScriptedSubscriptionLeadership()));

    standby.start();
    assertThat(standby.awaitBegun(Duration.ofSeconds(20)).offset()).contains(GlobalOffset.of(3));
    append(1);

    // The next leader delivers from the head the standby recorded.
    polling(events, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();
    assertThat(delivered).containsExactly(4L);
  }

  @Test
  void aStandbyWithoutAStatedStart_makesNoStatement() {
    append(3);
    var statements = FaultSchedule.none();
    var leadership = new ScriptedSubscriptionLeadership();
    var standby =
        polling(
            events,
            new FaultInjectingOffsetStore(offsets, statements),
            b -> b.leadership(leadership));

    standby.start();
    await().until(() -> leadership.attempts() > 2);

    assertThat(statements.calls()).isZero();
  }

  @Test
  void aLeaseLostBetweenTheDecisionAndTheFirstRead_endsTheDrain_andTheNextLeaderReadsFromThere() {
    append(3);
    var leadership = ScriptedSubscriptionLeadership.granting();
    var reads = FaultSchedule.none();
    var losing =
        polling(
            new FaultInjectingEventStore(events, reads),
            beforeBeginAt(leadership::revoke),
            b -> b.leadership(leadership));

    losing.start();
    assertThat(losing.awaitBegun(Duration.ofSeconds(20)).offset()).contains(GlobalOffset.initial());
    losing.close();
    assertThat(reads.calls("readGlobalStream")).isZero();

    polling(events, offsets, b -> b).pollOnce();
    assertThat(delivered).containsExactly(1L, 2L, 3L);
  }

  @Test
  void aStoreThatDoesNotAnswer_failsNoStart_andIsAskedAgainWithBackoff() {
    append(3);
    var health = new SubscriptionHealthContributor(events, offsets);
    var outage = FaultSchedule.none().failAt("beginAt", 1).failAt("beginAt", 2);
    var subscription =
        polling(
            events,
            new FaultInjectingOffsetStore(offsets, outage),
            b -> b.startAt(StartPosition.HEAD).healthContributor(health));

    subscription.start();

    assertThat(subscription.awaitBegun(Duration.ofSeconds(20)).offset())
        .contains(GlobalOffset.of(3));
    append(1);
    await().untilAsserted(() -> assertThat(delivered).containsExactly(4L));
    assertThat(subscription.isRunning()).isTrue();
    assertThat(subscription.consecutiveReadFailures()).isZero();
  }

  @Test
  void aHeadThatCannotBeRecordedYet_countsAsAFailedRead() {
    append(3);
    var subscription =
        polling(
            events,
            new FaultInjectingOffsetStore(offsets, FaultSchedule.none().failAlways("beginAt")),
            b -> b.startAt(StartPosition.HEAD));

    assertThatThrownBy(subscription::pollOnce).isInstanceOf(InjectedFaultException.class);
    assertThatThrownBy(subscription::pollOnce).isInstanceOf(InjectedFaultException.class);

    assertThat(subscription.consecutiveReadFailures()).isEqualTo(2);
    assertThat(delivered).isEmpty();
  }

  // ---- stores that cannot ----------------------------------------------------------------------

  @Test
  void head_onAnOffsetStoreThatForwardsOnlyTheMethodsOf100_stopsTheSubscription() {
    append(3);
    var health = new SubscriptionHealthContributor(events, offsets);
    var subscription =
        polling(
            events, only100(offsets), b -> b.startAt(StartPosition.HEAD).healthContributor(health));

    subscription.start();

    await().until(() -> subscription.state() == SubscriptionLifecycleState.STOPPED);
    assertThat(subscription.startRefusal())
        .get(throwable(SubscriptionStartRefusedException.class))
        .hasMessageContaining("cannot record a start")
        .hasMessageContaining("wraps another one has to forward beginAt()")
        .hasMessageContaining("Nothing was delivered");
    assertThat(subscription.awaitBegun(Duration.ofSeconds(20)).status())
        .isEqualTo(AwaitedStart.Status.ENDED);
    assertThat(health.overallStatus()).isEqualTo(SubscriptionHealth.Status.DOWN);
    assertThat(delivered).isEmpty();
  }

  @Test
  void head_onSuchAnOffsetStoreWithACheckpoint_goesOnFromIt_andWarns() {
    append(3);
    offsets.saveOffset(KEY, GlobalOffset.of(2));

    var subscription = polling(events, only100(offsets), b -> b.startAt(StartPosition.HEAD));
    subscription.pollOnce();

    assertThat(delivered).containsExactly(3L);
    assertThat(lines(Level.WARN)).singleElement().asString().contains("was not applied");
  }

  @Test
  void head_onAnEventStoreThatReportsNoHead_stopsTheSubscription() {
    append(3);
    var subscription = polling(withoutAHead(), offsets, b -> b.startAt(StartPosition.HEAD));

    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class)
        .hasMessageContaining("does not implement lastGlobalOffset()");

    assertThat(subscription.state()).isEqualTo(SubscriptionLifecycleState.STOPPED);
    assertThat(offsets.startOffset(KEY)).isEmpty();
  }

  @Test
  void theFirstEvent_onAnOffsetStoreThatRecordsNoStart_isDeliveredAsIn100() {
    append(3);

    polling(events, only100(offsets), b -> b.startAt(StartPosition.BEGINNING)).pollOnce();
    offsets.discard(KEY);
    polling(events, only100(offsets), b -> b).pollOnce();

    assertThat(delivered).containsExactly(1L, 2L, 3L, 1L, 2L, 3L);
    assertThat(lines(Level.WARN)).isEmpty();
  }

  // ---- nothing stated --------------------------------------------------------------------------

  @Test
  void withoutAPosition_theFirstEventIsRecordedAsTheStart_once() {
    var statements = FaultSchedule.none();
    var subscription = polling(events, new FaultInjectingOffsetStore(offsets, statements), b -> b);

    subscription.pollOnce();
    subscription.pollOnce();

    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.initial());
    assertThat(statements.calls("beginAt")).isEqualTo(1);
    assertThat(appender.list).isEmpty();
  }

  @Test
  void withoutAPosition_aSubscriptionWithACheckpoint_writesNothing() {
    append(3);
    offsets.saveOffset(KEY, GlobalOffset.of(3));
    var statements = FaultSchedule.none();

    polling(events, new FaultInjectingOffsetStore(offsets, statements), b -> b).pollOnce();

    assertThat(statements.calls("beginAt")).isZero();
    assertThat(statements.calls("startOffset")).isZero();
  }

  @Test
  void withoutAPosition_aStartThatCannotBeRecorded_holdsUpNoDelivery() {
    append(3);
    var refusing = FaultSchedule.none().failAlways("beginAt").failAlways("startOffset");
    var subscription = polling(events, new FaultInjectingOffsetStore(offsets, refusing), b -> b);

    assertThat(subscription.pollOnce()).isEqualTo(3);
    append(1);
    assertThat(subscription.pollOnce()).isEqualTo(1);

    assertThat(delivered).containsExactly(1L, 2L, 3L, 4L);
    assertThat(lines(Level.WARN)).singleElement().asString().contains("delivers all the same");
  }

  // ---- waiting ---------------------------------------------------------------------------------

  @Test
  void awaitBegun_tellsAStartNotYetRecordedFromASubscriptionThatRunsWithoutARecordedStart() {
    var notStarted = polling(events, offsets, b -> b.startAt(StartPosition.HEAD));
    assertThat(notStarted.awaitBegun(Duration.ZERO).status())
        .isEqualTo(AwaitedStart.Status.NOT_YET);
    assertThat(notStarted.awaitBegun(Duration.ofMillis(120)).status())
        .isEqualTo(AwaitedStart.Status.NOT_YET);

    append(1);
    offsets.saveOffset(KEY, GlobalOffset.of(1));
    var known = polling(events, offsets, b -> b);
    known.pollOnce();
    long begin = System.nanoTime();
    assertThat(known.awaitBegun(Duration.ofSeconds(60)).status())
        .isEqualTo(AwaitedStart.Status.RUNS_WITHOUT_RECORD);
    assertThat(Duration.ofNanos(System.nanoTime() - begin)).isLessThan(Duration.ofSeconds(30));
  }

  @Test
  void awaitBegun_takesATimeoutLongerThanAnyClock() throws Exception {
    var subscription = polling(events, offsets, b -> b.startAt(StartPosition.HEAD));
    var answer =
        java.util.concurrent.CompletableFuture.supplyAsync(
            () -> subscription.awaitBegun(Duration.ofSeconds(Long.MAX_VALUE)));
    subscription.pollOnce();

    assertThat(answer.get(30, java.util.concurrent.TimeUnit.SECONDS).status())
        .isEqualTo(AwaitedStart.Status.BEGUN);
  }

  @Test
  void awaitBegun_onAnInstanceThatDoesNotLead_answersForACheckpointWithoutARecordedStart() {
    offsets.saveOffset(KEY, GlobalOffset.of(1));
    var undecided = polling(events, offsets, b -> b);

    assertThat(undecided.awaitBegun(Duration.ofSeconds(60)).status())
        .isEqualTo(AwaitedStart.Status.RUNS_WITHOUT_RECORD);
  }

  @Test
  void awaitBegun_readsAgainWhenTheStoreDoesNotAnswer() {
    polling(events, offsets, b -> b).pollOnce();
    var once = FaultSchedule.none().failOnce("startOffset");
    var other = polling(events, new FaultInjectingOffsetStore(offsets, once), b -> b);

    assertThat(other.awaitBegun(Duration.ofSeconds(20)).offset()).contains(GlobalOffset.initial());
  }

  @Test
  void awaitBegun_onAnInterruptedThread_answersNotYet_andKeepsTheInterrupt() {
    var subscription = polling(events, offsets, b -> b);
    Thread.currentThread().interrupt();
    try {
      assertThat(subscription.awaitBegun(Duration.ofSeconds(60)).status())
          .isEqualTo(AwaitedStart.Status.NOT_YET);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  // ---- one stream ------------------------------------------------------------------------------

  @Test
  void streamSubscription_atTheHead_deliversOnlyLaterEventsOfItsStream() {
    append(3);
    var subscription = stream(events, offsets, b -> b.startAt(StartPosition.HEAD));

    subscription.start();
    assertThat(subscription.awaitBegun(Duration.ofSeconds(20)).offset())
        .contains(GlobalOffset.of(3));
    append(OTHER_STREAM, 1);
    append(1);

    await().untilAsserted(() -> assertThat(delivered).containsExactly(5L));
  }

  @Test
  void streamSubscription_withoutAPosition_beginsAtTheFirstEvent_andRecordsIt() {
    append(2);

    stream(events, offsets, b -> b).pollOnce();

    assertThat(delivered).containsExactly(1L, 2L);
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.initial());
  }

  @Test
  void streamSubscription_thatCannotRecordTheHead_stops() {
    append(2);
    var subscription = stream(events, only100(offsets), b -> b.startAt(StartPosition.HEAD));

    subscription.start();

    await().until(() -> !subscription.isRunning());
    assertThat(subscription.startRefusal())
        .get(throwable(SubscriptionStartRefusedException.class))
        .hasMessageContaining("cannot record a start");
    assertThat(subscription.awaitBegun(Duration.ofSeconds(20)).status())
        .isEqualTo(AwaitedStart.Status.ENDED);
    assertThat(delivered).isEmpty();
  }

  // ---- fixtures --------------------------------------------------------------------------------

  private PollingEventSubscription polling(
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
                    .listener(this::receive)
                    .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(10))))
            .build();
    opened.add(subscription);
    return subscription;
  }

  private StreamEventSubscription stream(
      EventStore eventStore,
      OffsetStore offsetStore,
      UnaryOperator<StreamEventSubscription.Builder> settings) {
    var subscription =
        settings
            .apply(
                StreamEventSubscription.builder()
                    .subscriptionName(NAME)
                    .streamId(STREAM)
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .listener(this::receive)
                    .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(10))))
            .build();
    opened.add(subscription);
    return subscription;
  }

  private void receive(List<EventEnvelope> page) {
    page.forEach(event -> delivered.add(event.globalOffset().value()));
  }

  private void append(int count) {
    append(STREAM, count);
  }

  private void append(StreamId stream, int count) {
    for (int i = 0; i < count; i++) {
      Version version = events.load(stream).version();
      events.append(
          stream, List.of(envelope(stream, version.value() + 1, new Happened(i))), version);
    }
  }

  private static EventEnvelope envelope(StreamId stream, long version, DomainEvent event) {
    return new EventEnvelope(
        GlobalOffset.of(1), // the store assigns the offset
        stream,
        new Version(version),
        new EventType("Happened"),
        event,
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            IdGenerator.generateCorrelationId(),
            null,
            null,
            Instant.now()));
  }

  /** The checkpoints with something that happens right before a start is recorded. */
  private OffsetStore beforeBeginAt(Runnable first) {
    return new FaultInjectingOffsetStore(offsets) {
      @Override
      public boolean beginAt(ProjectionName name, GlobalOffset start) {
        first.run();
        return super.beginAt(name, start);
      }
    };
  }

  /** A wrapper written against 1.0.0: it inherits the defaults of the later methods. */
  private static OffsetStore only100(OffsetStore delegate) {
    return new OffsetStore() {
      @Override
      public GlobalOffset getLastOffset(ProjectionName name) {
        return delegate.getLastOffset(name);
      }

      @Override
      public void saveOffset(ProjectionName name, GlobalOffset offset) {
        delegate.saveOffset(name, offset);
      }
    };
  }

  private EventStore withoutAHead() {
    return new FaultInjectingEventStore(events) {
      @Override
      public GlobalOffset lastGlobalOffset() {
        throw new UnsupportedOperationException("no head");
      }
    };
  }

  private List<String> lines(Level level) {
    return appender.list.stream()
        .filter(line -> line.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }
}
