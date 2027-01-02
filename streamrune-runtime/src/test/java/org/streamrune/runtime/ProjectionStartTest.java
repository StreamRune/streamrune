package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.core.projection.ProjectionDeliveryMode.EXTERNAL_EFFECT;
import static org.streamrune.core.projection.ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ProjectionRunner;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLeadership;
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
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.InMemoryProjectionRepository;
import org.streamrune.test.InjectedFaultException;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * Where a projection starts on each runner: at the first event or at the head, what is recorded and
 * in which store, and what an outage, a crash or a second instance around the decision leaves.
 */
@Timeout(30)
class ProjectionStartTest {

  record Happened(int number) implements DomainEvent {}

  private static final ProjectionName NAME = ProjectionName.of("order-mails");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("1"));
  private static final Duration PATIENCE = Duration.ofSeconds(10);
  private static final Duration SHORT = Duration.ofMillis(5);
  private static final Instant HISTORY = Instant.now().minus(Duration.ofDays(400));
  private static final ProjectionOptions HEAD =
      ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD);
  private static final ProjectionOptions BEGINNING =
      ProjectionOptions.DEFAULT.startAt(StartPosition.BEGINNING);
  private static final String EVERY_SECOND = "* * * * * *";
  private static final String ONCE_A_YEAR = "0 0 0 1 1 *";

  private final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build());
  private final InMemoryProjectionRepository offsets = new InMemoryProjectionRepository();
  private final List<Long> processed = new CopyOnWriteArrayList<>();
  private final Projection projection =
      writing(batch -> batch.forEach(event -> processed.add(event.globalOffset().value())));
  private final List<AutoCloseable> opened = new ArrayList<>();
  private final List<Logger> logs =
      List.of(
          (Logger) LoggerFactory.getLogger(SubscriptionStart.class),
          (Logger) LoggerFactory.getLogger(ConsumerCheckpoint.class),
          (Logger) LoggerFactory.getLogger(ContinuousProjectionRunner.class),
          (Logger) LoggerFactory.getLogger(MultiProjectionRunner.class),
          (Logger) LoggerFactory.getLogger(ScheduledProjectionRunner.class),
          (Logger) LoggerFactory.getLogger(PollingProjectionRunner.class),
          (Logger) LoggerFactory.getLogger(StreamRune.class));
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  @BeforeEach
  void captureTheLog() {
    appender.start();
    logs.forEach(log -> log.addAppender(appender));
  }

  @AfterEach
  void closeEverything() throws Exception {
    for (AutoCloseable runner : opened) {
      runner.close();
    }
    logs.forEach(log -> log.detachAppender(appender));
  }

  // ---- the head ------------------------------------------------------------------------------

  @Test
  void continuous_atTheHead_processesOnlyLaterEvents_andRestartsFromItsCheckpoint() {
    append(3);
    var first = continuous(offsets);
    var thread = runOn(first, EXTERNAL_EFFECT, null, HEAD);
    assertThat(first.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    append(2);
    awaitProcessed(4L, 5L);
    first.close();
    await().atMost(PATIENCE).until(() -> !thread.isAlive());
    append(1);

    runOn(continuous(offsets), EXTERNAL_EFFECT, null, HEAD);

    awaitProcessed(4L, 5L, 6L);
    assertThat(offsets.startOffset(NAME)).contains(GlobalOffset.of(3));
    assertThat(lines(Level.WARN)).isEmpty();
  }

  @Test
  void continuous_atTheHeadOfAnEmptyStore_processesWhatIsAppendedWhileItIsDown() {
    var first = continuous(offsets);
    runOn(first, EXTERNAL_EFFECT, null, HEAD);
    assertThat(first.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.initial());
    first.close();
    append(2);

    runOn(continuous(offsets), EXTERNAL_EFFECT, null, HEAD);

    awaitProcessed(1L, 2L);
  }

  @Test
  void multi_passesTheStartOfEachRegistration_andItsSizes() {
    append(3);
    var other = ProjectionName.of("orders");
    var fetches = new CopyOnWriteArrayList<Integer>();
    var watched =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            fetches.add(limit);
            return super.readGlobalStream(after, limit);
          }
        };
    var seenByOther = new CopyOnWriteArrayList<Long>();
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(watched)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .register(
                NAME,
                projection,
                ProjectionErrorStrategy.HALT,
                EXTERNAL_EFFECT,
                null,
                HEAD.batching(new ProjectionBatching(7, 77)))
            .register(
                other,
                batch -> batch.forEach(e -> seenByOther.add(e.globalOffset().value())),
                AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    opened.add(runner);
    assertThat(runner.awaitBegun(NAME, Duration.ZERO).status())
        .isEqualTo(AwaitedStart.Status.NOT_YET);

    runner.start();

    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    assertThat(runner.awaitBegun(other, PATIENCE).offset()).contains(GlobalOffset.initial());
    append(1);
    awaitProcessed(4L);
    await().atMost(PATIENCE).until(() -> seenByOther.size() == 4);
    assertThat(fetches).contains(77);
    var unknown = ProjectionName.of("unknown");
    assertThatThrownBy(() -> runner.awaitBegun(unknown, Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("unknown");
  }

  @Test
  void awaitBegun_takesATimeoutLongerThanAnyClock() {
    append(3);
    var runner = continuous(offsets);
    runOn(runner, EXTERNAL_EFFECT, null, HEAD);

    assertThat(runner.awaitBegun(NAME, Duration.ofSeconds(Long.MAX_VALUE)).offset())
        .contains(GlobalOffset.of(3));
  }

  @Test
  void scheduled_recordsAStatedStartWhenItStarts_notAtItsFirstFire() {
    append(3);
    var runner = scheduled(offsets, ONCE_A_YEAR, EXTERNAL_EFFECT, null, HEAD, null);
    assertThat(runner.awaitBegun(NAME, Duration.ZERO).status())
        .isEqualTo(AwaitedStart.Status.NOT_YET);

    runner.start();

    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    var unknown = ProjectionName.of("unknown");
    assertThatThrownBy(() -> runner.awaitBegun(unknown, Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void scheduled_atTheHead_processesOnlyLaterEvents() {
    append(3);
    var runner = scheduled(offsets, EVERY_SECOND, EXTERNAL_EFFECT, null, HEAD, null);

    runner.start();
    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    append(2);

    awaitProcessed(4L, 5L);
  }

  @Test
  void polling_atTheHead_recordsItInTheFirstCycle_andReportsAStartNotAppliedOnce() {
    append(3);
    var runner = polling(offsets);
    runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);
    append(2);
    runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);
    assertThat(processed).containsExactly(4L, 5L);

    var old = ProjectionName.of("old");
    offsets.saveOffset(old, GlobalOffset.of(4));
    runner.run(old, projection, EXTERNAL_EFFECT, null, HEAD);
    runner.run(old, projection, EXTERNAL_EFFECT, null, HEAD);

    assertThat(processed).containsExactly(4L, 5L, 5L);
    assertThat(lines(Level.WARN))
        .singleElement()
        .asString()
        .contains("'old' is configured with startAt(HEAD)", "was not applied");
  }

  @Test
  void aReadModelThatBeginsAtTheHead_isWarnedOfItsMissingEvents() {
    append(3);

    polling(offsets).run(NAME, projection, TRANSACTIONAL_LOCAL, readModels(), HEAD);

    assertThat(lines(Level.WARN))
        .singleElement()
        .asString()
        .contains("'order-mails' begins at the head", "after offset 3", "does not contain");
  }

  // ---- the store that holds the start -----------------------------------------------------------

  @Test
  void theStart_isRecordedInTheCheckpointsOfTheTarget_andNotInTheRunnersPair() {
    append(3);

    polling(offsets).run(NAME, projection, TRANSACTIONAL_LOCAL, readModels(), HEAD);
    append(1);
    polling(offsets).run(NAME, projection, TRANSACTIONAL_LOCAL, readModels(), HEAD);

    assertThat(models.startOffset(NAME)).contains(GlobalOffset.of(3));
    assertThat(models.getLastOffset(NAME)).isEqualTo(GlobalOffset.of(4));
    assertThat(offsets.startOffset(NAME)).isEmpty();
    assertThat(offsets.getLastOffset(NAME)).isEqualTo(GlobalOffset.initial());
    assertThat(processed).containsExactly(4L);
  }

  @Test
  void continuous_recordsTheStartInTheCheckpointsOfTheTarget() {
    append(3);
    var runner = continuous(offsets);

    runOn(runner, TRANSACTIONAL_LOCAL, readModels(), HEAD);

    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    assertThat(models.startOffset(NAME)).contains(GlobalOffset.of(3));
    assertThat(offsets.startOffset(NAME)).isEmpty();
  }

  // ---- outages and crashes ----------------------------------------------------------------------

  @Test
  void crash_afterTheHeadIsRead_beforeItIsStored_leavesNothing() {
    append(3);
    var runner =
        polling(new FaultInjectingOffsetStore(offsets, FaultSchedule.none().failOnce("beginAt")));

    assertThatThrownBy(() -> runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD))
        .isInstanceOf(InjectedFaultException.class);
    assertThat(offsets.startOffset(NAME)).isEmpty();
    append(1);
    polling(offsets).run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);

    assertThat(offsets.startOffset(NAME)).contains(GlobalOffset.of(4));
    assertThat(processed).isEmpty();
  }

  @Test
  void crash_afterTheStartIsStored_theNextRunGoesOnFromThatHead() {
    append(3);
    var runner =
        polling(new FaultInjectingOffsetStore(offsets, FaultSchedule.none().crashAfter("beginAt")));

    assertThatThrownBy(() -> runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD))
        .isInstanceOf(InjectedFaultException.class);
    append(1);
    polling(offsets).run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);

    assertThat(processed).containsExactly(4L);
  }

  @Test
  void crash_afterTheFirstBatch_beforeItsCheckpoint_repeatsThatBatch_andNoHistory() {
    append(3);
    polling(offsets).run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);
    append(2);
    var crashing =
        writing(
            batch -> {
              projection.process(batch, null);
              throw new InjectedFaultException("before the commit");
            });
    var runner = polling(offsets);
    assertThatThrownBy(() -> runner.run(NAME, crashing, EXTERNAL_EFFECT, null, HEAD))
        .hasStackTraceContaining("before the commit");
    assertThat(offsets.getLastOffset(NAME)).isEqualTo(GlobalOffset.of(3));
    processed.clear();

    polling(offsets).run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);

    assertThat(processed).containsExactly(4L, 5L);
  }

  @Test
  void continuous_whileTheStoreDoesNotAnswer_processesNothing_andTriesAgain() {
    append(3);
    var outage = FaultSchedule.none().failAt("beginAt", 1).failAt("beginAt", 2);
    var runner = continuous(new FaultInjectingOffsetStore(offsets, outage));

    runOn(runner, EXTERNAL_EFFECT, null, HEAD);

    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    append(1);
    awaitProcessed(4L);
    assertThat(lines(Level.ERROR)).hasSize(2).allMatch(l -> l.contains("could not decide where"));
  }

  @Test
  void scheduled_whileTheStoreDoesNotAnswer_processesNothing_countsTheFailures_andTriesAgain() {
    append(3);
    var outage = FaultSchedule.none().failAlways("beginAt");
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner =
        scheduled(
            new FaultInjectingOffsetStore(offsets, outage),
            EVERY_SECOND,
            EXTERNAL_EFFECT,
            null,
            HEAD,
            health);

    runner.start();
    await().atMost(PATIENCE).until(() -> health.health().getFirst().errorCount() > 1);
    assertThat(processed).isEmpty();
    outage.reset();

    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    append(1);
    awaitProcessed(4L);
    assertThat(health.health().getFirst().errorCount()).isZero();
  }

  // ---- several instances ------------------------------------------------------------------------

  @Test
  void continuous_aStandbyDecides_andTheLeaderAdoptsItsStart() {
    append(3);
    var standby = continuous(offsets, ScriptedSubscriptionLeadership.granting().deny(), null);
    runOn(standby, EXTERNAL_EFFECT, null, HEAD);
    assertThat(standby.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    append(2);

    var leader = continuous(offsets, ScriptedSubscriptionLeadership.granting(), null);
    runOn(leader, EXTERNAL_EFFECT, null, HEAD);

    awaitProcessed(4L, 5L);
    assertThat(offsets.startOffset(NAME)).contains(GlobalOffset.of(3));
  }

  @Test
  void scheduled_aStandbyDecides() {
    append(3);
    var runner =
        ScheduledProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .leadership(ScriptedSubscriptionLeadership.granting().deny())
            .register(
                NAME,
                projection,
                EVERY_SECOND,
                ProjectionErrorStrategy.HALT,
                EXTERNAL_EFFECT,
                null,
                HEAD)
            .build();
    opened.add(runner);

    runner.start();

    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
  }

  @Test
  void anUnstatedStart_thatAnotherInstanceRecordsMeanwhile_isAdopted() {
    append(3);
    var racing =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public boolean beginAt(ProjectionName name, GlobalOffset start) {
            offsets.beginAt(name, GlobalOffset.of(3));
            return super.beginAt(name, start);
          }
        };

    polling(racing).run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT);

    assertThat(processed).isEmpty();
  }

  // ---- no stated start --------------------------------------------------------------------------

  @Test
  void withoutAStatedStart_aProjectionWithoutExternalEffects_beginsAtTheFirstEvent() {
    append(3, HISTORY);

    polling(offsets).run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT);

    assertThat(processed).containsExactly(1L, 2L, 3L);
    assertThat(offsets.startOffset(NAME)).contains(GlobalOffset.initial());
    assertThat(lines(Level.WARN)).isEmpty();
  }

  @Test
  void withoutAStatedStart_aProjectionWithACheckpoint_costsNoFurtherStatement() {
    append(3, HISTORY);
    offsets.saveOffset(NAME, GlobalOffset.of(1));
    var statements = FaultSchedule.none();
    var reads = FaultSchedule.none();

    new PollingProjectionRunner(
            new FaultInjectingEventStore(events, reads),
            new FaultInjectingOffsetStore(offsets, statements),
            10,
            10,
            offsets)
        .run(NAME, projection, EXTERNAL_EFFECT);

    assertThat(processed).containsExactly(2L, 3L);
    assertThat(statements.calls("getLastOffset")).isEqualTo(2);
    assertThat(statements.calls()).isEqualTo(2);
    assertThat(reads.calls()).isEqualTo(2);
  }

  @Test
  void continuous_anExternalEffectWithoutAStart_onHistory_isRefused_andLoggedOnce() {
    append(3, HISTORY);
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner = continuous(offsets, SubscriptionLeadership.NOOP, health);

    assertThat(failureOf(runner))
        .isInstanceOf(SubscriptionStartRefusedException.class)
        .hasMessageContaining("External-effect projection 'order-mails'")
        .hasMessageContaining("events up to offset 3")
        .hasMessageContaining("at its registration")
        .hasMessageContaining("startAt(StartPosition.HEAD)")
        .hasMessageContaining("startAt(StartPosition.BEGINNING)");

    assertRefused(health);
    assertThat(runner.state()).isEqualTo(ProjectionState.ERROR);
    assertThat(runner.lastError()).contains("External-effect projection 'order-mails'");
    assertThat(runner.awaitBegun(NAME, PATIENCE).status()).isEqualTo(AwaitedStart.Status.ENDED);
  }

  @Test
  void multi_anExternalEffectWithoutAStart_onHistory_isRefused_andLoggedOnce() {
    append(3, HISTORY);
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .healthContributor(health)
            .register(NAME, projection, EXTERNAL_EFFECT)
            .build();
    opened.add(runner);

    runner.start();

    await().atMost(PATIENCE).until(() -> isDown(health));
    assertThat(runner.awaitBegun(NAME, PATIENCE).status()).isEqualTo(AwaitedStart.Status.ENDED);
    assertRefused(health);
  }

  @Test
  void scheduled_anExternalEffectWithoutAStart_onHistory_isRefused_andLoggedOnce() {
    append(3, HISTORY);
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner = scheduled(offsets, EVERY_SECOND, EXTERNAL_EFFECT, null, null, health);

    runner.start();

    await().atMost(PATIENCE).until(() -> isDown(health));
    assertThat(runner.awaitBegun(NAME, PATIENCE).status()).isEqualTo(AwaitedStart.Status.ENDED);
    assertRefused(health);
  }

  @Test
  void scheduled_aHeadThatCannotBeRecorded_isRefused() {
    append(3);
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner = scheduled(only100(), ONCE_A_YEAR, EXTERNAL_EFFECT, null, HEAD, health);

    runner.start();

    await().atMost(PATIENCE).until(() -> isDown(health));
    assertRefused(health);
  }

  @Test
  void theStartupCheck_namesEveryProjectionThatWouldBeRefused_andWritesNothing() {
    append(3, HISTORY);
    var other = ProjectionName.of("invoices");
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .register(NAME, projection, EXTERNAL_EFFECT)
            .register(other, projection, EXTERNAL_EFFECT)
            .register(ProjectionName.of("read-model"), projection, TRANSACTIONAL_LOCAL)
            .build();

    assertThatThrownBy(runner::requireStatedStarts)
        .isInstanceOf(SubscriptionStartRefusedException.class)
        .hasMessageContainingAll(
            "'order-mails'",
            "@ProjectionConfig",
            "streamrune.projections.order-mails.start-at",
            "streamrune.projections.invoices.start-at")
        .message()
        .doesNotContain("read-model");

    assertThat(offsets.startOffset(NAME)).isEmpty();
    offsets.beginAt(other, GlobalOffset.initial());
    offsets.saveOffset(NAME, GlobalOffset.of(1));
    runner.requireStatedStarts();
  }

  @Test
  void theStartupCheck_ofTheScheduledRunner_readsTheCheckpointsOfTheTarget() {
    append(3, HISTORY);
    offsets.saveOffset(NAME, GlobalOffset.of(1));
    var unstated = scheduled(offsets, ONCE_A_YEAR, EXTERNAL_EFFECT, readModels(), null, null);
    assertThatThrownBy(unstated::requireStatedStarts)
        .isInstanceOf(SubscriptionStartRefusedException.class);

    scheduled(offsets, ONCE_A_YEAR, EXTERNAL_EFFECT, readModels(), HEAD, null)
        .requireStatedStarts();
    models.saveOffset(NAME, GlobalOffset.of(1));
    unstated.requireStatedStarts();
  }

  @Test
  void theStartupCheck_passesOnTheApplicationsOwnEvents() {
    append(3);

    scheduled(offsets, ONCE_A_YEAR, EXTERNAL_EFFECT, null, null, null).requireStatedStarts();
  }

  @Test
  void theStartupCheck_letsTheApplicationStart_whenTheStoreFails_andTheRunnerThenRefuses() {
    append(3, HISTORY);
    var failing = new AtomicBoolean(true);
    var store =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            if (failing.get()) {
              throw new InjectedFaultException("the database is away");
            }
            return super.readGlobalStream(after, limit);
          }
        };
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(store)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .healthContributor(health)
            .register(NAME, projection, EXTERNAL_EFFECT)
            .build();
    opened.add(runner);

    assertTimeout(Duration.ofSeconds(4), runner::requireStatedStarts, "a failure is an answer");
    failing.set(false);
    runner.start();

    await().atMost(PATIENCE).until(() -> isDown(health));
    assertRefused(health);
    assertThat(lines(Level.ERROR))
        .singleElement()
        .asString()
        .contains("streamrune.projections.order-mails.start-at");
  }

  @Test
  void theStartupCheck_ofStoresThatFail_logsOneLineWithoutATrace_andEachProjectionAtDebug() {
    var store =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            throw new InjectedFaultException("the database is away");
          }
        };
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(store)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .register(NAME, projection, EXTERNAL_EFFECT)
            .register(ProjectionName.of("invoices"), projection, EXTERNAL_EFFECT)
            .build();
    var log = (Logger) LoggerFactory.getLogger(SubscriptionStart.class);
    Level level = log.getLevel();
    log.setLevel(Level.DEBUG);
    try {
      runner.requireStatedStarts();
    } finally {
      log.setLevel(level);
    }

    assertThat(lines(Level.INFO))
        .singleElement()
        .asString()
        .contains("whether 2 of 2 external-effect projections may start");
    assertThat(lines(Level.DEBUG))
        .hasSize(2)
        .anyMatch(line -> line.contains("'order-mails'"))
        .anyMatch(line -> line.contains("'invoices'"));
    assertThat(appender.list)
        .filteredOn(line -> line.getLevel() != Level.DEBUG)
        .allMatch(line -> line.getThrowableProxy() == null);
  }

  @Test
  void theStartupCheck_waitsNoLongerThanItsTimeout() {
    append(3, HISTORY);
    var never = new CountDownLatch(1);
    var store =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            try {
              never.await();
            } catch (InterruptedException e) {
              throw new IllegalStateException(e);
            }
            return super.readGlobalStream(after, limit);
          }
        };
    var start =
        SubscriptionStart.ofProjection(NAME, null, EXTERNAL_EFFECT, store, offsets, Instant.now());
    try {
      assertThatCode(() -> SubscriptionStart.requireStated(List.of(start), Duration.ofMillis(50)))
          .doesNotThrowAnyException();
    } finally {
      never.countDown();
    }
  }

  @Test
  void polling_anExternalEffectWithoutAStart_onHistory_isRefused() {
    append(3, HISTORY);
    var runner = polling(offsets);

    assertThatThrownBy(() -> runner.run(NAME, projection, EXTERNAL_EFFECT))
        .isInstanceOf(SubscriptionStartRefusedException.class);

    assertThat(processed).isEmpty();
    assertThat(offsets.startOffset(NAME)).isEmpty();
    assertThat(lines(Level.ERROR)).as("the caller has the refusal").isEmpty();
  }

  @Test
  void anExternalEffectWithoutAStart_onTheApplicationsOwnEvents_processesThem_andWarns() {
    append(3);

    polling(offsets).run(NAME, projection, EXTERNAL_EFFECT);

    assertThat(processed).containsExactly(1L, 2L, 3L);
    assertThat(lines(Level.WARN))
        .singleElement()
        .asString()
        .contains(
            "External-effect projection 'order-mails' states no start", "at its registration");
  }

  @Test
  void anExternalEffect_statedAtTheBeginning_processesHistory() {
    append(3, HISTORY);

    polling(offsets).run(NAME, projection, EXTERNAL_EFFECT, null, BEGINNING);

    assertThat(processed).containsExactly(1L, 2L, 3L);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anOldestEventThatCannotBeRead_stopsTheContinuousRunner_afterItsBoundedRetries(
      boolean checked) {
    var reads = new AtomicInteger();
    append(3, HISTORY);
    var runner =
        ContinuousProjectionRunner.builder()
            .eventStore(unreadable(checked, reads))
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .readRetryBackoff(SHORT, SHORT)
            .maxReadPoisonRetries(3)
            .build();
    opened.add(runner);

    assertThat(failureOf(runner))
        .isNotNull()
        .isNotInstanceOf(SubscriptionStartRefusedException.class)
        .hasMessageContaining("poison");
    assertThat(reads).hasValue(3);
    assertThat(offsets.startOffset(NAME)).isEmpty();
  }

  /** The store throws what an unreadable event throws too, more often than the bound of those. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aStartThatCannotBeLookedUp_isAnOutage_andNoUnreadableEvent(boolean ofThePosition) {
    append(3);
    var failures = new AtomicInteger();
    var flaky =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public Optional<GlobalOffset> startOffset(ProjectionName name) {
            if (!ofThePosition && failures.incrementAndGet() <= 6) {
              throw new UncheckedIOException(new IOException("checkpoint store away"));
            }
            return super.startOffset(name);
          }

          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            if (ofThePosition && failures.incrementAndGet() <= 6) {
              throw new UncheckedIOException(new IOException("checkpoint store away"));
            }
            return super.getLastOffset(name);
          }
        };
    var runner =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(flaky)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .readRetryBackoff(SHORT, SHORT)
            .maxReadPoisonRetries(3)
            .build();
    opened.add(runner);

    runOn(runner, EXTERNAL_EFFECT, null, ProjectionOptions.DEFAULT);

    await().atMost(PATIENCE).until(() -> processed.size() == 3);
    assertThat(runner.lastError()).isNull();
    assertThat(failures).hasValueGreaterThan(6);
  }

  /** One adapter under both stores can throw one and the same exception for both. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theExceptionOfAnUnreadableEvent_thrownByTheCheckpointsNext_isAnOutage(
      boolean ofThePosition) {
    append(3);
    var away = new UncheckedIOException(new IOException("database away"));
    var reads = new AtomicInteger();
    var looks = new AtomicInteger();
    var flakyEvents =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            if (reads.incrementAndGet() == 1) {
              throw away;
            }
            return super.readGlobalStream(after, limit);
          }
        };
    var flaky =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            if (ofThePosition && reads.get() == 1 && looks.incrementAndGet() <= 5) {
              throw away;
            }
            return super.getLastOffset(name);
          }

          @Override
          public Optional<GlobalOffset> startOffset(ProjectionName name) {
            if (!ofThePosition && reads.get() == 1 && looks.incrementAndGet() <= 5) {
              throw away;
            }
            return super.startOffset(name);
          }
        };
    var runner =
        ContinuousProjectionRunner.builder()
            .eventStore(flakyEvents)
            .offsetStore(flaky)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .readRetryBackoff(SHORT, SHORT)
            .maxReadPoisonRetries(3)
            .build();
    opened.add(runner);

    runOn(runner, EXTERNAL_EFFECT, null, ProjectionOptions.DEFAULT);

    await().atMost(PATIENCE).until(() -> processed.size() == 3);
    assertThat(runner.lastError()).isNull();
    assertThat(looks).hasValueGreaterThan(5);
  }

  /** The list of an event store of the application's own fails once, wherever it is asked. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aPageWhoseListThrowsOnce_isReadAgain(boolean checked) {
    Exception failure = checked ? new IOException("list") : new IllegalStateException("list");
    append(3);
    var failed = new AtomicBoolean();
    var flaky =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            List<EventEnvelope> page = super.readGlobalStream(after, limit);
            return page.isEmpty() || !failed.compareAndSet(false, true)
                ? page
                : new AbstractList<>() {
                  @Override
                  public int size() {
                    return page.size();
                  }

                  @Override
                  public EventEnvelope get(int index) {
                    throw ProjectionStartTest.<RuntimeException>unchecked(failure);
                  }

                  @Override
                  public List<EventEnvelope> subList(int from, int to) {
                    throw ProjectionStartTest.<RuntimeException>unchecked(failure);
                  }
                };
          }
        };
    var runner =
        ContinuousProjectionRunner.builder()
            .eventStore(flaky)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .readRetryBackoff(SHORT, SHORT)
            .build();
    opened.add(runner);

    runOn(runner, AT_LEAST_ONCE_IDEMPOTENT, null, ProjectionOptions.DEFAULT);

    await().atMost(PATIENCE).until(() -> processed.size() == 3);
    assertThat(failed).isTrue();
    assertThat(runner.lastError()).isNull();
  }

  /**
   * The store waits, and lets the exception of an interrupt out as it is, with the flag cleared.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anInterruptedRead_endsTheRun_andIsNotTriedAgain(boolean byAStop) throws Exception {
    var reads = new AtomicInteger();
    var reading = new CountDownLatch(1);
    var waiting =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            reads.incrementAndGet();
            reading.countDown();
            try {
              new CountDownLatch(1).await();
            } catch (InterruptedException e) {
              throw ProjectionStartTest.<RuntimeException>unchecked(e);
            }
            throw new AssertionError("nobody opens it");
          }
        };
    var runner =
        ContinuousProjectionRunner.builder()
            .eventStore(waiting)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .readRetryBackoff(SHORT, SHORT)
            .build();
    opened.add(runner);
    Thread run =
        Thread.ofVirtual().start(() -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
    assertThat(reading.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();

    if (byAStop) {
      runner.close();
    } else {
      run.interrupt();
    }

    assertThat(run.join(PATIENCE)).isTrue();
    assertThat(runner.state()).isEqualTo(ProjectionState.STOPPED);
    assertThat(reads).hasValue(1);
  }

  /** Where the run looks at its lease when the interrupt comes. */
  enum Look {
    BEFORE_A_PAGE(1),
    BEFORE_A_BATCH(2),
    /** The page was empty: the live phase is next. */
    BEFORE_THE_LIVE_PHASE(2),
    /** A read has failed: the same read is next. */
    WHILE_IT_WAITS(2);

    private final int number;

    Look(int number) {
      this.number = number;
    }
  }

  @ParameterizedTest
  @EnumSource
  @SuppressWarnings("deprecation") // the factory tells whether the live phase has begun
  void anInterruptedLookAtTheLease_endsTheRun_andIsNotTriedAgain(Look look) throws Exception {
    if (look != Look.BEFORE_THE_LIVE_PHASE) {
      append(3);
    }
    var leadership = new WaitingLeadership();
    leadership.waitAtLook(look.number);
    var fails = new AtomicBoolean(look == Look.WHILE_IT_WAITS);
    var flaky =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            if (fails.getAndSet(false)) {
              throw new UncheckedIOException(new IOException("event store away"));
            }
            return super.readGlobalStream(after, limit);
          }
        };
    var live = new AtomicInteger();
    ContinuousProjectionRunner runner =
        led(leadership, flaky)
            .subscriptionFactory(
                (name, listener, bound, checkpoints) -> {
                  live.incrementAndGet();
                  throw new IllegalStateException("the live phase has begun");
                })
            .build();
    opened.add(runner);
    Thread run =
        Thread.ofVirtual().start(() -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
    assertThat(leadership.waiting.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();

    run.interrupt();

    assertThat(run.join(PATIENCE)).isTrue();
    assertThat(runner.state()).isEqualTo(ProjectionState.STOPPED);
    assertThat(leadership.looks).hasValue(look.number);
    assertThat(processed).isEmpty();
    assertThat(live).hasValue(0);
  }

  /** Why the run looks at its lease once more after a batch that did not commit. */
  enum Uncommitted {
    OVERLAP(new ProjectionCommitFencedException(Guard.OVERLAP, "scripted")),
    MONOTONIC(new ProjectionCommitFencedException(Guard.MONOTONIC, "scripted")),
    HALT(new IllegalStateException("scripted")),
    SKIP(new IllegalStateException("scripted"));

    private final RuntimeException failure;

    Uncommitted(RuntimeException failure) {
      this.failure = failure;
    }

    private ProjectionErrorStrategy strategy() {
      return this == SKIP ? ProjectionErrorStrategy.SKIP : ProjectionErrorStrategy.HALT;
    }
  }

  @ParameterizedTest
  @EnumSource
  void anInterruptedLookAfterAFailedBatch_endsTheRun_withoutAnotherCall(Uncommitted why)
      throws Exception {
    append(1);
    var leadership = new WaitingLeadership();
    var checkpointReads = new AtomicInteger();
    var store =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            checkpointReads.incrementAndGet();
            return super.getLastOffset(name);
          }
        };
    var runner =
        led(leadership, events)
            .offsetStore(store)
            .atomicProcessor(
                new FencedProcessor(
                    () -> {
                      leadership.waitAtTheNextLook();
                      throw why.failure;
                    }))
            .errorStrategy(why.strategy())
            .errorRetry(1, SHORT)
            .build();
    opened.add(runner);
    Thread run =
        Thread.ofVirtual().start(() -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
    assertThat(leadership.waiting.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
    int looksBefore = leadership.looks.get();
    int readsBefore = checkpointReads.get();

    run.interrupt();

    assertThat(run.join(PATIENCE)).isTrue();
    assertThat(runner.state()).isEqualTo(ProjectionState.STOPPED);
    assertThat(leadership.looks).hasValue(looksBefore);
    assertThat(checkpointReads).hasValue(readsBefore);
    assertThat(leadership.resigns).hasValue(1);
  }

  @Test
  void anInterruptedLookAtAFire_endsTheScheduledRun_withoutAskingForTheLease() throws Exception {
    append(1);
    var leadership = new WaitingLeadership();
    var pages = new AtomicInteger();
    var processor = new FencedProcessor(() -> {});
    var counting =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            pages.incrementAndGet();
            return super.readGlobalStream(after, limit);
          }
        };
    var runner =
        ScheduledProjectionRunner.builder()
            .eventStore(counting)
            .offsetStore(offsets)
            .atomicProcessor(processor)
            .leadership(leadership)
            .register(NAME, projection, EVERY_SECOND, AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    opened.add(runner);
    runner.start();
    await()
        .atMost(PATIENCE)
        .until(
            () ->
                processed.size() == 1
                    && runner.status().get(NAME).state() == ScheduledProjectionState.SLEEPING);
    leadership.waitAtTheNextLook();
    assertThat(leadership.waiting.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
    int acquiresBefore = leadership.acquires.get();
    int stampsBefore = processor.stamps.get();
    int pagesBefore = pages.get();

    leadership.waiter.interrupt();

    await()
        .atMost(PATIENCE)
        .until(() -> runner.status().get(NAME).state() == ScheduledProjectionState.STOPPED);
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(leadership.resigns).hasValue(1));
    assertThat(stampsBefore).isPositive();
    assertThat(leadership.acquires).hasValue(acquiresBefore);
    assertThat(processor.stamps).hasValue(stampsBefore);
    assertThat(pages).hasValue(pagesBefore);
  }

  @Test
  void anInterruptedRound_stillReportsWhatItHasDone() throws Exception {
    append(2);
    var leadership = new WaitingLeadership();
    var runner =
        ScheduledProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .leadership(leadership)
            .fetchSize(1)
            .batchSize(1)
            .register(
                NAME,
                batch -> leadership.waitAtTheNextLook(),
                EVERY_SECOND,
                AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    opened.add(runner);
    runner.start();
    assertThat(leadership.waiting.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();

    leadership.waiter.interrupt();

    await()
        .atMost(PATIENCE)
        .until(() -> runner.status().get(NAME).state() == ScheduledProjectionState.STOPPED);
    assertThat(runner.status().get(NAME).batchesProcessedLastFire()).isEqualTo(1);
    assertThat(runner.status().get(NAME).lastFireAt()).isNotNull();
  }

  /** What a subscription that delivers on the thread of the run does with the listener's answer. */
  enum Reaction {
    GOES_ON,
    STOPS,
    LETS_IT_OUT
  }

  /** It must see no failure that is not meant for it. */
  @ParameterizedTest
  @EnumSource
  void anInterruptedLookInASynchronousDelivery_endsTheRun(Reaction reaction) throws Exception {
    var leadership = new WaitingLeadership();
    var delivery = new SynchronousSubscription(reaction, leadership::waitAtTheNextLook);

    interruptInside(delivery, leadership, offsets, ProjectionErrorStrategy.HALT);

    assertThat(processed).isEmpty();
  }

  @ParameterizedTest
  @EnumSource
  void anInterruptedLookAfterAFailedSynchronousBatch_endsTheRun_withoutAHalt(Uncommitted why)
      throws Exception {
    var leadership = new WaitingLeadership();
    var delivery = new SynchronousSubscription(Reaction.GOES_ON, () -> {});
    var failing =
        new FencedProcessor(
            () -> {
              leadership.waitAtTheNextLook();
              throw why.failure;
            });

    interruptInside(delivery, leadership, failing, why.strategy());
  }

  @SuppressWarnings("deprecation") // the subscription of an application
  private void interruptInside(
      SynchronousSubscription delivery,
      WaitingLeadership leadership,
      AtomicBatchProcessor processor,
      ProjectionErrorStrategy strategy)
      throws Exception {
    var checkpointReads = new AtomicInteger();
    var store =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            checkpointReads.incrementAndGet();
            return super.getLastOffset(name);
          }
        };
    var runner =
        led(leadership, events)
            .offsetStore(store)
            .atomicProcessor(processor)
            .errorStrategy(strategy)
            .errorRetry(1, SHORT)
            .subscriptionFactory((name, listener, bound, checkpoints) -> delivery.to(listener))
            .build();
    opened.add(runner);
    var escaped = new AtomicReference<Throwable>();
    Thread run =
        Thread.ofVirtual()
            .start(
                () ->
                    escaped.set(
                        catchThrowable(
                            () -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT))));
    assertThat(leadership.waiting.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
    int looksBefore = leadership.looks.get();
    int readsBefore = checkpointReads.get();

    run.interrupt();

    assertThat(run.join(PATIENCE)).isTrue();
    assertThat(delivery.told)
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("is stopping");
    assertThat(escaped.get()).isNull();
    assertThat(runner.state()).isEqualTo(ProjectionState.STOPPED);
    assertThat(leadership.looks).hasValue(looksBefore);
    assertThat(checkpointReads).hasValue(readsBefore);
    assertThat(offsets.getLastOffset(NAME)).isEqualTo(GlobalOffset.initial());
    assertThat(delivery.closes).hasValue(1);
    assertThat(leadership.resigns).hasValue(1);
  }

  /** Delivers one event inside its start. */
  private class SynchronousSubscription implements EventSubscription {
    final AtomicInteger closes = new AtomicInteger();
    volatile Throwable told;
    private final Reaction reaction;
    private final Runnable beforeTheDelivery;
    private EventListener listener;

    SynchronousSubscription(Reaction reaction, Runnable beforeTheDelivery) {
      this.reaction = reaction;
      this.beforeTheDelivery = beforeTheDelivery;
    }

    SynchronousSubscription to(EventListener listener) {
      this.listener = listener;
      return this;
    }

    @Override
    public void start() {
      append(1);
      List<EventEnvelope> page = events.readGlobalStream(GlobalOffset.initial(), 1);
      beforeTheDelivery.run();
      told = catchThrowable(() -> listener.onEvents(page));
      if (reaction == Reaction.LETS_IT_OUT) {
        throw (RuntimeException) told;
      }
    }

    @Override
    public boolean isRunning() {
      return reaction != Reaction.STOPS;
    }

    @Override
    public void close() {
      closes.incrementAndGet();
    }
  }

  /** The store completes a delivery of an earlier live phase while the run catches up again. */
  @Test
  @SuppressWarnings("deprecation") // the subscription of an application
  void anInterruptedLateBatchInsideTheLoop_isAnsweredWithAnException() throws Exception {
    var leadership = new WaitingLeadership();
    var kept = new AtomicReference<EventListener>();
    var told = new AtomicReference<Throwable>();
    var store =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            if (kept.get() != null && told.get() == null) {
              told.set(catchThrowable(() -> kept.get().onEvents(interruptedList())));
            }
            return super.readGlobalStream(after, limit);
          }
        };
    var runner =
        led(leadership, store)
            .subscriptionFactory(
                (name, listener, bound, checkpoints) -> {
                  kept.set(listener);
                  leadership.loseTheLeaseOnce();
                  return new SynchronousSubscription(Reaction.GOES_ON, () -> {}) {
                    @Override
                    public void start() {
                      // Delivers later.
                    }
                  };
                })
            .build();
    opened.add(runner);

    Thread run =
        Thread.ofVirtual().start(() -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));

    assertThat(run.join(PATIENCE)).isTrue();
    assertThat(told.get()).isInstanceOf(RuntimeException.class).hasMessageContaining("is stopping");
    assertThat(runner.state()).isEqualTo(ProjectionState.STOPPED);
    assertThat(offsets.getLastOffset(NAME)).isEqualTo(GlobalOffset.initial());
  }

  /** The checkpoint saved after the batch must not cover an event the projection has not seen. */
  @Test
  void aLivePageThatGrowsWhileItIsApplied_skipsNoEvent() {
    var page = new AtomicReference<List<EventEnvelope>>(List.of());
    var store =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            page.set(new CopyOnWriteArrayList<>(super.readGlobalStream(after, 1)));
            return page.get();
          }
        };
    var growing =
        new FencedProcessor(
            () -> {
              GlobalOffset end = page.get().getLast().globalOffset();
              append(1);
              page.get().addAll(events.readGlobalStream(end, 1));
            });
    // Each batch appends the next event; the fifth one ends the run.
    Projection five =
        batch -> {
          projection.process(batch);
          if (processed.size() == 5) {
            throw new IllegalStateException("enough");
          }
        };
    ContinuousProjectionRunner runner =
        led(new WaitingLeadership(), store)
            .atomicProcessor(growing)
            .errorStrategy(ProjectionErrorStrategy.HALT)
            .errorRetry(1, SHORT)
            .build();
    opened.add(runner);
    Thread.ofVirtual()
        .start(() -> catchThrowable(() -> runner.run(NAME, five, AT_LEAST_ONCE_IDEMPOTENT)));
    await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);

    append(1);

    await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.ERROR);
    assertThat(processed).containsExactly(1L, 2L, 3L, 4L, 5L);
  }

  @Test
  void anInterruptedPageOfALiveSubscription_isReadAgain() {
    var fails = new AtomicBoolean();
    var store =
        new FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            return fails.getAndSet(false)
                ? interruptedList()
                : super.readGlobalStream(after, limit);
          }
        };
    ContinuousProjectionRunner runner = led(new WaitingLeadership(), store).build();
    opened.add(runner);
    Thread.ofVirtual().start(() -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
    await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);

    fails.set(true);
    await().atMost(PATIENCE).until(() -> !fails.get());
    append(1);

    await().atMost(PATIENCE).until(() -> processed.size() == 1);
    assertThat(runner.state()).isEqualTo(ProjectionState.LIVE);
  }

  /** As a list in another language: the exception of an interrupt comes out undeclared. */
  private static List<EventEnvelope> interruptedList() {
    return new AbstractList<>() {
      @Override
      public int size() {
        return 1;
      }

      @Override
      public EventEnvelope get(int index) {
        throw ProjectionStartTest.<RuntimeException>unchecked(new InterruptedException());
      }
    };
  }

  /** The thread of a pool runs the projection, and afterwards delivers a batch to it. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @SuppressWarnings("deprecation") // the subscription of an application
  void anInterruptedBatchOnTheThreadOfAnEndedRun_isRefusedAsAnyLateOne(boolean atTheList)
      throws Exception {
    var leadership = new WaitingLeadership();
    var kept = new AtomicReference<EventListener>();
    var runner =
        led(leadership, events)
            .subscriptionFactory(
                (name, listener, bound, checkpoints) -> {
                  kept.set(listener);
                  return PollingEventSubscription.builder()
                      .subscriptionName(SubscriptionName.of(name.value()))
                      .eventStore(events)
                      .offsetStore(checkpoints)
                      .listener(listener)
                      .config(fast())
                      .build();
                })
            .build();
    opened.add(runner);
    try (var pool = Executors.newSingleThreadExecutor()) {
      var run = pool.submit(() -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
      await().atMost(PATIENCE).until(() -> kept.get() != null);
      runner.close();
      run.get(PATIENCE.toSeconds(), TimeUnit.SECONDS);
      append(1);
      List<EventEnvelope> page = events.readGlobalStream(GlobalOffset.initial(), 1);
      if (!atTheList) {
        leadership.waitAtTheNextLook();
      }

      var told =
          pool.submit(
              () ->
                  catchThrowable(() -> kept.get().onEvents(atTheList ? interruptedList() : page)));
      if (!atTheList) {
        assertThat(leadership.waiting.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
        leadership.waiter.interrupt();
      }

      assertThat(told.get(PATIENCE.toSeconds(), TimeUnit.SECONDS))
          .isInstanceOf(RuntimeException.class)
          .hasMessageContaining("is stopping");
    }
    assertThat(processed).isEmpty();
    assertThat(offsets.getLastOffset(NAME)).isEqualTo(GlobalOffset.initial());
  }

  /** The thread of the live subscription is none of the run: it tries the batch again. */
  @Test
  void anInterruptedLookBeforeALiveBatch_isTriedAgain() throws Exception {
    var leadership = new WaitingLeadership();
    ContinuousProjectionRunner runner = led(leadership, events).build();
    opened.add(runner);
    Thread run =
        Thread.ofVirtual().start(() -> runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
    await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);
    leadership.waitOffThread(run);
    append(1);
    assertThat(leadership.waiting.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();

    leadership.waiter.interrupt();

    await().atMost(PATIENCE).until(() -> processed.size() == 1);
    assertThat(runner.state()).isEqualTo(ProjectionState.LIVE);
  }

  private ContinuousProjectionRunner.Builder led(
      SubscriptionLeadership leadership, EventStore store) {
    return ContinuousProjectionRunner.builder()
        .eventStore(store)
        .offsetStore(offsets)
        .atomicProcessor(offsets)
        .leadership(leadership)
        .subscriptionConfig(fast())
        .readRetryBackoff(SHORT, SHORT);
  }

  /** Runs {@code beforeABatch} and commits to the test's own store. Counts the stamps. */
  private final class FencedProcessor implements AtomicBatchProcessor {
    final AtomicInteger stamps = new AtomicInteger();
    private final Runnable beforeABatch;

    FencedProcessor(Runnable beforeABatch) {
      this.beforeABatch = beforeABatch;
    }

    @Override
    public void executeAtomically(
        ProjectionName name,
        List<EventEnvelope> batch,
        GlobalOffset newOffset,
        long epoch,
        ProjectionUpdater updater,
        OffsetStore checkpoints) {
      beforeABatch.run();
      offsets.executeAtomically(name, batch, newOffset, epoch, updater, checkpoints);
    }

    @Override
    public boolean fencesCheckpoint() {
      return true;
    }

    @Override
    public void stampFencingEpoch(ProjectionName name, long epoch) {
      stamps.incrementAndGet();
      offsets.stampFencingEpoch(name, epoch);
    }
  }

  /** Always leads. One look waits until its thread is interrupted, and lets the exception out. */
  private static final class WaitingLeadership implements SubscriptionLeadership {
    final AtomicInteger looks = new AtomicInteger();
    final AtomicInteger acquires = new AtomicInteger();
    final AtomicInteger resigns = new AtomicInteger();
    final CountDownLatch waiting = new CountDownLatch(1);
    volatile Thread waiter;
    private volatile int waitingLook;
    private final AtomicBoolean lost = new AtomicBoolean();
    private volatile Thread other;

    void waitAtLook(int number) {
      waitingLook = number;
    }

    /** The next look finds no lease; it is handed out again at once. */
    void loseTheLeaseOnce() {
      lost.set(true);
    }

    void waitAtTheNextLook() {
      waitingLook = looks.get() + 1;
    }

    /** The next look of any thread but {@code run} waits. */
    void waitOffThread(Thread run) {
      other = run;
    }

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName name) {
      acquires.incrementAndGet();
      return Optional.of(new Lease(1));
    }

    @Override
    public Optional<Lease> current(SubscriptionName name) {
      boolean off = other != null && Thread.currentThread() != other && waiter == null;
      if (looks.incrementAndGet() == waitingLook || off) {
        waiter = Thread.currentThread();
        waiting.countDown();
        try {
          new CountDownLatch(1).await();
        } catch (InterruptedException e) {
          throw ProjectionStartTest.<RuntimeException>unchecked(e);
        }
      }
      return lost.getAndSet(false) ? Optional.empty() : Optional.of(new Lease(1));
    }

    @Override
    public void resign(SubscriptionName name) {
      resigns.incrementAndGet();
    }

    @Override
    public void close() {
      // Holds nothing.
    }
  }

  /** As Kotlin and Scala code throws a checked exception: undeclared. */
  @SuppressWarnings("unchecked")
  private static <E extends Exception> E unchecked(Exception failure) throws E {
    throw (E) failure;
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anOldestEventThatCannotBeRead_stopsTheScheduledRunner_afterItsBoundedRetries(
      boolean checked) {
    var reads = new AtomicInteger();
    append(3, HISTORY);
    var runner =
        ScheduledProjectionRunner.builder()
            .eventStore(unreadable(checked, reads))
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .drainRetryBackoff(SHORT, SHORT)
            .maxReadPoisonRetries(3)
            .register(NAME, projection, EVERY_SECOND, EXTERNAL_EFFECT)
            .build();
    opened.add(runner);

    runner.start();

    await()
        .atMost(PATIENCE)
        .until(() -> runner.status().get(NAME).state() == ScheduledProjectionState.ERROR);
    assertThat(runner.status().get(NAME).lastError()).contains("poison");
    assertThat(reads).hasValue(3);
    assertThat(offsets.startOffset(NAME)).isEmpty();
  }

  // ---- sizes ------------------------------------------------------------------------------------

  @Test
  void theSizesOfARun_winOverTheRunnersOwn() {
    append(5, HISTORY);
    var batches = new CopyOnWriteArrayList<Integer>();
    Projection counting = writing(batch -> batches.add(batch.size()));
    var small = ProjectionOptions.DEFAULT.batching(new ProjectionBatching(2, 4));

    polling(offsets).run(NAME, counting, AT_LEAST_ONCE_IDEMPOTENT, null, small);
    assertThat(batches).containsExactly(2, 2, 1);

    batches.clear();
    var other = ProjectionName.of("other");
    var runner = continuous(offsets);
    Thread.ofVirtual()
        .start(() -> runner.run(other, counting, AT_LEAST_ONCE_IDEMPOTENT, null, small));
    await().atMost(PATIENCE).until(() -> offsets.getLastOffset(other).value() == 5);
    assertThat(batches).containsExactly(2, 2, 1);
  }

  // ---- reset, replay, dead letters, health
  // --------------------------------------------------------

  @Test
  void reset_afterAStartAtTheHead_replaysFromTheFirstEvent_andWarns() {
    append(3);
    var runner = polling(offsets);
    runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);

    runner.reset(NAME);
    runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);

    assertThat(processed).containsExactly(1L, 2L, 3L);
    assertThat(offsets.startOffset(NAME)).contains(GlobalOffset.initial());
    assertThat(lines(Level.WARN))
        .singleElement()
        .asString()
        .contains("began at the head, after offset 3", "replays from the first event");
  }

  @Test
  void reset_afterAStartAtTheFirstEvent_warnsOfNothing() {
    append(3);
    var runner = polling(offsets);
    runner.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT);

    runner.reset(NAME);

    assertThat(lines(Level.WARN)).isEmpty();
  }

  @Test
  void discard_letsTheStatedHeadApplyAgain() {
    append(3);
    var runner = polling(offsets);
    runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);
    append(2);

    offsets.discard(NAME);
    runner.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD);

    assertThat(processed).isEmpty();
    assertThat(offsets.startOffset(NAME)).contains(GlobalOffset.of(5));
  }

  @Test
  void aDeadLetterAfterAStartAtTheHead_holdsNoEventBeforeIt_andItsReplayNeither() {
    append(3);
    var deadLetters = new InMemoryProjectionDeadLetterStore();
    var runner =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .errorStrategy(ProjectionErrorStrategy.DLQ)
            .deadLetterStore(deadLetters)
            .errorRetry(1, SHORT)
            .build();
    opened.add(runner);
    Projection failing =
        writing(
            _ -> {
              throw new IllegalArgumentException("rejected");
            });
    Thread.ofVirtual().start(() -> runner.run(NAME, failing, EXTERNAL_EFFECT, null, HEAD));
    assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
    append(1);
    await().atMost(PATIENCE).until(() -> deadLetters.countPending() == 1);
    runner.close();

    assertThat(deadLetters.readAll(10).getFirst().fromOffset()).isEqualTo(GlobalOffset.of(4));
    new ProjectionDeadLetterReplayer(events, deadLetters, offsets)
        .replay(NAME, projection, EXTERNAL_EFFECT, 10);

    assertThat(processed).containsExactly(4L);
    assertThat(deadLetters.countPending()).isZero();
  }

  @Test
  void health_afterAStartAtTheHead_reportsNoLagForTheEventsBeforeIt_andTheStart() {
    append(3);
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner = scheduled(offsets, ONCE_A_YEAR, EXTERNAL_EFFECT, null, HEAD, health);
    runner.start();
    runner.awaitBegun(NAME, PATIENCE);
    append(2);

    SubscriptionHealth entry = health.health().getFirst();

    assertThat(entry.startOffset()).isEqualTo(GlobalOffset.of(3));
    assertThat(entry.lag()).isEqualTo(2);
  }

  @Test
  void health_reportsTheStartFromTheCheckpointsOfTheTarget() {
    append(3);
    var health = new SubscriptionHealthContributor(events, offsets);
    var runner = scheduled(offsets, ONCE_A_YEAR, TRANSACTIONAL_LOCAL, readModels(), HEAD, health);

    runner.start();
    runner.awaitBegun(NAME, PATIENCE);

    assertThat(health.health().getFirst().startOffset()).isEqualTo(GlobalOffset.of(3));
  }

  @Test
  void health_beforeAStart_reportsNone_andTheShorterConstructorsToo() {
    append(3);
    var health = new SubscriptionHealthContributor(events, offsets);
    scheduled(offsets, ONCE_A_YEAR, AT_LEAST_ONCE_IDEMPOTENT, null, null, health).start();

    assertThat(health.health().getFirst().startOffset()).isNull();
    var shorter =
        new SubscriptionHealth(
            SubscriptionName.of("a"),
            SubscriptionLifecycleState.RUNNING,
            0,
            0,
            SubscriptionHealth.Status.UP,
            LeaseRole.LEADING,
            "store");
    assertThat(shorter.startOffset()).isNull();
    assertThat(shorter.store()).isEqualTo("store");
  }

  // ---- the facade and other runners
  // ---------------------------------------------------------------

  @Test
  void theFacade_passesTheOptionsOn() {
    append(3);
    var runner = continuous(offsets);
    try (var app =
        StreamRune.builder()
            .eventStore(events)
            .eventTypeRegistry(
                SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build())
            .projectionRunner(runner)
            .registerProjection(NAME, projection, EXTERNAL_EFFECT, null, HEAD)
            .build()) {
      app.startProjections();
      assertThat(runner.awaitBegun(NAME, PATIENCE).offset()).contains(GlobalOffset.of(3));
      append(1);
      awaitProcessed(4L);
    }
  }

  @Test
  void theFacade_logsARefusalOnce() {
    append(3, HISTORY);
    try (var app =
        StreamRune.builder()
            .eventStore(events)
            .eventTypeRegistry(
                SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build())
            .projectionRunner(continuous(offsets))
            .registerProjection(NAME, projection, EXTERNAL_EFFECT)
            .build()) {
      app.startProjections();
      await().atMost(PATIENCE).until(() -> !lines(Level.ERROR).isEmpty());
    }
    assertThat(lines(Level.ERROR)).hasSize(1);
  }

  @Test
  void aRunnerThatDoesNotKnowTheOptions_refusesThem_andRunsWithoutAny() {
    var ran = new AtomicReference<Optional<CheckpointTarget>>();
    var custom =
        new ProjectionRunner() {
          @Override
          public void run(ProjectionName name, Projection p, ProjectionDeliveryMode mode) {
            ran.set(Optional.empty());
          }

          @Override
          public void run(
              ProjectionName name,
              Projection p,
              ProjectionDeliveryMode mode,
              CheckpointTarget target) {
            ran.set(Optional.of(target));
          }

          @Override
          public void reset(ProjectionName name) {}
        };

    assertThatThrownBy(() -> custom.run(NAME, projection, EXTERNAL_EFFECT, null, HEAD))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("order-mails", "startAt=HEAD");
    assertThat(ran.get()).isNull();
    custom.run(NAME, projection, EXTERNAL_EFFECT, null, ProjectionOptions.DEFAULT);
    assertThat(ran.get()).isEmpty();
    CheckpointTarget target = readModels();
    custom.run(NAME, projection, EXTERNAL_EFFECT, target, null);
    assertThat(ran.get()).contains(target);
  }

  // ---- fixtures
  // -----------------------------------------------------------------------------------

  private final InMemoryProjectionRepository models = new InMemoryProjectionRepository();

  /** A projection that takes the repository of the checkpoint's transaction, as an effect must. */
  private static Projection writing(Consumer<List<EventEnvelope>> effect) {
    return new Projection() {
      @Override
      public void process(List<EventEnvelope> batch) {
        effect.accept(batch);
      }

      @Override
      public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
        effect.accept(batch);
      }

      @Override
      public boolean writesThroughRepository() {
        return true;
      }
    };
  }

  private CheckpointTarget readModels() {
    return new CheckpointTarget("reporting", models, models);
  }

  private ContinuousProjectionRunner continuous(OffsetStore store) {
    return continuous(store, SubscriptionLeadership.NOOP, null);
  }

  private ContinuousProjectionRunner continuous(
      OffsetStore store, SubscriptionLeadership leadership, SubscriptionHealthContributor health) {
    var builder =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(store)
            .atomicProcessor(offsets)
            .subscriptionConfig(fast())
            .leadership(leadership)
            .readRetryBackoff(SHORT, SHORT);
    if (health != null) {
      builder.healthContributor(health);
    }
    var runner = builder.build();
    opened.add(runner);
    return runner;
  }

  private Thread runOn(
      ContinuousProjectionRunner runner,
      ProjectionDeliveryMode mode,
      CheckpointTarget target,
      ProjectionOptions options) {
    return Thread.ofVirtual().start(() -> runner.run(NAME, projection, mode, target, options));
  }

  /** What ends an unstated external effect on the runner; null while the run goes on. */
  private Throwable failureOf(ContinuousProjectionRunner runner) {
    var failure = new CompletableFuture<Throwable>();
    Thread.ofVirtual()
        .start(
            () -> {
              try {
                runner.run(NAME, projection, EXTERNAL_EFFECT);
              } catch (RuntimeException e) {
                failure.complete(e);
              }
            });
    return failure.completeOnTimeout(null, PATIENCE.toMillis(), TimeUnit.MILLISECONDS).join();
  }

  private ScheduledProjectionRunner scheduled(
      OffsetStore store,
      String cron,
      ProjectionDeliveryMode mode,
      CheckpointTarget target,
      ProjectionOptions options,
      SubscriptionHealthContributor health) {
    var builder =
        ScheduledProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(store)
            .atomicProcessor(offsets)
            .drainRetryBackoff(SHORT, SHORT)
            .register(NAME, projection, cron, ProjectionErrorStrategy.HALT, mode, target, options);
    if (health != null) {
      builder.healthContributor(health);
    }
    var runner = builder.build();
    opened.add(runner);
    return runner;
  }

  private PollingProjectionRunner polling(OffsetStore store) {
    return new PollingProjectionRunner(events, store, 10, 10, offsets);
  }

  /** Each read fails the same way for good. */
  private FaultInjectingEventStore unreadable(boolean checked, AtomicInteger reads) {
    Exception failure =
        checked
            ? new IOException("corrupt event")
            : new UnknownEventTypeException("event type", "Removed", List.of("Happened"));
    return new FaultInjectingEventStore(events) {
      @Override
      public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
        reads.incrementAndGet();
        throw ProjectionStartTest.<RuntimeException>unchecked(failure);
      }
    };
  }

  private static SubscriptionConfig fast() {
    return new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(10));
  }

  /** A store written against 1.0.0: it inherits the defaults of the later methods. */
  private OffsetStore only100() {
    return new OffsetStore() {
      @Override
      public GlobalOffset getLastOffset(ProjectionName name) {
        return offsets.getLastOffset(name);
      }

      @Override
      public void saveOffset(ProjectionName name, GlobalOffset offset) {
        offsets.saveOffset(name, offset);
      }
    };
  }

  private void assertRefused(SubscriptionHealthContributor health) {
    assertThat(processed).isEmpty();
    assertThat(offsets.startOffset(NAME)).isEmpty();
    assertThat(isDown(health)).isTrue();
    assertThat(lines(Level.ERROR))
        .singleElement()
        .asString()
        .contains("The projection has stopped");
  }

  private static boolean isDown(SubscriptionHealthContributor health) {
    return SubscriptionHealthContributor.overallStatus(health.health())
        == SubscriptionHealth.Status.DOWN;
  }

  private void awaitProcessed(Long... expected) {
    await().atMost(PATIENCE).until(() -> processed.size() >= expected.length);
    assertThat(processed).containsExactly(expected);
  }

  private void append(int count) {
    append(count, Instant.now());
  }

  private void append(int count, Instant recordedAt) {
    for (int i = 0; i < count; i++) {
      Version version = events.load(STREAM).version();
      events.append(STREAM, List.of(envelope(version.value() + 1, i, recordedAt)), version);
    }
  }

  private static EventEnvelope envelope(long version, int number, Instant recordedAt) {
    return new EventEnvelope(
        GlobalOffset.of(1), // the store assigns the offset
        STREAM,
        new Version(version),
        new EventType("Happened"),
        new Happened(number),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            IdGenerator.generateCorrelationId(),
            null,
            null,
            recordedAt));
  }

  private List<String> lines(Level level) {
    return appender.list.stream()
        .filter(line -> line.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }
}
