package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.core.projection.ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.InMemoryProjectionRepository;

class MultiProjectionRunnerTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(TestEvent.class).build();

  private static final AggregateType TYPE = AggregateType.of("multi");

  private EventStore eventStore;
  private OffsetStore offsetStore;

  @BeforeEach
  void setUp() {
    eventStore = new InMemoryEventStore(TYPES);
    offsetStore = new InMemoryOffsetStore();
  }

  record TestEvent(String payload) implements DomainEvent {}

  private static EventMetadata metadata() {
    return new EventMetadata(
        IdGenerator.generateEventId(),
        IdGenerator.generateCommandId(),
        null,
        CorrelationId.of("corr"),
        null,
        null,
        Instant.now());
  }

  private static EventEnvelope envelope(StreamId streamId, long version, String payload) {
    return new EventEnvelope(
        GlobalOffset.of(1),
        streamId,
        new Version(version),
        new EventType("TestEvent"),
        new TestEvent(payload),
        metadata());
  }

  private static SubscriptionConfig fastConfig() {
    return new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(10));
  }

  @Test
  void start_launches_all_projections() throws Exception {
    StreamId s = StreamId.of(TYPE, AggregateId.of("multi-1"));
    eventStore.append(s, List.of(envelope(s, 1, "a")), Version.initial());

    var processed1 = new CopyOnWriteArrayList<EventEnvelope>();
    var processed2 = new CopyOnWriteArrayList<EventEnvelope>();

    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .register(
                ProjectionName.of("Proj1"),
                events -> processed1.addAll(events),
                AT_LEAST_ONCE_IDEMPOTENT)
            .register(
                ProjectionName.of("Proj2"),
                events -> processed2.addAll(events),
                AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
    while ((processed1.isEmpty() || processed2.isEmpty()) && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }

    runner.stop();

    assertFalse(processed1.isEmpty(), "Proj1 should have processed events");
    assertFalse(processed2.isEmpty(), "Proj2 should have processed events");
  }

  @Test
  void status_returns_state_per_projection() throws Exception {
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .register(ProjectionName.of("A"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .register(ProjectionName.of("B"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    Thread.sleep(100);

    var status = runner.status();
    assertEquals(2, status.size());
    assertNotNull(status.get(ProjectionName.of("A")));
    assertNotNull(status.get(ProjectionName.of("B")));

    runner.stop();
  }

  @Test
  void stop_shuts_down_gracefully() throws Exception {
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .register(ProjectionName.of("StopTest"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    Thread.sleep(50);
    runner.stop();

    var status = runner.status();
    var state = status.get(ProjectionName.of("StopTest")).state();
    assertTrue(state == ProjectionState.STOPPED || state == ProjectionState.ERROR);
  }

  @Test
  void builder_rejects_duplicate_names() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            MultiProjectionRunner.builder()
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .eventStore(eventStore)
                .offsetStore(offsetStore)
                .register(ProjectionName.of("Dup"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                .register(ProjectionName.of("Dup"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                .build());
  }

  /**
   * build() asks the processor about every registered name, so a name it cannot store read models
   * under (the JDBC repository: outside {@code [a-z_][a-z0-9_]{0,57}}) fails at startup instead of
   * on the projection's first batch. With valid names, the exact-name duplicate check above is also
   * the check that no two registrations share a read-model table.
   */
  @Test
  void builder_refusesANameTheProcessorCannotStore_atBuild() {
    var processor = new NameRuleProcessor();
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .atomicProcessor(processor)
                    .register(ProjectionName.of("orders"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                    .register(
                        ProjectionName.of("order-summary"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                    .build());
    assertTrue(ex.getMessage().contains("order-summary"), ex.getMessage());
    assertEquals(
        List.of(ProjectionName.of("orders"), ProjectionName.of("order-summary")),
        processor.checked);
    assertEquals(0, processor.commits.get());
  }

  @Test
  void builder_rejects_dlq_strategy_without_store() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            MultiProjectionRunner.builder()
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .eventStore(eventStore)
                .offsetStore(offsetStore)
                .register(
                    ProjectionName.of("DLQ"),
                    events -> {},
                    ProjectionErrorStrategy.DLQ,
                    AT_LEAST_ONCE_IDEMPOTENT)
                .build());
  }

  // A transactional()-claiming processor that hands null to the updater: a plain projection
  // declared
  // AT_LEAST_ONCE_IDEMPOTENT runs under it; a write-through projection declared TRANSACTIONAL_LOCAL
  // is accepted as declared (it exposes no write target). Every registration shares this runner's
  // single atomicProcessor, so build() checks each one against its own declared mode.
  private static AtomicBatchProcessor transactionalProcessor() {
    return new AtomicBatchProcessor() {
      @Override
      public boolean transactional() {
        return true;
      }

      @Override
      public void executeAtomically(
          ProjectionName pn,
          List<EventEnvelope> batch,
          GlobalOffset newOffset,
          long fencingEpoch,
          ProjectionUpdater updater,
          OffsetStore os) {
        updater.update(null);
        os.saveOffset(pn, newOffset);
      }
    };
  }

  /**
   * {@code build()} refuses a {@code TRANSACTIONAL_LOCAL} lambda under an in-memory transactional
   * repository; the same lambda declared {@code AT_LEAST_ONCE_IDEMPOTENT} builds.
   */
  @Test
  void build_refusesATransactionalLocalLambda_andBuildsTheSameLambdaAtLeastOnce() {
    Projection lambda = events -> {};
    var repository = new InMemoryProjectionRepository();
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .offsetStore(repository)
                    .atomicProcessor(repository)
                    .register(ProjectionName.of("non-write-through"), lambda, TRANSACTIONAL_LOCAL)
                    .build());
    assertTrue(ex.getMessage().contains("MultiProjectionRunner"), ex.getMessage());
    assertTrue(ex.getMessage().contains("'non-write-through'"), ex.getMessage());
    assertTrue(ex.getMessage().contains("TRANSACTIONAL_LOCAL"), ex.getMessage());
    assertTrue(
        ex.getMessage().contains("does not write through the handed repository"), ex.getMessage());

    try (var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .offsetStore(repository)
            .atomicProcessor(repository)
            .register(ProjectionName.of("non-write-through"), lambda, AT_LEAST_ONCE_IDEMPOTENT)
            .build()) {
      assertNotNull(runner);
    }
  }

  @Test
  void buildRefusesAMissingProcessor_namingBothWaysOut() {
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .register(ProjectionName.of("orders"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                    .build());
    assertEquals(
        "atomicProcessor is required: pass the JdbcProjectionRepository your TRANSACTIONAL_LOCAL"
            + " projections write to, or AtomicBatchProcessor.nonAtomicAtLeastOnce() for a runner of"
            + " AT_LEAST_ONCE_IDEMPOTENT projections. The runner-wide offsetStore and"
            + " atomicProcessor are a pair: set both, or neither and register every projection"
            + " with a CheckpointTarget.",
        ex.getMessage());
  }

  @Test
  void build_acceptsAPlainProjectionDeclaredAtLeastOnce_underATransactionalProcessor()
      throws Exception {
    StreamId s = StreamId.of(TYPE, AggregateId.of("at-least-once-stream"));
    eventStore.append(s, List.of(envelope(s, 1, "a")), Version.initial());

    var processed = new CopyOnWriteArrayList<EventEnvelope>();
    Projection nonWriteThrough = processed::addAll;

    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(
                new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(10)))
            .atomicProcessor(transactionalProcessor())
            .register(ProjectionName.of("at-least-once"), nonWriteThrough, AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
    while (processed.isEmpty() && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    runner.stop();
    assertEquals(1, processed.size());
  }

  /** Overrides the 2-arg overload and declares it through {@code writesThroughRepository()}. */
  private static final class WriteThroughProjection implements Projection {
    final CopyOnWriteArrayList<EventEnvelope> processed = new CopyOnWriteArrayList<>();

    @Override
    public void process(List<EventEnvelope> batch) {
      processed.addAll(batch);
    }

    @Override
    public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
      process(batch);
    }

    @Override
    public boolean writesThroughRepository() {
      return true;
    }
  }

  // The mode is PER REGISTRATION: a plain at-least-once lambda and a transactional write-through
  // projection share one runner, each checked against its own declaration.
  @Test
  void build_checksEachRegistrationAgainstItsOwnMode() throws Exception {
    // A single shared event stream: MultiProjectionRunner drives every registration over the SAME
    // global log, so both registrations below observe the one appended event — this test is about
    // per-registration modes, not event routing.
    StreamId s = StreamId.of(TYPE, AggregateId.of("per-reg-shared-stream"));
    eventStore.append(s, List.of(envelope(s, 1, "a")), Version.initial());

    var atLeastOnceProcessed = new CopyOnWriteArrayList<EventEnvelope>();
    Projection atLeastOnceLambda = atLeastOnceProcessed::addAll;
    var writeThrough = new WriteThroughProjection();

    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .atomicProcessor(transactionalProcessor())
            .register(
                ProjectionName.of("at-least-once"),
                atLeastOnceLambda,
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT)
            .register(ProjectionName.of("write-through"), writeThrough, TRANSACTIONAL_LOCAL)
            .build();

    runner.start();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
    while ((atLeastOnceProcessed.isEmpty() || writeThrough.processed.isEmpty())
        && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    runner.stop();

    assertEquals(1, atLeastOnceProcessed.size());
    assertEquals(1, writeThrough.processed.size());
  }

  // The flip side: a sibling's AT_LEAST_ONCE_IDEMPOTENT never loosens the check for a registration
  // that declares TRANSACTIONAL_LOCAL on the same runner.
  @Test
  void build_aSiblingsAtLeastOnceNeverLoosensATransactionalRegistrationsCheck() {
    Projection atLeastOnce = events -> {};
    Projection transactional = events -> {};
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .atomicProcessor(transactionalProcessor())
                    .register(
                        ProjectionName.of("at-least-once"),
                        atLeastOnce,
                        ProjectionErrorStrategy.HALT,
                        AT_LEAST_ONCE_IDEMPOTENT)
                    .register(
                        ProjectionName.of("transactional"), transactional, TRANSACTIONAL_LOCAL)
                    .build());
    assertTrue(ex.getMessage().contains("'transactional'"), ex.getMessage());
    assertFalse(ex.getMessage().contains("'at-least-once'"), ex.getMessage());
  }

  @Test
  void builder_rejects_empty_registrations() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            MultiProjectionRunner.builder()
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .eventStore(eventStore)
                .offsetStore(offsetStore)
                .build());
  }

  @Test
  void start_twice_throws() throws Exception {
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .register(ProjectionName.of("Once"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    try {
      assertThrows(IllegalStateException.class, runner::start);
      // Stop only once the run thread is LIVE: a stop that lands before run() wins its `running`
      // CAS is lost, and stop() then waits out the whole stop timeout.
      awaitLive(runner, "Once");
    } finally {
      runner.stop();
    }
  }

  private static void awaitLive(MultiProjectionRunner runner, String name) {
    org.awaitility.Awaitility.await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> runner.status().get(ProjectionName.of(name)).state() == ProjectionState.LIVE);
  }

  @Test
  void dlqStrategy_poison_deadLettersAndContinues_noErrorState() throws Exception {
    // Behavior: under DLQ a POISON batch is dead-lettered and the per-registration
    // runner CONTINUES (no ERROR state) — MultiProjectionRunner.status() reflects the non-error
    // state and the dead-letter store records the failed range for later replay.
    StreamId s = StreamId.of(TYPE, AggregateId.of("error-stream"));
    eventStore.append(s, List.of(envelope(s, 1, "fail")), Version.initial());

    Projection alwaysFail =
        events -> {
          throw new RuntimeException("boom"); // POISON
        };

    var dlqStore = new InMemoryProjectionDeadLetterStore();
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .deadLetterStore(dlqStore)
            .register(
                ProjectionName.of("FailProj"),
                alwaysFail,
                ProjectionErrorStrategy.DLQ,
                AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();

    // The poison range is dead-lettered; the runner never enters ERROR.
    org.awaitility.Awaitility.await()
        .atMost(java.time.Duration.ofSeconds(5))
        .until(() -> !dlqStore.read(ProjectionName.of("FailProj"), 10).isEmpty());

    assertEquals(1, dlqStore.read(ProjectionName.of("FailProj"), 10).size());
    assertNotEquals(
        ProjectionState.ERROR, runner.status().get(ProjectionName.of("FailProj")).state());

    runner.stop();
  }

  /** The gauge covers the whole store, so one count serves every projection of the runner. */
  @Test
  void the_projections_share_one_count_of_the_dead_letters() {
    var store = org.mockito.Mockito.mock(ProjectionDeadLetterStore.class);
    var first = ProjectionName.of("FirstOfTwo");
    var second = ProjectionName.of("SecondOfTwo");
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .deadLetterStore(store)
            .metrics(new RecordingStreamRuneMetrics())
            .register(first, events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .register(second, events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    try {
      org.awaitility.Awaitility.await()
          .atMost(Duration.ofSeconds(5))
          .until(
              () ->
                  runner.status().get(first).state() == ProjectionState.LIVE
                      && runner.status().get(second).state() == ProjectionState.LIVE);

      org.mockito.Mockito.verify(store, org.mockito.Mockito.times(1)).countPending();
    } finally {
      runner.stop();
    }
  }

  @Test
  void restart_after_clean_stop_works() throws Exception {
    StreamId s = StreamId.of(TYPE, AggregateId.of("restart-1"));
    eventStore.append(s, List.of(envelope(s, 1, "first")), Version.initial());

    var processed = new CopyOnWriteArrayList<EventEnvelope>();
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .register(
                ProjectionName.of("Restartable"),
                events -> processed.addAll(events),
                AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    awaitSize(processed, 1);
    runner.stop();

    // All threads exited within the timeout, so a restart is allowed and picks up new events.
    eventStore.append(s, List.of(envelope(s, 2, "second")), new Version(1));
    runner.start();
    try {
      awaitSize(processed, 2);
      assertTrue(
          processed.stream().anyMatch(e -> "second".equals(((TestEvent) e.event()).payload())),
          "restarted runner must process events appended after stop");
    } finally {
      runner.stop();
    }
  }

  @Test
  void stop_timeout_blocks_restart_while_projection_thread_is_stuck() throws Exception {
    StreamId s = StreamId.of(TYPE, AggregateId.of("stuck-1"));
    eventStore.append(s, List.of(envelope(s, 1, "a")), Version.initial());

    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    Projection stuck =
        events -> {
          entered.countDown();
          // Simulates a wedged projection: blocks and swallows interrupts until released.
          while (release.getCount() > 0) {
            try {
              release.await();
            } catch (InterruptedException _) {
              // keep blocking — deliberately interrupt-proof
            }
          }
        };

    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .stopTimeout(Duration.ofMillis(100))
            .register(ProjectionName.of("Stuck"), stuck, AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    try {
      assertTrue(entered.await(3, TimeUnit.SECONDS), "projection should start processing");

      runner.stop(); // times out: the thread is stuck inside the projection

      assertThrows(
          IllegalStateException.class,
          runner::start,
          "restart must be refused while the old projection thread is still alive");
    } finally {
      release.countDown();
      runner.stop(); // thread can now exit; this stop completes and releases the started flag
    }
  }

  @Test
  void builder_rejects_non_positive_stop_timeout() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            MultiProjectionRunner.builder()
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .eventStore(eventStore)
                .offsetStore(offsetStore)
                .stopTimeout(Duration.ZERO)
                .register(ProjectionName.of("T"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                .build());
  }

  @Test
  void a_stop_timeout_above_a_long_of_milliseconds_waits_for_the_projections() {
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .stopTimeout(Duration.ofSeconds(Long.MAX_VALUE))
            .register(ProjectionName.of("T"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    runner.start();
    runner.stop();
    // a stop that left a projection behind refuses the next start
    runner.start();
    runner.stop();
  }

  @Test
  void builder_rejects_sub_millisecond_stop_timeout() {
    // A positive sub-ms value passed the null/negative/zero validation, then
    // truncated to stopTimeoutMs == 0 — and Thread.join(0) waits FOREVER, so the tightest
    // configurable stop bound became an unbounded shutdown hang on a stuck projection thread.
    // Same sentinel-inversion class as the lock-timeout band fixed earlier.
    var refused =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .stopTimeout(Duration.ofNanos(500_000)) // 0.5ms -> toMillis() == 0
                    .register(ProjectionName.of("T"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                    .build());
    assertTrue(refused.getMessage().contains("Thread.join(0), which waits forever"));
  }

  private static void awaitSize(CopyOnWriteArrayList<EventEnvelope> list, int size)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
    while (list.size() < size && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
  }

  @Test
  void close_delegates_to_stop() throws Exception {
    var runner =
        MultiProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .subscriptionConfig(fastConfig())
            .register(ProjectionName.of("Closeable"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();

    runner.start();
    awaitLive(runner, "Closeable");
    runner.close(); // AutoCloseable

    // close() must do what stop() does: the projection is no longer running, and the started flag
    // is released so the runner can start again. A no-op close() fails both checks.
    var state = runner.status().get(ProjectionName.of("Closeable")).state();
    assertTrue(
        state == ProjectionState.STOPPED || state == ProjectionState.ERROR,
        "close() must stop the projection, got " + state);
    try {
      assertDoesNotThrow(runner::start, "close() must release the started flag like stop() does");
      // As in start_twice_throws: stop the restarted runner only once its run thread is LIVE.
      awaitLive(runner, "Closeable");
    } finally {
      runner.stop();
    }
  }

  // ── per-registration checkpoint targets ──────────────────────────────────────────────────────

  /** An offset store that remembers every projection name it was asked about. */
  private static final class RecordingOffsetStore implements OffsetStore {
    final InMemoryOffsetStore delegate = new InMemoryOffsetStore();
    final Set<ProjectionName> touched = ConcurrentHashMap.newKeySet();

    @Override
    public GlobalOffset getLastOffset(ProjectionName projectionName) {
      touched.add(projectionName);
      return delegate.getLastOffset(projectionName);
    }

    @Override
    public void saveOffset(ProjectionName projectionName, GlobalOffset offset) {
      touched.add(projectionName);
      delegate.saveOffset(projectionName, offset);
    }

    @Override
    public void reset(ProjectionName projectionName) {
      touched.add(projectionName);
      delegate.reset(projectionName);
    }
  }

  /** A leadership that issues real, non-zero fencing epochs — a multi-replica deployment. */
  private static final class EpochLeadership implements SubscriptionLeadership {
    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      return Optional.of(new Lease(5L));
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return Optional.of(new Lease(5L));
    }

    @Override
    public void resign(SubscriptionName consumerName) {}

    @Override
    public void close() {}
  }

  private static void awaitCheckpoint(OffsetStore store, ProjectionName name)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (store.getLastOffset(name).equals(GlobalOffset.initial())
        && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
  }

  @Test
  void registrationsCommitThroughTheirOwnTargets() throws Exception {
    StreamId s = StreamId.of(TYPE, AggregateId.of("routed-1"));
    eventStore.append(s, List.of(envelope(s, 1, "a")), Version.initial());
    var storeA = new InMemoryProjectionRepository();
    var storeB = new InMemoryProjectionRepository();
    // A target whose processor commits to whatever store it is handed: committing it with the
    // runner-wide store shows up in the recording store.
    var storeC = new InMemoryOffsetStore();
    var runnerWide = new RecordingOffsetStore();
    // A processor of its own as the runner-wide default: a routed commit through the wrong
    // processor lands here, since it ignores the store it is handed.
    var runnerWideProcessor = new InMemoryProjectionRepository();
    var orders = ProjectionName.of("orders");
    var search = ProjectionName.of("search");
    var audit = ProjectionName.of("audit");

    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .offsetStore(runnerWide)
            .atomicProcessor(runnerWideProcessor)
            .subscriptionConfig(fastConfig())
            .register(
                orders,
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("a", storeA, storeA))
            .register(
                search,
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("b", storeB, storeB))
            .register(
                audit,
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("c", storeC, AtomicBatchProcessor.nonAtomicAtLeastOnce()))
            .build();
    runner.start();
    try {
      awaitCheckpoint(storeA, orders);
      awaitCheckpoint(storeB, search);
      awaitCheckpoint(storeC, audit);
    } finally {
      runner.stop();
    }

    assertNotEquals(GlobalOffset.initial(), storeA.committedOffset(orders));
    assertNotEquals(GlobalOffset.initial(), storeB.committedOffset(search));
    assertNotEquals(GlobalOffset.initial(), storeC.getLastOffset(audit));
    assertEquals(GlobalOffset.initial(), storeA.committedOffset(search), "b's checkpoint in a");
    assertEquals(GlobalOffset.initial(), storeB.committedOffset(orders), "a's checkpoint in b");
    for (var name : List.of(orders, search, audit)) {
      assertEquals(
          GlobalOffset.initial(),
          runnerWideProcessor.committedOffset(name),
          name.value() + " committed through the runner-wide processor");
    }
    // No registration ever read or wrote the runner-wide default store.
    assertEquals(Set.of(), runnerWide.touched);
    // status() reads each registration's checkpoint from its own target.
    assertEquals(storeA.committedOffset(orders), runner.status().get(orders).lastOffset());
    assertEquals(storeB.committedOffset(search), runner.status().get(search).lastOffset());
    assertEquals(storeC.getLastOffset(audit), runner.status().get(audit).lastOffset());
  }

  @Test
  void registrationsStampTheirOwnTargetsUnderLeadership() throws Exception {
    StreamId s = StreamId.of(TYPE, AggregateId.of("led-1"));
    eventStore.append(s, List.of(envelope(s, 1, "a")), Version.initial());
    var storeA = new InMemoryProjectionRepository();
    var storeB = new InMemoryProjectionRepository();
    var runnerWideProcessor = new InMemoryProjectionRepository();
    var orders = ProjectionName.of("orders");
    var search = ProjectionName.of("search");

    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .offsetStore(runnerWideProcessor)
            .atomicProcessor(runnerWideProcessor)
            .leadership(new EpochLeadership())
            .subscriptionConfig(fastConfig())
            .register(
                orders,
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("a", storeA, storeA))
            .register(
                search,
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("b", storeB, storeB))
            .build();
    runner.start();
    try {
      awaitCheckpoint(storeA, orders);
      awaitCheckpoint(storeB, search);
    } finally {
      runner.stop();
    }

    // Each takeover epoch is stamped on the registration's own target, and nowhere else.
    assertEquals(5L, storeA.stampedEpoch(orders));
    assertEquals(5L, storeB.stampedEpoch(search));
    assertEquals(0L, storeA.stampedEpoch(search));
    assertEquals(0L, storeB.stampedEpoch(orders));
    assertEquals(0L, runnerWideProcessor.stampedEpoch(orders));
    assertEquals(0L, runnerWideProcessor.stampedEpoch(search));
  }

  @Test
  void resetHitsTheRoutedStoresCheckpoint() throws Exception {
    StreamId s = StreamId.of(TYPE, AggregateId.of("reset-1"));
    eventStore.append(s, List.of(envelope(s, 1, "a")), Version.initial());
    var store = new InMemoryProjectionRepository();
    var routed = ProjectionName.of("routed");
    var plain = ProjectionName.of("plain");
    // The runner-wide store holds a row under the routed name too: a reset that went to the
    // runner-wide default would rewind this row instead of the routed store's.
    offsetStore.saveOffset(routed, GlobalOffset.of(7));

    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .subscriptionConfig(fastConfig())
            .register(
                routed,
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("search", store, store))
            .register(plain, events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    runner.start();
    try {
      awaitCheckpoint(store, routed);
      awaitCheckpoint(offsetStore, plain);
      assertThrows(IllegalStateException.class, () -> runner.reset(routed), "reset while running");
    } finally {
      runner.stop();
    }
    GlobalOffset plainBefore = offsetStore.getLastOffset(plain);
    assertNotEquals(GlobalOffset.initial(), store.committedOffset(routed));

    runner.reset(routed);

    assertEquals(GlobalOffset.initial(), store.committedOffset(routed));
    assertEquals(GlobalOffset.of(7), offsetStore.getLastOffset(routed), "runner-wide row moved");
    assertEquals(plainBefore, offsetStore.getLastOffset(plain));

    // An unrouted registration resets the runner-wide default.
    runner.reset(plain);
    assertEquals(GlobalOffset.initial(), offsetStore.getLastOffset(plain));

    var ex =
        assertThrows(
            IllegalArgumentException.class, () -> runner.reset(ProjectionName.of("unknown")));
    assertTrue(ex.getMessage().contains("unknown"), ex.getMessage());
  }

  @Test
  void resetRefusesACheckpointThatDidNotRewind() {
    var stuck =
        new OffsetStore() {
          @Override
          public GlobalOffset getLastOffset(ProjectionName projectionName) {
            return GlobalOffset.of(3);
          }

          @Override
          public void saveOffset(ProjectionName projectionName, GlobalOffset offset) {}

          @Override
          public void reset(ProjectionName projectionName) {}
        };
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .register(
                ProjectionName.of("stuck"),
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget(
                    "stuck-store", stuck, AtomicBatchProcessor.nonAtomicAtLeastOnce()))
            .build();
    var ex =
        assertThrows(IllegalStateException.class, () -> runner.reset(ProjectionName.of("stuck")));
    assertTrue(ex.getMessage().contains("did not rewind"), ex.getMessage());
  }

  @Test
  void buildFailsWithoutAnyCheckpointSource() {
    var store = new InMemoryProjectionRepository();
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .register(
                        ProjectionName.of("routed"),
                        events -> {},
                        ProjectionErrorStrategy.HALT,
                        AT_LEAST_ONCE_IDEMPOTENT,
                        new CheckpointTarget("search", store, store))
                    .register(ProjectionName.of("orphan"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
                    .build());
    assertTrue(ex.getMessage().contains("'orphan'"), ex.getMessage());
    assertFalse(ex.getMessage().contains("'routed'"), ex.getMessage());

    // Every registration routed: no runner-wide pair is needed.
    assertDoesNotThrow(
        () ->
            MultiProjectionRunner.builder()
                .eventStore(eventStore)
                .register(
                    ProjectionName.of("routed"),
                    events -> {},
                    ProjectionErrorStrategy.HALT,
                    AT_LEAST_ONCE_IDEMPOTENT,
                    new CheckpointTarget("search", store, store))
                .build());

    // Half a runner-wide pair is refused even when every registration is routed: the default
    // pair is read and committed together, never one half of it.
    var half =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                    .register(
                        ProjectionName.of("routed"),
                        events -> {},
                        ProjectionErrorStrategy.HALT,
                        AT_LEAST_ONCE_IDEMPOTENT,
                        new CheckpointTarget("search", store, store))
                    .build());
    assertTrue(half.getMessage().startsWith("offsetStore is required"), half.getMessage());
    var otherHalf =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .register(
                        ProjectionName.of("routed"),
                        events -> {},
                        ProjectionErrorStrategy.HALT,
                        AT_LEAST_ONCE_IDEMPOTENT,
                        new CheckpointTarget("search", store, store))
                    .build());
    // Both halves offer the same way out: set both, or neither and route every registration.
    for (var message : List.of(half.getMessage(), otherHalf.getMessage())) {
      assertTrue(
          message.contains("neither and register every projection with a CheckpointTarget"),
          message);
    }
  }

  @Test
  void fencingCheckIsPerRegistration() {
    var fencing = new InMemoryProjectionRepository();
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    .leadership(new EpochLeadership())
                    .register(
                        ProjectionName.of("orders"),
                        events -> {},
                        ProjectionErrorStrategy.HALT,
                        AT_LEAST_ONCE_IDEMPOTENT,
                        new CheckpointTarget("postgres", fencing, fencing))
                    .register(
                        ProjectionName.of("audit"),
                        events -> {},
                        ProjectionErrorStrategy.HALT,
                        AT_LEAST_ONCE_IDEMPOTENT,
                        new CheckpointTarget(
                            "unfenced-store",
                            new InMemoryOffsetStore(),
                            AtomicBatchProcessor.nonAtomicAtLeastOnce()))
                    .build());
    assertTrue(ex.getMessage().contains("'audit'"), ex.getMessage());
    assertTrue(ex.getMessage().contains("'unfenced-store'"), ex.getMessage());
    assertFalse(ex.getMessage().contains("orders"), ex.getMessage());

    // The fencing registration alone builds under the same leadership.
    assertDoesNotThrow(
        () ->
            MultiProjectionRunner.builder()
                .eventStore(eventStore)
                .leadership(new EpochLeadership())
                .register(
                    ProjectionName.of("orders"),
                    events -> {},
                    ProjectionErrorStrategy.HALT,
                    AT_LEAST_ONCE_IDEMPOTENT,
                    new CheckpointTarget("postgres", fencing, fencing))
                .build());
  }

  @Test
  void deliveryCheckIsPerRegistration() {
    var transactional = new InMemoryProjectionRepository();
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(eventStore)
                    // The runner-wide default is transactional; the routed target is not.
                    .offsetStore(transactional)
                    .atomicProcessor(transactional)
                    .register(
                        ProjectionName.of("orders"),
                        new WriteThroughProjection(),
                        TRANSACTIONAL_LOCAL)
                    .register(
                        ProjectionName.of("audit"),
                        new WriteThroughProjection(),
                        ProjectionErrorStrategy.HALT,
                        TRANSACTIONAL_LOCAL,
                        new CheckpointTarget(
                            "at-least-once-store",
                            new InMemoryOffsetStore(),
                            AtomicBatchProcessor.nonAtomicAtLeastOnce()))
                    .build());
    assertTrue(ex.getMessage().contains("'audit'"), ex.getMessage());
    assertTrue(ex.getMessage().contains("'at-least-once-store'"), ex.getMessage());
    assertFalse(ex.getMessage().contains("orders"), ex.getMessage());
  }

  @Test
  void deliveryModeLineNamesTheCheckpointTarget() throws Exception {
    var log = (Logger) LoggerFactory.getLogger(ContinuousProjectionRunner.class);
    var appender = new ListAppender<ILoggingEvent>();
    var levelBefore = log.getLevel();
    log.setLevel(Level.INFO);
    appender.start();
    log.addAppender(appender);
    var store = new InMemoryProjectionRepository();
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .subscriptionConfig(fastConfig())
            .register(
                ProjectionName.of("routed"),
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("search", store, store))
            .register(ProjectionName.of("plain"), events -> {}, AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    try {
      runner.start();
      awaitLive(runner, "routed");
      awaitLive(runner, "plain");
    } finally {
      runner.stop();
      log.detachAppender(appender);
      log.setLevel(levelBefore);
    }
    var lines =
        appender.list.stream()
            .map(ILoggingEvent::getFormattedMessage)
            .filter(m -> m.contains("delivery mode"))
            .toList();
    assertTrue(
        lines.stream()
            .anyMatch(
                m ->
                    m.startsWith("Projection 'routed'")
                        && m.contains(
                            InMemoryProjectionRepository.class.getName()
                                + " (checkpoint target 'search')")),
        lines.toString());
    assertTrue(
        lines.stream()
            .anyMatch(
                m -> m.startsWith("Projection 'plain'") && m.contains("on nonAtomicAtLeastOnce —")),
        lines.toString());
  }

  /** An offset store whose reset() announces itself and then waits to be released. */
  private static final class BlockingResetStore implements OffsetStore {
    final InMemoryOffsetStore delegate = new InMemoryOffsetStore();
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);

    @Override
    public GlobalOffset getLastOffset(ProjectionName projectionName) {
      return delegate.getLastOffset(projectionName);
    }

    @Override
    public void saveOffset(ProjectionName projectionName, GlobalOffset offset) {
      delegate.saveOffset(projectionName, offset);
    }

    @Override
    public void reset(ProjectionName projectionName) {
      entered.countDown();
      try {
        release.await();
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
      }
      delegate.reset(projectionName);
    }
  }

  /** Waits until {@code thread} is parked on a monitor (here: the runner's reset claim). */
  private static Thread.State awaitBlocked(Thread thread) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (thread.getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    return thread.getState();
  }

  @Test
  void startWaitsForAResetInProgress() throws Exception {
    var store = new BlockingResetStore();
    var routed = ProjectionName.of("routed");
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(fastConfig())
            .register(
                routed,
                events -> {},
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget("search", store, AtomicBatchProcessor.nonAtomicAtLeastOnce()))
            .build();
    var resetError = new AtomicReference<Throwable>();
    var startError = new AtomicReference<Throwable>();
    Thread resetter =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    runner.reset(routed);
                  } catch (Throwable t) {
                    resetError.set(t);
                  }
                });
    try {
      assertTrue(store.entered.await(5, TimeUnit.SECONDS), "reset never reached the store");
      Thread starter =
          Thread.ofPlatform()
              .start(
                  () -> {
                    try {
                      runner.start();
                    } catch (Throwable t) {
                      startError.set(t);
                    }
                  });
      // start() waits on the reset's claim: nothing has started while the rewind is in flight.
      assertEquals(Thread.State.BLOCKED, awaitBlocked(starter));
      assertEquals(ProjectionState.PENDING, runner.status().get(routed).state());

      store.release.countDown();
      resetter.join(5_000);
      starter.join(5_000);
      assertNull(resetError.get(), () -> "reset failed: " + resetError.get());
      assertNull(startError.get(), () -> "start failed: " + startError.get());
      awaitLive(runner, "routed");
    } finally {
      store.release.countDown();
      runner.stop();
    }
  }
}
