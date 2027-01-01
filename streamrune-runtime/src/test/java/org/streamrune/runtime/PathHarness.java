package org.streamrune.runtime;

import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultInjectingProjectionDeadLetterStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.InMemoryProjectionRepository;
import org.streamrune.test.MutableClock;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * Runs one projection on one {@link Path} through the public runner of that path, over in-memory
 * stores, and records what the runner asks of them.
 *
 * <p>Set the harness up, script it, then {@link #startWith} a number of events. The events reach
 * the runner on the path under test: they are stored before the start, or, on {@link Path#LIVE},
 * appended once the runner is live and idle. Every wait of a failed try is short.
 *
 * <p>The threads of the runner are the ones recorded and failed. The thread that built the harness
 * is not: the test may ask for the state, the health or the checkpoint at any time. {@link
 * #awaitThat} polls on that thread.
 */
@SuppressWarnings("deprecation") // the polling runner is one of the paths
final class PathHarness implements AutoCloseable {

  /** What a runner asks of its collaborators. */
  enum Op {
    TRY_ACQUIRE,
    LEASE_CHECK,
    RESIGN,
    STAMP,
    RECORD_START,
    READ_CHECKPOINT,
    /** {@code offset}: read after; {@code size}: at most so many. */
    READ_PAGE,
    /** {@code offset}: the new checkpoint; {@code size}: the events of the batch. */
    COMMIT,
    /** A commit without events: the checkpoint moves past a batch that was given up. */
    ADVANCE,
    /** The projection is handed a batch. */
    HANDLE,
    SAVE_CHECKPOINT,
    SAVE_DEAD_LETTER
  }

  /**
   * One call of a runner, recorded before it is answered.
   *
   * @param state the state of the continuous runner then; empty for the other runners
   * @param nanos {@link System#nanoTime()} then
   */
  record Call(Op op, long offset, int size, long epoch, String state, String thread, long nanos) {}

  /** A batch handed to the projection; {@code number} counts from 1. */
  record Delivery(int number, List<Long> offsets, Thread thread) {}

  /** A commit asked of the processor; {@code number} counts from 1, advances included. */
  record Commit(int number, List<Long> offsets, long newOffset, long epoch) {
    /** Moves the checkpoint past a batch that was given up. */
    boolean isAdvance() {
      return offsets.isEmpty();
    }
  }

  /** How a run ended: what {@code run()} threw, or {@code null} when it returned. */
  record End(Throwable thrown) {}

  @FunctionalInterface
  interface CommitStep {
    /** Runs {@code store} to commit; throws before it, after it, or instead of it. */
    void commit(Commit commit, Runnable store);
  }

  @FunctionalInterface
  interface ReadStep {
    void beforeRead(long after, int atMost);
  }

  record TestEvent(int n) implements DomainEvent {}

  /** How often the projection applied an event; the committed read model. */
  record Applied(int times) {}

  static final Duration LIMIT = Duration.ofSeconds(30);

  private static final AtomicInteger NAMES = new AtomicInteger();
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("path"), AggregateId.of("stream"));
  // 20 ms before a minute and before a midnight: a fire is due at once.
  private static final Instant BEFORE_A_FIRE = Instant.parse("2026-01-01T23:59:59.980Z");
  private static final Instant AFTER_THE_FIRE = Instant.parse("2026-01-02T00:00:00Z");

  final Path path;
  final ProjectionName name;
  final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder().registerEvent(TestEvent.class).build());
  final InMemoryProjectionDeadLetterStore deadLetters = new InMemoryProjectionDeadLetterStore();
  final RecordingStreamRuneMetrics metrics = new RecordingStreamRuneMetrics();
  final MutableClock clock = MutableClock.startingAt(BEFORE_A_FIRE);

  /** Faults of the event store ({@code readGlobalStream}), on the runner's threads. */
  final FaultSchedule eventFaults = FaultSchedule.none();

  /** Faults of the checkpoints ({@code getLastOffset}, {@code saveOffset}, {@code beginAt}). */
  final FaultSchedule offsetFaults = FaultSchedule.none();

  /** Faults of the dead-letter store ({@code save}). */
  final FaultSchedule deadLetterFaults = FaultSchedule.none();

  /** The lease; used after {@link #leased()}. It hands out a higher epoch after each loss. */
  final ScriptedSubscriptionLeadership leadership = new RecordedLeadership();

  private final Thread test = Thread.currentThread();
  private final List<Call> calls = new CopyOnWriteArrayList<>();
  private final List<Delivery> deliveries = new CopyOnWriteArrayList<>();
  private final CapturedLog log = new CapturedLog("org.streamrune.runtime", Level.INFO);
  private final AtomicInteger commits = new AtomicInteger();
  private final AtomicInteger handled = new AtomicInteger();
  private final AtomicInteger prepared = new AtomicInteger();
  private final ManualAppendSignal signal = new ManualAppendSignal();
  private final InMemoryProjectionRepository readModel = new InMemoryProjectionRepository();
  private OffsetStore checkpoints = readModel;
  private AtomicBatchProcessor store = readModel;
  private ProjectionDeliveryMode mode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;
  private SubscriptionHealthContributor health;

  private ProjectionErrorStrategy strategy = ProjectionErrorStrategy.HALT;
  private ProjectionBatching sizes = new ProjectionBatching(10, 10);
  private ProjectionOptions options = ProjectionOptions.DEFAULT;
  private int bound = 3;
  private Duration backoff = Duration.ofMillis(1);
  private Duration pollingInterval = Duration.ofMillis(20);
  private AppendSignal ownSignal;
  private boolean leased;
  private boolean firesOnce;
  private Consumer<ContinuousProjectionRunner.Builder> continuousSettings = builder -> {};
  private Consumer<ScheduledProjectionRunner.Builder> scheduledSettings = builder -> {};

  private volatile Consumer<Delivery> batchStep = delivery -> {};
  private volatile Consumer<Delivery> writtenStep = delivery -> {};
  private volatile CommitStep commitStep = (commit, store) -> store.run();
  private volatile Consumer<Long> stampStep = epoch -> {};
  private volatile ReadStep readStep = (after, atMost) -> {};

  private volatile ContinuousProjectionRunner continuous;
  private ScheduledProjectionRunner scheduled;
  private volatile Thread run;
  private volatile Throwable thrown;
  private int appended;

  PathHarness(Path path) {
    this.path = path;
    this.name =
        ProjectionName.of(path.name().toLowerCase(Locale.ROOT) + "_" + NAMES.incrementAndGet());
  }

  // --- set up, before the start ---

  PathHarness strategy(ProjectionErrorStrategy strategy) {
    this.strategy = strategy;
    return this;
  }

  /** 10 and 10 unless set. */
  PathHarness sizes(int fetchSize, int batchSize) {
    this.sizes = new ProjectionBatching(batchSize, fetchSize);
    return this;
  }

  /** The failures in a row that halt, or that give a transient failure up; 3 unless set. */
  PathHarness bound(int failures) {
    this.bound = failures;
    return this;
  }

  /**
   * The unit of the waits after a failed batch, a failed read and a held row of the continuous
   * catch-up and the scheduled runner; 1 ms unless set. A live runner waits from {@link
   * #pollingInterval} up, and the polling runner from its own 100 ms.
   */
  PathHarness backoff(Duration unit) {
    this.backoff = unit;
    return this;
  }

  /** The interval of the live polls and of a continuous standby; 20 ms unless set. */
  PathHarness pollingInterval(Duration interval) {
    this.pollingInterval = interval;
    return this;
  }

  /**
   * Wakes a live runner through {@code signal}, which the test gives itself. Unless set, {@link
   * #append} wakes it at once.
   */
  PathHarness appendSignal(AppendSignal signal) {
    this.ownSignal = signal;
    return this;
  }

  /**
   * Runs under {@link #leadership}, which grants. Without it no lease is asked for; the polling
   * runner never asks.
   */
  PathHarness leased() {
    this.leased = true;
    leadership.grant();
    return this;
  }

  /**
   * An idempotent projection whose checkpoint is saved after it, in a store of its own, in place of
   * a transactional one. Not with {@link #leased()}: such a processor cannot fence.
   */
  PathHarness atLeastOnce() {
    this.mode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
    this.checkpoints = new InMemoryOffsetStore();
    this.store = AtomicBatchProcessor.nonAtomicAtLeastOnce();
    return this;
  }

  /**
   * The cron of the scheduled runner fires once, and next in a day. Unless set it fires all the
   * time, 20 ms after the end of the fire before.
   */
  PathHarness firesOnce() {
    this.firesOnce = true;
    return this;
  }

  PathHarness startAt(StartPosition position) {
    this.options = ProjectionOptions.DEFAULT.startAt(position);
    return this;
  }

  /** Further settings of the continuous runner; they win over the ones of the harness. */
  PathHarness continuous(Consumer<ContinuousProjectionRunner.Builder> settings) {
    this.continuousSettings = settings;
    return this;
  }

  /** Further settings of the scheduled runner; they win over the ones of the harness. */
  PathHarness scheduled(Consumer<ScheduledProjectionRunner.Builder> settings) {
    this.scheduledSettings = settings;
    return this;
  }

  // --- script, at any time ---

  /**
   * Runs while the projection handles a batch, before it writes; what it throws fails the batch.
   */
  PathHarness onBatch(Consumer<Delivery> step) {
    this.batchStep = step;
    return this;
  }

  /** Runs once the projection has written a batch; what it throws fails the batch. */
  PathHarness onWritten(Consumer<Delivery> step) {
    this.writtenStep = step;
    return this;
  }

  PathHarness onCommit(CommitStep step) {
    this.commitStep = step;
    return this;
  }

  /** Runs before the epoch it is given is stamped; what it throws fails the stamp. */
  PathHarness onStamp(Consumer<Long> step) {
    this.stampStep = step;
    return this;
  }

  /** Runs before a page is read; what it throws fails the read. It may block. */
  PathHarness onRead(ReadStep step) {
    this.readStep = step;
    return this;
  }

  // --- drive ---

  /** Starts the runner and brings it {@code count} events, in one append, on its path. */
  PathHarness startWith(int count) {
    if (path != Path.LIVE) {
      append(count);
      return start();
    }
    start();
    awaitThat("live", () -> "LIVE".equals(state()));
    awaitThat(
        "idle after a live poll that found nothing",
        () ->
            allCalls(Op.READ_PAGE).stream().anyMatch(call -> "LIVE".equals(call.state()))
                && (ownSignal != null || signal.waiting() == 1));
    calls.clear();
    append(count);
    return this;
  }

  /** Starts a runner on what is stored; after a stop, a new one over the same stores. */
  PathHarness start() {
    thrown = null;
    clock.setInstant(BEFORE_A_FIRE);
    switch (path) {
      case CATCH_UP, LIVE -> startContinuous();
      case SCHEDULED -> startScheduled();
      case POLLING -> {
        var polling =
            new PollingProjectionRunner(
                new RecordedEvents(),
                new RecordedCheckpoints(),
                sizes.fetchSize(),
                sizes.batchSize(),
                new ScriptedProcessor(),
                metrics);
        runOnItsOwnThread(() -> polling.run(name, new Handler(), mode, null, options));
      }
    }
    return this;
  }

  /** Starts the scheduled runner of the last {@link #start} once more, after a stop. */
  PathHarness startTheSameScheduledRunner() {
    clock.setInstant(BEFORE_A_FIRE);
    scheduled.start();
    return this;
  }

  private void startContinuous() {
    var builder =
        ContinuousProjectionRunner.builder()
            .eventStore(new RecordedEvents())
            .offsetStore(new RecordedCheckpoints())
            .atomicProcessor(new ScriptedProcessor())
            .fetchSize(sizes.fetchSize())
            .batchSize(sizes.batchSize())
            .errorStrategy(strategy)
            .deadLetterStore(new RecordedDeadLetters())
            .metrics(metrics)
            .healthContributor(health())
            .subscriptionConfig(new SubscriptionConfig(false, pollingInterval, Duration.ZERO))
            .appendSignal(ownSignal == null ? signal : ownSignal)
            .errorRetry(bound, backoff)
            .readRetryBackoff(backoff, backoff);
    if (leased) {
      builder.leadership(leadership);
    }
    continuousSettings.accept(builder);
    ContinuousProjectionRunner runner = builder.build();
    continuous = runner;
    runOnItsOwnThread(() -> runner.run(name, new Handler(), mode, null, options));
  }

  private void startScheduled() {
    var builder =
        ScheduledProjectionRunner.builder()
            .eventStore(new RecordedEvents())
            .offsetStore(new RecordedCheckpoints())
            .atomicProcessor(new ScriptedProcessor())
            .fetchSize(sizes.fetchSize())
            .batchSize(sizes.batchSize())
            .deadLetterStore(new RecordedDeadLetters())
            .metrics(metrics)
            .healthContributor(health())
            .maxTransientRetries(bound)
            .drainRetryBackoff(backoff, backoff)
            .clock(clock)
            .register(
                name,
                new Handler(),
                firesOnce ? "0 0 0 * * *" : "0 * * * * *",
                strategy,
                mode,
                null,
                options);
    if (leased) {
      builder.leadership(leadership);
    }
    scheduledSettings.accept(builder);
    scheduled = builder.build();
    scheduled.start();
  }

  private void runOnItsOwnThread(Runnable call) {
    run =
        Thread.ofVirtual()
            .name("caller-of-run-" + name.value())
            .start(
                () -> {
                  try {
                    call.run();
                  } catch (Throwable t) {
                    thrown = t;
                  }
                });
  }

  /** Appends {@code count} events in one append and wakes a live runner. */
  void append(int count) {
    var batch = new ArrayList<EventEnvelope>();
    for (int i = 1; i <= count; i++) {
      int n = appended + i;
      batch.add(
          EventStoreFixture.event(
              STREAM, new Version(n), new EventType("TestEvent"), new TestEvent(n)));
    }
    if (count > 0) {
      events.append(STREAM, batch, new Version(appended));
      appended += count;
    }
    signal.signal();
  }

  /**
   * Stops the runner and waits for it. The polling runner has no stop: its caller is interrupted.
   */
  void stop() {
    if (continuous != null) {
      continuous.close();
    } else if (scheduled != null) {
      scheduled.stop();
    } else if (run != null) {
      run.interrupt();
    }
  }

  /**
   * Stops the runner from another thread and returns once that thread waits for the runner: the
   * stop has been asked for, and what is in flight has not ended. On the live path the subscription
   * applies the batches, so it waits until the runner has told that one to stop as well.
   */
  Thread stopWhileBusy() {
    Thread stopper = Thread.ofPlatform().daemon().name("stopper").start(this::stop);
    awaitThat("the stop waits", () -> stopper.getState() == Thread.State.TIMED_WAITING);
    if (path == Path.LIVE) {
      awaitThat("the close of the subscription waits", this::waitsInTheCloseOfTheSubscription);
    }
    return stopper;
  }

  private boolean waitsInTheCloseOfTheSubscription() {
    return Stream.of(run.getStackTrace())
            .anyMatch(
                frame ->
                    frame.getMethodName().equals("close")
                        && frame.getClassName().endsWith("Subscription"))
        && run.getState() == Thread.State.TIMED_WAITING;
  }

  /**
   * As {@link #stopWhileBusy}, for a step that runs on the runner's own thread, which the stop
   * interrupts.
   */
  Thread stopFromTheRunnersThread() {
    Thread stopper = Thread.ofPlatform().daemon().name("stopper").start(this::stop);
    while (stopper.getState() != Thread.State.TIMED_WAITING) {
      Thread.onSpinWait();
    }
    return stopper;
  }

  /** Another instance has led meanwhile and moved the checkpoint. */
  void moveTheCheckpointTo(long offset) {
    checkpoints.saveOffset(name, GlobalOffset.of(offset));
  }

  /** Another call has stamped {@code epoch} on the checkpoint row. */
  void stampTheRow(long epoch) {
    store.stampFencingEpoch(name, epoch);
  }

  @Override
  public void close() throws InterruptedException {
    try {
      stop();
      if (run != null && !run.join(LIMIT)) {
        throw new AssertionError("the run of " + name.value() + " did not end");
      }
    } finally {
      log.close();
    }
  }

  // --- observe ---

  /** Polls on the test's own thread, so that the condition may look at everything. */
  void awaitThat(String what, Callable<Boolean> condition) {
    await(what)
        .pollInSameThread()
        .pollDelay(Duration.ZERO)
        .pollInterval(Duration.ofMillis(2))
        .atMost(LIMIT)
        .until(condition);
  }

  void awaitCheckpoint(long offset) {
    awaitThat("checkpoint " + offset, () -> checkpoint() == offset);
  }

  /** Waits until the run is over, by itself or stopped. */
  End awaitEnd() {
    awaitThat(
        "the end",
        () -> scheduled != null ? List.of("STOPPED", "ERROR").contains(state()) : !run.isAlive());
    return new End(thrown);
  }

  /** The thread that called {@code run}; {@code null} for the scheduled runner. */
  Thread runThread() {
    return run;
  }

  /** The state the runner reports; empty for the polling runner, which has none. */
  String state() {
    if (continuous != null) {
      return continuous.state().name();
    }
    return scheduled == null ? "" : status().state().name();
  }

  /** The status of the scheduled runner. */
  ScheduledProjectionStatus status() {
    return scheduled.status().get(name);
  }

  /** The last error the runner reports, or {@code null}. */
  String lastError() {
    if (continuous != null) {
      return continuous.lastError();
    }
    return scheduled == null ? null : status().lastError();
  }

  SubscriptionHealthContributor health() {
    if (health == null) {
      health = new SubscriptionHealthContributor(events, checkpoints);
    }
    return health;
  }

  long checkpoint() {
    return checkpoints.getLastOffset(name).value();
  }

  /** The recorded start of the projection. */
  Optional<GlobalOffset> recordedStart() {
    return checkpoints.startOffset(name);
  }

  /**
   * What the runner asked for on the path under test, in order: of a catch-up not what follows once
   * the runner is live, of a live runner what follows the events of {@link #startWith}.
   *
   * @param ops the operations to keep; none keeps all
   */
  List<Call> calls(Op... ops) {
    return allCalls(ops).stream()
        .filter(call -> path != Path.CATCH_UP || !"LIVE".equals(call.state()))
        .toList();
  }

  /** As {@link #calls}, with what a catch-up is followed by once the runner is live. */
  List<Call> allCalls(Op... ops) {
    var kept = ops.length == 0 ? EnumSet.allOf(Op.class) : EnumSet.copyOf(List.of(ops));
    return calls.stream().filter(call -> kept.contains(call.op())).toList();
  }

  /** Every batch handed to the projection, a failed one included. */
  List<Delivery> deliveries() {
    return List.copyOf(deliveries);
  }

  /** How often the processor was asked to prepare the read model. */
  int prepared() {
    return prepared.get();
  }

  /** The committed read model: how often each event was applied, by its offset. */
  Map<Long, Integer> applied() {
    var applied = new TreeMap<Long, Integer>();
    for (long offset = 1; offset <= appended; offset++) {
      long key = offset;
      readModel
          .findById(name, String.valueOf(offset), Applied.class)
          .ifPresent(row -> applied.put(key, row.times()));
    }
    return applied;
  }

  /** The dead-letter entries of the projection. */
  List<ProjectionDeadLetterEntry> deadLetterEntries() {
    return deadLetters.read(name, 100);
  }

  /** The lines of {@code org.streamrune.runtime} from INFO up that name the projection. */
  List<ILoggingEvent> log() {
    return log.events().stream()
        .filter(event -> event.getFormattedMessage().contains(name.value()))
        .toList();
  }

  /** The messages of {@link #log()} at {@code level}. */
  List<String> messages(Level level) {
    return log().stream()
        .filter(event -> event.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  // --- the collaborators the runner is given ---

  private boolean onTheTestsThread() {
    return Thread.currentThread() == test;
  }

  private void record(Op op, long offset, int size, long epoch) {
    if (!onTheTestsThread()) {
      ContinuousProjectionRunner runner = continuous;
      calls.add(
          new Call(
              op,
              offset,
              size,
              epoch,
              runner == null ? "" : runner.state().name(),
              Thread.currentThread().getName(),
              System.nanoTime()));
    }
  }

  /** The one fire has begun: the next midnight is a day away. */
  private void theFireHasBegun() {
    if (firesOnce) {
      clock.setInstant(AFTER_THE_FIRE);
    }
  }

  private static List<Long> offsetsOf(List<EventEnvelope> batch) {
    return batch.stream().map(event -> event.globalOffset().value()).toList();
  }

  private final class RecordedLeadership extends ScriptedSubscriptionLeadership {
    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      theFireHasBegun();
      Optional<Lease> lease = super.tryAcquire(consumerName);
      record(Op.TRY_ACQUIRE, 0, 0, epochOf(lease));
      return lease;
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      theFireHasBegun();
      Optional<Lease> lease = super.current(consumerName);
      record(Op.LEASE_CHECK, 0, 0, epochOf(lease));
      return lease;
    }

    @Override
    public void resign(SubscriptionName consumerName) {
      record(Op.RESIGN, 0, 0, 0);
      super.resign(consumerName);
    }

    /** The epoch of the lease; 0 without one. */
    private static long epochOf(Optional<Lease> lease) {
      return lease.map(SubscriptionLeadership.Lease::epoch).orElse(0L);
    }
  }

  private final class RecordedEvents extends FaultInjectingEventStore {
    RecordedEvents() {
      super(events, eventFaults);
    }

    @Override
    public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
      theFireHasBegun();
      record(Op.READ_PAGE, afterOffset.value(), maxCount, 0);
      readStep.beforeRead(afterOffset.value(), maxCount);
      return super.readGlobalStream(afterOffset, maxCount);
    }
  }

  private final class RecordedCheckpoints extends FaultInjectingOffsetStore {
    RecordedCheckpoints() {
      super(checkpoints, offsetFaults);
    }

    @Override
    public GlobalOffset getLastOffset(ProjectionName projectionName) {
      if (onTheTestsThread()) {
        return delegate.getLastOffset(projectionName);
      }
      record(Op.READ_CHECKPOINT, 0, 0, 0);
      return super.getLastOffset(projectionName);
    }

    @Override
    public void saveOffset(ProjectionName projectionName, GlobalOffset offset) {
      record(Op.SAVE_CHECKPOINT, offset.value(), 0, 0);
      super.saveOffset(projectionName, offset);
    }

    @Override
    public boolean beginAt(ProjectionName projectionName, GlobalOffset start) {
      record(Op.RECORD_START, start.value(), 0, 0);
      return super.beginAt(projectionName, start);
    }
  }

  private final class RecordedDeadLetters extends FaultInjectingProjectionDeadLetterStore {
    RecordedDeadLetters() {
      super(deadLetters, deadLetterFaults);
    }

    @Override
    public void save(ProjectionDeadLetterEntry entry) {
      record(Op.SAVE_DEAD_LETTER, entry.toOffset().value(), entry.batchSize(), 0);
      super.save(entry);
    }
  }

  /** The processor of {@link #store}, with the scripted steps before it. */
  private final class ScriptedProcessor implements AtomicBatchProcessor {
    @Override
    public void executeAtomically(
        ProjectionName projectionName,
        List<EventEnvelope> batch,
        GlobalOffset newOffset,
        long fencingEpoch,
        ProjectionUpdater projectionUpdater,
        OffsetStore offsetStore) {
      record(
          batch.isEmpty() ? Op.ADVANCE : Op.COMMIT, newOffset.value(), batch.size(), fencingEpoch);
      commitStep.commit(
          new Commit(commits.incrementAndGet(), offsetsOf(batch), newOffset.value(), fencingEpoch),
          () ->
              store.executeAtomically(
                  projectionName, batch, newOffset, fencingEpoch, projectionUpdater, offsetStore));
    }

    @Override
    public void stampFencingEpoch(ProjectionName projectionName, long fencingEpoch) {
      record(Op.STAMP, 0, 0, fencingEpoch);
      stampStep.accept(fencingEpoch);
      store.stampFencingEpoch(projectionName, fencingEpoch);
    }

    @Override
    public boolean transactional() {
      return store.transactional();
    }

    @Override
    public boolean fencesCheckpoint() {
      return store.fencesCheckpoint();
    }

    @Override
    public void checkProjectionName(ProjectionName projectionName) {
      store.checkProjectionName(projectionName);
    }

    @Override
    public void prepareReadModel(ProjectionName projectionName) {
      prepared.incrementAndGet();
      store.prepareReadModel(projectionName);
    }

    @Override
    public boolean writesTo(ProjectionRepository target) {
      return store.writesTo(target);
    }
  }

  /** Counts, per event, how often it was applied. */
  private final class Handler extends BaseProjection {
    Handler() {
      super(readModel, name.value());
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      var delivery =
          new Delivery(handled.incrementAndGet(), offsetsOf(batch), Thread.currentThread());
      deliveries.add(delivery);
      record(Op.HANDLE, delivery.offsets().getLast(), batch.size(), 0);
      batchStep.accept(delivery);
      for (long offset : delivery.offsets()) {
        String row = String.valueOf(offset);
        int before = findById(row, Applied.class).map(Applied::times).orElse(0);
        save(row, new Applied(before + 1));
      }
      writtenStep.accept(delivery);
    }
  }
}
