package org.streamrune.runtime;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/** {@code start()} and {@code stop()} of the runners with many projections, called side by side. */
class ProjectionRunnerStartStopTest {

  private static final ProjectionName FIRST = ProjectionName.of("first");
  private static final ProjectionName SECOND = ProjectionName.of("second");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("thing"), AggregateId.of("1"));
  private static final Duration PATIENCE = Duration.ofSeconds(10);

  private final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build());
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final SubscriptionHealthContributor health =
      new SubscriptionHealthContributor(events, offsets);
  // Of each projection: the last version it has handled.
  private final Map<ProjectionName, Integer> handled = new ConcurrentHashMap<>();
  private int version;
  private final Gate starting = new Gate();
  private final Gate stopping = new Gate();
  private final Gate processing = new Gate();

  // What the application does in a start, before the projection is launched.
  private volatile Hook hook = Hook.CLOCK;
  private volatile Runnable beforeTheFirst = () -> {};
  private volatile Runnable beforeTheSecond = () -> {};
  private volatile Thread starter;
  private final AtomicInteger readings = new AtomicInteger(); // one for each projection
  private final AtomicInteger steps = new AtomicInteger();
  private volatile Runnable whenHandled = processing::pass;
  private final UnsynchronizedAppenderBase<ILoggingEvent> log =
      new UnsynchronizedAppenderBase<>() {
        @Override
        protected void append(ILoggingEvent line) {
          if (line.getFormattedMessage().startsWith("Interrupted while waiting")) {
            stopping.pass();
          }
        }
      };
  private Runner runner;

  /** Holds the thread that comes to it once it is armed, until it is opened. */
  private static final class Gate {
    final AtomicBoolean armed = new AtomicBoolean();
    final CountDownLatch reached = new CountDownLatch(1);
    final CountDownLatch open = new CountDownLatch(1);

    void pass() {
      if (armed.compareAndSet(true, false)) {
        reached.countDown();
        waitThroughInterrupts(open);
      }
    }
  }

  private static void waitThroughInterrupts(CountDownLatch latch) {
    boolean interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (InterruptedException _) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private record Runner(
      Runnable start,
      Runnable stop,
      Consumer<ProjectionName> reset,
      Function<ProjectionName, Enum<?>> state) {}

  enum Kind {
    SCHEDULED,
    MULTI
  }

  /** Where code of the application runs inside a start. */
  enum Hook {
    CLOCK,
    /** An {@code InheritableThreadLocal}, which the thread of the projection copies. */
    THREAD
  }

  static Stream<Arguments> kindsAndHooks() {
    return Stream.of(Kind.values())
        .flatMap(kind -> Stream.of(Hook.values()).map(hook -> Arguments.of(kind, hook)));
  }

  private final InheritableThreadLocal<String> inherited =
      new InheritableThreadLocal<>() {
        @Override
        protected String childValue(String parent) {
          if (hook == Hook.THREAD && Thread.currentThread() == starter) {
            step();
          }
          return parent;
        }
      };

  @BeforeEach
  void listen() {
    append();
    log.start();
    loggers().forEach(logger -> logger.addAppender(log));
  }

  @AfterEach
  void stop() {
    List.of(starting, stopping, processing).forEach(gate -> gate.open.countDown());
    runner.stop().run();
    loggers().forEach(logger -> logger.detachAppender(log));
  }

  private static List<Logger> loggers() {
    return Stream.of(ScheduledProjectionRunner.class, MultiProjectionRunner.class)
        .map(type -> (Logger) LoggerFactory.getLogger(type))
        .toList();
  }

  /** The start has begun the first projection, and prepares the second one. */
  @ParameterizedTest
  @EnumSource
  void aStopDuringAStart_leavesNoProjectionRunning(Kind kind) throws Exception {
    runner = runner(kind, Duration.ofSeconds(30));
    FutureTask<?> start = startHeldBeforeTheSecond();

    var stop = new FutureTask<>(runner.stop(), null);
    Thread stopper = Thread.ofPlatform().start(stop);
    await().atMost(PATIENCE).until(() -> runner.state().apply(FIRST).name().equals("STOPPED"));
    await().atMost(PATIENCE).until(() -> stopper.getState() == Thread.State.TIMED_WAITING);
    starting.open.countDown();
    start.get(10, SECONDS);
    stop.get(10, SECONDS);

    theSecondHasNotBegun();
    nothingRuns();
    aNextStartRunsBoth();
  }

  /** The start is held for longer than the stop waits for it. */
  @ParameterizedTest
  @CsvSource({"SCHEDULED,true", "SCHEDULED,false", "MULTI,true", "MULTI,false"})
  void aStopThatGivesUpOnTheStart_hasEndedWhatRuns(Kind kind, boolean interrupted)
      throws Exception {
    hook = Hook.THREAD; // the last thing the start does for a projection
    runner = runner(kind, interrupted ? Duration.ofSeconds(30) : Duration.ofMillis(300));
    FutureTask<?> start = startHeldBeforeTheSecond();

    var stop =
        new FutureTask<>(
            () -> {
              runner.stop().run();
              return Thread.currentThread().isInterrupted();
            });
    Thread stopper = Thread.ofPlatform().start(stop);
    if (interrupted) {
      await()
          .atMost(PATIENCE)
          .until(
              () ->
                  Stream.of(stopper.getStackTrace())
                      .anyMatch(frame -> frame.getMethodName().equals("awaitOver")));
      stopper.interrupt();
    }

    assertThat(stop.get(10, SECONDS)).isEqualTo(interrupted);
    await().atMost(PATIENCE).until(() -> runner.state().apply(FIRST).name().equals("STOPPED"));
    assertThat(health.health())
        .noneSatisfy(entry -> assertThat(entry.name().value()).contains(SECOND.value()));
    nothingIsHandled();
    assertThatThrownBy(this::start).isInstanceOf(IllegalStateException.class);
    starting.open.countDown();
    start.get(10, SECONDS);
    theSecondHasNotBegun();
    nothingRuns();
    aNextStartRunsBoth();
  }

  /** Code of the application stops the runner from inside its start. */
  @ParameterizedTest
  @MethodSource("kindsAndHooks")
  void aStopFromInsideAStart_leavesNoProjectionRunning(Kind kind, Hook from) throws Exception {
    hook = from;
    runner = runner(kind, Duration.ofSeconds(30));
    beforeTheSecond = runner.stop();

    onItsOwn(this::start).get(10, SECONDS);

    theSecondHasNotBegun();
    nothingRuns();
    aNextStartRunsBoth();
  }

  /**
   * The first projection stops the runner while it holds a lock that the start needs for the second
   * one. The stop gives its wait up, and the start releases the runner.
   */
  @ParameterizedTest
  @MethodSource("kindsAndHooks")
  void aStopThatHoldsWhatTheStartWaitsFor_endsBoth(Kind kind, Hook from) throws Exception {
    hook = from;
    runner = runner(kind, Duration.ofMillis(300));
    var shared = new ReentrantLock();
    var held = new CountDownLatch(1);
    var stopped = new CountDownLatch(1);
    whenHandled =
        () -> {
          shared.lock();
          try {
            held.countDown();
            runner.stop().run();
            stopped.countDown();
          } finally {
            shared.unlock();
          }
        };
    beforeTheSecond =
        () -> {
          waitThroughInterrupts(held);
          shared.lock();
          shared.unlock();
        };

    onItsOwn(this::start).get(10, SECONDS);

    assertThat(stopped.await(10, SECONDS)).isTrue();
    theSecondHasNotBegun();
    nothingRuns();
    whenHandled = () -> {};
    aNextStartRunsBoth();
  }

  /** The second projection cannot be prepared: the first one does not go on without it. */
  @ParameterizedTest
  @MethodSource("kindsAndHooks")
  void aStartThatFails_endsWhatItHasBegun(Kind kind, Hook from) throws Exception {
    hook = from;
    runner = runner(kind, Duration.ofSeconds(30));
    var failure = new IllegalStateException("application");
    beforeTheSecond =
        () -> {
          awaitHandled(FIRST);
          throw failure;
        };

    FutureTask<?> start = onItsOwn(this::start);

    assertThatThrownBy(() -> start.get(10, SECONDS)).hasCause(failure);
    theSecondHasNotBegun();
    nothingRuns();
    aNextStartRunsBoth();
  }

  /** The first projection outlasts the stop, which keeps the runner claimed. */
  @ParameterizedTest
  @EnumSource
  void aProjectionThatWasNotBegun_isNotInTheHealthView(Kind kind) throws Exception {
    runner = runner(kind, Duration.ofMillis(300));
    processing.armed.set(true);
    beforeTheSecond =
        () -> {
          waitThroughInterrupts(processing.reached);
          runner.stop().run();
        };

    onItsOwn(this::start).get(10, SECONDS);

    theSecondHasNotBegun();
    assertThat(health.health())
        .singleElement()
        .satisfies(entry -> assertThat(entry.name().value()).contains(FIRST.value()));
    assertThatThrownBy(this::start).isInstanceOf(IllegalStateException.class);
    processing.open.countDown();
    runner.stop().run();
    nothingRuns();
    aNextStartRunsBoth();
  }

  /** Two stops wait for the same threads; the runner is started again before the second is done. */
  @ParameterizedTest
  @EnumSource
  void aStopThatEndsLate_doesNotReleaseTheNextStart(Kind kind) throws Exception {
    runner = runner(kind, Duration.ofSeconds(30));
    processing.armed.set(true);
    stopping.armed.set(true);
    start();
    assertThat(processing.reached.await(10, SECONDS)).isTrue();
    FutureTask<?> late =
        onItsOwn(
            () -> {
              // Its wait for the projection ends at once, with a log line; the start is over.
              Thread.currentThread().interrupt();
              runner.stop().run();
              assertThat(Thread.currentThread().isInterrupted()).isTrue();
            });
    assertThat(stopping.reached.await(10, SECONDS)).isTrue();
    processing.open.countDown();
    runner.stop().run();
    start();

    stopping.open.countDown();
    late.get(10, SECONDS);

    assertThatThrownBy(this::start).isInstanceOf(IllegalStateException.class);
    bothRun();
  }

  private FutureTask<?> startHeldBeforeTheSecond() throws InterruptedException {
    starting.armed.set(true);
    beforeTheSecond = starting::pass;
    FutureTask<?> start = onItsOwn(this::start);
    assertThat(starting.reached.await(10, SECONDS)).isTrue();
    awaitHandled(FIRST);
    return start;
  }

  private void start() {
    Thread before = starter;
    int read = readings.getAndSet(0);
    int stepped = steps.getAndSet(0);
    starter = Thread.currentThread();
    inherited.set("value");
    try {
      runner.start().run();
    } finally {
      inherited.remove();
      starter = before;
      readings.set(read);
      steps.set(stepped);
    }
  }

  /** Runs the step of the projection that the start prepares, once. */
  private void step() {
    if (steps.get() == readings.get()) {
      return; // a thread of the JDK, made when the one of the projection was started
    }
    switch (steps.incrementAndGet()) {
      case 1 -> beforeTheFirst.run();
      case 2 -> beforeTheSecond.run();
      default -> throw new AssertionError("a start reads the clock once for each projection");
    }
  }

  private static FutureTask<?> onItsOwn(Runnable step) {
    var task = new FutureTask<>(step, null);
    Thread.ofPlatform().start(task);
    return task;
  }

  private void theSecondHasNotBegun() {
    assertThat(runner.state().apply(SECOND).name()).isEqualTo("PENDING");
    assertThat(handled).doesNotContainKey(SECOND);
  }

  /** The runner is released, and neither projection handles an event any more. */
  private void nothingRuns() {
    assertThat(health.health()).isEmpty();
    runner.reset().accept(FIRST); // refused on a runner that is started
    runner.reset().accept(SECOND);
    nothingIsHandled();
  }

  private void nothingIsHandled() {
    Map<ProjectionName, Integer> before = Map.copyOf(handled);
    append();
    await()
        .during(Duration.ofMillis(1500)) // the cron fires each second
        .atMost(PATIENCE)
        .until(() -> handled.equals(before));
  }

  private void aNextStartRunsBoth() {
    beforeTheSecond = () -> {};
    start();
    bothRun();
  }

  private void bothRun() {
    await().atMost(PATIENCE).until(() -> health.health().size() == 2);
    append();
    awaitHandled(FIRST);
    awaitHandled(SECOND);
  }

  private void awaitHandled(ProjectionName name) {
    await().atMost(PATIENCE).until(() -> handled.getOrDefault(name, 0) == version);
  }

  private Projection projection(ProjectionName name) {
    return batch -> {
      whenHandled.run();
      handled.put(name, (int) batch.getLast().version().value());
    };
  }

  private Runner runner(Kind kind, Duration stopTimeout) {
    var clock = new ApplicationClock();
    return switch (kind) {
      case SCHEDULED -> {
        var scheduled =
            ScheduledProjectionRunner.builder()
                .eventStore(events)
                .offsetStore(offsets)
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .healthContributor(health)
                .clock(clock)
                .stopTimeoutMs(stopTimeout.toMillis())
                .register(FIRST, projection(FIRST), "* * * * * *", AT_LEAST_ONCE_IDEMPOTENT)
                .register(SECOND, projection(SECOND), "* * * * * *", AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        yield new Runner(
            scheduled::start,
            scheduled::stop,
            scheduled::reset,
            name -> scheduled.status().get(name).state());
      }
      case MULTI -> {
        var multi =
            MultiProjectionRunner.builder()
                .eventStore(events)
                .offsetStore(offsets)
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .healthContributor(health)
                .clock(clock)
                .stopTimeout(stopTimeout)
                .subscriptionConfig( // a poll comes well within the wait of nothingIsHandled()
                    new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(10)))
                .register(FIRST, projection(FIRST), AT_LEAST_ONCE_IDEMPOTENT)
                .register(SECOND, projection(SECOND), AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        yield new Runner(
            multi::start, multi::stop, multi::reset, name -> multi.status().get(name).state());
      }
    };
  }

  /** The system's time. A start that reads it runs the step of the test. */
  private final class ApplicationClock extends Clock {
    @Override
    public Instant instant() {
      if (Thread.currentThread() == starter) {
        readings.incrementAndGet();
        if (hook == Hook.CLOCK) {
          step();
        }
      }
      return Instant.now();
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  private record Happened(int version) implements DomainEvent {}

  private void append() {
    version++;
    var metadata =
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("c" + version),
            null,
            null,
            Instant.now());
    events.append(
        STREAM,
        List.of(
            new EventEnvelope(
                GlobalOffset.of(1),
                STREAM,
                new Version(version),
                EventType.of("Happened"),
                new Happened(version),
                metadata)),
        new Version(version - 1));
  }
}
