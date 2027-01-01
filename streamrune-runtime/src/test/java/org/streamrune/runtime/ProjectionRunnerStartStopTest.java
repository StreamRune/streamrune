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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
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
  private final AtomicInteger handled = new AtomicInteger();
  private final Gate starting = new Gate();
  private final Gate stopping = new Gate();
  private final Gate processing = new Gate();

  // What the clock of the application does in a start, which reads it once for each projection
  // before it launches that one.
  private volatile Runnable beforeTheFirst = () -> {};
  private volatile Runnable beforeTheSecond = () -> {};
  private final AtomicInteger readings = new AtomicInteger();
  private volatile Thread starter;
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

  private record Runner(Runnable start, Runnable stop, Runnable reset) {}

  enum Kind {
    SCHEDULED,
    MULTI
  }

  @BeforeEach
  void listen() {
    append(1);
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
    starting.armed.set(true);
    beforeTheSecond = starting::pass;
    FutureTask<?> start = onItsOwn(this::start);
    assertThat(starting.reached.await(10, SECONDS)).isTrue();
    await().atMost(PATIENCE).until(() -> handled.get() > 0);

    var stop = new FutureTask<>(runner.stop(), null);
    Thread stopper = Thread.ofPlatform().start(stop);
    await().atMost(PATIENCE).until(() -> stopper.getState() == Thread.State.TIMED_WAITING);
    starting.open.countDown();
    start.get(10, SECONDS);
    stop.get(10, SECONDS);

    nothingRuns();
  }

  /** A clock of the application stops the runner from inside its start. */
  @ParameterizedTest
  @EnumSource
  void aStopFromInsideAStart_leavesNoProjectionRunning(Kind kind) throws Exception {
    runner = runner(kind, Duration.ofSeconds(30));
    beforeTheFirst = runner.stop();

    onItsOwn(this::start).get(10, SECONDS);

    nothingRuns();
    assertThat(handled).hasValue(0);
    beforeTheFirst = () -> {};
    onItsOwn(this::start).get(10, SECONDS);
    await().atMost(PATIENCE).until(() -> handled.get() > 0);
  }

  /**
   * The first projection stops the runner while it holds a lock that the start needs for the second
   * one. The stop gives its wait up, and the start ends the first projection.
   */
  @ParameterizedTest
  @EnumSource
  void aStopThatHoldsWhatTheStartWaitsFor_endsBoth(Kind kind) throws Exception {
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
    runner.stop().run(); // in case the one of the start gave its wait up too
    nothingRuns();
  }

  /** The second projection cannot be prepared: the first one does not go on without it. */
  @ParameterizedTest
  @EnumSource
  void aStartThatFails_endsWhatItHasBegun(Kind kind) throws Exception {
    runner = runner(kind, Duration.ofSeconds(30));
    var failure = new IllegalStateException("clock");
    beforeTheSecond =
        () -> {
          await().atMost(PATIENCE).until(() -> handled.get() > 0);
          throw failure;
        };

    FutureTask<?> start = onItsOwn(this::start);

    assertThatThrownBy(() -> start.get(10, SECONDS)).hasCause(failure);
    nothingRuns();
    beforeTheSecond = () -> {};
    onItsOwn(this::start).get(10, SECONDS);
    await().atMost(PATIENCE).until(() -> handled.get() > 0);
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
              Thread.currentThread().interrupt(); // its wait ends at once, with a log line
              runner.stop().run();
            });
    assertThat(stopping.reached.await(10, SECONDS)).isTrue();
    processing.open.countDown();
    runner.stop().run();
    start();

    stopping.open.countDown();
    late.get(10, SECONDS);

    assertThatThrownBy(this::start).isInstanceOf(IllegalStateException.class);
    await().atMost(PATIENCE).until(() -> health.health().size() == 2);
    int before = handled.get();
    append(2);
    await().atMost(PATIENCE).until(() -> handled.get() >= before + 2);
  }

  private void start() {
    readings.set(0);
    starter = Thread.currentThread();
    try {
      runner.start().run();
    } finally {
      starter = null;
    }
  }

  private static FutureTask<?> onItsOwn(Runnable step) {
    var task = new FutureTask<>(step, null);
    Thread.ofPlatform().start(task);
    return task;
  }

  /** The runner is released, and neither projection handles an event any more. */
  private void nothingRuns() {
    runner.reset().run(); // refused on a runner that is started
    int before = handled.get();
    await()
        .during(Duration.ofMillis(1500)) // the cron fires each second
        .atMost(PATIENCE)
        .until(() -> handled.get() == before);
  }

  private Runner runner(Kind kind, Duration stopTimeout) {
    Projection projection =
        batch -> {
          whenHandled.run();
          handled.addAndGet(batch.size());
        };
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
                .register(FIRST, projection, "* * * * * *", AT_LEAST_ONCE_IDEMPOTENT)
                .register(SECOND, projection, "* * * * * *", AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        yield new Runner(scheduled::start, scheduled::stop, () -> scheduled.reset(FIRST));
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
                .register(FIRST, projection, AT_LEAST_ONCE_IDEMPOTENT)
                .register(SECOND, projection, AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        yield new Runner(multi::start, multi::stop, () -> multi.reset(FIRST));
      }
    };
  }

  /** The system's time; a start that reads it runs the step of the test. */
  private final class ApplicationClock extends Clock {
    @Override
    public Instant instant() {
      if (Thread.currentThread() == starter) {
        switch (readings.incrementAndGet()) {
          case 1 -> beforeTheFirst.run();
          case 2 -> beforeTheSecond.run();
          default -> throw new AssertionError("a start reads the clock once for each projection");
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

  private void append(int version) {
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
