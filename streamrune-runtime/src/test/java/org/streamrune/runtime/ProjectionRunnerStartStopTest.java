package org.streamrune.runtime;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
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
import org.streamrune.core.projection.OffsetStore;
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
import org.streamrune.test.ScriptedSubscriptionLeadership;

/** {@code start()} and {@code stop()} of the runners with many projections, called side by side. */
class ProjectionRunnerStartStopTest {

  private static final ProjectionName NAME = ProjectionName.of("p");
  private static final Duration PATIENCE = Duration.ofSeconds(10);

  private final Gate starting = new Gate();
  private final Gate stopping = new Gate();
  private final Gate processing = new Gate();
  private final UnsynchronizedAppenderBase<ILoggingEvent> log =
      new UnsynchronizedAppenderBase<>() {
        @Override
        protected void append(ILoggingEvent line) {
          if (line.getFormattedMessage().contains("' delivery mode ")) {
            starting.pass();
          } else if (line.getFormattedMessage().startsWith("Interrupted while waiting")) {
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
      if (!armed.compareAndSet(true, false)) {
        return;
      }
      reached.countDown();
      boolean interrupted = false;
      while (true) {
        try {
          open.await();
          break;
        } catch (InterruptedException _) {
          interrupted = true;
        }
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private record Runner(Runnable start, Runnable stop, Runnable reset, Supplier<String> state) {}

  enum Kind {
    SCHEDULED,
    MULTI
  }

  @BeforeEach
  void listen() {
    log.start();
    for (var logger : loggers()) {
      logger.setLevel(Level.INFO);
      logger.addAppender(log);
    }
  }

  @AfterEach
  void stop() {
    List.of(starting, stopping, processing).forEach(gate -> gate.open.countDown());
    runner.stop().run();
    for (var logger : loggers()) {
      logger.detachAppender(log);
      logger.setLevel(null);
    }
  }

  private static List<Logger> loggers() {
    return Stream.of(ScheduledProjectionRunner.class, MultiProjectionRunner.class)
        .map(type -> (Logger) LoggerFactory.getLogger(type))
        .toList();
  }

  /** A stop that comes before the threads of a start are there ends them all the same. */
  @ParameterizedTest
  @EnumSource
  void aStopDuringAStart_leavesNoThreadBehind(Kind kind) throws Exception {
    runner = runner(kind);
    starting.armed.set(true);
    Thread start = Thread.ofPlatform().start(runner.start());
    assertThat(starting.reached.await(10, SECONDS)).isTrue();

    Thread stop = Thread.ofPlatform().start(runner.stop());
    await()
        .atMost(PATIENCE)
        .until(
            () ->
                EnumSet.of(Thread.State.BLOCKED, Thread.State.TERMINATED)
                    .contains(stop.getState()));
    starting.open.countDown();
    assertThat(start.join(PATIENCE)).isTrue();
    assertThat(stop.join(PATIENCE)).isTrue();

    assertThat(runner.state().get()).isEqualTo("STOPPED");
    runner.reset().run(); // refused on a runner that is started
  }

  /** Two stops wait for the same threads; the runner is started again before the second is done. */
  @ParameterizedTest
  @EnumSource
  void aStopThatEndsLate_doesNotReleaseTheNextStart(Kind kind) throws Exception {
    runner = runner(kind);
    processing.armed.set(true);
    stopping.armed.set(true);
    runner.start().run();
    assertThat(processing.reached.await(10, SECONDS)).isTrue();
    Thread late =
        Thread.ofPlatform()
            .start(
                () -> {
                  Thread.currentThread().interrupt(); // its wait ends at once, with a log line
                  runner.stop().run();
                });
    assertThat(stopping.reached.await(10, SECONDS)).isTrue();
    processing.open.countDown();
    runner.stop().run();
    runner.start().run();

    stopping.open.countDown();
    assertThat(late.join(PATIENCE)).isTrue();

    assertThatThrownBy(runner.start()::run).isInstanceOf(IllegalStateException.class);
    assertThat(runner.state().get()).isNotEqualTo("STOPPED");
  }

  private Runner runner(Kind kind) {
    var events =
        new InMemoryEventStore(
            SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build());
    var stream = StreamId.of(AggregateType.of("thing"), AggregateId.of("1"));
    events.append(stream, List.of(event(stream)), Version.initial());
    Projection projection = batch -> processing.pass();
    return switch (kind) {
      case SCHEDULED -> {
        var scheduled =
            ScheduledProjectionRunner.builder()
                .eventStore(events)
                .offsetStore(new InMemoryOffsetStore())
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .register(NAME, projection, "* * * * * *", AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        yield new Runner(
            scheduled::start,
            scheduled::stop,
            () -> scheduled.reset(NAME),
            () -> scheduled.status().get(NAME).state().name());
      }
      case MULTI -> {
        var multi =
            MultiProjectionRunner.builder()
                .eventStore(events)
                .offsetStore(new InMemoryOffsetStore())
                .atomicProcessor(new PassingTheGate())
                .leadership(ScriptedSubscriptionLeadership.granting())
                .register(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        yield new Runner(
            multi::start,
            multi::stop,
            () -> multi.reset(NAME),
            () -> multi.status().get(NAME).state().name());
      }
    };
  }

  /** A start asks it whether it fences before the thread of the projection is there. */
  private final class PassingTheGate implements AtomicBatchProcessor {
    @Override
    public boolean fencesCheckpoint() {
      starting.pass();
      return true;
    }

    @Override
    public void stampFencingEpoch(ProjectionName name, long epoch) {
      // One leader only.
    }

    @Override
    public void executeAtomically(
        ProjectionName name,
        List<EventEnvelope> batch,
        GlobalOffset newOffset,
        long epoch,
        ProjectionUpdater updater,
        OffsetStore store) {
      AtomicBatchProcessor.nonAtomicAtLeastOnce()
          .executeAtomically(name, batch, newOffset, 0, updater, store);
    }
  }

  private record Happened(String what) implements DomainEvent {}

  private static EventEnvelope event(StreamId stream) {
    return new EventEnvelope(
        GlobalOffset.of(1),
        stream,
        new Version(1),
        EventType.of("Happened"),
        new Happened("once"),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("c"),
            null,
            null,
            Instant.now()));
  }
}
