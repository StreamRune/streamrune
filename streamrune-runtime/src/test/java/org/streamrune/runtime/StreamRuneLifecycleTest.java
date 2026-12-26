package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRunner;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.TestEventTypes;

/** What {@link StreamRune} starts once, and what it closes when it is not built. */
@Timeout(30)
class StreamRuneLifecycleTest {

  private static final Projection NOTHING = batch -> {};

  private final List<String> closed = new ArrayList<>();

  /** Runs until it is interrupted, or returns at once. */
  private final class Runner implements ProjectionRunner, AutoCloseable {
    private final AtomicInteger runs = new AtomicInteger();
    private final CountDownLatch returned = new CountDownLatch(1);
    private final boolean blocking;

    Runner(boolean blocking) {
      this.blocking = blocking;
    }

    @Override
    public void run(ProjectionName name, Projection projection, ProjectionDeliveryMode mode) {
      runs.incrementAndGet();
      try {
        if (blocking) {
          new CountDownLatch(1).await();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } finally {
        returned.countDown();
      }
    }

    @Override
    public void reset(ProjectionName name) {}

    @Override
    public void close() {
      closed.add("runner");
    }
  }

  /** An event store that records its close. */
  private final class Store extends FaultInjectingEventStore implements AutoCloseable {
    Store() {
      super(new InMemoryEventStore(TestEventTypes.simpleNames()));
    }

    @Override
    public void close() {
      closed.add("store");
    }
  }

  private final class Factory implements EventStoreFactory, AutoCloseable {
    private final EventStore store;

    Factory(EventStore store) {
      this.store = store;
    }

    @Override
    public EventStore create() {
      if (store == null) {
        throw new IllegalStateException("no store");
      }
      return store;
    }

    @Override
    public void close() {
      closed.add("factory");
    }
  }

  private static StreamRune.Builder builder() {
    return StreamRune.builder().eventTypeRegistry(TestEventTypes.simpleNames());
  }

  private StreamRune facade(Runner runner) {
    return builder()
        .eventStore(new Store())
        .projectionRunner(runner)
        .registerProjection(
            ProjectionName.of("p"), NOTHING, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
        .build();
  }

  private static void awaitRuns(Runner runner, int runs) throws InterruptedException {
    while (runner.runs.get() < runs) {
      Thread.sleep(5);
    }
  }

  @Test
  void aSecondStartWhileAProjectionRunsIsRefused_andAStartAfterAStopIsNot() throws Exception {
    var runner = new Runner(true);
    try (var facade = facade(runner)) {
      facade.startProjections();
      awaitRuns(runner, 1);

      assertThatThrownBy(facade::startProjections)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("already started")
          .hasMessageContaining("stopProjections()");
      assertThat(runner.runs).hasValue(1);

      facade.stopProjections();
      facade.startProjections();
      awaitRuns(runner, 2);
    }
  }

  /**
   * The stop gives up on a projection that does not end, here because its caller is interrupted.
   */
  @Test
  void aStartAfterAStopThatLeftAProjectionRunningIsRefusedUntilItEnds() throws Exception {
    var release = new CountDownLatch(1);
    var runs = new AtomicInteger();
    ProjectionRunner stuck =
        new ProjectionRunner() {
          @Override
          public void run(ProjectionName name, Projection projection, ProjectionDeliveryMode mode) {
            runs.incrementAndGet();
            while (release.getCount() > 0) {
              LockSupport.parkNanos(1_000_000);
            }
          }

          @Override
          public void reset(ProjectionName name) {}
        };
    var facade =
        builder()
            .eventStore(new Store())
            .projectionRunner(stuck)
            .registerProjection(
                ProjectionName.of("p"), NOTHING, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    try (facade) {
      facade.startProjections();
      while (runs.get() < 1) {
        Thread.sleep(5);
      }
      Thread.currentThread().interrupt();
      facade.stopProjections();
      assertThat(Thread.interrupted()).isTrue();

      assertThatThrownBy(facade::startProjections)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("already started");
      assertThat(runs).hasValue(1);

      release.countDown();
      facade.stopProjections();
      facade.startProjections();
    } finally {
      release.countDown();
    }
  }

  @Test
  void aStartAfterEveryRunReturnedIsNotRefused() throws Exception {
    var runner = new Runner(false);
    try (var facade = facade(runner)) {
      facade.startProjections();
      assertThat(runner.returned.await(10, TimeUnit.SECONDS)).isTrue();
      while (true) { // the thread ends shortly after its run() returns
        try {
          facade.startProjections();
          break;
        } catch (IllegalStateException stillAlive) {
          Thread.sleep(5);
        }
      }
      awaitRuns(runner, 2);
    }
  }

  @Test
  void aStartAfterCloseIsRefused() {
    var runner = new Runner(false);
    var facade = facade(runner);
    facade.close();

    assertThatThrownBy(facade::startProjections)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("closed");
    assertThat(runner.runs).hasValue(0);
  }

  /** A build refused by the command bus, after everything else is created. */
  private static StreamRune.Builder refusedByTheBus(StreamRune.Builder builder) {
    return builder.deadLetterQueue(new org.streamrune.test.InMemoryDeadLetterQueue());
  }

  @Test
  void aRefusedBuildClosesTheRunnersTheStoreAndTheFactoryItCreated() {
    var builder =
        refusedByTheBus(builder())
            .eventStoreFactoryProvider(settings -> new Factory(new Store()))
            .projectionRunnerFactory((store, config) -> new Runner(false))
            .registerProjection(
                ProjectionName.of("a"), NOTHING, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
            .registerProjection(
                ProjectionName.of("b"), NOTHING, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT);

    assertThatThrownBy(builder::build).isInstanceOf(IllegalArgumentException.class);

    assertThat(closed).containsExactly("runner", "runner", "store", "factory");
  }

  @Test
  void aRefusedBuildLeavesWhatTheApplicationBuiltOpen() {
    var builder =
        refusedByTheBus(builder())
            .eventStoreFactory(new Factory(new Store()))
            .projectionRunner(new Runner(false));

    assertThatThrownBy(builder::build).isInstanceOf(IllegalArgumentException.class);

    assertThat(closed).containsExactly("store");
  }

  @Test
  void aRunnerFactoryThatFailsHalfway_closesTheRunnersItReturned() {
    var created = new AtomicInteger();
    var builder =
        builder()
            .eventStore(new InMemoryEventStore(TestEventTypes.simpleNames()))
            .projectionRunnerFactory(
                (store, config) -> created.incrementAndGet() == 1 ? new Runner(false) : null)
            .registerProjection(
                ProjectionName.of("a"), NOTHING, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
            .registerProjection(
                ProjectionName.of("b"), NOTHING, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT);

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("returned null");

    assertThat(closed).containsExactly("runner");
  }

  @Test
  void aProvidedFactoryThatCreatesNoStoreIsClosed() {
    var builder = builder().eventStoreFactoryProvider(settings -> new Factory(null));

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("no store");

    assertThat(closed).containsExactly("factory");
  }
}
