package org.streamrune.integration.tck;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.ForwardingCommandBus;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.integration.tck.ContractBeans.ContractSagaState;
import org.streamrune.runtime.LocalStripedLocker;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultInjectingSagaStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * The beans {@link IntegrationParityContract} adds to an application, read as {@link ContractBeans}
 * describes.
 */
public final class ParityBeans {

  private ParityBeans() {}

  /**
   * The application's own command bus around the integration's, the preferred {@code CommandBus}:
   * it keeps every command it is handed, where an application would check a tenant.
   */
  public static final class RecordingCommandBus extends ForwardingCommandBus
      implements ContractBeans.Preferred {

    private final List<Command> seen = new CopyOnWriteArrayList<>();

    /**
     * A bus in front of the integration's.
     *
     * @param delegate the integration's command bus
     */
    public RecordingCommandBus(VirtualThreadCommandBus delegate) {
      super(delegate);
    }

    /**
     * The commands handed to this bus, in order.
     *
     * @return the commands handed to this bus
     */
    public List<Command> seen() {
      return List.copyOf(seen);
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      seen.add(command);
      return super.execute(command);
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      seen.add(command);
      return super.execute(command, key);
    }
  }

  /** The application's own aggregate locker, an {@link OwnLocker}. */
  public static final class ApplicationLocker implements Supplier<AggregateLocker> {
    /** Creates the fixture. */
    public ApplicationLocker() {}

    @Override
    public AggregateLocker get() {
      return new OwnLocker();
    }
  }

  /** A locker of the application's, which locks as the default one does. */
  static final class OwnLocker implements AggregateLocker {
    private final AggregateLocker locks = new LocalStripedLocker(1);

    @Override
    public AutoCloseable acquireLock(StreamId streamId, Duration timeout) {
      return locks.acquireLock(streamId, timeout);
    }
  }

  /** A second command inbox beside {@link ContractBeans.CommandInboxBean}. */
  public static final class SecondCommandInbox implements Supplier<CommandInbox> {
    /** Creates the fixture. */
    public SecondCommandInbox() {}

    @Override
    public CommandInbox get() {
      return new InMemoryCommandInbox();
    }
  }

  /** An application's snapshot policy. */
  public static final class FirstSnapshotPolicy implements Supplier<SnapshotPolicy> {
    /** Creates the fixture. */
    public FirstSnapshotPolicy() {}

    @Override
    public SnapshotPolicy get() {
      return SnapshotPolicy.everyNEvents(10);
    }
  }

  /** A second snapshot policy, of another threshold than {@link FirstSnapshotPolicy}. */
  public static final class SecondSnapshotPolicy implements Supplier<SnapshotPolicy> {
    /** Creates the fixture. */
    public SecondSnapshotPolicy() {}

    @Override
    public SnapshotPolicy get() {
      return SnapshotPolicy.everyNEvents(20);
    }
  }

  /** The preferred crypto engine beside {@link ContractBeans.CryptoEngineBean}. */
  public static final class PreferredCryptoEngine
      implements Supplier<CryptoEngine>, ContractBeans.Preferred {
    /** Creates the fixture. */
    public PreferredCryptoEngine() {}

    @Override
    public CryptoEngine get() {
      return new InMemoryCryptoEngine();
    }
  }

  /** A crypto engine no container prefers, beside {@link ContractBeans.CryptoEngineBean}. */
  public static final class SecondCryptoEngine implements Supplier<CryptoEngine> {
    /** Creates the fixture. */
    public SecondCryptoEngine() {}

    @Override
    public CryptoEngine get() {
      return new InMemoryCryptoEngine();
    }
  }

  /**
   * The application's command bus around the integration's, the preferred {@code CommandBus}, which
   * forwards {@code execute(command)} and none of the wiring probes.
   */
  public static final class HidingCommandBus implements CommandBus, ContractBeans.Preferred {

    private final CommandBus delegate;
    private final List<Command> seen = new CopyOnWriteArrayList<>();

    /**
     * A bus in front of the integration's.
     *
     * @param delegate the integration's command bus
     */
    public HidingCommandBus(VirtualThreadCommandBus delegate) {
      this.delegate = delegate;
    }

    /**
     * The commands handed to this bus, in order.
     *
     * @return the commands handed to this bus
     */
    public List<Command> seen() {
      return List.copyOf(seen);
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      seen.add(command);
      return delegate.execute(command);
    }
  }

  /** How long a bean of a saga waits for what the test expects, before it gives up. */
  private static final Duration BOUND = Duration.ofSeconds(30);

  /**
   * The application's saga store, which shows the test the sweeps that read it. One application
   * runs at a time: {@link #reset()} before each.
   */
  public static final class SweptSagaStore implements Supplier<SagaStore> {

    private static volatile CompletableFuture<Thread> sweeper = new CompletableFuture<>();
    private static volatile SubscriptionLeadership observed;
    private static volatile CompletableFuture<SagaType> underWay = new CompletableFuture<>();
    private static volatile CompletableFuture<Boolean> ledAtTheEnd = new CompletableFuture<>();

    /** Creates the fixture. */
    public SweptSagaStore() {}

    @Override
    public SagaStore get() {
      return new FaultInjectingSagaStore(new InMemorySagaStore()) {
        @Override
        public List<CompensatingSaga> findCompensating(
            SagaType sagaType, java.time.Instant updatedBefore, int limit) {
          sweeper.complete(Thread.currentThread());
          untilStopped(sagaType);
          return super.findCompensating(sagaType, updatedBefore, limit);
        }

        @Override
        public long countByStatus(SagaType sagaType, SagaStatus status) {
          sweeper.complete(Thread.currentThread());
          return super.countByStatus(sagaType, status);
        }
      };
    }

    /**
     * The first sweep under an observed leadership lasts until its sweeper is stopped, which
     * interrupts it, and then looks whether the lease it runs under is still there.
     */
    private static void untilStopped(SagaType sagaType) {
      SubscriptionLeadership leadership = observed;
      if (leadership == null || !underWay.complete(sagaType)) {
        return;
      }
      boolean interrupted = false;
      try {
        Thread.sleep(BOUND);
      } catch (InterruptedException _) {
        interrupted = true;
      }
      var lease = SubscriptionName.of("saga-compensation-retry:" + sagaType.value());
      ledAtTheEnd.complete(leadership.current(lease).isPresent());
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }

    /** Forgets the sweeps of the application before. */
    public static void reset() {
      sweeper = new CompletableFuture<>();
      observed = null;
      underWay = new CompletableFuture<>();
      ledAtTheEnd = new CompletableFuture<>();
    }

    /**
     * The thread of the first sweeper that read the store since {@link #reset()}.
     *
     * @return the thread, once a sweeper has read the store
     */
    public static CompletableFuture<Thread> sweeper() {
      return sweeper;
    }

    /**
     * From now on a sweep lasts until its sweeper is stopped.
     *
     * @param leadership the application's leadership, which the sweep asks for its lease when it
     *     ends
     * @return the saga type of the sweep, once it is under way
     */
    public static CompletableFuture<SagaType> observe(SubscriptionLeadership leadership) {
      observed = leadership;
      return underWay;
    }

    /**
     * Whether the observed sweep ended with its lease.
     *
     * @return the answer, once the sweep has ended
     */
    public static CompletableFuture<Boolean> ledAtTheEnd() {
      return ledAtTheEnd;
    }
  }

  /** A continuous projection whose name has a dot, {@value #NAME}. */
  @ProjectionConfig(
      name = DottedProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class DottedProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "orders.v2";

    /** Creates the fixture. */
    public DottedProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** A saga runner without a lease of its own, whose saga type is {@code parity-saga-1}. */
  public static final class FirstSweptSaga implements Supplier<SagaRunner<ContractSagaState>> {
    /** Creates the fixture. */
    public FirstSweptSaga() {}

    @Override
    public SagaRunner<ContractSagaState> get() {
      return sagaRunner("parity-saga-1", new InMemorySagaStore());
    }
  }

  /**
   * Two saga runners of which one sweeper can be built. The builder of a sweeper asks the store of
   * its runner for its storage identity, and so do checks of the start; a start without sweepers
   * counts the questions of the checks. After {@link #refuseTheSecondSweeper()} a store refuses the
   * first question above that count once the sweeper of the other runner runs.
   */
  public static final class OneSweeperOnly {

    /** The message with which the second sweeper is refused. */
    public static final String REFUSAL = "one sweeper only";

    private static final Map<String, Integer> ASKED = new ConcurrentHashMap<>();
    private static volatile Map<String, Integer> askedByTheChecks;
    private static final AtomicReference<String> FIRST = new AtomicReference<>();

    private OneSweeperOnly() {}

    /** From now on the questions are counted: start an application without sweepers. */
    public static void reset() {
      ASKED.clear();
      askedByTheChecks = null;
      FIRST.set(null);
    }

    /** From now on a second sweeper is refused: start the same application with sweepers. */
    public static void refuseTheSecondSweeper() {
      askedByTheChecks = Map.copyOf(ASKED);
      ASKED.clear();
    }

    private static void asked(String type) {
      int questions = ASKED.merge(type, 1, Integer::sum);
      Map<String, Integer> checks = askedByTheChecks;
      if (checks == null
          || questions <= checks.getOrDefault(type, 0)
          || type.equals(FIRST.updateAndGet(first -> first == null ? type : first))) {
        return;
      }
      // The refusal is to meet a sweeper that runs.
      SweptSagaStore.sweeper().orTimeout(BOUND.toMillis(), TimeUnit.MILLISECONDS).join();
      throw new IllegalStateException(REFUSAL);
    }

    private static SagaRunner<ContractSagaState> runner(String type) {
      var built = new AtomicBoolean();
      var store =
          new FaultInjectingSagaStore(new InMemorySagaStore()) {
            @Override
            public Object storageIdentity() {
              if (built.get()) {
                asked(type);
              }
              return super.storageIdentity();
            }
          };
      SagaRunner<ContractSagaState> runner = sagaRunner(type, store);
      built.set(true);
      return runner;
    }

    /** The runner of the saga type {@code parity-saga-2}. */
    public static final class One implements Supplier<SagaRunner<ContractSagaState>> {
      /** Creates the fixture. */
      public One() {}

      @Override
      public SagaRunner<ContractSagaState> get() {
        return runner("parity-saga-2");
      }
    }

    /** The runner of the saga type {@code parity-saga-3}. */
    public static final class Other implements Supplier<SagaRunner<ContractSagaState>> {
      /** Creates the fixture. */
      public Other() {}

      @Override
      public SagaRunner<ContractSagaState> get() {
        return runner("parity-saga-3");
      }
    }
  }

  private static SagaRunner<ContractSagaState> sagaRunner(String sagaType, SagaStore store) {
    return SagaRunner.<ContractSagaState>builder()
        .orchestrator(
            new ContractBeans.ContractSagaOrchestrator() {
              @Override
              public SagaType sagaType() {
                return SagaType.of(sagaType);
              }
            })
        .sagaStore(store)
        .commandBus(new ContractBeans.NoCommandBus())
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(store))
        .forwardFence(false)
        .build();
  }

  /** A subscription that runs. */
  static SubscriptionLifecycle running() {
    return new SubscriptionLifecycle() {
      @Override
      public void start() {}

      @Override
      public void pause() {}

      @Override
      public void resume() {}

      @Override
      public void close() {}

      @Override
      public boolean isRunning() {
        return true;
      }

      @Override
      public SubscriptionLifecycleState state() {
        return SubscriptionLifecycleState.RUNNING;
      }
    };
  }

  /** Checkpoints whose database does not answer. */
  static OffsetStore unreadableCheckpoints() {
    return new FaultInjectingOffsetStore(
        new InMemoryOffsetStore(), FaultSchedule.none().failAlways("getLastOffset"));
  }
}
