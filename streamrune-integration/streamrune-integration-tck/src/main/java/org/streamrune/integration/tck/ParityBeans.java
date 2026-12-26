package org.streamrune.integration.tck;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.streamrune.core.Command;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.ForwardingCommandBus;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.integration.tck.ContractBeans.ContractSagaState;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.FaultInjectingSagaStore;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryCryptoEngine;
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

    /** The commands handed to this bus, in order. */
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

  /** A second command inbox beside {@link ContractBeans.CommandInboxBean}. */
  public static final class SecondCommandInbox implements Supplier<CommandInbox> {
    @Override
    public CommandInbox get() {
      return new InMemoryCommandInbox();
    }
  }

  /** An application's snapshot policy. */
  public static final class FirstSnapshotPolicy implements Supplier<SnapshotPolicy> {
    @Override
    public SnapshotPolicy get() {
      return SnapshotPolicy.everyNEvents(10);
    }
  }

  /** A second snapshot policy, of another threshold than {@link FirstSnapshotPolicy}. */
  public static final class SecondSnapshotPolicy implements Supplier<SnapshotPolicy> {
    @Override
    public SnapshotPolicy get() {
      return SnapshotPolicy.everyNEvents(20);
    }
  }

  /** The preferred crypto engine beside {@link ContractBeans.CryptoEngineBean}. */
  public static final class PreferredCryptoEngine
      implements Supplier<CryptoEngine>, ContractBeans.Preferred {
    @Override
    public CryptoEngine get() {
      return new InMemoryCryptoEngine();
    }
  }

  /** A crypto engine no container prefers, beside {@link ContractBeans.CryptoEngineBean}. */
  public static final class SecondCryptoEngine implements Supplier<CryptoEngine> {
    @Override
    public CryptoEngine get() {
      return new InMemoryCryptoEngine();
    }
  }

  /**
   * The application's saga store, which counts the sweeps for compensating sagas that read it. One
   * application runs at a time: {@link #reset(boolean)} before each.
   */
  public static final class SweptSagaStore implements Supplier<SagaStore> {

    private static final AtomicLong SWEEPS = new AtomicLong();
    private static final AtomicInteger BUILT = new AtomicInteger();
    private static volatile boolean refusing;

    @Override
    public SagaStore get() {
      return new FaultInjectingSagaStore(new InMemorySagaStore()) {
        @Override
        public List<CompensatingSaga> findCompensating(
            SagaType sagaType, java.time.Instant updatedBefore, int limit) {
          SWEEPS.incrementAndGet();
          whileLeading(sagaType);
          return super.findCompensating(sagaType, updatedBefore, limit);
        }

        @Override
        public long countByStatus(SagaType sagaType, SagaStatus status) {
          SWEEPS.incrementAndGet();
          return super.countByStatus(sagaType, status);
        }

        // The builder of a sweeper compares the store with its runner's, once.
        @Override
        public Object storageIdentity() {
          if (refusing && calledByASweepersBuilder() && BUILT.incrementAndGet() > 1) {
            throw new IllegalStateException(REFUSAL);
          }
          return super.storageIdentity();
        }
      };
    }

    /** The message with which the store refuses to serve a second sweeper. */
    public static final String REFUSAL = "the store serves one sweeper";

    private static boolean calledByASweepersBuilder() {
      String builder = SagaCompensationRetrySweeper.class.getName() + "$Builder";
      return StackWalker.getInstance()
          .walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(builder)));
    }

    /** Takes {@link #SWEEP} under an observed leadership, and notes when the lease went away. */
    private static void whileLeading(SagaType sagaType) {
      SubscriptionLeadership leadership = observed;
      if (leadership == null) {
        return;
      }
      sweeping = true;
      try {
        Thread.sleep(SWEEP);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
      }
      var lease = SubscriptionName.of("saga-compensation-retry:" + sagaType.value());
      if (leadership.current(lease).isEmpty()) {
        leaseLost = true;
      }
      sweeping = false;
    }

    /** How long a sweep takes under an observed leadership. */
    private static final Duration SWEEP = Duration.ofMillis(500);

    private static volatile SubscriptionLeadership observed;
    private static volatile boolean sweeping;
    private static volatile boolean leaseLost;

    /**
     * From now on every sweep takes half a second and looks at its lease when it ends.
     *
     * @param leadership the application's leadership
     */
    public static void observe(SubscriptionLeadership leadership) {
      observed = leadership;
    }

    /** Whether a sweep is under way. */
    public static boolean sweeping() {
      return sweeping;
    }

    /** Whether a sweep has ended without the lease it runs under. */
    public static boolean leaseLost() {
      return leaseLost;
    }

    /** How often a sweeper has read the store since {@link #reset(boolean)}. */
    public static long sweeps() {
      return SWEEPS.get();
    }

    /**
     * Begins a new count.
     *
     * @param refuseASecondSweeper whether the store fails the construction of a second sweeper
     */
    public static void reset(boolean refuseASecondSweeper) {
      SWEEPS.set(0);
      BUILT.set(0);
      observed = null;
      sweeping = false;
      leaseLost = false;
      refusing = refuseASecondSweeper;
    }
  }

  /** A saga runner without a lease of its own, whose saga type is {@code parity-saga-1}. */
  public static final class FirstSweptSaga implements Supplier<SagaRunner<ContractSagaState>> {
    @Override
    public SagaRunner<ContractSagaState> get() {
      return sagaRunner("parity-saga-1");
    }
  }

  /** As {@link FirstSweptSaga}, for the saga type {@code parity-saga-2}. */
  public static final class SecondSweptSaga implements Supplier<SagaRunner<ContractSagaState>> {
    @Override
    public SagaRunner<ContractSagaState> get() {
      return sagaRunner("parity-saga-2");
    }
  }

  private static SagaRunner<ContractSagaState> sagaRunner(String sagaType) {
    var store = new InMemorySagaStore();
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
}
