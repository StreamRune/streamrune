package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.SagaStepLockFixture.Opened;
import org.streamrune.runtime.SagaStepLockFixture.State;

/**
 * Two instances, one saga store, one lease: the compensation retry sweeper of the first one is
 * stopped, restarted, interrupted or dies at each point of its work while the second one stands by
 * and keeps asking for the lease. Whatever the point:
 *
 * <ul>
 *   <li>an instance holds the lease for as long as it compensates a saga, so no two compensations
 *       run at once;
 *   <li>every sweep thread gives the lease back exactly once, and an instance goes on;
 *   <li>every saga ends compensated, and each of its commands takes effect once.
 * </ul>
 *
 * <p>The instances share the rows, the events and the command inbox. Each has a saga runner with a
 * step lock of its own, as two processes have. The saga store refuses every call made on an
 * interrupted thread, as a JDBC call on a virtual thread fails.
 */
class SagaCompensationRetryHandoverTest {

  private static final int SAGAS = 5;
  private static final SubscriptionName LEASE =
      SubscriptionName.of(
          SagaCompensationRetrySweeper.CONSUMER_NAME_PREFIX + SagaStepLockFixture.TYPE.value());

  /** Where the first instance is when it happens. */
  private enum Point {
    SAMPLING_THE_GAUGES,
    ASKING_FOR_THE_LEASE,
    READING,
    BEFORE_A_COMMAND,
    AFTER_A_COMMAND,
    RECORDING;

    boolean isInACommand() {
      return this == BEFORE_A_COMMAND || this == AFTER_A_COMMAND;
    }

    boolean isUnderTheLease() {
      return this != SAMPLING_THE_GAUGES && this != ASKING_FOR_THE_LEASE;
    }
  }

  /** What happens there. */
  private enum Happening {
    CLOSE,
    CLOSE_THAT_GIVES_UP,
    CLOSE_FROM_INSIDE,
    CLOSE_FROM_INSIDE_WHILE_ANOTHER_WAITS,
    RESTART_FROM_INSIDE,
    ERROR,
    INTERRUPT_THAT_IS_NO_STOP;

    boolean endsTheInstance() {
      return this != RESTART_FROM_INSIDE && this != INTERRUPT_THAT_IS_NO_STOP;
    }
  }

  /** What a compensation command does with an interrupt. */
  private enum OnInterrupt {
    FAIL,
    GO_ON,
    SWALLOW_IT
  }

  private record Scenario(
      Point point, int occurrence, Happening happening, OnInterrupt onInterrupt) {}

  static Stream<Scenario> scenarios() {
    List<Scenario> all = new ArrayList<>();
    for (Point point : Point.values()) {
      for (int occurrence = 1; occurrence <= 2; occurrence++) {
        for (Happening happening : Happening.values()) {
          for (OnInterrupt onInterrupt : OnInterrupt.values()) {
            if (point.isInACommand() || onInterrupt == OnInterrupt.FAIL) {
              all.add(new Scenario(point, occurrence, happening, onInterrupt));
            }
          }
        }
      }
    }
    return all.stream();
  }

  private final SagaStepLockFixture shared = new SagaStepLockFixture();
  private final DeadLetterRetryRunnerTest.FakeSingleActiveLeadership lease =
      new DeadLetterRetryRunnerTest.FakeSingleActiveLeadership();
  private final AtomicInteger commandsRunning = new AtomicInteger();
  private final List<String> violations = new CopyOnWriteArrayList<>();
  private final AtomicInteger reached = new AtomicInteger();
  private final CountDownLatch happened = new CountDownLatch(1);
  private final Instance first = new Instance("first");
  private final Instance second = new Instance("second");
  private Scenario scenario;
  private volatile Thread closer;

  @AfterEach
  void closeTheBus() {
    shared.close();
  }

  @ParameterizedTest
  @MethodSource("scenarios")
  void noTwoInstancesCompensateAtOnce(Scenario scenario) {
    this.scenario = scenario;
    openStuckInCompensation();
    try {
      first.sweeper.start();
      LoopHarness.awaitThat(
          "the first instance leads or it happened",
          () -> first.leads() || happened.getCount() == 0);
      second.sweeper.start();
      LoopHarness.await("it happened", happened);
      if (scenario.happening.endsTheInstance()) {
        LoopHarness.awaitThat("the first instance ends", () -> !first.sweeper.isAlive());
      }
      LoopHarness.awaitThat("every saga is compensated", this::allCompensated);
      if (scenario.happening == Happening.RESTART_FROM_INSIDE) {
        LoopHarness.awaitThat("the restarted thread works", () -> first.threads.size() == 2);
      }
      if (closer != null) {
        LoopHarness.awaitEnd(closer);
      }

      first.sweeper.close();
      first.sweeper.close();
      second.sweeper.close();

      assertThat(first.sweeper.isStarted()).isFalse();
      assertThat(violations).isEmpty();
      assertThat(first.resignations).hasValue(first.threads.size());
      assertThat(second.resignations).hasValue(1);
      for (int order = 1; order <= SAGAS; order++) {
        assertThat(shared.storedOrder(String.valueOf(order)))
            .containsExactlyInAnyOrder("Reserved", "Released", "Refunded");
      }
    } finally {
      first.sweeper.close();
      second.sweeper.close();
    }
  }

  /** The first release of every saga has failed, and all of them are due for a re-drive. */
  private void openStuckInCompensation() {
    for (int order = 1; order <= SAGAS; order++) {
      shared.deliver(shared.append(new Opened(String.valueOf(order))));
    }
    shared.release.failure = () -> new IllegalStateException("the warehouse is down");
    shared.timeOut();
    shared.release.failure = null;
    for (int order = 1; order <= SAGAS; order++) {
      assertThat(shared.row(String.valueOf(order)).status()).isEqualTo(SagaStatus.COMPENSATING);
    }
    shared.clock.advance(Duration.ofMinutes(1));
  }

  private boolean allCompensated() {
    for (int order = 1; order <= SAGAS; order++) {
      if (shared.row(String.valueOf(order)).status() != SagaStatus.COMPENSATED) {
        return false;
      }
    }
    return true;
  }

  // --- the points ---

  private void reach(Instance instance, Point point) {
    if (instance == first
        && point == scenario.point
        && reached.incrementAndGet() == scenario.occurrence) {
      try {
        happen();
        if (point.isUnderTheLease()) {
          int soFar = second.attempts.get();
          spinUntil(() -> second.attempts.get() >= soFar + 3);
        }
      } finally {
        happened.countDown();
      }
      if (scenario.happening == Happening.ERROR) {
        throw new SagaStepLockFixture.ProcessDeath();
      }
    }
  }

  private void happen() {
    SagaCompensationRetrySweeper<State> sweeper = first.sweeper;
    switch (scenario.happening) {
      case CLOSE -> closeOutsideAndAwaitItsWait();
      case CLOSE_THAT_GIVES_UP -> {
        closer =
            Thread.ofPlatform()
                .start(
                    () -> {
                      Thread.currentThread().interrupt(); // ends the wait at once
                      sweeper.close();
                    });
        spinUntil(() -> !closer.isAlive());
      }
      case CLOSE_FROM_INSIDE -> sweeper.close();
      case CLOSE_FROM_INSIDE_WHILE_ANOTHER_WAITS -> {
        closeOutsideAndAwaitItsWait();
        sweeper.close();
      }
      case RESTART_FROM_INSIDE -> {
        sweeper.close();
        sweeper.start();
      }
      case ERROR -> {
        // Thrown once the other instance has asked for the lease.
      }
      case INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
    }
  }

  /** Returns once the close has asked for the stop and waits for this thread. */
  private void closeOutsideAndAwaitItsWait() {
    closer = Thread.ofPlatform().start(first.sweeper::close);
    spinUntil(() -> closer.getState() == Thread.State.TIMED_WAITING);
  }

  /** Waits on a thread that may be interrupted, and leaves its interrupt flag as it is. */
  private static void spinUntil(BooleanSupplier condition) {
    long deadline = System.nanoTime() + LoopHarness.LIMIT.toNanos();
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("the wait is over in time").isLessThan(deadline);
      Thread.yield();
    }
  }

  /** One process: its saga runner and sweeper, its view of the lease and its command bus. */
  private final class Instance implements SubscriptionLeadership {
    private final String name;
    private final SubscriptionLeadership view;
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger resignations = new AtomicInteger();

    /** The sweep threads that have worked. */
    private final Set<Thread> threads = ConcurrentHashMap.newKeySet();

    private final SagaCompensationRetrySweeper<State> sweeper;

    Instance(String name) {
      this.name = name;
      this.view = lease.viewFor(name);
      SagaStore store = store();
      this.sweeper =
          SagaCompensationRetrySweeper.<State>builder()
              .sagaRunner(
                  SagaRunner.<State>builder()
                      .decider(shared.saga)
                      .startWhen(event -> event.event() instanceof Opened)
                      .extractSagaId(
                          event -> SagaStepLockFixture.sagaOf(((Opened) event.event()).orderId()))
                      .correlateByEventData((_, _) -> Optional.empty())
                      .sagaStore(store)
                      .commandBus(new Bus())
                      .sagaDeadLetterStore(shared.deadLetters)
                      .clock(shared.clock)
                      .forwardFence(true)
                      .build())
              .sagaStore(store)
              .leadership(this)
              .metrics(new StreamRuneMetrics() {}) // else the gauges are not sampled
              .clock(shared.clock)
              .batchSize(2)
              .retryInterval(Duration.ofMillis(1))
              .build();
    }

    boolean leads() {
      return view.current(LEASE).isPresent();
    }

    private void requireTheLease(String when) {
      if (!leads()) {
        violations.add(name + " has lost the lease " + when);
      }
    }

    /** Runs the commands of this process on the bus both share. */
    private final class Bus implements CommandBus {

      @Override
      public <C extends Command> CommandResult execute(C command) {
        throw new AssertionError("a compensation command has a key");
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        if (commandsRunning.incrementAndGet() != 1) {
          violations.add(name + " runs " + command + " beside another compensation");
        }
        try {
          reach(Instance.this, Point.BEFORE_A_COMMAND);
          boolean interrupted = Thread.interrupted();
          if (interrupted && scenario.onInterrupt == OnInterrupt.FAIL) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("the connection was broken by the interrupt");
          }
          CommandResult result = shared.realBus.execute(command, key);
          if (interrupted && scenario.onInterrupt == OnInterrupt.GO_ON) {
            Thread.currentThread().interrupt();
          }
          reach(Instance.this, Point.AFTER_A_COMMAND);
          if (scenario.onInterrupt == OnInterrupt.SWALLOW_IT) {
            Thread.interrupted();
          }
          return result;
        } finally {
          requireTheLease("during " + command);
          commandsRunning.decrementAndGet();
        }
      }

      @Override
      public boolean supportsIdempotentExecution() {
        return true;
      }

      @Override
      public Object sagaFenceStorageIdentity() {
        return shared.realBus.sagaFenceStorageIdentity();
      }
    }

    private SagaStore store() {
      return (SagaStore)
          Proxy.newProxyInstance(
              SagaStore.class.getClassLoader(),
              new Class<?>[] {SagaStore.class},
              (_, method, args) -> {
                String call = method.getName();
                if (Thread.currentThread().isInterrupted()) {
                  throw new IllegalStateException(call + " on an interrupted thread");
                }
                switch (call) {
                  case "countByStatus" -> {
                    if (args[1] == SagaStatus.COMPENSATING) {
                      threads.add(Thread.currentThread());
                      reach(this, Point.SAMPLING_THE_GAUGES);
                    }
                  }
                  case "findCompensating" -> reach(this, Point.READING);
                  case "update" -> {
                    reach(this, Point.RECORDING);
                    requireTheLease("before it recorded " + args[0]);
                  }
                  default -> {
                    // Nothing happens there.
                  }
                }
                try {
                  return method.invoke(shared.sagaStore, args);
                } catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              });
    }

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      reach(this, Point.ASKING_FOR_THE_LEASE);
      Optional<Lease> answer = view.tryAcquire(consumerName);
      attempts.incrementAndGet();
      return answer;
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return view.current(consumerName);
    }

    @Override
    public void resign(SubscriptionName consumerName) {
      if (Thread.currentThread().isInterrupted()) {
        violations.add(name + " resigns on an interrupted thread");
      }
      resignations.incrementAndGet();
      view.resign(consumerName);
    }

    @Override
    public void close() {
      view.close();
    }
  }
}
