package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.test.InMemoryDeadLetterQueue;

/**
 * Two instances, one queue, one lease: the first one is stopped, restarted, interrupted or dies at
 * each point of its work while the second one stands by and keeps asking for the lease. Whatever
 * the point:
 *
 * <ul>
 *   <li>an instance holds the lease for as long as a command it replays runs, so no two replays run
 *       at once;
 *   <li>every poll thread gives the lease back exactly once, and an instance goes on;
 *   <li>a command takes effect twice only when its thread died before the first replay was
 *       recorded.
 * </ul>
 *
 * <p>The queue refuses every call made on an interrupted thread, as a JDBC call on a virtual thread
 * fails.
 */
class DeadLetterRetryHandoverTest {

  /** Where the first instance is when it happens. */
  private enum Point {
    CHECKING_THE_NAMES,
    ASKING_FOR_THE_LEASE,
    READING,
    BEFORE_THE_EFFECT,
    AFTER_THE_EFFECT,
    RECORDING;

    boolean isInTheCommand() {
      return this == BEFORE_THE_EFFECT || this == AFTER_THE_EFFECT;
    }

    boolean isUnderTheLease() {
      return this != CHECKING_THE_NAMES && this != ASKING_FOR_THE_LEASE;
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

  /** What the replayed command does with an interrupt. */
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
      int occurrences = point == Point.CHECKING_THE_NAMES ? 1 : 2;
      for (int occurrence = 1; occurrence <= occurrences; occurrence++) {
        for (Happening happening : Happening.values()) {
          for (OnInterrupt onInterrupt : OnInterrupt.values()) {
            if (point.isInTheCommand() || onInterrupt == OnInterrupt.FAIL) {
              all.add(new Scenario(point, occurrence, happening, onInterrupt));
            }
          }
        }
      }
    }
    return all.stream();
  }

  private final InMemoryDeadLetterQueue entries = new InMemoryDeadLetterQueue();
  private final DeadLetterRetryRunnerTest.FakeSingleActiveLeadership lease =
      new DeadLetterRetryRunnerTest.FakeSingleActiveLeadership();
  private final AtomicInteger replaysRunning = new AtomicInteger();
  private final List<String> violations = new CopyOnWriteArrayList<>();
  private final List<String> effects = new CopyOnWriteArrayList<>();
  private final AtomicInteger reached = new AtomicInteger();
  private final CountDownLatch happened = new CountDownLatch(1);
  private final Instance first = new Instance("first");
  private final Instance second = new Instance("second");
  private Scenario scenario;
  private volatile Thread closer;

  @ParameterizedTest
  @MethodSource("scenarios")
  void noTwoInstancesReplayAtOnce(Scenario scenario) {
    this.scenario = scenario;
    for (int number = 1; number <= 5; number++) {
      publish("c" + number);
    }
    try {
      first.runner.start();
      LoopHarness.awaitThat(
          "the first instance leads or it happened",
          () -> first.leads() || happened.getCount() == 0);
      second.runner.start();
      LoopHarness.await("it happened", happened);
      if (scenario.happening.endsTheInstance()) {
        LoopHarness.awaitThat("the first instance ends", () -> !first.runner.isRunning());
      }
      publish("c6");
      LoopHarness.awaitThat("every entry is replayed", () -> entries.all().isEmpty());
      if (closer != null) {
        LoopHarness.awaitEnd(closer);
      }

      first.runner.close();
      first.runner.close();
      second.runner.close();

      assertThat(first.runner.isStarted()).isFalse();
      assertThat(violations).isEmpty();
      assertThat(first.resignations).hasValue(first.threads.size());
      assertThat(second.resignations).hasValue(1);
      assertThat(Set.copyOf(effects)).hasSize(6);
      boolean oneIsRepeated =
          scenario.happening == Happening.ERROR
              && (scenario.point == Point.AFTER_THE_EFFECT || scenario.point == Point.RECORDING);
      assertThat(effects).hasSize(oneIsRepeated ? 7 : 6);
    } finally {
      first.runner.close();
      second.runner.close();
    }
  }

  private void publish(String id) {
    LoopHarness.publishDeadLetter(entries, id, IdempotencyKey.of(id));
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
        throw new AssertionError("a bug that is no exception");
      }
    }
  }

  private void happen() {
    DeadLetterRetryRunner runner = first.runner;
    switch (scenario.happening) {
      case CLOSE -> closeOutsideAndAwaitItsWait();
      case CLOSE_THAT_GIVES_UP -> {
        closer =
            Thread.ofPlatform()
                .start(
                    () -> {
                      Thread.currentThread().interrupt(); // ends the wait at once
                      runner.close();
                    });
        spinUntil(() -> !closer.isAlive());
      }
      case CLOSE_FROM_INSIDE -> runner.close();
      case CLOSE_FROM_INSIDE_WHILE_ANOTHER_WAITS -> {
        closeOutsideAndAwaitItsWait();
        runner.close();
      }
      case RESTART_FROM_INSIDE -> {
        runner.close();
        runner.start();
      }
      case ERROR -> {
        // Thrown once the other instance has asked for the lease.
      }
      case INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
    }
  }

  /** Returns once the close has asked for the stop and waits for this thread. */
  private void closeOutsideAndAwaitItsWait() {
    closer = Thread.ofPlatform().start(first.runner::close);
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

  /** One process: its runner, its view of the lease and its command bus. */
  private final class Instance implements SubscriptionLeadership {
    private final String name;
    private final SubscriptionLeadership view;
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger resignations = new AtomicInteger();

    /** The poll threads that have worked. */
    private final Set<Thread> threads = ConcurrentHashMap.newKeySet();

    private final DeadLetterRetryRunner runner;

    Instance(String name) {
      this.name = name;
      this.view = lease.viewFor(name);
      CommandBus bus = mock(CommandBus.class);
      when(bus.supportsIdempotentExecution()).thenReturn(true);
      when(bus.execute(any(Command.class), any(IdempotencyKey.class)))
          .thenAnswer(
              call -> {
                replay(call.<IdempotencyKey>getArgument(1).value());
                return null;
              });
      this.runner =
          LoopHarness.deadLetterRunner(queue(), bus)
              .leadership(this)
              .batchSize(2)
              .pollInterval(Duration.ofMillis(1))
              .build();
    }

    boolean leads() {
      return view.current(DeadLetterRetryRunner.CONSUMER_NAME).isPresent();
    }

    private void replay(String id) {
      if (replaysRunning.incrementAndGet() != 1) {
        violations.add(name + " replays " + id + " beside another replay");
      }
      try {
        reach(this, Point.BEFORE_THE_EFFECT);
        obeyTheInterrupt();
        effects.add(id);
        reach(this, Point.AFTER_THE_EFFECT);
        if (scenario.onInterrupt == OnInterrupt.SWALLOW_IT) {
          Thread.interrupted();
        }
      } finally {
        if (!leads()) {
          violations.add(name + " has lost the lease during the replay of " + id);
        }
        replaysRunning.decrementAndGet();
      }
    }

    private void obeyTheInterrupt() {
      switch (scenario.onInterrupt) {
        case FAIL -> {
          if (Thread.currentThread().isInterrupted()) {
            throw new IllegalStateException("the connection was broken by the interrupt");
          }
        }
        case SWALLOW_IT -> Thread.interrupted();
        case GO_ON -> {
          // The flag stays set, and the command takes effect.
        }
      }
    }

    private DeadLetterQueue queue() {
      return (DeadLetterQueue)
          Proxy.newProxyInstance(
              DeadLetterQueue.class.getClassLoader(),
              new Class<?>[] {DeadLetterQueue.class},
              (_, method, args) -> {
                String call = method.getName();
                if (Thread.currentThread().isInterrupted()) {
                  if (call.equals("discard") || call.equals("updateAttempts")) {
                    violations.add(name + " records an outcome on an interrupted thread");
                  }
                  throw new IllegalStateException(call + " on an interrupted thread");
                }
                switch (call) {
                  case "storedCommandTypes" -> {
                    threads.add(Thread.currentThread());
                    reach(this, Point.CHECKING_THE_NAMES);
                  }
                  case "readRetryable" -> reach(this, Point.READING);
                  case "discard" -> reach(this, Point.RECORDING);
                  default -> {
                    // Nothing happens there.
                  }
                }
                try {
                  return method.invoke(entries, args);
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
