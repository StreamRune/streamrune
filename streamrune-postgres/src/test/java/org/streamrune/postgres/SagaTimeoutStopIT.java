package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.postgres.SagaFenceNodes.Node;
import org.streamrune.postgres.SagaFenceNodes.Opened;
import org.streamrune.postgres.SagaFenceNodes.ProcessDeath;
import org.streamrune.postgres.SagaFenceNodes.Refund;
import org.streamrune.postgres.SagaFenceNodes.Release;
import org.streamrune.postgres.SagaFenceNodes.State;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A timeout runner over PostgreSQL that is stopped, restarted, interrupted or dies during a
 * compensation command, right before the command's transaction or right after its commit, with its
 * claims on the poll thread and on four workers. An interrupt that is no stop reaches the
 * statements in flight, as on any virtual thread; a stop cuts no compensation short. Every deadline
 * is claimed once, and each command takes effect once.
 */
@Testcontainers
@Timeout(120)
class SagaTimeoutStopIT {

  private static final Duration LIMIT = Duration.ofSeconds(20);
  private static final int SAGAS = 6;

  /** What happens during the first command, on its thread unless the name says otherwise. */
  private enum Happening {
    CLOSE_ELSEWHERE,
    CLOSE_ELSEWHERE_THAT_GIVES_UP,
    CLOSE,
    CLOSE_WHILE_ANOTHER_WAITS,
    RESTART,
    ERROR,
    INTERRUPT_THAT_IS_NO_STOP,
    INTERRUPT_OF_THE_POLL_THREAD;

    boolean isAStop() {
      return switch (this) {
        case ERROR, INTERRUPT_THAT_IS_NO_STOP, INTERRUPT_OF_THE_POLL_THREAD -> false;
        default -> true;
      };
    }
  }

  private record Scenario(int workers, Happening happening, boolean afterTheCommit) {}

  static Stream<Scenario> scenarios() {
    List<Scenario> all = new ArrayList<>();
    for (int workers : new int[] {1, 4}) {
      for (Happening happening : Happening.values()) {
        all.add(new Scenario(workers, happening, false));
        all.add(new Scenario(workers, happening, true));
      }
    }
    return all.stream();
  }

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("saga_timeout_stop");

  private static HikariDataSource pool;

  private final List<String> violations = new CopyOnWriteArrayList<>();
  private final AtomicBoolean toHappen = new AtomicBoolean(true);
  private final CountDownLatch happened = new CountDownLatch(1);
  private final AtomicInteger commandsRunning = new AtomicInteger();
  private final Set<String> ordersInACommand = ConcurrentHashMap.newKeySet();
  private final Map<Object, AtomicInteger> claims = new ConcurrentHashMap<>();
  private final SagaFenceNodes nodes = new SagaFenceNodes(pool);
  private final Node node = nodes.node("only", pool);
  private Scenario scenario;
  private SagaTimeoutRunner<State> runner;
  private volatile Thread closer;
  private volatile Thread pollThread;

  @BeforeAll
  static void initSchema() {
    pool = new HikariDataSource();
    pool.setJdbcUrl(PG.getJdbcUrl());
    pool.setUsername(PG.getUsername());
    pool.setPassword(PG.getPassword());
    pool.setMaximumPoolSize(10);
    new PostgresEventStoreFactory(pool, SagaFenceNodes.REGISTRY).create();
  }

  @AfterAll
  static void closePool() {
    pool.close();
  }

  @BeforeEach
  void openSagas() throws Exception {
    nodes.clean();
    for (int order = 1; order <= SAGAS; order++) {
      node.deliver(nodes.append(new Opened(String.valueOf(order))));
    }
    // Past the deadline of every row the case writes, so a compensation cut short is due again.
    nodes.clock.setInstant(Instant.now().plus(SagaFenceNodes.TIMEOUT).plus(Duration.ofMinutes(10)));
  }

  @AfterEach
  void closeTheNode() {
    if (runner != null) {
      runner.close();
    }
    nodes.closeAll();
  }

  @ParameterizedTest
  @MethodSource("scenarios")
  void everyDeadlineIsEnforcedOnce(Scenario scenario) {
    this.scenario = scenario;
    runner = runner();
    runner.start();
    awaitThat(happened);
    awaitUntil(() -> allCompensated() || !runner.isAlive());
    if (closer != null) {
      awaitUntil(() -> !closer.isAlive());
    }
    boolean alive = runner.isAlive();
    switch (scenario.happening) {
      case CLOSE_ELSEWHERE, CLOSE, CLOSE_WHILE_ANOTHER_WAITS ->
          check(!runner.isStarted(), "started after the stop");
      case CLOSE_ELSEWHERE_THAT_GIVES_UP, ERROR ->
          check(runner.isStarted() && !alive, "not started and dead");
      case RESTART -> check(alive, "dead after a restart");
      case INTERRUPT_THAT_IS_NO_STOP, INTERRUPT_OF_THE_POLL_THREAD ->
          check(runner.isStarted(), "stopped by nobody");
    }
    runner.close();
    check(!runner.isStarted(), "started after a close");
    check(commandsRunning.get() == 0, "at work after a close");
    if (scenario.happening.isAStop()) {
      check(!anyLeftInCompensation(), "a stop has cut a compensation short");
    }
    if (!allCompensated()) {
      runner.start();
      awaitUntil(this::allCompensated);
      runner.close();
    }

    for (int order = 1; order <= SAGAS; order++) {
      assertThat(nodes.storedOrder(String.valueOf(order)))
          .containsExactlyInAnyOrder("Reserved", "Released", "Refunded");
    }
    claims.forEach((saga, n) -> check(n.get() == 1, saga + " claimed more than once"));
    assertThat(violations).isEmpty();
  }

  private void check(boolean holds, String otherwise) {
    if (!holds) {
      violations.add(otherwise);
    }
  }

  private boolean anyLeftInCompensation() {
    for (int order = 1; order <= SAGAS; order++) {
      if (nodes.status(String.valueOf(order)) == SagaStatus.COMPENSATING) {
        return true;
      }
    }
    return false;
  }

  private boolean allCompensated() {
    for (int order = 1; order <= SAGAS; order++) {
      if (nodes.status(String.valueOf(order)) != SagaStatus.COMPENSATED) {
        return false;
      }
    }
    return true;
  }

  private void happen() {
    if (!toHappen.compareAndSet(true, false)) {
      return;
    }
    try {
      switch (scenario.happening) {
        case CLOSE_ELSEWHERE -> closeElsewhereAndAwaitItsWait();
        case CLOSE_ELSEWHERE_THAT_GIVES_UP -> {
          closer =
              Thread.ofPlatform()
                  .start(
                      () -> {
                        Thread.currentThread().interrupt(); // ends the wait at once
                        runner.close();
                      });
          spinUntil(() -> !closer.isAlive());
          check(runner.isStarted() && runner.isAlive(), "stopped while a claim hangs");
        }
        case CLOSE -> closeHere();
        case CLOSE_WHILE_ANOTHER_WAITS -> {
          closeElsewhereAndAwaitItsWait();
          closeHere();
        }
        case RESTART -> {
          closeHere();
          runner.start();
        }
        case ERROR -> {
          // Thrown below.
        }
        case INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
        case INTERRUPT_OF_THE_POLL_THREAD -> pollThread.interrupt();
      }
    } catch (RuntimeException | AssertionError e) {
      violations.add("it could not happen: " + e);
    } finally {
      happened.countDown();
    }
    if (scenario.happening == Happening.ERROR) {
      throw new ProcessDeath();
    }
  }

  private void closeHere() {
    runner.close();
    check(!runner.isStarted(), "started after a close from inside");
  }

  /** Returns once the close has asked for the stop and waits for the poll thread. */
  private void closeElsewhereAndAwaitItsWait() {
    closer = Thread.ofPlatform().start(runner::close);
    spinUntil(() -> closer.getState() == Thread.State.TIMED_WAITING);
  }

  /** The {@link Error} that ends a poll thread here is part of the test and ends no wait. */
  private static void awaitUntil(Callable<Boolean> condition) {
    await()
        .dontCatchUncaughtExceptions()
        .atMost(LIMIT)
        .pollDelay(Duration.ZERO)
        .pollInterval(Duration.ofMillis(5))
        .until(condition);
  }

  private static void awaitThat(CountDownLatch latch) {
    try {
      assertThat(latch.await(LIMIT.toSeconds(), TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException interrupted) {
      throw new AssertionError("nobody interrupts this thread", interrupted);
    }
  }

  /** Waits on a thread that may be interrupted, and leaves its interrupt flag as it is. */
  private static void spinUntil(BooleanSupplier condition) {
    long deadline = System.nanoTime() + LIMIT.toNanos();
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("the wait is over in time").isLessThan(deadline);
      Thread.yield();
    }
  }

  private SagaTimeoutRunner<State> runner() {
    SagaStore store = countingStore();
    var bus = new Bus();
    return SagaTimeoutRunner.<State>builder()
        .decider(node.saga)
        .sagaStore(store)
        .commandBus(bus)
        .clock(nodes.clock)
        .sagaRunner(
            SagaRunner.<State>builder()
                .decider(node.saga)
                .startWhen(event -> event.event() instanceof Opened)
                .extractSagaId(event -> SagaFenceNodes.sagaOf(((Opened) event.event()).orderId()))
                .correlateByEventData((_, _) -> Optional.empty())
                .sagaStore(store)
                .commandBus(bus)
                .sagaDeadLetterStore(new PostgresSagaDeadLetterStore(pool))
                .clock(nodes.clock)
                .parallelism(scenario.workers)
                .build())
        .batchSize(SAGAS - 1) // more than one worker takes, and a second batch
        .pollInterval(Duration.ofMillis(5))
        .build();
  }

  /** The node's store, with a record of the claims and of the thread that polls. */
  private SagaStore countingStore() {
    return (SagaStore)
        Proxy.newProxyInstance(
            SagaStore.class.getClassLoader(),
            new Class<?>[] {SagaStore.class},
            (_, method, args) -> {
              String call = method.getName();
              if ("findTimedOut".equals(call)) {
                check(commandsRunning.get() == 0, "a poll beside the claims of another one");
                pollThread = Thread.currentThread();
              }
              Object result;
              try {
                result = method.invoke(node.sagaStore, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
              if ("claimCompensating".equals(call)) {
                claims.computeIfAbsent(args[0], _ -> new AtomicInteger()).incrementAndGet();
              }
              return result;
            });
  }

  private final class Bus implements CommandBus {

    @Override
    public <C extends Command> CommandResult execute(C command) {
      throw new AssertionError("a compensation command has a key");
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      String order =
          switch (command) {
            case Release release -> release.orderId();
            case Refund refund -> refund.orderId();
            default -> throw new AssertionError("no compensation: " + command);
          };
      check(ordersInACommand.add(order), "two compensations of order " + order + " at once");
      commandsRunning.incrementAndGet();
      try {
        if (!scenario.afterTheCommit) {
          happen();
        }
        CommandResult result = node.realBus.execute(command, key);
        if (scenario.afterTheCommit) {
          happen();
        }
        return result;
      } finally {
        commandsRunning.decrementAndGet();
        ordersInACommand.remove(order);
      }
    }

    @Override
    public boolean supportsIdempotentExecution() {
      return true;
    }

    @Override
    public Object sagaFenceStorageIdentity() {
      return node.realBus.sagaFenceStorageIdentity();
    }
  }
}
