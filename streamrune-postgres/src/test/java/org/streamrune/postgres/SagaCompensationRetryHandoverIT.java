package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.postgres.SagaFenceNodes.Node;
import org.streamrune.postgres.SagaFenceNodes.Opened;
import org.streamrune.postgres.SagaFenceNodes.ProcessDeath;
import org.streamrune.postgres.SagaFenceNodes.State;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Two processes with a compensation retry sweeper each, on one {@code saga_state} and one lease
 * row. The first sweeper is stopped, restarted, interrupted or dies in a compensation command; the
 * second one asks for the lease all the while and gets it once that command has ended, not before.
 * An interrupt reaches the statements of the command, as on any virtual thread.
 *
 * <p>The lease lives far longer than a test, so a hand-over is a resign and never an expiry.
 */
@Testcontainers
@Timeout(120)
class SagaCompensationRetryHandoverIT {

  private static final Duration LEASE_TTL = Duration.ofMinutes(10);
  private static final Duration LIMIT = Duration.ofSeconds(20);
  private static final int SAGAS = 4;
  private static final SubscriptionName LEASE =
      SubscriptionName.of("saga-compensation-retry:" + SagaFenceNodes.TYPE.value());

  /** What happens to the first instance during its first compensation command. */
  enum Happening {
    CLOSE,
    CLOSE_THAT_GIVES_UP,
    CLOSE_FROM_INSIDE,
    RESTART_FROM_INSIDE,
    ERROR,
    INTERRUPT_THAT_IS_NO_STOP
  }

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("saga_retry_handover");

  private static HikariDataSource pool;

  private final List<String> violations = new CopyOnWriteArrayList<>();
  private final AtomicInteger commandsRunning = new AtomicInteger();
  private final AtomicBoolean happening = new AtomicBoolean(true);
  private final CountDownLatch happened = new CountDownLatch(1);
  private final SagaFenceNodes nodes = new SagaFenceNodes(pool);
  private final Instance first = new Instance("first");
  private final Instance second = new Instance("second");
  private volatile Thread closer;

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
  void openStuckInCompensation() throws Exception {
    nodes.clean();
    for (int order = 1; order <= SAGAS; order++) {
      first.node.deliver(nodes.append(new Opened(String.valueOf(order))));
    }
    first.node.release.failure = () -> new IllegalStateException("the warehouse is down");
    nodes.timeOut(first.node);
    first.node.release.failure = null;
    assertThat(sagasThatAre(SagaStatus.COMPENSATING)).isEqualTo(SAGAS);
    nodes.clock.setInstant(Instant.now().plus(Duration.ofMinutes(1)));
  }

  @AfterEach
  void stopBoth() {
    first.stop();
    second.stop();
    nodes.closeAll();
  }

  @ParameterizedTest
  @CsvSource({
    "CLOSE, false",
    "CLOSE, true",
    "CLOSE_THAT_GIVES_UP, false",
    "CLOSE_THAT_GIVES_UP, true",
    "CLOSE_FROM_INSIDE, false",
    "CLOSE_FROM_INSIDE, true",
    "RESTART_FROM_INSIDE, false",
    "RESTART_FROM_INSIDE, true",
    "ERROR, false",
    "ERROR, true",
    "INTERRUPT_THAT_IS_NO_STOP, false",
    "INTERRUPT_THAT_IS_NO_STOP, true"
  })
  void theOtherInstanceTakesOverOnceTheCommandHasEnded(Happening what, boolean afterItsCommit) {
    first.inTheCommand =
        () -> {
          happen(what);
          int soFar = second.refusals.get();
          spinUntil(() -> second.refusals.get() >= soFar + 3);
          happened.countDown();
          if (what == Happening.ERROR) {
            throw new ProcessDeath();
          }
        };
    first.afterTheCommit = afterItsCommit;
    first.sweeper.start();
    awaitUntil(first::leads);
    second.sweeper.start();
    awaitThat(happened);

    if (what == Happening.RESTART_FROM_INSIDE) {
      awaitUntil(() -> first.resignations.get() == 1);
    } else {
      awaitUntil(() -> !first.sweeper.isAlive() && !first.leads());
      awaitUntil(second::leads);
    }
    awaitUntil(() -> sagasThatAre(SagaStatus.COMPENSATED) == SAGAS);
    first.sweeper.close();
    second.sweeper.close();

    assertThat(violations).isEmpty();
    for (int order = 1; order <= SAGAS; order++) {
      assertThat(nodes.storedOrder(String.valueOf(order)))
          .containsExactlyInAnyOrder("Reserved", "Released", "Refunded");
    }
    assertThat(first.resignations).hasValue(what == Happening.RESTART_FROM_INSIDE ? 2 : 1);
    assertThat(second.resignations).hasValue(1);
  }

  private int sagasThatAre(SagaStatus status) {
    int count = 0;
    for (int order = 1; order <= SAGAS; order++) {
      if (nodes.status(String.valueOf(order)) == status) {
        count++;
      }
    }
    return count;
  }

  private void happen(Happening what) {
    SagaCompensationRetrySweeper<State> sweeper = first.sweeper;
    switch (what) {
      case CLOSE -> {
        closer = Thread.ofPlatform().start(sweeper::close);
        spinUntil(() -> closer.getState() == Thread.State.TIMED_WAITING);
      }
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
      case RESTART_FROM_INSIDE -> {
        sweeper.close();
        sweeper.start();
      }
      case ERROR -> {
        // Thrown by the command once the other instance has asked for the lease.
      }
      case INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
    }
  }

  /** The {@link Error} that ends a sweep thread here is part of the test and ends no wait. */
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

  /** One process: its stores and command bus, its lease service and its sweeper. */
  private final class Instance implements SubscriptionLeadership, CommandBus {
    private final String name;
    private final Node node;
    private final LeaseBasedLeadership leases = new LeaseBasedLeadership(pool, LEASE_TTL);
    private final AtomicInteger refusals = new AtomicInteger();
    private final AtomicInteger resignations = new AtomicInteger();
    private final SagaCompensationRetrySweeper<State> sweeper;
    private volatile Runnable inTheCommand = () -> {};
    private volatile boolean afterTheCommit;

    Instance(String name) {
      this.name = name;
      this.node = nodes.node(name, pool);
      this.sweeper =
          SagaCompensationRetrySweeper.<State>builder()
              .sagaRunner(
                  SagaRunner.<State>builder()
                      .decider(node.saga)
                      .startWhen(event -> event.event() instanceof Opened)
                      .extractSagaId(
                          event -> SagaFenceNodes.sagaOf(((Opened) event.event()).orderId()))
                      .correlateByEventData((_, _) -> Optional.empty())
                      .sagaStore(node.sagaStore)
                      .commandBus(this)
                      .sagaDeadLetterStore(new PostgresSagaDeadLetterStore(pool))
                      .clock(nodes.clock)
                      .forwardFence(true)
                      .build())
              .sagaStore(node.sagaStore)
              .leadership(this)
              .clock(nodes.clock)
              .batchSize(2)
              .retryInterval(Duration.ofMillis(5))
              .build();
    }

    boolean leads() {
      return leases.current(LEASE).isPresent();
    }

    void stop() {
      sweeper.close();
      leases.close();
    }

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
        boolean here = this == first && happening.compareAndSet(true, false);
        if (here && !afterTheCommit) {
          inTheCommand.run();
        }
        CommandResult result = node.realBus.execute(command, key);
        if (here && afterTheCommit) {
          inTheCommand.run();
        }
        return result;
      } finally {
        if (!leads()) {
          violations.add(name + " has lost the lease during " + command);
        }
        commandsRunning.decrementAndGet();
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

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      Optional<Lease> answer = leases.tryAcquire(consumerName);
      if (answer.isEmpty()) {
        refusals.incrementAndGet();
      }
      return answer;
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return leases.current(consumerName);
    }

    @Override
    public void resign(SubscriptionName consumerName) {
      resignations.incrementAndGet();
      leases.resign(consumerName);
    }

    @Override
    public void close() {
      leases.close();
    }
  }
}
