package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Two instances of the dead-letter retry runner on one {@code dead_letter_queue} and one lease row.
 * The first one is stopped, restarted, interrupted or dies in a replayed command; the second one
 * asks for the lease all the while and gets it once that command has ended, not before.
 *
 * <p>The lease lives far longer than a test, so a hand-over is a resign and never an expiry.
 */
@Testcontainers
@Timeout(120)
class DeadLetterRetryHandoverIT {

  private static final Duration LEASE_TTL = Duration.ofMinutes(10);
  private static final Duration LIMIT = Duration.ofSeconds(20);

  record Ship(String order) implements Command {}

  /** What happens to the first instance during its first replay. */
  enum Happening {
    CLOSE,
    CLOSE_THAT_GIVES_UP,
    CLOSE_FROM_INSIDE,
    RESTART_FROM_INSIDE,
    ERROR,
    INTERRUPT_THAT_IS_NO_STOP
  }

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  private static HikariDataSource pool;

  private final List<String> violations = new CopyOnWriteArrayList<>();
  private final List<String> effects = new CopyOnWriteArrayList<>();
  private final AtomicInteger replaysRunning = new AtomicInteger();
  private final AtomicBoolean happening = new AtomicBoolean(true);
  private final CountDownLatch happened = new CountDownLatch(1);
  private final Instance first = new Instance("first");
  private final Instance second = new Instance("second");
  private volatile Thread closer;

  @BeforeAll
  static void initSchema() {
    pool = new HikariDataSource();
    pool.setJdbcUrl(PG.getJdbcUrl());
    pool.setUsername(PG.getUsername());
    pool.setPassword(PG.getPassword());
    pool.setMaximumPoolSize(6);
    new PostgresEventStoreFactory(pool, SimpleEventTypeRegistry.builder().build()).create();
  }

  @AfterAll
  static void closePool() {
    pool.close();
  }

  @BeforeEach
  void clean() throws Exception {
    try (var connection = pool.getConnection();
        var statement = connection.createStatement()) {
      statement.execute("DELETE FROM dead_letter_queue");
    }
  }

  @AfterEach
  void stopBoth() {
    first.stop();
    second.stop();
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
    "INTERRUPT_THAT_IS_NO_STOP, false",
    "INTERRUPT_THAT_IS_NO_STOP, true"
  })
  void theOtherInstanceTakesOverOnceTheReplayHasEnded(Happening what, boolean theCommandFails) {
    for (int number = 1; number <= 4; number++) {
      publish("c" + number);
    }
    first.inTheReplay =
        () -> {
          happen(what);
          int soFar = second.refusals.get();
          spinUntil(() -> second.refusals.get() >= soFar + 3);
          happened.countDown();
          if (what == Happening.ERROR) {
            throw new AssertionError("a bug that is no exception");
          }
          if (theCommandFails) {
            throw new IllegalStateException("broken by the interrupt");
          }
        };
    first.runner.start();
    awaitUntil(first::leads);
    second.runner.start();
    awaitThat(happened);

    if (what != Happening.RESTART_FROM_INSIDE) {
      awaitUntil(() -> !first.runner.isRunning() && !first.leads());
      publish("c5");
      awaitUntil(() -> effects.contains("second c5"));
    } else {
      publish("c5");
    }
    awaitUntil(() -> new PostgresDeadLetterQueue(pool).countPending() == 0);
    first.runner.close();
    second.runner.close();

    assertThat(violations).isEmpty();
    assertThat(effects)
        .extracting(effect -> effect.split(" ")[1])
        .containsExactlyInAnyOrder("c1", "c2", "c3", "c4", "c5");
    assertThat(first.resignations).hasValue(what == Happening.RESTART_FROM_INSIDE ? 2 : 1);
    assertThat(second.resignations).hasValue(1);
  }

  private void happen(Happening what) {
    DeadLetterRetryRunner runner = first.runner;
    switch (what) {
      case CLOSE -> {
        closer = Thread.ofPlatform().start(runner::close);
        spinUntil(() -> closer.getState() == Thread.State.TIMED_WAITING);
      }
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
      case RESTART_FROM_INSIDE -> {
        runner.close();
        runner.start();
      }
      case ERROR -> {
        // Thrown by the command once the other instance has asked for the lease.
      }
      case INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
    }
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

  private static void publish(String id) {
    new PostgresDeadLetterQueue(pool)
        .publish(
            new DeadLetterQueue.DeadLetterPublishRequest(
                "{\"order\":\"" + id + "\"}",
                "Ship",
                CommandId.of(id),
                StreamId.of(AggregateType.of("order"), AggregateId.of(id)),
                "Err",
                "msg",
                1,
                Instant.now(),
                null,
                null,
                null,
                IdempotencyKey.of(id)));
  }

  /** One process: its runner, its lease service and its command bus. */
  private final class Instance implements SubscriptionLeadership {
    private final String name;
    private final LeaseBasedLeadership leases = new LeaseBasedLeadership(pool, LEASE_TTL);
    private final AtomicInteger refusals = new AtomicInteger();
    private final AtomicInteger resignations = new AtomicInteger();
    private final DeadLetterRetryRunner runner;
    private volatile Runnable inTheReplay = () -> {};

    Instance(String name) {
      this.name = name;
      CommandBus bus = mock(CommandBus.class);
      when(bus.supportsIdempotentExecution()).thenReturn(true);
      when(bus.execute(any(Command.class), any(IdempotencyKey.class)))
          .thenAnswer(
              call -> {
                replay(call.<IdempotencyKey>getArgument(1).value());
                return null;
              });
      this.runner =
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(new PostgresDeadLetterQueue(pool))
              .commandBus(bus)
              .objectMapper(new ObjectMapper())
              .policy(
                  new DeadLetterRetryPolicy(
                      3,
                      Duration.ZERO,
                      2.0,
                      false,
                      DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY))
              .commandTypeRegistry(
                  SimpleCommandTypeRegistry.builder().registerCommand(Ship.class).build())
              .inboxRetentionMaxAge(Duration.ZERO)
              .leadership(this)
              .batchSize(2)
              .pollInterval(Duration.ofMillis(5))
              .build();
    }

    private void replay(String id) {
      if (replaysRunning.incrementAndGet() != 1) {
        violations.add(name + " replays " + id + " beside another replay");
      }
      try {
        if (this == first && happening.compareAndSet(true, false)) {
          inTheReplay.run();
        }
        effects.add(name + " " + id);
      } finally {
        if (!leads()) {
          violations.add(name + " has lost the lease during the replay of " + id);
        }
        replaysRunning.decrementAndGet();
      }
    }

    boolean leads() {
      return leases.current(SubscriptionName.of("dead-letter-retry")).isPresent();
    }

    void stop() {
      runner.close();
      leases.close();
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
