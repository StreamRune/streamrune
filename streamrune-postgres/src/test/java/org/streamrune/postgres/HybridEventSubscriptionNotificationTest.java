package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * A notification of the push path wakes the polling thread of a hybrid subscription and does
 * nothing else: the polling thread reads and delivers, and a page that failed waits out its backoff
 * however many notifications arrive meanwhile. The notifications are driven by hand, on a
 * subscription that builds no LISTEN connection.
 */
class HybridEventSubscriptionNotificationTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Added.class).build();

  private static final String NAME = "order-fulfillment-saga";
  private static final Duration PATIENCE = Duration.ofSeconds(20);

  record Added(int n) implements DomainEvent {}

  private final InMemoryEventStore events = new InMemoryEventStore(TYPES);
  private final AtomicBoolean readFails = new AtomicBoolean();
  private final AtomicInteger reads = new AtomicInteger();
  private final AtomicReference<Thread> readingThread = new AtomicReference<>();
  private final FaultInjectingEventStore store =
      new FaultInjectingEventStore(events) {
        @Override
        public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
          reads.incrementAndGet();
          readingThread.set(Thread.currentThread());
          if (readFails.get()) {
            throw new UnknownEventTypeException("event type", "Refunded", List.of("Added"));
          }
          return super.readGlobalStream(afterOffset, maxCount);
        }
      };
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final SubscriptionHealthContributor contributor =
      new SubscriptionHealthContributor(events, offsets);
  private final List<Integer> delivered = new CopyOnWriteArrayList<>();
  private final AtomicInteger attempts = new AtomicInteger();
  private final List<Long> attemptedAt = new CopyOnWriteArrayList<>();
  private final AtomicReference<HybridEventSubscription> started = new AtomicReference<>();
  private final AtomicReference<Thread> deliveringThread = new AtomicReference<>();
  private HybridEventSubscription subscription;
  private HikariDataSource deadPool;

  @AfterEach
  void closeEverything() {
    if (subscription != null) {
      subscription.close();
    }
    if (deadPool != null) {
      deadPool.close();
    }
  }

  @Test
  void aNotificationWakesTheIdlePollingThread_whichDeliversThePage() {
    subscription = started(Duration.ofHours(1), page -> {});
    awaitIdle();

    append(1);
    subscription.onNotificationReceived();

    await().atMost(PATIENCE).until(() -> delivered.equals(List.of(1)));
    assertThat(deliveringThread.get()).isNotSameAs(Thread.currentThread());
    assertThat(deliveringThread.get().getName()).isEqualTo("streamrune-poll-" + NAME);
  }

  @Test
  void aNotificationReadsNothingOnTheNotifyingThread() {
    subscription = started(Duration.ofHours(1), page -> {});
    awaitIdle();
    int readsBefore = reads.get();
    readFails.set(true);

    subscription.onNotificationReceived();

    // The polling thread, once woken, makes the read that fails; the notification itself throws
    // nothing to the LISTEN loop.
    await().atMost(PATIENCE).until(() -> reads.get() == readsBefore + 1);
    assertThat(readingThread.get()).isNotSameAs(Thread.currentThread());
  }

  @Test
  void notificationsDuringTheFailureBackoffDeliverNothing() throws Exception {
    append(1);
    subscription =
        started(
            Duration.ofHours(1),
            page -> {
              throw new IllegalStateException("the downstream refuses");
            });
    await().atMost(PATIENCE).until(() -> attempts.get() == 1);
    awaitBackoff();

    for (int i = 0; i < 50; i++) {
      append(2 + i);
      subscription.onNotificationReceived();
    }
    Thread.sleep(300);

    assertThat(attempts).hasValue(1);
    assertThat(entry().orElseThrow().errorCount()).isEqualTo(1);
  }

  /**
   * The event is appended and notified by the page that fails, on the polling thread, so the
   * notification is pending for the whole backoff whatever the load of the host; the wait is
   * measured on the polling thread, from the failing attempt to the retry.
   */
  @Test
  void anEventNotifiedByTheFailingPageIsDeliveredByTheRetryThatEndsTheBackoff() {
    AtomicBoolean failing = new AtomicBoolean(true);
    append(1);
    subscription =
        started(
            Duration.ofMillis(400),
            page -> {
              if (failing.getAndSet(false)) {
                append(2);
                started.get().onNotificationReceived();
                throw new IllegalStateException("the downstream refuses once");
              }
            });

    await().atMost(PATIENCE).until(() -> delivered.equals(List.of(1, 2)));
    assertThat(attempts).hasValue(2);
    assertThat(TimeUnit.NANOSECONDS.toMillis(attemptedAt.get(1) - attemptedAt.get(0)))
        .as(
            "the retry waits for the whole backoff, at least half the polling interval, though a"
                + " notification is pending")
        .isGreaterThanOrEqualTo(200);
  }

  @Test
  void aReadThatFailsIsCountedInTheHybridsHealth_andTheNextReadThatSucceedsEndsIt() {
    readFails.set(true);
    subscription = started(Duration.ofMillis(50), page -> {});

    await()
        .atMost(PATIENCE)
        .untilAsserted(
            () -> {
              SubscriptionHealth health = entry().orElseThrow();
              assertThat(health.errorCount()).isGreaterThanOrEqualTo(2);
              assertThat(health.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
            });
    assertThat(subscription.consecutiveReadFailures()).isPositive();

    readFails.set(false);

    await()
        .atMost(PATIENCE)
        .untilAsserted(
            () -> {
              SubscriptionHealth health = entry().orElseThrow();
              assertThat(health.errorCount()).isZero();
              assertThat(health.status()).isEqualTo(SubscriptionHealth.Status.UP);
            });
  }

  /**
   * A projection whose live subscription is a factory-built hybrid: a batch that fails is retried
   * at the subscription's backoff pace, so steady notifications do not run the runner's count of
   * consecutive errors up to its halt.
   */
  @Test
  void aFactoryBuiltHybridProjection_doesNotCountANotificationAsAnotherFailedBatch() {
    AtomicReference<HybridEventSubscription> live = new AtomicReference<>();
    AtomicInteger batches = new AtomicInteger();
    var runner =
        org.streamrune.runtime.ContinuousProjectionRunner.builder()
            .atomicProcessor(
                org.streamrune.core.projection.AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(store)
            .offsetStore(offsets)
            .fetchSize(10)
            .batchSize(10)
            .subscriptionConfig(new SubscriptionConfig(false, Duration.ofHours(1), Duration.ZERO))
            .errorStrategy(org.streamrune.core.projection.ProjectionErrorStrategy.HALT)
            .subscriptionFactory(
                (name, listener, readPoisonBound, checkpoints) -> {
                  HybridEventSubscription hybrid =
                      HybridEventSubscription.builder()
                          .subscriptionName(SubscriptionName.of(name.value()))
                          .dataSource(deadPool())
                          .eventStore(store)
                          .offsetStore(checkpoints)
                          .listener(listener)
                          .config(new SubscriptionConfig(false, Duration.ofHours(1), Duration.ZERO))
                          .readPoisonBound(readPoisonBound)
                          .build();
                  live.set(hybrid);
                  return hybrid;
                })
            .build();
    org.streamrune.core.types.ProjectionName projection =
        org.streamrune.core.types.ProjectionName.of("order-summary");
    Thread thread =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    runner.run(
                        projection,
                        events -> {
                          batches.incrementAndGet();
                          throw new IllegalStateException("the read model refuses");
                        },
                        org.streamrune.core.projection.ProjectionDeliveryMode
                            .AT_LEAST_ONCE_IDEMPOTENT);
                  } catch (RuntimeException _) {
                    // a halt ends the run; the assertions below say whether it happened
                  }
                });
    try {
      await().atMost(PATIENCE).until(() -> live.get() != null && live.get().isRunning());
      append(1);
      live.get().onNotificationReceived();
      await().atMost(PATIENCE).until(() -> batches.get() == 1);

      for (int i = 0; i < 60; i++) {
        live.get().onNotificationReceived();
      }
      await().pollDelay(Duration.ofMillis(300)).atMost(PATIENCE).until(() -> true);

      assertThat(batches).hasValue(1);
      assertThat(runner.state()).isEqualTo(org.streamrune.runtime.ProjectionState.LIVE);
    } finally {
      runner.close();
      try {
        thread.join(10_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private HybridEventSubscription started(Duration interval, EventListener listener) {
    HybridEventSubscription built =
        HybridEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(NAME))
            .dataSource(deadPool())
            .eventStore(store)
            .offsetStore(offsets)
            .listener(
                page -> {
                  attemptedAt.add(System.nanoTime());
                  attempts.incrementAndGet();
                  deliveringThread.set(Thread.currentThread());
                  listener.onEvents(page);
                  page.forEach(e -> delivered.add(((Added) e.event()).n()));
                })
            .config(new SubscriptionConfig(false, interval, Duration.ZERO))
            .healthContributor(contributor)
            .build();
    started.set(built);
    built.start();
    return built;
  }

  /** Waits until the polling thread has read once and waits for its next poll. */
  private void awaitIdle() {
    await().atMost(PATIENCE).until(() -> reads.get() >= 1 && pollThreadWaits());
  }

  /** Waits until the polling thread sleeps its failure backoff. */
  private void awaitBackoff() {
    await().atMost(PATIENCE).until(this::pollThreadWaits);
  }

  private boolean pollThreadWaits() {
    Thread thread = readingThread.get();
    return thread != null
        && (thread.getState() == Thread.State.TIMED_WAITING
            || thread.getState() == Thread.State.WAITING);
  }

  private Optional<SubscriptionHealth> entry() {
    return contributor.health().stream().filter(h -> NAME.equals(h.name().value())).findFirst();
  }

  private void append(int n) {
    StreamId stream = StreamId.of(AggregateType.of("order"), AggregateId.of("o-" + n));
    events.append(
        stream,
        List.of(
            new EventEnvelope(
                GlobalOffset.of(n),
                stream,
                new Version(1),
                new EventType("Added"),
                new Added(n),
                new EventMetadata(
                    EventId.of("evt_" + n),
                    CommandId.of("cmd_" + n),
                    null,
                    CorrelationId.of("corr"),
                    null,
                    null,
                    Instant.now()))),
        Version.initial());
  }

  private DataSource deadPool() {
    var config = new HikariConfig();
    config.setJdbcUrl("jdbc:postgresql://127.0.0.1:1/nowhere");
    config.setUsername("nobody");
    config.setPassword("nothing");
    config.setInitializationFailTimeout(-1);
    config.setMaximumPoolSize(1);
    deadPool = new HikariDataSource(config);
    return deadPool;
  }
}
