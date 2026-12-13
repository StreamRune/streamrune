package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.ContinuousProjectionRunner;
import org.streamrune.runtime.ProjectionState;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.test.EventStoreFixture;

/**
 * A projection whose reads of the event stream fail on a SQLite event store, while its continuous
 * runner catches up and in the drains of a scheduled one: the stored event carries a newer schema
 * version than this replica's upcaster chain reaches, a failure the runners retry without a bound
 * (a replica of the previous release during a rolling deployment). The projection's health entry
 * reads {@code DEGRADED} with the failed reads in {@code errorCount}, and {@code UP} with none once
 * the event can be read.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class SqliteProjectionReadFailureHealthTest {

  record Placed(String id) implements DomainEvent {}

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Placed.class).build();
  private static final ProjectionName ORDERS = ProjectionName.of("orders");

  @TempDir Path dir;

  private Path file;
  private SqliteDatabase database;
  private EventStore store;
  private OffsetStore offsets;
  private SubscriptionHealthContributor contributor;

  @BeforeEach
  void storeWithAnEventOfANewerSchema() throws SQLException {
    file = dir.resolve("events.db");
    database = SqliteDatabase.open(TestDatabases.dataSource(file));
    store = new SqliteEventStoreFactory(database, TYPES).create();
    offsets = new SqliteOffsetStore(database);
    contributor = new SubscriptionHealthContributor(store, offsets, 100);
    StreamId stream = StreamId.of(AggregateType.of("order"), AggregateId.of("o-1"));
    store.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream, Version.initial(), TYPES.eventTypeOf(Placed.class), new Placed("o-1"))),
        Version.initial());
    execute("UPDATE event_stream SET schema_version = 2 WHERE global_offset = 1");
  }

  @AfterEach
  void closeDatabase() {
    database.close();
  }

  @Test
  void aCatchUpThatCannotReadTheNextEvent_readsDegraded_untilTheEventCanBeRead() throws Exception {
    AtomicInteger delivered = new AtomicInteger();
    ContinuousProjectionRunner runner =
        ContinuousProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(store)
            .offsetStore(offsets)
            .healthContributor(contributor)
            .build();
    Thread thread =
        Thread.ofVirtual()
            .start(
                () ->
                    runner.run(
                        ORDERS,
                        events -> delivered.addAndGet(events.size()),
                        AT_LEAST_ONCE_IDEMPOTENT));
    try {
      SubscriptionHealth failing = awaitDegradedByFailedReads();
      assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
      assertThat(failing.lag()).isEqualTo(1);

      execute("UPDATE event_stream SET schema_version = 1 WHERE global_offset = 1");

      awaitUpWithoutErrors();
      eventually(runner::state, ProjectionState.LIVE::equals, "the runner to go live");
      assertThat(delivered).hasValue(1);
    } finally {
      runner.close();
      thread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  void aScheduledDrainThatCannotReadTheNextEvent_readsDegraded_untilTheEventCanBeRead()
      throws Exception {
    AtomicInteger delivered = new AtomicInteger();
    ScheduledProjectionRunner runner =
        ScheduledProjectionRunner.builder()
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .eventStore(store)
            .offsetStore(offsets)
            .healthContributor(contributor)
            .register(
                ORDERS,
                events -> delivered.addAndGet(events.size()),
                "* * * * * *",
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT)
            .build();
    runner.start();
    try {
      SubscriptionHealth failing = awaitDegradedByFailedReads();
      assertThat(failing.lag()).isEqualTo(1);
      assertThat(runner.status().get(ORDERS).lastError()).contains("schema_version 2");

      execute("UPDATE event_stream SET schema_version = 1 WHERE global_offset = 1");

      awaitUpWithoutErrors();
      assertThat(delivered).hasValue(1);
    } finally {
      runner.stop();
    }
  }

  /** Waits until the entry counts failed reads, then until it counts more of them. */
  private SubscriptionHealth awaitDegradedByFailedReads() throws InterruptedException {
    SubscriptionHealth first =
        eventually(
            this::health,
            h -> h != null && h.errorCount() > 0,
            "a failed read in the health entry");
    assertThat(first.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
    SubscriptionHealth later =
        eventually(
            this::health,
            h -> h.errorCount() > first.errorCount(),
            "another failed read in the health entry");
    assertThat(later.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
    return later;
  }

  private void awaitUpWithoutErrors() throws InterruptedException {
    SubscriptionHealth health =
        eventually(
            this::health,
            h -> h != null && h.status() == SubscriptionHealth.Status.UP && h.lag() == 0,
            "the health entry to read UP at the head");
    assertThat(health.errorCount()).isZero();
    assertThat(health.lag()).isZero();
  }

  /** Samples {@code sample} every 20 ms until {@code done} holds, for at most 20 seconds. */
  private static <T> T eventually(Supplier<T> sample, Predicate<T> done, String what)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    T last = sample.get();
    while (!done.test(last)) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out waiting for " + what + "; last sample: " + last);
      }
      Thread.sleep(20);
      last = sample.get();
    }
    return last;
  }

  /** The projection's health entry; {@code null} until the runner registered it. */
  private SubscriptionHealth health() {
    return contributor.health().stream()
        .filter(h -> h.name().value().equals(ORDERS.value()))
        .findFirst()
        .orElse(null);
  }

  private void execute(String sql) throws SQLException {
    try (Connection conn = TestDatabases.dataSource(file).getConnection();
        Statement st = conn.createStatement()) {
      st.execute(sql);
    }
  }
}
