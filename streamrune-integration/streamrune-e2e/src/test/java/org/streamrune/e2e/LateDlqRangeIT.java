package org.streamrune.e2e;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.postgres.JdbcProjectionRepository;
import org.streamrune.postgres.LeaseBasedLeadership;
import org.streamrune.postgres.PostgresOffsetStore;
import org.streamrune.postgres.PostgresProjectionDeadLetterStore;
import org.streamrune.postgres.PostgresReadModelCheckpoints;
import org.streamrune.runtime.ContinuousProjectionRunner;
import org.streamrune.runtime.ProjectionDeadLetterReplayer;
import org.streamrune.runtime.ProjectionState;

/**
 * A leader that loses its lease while it writes a dead letter finishes the write after the next
 * leader has given up a longer batch from the same offset and moved the checkpoint past it. The
 * entry keeps the longer range, so a replay finds every event the checkpoint has passed.
 */
class LateDlqRangeIT extends E2ETestBase {
  enum Case {
    OFFSET,
    TX,
    TX_SUCCESS
  }

  @ParameterizedTest
  @EnumSource(Case.class)
  void aShorterRangeWrittenLate_keepsTheEventsTheNextLeaderHasPassed(Case scenario)
      throws Exception {
    boolean tx = scenario != Case.OFFSET;
    boolean success = scenario == Case.TX_SUCCESS;
    var mode = tx ? ProjectionDeliveryMode.TRANSACTIONAL_LOCAL : AT_LEAST_ONCE_IDEMPOTENT;
    var name = ProjectionName.of("late_dlq_range_" + scenario.name().toLowerCase());
    var key = SubscriptionName.of(name.value());
    var stream = StreamId.of(AggregateType.of("history"), AggregateId.of("42"));
    OffsetStore offsets =
        tx ? new PostgresReadModelCheckpoints(dataSource) : new PostgresOffsetStore(dataSource);
    var repo = new JdbcProjectionRepository(dataSource);
    var processor = tx ? repo : offsets.subscriptionCheckpoint().processor();
    var counter = new OffsetCountingProjection(name);
    var dlq = new PostgresProjectionDeadLetterStore(dataSource);
    var entered = new CountDownLatch(1);
    var resume = new CountDownLatch(1);
    var offline = new AtomicBoolean();
    var ttl = Duration.ofMillis(1500);
    var limit = Duration.ofSeconds(12);
    try (var store = eventStore(dataSource);
        var leaseA =
            new LeaseBasedLeadership(
                beforeConnection(
                    () -> {
                      if (offline.get())
                        throw new SQLTransientConnectionException("renewal unavailable");
                    }),
                ttl);
        var leaseB = new LeaseBasedLeadership(dataSource, ttl)) {
      var slow =
          new PostgresProjectionDeadLetterStore(
              beforeConnection(
                  () -> {
                    if (Thread.currentThread().getName().equals("old-runner")) {
                      entered.countDown();
                      assertTrue(resume.await(30, TimeUnit.SECONDS));
                    }
                  }));
      Projection fail =
          new Projection() {
            public void process(List<EventEnvelope> batch) {
              throw new IllegalArgumentException("bad first event");
            }

            public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
              process(batch);
            }

            public boolean writesThroughRepository() {
              return tx;
            }
          };
      try (var a =
              ContinuousProjectionRunner.builder()
                  .eventStore(store)
                  .offsetStore(offsets)
                  .atomicProcessor(processor)
                  .batchSize(2)
                  .fetchSize(2)
                  .leadership(leaseA)
                  .deadLetterStore(slow)
                  .errorStrategy(ProjectionErrorStrategy.DLQ)
                  .subscriptionConfig(fastConfig())
                  .build();
          var b =
              ContinuousProjectionRunner.builder()
                  .eventStore(store)
                  .offsetStore(offsets)
                  .atomicProcessor(processor)
                  .batchSize(2)
                  .fetchSize(2)
                  .leadership(leaseB)
                  .deadLetterStore(dlq)
                  .errorStrategy(ProjectionErrorStrategy.DLQ)
                  .subscriptionConfig(fastConfig())
                  .build()) {
        appendCountEvents(store, stream, 0, 1, 1);
        Thread.ofVirtual().name("old-runner").start(() -> a.run(name, fail, mode));
        try {
          assertTrue(entered.await(10, TimeUnit.SECONDS));
          long firstEpoch = leaseA.current(key).orElseThrow().epoch();
          assertEquals(0, offsets.getLastOffset(name).value());
          assertTrue(dlq.read(name, 10).isEmpty());
          offline.set(true);
          appendCountEvents(store, stream, 1, 2, 1);
          Thread.ofVirtual().start(() -> b.run(name, success ? counter : fail, mode));
          await().atMost(limit).until(() -> b.state() == ProjectionState.LIVE);
          assertTrue(leaseB.current(key).orElseThrow().epoch() > firstEpoch);
          assertTrue(leaseA.current(key).isEmpty());
          assertEquals(2, offsets.getLastOffset(name).value());
          if (success) {
            assertTrue(dlq.read(name, 10).isEmpty());
            assertEquals(1, repo.findById(name, "1", AppliedRow.class).orElseThrow().applyCount());
            assertEquals(1, repo.findById(name, "2", AppliedRow.class).orElseThrow().applyCount());
          } else {
            assertEquals(2, dlq.read(name, 10).getFirst().toOffset().value());
          }
          resume.countDown();
          await().atMost(limit).until(() -> a.state() == ProjectionState.STANDBY);
        } finally {
          resume.countDown();
          offline.set(false);
        }
      }
      var entries = dlq.read(name, 10);
      var seen = new ArrayList<Long>();
      Projection recover = batch -> batch.forEach(e -> seen.add(e.globalOffset().value()));
      var replayer = new ProjectionDeadLetterReplayer(store, dlq, processor);
      var result =
          processor.serializesReplay()
              ? replayer.replay(name, tx ? counter : recover, mode, 10)
              : replayer.replayWithRunnerStopped(name, recover, 10);
      if (tx) {
        for (long offset : List.of(1L, 2L)) {
          int applied =
              repo.findById(name, Long.toString(offset), AppliedRow.class)
                  .map(AppliedRow::applyCount)
                  .orElse(0);
          for (int i = 0; i < applied; i++) seen.add(offset);
        }
      }
      String observed =
          scenario
              + " checkpoint="
              + offsets.getLastOffset(name).value()
              + " ranges="
              + entries.stream()
                  .map(e -> e.fromOffset().value() + ".." + e.toOffset().value())
                  .toList()
              + " applications="
              + seen
              + " result="
              + result
              + " left="
              + dlq.read(name, 10).size();
      // Replay is at least once. The counter makes repeated calls visible in the success control.
      if (success) assertTrue(seen.containsAll(List.of(1L, 2L)), observed);
      else assertEquals(List.of(1L, 2L), seen, observed);
    }
  }

  interface Step {
    void run() throws Exception;
  }

  private static DataSource beforeConnection(Step step) {
    return (DataSource)
        Proxy.newProxyInstance(
            LateDlqRangeIT.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              if (method.getName().equals("getConnection")) step.run();
              try {
                return method.invoke(dataSource, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }
}
