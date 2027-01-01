package org.streamrune.e2e;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.postgres.LeaseBasedLeadership;
import org.streamrune.postgres.PostgresOffsetStore;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.ScheduledProjectionState;

/**
 * A scheduled projection whose leader cannot renew its lease between two fires: the standby takes
 * over at a later fire, and each event is processed once.
 */
class ScheduledLeaseOutageIT extends E2ETestBase {
  @Test
  void standbyTakesOverAfterRenewalsFailBetweenFires() {
    var name = ProjectionName.of("scheduled_outage");
    var key = SubscriptionName.of(name.value());
    var stream = StreamId.of(AggregateType.of("history"), AggregateId.of("42"));
    var offsets = new PostgresOffsetStore(dataSource);
    var processor = offsets.subscriptionCheckpoint().processor();
    var cut = new AtomicBoolean();
    var lost = new AtomicInteger();
    var seen = new CopyOnWriteArrayList<String>();
    var partial =
        (DataSource)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("getConnection") && cut.get()) {
                    lost.incrementAndGet();
                    throw new SQLTransientConnectionException("lease connection unavailable");
                  }
                  try {
                    return method.invoke(dataSource, args);
                  } catch (InvocationTargetException e) {
                    throw e.getCause();
                  }
                });
    var ttl = Duration.ofMillis(1200);
    var limit = Duration.ofSeconds(14);
    String cron = "*/2 * * * * *";
    try (var store = eventStore(dataSource);
        var leader = new LeaseBasedLeadership(partial, ttl);
        var other = new LeaseBasedLeadership(dataSource, ttl);
        var a =
            ScheduledProjectionRunner.builder()
                .eventStore(store)
                .offsetStore(offsets)
                .atomicProcessor(processor)
                .leadership(leader)
                .register(
                    name,
                    batch -> batch.forEach(e -> seen.add("A" + e.globalOffset().value())),
                    cron,
                    AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        var b =
            ScheduledProjectionRunner.builder()
                .eventStore(store)
                .offsetStore(offsets)
                .atomicProcessor(processor)
                .leadership(other)
                .register(
                    name,
                    batch -> batch.forEach(e -> seen.add("B" + e.globalOffset().value())),
                    cron,
                    AT_LEAST_ONCE_IDEMPOTENT)
                .build()) {
      appendCountEvents(store, stream, 0, 1, 1);
      a.start();
      await()
          .atMost(limit)
          .until(
              () ->
                  offsets.getLastOffset(name).value() == 1
                      && a.status().get(name).state() == ScheduledProjectionState.SLEEPING);
      var original = leader.current(key).orElseThrow();
      var first = a.status().get(name).lastFireAt();
      b.start();
      await().atMost(limit).until(() -> b.status().get(name).nextFireAt() != null);
      var due = b.status().get(name).nextFireAt();
      await()
          .atMost(limit)
          .until(
              () ->
                  a.status().get(name).lastFireAt().isAfter(first)
                      && a.status().get(name).state() == ScheduledProjectionState.SLEEPING
                      && b.status().get(name).nextFireAt().isAfter(due)
                      && b.status().get(name).state() == ScheduledProjectionState.SLEEPING);
      assertEquals(original, leader.current(key).orElseThrow());
      assertTrue(other.current(key).isEmpty());
      cut.set(true);
      try {
        await().atMost(limit).until(() -> lost.get() > 0 && leader.current(key).isEmpty());
        appendCountEvents(store, stream, 1, 2, 1);
        await().atMost(limit).until(() -> offsets.getLastOffset(name).value() == 2);
        assertTrue(other.current(key).orElseThrow().epoch() > original.epoch());
      } finally {
        cut.set(false);
      }
      appendCountEvents(store, stream, 2, 3, 1);
      await().atMost(limit).until(() -> offsets.getLastOffset(name).value() == 3);
      assertTrue(leader.current(key).isEmpty());
      assertEquals(List.of("A1", "B2", "B3"), seen);
    }
  }
}
