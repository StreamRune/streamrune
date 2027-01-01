package org.streamrune.e2e;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.postgres.LeaseBasedLeadership;
import org.streamrune.postgres.PostgresOffsetStore;
import org.streamrune.postgres.PostgresProjectionDeadLetterStore;
import org.streamrune.runtime.ContinuousProjectionRunner;
import org.streamrune.runtime.ProjectionState;

/**
 * A live batch whose failure is being settled while its lease passes to the next term of the same
 * runner. It must not skip or dead-letter the event, move the checkpoint or halt the projection:
 * the runner reads the event again under the next lease.
 *
 * <p>{@code lookup} holds the batch in its look at the lease, {@code message} in the message of its
 * exception after that look, and {@code live} there too until the next term has processed the
 * event.
 */
class LateDecisionIT extends E2ETestBase {
  static void hold(CountDownLatch latch) {
    try {
      assertTrue(latch.await(20, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "SKIP,lookup",
    "DLQ,lookup",
    "HALT,lookup",
    "SKIP,message",
    "DLQ,message",
    "HALT,message",
    "SKIP,live",
    "DLQ,live",
    "HALT,live"
  })
  void oldDecisionCannotAffectTheNextTerm(ProjectionErrorStrategy strategy, String pauseAt)
      throws Exception {
    var name = ProjectionName.of("late_" + strategy.name().toLowerCase() + "_" + pauseAt);
    var stream = StreamId.of(AggregateType.of("history"), AggregateId.of("42"));
    var offsets = new PostgresOffsetStore(dataSource);
    var real = offsets.subscriptionCheckpoint().processor();
    var dlq = new PostgresProjectionDeadLetterStore(dataSource);
    var failed = new AtomicInteger();
    int tries = strategy == ProjectionErrorStrategy.HALT ? 50 : 1;
    var looked = new AtomicBoolean();
    var paused = new CountDownLatch(1);
    var resume = new CountDownLatch(1);
    var takeover = new CountDownLatch(1);
    var allowStamp = new CountDownLatch(1);
    var first = new AtomicReference<EventListener>();
    var old = new AtomicReference<Thread>();
    var applied = new AtomicInteger();
    var realLeases = new LeaseBasedLeadership(dataSource, Duration.ofSeconds(10));
    var requested = new AtomicReference<SubscriptionName>();
    var leadership =
        new SubscriptionLeadership() {
          @Override
          public Optional<Lease> tryAcquire(SubscriptionName n) {
            requested.set(n);
            return realLeases.tryAcquire(n);
          }

          @Override
          public void resign(SubscriptionName n) {
            realLeases.resign(n);
          }

          @Override
          public void close() {
            realLeases.close();
          }

          @Override
          public Optional<Lease> current(SubscriptionName n) {
            var answer = realLeases.current(n);
            if (Thread.currentThread() == old.get()
                && failed.get() == tries
                && looked.compareAndSet(false, true)
                && pauseAt.equals("lookup")) {
              paused.countDown();
              hold(resume);
            }
            return answer;
          }
        };
    var processor =
        new AtomicBatchProcessor() {
          public boolean fencesCheckpoint() {
            return true;
          }

          public void stampFencingEpoch(ProjectionName p, long epoch) {
            if (epoch == 2) {
              takeover.countDown();
              hold(allowStamp);
            }
            real.stampFencingEpoch(p, epoch);
          }

          public void executeAtomically(
              ProjectionName p,
              List<EventEnvelope> events,
              GlobalOffset to,
              long epoch,
              ProjectionUpdater update,
              OffsetStore store) {
            real.executeAtomically(p, events, to, epoch, update, store);
          }
        };
    try (leadership;
        var store = eventStore(dataSource);
        var runner =
            ContinuousProjectionRunner.builder()
                .eventStore(store)
                .offsetStore(offsets)
                .atomicProcessor(processor)
                .errorStrategy(strategy)
                .deadLetterStore(dlq)
                .leadership(leadership)
                .subscriptionConfig(fastConfig())
                .batchSize(1)
                .fetchSize(1)
                .subscriptionFactory(
                    (p, l, b, c) -> {
                      first.compareAndSet(null, l);
                      return new EventSubscription() {
                        public void start() {}

                        public boolean isRunning() {
                          return true;
                        }

                        public void close() {}
                      };
                    })
                .build()) {
      appendCountEvents(store, stream, 0, 1, 5);
      var worker =
          Thread.ofVirtual()
              .start(
                  () ->
                      runner.run(
                          name,
                          batch -> {
                            if (batch.getLast().globalOffset().value() != 6) return;
                            if (Thread.currentThread() != old.get()) {
                              applied.incrementAndGet();
                              return;
                            }
                            failed.incrementAndGet();
                            throw new IllegalArgumentException("projection failed") {
                              @Override
                              public String getMessage() {
                                if (looked.get()
                                    && !pauseAt.equals("lookup")
                                    && Thread.currentThread() == old.get()) {
                                  paused.countDown();
                                  hold(resume);
                                }
                                return super.getMessage();
                              }
                            };
                          },
                          AT_LEAST_ONCE_IDEMPOTENT));
      try {
        await().atMost(Duration.ofSeconds(10)).until(() -> first.get() != null);
        appendCountEvents(store, stream, 5, 6, 1);
        var page = store.readGlobalStream(GlobalOffset.of(5), 1);
        var delivery =
            Thread.ofVirtual()
                .start(
                    () -> {
                      old.set(Thread.currentThread());
                      for (int i = 0; i < tries; i++) {
                        try {
                          first.get().onEvents(page);
                        } catch (RuntimeException expected) {
                        }
                      }
                    });
        hold(paused);
        assertEquals(5, offsets.getLastOffset(name).value());
        leadership.resign(requested.get());
        hold(takeover);
        boolean live = pauseAt.equals("live");
        if (live) {
          allowStamp.countDown();
          await().atMost(Duration.ofSeconds(8)).until(() -> runner.state() == ProjectionState.LIVE);
        }
        resume.countDown();
        assertTrue(delivery.join(Duration.ofSeconds(8)));
        long beforeStamp = offsets.getLastOffset(name).value();
        allowStamp.countDown();
        await()
            .atMost(Duration.ofSeconds(8))
            .until(
                () ->
                    runner.state() == ProjectionState.ERROR
                        || runner.state() == ProjectionState.LIVE
                        || !worker.isAlive());
        String observed =
            strategy
                + " "
                + pauseAt
                + " beforeStamp="
                + beforeStamp
                + " applied="
                + applied
                + " dlq="
                + dlq.read(name, 10).size()
                + " state="
                + runner.state();
        assertEquals(1, applied.get(), observed);
        assertEquals(live ? 6 : 5, beforeStamp, observed);
        assertTrue(dlq.read(name, 10).isEmpty(), observed);
        assertEquals(6, offsets.getLastOffset(name).value(), observed);
        assertEquals(ProjectionState.LIVE, runner.state(), observed);
      } finally {
        resume.countDown();
        allowStamp.countDown();
      }
    }
  }
}
