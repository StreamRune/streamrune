package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.RetentionSweeperTestAccess;
import org.streamrune.test.InMemoryEventStore;

/**
 * The context closes a retention sweeper twice: its lifecycle stops it, and the container destroys
 * the bean. A sweep that hangs must not hold the shutdown for two full waits.
 */
class HungSweepShutdownTest {

  /** Longer than the second that a later close waits at least, so two full waits stand out. */
  private static final Duration STOP_TIMEOUT = Duration.ofSeconds(4);

  /** A delete that does not return before the test releases it, whatever interrupts it. */
  private static int hang(CountDownLatch entered, CountDownLatch released) {
    entered.countDown();
    while (true) {
      try {
        released.await();
        return 0;
      } catch (InterruptedException _) {
        // Hung: an interrupt does not end it.
      }
    }
  }

  @Test
  void aHungSweepHoldsTheShutdownForLessThanTwoWaits() {
    var entered = new CountDownLatch(1);
    var released = new CountDownLatch(1);
    DeadLetterQueue queue = mock(DeadLetterQueue.class);
    when(queue.deleteOlderThan(any(), any())).thenAnswer(_ -> hang(entered, released));
    var types = SimpleEventTypeRegistry.builder().build();
    var closingSince = new AtomicLong();
    var hungSweeper = new AtomicReference<DeadLetterRetentionSweeper>();
    try {
      new ApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
          .withPropertyValues("streamrune.dead-letter.enabled=false")
          .withBean(DataSource.class, () -> mock(DataSource.class, RETURNS_DEEP_STUBS))
          .withBean(EventStore.class, () -> new InMemoryEventStore(types))
          .withBean(EventStoreFactory.class, SpringTestMocks::eventStoreFactoryReturningMockStore)
          .withBean(DeadLetterQueue.class, () -> queue)
          .run(
              context -> {
                var sweeper = context.getBean(DeadLetterRetentionSweeper.class);
                hungSweeper.set(sweeper);
                RetentionSweeperTestAccess.stopTimeout(sweeper, STOP_TIMEOUT);
                assertThat(entered.await(10, TimeUnit.SECONDS)).as("the sweep runs").isTrue();
                closingSince.set(System.nanoTime());
              });
      Duration shutdown = Duration.ofNanos(System.nanoTime() - closingSince.get());

      assertThat(shutdown).isBetween(STOP_TIMEOUT, STOP_TIMEOUT.multipliedBy(2));
      assertThat(hungSweeper.get().isAlive()).as("the sweep still hangs").isTrue();
    } finally {
      released.countDown();
    }
  }
}
