package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.RetentionSweeperTestAccess;

/**
 * The context closes a retention sweeper twice: the lifecycle stops it, and the container destroys
 * the bean. A sweep that hangs must not hold the shutdown for two full waits.
 */
class HungSweepShutdownTest {

  private static final String SPEC = "hung-sweep-shutdown";

  /** Longer than the second that a later close waits at least, so two full waits stand out. */
  private static final Duration STOP_TIMEOUT = Duration.ofSeconds(4);

  private static final CountDownLatch ENTERED = new CountDownLatch(1);
  private static final CountDownLatch RELEASED = new CountDownLatch(1);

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
  void aHungSweepHoldsTheShutdownForLessThanTwoWaits() throws Exception {
    try {
      long closingSince;
      DeadLetterRetentionSweeper sweeper;
      try (var context = ApplicationContext.run(Map.of("spec.name", SPEC))) {
        sweeper = context.getBean(DeadLetterRetentionSweeper.class);
        RetentionSweeperTestAccess.stopTimeout(sweeper, STOP_TIMEOUT);
        assertThat(ENTERED.await(10, TimeUnit.SECONDS)).as("the sweep runs").isTrue();
        closingSince = System.nanoTime();
      }
      Duration shutdown = Duration.ofNanos(System.nanoTime() - closingSince);

      assertThat(shutdown).isBetween(STOP_TIMEOUT, STOP_TIMEOUT.multipliedBy(2));
      assertThat(sweeper.isAlive()).as("the sweep still hangs").isTrue();
    } finally {
      RELEASED.countDown();
    }
  }

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class HungQueue {

    @Singleton
    DeadLetterQueue deadLetterQueue() {
      DeadLetterQueue queue = mock(DeadLetterQueue.class);
      when(queue.deleteOlderThan(any(), any())).thenAnswer(_ -> hang(ENTERED, RELEASED));
      return queue;
    }
  }
}
