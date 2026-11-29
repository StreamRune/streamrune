package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.StopSignal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.saga.SagaDeadLetterStore;

/**
 * A retention sweeper's {@code close()} returns only after a sweep in flight returned: whoever
 * closes the store's database after the sweeper (an integration closing the backend's stores at
 * shutdown) must not race a sweep, which on SQLite would write after the instance guard was
 * released.
 */
class RetentionSweeperCloseTest {

  private static final Duration TICK = Duration.ofHours(1);
  private static final Duration ENABLED = Duration.ofDays(7);
  private static final Clock CLOCK = Clock.systemUTC();

  /** The close wait of the stop cases: a purge that misses the stop fails them in seconds. */
  private static final long JOIN_TIMEOUT_MS = 5_000;

  /** A delete that signals it began, then ignores interrupts until released, then records it. */
  private static final class SlowDelete {
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean finished = new AtomicBoolean();

    Answer<Integer> answer() {
      return invocation -> {
        entered.countDown();
        boolean interrupted = false;
        while (true) {
          try {
            if (release.await(10, TimeUnit.SECONDS)) {
              break;
            }
          } catch (InterruptedException _) {
            // A JDBC call does not stop on an interrupt either: keep going until released, and
            // leave the interrupt pending, as a native call does.
            interrupted = true;
          }
        }
        finished.set(true);
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
        return 0;
      };
    }
  }

  private static void assertCloseWaitsForTheSweep(RetentionSweeper sweeper, SlowDelete delete)
      throws Exception {
    sweeper.start();
    assertThat(delete.entered.await(5, TimeUnit.SECONDS)).as("the first sweep began").isTrue();
    Thread releaser =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    Thread.sleep(200);
                  } catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                  }
                  delete.release.countDown();
                });
    sweeper.close();
    assertThat(delete.finished).as("close() returned after the sweep in flight").isTrue();
    assertThat(sweeper.isAlive()).isFalse();
    releaser.join();
  }

  @Test
  void inboxSweeperCloseWaitsForTheSweepInFlight() throws Exception {
    var delete = new SlowDelete();
    var inbox = mock(CommandInbox.class);
    when(inbox.deleteProcessedBefore(any(), any())).thenAnswer(delete.answer());
    assertCloseWaitsForTheSweep(
        new InboxRetentionSweeper(inbox, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP), delete);
  }

  @Test
  void sagaDeadLetterSweeperCloseWaitsForTheSweepInFlight() throws Exception {
    var delete = new SlowDelete();
    var store = mock(SagaDeadLetterStore.class);
    when(store.deleteOlderThan(any(), any())).thenAnswer(delete.answer());
    assertCloseWaitsForTheSweep(
        new SagaDeadLetterRetentionSweeper(store, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP),
        delete);
  }

  @Test
  void outboxSweeperCloseWaitsForTheSweepInFlight() throws Exception {
    var delete = new SlowDelete();
    var store = mock(OutboxStore.class);
    when(store.deleteDelivered(any(), any())).thenAnswer(delete.answer());
    assertCloseWaitsForTheSweep(
        new OutboxRetentionSweeper(store, ENABLED, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP),
        delete);
  }

  @Test
  void deadLetterSweeperCloseWaitsForTheSweepInFlight() throws Exception {
    var delete = new SlowDelete();
    var queue = mock(DeadLetterQueue.class);
    when(queue.deleteOlderThan(any(), any())).thenAnswer(delete.answer());
    assertCloseWaitsForTheSweep(
        new DeadLetterRetentionSweeper(queue, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP),
        delete);
  }

  /**
   * A purge that never runs out of rows, as a store's batched retention delete over a large
   * backlog, and stops only when the sweep's {@link StopSignal} asks. Its second batch holds until
   * the test releases it, swallowing every interrupt meanwhile and clearing the flag, as a
   * connection pool does that catches the interrupt while it waits for a connection and retries.
   * Every later batch is short, and the purge gives up after {@link #RUNAWAY} batches, so a purge
   * that misses the stop ends anyway.
   */
  private static final class EndlessPurge {
    static final int RUNAWAY = 200;

    final CountDownLatch inSecondBatch = new CountDownLatch(1);
    final CountDownLatch releaseSecondBatch = new CountDownLatch(1);
    final AtomicInteger batches = new AtomicInteger();
    final AtomicBoolean returned = new AtomicBoolean();

    Answer<Integer> answer() {
      return invocation -> {
        StopSignal stop = invocation.getArgument(1);
        int deleted = 0;
        while (!stop.stopRequested() && batches.get() < RUNAWAY) {
          if (batches.incrementAndGet() == 2) {
            inSecondBatch.countDown();
            awaitIgnoringInterrupts(releaseSecondBatch);
          } else {
            Thread.sleep(1);
          }
          deleted += 1000;
        }
        returned.set(true);
        return deleted;
      };
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
      while (true) {
        try {
          if (latch.await(10, TimeUnit.SECONDS)) {
            return;
          }
        } catch (InterruptedException _) {
          // Swallowed, flag cleared: the pool retries the connection wait.
        }
      }
    }
  }

  /**
   * Closes {@code sweeper} while its purge is in its second batch and releases that batch only once
   * {@code close()} has released the sweep thread, so the purge's next stop check runs after the
   * close: it must start no third batch, and {@code close()} must return once the second batch
   * does.
   */
  private static void assertCloseStopsThePurgeAfterTheBatchInFlight(
      RetentionSweeper sweeper, EndlessPurge purge, Runnable lowerJoinTimeout) throws Exception {
    lowerJoinTimeout.run();
    sweeper.start();
    assertThat(purge.inSecondBatch.await(5, TimeUnit.SECONDS)).as("the purge runs").isTrue();
    Thread releaser =
        Thread.ofVirtual()
            .start(
                () -> {
                  // isStarted() turns false the moment close() clears the sweep thread.
                  while (sweeper.isStarted()) {
                    try {
                      Thread.sleep(1);
                    } catch (InterruptedException _) {
                      Thread.currentThread().interrupt();
                      return;
                    }
                  }
                  purge.releaseSecondBatch.countDown();
                });

    sweeper.close();

    releaser.join(5_000);
    assertThat(purge.returned).as("the purge returned before close() did").isTrue();
    assertThat(purge.batches).as("no batch starts after the one in flight").hasValue(2);
    assertThat(sweeper.isAlive()).isFalse();
  }

  @Test
  void inboxSweeperCloseStopsALongPurgeAfterTheBatchInFlight() throws Exception {
    var purge = new EndlessPurge();
    var inbox = mock(CommandInbox.class);
    when(inbox.deleteProcessedBefore(any(), any())).thenAnswer(purge.answer());
    var sweeper = new InboxRetentionSweeper(inbox, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP);
    assertCloseStopsThePurgeAfterTheBatchInFlight(
        sweeper, purge, () -> sweeper.closeJoinTimeoutMs(JOIN_TIMEOUT_MS));
  }

  @Test
  void sagaDeadLetterSweeperCloseStopsALongPurgeAfterTheBatchInFlight() throws Exception {
    var purge = new EndlessPurge();
    var store = mock(SagaDeadLetterStore.class);
    when(store.deleteOlderThan(any(), any())).thenAnswer(purge.answer());
    var sweeper =
        new SagaDeadLetterRetentionSweeper(store, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP);
    assertCloseStopsThePurgeAfterTheBatchInFlight(
        sweeper, purge, () -> sweeper.closeJoinTimeoutMs(JOIN_TIMEOUT_MS));
  }

  @Test
  void outboxSweeperCloseStopsALongPurgeAfterTheBatchInFlight_andSkipsTheSkippedSweep()
      throws Exception {
    var purge = new EndlessPurge();
    var store = mock(OutboxStore.class);
    when(store.deleteDelivered(any(), any())).thenAnswer(purge.answer());
    var sweeper =
        new OutboxRetentionSweeper(store, ENABLED, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP);
    assertCloseStopsThePurgeAfterTheBatchInFlight(
        sweeper, purge, () -> sweeper.closeJoinTimeoutMs(JOIN_TIMEOUT_MS));
    verify(store, never()).deleteSkipped(any(), any());
  }

  @Test
  void outboxSweeperCloseStopsALongSkippedPurgeAfterTheBatchInFlight() throws Exception {
    var purge = new EndlessPurge();
    var store = mock(OutboxStore.class);
    when(store.deleteSkipped(any(), any())).thenAnswer(purge.answer());
    // DELIVERED retention disabled: the sweep is the SKIPPED purge alone.
    var sweeper =
        new OutboxRetentionSweeper(
            store, Duration.ZERO, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP);
    assertCloseStopsThePurgeAfterTheBatchInFlight(
        sweeper, purge, () -> sweeper.closeJoinTimeoutMs(JOIN_TIMEOUT_MS));
    verify(store, never()).deleteDelivered(any(), any());
  }

  @Test
  void deadLetterSweeperCloseStopsALongPurgeAfterTheBatchInFlight() throws Exception {
    var purge = new EndlessPurge();
    var queue = mock(DeadLetterQueue.class);
    when(queue.deleteOlderThan(any(), any())).thenAnswer(purge.answer());
    var sweeper =
        new DeadLetterRetentionSweeper(queue, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP);
    assertCloseStopsThePurgeAfterTheBatchInFlight(
        sweeper, purge, () -> sweeper.closeJoinTimeoutMs(JOIN_TIMEOUT_MS));
  }

  @Test
  void aSweepThatDoesNotEndInTimeIsLeftBehindWithAWarning() throws Exception {
    var delete = new SlowDelete();
    var inbox = mock(CommandInbox.class);
    when(inbox.deleteProcessedBefore(any(), any())).thenAnswer(delete.answer());
    var sweeper = new InboxRetentionSweeper(inbox, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP);
    sweeper.closeJoinTimeoutMs(50);
    sweeper.start();
    assertThat(delete.entered.await(5, TimeUnit.SECONDS)).isTrue();

    sweeper.close();

    assertThat(delete.finished).as("close() gave up waiting").isFalse();
    delete.release.countDown();
  }

  @Test
  void stopOfNoThreadOrOfItselfDoesNotWait() {
    assertThat(RetentionSweeperThreads.stop(null, "sweeper", 10)).isTrue();
    assertThat(RetentionSweeperThreads.stop(Thread.currentThread(), "sweeper", 10)).isFalse();
    assertThat(Thread.interrupted()).as("the self-stop interrupted this thread").isTrue();
  }

  @Test
  void aCloserInterruptedWhileWaitingKeepsItsInterrupt() throws Exception {
    var delete = new SlowDelete();
    var inbox = mock(CommandInbox.class);
    when(inbox.deleteProcessedBefore(any(), any())).thenAnswer(delete.answer());
    var sweeper = new InboxRetentionSweeper(inbox, ENABLED, TICK, CLOCK, StreamRuneMetrics.NOOP);
    sweeper.start();
    assertThat(delete.entered.await(5, TimeUnit.SECONDS)).isTrue();
    var interruptKept = new AtomicBoolean();
    Thread closer =
        Thread.ofVirtual()
            .start(
                () -> {
                  Thread.currentThread().interrupt();
                  sweeper.close();
                  interruptKept.set(Thread.currentThread().isInterrupted());
                });
    closer.join(5_000);
    assertThat(interruptKept).isTrue();
    delete.release.countDown();
  }
}
