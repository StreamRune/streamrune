package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DeadLetterQueue;

/**
 * Regression: {@link DeadLetterRetryRunner#close()} must JOIN the poll thread before resetting the
 * {@code started} guard. Without the join, {@code close()} returns while the poll thread is still
 * winding down, and its {@code finally { running = false }} can then run <em>after</em> a
 * subsequent {@code start()} set {@code running = true} — silently killing the restarted runner.
 */
class DeadLetterRetryRunnerRestartRaceTest {

  @Test
  void closeJoinsPollThreadSoRestartCannotSilentlyKillTheRunner() throws Exception {
    var pollThread = new AtomicReference<Thread>();
    var entered = new CountDownLatch(1);
    DeadLetterQueue blockingDlq = mock(DeadLetterQueue.class);
    when(blockingDlq.readRetryable(anyInt(), anyInt(), anyBoolean(), any()))
        .thenAnswer(RestartRaceTestSupport.parkThenSlowShutdown(pollThread, entered, List.of()));
    // A bus with a command inbox: under the default policy the runner reads keyed entries only,
    // and reads nothing at all from a bus without one.
    CommandBus bus = mock(CommandBus.class);
    when(bus.supportsIdempotentExecution()).thenReturn(true);

    var runner =
        DeadLetterRetryRunner.builder()
            .deadLetterQueue(blockingDlq)
            .commandBus(bus)
            .commandTypeRegistry(DeadLetterRetryRunnerTest.typesOf())
            .objectMapper(new ObjectMapper())
            .pollInterval(Duration.ofSeconds(1))
            .build();
    runner.start();
    assertTrue(entered.await(5, TimeUnit.SECONDS), "poll thread should have entered readRetryable");

    runner.close();

    assertFalse(
        pollThread.get().isAlive(),
        "close() must join the poll thread before returning so a restart is not silently killed"
            + "");
  }

  @Test
  void aSecondCloseAfterATimedOutJoin_keepsTheRunnerNotRestartableUntilTheThreadStops()
      throws Exception {
    var pollThread = new AtomicReference<Thread>();
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    DeadLetterQueue blockingDlq = mock(DeadLetterQueue.class);
    when(blockingDlq.readRetryable(anyInt(), anyInt(), anyBoolean(), any()))
        .thenAnswer(
            RestartRaceTestSupport.parkIgnoringInterruptsUntilReleased(
                pollThread, entered, release, List.of()));
    CommandBus bus = mock(CommandBus.class);
    when(bus.supportsIdempotentExecution()).thenReturn(true);
    var runner =
        DeadLetterRetryRunner.builder()
            .deadLetterQueue(blockingDlq)
            .commandBus(bus)
            .commandTypeRegistry(DeadLetterRetryRunnerTest.typesOf())
            .objectMapper(new ObjectMapper())
            .pollInterval(Duration.ofSeconds(1))
            .build();
    runner.closeJoinTimeoutMs(20);
    runner.start();
    assertTrue(entered.await(5, TimeUnit.SECONDS), "poll thread should have entered readRetryable");

    runner.close(); // the join times out
    runner.close(); // a second close finds the same stuck thread, not none

    assertTrue(pollThread.get().isAlive(), "the poll thread is still running");
    assertTrue(runner.isStarted(), "still not restartable while the stale thread runs");
    assertThrows(IllegalStateException.class, runner::start);

    release.countDown();
    pollThread.get().join(5_000);
    runner.close(); // the thread has stopped: the guard is reset

    assertFalse(runner.isStarted(), "restartable once the stale thread has stopped");
  }

  @Test
  void twoConcurrentClosesDuringATimedOutJoin_keepsTheRunnerNotRestartableUntilTheThreadStops()
      throws Exception {
    var pollThread = new AtomicReference<Thread>();
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    DeadLetterQueue blockingDlq = mock(DeadLetterQueue.class);
    when(blockingDlq.readRetryable(anyInt(), anyInt(), anyBoolean(), any()))
        .thenAnswer(
            RestartRaceTestSupport.parkIgnoringInterruptsUntilReleased(
                pollThread, entered, release, List.of()));
    CommandBus bus = mock(CommandBus.class);
    when(bus.supportsIdempotentExecution()).thenReturn(true);
    var runner =
        DeadLetterRetryRunner.builder()
            .deadLetterQueue(blockingDlq)
            .commandBus(bus)
            .commandTypeRegistry(DeadLetterRetryRunnerTest.typesOf())
            .objectMapper(new ObjectMapper())
            .pollInterval(Duration.ofSeconds(1))
            .build();
    runner.closeJoinTimeoutMs(300);
    runner.start();
    assertTrue(entered.await(5, TimeUnit.SECONDS), "poll thread should have entered readRetryable");

    RestartRaceTestSupport.closeConcurrently(runner); // both joins time out

    assertTrue(pollThread.get().isAlive(), "the poll thread is still running");
    assertTrue(runner.isStarted(), "still not restartable while the stale thread runs");
    assertThrows(IllegalStateException.class, runner::start);

    release.countDown();
    pollThread.get().join(5_000);
    runner.close(); // the thread has stopped: the guard is reset

    assertFalse(runner.isStarted(), "restartable once the stale thread has stopped");
  }
}
