package org.streamrune.runtime;

/**
 * Lifecycle and liveness view of a background retention sweeper, implemented by {@link
 * DeadLetterRetentionSweeper}, {@link InboxRetentionSweeper}, {@link OutboxRetentionSweeper} and
 * {@link SagaDeadLetterRetentionSweeper}, and consumed by {@link
 * BackgroundRelayHealthContributor#registerRetentionSweeper(RetentionSweeper)}.
 *
 * <p>Each sweeper runs one virtual thread through a {@link ResilientPollLoop}, which retries a
 * {@link RuntimeException} with backoff but cannot retry an {@link Error}: the thread dies. A
 * sweeper whose thread died is otherwise invisible: its table grows unbounded and any gauge it
 * feeds ({@code streamrune.saga.faulted_backlog} is sampled only by the saga dead-letter sweeper)
 * freezes at its last value while {@code /health} stays UP. This view makes it visible. The three
 * accessors are the same trio the outbox relay, the DLQ retry runner and the saga drivers already
 * expose, mapped the same way: started-but-not-alive is DOWN, alive with consecutive failures is
 * DEGRADED, otherwise UP.
 *
 * <p><b>Provided by StreamRune.</b> StreamRune's sweepers implement it; applications call it and do
 * not implement it, and it may gain abstract methods in a minor release.
 */
public interface RetentionSweeper extends AutoCloseable {

  /**
   * Stable component name, e.g. {@code outbox-retention-sweeper}; also the sweep thread's name.
   *
   * @return the component name
   */
  String name();

  /** Starts the sweep thread; a no-op (no thread) when the sweeper's retention is disabled. */
  void start();

  /** Stops the sweep thread. Idempotent. */
  @Override
  void close();

  /**
   * Whether {@link #start()} launched a sweep thread that {@link #close()} has not yet stopped.
   * {@code false} when retention is disabled — such a sweeper never had a thread and must not read
   * as a dead one.
   *
   * @return {@code true} if a sweep thread was started and has not been stopped
   */
  boolean isStarted();

  /**
   * Whether the sweep thread is currently alive; {@code false} once it died, and after a {@link
   * #close()}, unless that close gave up waiting for a sweep that still runs.
   *
   * @return {@code true} if the sweep thread is alive
   */
  boolean isAlive();

  /**
   * Consecutive failed sweep cycles; {@code 0} when the last sweep succeeded.
   *
   * @return the number of consecutive failed sweep cycles
   */
  int consecutiveFailures();
}
