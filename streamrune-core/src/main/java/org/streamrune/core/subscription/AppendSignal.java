package org.streamrune.core.subscription;

import java.time.Duration;

/**
 * Tells the subscriptions of this process that an event store has committed an append, so that an
 * idle polling subscription reads at once instead of at its next polling interval. It carries no
 * events and no offset: a subscription that is woken reads the global stream as on any other poll,
 * and one that is never woken still reads on its interval. A signal that is missing, late or
 * spurious therefore costs latency or one empty read, never an event.
 *
 * <p>The event store signals after its commit; the signal side is the implementation's own. A
 * subscription waits here between two polls: it takes {@link #current()} <em>before</em> it reads,
 * and waits for a change of that value after the read that found nothing more ({@link
 * #awaitChange}). An append committed after the value was taken has changed it, or changes it
 * later, so the wait returns and no append falls between the last read and the wait. Nothing is
 * registered: a thread is known to the signal only while it waits, so a subscription leaves nothing
 * behind when it stops.
 *
 * <p>{@code BackendStores.appendSignal()} hands out the signal of a backend's event stores: on
 * SQLite the one of the database file, on PostgreSQL {@link #NOOP} (another process may append
 * there). PostgreSQL's push is its {@code NOTIFY}: {@code PostgresAppendSignal} listens for it on
 * one connection and is the signal the integrations hand out on PostgreSQL, and {@code
 * HybridEventSubscription} listens for it on a connection of its own.
 *
 * <p>A decorator forwards {@link #minWakeInterval()} too: with the default in its place, a source
 * that wakes every loop of the process at once is read at the pace of the default.
 *
 * <p>Implementations are thread-safe.
 */
public interface AppendSignal {

  /**
   * The signal of an event store that gives none: {@link #current()} never changes, and {@link
   * #awaitChange} sleeps for the whole timeout.
   */
  AppendSignal NOOP =
      new AppendSignal() {
        @Override
        public long current() {
          return 0L;
        }

        @Override
        public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
          Thread.sleep(timeout);
          return false;
        }
      };

  /**
   * The value that every signalled append changes. Only its change means something: it is not an
   * offset, and it starts again with the process.
   *
   * @return the current value
   */
  long current();

  /**
   * Waits until {@link #current()} differs from {@code seen}, at most {@code timeout}. Returns at
   * once when it differs already.
   *
   * @param seen the value of {@link #current()} taken before the caller's last read
   * @param timeout how long to wait at most; zero or negative does not wait
   * @return {@code true} if the value differs from {@code seen}, {@code false} if the timeout ended
   *     the wait
   * @throws InterruptedException if the calling thread is interrupted before or during the wait,
   *     whether or not the value differs; the interrupt status is cleared
   */
  boolean awaitChange(long seen, Duration timeout) throws InterruptedException;

  /**
   * The shortest idle wait of a poll loop woken by this signal: the time a loop leaves between the
   * end of a read that found everything delivered and the next read a change brings forward. A
   * change during that time is not lost, the loop reads at its end. The loop's polling interval
   * caps it, and the backoff after a failed poll never looks at it.
   *
   * <p>What a poll finds is written back (a projection batch, a saga step, a checkpoint, an outbox
   * claim), so a poll per append would spend the store's writes on batches of one event: the
   * default is 10 ms. A source that wakes many loops at once asks for more, as {@code
   * PostgresAppendSignal} does. One that paces itself answers zero, and a woken loop reads at once.
   *
   * @return the interval; not {@code null}, zero or negative for none
   */
  default Duration minWakeInterval() {
    return Duration.ofMillis(10);
  }
}
