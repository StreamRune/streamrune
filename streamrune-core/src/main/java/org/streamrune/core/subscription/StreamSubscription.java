package org.streamrune.core.subscription;

import org.streamrune.core.types.StreamId;

/**
 * A stream-level subscription that delivers events for a specific aggregate stream. Unlike global
 * subscriptions that receive all events, stream subscriptions filter events by streamId.
 *
 * <p>This is useful for real-time updates to specific aggregates, such as SSE endpoints for a
 * single entity.
 *
 * <p>Delivery is at-least-once to the {@link EventListener} supplied at construction; failure
 * handling follows the {@link EventListener} contract (a throwing listener causes redelivery, never
 * a silent skip).
 *
 * <p><b>Provided by StreamRune.</b> StreamRune implements it; applications call it and do not
 * implement it, and it may gain abstract methods in a minor release.
 *
 * @deprecated to handle every event of a stream from a checkpoint, use a {@code
 *     PollingEventSubscription} whose listener skips the events of other streams. {@code
 *     SseEventFeed} follows single streams live, at most once and without a checkpoint, and {@link
 *     org.streamrune.core.EventStore#readStream} reads one once.
 */
@Deprecated(since = "1.1.0")
public interface StreamSubscription extends AutoCloseable {

  /**
   * Returns the stream ID this subscription is for.
   *
   * @return the stream ID of this subscription
   */
  StreamId streamId();

  /**
   * Starts delivering events to the listener supplied at construction.
   *
   * <p>{@link #close()} is terminal: a closed subscription is not restartable, and neither is one
   * whose previous delivery thread has not finished winding down. Build a new instance instead —
   * restarting over a still-live predecessor would put two pollers on one checkpoint, delivering
   * every batch twice.
   *
   * @throws IllegalStateException if the subscription is already running, has been closed, or its
   *     previous delivery thread is still finishing
   */
  void start();

  /**
   * Returns true if the subscription is actively delivering events.
   *
   * @return {@code true} if the subscription is delivering events
   */
  boolean isRunning();

  /**
   * Stops delivery and waits for the in-flight batch to finish before returning, so the caller may
   * safely tear down the resources the listener was using. Terminal and idempotent.
   */
  @Override
  void close();
}
