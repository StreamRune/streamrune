package org.streamrune.runtime;

/**
 * Terminal signal that a subscription ended itself before its first event, because where it starts
 * is not known. Nothing was delivered and no start was recorded, so the corrected application
 * starts cleanly. There are three cases:
 *
 * <ul>
 *   <li>a saga subscription without a checkpoint whose builder states no {@link
 *       org.streamrune.core.subscription.StartPosition}, on an event store whose oldest event was
 *       recorded more than an hour before the subscription was built, or cannot be read: beginning
 *       at the first event would run the saga's commands for all of history;
 *   <li>an {@code EXTERNAL_EFFECT} projection of a runner, by the same rule: it would repeat its
 *       effects for all of history;
 *   <li>a subscription or projection that states {@link
 *       org.streamrune.core.subscription.StartPosition#HEAD} on an event store that cannot report
 *       its head, or on an offset store that cannot record a start.
 * </ul>
 *
 * <p>The subscription or projection has stopped and its health entry reads {@code DOWN}; the
 * message says what to change.
 */
public final class SubscriptionStartRefusedException extends IllegalStateException {

  SubscriptionStartRefusedException(String message, Throwable cause) {
    super(message, cause);
  }
}
