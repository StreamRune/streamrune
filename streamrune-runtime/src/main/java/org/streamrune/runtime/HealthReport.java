package org.streamrune.runtime;

import java.util.List;
import org.streamrune.core.Internal;
import org.streamrune.core.subscription.SubscriptionHealth;

/**
 * What one health call read: the subscriptions, and the head of the event store that a health check
 * shows beside them.
 *
 * @param subscriptions the entry of each registered subscription
 * @param head the offset of the last stored event; {@code 0} for a store that does not report its
 *     head, and with a {@code headError}
 * @param headError why the head could not be read, or {@code null}
 * @hidden
 */
@Internal
public record HealthReport(List<SubscriptionHealth> subscriptions, long head, String headError) {}
