package org.streamrune.runtime;

import org.streamrune.core.Internal;
import org.streamrune.core.subscription.AppendSignal;

/**
 * An {@link AppendSignal} whose change ends the idle wait of a {@link PollingEventSubscription} at
 * once, without the minimum idle time of {@link AppendWait#MIN_IDLE_MS} that an append signal
 * leaves between two polls. For a source that paces itself: {@code HybridEventSubscription}'s
 * LISTEN/NOTIFY notifications, of which each PostgreSQL event store sends at most one every 20 ms.
 * It ends the idle wait only: the backoff after a failed poll never looks at it.
 *
 * @hidden
 */
@Internal
public interface ImmediateWakeSignal extends AppendSignal {}
