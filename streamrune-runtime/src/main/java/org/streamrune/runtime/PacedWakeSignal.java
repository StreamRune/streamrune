package org.streamrune.runtime;

import java.time.Duration;
import org.streamrune.core.subscription.AppendSignal;

/**
 * An {@link AppendSignal} that asks every poll loop waiting on it to leave at least {@link
 * #minWakeInterval()} between the end of one read and the next read a change of the signal brings
 * forward: a source that wakes every loop of the process at once, as {@code PostgresAppendSignal}
 * does on each {@code NOTIFY}, bounds the reads its wake-ups cost that way. A change during that
 * time is not lost: the loop reads at its end. The loop's polling interval caps the wait, and the
 * backoff after a failed poll never looks at it.
 *
 * <p>{@code streamrune-runtime} cannot depend on {@code streamrune-postgres}, so the signal
 * implements this runtime-owned interface, as it implements {@link PushListenerAware}. The poll
 * loops read it: {@link PollingEventSubscription} and {@link OutboxPoller}. A decorator put around
 * such a signal implements it too, or the loops leave 10 ms.
 */
public interface PacedWakeSignal extends AppendSignal {

  /**
   * The shortest idle wait of a loop woken by this signal; 10 ms applies when this is shorter.
   *
   * @return the interval; not {@code null}
   */
  Duration minWakeInterval();
}
