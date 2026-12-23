package org.streamrune.runtime;

/**
 * A wake-up source that listens on one connection for the whole process and wakes every poll loop
 * waiting on it: on PostgreSQL the {@code LISTEN} connection of {@code PostgresAppendSignal}, which
 * the integrations hand to the projection runners, the saga subscriptions, the outbox relay and the
 * Server-Sent Events feed as their {@code AppendSignal}.
 *
 * <p>The listener lowers latency and nothing else: the poll loops it wakes still read on their
 * interval, so a listener that is down costs latency, never an event. {@link
 * BackgroundRelayHealthContributor#registerPushListener(PushListenerAware)} reports its state.
 *
 * <p>{@code streamrune-runtime} cannot depend on {@code streamrune-postgres}, so the listener
 * implements this runtime-owned interface, as {@link PushHealthAware} is implemented by the
 * subscription that holds a listener of its own.
 */
public interface PushListenerAware {

  /** The state of the listener. */
  enum PushListenerState {
    /** It holds a connection on which its {@code LISTEN} is registered. */
    LISTENING,

    /**
     * It has no connection and is getting one, for less than its reconnect grace: the first connect
     * after its start, or a routine reconnect. The poll loops wait their interval meanwhile.
     */
    CONNECTING,

    /**
     * It has been without a connection for longer than its reconnect grace and keeps trying, with
     * capped backoff. The poll loops deliver on their interval until it listens again.
     */
    RECONNECTING,

    /** It is not started, is closed, or its listen thread has ended. */
    STOPPED,

    /** Push delivery is switched off: the poll loops read on their interval alone. */
    DISABLED
  }

  /** The source of a process whose push delivery is switched off: always {@code DISABLED}. */
  PushListenerAware DISABLED = () -> PushListenerState.DISABLED;

  /**
   * The listener's state now.
   *
   * @return the state; never {@code null}
   */
  PushListenerState pushListenerState();
}
