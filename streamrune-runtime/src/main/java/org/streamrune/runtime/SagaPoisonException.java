package org.streamrune.runtime;

import org.streamrune.core.saga.SagaId;

/**
 * Signals that a step cannot complete for a specific event, making that event a "poison" event for
 * this saga. The {@link SagaRunner} catches this signal per-event, quarantines the event to the
 * {@link org.streamrune.core.saga.SagaDeadLetterStore}, marks the saga {@link
 * org.streamrune.core.saga.SagaStatus#FAULTED}, and continues processing the next event in the
 * batch — eliminating head-of-line blocking.
 *
 * <p>Exceptions from orchestrator pure-logic methods ({@code isStartEvent}, {@code
 * correlateByEventData}, {@code extractSagaId}, {@code evolve}, {@code compensate}, {@code handle})
 * are wrapped in this exception. Infrastructure failures ({@code SagaStore} {@code load}/{@code
 * create}/{@code update}) are NOT wrapped — they propagate out of {@code onEvents} so the
 * subscription can retry.
 *
 * <p>A <em>deterministic</em> {@link org.streamrune.core.saga.SagaStateSerializationException},
 * wrapped by {@link SagaStateConversion}, shares this signal: the store could not convert the saga
 * state to or from its stored form, and the cause chain proves a retry can never succeed. It needs
 * exactly the same remedy — quarantine the one event, FAULT the one saga, keep the batch moving —
 * and the alternative (propagating it as infrastructure) retries an impossible conversion forever
 * and stops every saga on the subscription. A conversion failure that could be transient is never
 * wrapped.
 *
 * <p><b>Raised after dispatch.</b> A poison created by {@link #afterDispatch} was raised once
 * forward commands of the triggering event may already have been stored with their command-inbox
 * keys: a forward command refused for a type name or a registration ({@code
 * SagaCommandDispatch.namingRefusal}), a forward command the event store refused as fenced over a
 * row the step cannot route, and a deterministic conversion failure of the event write after the
 * forward loop or of the compensation claim after a rejected command. For such a poison the runner
 * publishes the dead-letter entry with its first-replay anchor set to the triggering event's
 * timestamp, the earliest instant one of those keys can have been written, so the replayer's
 * key-age guard measures the inbox window from it.
 *
 * <p>Package-private: {@link SagaRunner}, its step executor and {@link SagaStateConversion} create
 * instances, and {@link SagaRunner} consumes them.
 */
final class SagaPoisonException extends RuntimeException {

  private final SagaId sagaId;
  private final boolean afterDispatch;

  /**
   * @param sagaId the saga that faulted, or {@code null} when the saga could not be identified
   *     before the exception occurred (e.g. {@code correlateByEventData} or {@code extractSagaId}
   *     threw)
   * @param cause the underlying orchestrator exception (required)
   */
  SagaPoisonException(SagaId sagaId, Throwable cause) {
    this(sagaId, cause, false);
  }

  private SagaPoisonException(SagaId sagaId, Throwable cause, boolean afterDispatch) {
    super(cause);
    this.sagaId = sagaId;
    this.afterDispatch = afterDispatch;
  }

  /**
   * A poison raised after forward commands of the triggering event may already have been stored
   * (see the class documentation).
   *
   * @param sagaId the saga that faulted
   * @param cause the failure (required)
   * @return the poison, flagged as raised after dispatch
   */
  static SagaPoisonException afterDispatch(SagaId sagaId, Throwable cause) {
    return new SagaPoisonException(sagaId, cause, true);
  }

  /** The faulted saga id, or {@code null} when the saga could not be identified. */
  SagaId sagaId() {
    return sagaId;
  }

  /**
   * Whether forward commands of the triggering event may already have been stored when this poison
   * was raised.
   */
  boolean afterDispatch() {
    return afterDispatch;
  }
}
