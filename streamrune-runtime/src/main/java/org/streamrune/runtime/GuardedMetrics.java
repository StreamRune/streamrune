package org.streamrune.runtime;

import java.util.Objects;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/**
 * A {@link StreamRuneMetrics} that keeps the seam's promise for the metrics it wraps: recording a
 * sample never fails, or changes the outcome of, the work being measured, short of a {@link
 * VirtualMachineError}. It follows the rule of {@link GuardedTracing}: telemetry is best effort.
 *
 * <p>A {@link StreamRuneMetrics} must not throw, but one can: a hand-written implementation with a
 * defect, or a metrics registry that throws on a sample (a meter filter, a tag-limit check, a
 * {@link NoClassDefFoundError} after a bad deployment). Every StreamRune component of this module
 * that takes metrics wraps them with {@link #of}, so a sample that cannot be recorded never fails a
 * command, never turns a committed command into a reported failure, never loses a lock and never
 * stalls a runner.
 *
 * <p>Whatever a recording method throws is caught, an {@link Error} included, except a {@link
 * VirtualMachineError} ({@link OutOfMemoryError}, {@link StackOverflowError}, {@link
 * InternalError}, {@link UnknownError}), which propagates to the caller as it is: a JVM in that
 * state is not one in which the measured work can be said to continue. An {@link
 * InterruptedException} the metrics let out is caught too, and the thread's interrupt status is set
 * again. The sample is lost; the work goes on.
 *
 * <p>A failure is logged with one WARN, and after that at most once per {@value
 * #LOG_INTERVAL_MINUTES} minutes with the number of failures since, per guard; {@link
 * #failureCount()} counts them all. The WARN is written by the logger named after this class,
 * {@code org.streamrune.runtime.GuardedMetrics}, which the operator documentation names.
 *
 * <p>{@link #of} returns {@link StreamRuneMetrics#NOOP} and an already guarded metrics as they are,
 * so a component without metrics pays nothing for the guard, and metrics handed on from one
 * component to another keep one guard and one WARN stream.
 *
 * @hidden
 */
@Internal
public final class GuardedMetrics implements StreamRuneMetrics {

  private static final Logger LOG = LoggerFactory.getLogger(GuardedMetrics.class);

  static final long LOG_INTERVAL_MINUTES = FailureLogLimiter.INTERVAL_MINUTES;

  private final StreamRuneMetrics delegate;

  /** The failure count and the WARN limiter of this guard. */
  private final FailureLogLimiter reporting = new FailureLogLimiter();

  private GuardedMetrics(StreamRuneMetrics delegate) {
    this.delegate = delegate;
  }

  /**
   * {@code metrics} guarded so that recording a sample can never fail the work it measures. {@link
   * StreamRuneMetrics#NOOP} and metrics that are already guarded are returned as they are.
   *
   * @param metrics the metrics to guard
   * @return the guarded metrics
   * @throws NullPointerException if {@code metrics} is {@code null}
   */
  public static StreamRuneMetrics of(StreamRuneMetrics metrics) {
    Objects.requireNonNull(metrics, "metrics is required");
    if (metrics == StreamRuneMetrics.NOOP || metrics instanceof GuardedMetrics) {
      return metrics;
    }
    return new GuardedMetrics(metrics);
  }

  /**
   * The metrics {@code metrics} guards when it is a guard, otherwise {@code metrics} itself: what
   * the application handed a component, for a test that checks the wiring.
   *
   * @param metrics guarded metrics, or any other metrics
   * @return the metrics the guard wraps, or {@code metrics}
   */
  public static StreamRuneMetrics delegateOf(StreamRuneMetrics metrics) {
    return metrics instanceof GuardedMetrics guarded ? guarded.delegate : metrics;
  }

  /**
   * How many times the guarded metrics have thrown since this guard was made.
   *
   * @return the number of failures the guard caught
   */
  public long failureCount() {
    return reporting.total();
  }

  /**
   * Runs {@code sample}, one call of the delegate; what it throws is counted and logged, except a
   * {@link VirtualMachineError}, which propagates.
   */
  private void guard(String operation, Runnable sample) {
    try {
      sample.run();
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(operation, t);
    }
  }

  /**
   * Counts a failure of the guarded metrics and logs it: the first one, then at most one per
   * interval. It never fails the caller, except with a {@link VirtualMachineError} that counting or
   * logging throws, which propagates.
   */
  private void failed(String operation, Throwable failure) {
    if (failure instanceof InterruptedException) {
      // Thrown past a signature that does not declare it; the JVM cleared the flag with it.
      Thread.currentThread().interrupt();
    }
    try {
      reporting.count();
      long unlogged = reporting.claim();
      if (unlogged == 0) {
        return; // logged within the interval, or by another thread
      }
      LOG.warn(
          "Metrics failed in {} ({} failure(s) since the last report); the work continues and the"
              + " sample is lost. A StreamRuneMetrics must not throw: check the metrics"
              + " implementation or its registry. Further failures are reported at most once per"
              + " {} minutes.",
          operation,
          unlogged,
          LOG_INTERVAL_MINUTES,
          failure);
    } catch (Throwable t) {
      // Reporting a metrics failure must not fail the measured work either.
      rethrowIfFatal(t);
    }
  }

  /** Rethrows {@code t} if it is a {@link VirtualMachineError}: the guard never swallows one. */
  private static void rethrowIfFatal(Throwable t) {
    if (t instanceof VirtualMachineError fatal) {
      throw fatal;
    }
  }

  @Override
  public String toString() {
    return "GuardedMetrics[" + delegate.getClass().getName() + "]";
  }

  @Override
  public void recordCommandDispatched() {
    guard("recordCommandDispatched", () -> delegate.recordCommandDispatched());
  }

  @Override
  public void recordCommandDispatched(String commandType) {
    guard("recordCommandDispatched", () -> delegate.recordCommandDispatched(commandType));
  }

  @Override
  public void recordCommandSucceeded() {
    guard("recordCommandSucceeded", () -> delegate.recordCommandSucceeded());
  }

  @Override
  public void recordCommandSucceeded(String commandType) {
    guard("recordCommandSucceeded", () -> delegate.recordCommandSucceeded(commandType));
  }

  @Override
  public void recordCommandFailed() {
    guard("recordCommandFailed", () -> delegate.recordCommandFailed());
  }

  @Override
  public void recordCommandFailed(String commandType) {
    guard("recordCommandFailed", () -> delegate.recordCommandFailed(commandType));
  }

  @Override
  public void recordCommandDuration(long durationNanos) {
    guard("recordCommandDuration", () -> delegate.recordCommandDuration(durationNanos));
  }

  @Override
  public void recordCommandDuration(String commandType, long durationNanos) {
    guard(
        "recordCommandDuration", () -> delegate.recordCommandDuration(commandType, durationNanos));
  }

  @Override
  public void recordCommandRetried(String commandType) {
    guard("recordCommandRetried", () -> delegate.recordCommandRetried(commandType));
  }

  @Override
  public void recordCommandShortCircuited(String commandType) {
    guard("recordCommandShortCircuited", () -> delegate.recordCommandShortCircuited(commandType));
  }

  @Override
  public void recordCommandAsyncRejected() {
    guard("recordCommandAsyncRejected", () -> delegate.recordCommandAsyncRejected());
  }

  @Override
  public void registerInFlightCommandsGauge(LongSupplier inFlightSupplier) {
    guard(
        "registerInFlightCommandsGauge",
        () -> delegate.registerInFlightCommandsGauge(inFlightSupplier));
  }

  @Override
  public void recordDeadLetterPublished(String commandType) {
    guard("recordDeadLetterPublished", () -> delegate.recordDeadLetterPublished(commandType));
  }

  @Override
  public void recordDeadLetterExhausted(String commandType) {
    guard("recordDeadLetterExhausted", () -> delegate.recordDeadLetterExhausted(commandType));
  }

  @Override
  public void recordDeadLetterStaleReplayBlocked(String commandType) {
    guard(
        "recordDeadLetterStaleReplayBlocked",
        () -> delegate.recordDeadLetterStaleReplayBlocked(commandType));
  }

  @Override
  public void recordDeadLetterReaderBehind(String commandType) {
    guard("recordDeadLetterReaderBehind", () -> delegate.recordDeadLetterReaderBehind(commandType));
  }

  @Override
  public void recordLockWait(long durationNanos) {
    guard("recordLockWait", () -> delegate.recordLockWait(durationNanos));
  }

  @Override
  public void recordEventAppended() {
    guard("recordEventAppended", () -> delegate.recordEventAppended());
  }

  @Override
  public void recordEventAppended(String eventType) {
    guard("recordEventAppended", () -> delegate.recordEventAppended(eventType));
  }

  @Override
  public void recordEventReplayed() {
    guard("recordEventReplayed", () -> delegate.recordEventReplayed());
  }

  @Override
  public void recordEventAppendDuration(long durationNanos) {
    guard("recordEventAppendDuration", () -> delegate.recordEventAppendDuration(durationNanos));
  }

  @Override
  public void recordSnapshotCreated() {
    guard("recordSnapshotCreated", () -> delegate.recordSnapshotCreated());
  }

  @Override
  public void recordSnapshotLoaded() {
    guard("recordSnapshotLoaded", () -> delegate.recordSnapshotLoaded());
  }

  @Override
  public void recordSnapshotRefused() {
    guard("recordSnapshotRefused", () -> delegate.recordSnapshotRefused());
  }

  @Override
  public void recordSnapshotDiscarded(String reason) {
    guard("recordSnapshotDiscarded", () -> delegate.recordSnapshotDiscarded(reason));
  }

  @Override
  public void recordSubjectRedacted() {
    guard("recordSubjectRedacted", () -> delegate.recordSubjectRedacted());
  }

  @Override
  public void recordSystemicKeyStoreFailure() {
    guard("recordSystemicKeyStoreFailure", () -> delegate.recordSystemicKeyStoreFailure());
  }

  @Override
  public void recordEncryptSelfCheckFailed() {
    guard("recordEncryptSelfCheckFailed", () -> delegate.recordEncryptSelfCheckFailed());
  }

  @Override
  public void recordDecryptRetried(String outcome) {
    guard("recordDecryptRetried", () -> delegate.recordDecryptRetried(outcome));
  }

  @Override
  public void recordGdprPurgeFailed(String purgerName) {
    guard("recordGdprPurgeFailed", () -> delegate.recordGdprPurgeFailed(purgerName));
  }

  @Override
  public void recordProjectionProcessed() {
    guard("recordProjectionProcessed", () -> delegate.recordProjectionProcessed());
  }

  @Override
  public void recordProjectionProcessed(ProjectionName projectionName) {
    guard("recordProjectionProcessed", () -> delegate.recordProjectionProcessed(projectionName));
  }

  @Override
  public void recordProjectionFailed() {
    guard("recordProjectionFailed", () -> delegate.recordProjectionFailed());
  }

  @Override
  public void recordProjectionFailed(ProjectionName projectionName) {
    guard("recordProjectionFailed", () -> delegate.recordProjectionFailed(projectionName));
  }

  @Override
  public void recordProjectionDeadLettered() {
    guard("recordProjectionDeadLettered", () -> delegate.recordProjectionDeadLettered());
  }

  @Override
  public void recordProjectionDeadLettered(ProjectionName projectionName) {
    guard(
        "recordProjectionDeadLettered",
        () -> delegate.recordProjectionDeadLettered(projectionName));
  }

  @Override
  public void recordProjectionDuration(long durationNanos) {
    guard("recordProjectionDuration", () -> delegate.recordProjectionDuration(durationNanos));
  }

  @Override
  public void recordProjectionDuration(ProjectionName projectionName, long durationNanos) {
    guard(
        "recordProjectionDuration",
        () -> delegate.recordProjectionDuration(projectionName, durationNanos));
  }

  @Override
  public void recordProjectionDeadLetterBacklog(long count) {
    guard(
        "recordProjectionDeadLetterBacklog",
        () -> delegate.recordProjectionDeadLetterBacklog(count));
  }

  @Override
  public void recordProjectionDeliveryMode(
      ProjectionName projectionName, ProjectionDeliveryMode mode) {
    guard(
        "recordProjectionDeliveryMode",
        () -> delegate.recordProjectionDeliveryMode(projectionName, mode));
  }

  @Override
  public void recordSubscriptionEventReceived() {
    guard("recordSubscriptionEventReceived", () -> delegate.recordSubscriptionEventReceived());
  }

  @Override
  public void recordSubscriptionEventReceived(SubscriptionName subscriptionName) {
    guard(
        "recordSubscriptionEventReceived",
        () -> delegate.recordSubscriptionEventReceived(subscriptionName));
  }

  @Override
  public void recordSubscriptionDeliveryLatency(long durationNanos) {
    guard(
        "recordSubscriptionDeliveryLatency",
        () -> delegate.recordSubscriptionDeliveryLatency(durationNanos));
  }

  @Override
  public void recordSubscriptionDeliveryLatency(
      SubscriptionName subscriptionName, long durationNanos) {
    guard(
        "recordSubscriptionDeliveryLatency",
        () -> delegate.recordSubscriptionDeliveryLatency(subscriptionName, durationNanos));
  }

  @Override
  public void recordSubscriptionLag(SubscriptionName subscriptionName, long lag) {
    guard("recordSubscriptionLag", () -> delegate.recordSubscriptionLag(subscriptionName, lag));
  }

  @Override
  public void registerSubscriptionLagGauge(
      SubscriptionName subscriptionName, LongSupplier lagSupplier) {
    guard(
        "registerSubscriptionLagGauge",
        () -> delegate.registerSubscriptionLagGauge(subscriptionName, lagSupplier));
  }

  @Override
  public void recordTracingFailure(String operation) {
    guard("recordTracingFailure", () -> delegate.recordTracingFailure(operation));
  }

  @Override
  public void recordListenerReconnect(String channel) {
    guard("recordListenerReconnect", () -> delegate.recordListenerReconnect(channel));
  }

  @Override
  public void recordQueryDispatched(String queryType) {
    guard("recordQueryDispatched", () -> delegate.recordQueryDispatched(queryType));
  }

  @Override
  public void recordQueryDuration(String queryType, long durationNanos) {
    guard("recordQueryDuration", () -> delegate.recordQueryDuration(queryType, durationNanos));
  }

  @Override
  public void recordQueryCacheHit(String queryType) {
    guard("recordQueryCacheHit", () -> delegate.recordQueryCacheHit(queryType));
  }

  @Override
  public void recordQueryCacheMiss(String queryType) {
    guard("recordQueryCacheMiss", () -> delegate.recordQueryCacheMiss(queryType));
  }

  @Override
  public void recordSagaQuarantined(String sagaType) {
    guard("recordSagaQuarantined", () -> delegate.recordSagaQuarantined(sagaType));
  }

  @Override
  public void recordSagaFaulted(String sagaType) {
    guard("recordSagaFaulted", () -> delegate.recordSagaFaulted(sagaType));
  }

  @Override
  public void recordSagaSkippedWhileFaulted(String sagaType) {
    guard("recordSagaSkippedWhileFaulted", () -> delegate.recordSagaSkippedWhileFaulted(sagaType));
  }

  @Override
  public void recordSagaEventHeld(String sagaType, String reason) {
    guard("recordSagaEventHeld", () -> delegate.recordSagaEventHeld(sagaType, reason));
  }

  @Override
  public void recordSagaReplayDeferred(String sagaType) {
    guard("recordSagaReplayDeferred", () -> delegate.recordSagaReplayDeferred(sagaType));
  }

  @Override
  public void recordSagaCompensation(String sagaType, String outcome) {
    guard("recordSagaCompensation", () -> delegate.recordSagaCompensation(sagaType, outcome));
  }

  @Override
  public void recordSagaCompensationRetry(String sagaType) {
    guard("recordSagaCompensationRetry", () -> delegate.recordSagaCompensationRetry(sagaType));
  }

  @Override
  public void recordSagaCasConflict(String sagaType) {
    guard("recordSagaCasConflict", () -> delegate.recordSagaCasConflict(sagaType));
  }

  @Override
  public void recordSagaCompensationUnderForwardStep(String sagaType) {
    guard(
        "recordSagaCompensationUnderForwardStep",
        () -> delegate.recordSagaCompensationUnderForwardStep(sagaType));
  }

  @Override
  public void recordSagaForwardCommandFenced(String sagaType) {
    guard(
        "recordSagaForwardCommandFenced", () -> delegate.recordSagaForwardCommandFenced(sagaType));
  }

  @Override
  public void recordSagaDeliveryRetried(String sagaType) {
    guard("recordSagaDeliveryRetried", () -> delegate.recordSagaDeliveryRetried(sagaType));
  }

  @Override
  public void recordSagaStepsInFlight(String sagaType, int inFlight, int pending) {
    guard(
        "recordSagaStepsInFlight",
        () -> delegate.recordSagaStepsInFlight(sagaType, inFlight, pending));
  }

  @Override
  public void recordSagaPageEffectiveParallelism(String sagaType, double effectiveParallelism) {
    guard(
        "recordSagaPageEffectiveParallelism",
        () -> delegate.recordSagaPageEffectiveParallelism(sagaType, effectiveParallelism));
  }

  @Override
  public void recordSagaPageFailed(String sagaType, String stop) {
    guard("recordSagaPageFailed", () -> delegate.recordSagaPageFailed(sagaType, stop));
  }

  @Override
  public void recordSagaCompensatingBacklog(String sagaType, long count) {
    guard(
        "recordSagaCompensatingBacklog",
        () -> delegate.recordSagaCompensatingBacklog(sagaType, count));
  }

  @Override
  public void recordSagaTimedOutBacklog(String sagaType, long count) {
    guard("recordSagaTimedOutBacklog", () -> delegate.recordSagaTimedOutBacklog(sagaType, count));
  }

  @Override
  public void recordSagaTimeoutClaimDeferred(String sagaType) {
    guard(
        "recordSagaTimeoutClaimDeferred", () -> delegate.recordSagaTimeoutClaimDeferred(sagaType));
  }

  @Override
  public void recordSagaFaultedBacklog(long count) {
    guard("recordSagaFaultedBacklog", () -> delegate.recordSagaFaultedBacklog(count));
  }

  @Override
  public void recordSagaFaultedRows(String sagaType, long count) {
    guard("recordSagaFaultedRows", () -> delegate.recordSagaFaultedRows(sagaType, count));
  }

  @Override
  public void recordSagaReplayed(String sagaType, String outcome) {
    guard("recordSagaReplayed", () -> delegate.recordSagaReplayed(sagaType, outcome));
  }

  @Override
  public void recordSagaForcedStaleResume(String sagaType) {
    guard("recordSagaForcedStaleResume", () -> delegate.recordSagaForcedStaleResume(sagaType));
  }

  @Override
  public void recordSagaResumeFaulted(String sagaType, String outcome) {
    guard("recordSagaResumeFaulted", () -> delegate.recordSagaResumeFaulted(sagaType, outcome));
  }

  @Override
  public void recordSagaCompensateFaulted(String sagaType, String outcome) {
    guard(
        "recordSagaCompensateFaulted",
        () -> delegate.recordSagaCompensateFaulted(sagaType, outcome));
  }

  @Override
  public void recordInboxReplayHit(String commandType) {
    guard("recordInboxReplayHit", () -> delegate.recordInboxReplayHit(commandType));
  }

  @Override
  public void recordInboxSwept(long rows) {
    guard("recordInboxSwept", () -> delegate.recordInboxSwept(rows));
  }

  @Override
  public void recordSagaDeadLetterSwept(long rows) {
    guard("recordSagaDeadLetterSwept", () -> delegate.recordSagaDeadLetterSwept(rows));
  }

  @Override
  public void recordOutboxSwept(long rows) {
    guard("recordOutboxSwept", () -> delegate.recordOutboxSwept(rows));
  }

  @Override
  public void recordOutboxDeliveryFailed() {
    guard("recordOutboxDeliveryFailed", () -> delegate.recordOutboxDeliveryFailed());
  }

  @Override
  public void recordOutboxBacklog(long pending) {
    guard("recordOutboxBacklog", () -> delegate.recordOutboxBacklog(pending));
  }

  @Override
  public void recordOutboxInFlight(long inFlight) {
    guard("recordOutboxInFlight", () -> delegate.recordOutboxInFlight(inFlight));
  }

  @Override
  public void recordOutboxInFlightHorizonViolation() {
    guard(
        "recordOutboxInFlightHorizonViolation",
        () -> delegate.recordOutboxInFlightHorizonViolation());
  }

  @Override
  public void recordOutboxReplayed(long rows) {
    guard("recordOutboxReplayed", () -> delegate.recordOutboxReplayed(rows));
  }

  @Override
  public void recordOutboxBlockedAggregates(long failedAggregates) {
    guard(
        "recordOutboxBlockedAggregates",
        () -> delegate.recordOutboxBlockedAggregates(failedAggregates));
  }

  @Override
  public void recordOutboxBlockageAge(long seconds) {
    guard("recordOutboxBlockageAge", () -> delegate.recordOutboxBlockageAge(seconds));
  }

  @Override
  public void recordOutboxSkipped() {
    guard("recordOutboxSkipped", () -> delegate.recordOutboxSkipped());
  }

  @Override
  public void recordOutboxSkippedSwept(long rows) {
    guard("recordOutboxSkippedSwept", () -> delegate.recordOutboxSkippedSwept(rows));
  }

  @Override
  public void recordDeadLetterSwept(long rows) {
    guard("recordDeadLetterSwept", () -> delegate.recordDeadLetterSwept(rows));
  }

  @Override
  public void recordDlqBacklog(long pending) {
    guard("recordDlqBacklog", () -> delegate.recordDlqBacklog(pending));
  }

  @Override
  public void recordDlqAwaitingOperator(long awaiting) {
    guard("recordDlqAwaitingOperator", () -> delegate.recordDlqAwaitingOperator(awaiting));
  }

  @Override
  public void recordOutboxRelayDegradation(long consecutiveFailures) {
    guard(
        "recordOutboxRelayDegradation",
        () -> delegate.recordOutboxRelayDegradation(consecutiveFailures));
  }

  @Override
  public void recordDlqRetryDegradation(long consecutiveFailures) {
    guard(
        "recordDlqRetryDegradation", () -> delegate.recordDlqRetryDegradation(consecutiveFailures));
  }
}
