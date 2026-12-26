package org.streamrune.runtime;

import java.time.Duration;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.ObjLongConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/**
 * A {@link StreamRuneMetrics} that keeps the seam's promise for the metrics it wraps: recording a
 * sample never fails, or changes the outcome of, the work being measured, short of a {@link
 * VirtualMachineError}. It follows the rule of {@link GuardedTracing}: telemetry is best effort.
 *
 * <p>A {@link StreamRuneMetrics} must not throw, but one can: a hand-written implementation with a
 * defect, or a metrics registry that throws on a sample (a meter filter, a tag-limit check, a
 * {@link NoClassDefFoundError} after a bad deployment). Every StreamRune component of this module,
 * among them the read path and the subscriptions the stores of both backends use, and the
 * PostgreSQL LISTEN listener, wrap the metrics they are handed with {@link #of(StreamRuneMetrics,
 * String)}, so a sample that cannot be recorded never fails a command, never turns a committed
 * command into a reported failure, never loses a lock and never stalls a runner.
 *
 * <p>Whatever a recording method throws is caught, an {@link Error} included, except a {@link
 * VirtualMachineError} ({@link OutOfMemoryError}, {@link StackOverflowError}, {@link
 * InternalError}, {@link UnknownError}), which propagates to the caller as it is: a JVM in that
 * state is not one in which the measured work can be said to continue. An {@link
 * InterruptedException} the metrics let out is caught too, and the thread's interrupt status is set
 * again at once, as {@link GuardedTracing} does; a caller that has to finish blocking work first
 * (the post-shred purgers of a GDPR forget) then runs it with the flag set. The sample is lost; the
 * work goes on.
 *
 * <p>A failure is logged with one WARN that names the operation and the guard's owner (the
 * component, and the projection, subscription or saga type it serves), and after that at most once
 * per {@value #LOG_INTERVAL_MINUTES} minutes with the number of failures since, per guard; {@link
 * #failureCount()} counts them all. The WARN is written by the logger named after this class,
 * {@code org.streamrune.runtime.GuardedMetrics}, which the operator documentation names.
 *
 * <p>{@link StreamRuneMetrics#NOOP} is returned as it is, so a component without metrics pays
 * nothing for the guard. A guard handed on to another component is unwrapped and guarded again
 * under the new owner, so each component reports under its own name.
 *
 * <p>The recording methods with no argument, or one, call the delegate through a method reference
 * that captures nothing, so the samples of a hot loop allocate nothing.
 *
 * @hidden
 */
@Internal
public final class GuardedMetrics implements StreamRuneMetrics {

  private static final Logger LOG = LoggerFactory.getLogger(GuardedMetrics.class);

  static final long LOG_INTERVAL_MINUTES = FailureLogLimiter.INTERVAL_MINUTES;

  private final StreamRuneMetrics delegate;

  /** Who the guard reports for, sanitized for the log. */
  private final String owner;

  /** The failure count and the WARN limiter of this guard. */
  private final FailureLogLimiter reporting = new FailureLogLimiter();

  private GuardedMetrics(StreamRuneMetrics delegate, String owner) {
    this.delegate = delegate;
    this.owner = owner;
  }

  /**
   * {@code metrics} guarded so that recording a sample can never fail the work it measures, with
   * failures reported under the delegate's class name. {@link StreamRuneMetrics#NOOP} and metrics
   * that are already guarded are returned as they are.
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
    return new GuardedMetrics(metrics, LogSanitizer.sanitizeForLog(metrics.getClass().getName()));
  }

  /**
   * {@code metrics} guarded so that recording a sample can never fail the work it measures, with
   * failures reported under {@code owner}. {@link StreamRuneMetrics#NOOP} is returned as it is; a
   * guard with the same owner too; any other guard gives a new guard of the metrics it wraps.
   *
   * @param metrics the metrics to guard
   * @param owner the component the guard reports for, with the projection, subscription or saga
   *     type it serves when it has one
   * @return the guarded metrics
   * @throws NullPointerException if an argument is {@code null}
   */
  public static StreamRuneMetrics of(StreamRuneMetrics metrics, String owner) {
    Objects.requireNonNull(metrics, "metrics is required");
    String shown = LogSanitizer.sanitizeForLog(Objects.requireNonNull(owner, "owner is required"));
    if (metrics == StreamRuneMetrics.NOOP) {
      return metrics;
    }
    if (metrics instanceof GuardedMetrics guarded) {
      return guarded.owner.equals(shown) ? guarded : new GuardedMetrics(guarded.delegate, shown);
    }
    return new GuardedMetrics(metrics, shown);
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

  /** One call of the delegate without arguments, through a method reference. */
  private void sample(String operation, Consumer<StreamRuneMetrics> call) {
    try {
      call.accept(delegate);
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(operation, t);
    }
  }

  /** One call of the delegate with one {@code long}, through a method reference. */
  private void sampleLong(String operation, long value, ObjLongConsumer<StreamRuneMetrics> call) {
    try {
      call.accept(delegate, value);
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(operation, t);
    }
  }

  /** One call of the delegate with one argument, through a method reference. */
  private <T> void sampleWith(String operation, T value, BiConsumer<StreamRuneMetrics, T> call) {
    try {
      call.accept(delegate, value);
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(operation, t);
    }
  }

  /** One call of the delegate with several arguments. */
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
          "Metrics failed in {} of {} ({} failure(s) since the last report); the work continues and"
              + " the sample is lost. A StreamRuneMetrics must not throw: check the metrics"
              + " implementation or its registry. Further failures are reported at most once per"
              + " {} minutes.",
          operation,
          owner,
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
    return "GuardedMetrics[" + owner + "]";
  }

  @Override
  public void recordCommandDispatched() {
    sample("recordCommandDispatched", StreamRuneMetrics::recordCommandDispatched);
  }

  @Override
  public void recordCommandDispatched(String commandType) {
    sampleWith("recordCommandDispatched", commandType, StreamRuneMetrics::recordCommandDispatched);
  }

  @Override
  public void recordCommandSucceeded() {
    sample("recordCommandSucceeded", StreamRuneMetrics::recordCommandSucceeded);
  }

  @Override
  public void recordCommandSucceeded(String commandType) {
    sampleWith("recordCommandSucceeded", commandType, StreamRuneMetrics::recordCommandSucceeded);
  }

  @Override
  public void recordCommandFailed() {
    sample("recordCommandFailed", StreamRuneMetrics::recordCommandFailed);
  }

  @Override
  public void recordCommandFailed(String commandType) {
    sampleWith("recordCommandFailed", commandType, StreamRuneMetrics::recordCommandFailed);
  }

  @Override
  public void recordCommandDuration(long durationNanos) {
    sampleLong("recordCommandDuration", durationNanos, StreamRuneMetrics::recordCommandDuration);
  }

  @Override
  public void recordCommandDuration(String commandType, long durationNanos) {
    guard(
        "recordCommandDuration", () -> delegate.recordCommandDuration(commandType, durationNanos));
  }

  @Override
  public void recordCommandRetried(String commandType) {
    sampleWith("recordCommandRetried", commandType, StreamRuneMetrics::recordCommandRetried);
  }

  @Override
  public void recordCommandShortCircuited(String commandType) {
    sampleWith(
        "recordCommandShortCircuited", commandType, StreamRuneMetrics::recordCommandShortCircuited);
  }

  @Override
  public void recordCommandAsyncRejected() {
    sample("recordCommandAsyncRejected", StreamRuneMetrics::recordCommandAsyncRejected);
  }

  @Override
  public void registerInFlightCommandsGauge(LongSupplier inFlightSupplier) {
    sampleWith(
        "registerInFlightCommandsGauge",
        inFlightSupplier,
        StreamRuneMetrics::registerInFlightCommandsGauge);
  }

  @Override
  public void recordDeadLetterPublished(String commandType) {
    sampleWith(
        "recordDeadLetterPublished", commandType, StreamRuneMetrics::recordDeadLetterPublished);
  }

  @Override
  public void recordDeadLetterExhausted(String commandType) {
    sampleWith(
        "recordDeadLetterExhausted", commandType, StreamRuneMetrics::recordDeadLetterExhausted);
  }

  @Override
  public void recordDeadLetterStaleReplayBlocked(String commandType) {
    sampleWith(
        "recordDeadLetterStaleReplayBlocked",
        commandType,
        StreamRuneMetrics::recordDeadLetterStaleReplayBlocked);
  }

  @Override
  public void recordDeadLetterReaderBehind(String commandType) {
    sampleWith(
        "recordDeadLetterReaderBehind",
        commandType,
        StreamRuneMetrics::recordDeadLetterReaderBehind);
  }

  @Override
  public void recordDeadLetterUnknownCommandType(String commandType) {
    sampleWith(
        "recordDeadLetterUnknownCommandType",
        commandType,
        StreamRuneMetrics::recordDeadLetterUnknownCommandType);
  }

  @Override
  public void recordDeadLetterNotCounted(String commandType, String reason) {
    guard(
        "recordDeadLetterNotCounted",
        () -> delegate.recordDeadLetterNotCounted(commandType, reason));
  }

  @Override
  public void recordLockWait(long durationNanos) {
    sampleLong("recordLockWait", durationNanos, StreamRuneMetrics::recordLockWait);
  }

  @Override
  public void recordEventAppended() {
    sample("recordEventAppended", StreamRuneMetrics::recordEventAppended);
  }

  @Override
  public void recordEventAppended(String eventType) {
    sampleWith("recordEventAppended", eventType, StreamRuneMetrics::recordEventAppended);
  }

  @Override
  public void recordEventReplayed() {
    sample("recordEventReplayed", StreamRuneMetrics::recordEventReplayed);
  }

  @Override
  public void recordEventAppendDuration(long durationNanos) {
    sampleLong(
        "recordEventAppendDuration", durationNanos, StreamRuneMetrics::recordEventAppendDuration);
  }

  @Override
  public void recordAppendPermitWait(Duration wait) {
    sampleWith("recordAppendPermitWait", wait, StreamRuneMetrics::recordAppendPermitWait);
  }

  @Override
  public void recordAppendRetry(String reason) {
    sampleWith("recordAppendRetry", reason, StreamRuneMetrics::recordAppendRetry);
  }

  @Override
  public void recordAppendBatch(int appends) {
    sampleLong("recordAppendBatch", appends, (m, n) -> m.recordAppendBatch((int) n));
  }

  @Override
  public void recordAppendBatchDeferred() {
    sample("recordAppendBatchDeferred", StreamRuneMetrics::recordAppendBatchDeferred);
  }

  @Override
  public void recordAppendBatchRedecided() {
    sample("recordAppendBatchRedecided", StreamRuneMetrics::recordAppendBatchRedecided);
  }

  @Override
  public void recordAppendBatchSplit() {
    sample("recordAppendBatchSplit", StreamRuneMetrics::recordAppendBatchSplit);
  }

  @Override
  public void recordAppendOutcomeUnknown(int appends) {
    sampleLong(
        "recordAppendOutcomeUnknown", appends, (m, n) -> m.recordAppendOutcomeUnknown((int) n));
  }

  @Override
  public void recordSnapshotCreated() {
    sample("recordSnapshotCreated", StreamRuneMetrics::recordSnapshotCreated);
  }

  @Override
  public void recordSnapshotLoaded() {
    sample("recordSnapshotLoaded", StreamRuneMetrics::recordSnapshotLoaded);
  }

  @Override
  public void recordSnapshotRefused() {
    sample("recordSnapshotRefused", StreamRuneMetrics::recordSnapshotRefused);
  }

  @Override
  public void recordSnapshotDiscarded(String reason) {
    sampleWith("recordSnapshotDiscarded", reason, StreamRuneMetrics::recordSnapshotDiscarded);
  }

  @Override
  public void recordSubjectRedacted() {
    sample("recordSubjectRedacted", StreamRuneMetrics::recordSubjectRedacted);
  }

  @Override
  public void recordSystemicKeyStoreFailure() {
    sample("recordSystemicKeyStoreFailure", StreamRuneMetrics::recordSystemicKeyStoreFailure);
  }

  @Override
  public void recordEncryptSelfCheckFailed() {
    sample("recordEncryptSelfCheckFailed", StreamRuneMetrics::recordEncryptSelfCheckFailed);
  }

  @Override
  public void recordDecryptRetried(String outcome) {
    sampleWith("recordDecryptRetried", outcome, StreamRuneMetrics::recordDecryptRetried);
  }

  @Override
  public void recordGdprPurgeFailed(String purgerName) {
    sampleWith("recordGdprPurgeFailed", purgerName, StreamRuneMetrics::recordGdprPurgeFailed);
  }

  @Override
  public void recordProjectionProcessed() {
    sample("recordProjectionProcessed", StreamRuneMetrics::recordProjectionProcessed);
  }

  @Override
  public void recordProjectionProcessed(ProjectionName projectionName) {
    sampleWith(
        "recordProjectionProcessed", projectionName, StreamRuneMetrics::recordProjectionProcessed);
  }

  @Override
  public void recordProjectionFailed() {
    sample("recordProjectionFailed", StreamRuneMetrics::recordProjectionFailed);
  }

  @Override
  public void recordProjectionFailed(ProjectionName projectionName) {
    sampleWith("recordProjectionFailed", projectionName, StreamRuneMetrics::recordProjectionFailed);
  }

  @Override
  public void recordProjectionDeadLettered() {
    sample("recordProjectionDeadLettered", StreamRuneMetrics::recordProjectionDeadLettered);
  }

  @Override
  public void recordProjectionDeadLettered(ProjectionName projectionName) {
    sampleWith(
        "recordProjectionDeadLettered",
        projectionName,
        StreamRuneMetrics::recordProjectionDeadLettered);
  }

  @Override
  public void recordProjectionSkipped(ProjectionName projectionName) {
    sampleWith(
        "recordProjectionSkipped", projectionName, StreamRuneMetrics::recordProjectionSkipped);
  }

  @Override
  public void recordProjectionDuration(long durationNanos) {
    sampleLong(
        "recordProjectionDuration", durationNanos, StreamRuneMetrics::recordProjectionDuration);
  }

  @Override
  public void recordProjectionDuration(ProjectionName projectionName, long durationNanos) {
    guard(
        "recordProjectionDuration",
        () -> delegate.recordProjectionDuration(projectionName, durationNanos));
  }

  @Override
  public void recordProjectionDeadLetterBacklog(long count) {
    sampleLong(
        "recordProjectionDeadLetterBacklog",
        count,
        StreamRuneMetrics::recordProjectionDeadLetterBacklog);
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
    sample("recordSubscriptionEventReceived", StreamRuneMetrics::recordSubscriptionEventReceived);
  }

  @Override
  public void recordSubscriptionEventReceived(SubscriptionName subscriptionName) {
    sampleWith(
        "recordSubscriptionEventReceived",
        subscriptionName,
        StreamRuneMetrics::recordSubscriptionEventReceived);
  }

  @Override
  public void recordSubscriptionDeliveryLatency(long durationNanos) {
    sampleLong(
        "recordSubscriptionDeliveryLatency",
        durationNanos,
        StreamRuneMetrics::recordSubscriptionDeliveryLatency);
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
    sampleWith("recordTracingFailure", operation, StreamRuneMetrics::recordTracingFailure);
  }

  @Override
  public void recordListenerReconnect(String channel) {
    sampleWith("recordListenerReconnect", channel, StreamRuneMetrics::recordListenerReconnect);
  }

  @Override
  public void recordQueryDispatched(String queryType) {
    sampleWith("recordQueryDispatched", queryType, StreamRuneMetrics::recordQueryDispatched);
  }

  @Override
  public void recordQueryDuration(String queryType, long durationNanos) {
    guard("recordQueryDuration", () -> delegate.recordQueryDuration(queryType, durationNanos));
  }

  @Override
  public void recordQueryCacheHit(String queryType) {
    sampleWith("recordQueryCacheHit", queryType, StreamRuneMetrics::recordQueryCacheHit);
  }

  @Override
  public void recordQueryCacheMiss(String queryType) {
    sampleWith("recordQueryCacheMiss", queryType, StreamRuneMetrics::recordQueryCacheMiss);
  }

  @Override
  public void recordSagaQuarantined(String sagaType) {
    sampleWith("recordSagaQuarantined", sagaType, StreamRuneMetrics::recordSagaQuarantined);
  }

  @Override
  public void recordSagaFaulted(String sagaType) {
    sampleWith("recordSagaFaulted", sagaType, StreamRuneMetrics::recordSagaFaulted);
  }

  @Override
  public void recordSagaSkippedWhileFaulted(String sagaType) {
    sampleWith(
        "recordSagaSkippedWhileFaulted",
        sagaType,
        StreamRuneMetrics::recordSagaSkippedWhileFaulted);
  }

  @Override
  public void recordSagaEventHeld(String sagaType, String reason) {
    guard("recordSagaEventHeld", () -> delegate.recordSagaEventHeld(sagaType, reason));
  }

  @Override
  public void recordSagaEventDropped(String sagaType) {
    sampleWith("recordSagaEventDropped", sagaType, StreamRuneMetrics::recordSagaEventDropped);
  }

  @Override
  public void recordSagaReplayDeferred(String sagaType) {
    sampleWith("recordSagaReplayDeferred", sagaType, StreamRuneMetrics::recordSagaReplayDeferred);
  }

  @Override
  public void recordSagaCompensation(String sagaType, String outcome) {
    guard("recordSagaCompensation", () -> delegate.recordSagaCompensation(sagaType, outcome));
  }

  @Override
  public void recordSagaCompensationRetry(String sagaType) {
    sampleWith(
        "recordSagaCompensationRetry", sagaType, StreamRuneMetrics::recordSagaCompensationRetry);
  }

  @Override
  public void recordSagaCasConflict(String sagaType) {
    sampleWith("recordSagaCasConflict", sagaType, StreamRuneMetrics::recordSagaCasConflict);
  }

  @Override
  public void recordSagaCompensationUnderForwardStep(String sagaType) {
    sampleWith(
        "recordSagaCompensationUnderForwardStep",
        sagaType,
        StreamRuneMetrics::recordSagaCompensationUnderForwardStep);
  }

  @Override
  public void recordSagaForwardCommandFenced(String sagaType) {
    sampleWith(
        "recordSagaForwardCommandFenced",
        sagaType,
        StreamRuneMetrics::recordSagaForwardCommandFenced);
  }

  @Override
  public void recordSagaDeliveryRetried(String sagaType) {
    sampleWith("recordSagaDeliveryRetried", sagaType, StreamRuneMetrics::recordSagaDeliveryRetried);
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
    sampleWith(
        "recordSagaTimeoutClaimDeferred",
        sagaType,
        StreamRuneMetrics::recordSagaTimeoutClaimDeferred);
  }

  @Override
  public void recordSagaFaultedBacklog(long count) {
    sampleLong("recordSagaFaultedBacklog", count, StreamRuneMetrics::recordSagaFaultedBacklog);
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
    sampleWith(
        "recordSagaForcedStaleResume", sagaType, StreamRuneMetrics::recordSagaForcedStaleResume);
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
    sampleWith("recordInboxReplayHit", commandType, StreamRuneMetrics::recordInboxReplayHit);
  }

  @Override
  public void recordInboxSwept(long rows) {
    sampleLong("recordInboxSwept", rows, StreamRuneMetrics::recordInboxSwept);
  }

  @Override
  public void recordSagaDeadLetterSwept(long rows) {
    sampleLong("recordSagaDeadLetterSwept", rows, StreamRuneMetrics::recordSagaDeadLetterSwept);
  }

  @Override
  public void recordOutboxSwept(long rows) {
    sampleLong("recordOutboxSwept", rows, StreamRuneMetrics::recordOutboxSwept);
  }

  @Override
  public void recordOutboxDeliveryFailed() {
    sample("recordOutboxDeliveryFailed", StreamRuneMetrics::recordOutboxDeliveryFailed);
  }

  @Override
  public void recordOutboxBacklog(long pending) {
    sampleLong("recordOutboxBacklog", pending, StreamRuneMetrics::recordOutboxBacklog);
  }

  @Override
  public void recordOutboxInFlight(long inFlight) {
    sampleLong("recordOutboxInFlight", inFlight, StreamRuneMetrics::recordOutboxInFlight);
  }

  @Override
  public void recordOutboxInFlightHorizonViolation() {
    sample(
        "recordOutboxInFlightHorizonViolation",
        StreamRuneMetrics::recordOutboxInFlightHorizonViolation);
  }

  @Override
  public void recordOutboxReplayed(long rows) {
    sampleLong("recordOutboxReplayed", rows, StreamRuneMetrics::recordOutboxReplayed);
  }

  @Override
  public void recordOutboxBlockedAggregates(long failedAggregates) {
    sampleLong(
        "recordOutboxBlockedAggregates",
        failedAggregates,
        StreamRuneMetrics::recordOutboxBlockedAggregates);
  }

  @Override
  public void recordOutboxBlockageAge(long seconds) {
    sampleLong("recordOutboxBlockageAge", seconds, StreamRuneMetrics::recordOutboxBlockageAge);
  }

  @Override
  public void recordOutboxSkipped() {
    sample("recordOutboxSkipped", StreamRuneMetrics::recordOutboxSkipped);
  }

  @Override
  public void recordOutboxSkippedSwept(long rows) {
    sampleLong("recordOutboxSkippedSwept", rows, StreamRuneMetrics::recordOutboxSkippedSwept);
  }

  @Override
  public void recordDeadLetterSwept(long rows) {
    sampleLong("recordDeadLetterSwept", rows, StreamRuneMetrics::recordDeadLetterSwept);
  }

  @Override
  public void recordDlqBacklog(long pending) {
    sampleLong("recordDlqBacklog", pending, StreamRuneMetrics::recordDlqBacklog);
  }

  @Override
  public void recordDlqAwaitingOperator(long awaiting) {
    sampleLong("recordDlqAwaitingOperator", awaiting, StreamRuneMetrics::recordDlqAwaitingOperator);
  }

  @Override
  public void recordOutboxRelayDegradation(long consecutiveFailures) {
    sampleLong(
        "recordOutboxRelayDegradation",
        consecutiveFailures,
        StreamRuneMetrics::recordOutboxRelayDegradation);
  }

  @Override
  public void recordDlqRetryDegradation(long consecutiveFailures) {
    sampleLong(
        "recordDlqRetryDegradation",
        consecutiveFailures,
        StreamRuneMetrics::recordDlqRetryDegradation);
  }
}
