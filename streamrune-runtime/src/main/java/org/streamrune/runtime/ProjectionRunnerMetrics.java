package org.streamrune.runtime;

import java.util.Objects;
import org.slf4j.Logger;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;

/**
 * The metrics recording a projection runner does, shared by {@link ScheduledProjectionRunner} and
 * {@link ContinuousProjectionRunner}. Every record swallows a {@link RuntimeException} from the
 * metrics sink and logs it at WARN, so a metrics failure never disrupts projection processing.
 *
 * <p>Each runner owns one instance and passes in its own logger, so every line keeps the runner's
 * logger name. One instance per runner also means one backlog-sampling flag per runner: a scheduled
 * runner's projection threads share it, exactly as they share the dead-letter store.
 */
final class ProjectionRunnerMetrics {

  private final StreamRuneMetrics metrics;
  private final ProjectionDeadLetterStore deadLetterStore;
  private final Logger logger;
  // Set false the first time countPending() throws UnsupportedOperationException (a store that does
  // not support counting), so the projection dead-letter depth gauge degrades gracefully without
  // retrying every cycle — mirrors DeadLetterRetryRunner.backlogSamplingSupported.
  private volatile boolean deadLetterBacklogSamplingSupported = true;

  /**
   * @param metrics the runner's metrics sink; not {@code null}
   * @param deadLetterStore the runner's dead-letter store; {@code null} when none is wired
   * @param logger the owning runner's logger; not {@code null}
   */
  ProjectionRunnerMetrics(
      StreamRuneMetrics metrics, ProjectionDeadLetterStore deadLetterStore, Logger logger) {
    this.metrics = Objects.requireNonNull(metrics, "metrics is required");
    this.deadLetterStore = deadLetterStore;
    this.logger = Objects.requireNonNull(logger, "logger is required");
  }

  /**
   * Records {@code count} processed events; metric failures never disrupt projection processing.
   */
  void recordProcessed(ProjectionName projectionName, int count) {
    try {
      for (int i = 0; i < count; i++) {
        metrics.recordProjectionProcessed(projectionName);
      }
    } catch (RuntimeException e) {
      logger.warn(
          "Metrics recordProjectionProcessed failed for projection '{}'",
          projectionName.value(),
          e);
    }
  }

  /** Records a failed batch; metric failures never disrupt projection processing. */
  void recordFailed(ProjectionName projectionName) {
    try {
      metrics.recordProjectionFailed(projectionName);
    } catch (RuntimeException e) {
      logger.warn(
          "Metrics recordProjectionFailed failed for projection '{}'", projectionName.value(), e);
    }
  }

  /** Records the delivery-mode gauge; metric failures never disrupt projection processing. */
  void recordDeliveryMode(ProjectionName projectionName, ProjectionDeliveryMode mode) {
    try {
      metrics.recordProjectionDeliveryMode(projectionName, mode);
    } catch (RuntimeException e) {
      logger.warn(
          "Metrics recordProjectionDeliveryMode failed for projection '{}'",
          LogSanitizer.sanitizeForLog(projectionName.value()),
          e);
    }
  }

  /** Records a dead-letter; metric failures never disrupt projection processing. */
  void recordDeadLettered(ProjectionName projectionName) {
    try {
      metrics.recordProjectionDeadLettered(projectionName);
    } catch (RuntimeException e) {
      logger.warn(
          "Metrics recordProjectionDeadLettered failed for projection '{}'",
          projectionName.value(),
          e);
    }
  }

  /** Records a batch's duration; metric failures never disrupt projection processing. */
  void recordDuration(ProjectionName projectionName, long durationNanos) {
    try {
      metrics.recordProjectionDuration(projectionName, durationNanos);
    } catch (RuntimeException e) {
      logger.warn(
          "Metrics recordProjectionDuration failed for projection '{}'", projectionName.value(), e);
    }
  }

  /**
   * Samples the projection dead-letter backlog gauge ({@code
   * streamrune.projections.dead_letter_backlog}) — the projection analog of {@code
   * DeadLetterRetryRunner.sampleObservability}. The scheduled runner calls it once per tick; the
   * continuous runner once per LIVE wait cycle, once per STANDBY poll, on entering catch-up, and
   * right after every successful dead-letter write on both the catch-up and live paths (with the
   * live loop as the sole call site the gauge would be blind through the whole catch-up phase).
   * Skipped when no metrics or no dead-letter store is wired, and the sample is disabled after the
   * first {@link UnsupportedOperationException} from a store that does not support {@code
   * countPending()}. A transient count failure is logged and swallowed so it never disturbs the
   * caller's loop; the gauge simply holds its last value.
   */
  void sampleDeadLetterBacklog() {
    if (metrics == StreamRuneMetrics.NOOP
        || deadLetterStore == null
        || !deadLetterBacklogSamplingSupported) {
      return;
    }
    try {
      metrics.recordProjectionDeadLetterBacklog(deadLetterStore.countPending());
    } catch (UnsupportedOperationException _) {
      deadLetterBacklogSamplingSupported = false;
      logger.debug(
          "ProjectionDeadLetterStore {} does not support countPending(); projection dead-letter"
              + " backlog gauge disabled",
          deadLetterStore.getClass().getSimpleName());
    } catch (RuntimeException e) {
      logger.warn("Failed to sample projection dead-letter backlog this cycle: {}", e.getMessage());
    }
  }
}
