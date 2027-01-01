package org.streamrune.runtime;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.ProjectionName;

/**
 * The metrics recording a projection runner does, shared by {@link ScheduledProjectionRunner},
 * {@link ContinuousProjectionRunner} and {@link PollingProjectionRunner}. The sink is guarded
 * ({@link GuardedMetrics}), so a metrics failure never disrupts projection processing; a sample of
 * one projection goes through a guard owned by the runner and that projection, so its WARN names
 * both.
 *
 * <p>Each runner owns one instance and passes in its own logger, so every line keeps the runner's
 * logger name. A scheduled runner's projection threads share the instance, and the runners of a
 * {@link MultiProjectionRunner} share its {@link DeadLetterBacklog}.
 */
final class ProjectionRunnerMetrics {

  /** The runner's guard, for the samples that name no projection. */
  private final StreamRuneMetrics metrics;

  /** One guard per projection, created on its first sample. */
  private final Map<ProjectionName, StreamRuneMetrics> perProjection = new ConcurrentHashMap<>();

  private final String owner;
  private final DeadLetterBacklog backlog;
  private final Logger logger;

  /**
   * @param metrics the runner's metrics sink; not {@code null}
   * @param backlog the backlog of the runner's dead-letter store, shared with the other runners
   *     over that store
   * @param logger the owning runner's logger; not {@code null}
   */
  ProjectionRunnerMetrics(StreamRuneMetrics metrics, DeadLetterBacklog backlog, Logger logger) {
    this.logger = Objects.requireNonNull(logger, "logger is required");
    String name = logger.getName();
    this.owner = name.substring(name.lastIndexOf('.') + 1);
    this.metrics = GuardedMetrics.of(Objects.requireNonNull(metrics, "metrics is required"), owner);
    this.backlog = Objects.requireNonNull(backlog, "backlog is required");
  }

  /** The guard whose WARN names this runner and {@code projectionName}. */
  private StreamRuneMetrics of(ProjectionName projectionName) {
    return perProjection.computeIfAbsent(
        projectionName, p -> GuardedMetrics.of(metrics, owner + "[" + p.value() + "]"));
  }

  /** Records {@code count} processed events. */
  void recordProcessed(ProjectionName projectionName, int count) {
    StreamRuneMetrics guarded = of(projectionName);
    for (int i = 0; i < count; i++) {
      guarded.recordProjectionProcessed(projectionName);
    }
  }

  /** Records a failed batch. */
  void recordFailed(ProjectionName projectionName) {
    of(projectionName).recordProjectionFailed(projectionName);
  }

  /** Records the delivery-mode gauge. */
  void recordDeliveryMode(ProjectionName projectionName, ProjectionDeliveryMode mode) {
    of(projectionName).recordProjectionDeliveryMode(projectionName, mode);
  }

  /** Records a dead-lettered batch; called once the checkpoint has moved past it. */
  void recordDeadLettered(ProjectionName projectionName) {
    of(projectionName).recordProjectionDeadLettered(projectionName);
  }

  /** Records a batch given up under SKIP; called once the checkpoint has moved past it. */
  void recordSkipped(ProjectionName projectionName) {
    of(projectionName).recordProjectionSkipped(projectionName);
  }

  /** Records a batch's duration. */
  void recordDuration(ProjectionName projectionName, long durationNanos) {
    of(projectionName).recordProjectionDuration(projectionName, durationNanos);
  }

  /**
   * Samples the projection dead-letter backlog gauge ({@code
   * streamrune.projections.dead_letter_backlog}) — the projection analog of {@code
   * DeadLetterRetryRunner.sampleObservability} — unless a runner over the same store has done so
   * within {@link DeadLetterBacklog#INTERVAL}. The scheduled runner calls it at every fire and
   * before every page; the continuous runner in every LIVE wait cycle, in every STANDBY poll and
   * before every catch-up page. Skipped when no metrics or no dead-letter store is wired, and the
   * sample is disabled after the first {@link UnsupportedOperationException} from a store that does
   * not support {@code countPending()}. A transient count failure is logged and swallowed so it
   * never disturbs the caller's loop; the gauge simply holds its last value.
   */
  void sampleDeadLetterBacklog() {
    if (metrics != StreamRuneMetrics.NOOP && backlog.isDue()) {
      backlog.sample(metrics, logger);
    }
  }

  /** The sample after a dead-letter write: at once, but once a second at most. */
  void sampleDeadLetterBacklogAfterWrite() {
    if (metrics != StreamRuneMetrics.NOOP && backlog.isDueAfterWrite()) {
      backlog.sample(metrics, logger);
    }
  }

  /** The sample at the end of a scheduled drain, when its last entries were not counted yet. */
  void sampleUncountedDeadLetters() {
    if (metrics != StreamRuneMetrics.NOOP && backlog.hasUncounted()) {
      backlog.sample(metrics, logger);
    }
  }
}
