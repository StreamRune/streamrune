package org.streamrune.runtime;

import org.slf4j.Logger;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;

/**
 * Asks a projection runner's {@link ProjectionErrorClassifier} about a failed batch; shared by
 * {@link ContinuousProjectionRunner} and {@link ScheduledProjectionRunner}.
 */
final class ProjectionErrorClassification {
  private ProjectionErrorClassification() {}

  /**
   * What {@code classifier} calls {@code failure}. A classifier that throws is logged at ERROR and
   * its answer taken as {@link ProjectionErrorClass#POISON}: let out of the runner's failure
   * handling, its exception would have a live batch delivered again and again without ever being
   * given up, and would end a catch-up.
   */
  static ProjectionErrorClass classify(
      ProjectionErrorClassifier classifier,
      ProjectionName projectionName,
      Exception failure,
      Logger logger) {
    try {
      return classifier.classify(failure);
    } catch (RuntimeException classifierFailure) {
      logger.error(
          "Projection '{}': the ProjectionErrorClassifier threw on a failed batch; treating the"
              + " failure as POISON: {}",
          LogSanitizer.sanitizeForLog(projectionName.value()),
          failure.getClass().getName(),
          classifierFailure);
      return ProjectionErrorClass.POISON;
    }
  }
}
