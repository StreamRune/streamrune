package org.streamrune.runtime;

import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.types.LogSanitizer;

/** The one WARN of a projection runner built with a batch size above the fetch size. */
final class ProjectionBatchingWarning {

  private static final String TEXT =
      "{}: the batch size is above the fetch size ({}). While a projection catches up, a batch holds"
          + " at most the fetch size: raise fetchSize to the batch size";

  private ProjectionBatchingWarning() {}

  /** Logs the sizes of a runner of one projection. */
  static void log(Logger logger, String runner, ProjectionBatching sizes) {
    if (sizes.batchSize() > sizes.fetchSize()) {
      logger.warn(TEXT, runner, written(sizes));
    }
  }

  /** Logs one line for the projections of {@code sizes} whose batch size is above the page. */
  static void logEach(Logger logger, String runner, Map<String, ProjectionBatching> sizes) {
    List<String> above =
        sizes.entrySet().stream()
            .filter(entry -> entry.getValue().batchSize() > entry.getValue().fetchSize())
            .map(
                entry ->
                    "projection '"
                        + LogSanitizer.sanitizeForLog(entry.getKey())
                        + "': "
                        + written(entry.getValue()))
            .toList();
    if (!above.isEmpty()) {
      logger.warn(TEXT, runner, String.join("; ", above));
    }
  }

  private static String written(ProjectionBatching sizes) {
    return "batchSize " + sizes.batchSize() + ", fetchSize " + sizes.fetchSize();
  }
}
