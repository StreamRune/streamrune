package org.streamrune.runtime;

import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.streamrune.core.projection.ProjectionBatchSize;
import org.streamrune.core.types.LogSanitizer;

/** The one WARN a projection runner's builder logs for a batch size above the fetch size. */
final class ProjectionBatchSizeWarning {

  private static final String TEXT =
      "{}: the batch size is above the fetch size ({}). While a projection catches up, a batch holds"
          + " at most the fetch size: raise fetchSize to the batch size";

  private ProjectionBatchSizeWarning() {}

  /** Logs the sizes of a runner of one projection. */
  static void log(Logger logger, String runner, ProjectionBatchSize sizes) {
    if (!sizes.batchFitsThePage()) {
      logger.warn(TEXT, runner, written(sizes));
    }
  }

  /** Logs one line for the projections of {@code sizes} whose batch size is above the page. */
  static void logEach(Logger logger, String runner, Map<String, ProjectionBatchSize> sizes) {
    List<String> above =
        sizes.entrySet().stream()
            .filter(entry -> !entry.getValue().batchFitsThePage())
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

  private static String written(ProjectionBatchSize sizes) {
    return "batchSize " + sizes.batchSize() + ", fetchSize " + sizes.fetchSize();
  }
}
