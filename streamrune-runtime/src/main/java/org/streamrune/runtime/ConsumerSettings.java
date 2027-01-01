package org.streamrune.runtime;

import java.time.Duration;
import org.streamrune.core.projection.ProjectionBatching;

/**
 * The numbers a {@link ProjectionConsumer} works with.
 *
 * @param sizes the events read at a time and applied at a time
 * @param onFailure what a failed chunk leads to
 * @param maxFailuresInARow the failures in a row after which a chunk is given up or the projection
 *     halts
 * @param failureBackoffUnit the unit of the wait after a failed chunk
 * @param retryInitialBackoff the first wait after a failed read or checkpoint save, or for a held
 *     checkpoint row
 * @param retryMaxBackoff the longest such wait
 * @param readPoisonBound the reads in a row that cannot succeed after which the projection halts
 */
record ConsumerSettings(
    ProjectionBatching sizes,
    FailureRule onFailure,
    int maxFailuresInARow,
    Duration failureBackoffUnit,
    Duration retryInitialBackoff,
    Duration retryMaxBackoff,
    int readPoisonBound) {}
