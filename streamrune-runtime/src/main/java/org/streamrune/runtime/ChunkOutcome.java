package org.streamrune.runtime;

import java.time.Duration;

/**
 * What one chunk of events came to in {@link ProjectionConsumer#applyChunk}. The caller owns the
 * loop: it waits, reads again, or ends.
 */
sealed interface ChunkOutcome {

  /** The chunk is processed and the checkpoint is at its end. */
  record Committed() implements ChunkOutcome {}

  /** The chunk was skipped or dead-lettered, and the checkpoint is at its end. */
  record GivenUp() implements ChunkOutcome {}

  /**
   * The checkpoint did not move past the chunk. After the wait the events are read again from it.
   *
   * @param backoff the time until the next try
   * @param cause what failed: the chunk, the save of its checkpoint, or the checkpoint's move past
   *     a chunk that is given up. The consumer has logged it
   */
  record Retry(Duration backoff, RuntimeException cause) implements ChunkOutcome {}

  /**
   * Another transaction holds the checkpoint row, so the chunk was not processed, or not yet given
   * up. After the wait the events are read again from the checkpoint, which the holder may have
   * moved.
   *
   * @param backoff the time until the next try
   * @param cause how the store reported the held row
   */
  record RowHeld(Duration backoff, RuntimeException cause) implements ChunkOutcome {}

  /**
   * The overlap or the monotonic guard rejected the commit: the checkpoint is ahead of the one the
   * chunk was read from. Reading again from it resolves this.
   *
   * @param cause the rejection
   */
  record Rejected(RuntimeException cause) implements ChunkOutcome {}

  /**
   * This instance does not lead, a newer leader's epoch rejected the commit, or the lease the chunk
   * began under is gone. Whoever leads reads the chunk again.
   */
  record LeaseLost() implements ChunkOutcome {}

  /**
   * The chunk failed, or its commit was rejected once too often, while the run stops or after it
   * has ended. It is read again on the next start.
   */
  record Stopping() implements ChunkOutcome {}

  /**
   * The projection has halted: the consumer has halted the run and commits nothing more. Every
   * later chunk has this same outcome.
   *
   * @param failure what ends the run; its cause is the chunk's last failure, or the rejection
   * @param reason the text the runner reports as its last error
   */
  record Terminal(RuntimeException failure, String reason) implements ChunkOutcome {}
}
