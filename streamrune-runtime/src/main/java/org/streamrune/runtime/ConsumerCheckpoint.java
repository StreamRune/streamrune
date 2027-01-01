package org.streamrune.runtime;

import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;

/**
 * The checkpoint of one projection in one store: where its position is read, stamped with the
 * leadership epoch, advanced and rewound.
 *
 * <p>It holds the {@link OffsetStore} the position is read from and the {@link
 * AtomicBatchProcessor} that commits it. Both come from the same source: a {@link
 * CheckpointTarget}, or the runner's own pair. A target's processor is never paired with the
 * runner's offset store, nor the reverse, because a processor's guards (epoch fence, overlap and
 * monotonic checks) only protect the checkpoint it writes itself. Every call uses the name the
 * checkpoint was built for.
 *
 * <p>It keeps no position of its own and catches nothing: each call goes to the store, and what the
 * store throws reaches the caller.
 */
final class ConsumerCheckpoint {

  private static final Logger logger = LoggerFactory.getLogger(ConsumerCheckpoint.class);

  // An empty batch has nothing to write to the read model.
  private static final AtomicBatchProcessor.ProjectionUpdater WRITES_NOTHING = repository -> {};

  private final ProjectionName name;
  private final OffsetStore positions;
  private final AtomicBatchProcessor commits;
  private final String targetName;

  private ConsumerCheckpoint(
      ProjectionName name, OffsetStore positions, AtomicBatchProcessor commits, String targetName) {
    this.name = name;
    this.positions = positions;
    this.commits = commits;
    this.targetName = targetName;
  }

  /**
   * The checkpoint of {@code name} in a runner's own pair.
   *
   * @param name the projection
   * @param positions the offset store its position is read from and reset in
   * @param commits the processor that commits its batches and advances {@code positions}
   * @param targetName the name of the checkpoint target the pair came from, or {@code null} for a
   *     pair without a name
   * @return the checkpoint
   */
  static ConsumerCheckpoint of(
      ProjectionName name, OffsetStore positions, AtomicBatchProcessor commits, String targetName) {
    return new ConsumerCheckpoint(name, positions, commits, targetName);
  }

  /**
   * The checkpoint of {@code name} in a {@link CheckpointTarget} handed to a single-registration
   * runner's {@code run} or {@code reset}.
   *
   * @param name the projection
   * @param target the target, or {@code null}
   * @param runnerName the runner type, for the message
   * @param ownPairCall the call that uses the runner's own pair instead, for the message
   * @return the checkpoint, with the target's name
   * @throws IllegalArgumentException if {@code target} is {@code null}
   */
  static ConsumerCheckpoint ofTarget(
      ProjectionName name, CheckpointTarget target, String runnerName, String ownPairCall) {
    if (target == null) {
      throw new IllegalArgumentException(
          runnerName
              + " projection '"
              + LogSanitizer.sanitizeForLog(name.value())
              + "': target is required; call "
              + ownPairCall
              + " to use the runner's own pair");
    }
    return of(name, target.checkpoints(), target.processor(), target.name());
  }

  /**
   * The checkpoint of one registration of a multi-registration runner: in its {@code target} when
   * it has one, otherwise in the runner's default pair.
   *
   * @param name the registration's name
   * @param target the registration's target, or {@code null}
   * @param defaultPositions the runner-wide offset store, or {@code null}
   * @param defaultCommits the runner-wide processor, or {@code null}
   * @param runnerName the runner type, for the message
   * @return the registration's checkpoint
   * @throws IllegalArgumentException if the registration has no target and the runner no default
   *     pair
   */
  static ConsumerCheckpoint resolve(
      ProjectionName name,
      CheckpointTarget target,
      OffsetStore defaultPositions,
      AtomicBatchProcessor defaultCommits,
      String runnerName) {
    if (target != null) {
      return of(name, target.checkpoints(), target.processor(), target.name());
    }
    if (defaultPositions == null || defaultCommits == null) {
      throw new IllegalArgumentException(
          runnerName
              + " projection '"
              + LogSanitizer.sanitizeForLog(name.value())
              + "' has no checkpoint source: register it with a CheckpointTarget, or give the"
              + " runner a default pair — offsetStore and atomicProcessor (the"
              + " JdbcProjectionRepository your TRANSACTIONAL_LOCAL projections write to, or"
              + " AtomicBatchProcessor.nonAtomicAtLeastOnce() for AT_LEAST_ONCE_IDEMPOTENT"
              + " projections)");
    }
    return of(name, defaultPositions, defaultCommits, null);
  }

  /**
   * Refuses half a runner-wide default pair: an offset store without a processor, or a processor
   * without an offset store. Both or neither; neither means every registration must bring a target.
   *
   * @param offsetStore the runner-wide offset store, or {@code null}
   * @param atomicProcessor the runner-wide processor, or {@code null}
   * @throws IllegalArgumentException if exactly one of the two is set
   */
  static void requireWholeDefaultPair(
      OffsetStore offsetStore, AtomicBatchProcessor atomicProcessor) {
    if (offsetStore != null && atomicProcessor == null) {
      throw new IllegalArgumentException(
          "atomicProcessor is required: pass the JdbcProjectionRepository your"
              + " TRANSACTIONAL_LOCAL projections write to, or"
              + " AtomicBatchProcessor.nonAtomicAtLeastOnce() for a runner of"
              + " AT_LEAST_ONCE_IDEMPOTENT projections. The runner-wide offsetStore and"
              + " atomicProcessor are a pair: set both, or neither and register every projection"
              + " with a CheckpointTarget.");
    }
    if (offsetStore == null && atomicProcessor != null) {
      throw new IllegalArgumentException(
          "offsetStore is required: the runner-wide atomicProcessor commits the checkpoints of"
              + " every registration without a CheckpointTarget, and those checkpoints are read"
              + " from the runner-wide offsetStore. Set both, or neither and register every"
              + " projection with a CheckpointTarget.");
    }
  }

  /** The offset committed last; {@link GlobalOffset#initial()} when there is none. */
  GlobalOffset position() {
    return positions.getLastOffset(name);
  }

  /** The offset the projection began after, when the store has recorded it. */
  Optional<GlobalOffset> start() {
    return positions.startOffset(name);
  }

  /**
   * Stamps the leadership epoch, so that commits under an older epoch are rejected.
   *
   * @param epoch the epoch of the lease held
   */
  void stamp(long epoch) {
    commits.stampFencingEpoch(name, epoch);
  }

  /**
   * Hands {@code chunk} to {@code updater} and advances the checkpoint to {@code to}. Whether both
   * happen in one transaction is the processor's property ({@link
   * AtomicBatchProcessor#transactional()}).
   *
   * @param chunk the events to commit
   * @param to the checkpoint after the commit
   * @param epoch the epoch of the lease held, or 0 when the commit is not fenced
   * @param updater processes the chunk
   * @param writesReadModel whether the projection writes through the processor's repository; only
   *     then is its read model prepared before the commit
   */
  void commit(
      List<EventEnvelope> chunk,
      GlobalOffset to,
      long epoch,
      AtomicBatchProcessor.ProjectionUpdater updater,
      boolean writesReadModel) {
    if (writesReadModel) {
      commits.prepareReadModel(name);
    }
    commits.executeAtomically(name, chunk, to, epoch, updater, positions);
  }

  /**
   * Advances the checkpoint past events that are not processed, by committing an empty batch: a
   * processor that fences its checkpoint rejects a superseded epoch here as it does for a chunk. A
   * plain {@link OffsetStore#saveOffset} carries no epoch to reject.
   *
   * @param to the checkpoint after the advance
   * @param epoch the epoch of the lease held, or 0 when the advance is not fenced
   */
  void advance(GlobalOffset to, long epoch) {
    commits.executeAtomically(name, List.of(), to, epoch, WRITES_NOTHING, positions);
  }

  /**
   * Rewinds the checkpoint to the first event through the unguarded {@link OffsetStore#reset} (a
   * {@code saveOffset(initial())} would be no-op'd by the monotonic guard), then reads it back: a
   * reset that returns without rewinding fails loudly instead of letting a rebuild quietly resume
   * from the old offset. One that began at the head is rewound to the first event, not to that
   * head; a {@code WARN} says so.
   *
   * @throws IllegalStateException if the checkpoint is not at {@link GlobalOffset#initial()} after
   *     the reset
   */
  void reset() {
    Optional<GlobalOffset> start = positions.startOffset(name);
    positions.reset(name);
    GlobalOffset after = positions.getLastOffset(name);
    if (!GlobalOffset.initial().equals(after)) {
      throw new IllegalStateException(
          "OffsetStore.reset(\""
              + LogSanitizer.sanitizeForLog(name.value())
              + "\") of "
              + (targetName == null
                  ? "the runner's default offset store"
                  : "checkpoint target '" + LogSanitizer.sanitizeForLog(targetName) + "'")
              + " returned but the checkpoint did not rewind to initial (still at "
              + after.value()
              + "); this OffsetStore's reset() is not performing an unguarded rewind as required by"
              + " the OffsetStore contract.");
    }
    if (start.isPresent() && start.get().value() > 0) {
      logger.warn(
          "Projection '{}' began at the head, after offset {}. Reset, it replays from the first"
              + " event, so it also handles the events up to that offset, which it has never handled",
          LogSanitizer.sanitizeForLog(name.value()),
          start.get().value());
    }
  }

  /**
   * Checks that the processor can store read models under the projection's name.
   *
   * @throws IllegalArgumentException if the processor refuses the name
   */
  void requireNameFits() {
    commits.checkProjectionName(name);
  }

  /** The processor's label for logs and messages, naming the target when there is one. */
  String label() {
    return ProjectionDeliveryPolicy.processorLabel(commits, targetName);
  }

  /** The checkpoint target's name, or {@code null} for a runner's own pair without a name. */
  String targetName() {
    return targetName;
  }

  /** The offset store the position is read from. */
  OffsetStore checkpoints() {
    return positions;
  }

  /** The processor that commits the checkpoint. */
  AtomicBatchProcessor processor() {
    return commits;
  }
}
