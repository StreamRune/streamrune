package org.streamrune.core;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StoredLength;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * Records commands already processed under a caller-supplied {@link IdempotencyKey} so a
 * redelivered command (e.g. a saga command after broker at-least-once redelivery) applies its
 * events effectively once. The read and prune sides of the command inbox live here; the atomic
 * write of a new inbox row happens inside the event-store append transaction (see {@link
 * EventStore#appendWithKey}) — the same split used by the transactional outbox between {@code
 * OutboxStore} reads and its same-transaction writes.
 *
 * <p>The typical call sequence is:
 *
 * <ol>
 *   <li>{@link #find} — before executing a command, check whether the key was already processed. If
 *       present, return the recorded result immediately (no handler, no events).
 *   <li>{@link EventStore#appendWithKey} — on a cache miss, execute the handler and commit the
 *       inbox row + events atomically.
 *   <li>{@link #deleteProcessedBefore} — called periodically by {@code InboxRetentionSweeper} to
 *       prune old rows; the window must exceed the maximum redelivery horizon.
 * </ol>
 */
public interface CommandInbox {

  /**
   * The longest command type, in code points: the width of the {@code command_type} columns. A
   * longer one is refused by {@link #requireCommandType} before anything is written.
   */
  int MAX_COMMAND_TYPE_LENGTH = 255;

  /**
   * Checks a command type: present and at most {@value #MAX_COMMAND_TYPE_LENGTH} characters,
   * counted in code points as the {@code command_type VARCHAR(255)} columns count it. Every {@link
   * EventStore#appendWithKey} implementation calls it before it writes anything, and {@link
   * InboxResult} calls it on construction.
   *
   * @param commandType the command type
   * @return {@code commandType}
   * @throws NullPointerException if {@code commandType} is {@code null}
   * @throws IllegalArgumentException if it is longer than {@value #MAX_COMMAND_TYPE_LENGTH}
   *     characters; the message states the length and the maximum and does not echo the value
   */
  static String requireCommandType(String commandType) {
    Objects.requireNonNull(commandType, "commandType is required");
    return StoredLength.requireAtMost(commandType, MAX_COMMAND_TYPE_LENGTH, "commandType");
  }

  /**
   * Returns the recorded result for {@code key}, or empty if this command was never processed.
   *
   * @param key the idempotency key of the command
   * @return the recorded result, or empty if the command was never processed
   */
  Optional<InboxResult> find(IdempotencyKey key);

  /**
   * Deletes inbox rows processed strictly before {@code cutoff}, in batches, consulting {@code
   * stop} before every batch (see {@link StopSignal}): once it asks to stop, no further batch
   * starts, and the rows the committed batches deleted stay deleted.
   *
   * @param cutoff rows processed strictly before this instant are deleted
   * @param stop consulted before every batch; {@link StopSignal#NEVER} deletes every eligible row
   * @return the number of rows deleted
   * @throws NullPointerException if {@code cutoff} is {@code null}
   * @throws IllegalArgumentException if {@code stop} is {@code null}; no row is deleted
   */
  int deleteProcessedBefore(Instant cutoff, StopSignal stop);

  /**
   * The recorded outcome of an already-processed command, enough to reconstruct its result.
   *
   * @param key the idempotency key of the command
   * @param commandType the command type the key was recorded under
   * @param streamId the stream the command targeted
   * @param finalVersion the version of the stream after the command
   * @param globalOffsets the global offsets of the events the command appended
   * @param processedAt when the command was processed
   */
  record InboxResult(
      IdempotencyKey key,
      String commandType,
      StreamId streamId,
      Version finalVersion,
      List<GlobalOffset> globalOffsets,
      Instant processedAt) {
    /** Checks the components and copies the offsets. */
    public InboxResult {
      Objects.requireNonNull(key, "key is required");
      requireCommandType(commandType);
      Objects.requireNonNull(streamId, "streamId is required");
      Objects.requireNonNull(finalVersion, "finalVersion is required");
      Objects.requireNonNull(globalOffsets, "globalOffsets is required");
      globalOffsets = List.copyOf(globalOffsets);
      Objects.requireNonNull(processedAt, "processedAt is required");
    }

    /**
     * Fails closed unless this recorded row was produced by the very command now presenting the
     * same key: both {@link #commandType()} and {@link #streamId()} must match. {@link
     * EventStore#appendWithKey}'s claim-loser branch in <em>every</em> implementation must call
     * this BEFORE returning the row's offsets and version.
     *
     * <p><b>Why it lives here.</b> The command bus's sequential pre-check cannot be the only guard.
     * Two concurrent executions presenting the same key both miss that pre-check (neither inbox row
     * is committed yet), so the loser reaches the store's claim-loser branch, which without the
     * guard would return the WINNER's {@code globalOffsets}/{@code finalVersion} with {@code
     * alreadyApplied == true} and no comparison at all. The losing caller would be told its command
     * had succeeded — its events never appended and never to be, the key being permanently claimed
     * — and the result would carry another aggregate's stream metadata: the same two inputs would
     * produce either a loud rejection or a silent false success depending purely on timing. One
     * shared guard, called from every path, keeps the verdict identical; a per-call-site copy lets
     * the paths diverge.
     *
     * <p>Both discriminators are {@code NOT NULL} columns of the inbox table in the event-store
     * baseline, so every recorded row carries them.
     *
     * <p>The key, both command types and both stream ids render through {@code
     * LogSanitizer.sanitizeForLog}: the key is caller-supplied, a key rebuilt through {@link
     * IdempotencyKey}'s decode door keeps no charset rule, and the message is persisted — {@code
     * AuditCommandInterceptor} writes it into {@code audit_log} — as well as logged.
     *
     * <p>The comparison of the command types is exact. The command bus applies the same two
     * discriminators through its {@link CommandTypeRegistry}, so that a row recorded under a former
     * name of the command (an alias) is answered as the command's own, and stamps the conflicts it
     * raises or re-examines ({@link IdempotencyKeyConflictException#recordedName()}).
     *
     * @param presentedCommandType the command type presenting the key now, as the bus names it
     * @param presentedStreamId the typed stream the presenting command targets; the same id value
     *     under another aggregate type is another stream
     * @throws IdempotencyKeyConflictException if either discriminator differs from the recorded
     *     one; the exception is {@link IdempotencyKeyConflictException.RecordedName#UNSTAMPED
     *     unstamped}
     * @hidden
     */
    @Internal
    public void requireBoundTo(String presentedCommandType, StreamId presentedStreamId) {
      if (commandType.equals(presentedCommandType) && streamId.equals(presentedStreamId)) {
        return;
      }
      throw new IdempotencyKeyConflictException(
          key, commandType, streamId, presentedCommandType, presentedStreamId);
    }
  }
}
