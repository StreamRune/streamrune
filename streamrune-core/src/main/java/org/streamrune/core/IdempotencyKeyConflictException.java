package org.streamrune.core;

import java.util.Objects;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StreamId;

/**
 * Thrown when an {@link IdempotencyKey} is presented by a command other than the one it was
 * recorded for in the {@link CommandInbox}: another command type, another stream, or both. The
 * recorded row is never turned into the presenting command's result.
 *
 * <p>It is an {@link IllegalArgumentException}, so every caller that rejects a misused key keeps
 * its verdict: {@link CommandFailureClassification} treats it as a {@link
 * CommandFailureClassification#isPermanentRejection permanent rejection} (not dead-lettered, not
 * counted by the circuit breaker), and an application that answers an {@code
 * IllegalArgumentException} as a client error answers this one so.
 *
 * <p><b>The recorded name.</b> A conflict whose stream matches and whose recorded command type is
 * one this release does not know is a different failure from a key reused by another command: the
 * command class was renamed without keeping its stored name (a missing pin or alias). The command
 * bus, which has the {@link CommandTypeRegistry}, tells the two apart and stamps the exception it
 * throws with {@link #recordedName()}: {@link RecordedName#KNOWN} or {@link RecordedName#UNKNOWN}.
 * A conflict no bus re-examined, such as one an event store raises itself, is {@link
 * RecordedName#UNSTAMPED}.
 */
public final class IdempotencyKeyConflictException extends IllegalArgumentException {

  /** What the command bus found the recorded command type to be. */
  public enum RecordedName {
    /**
     * The recorded command type resolves to a command class this release registers: another class,
     * or the presenting class on another stream.
     */
    KNOWN,
    /** No command class this release registers answers to the recorded command type. */
    UNKNOWN,
    /** No command bus examined the recorded command type. */
    UNSTAMPED
  }

  /** The key presented twice. */
  private final IdempotencyKey key;

  /** The command type the inbox row records, as stored. */
  private final String recordedCommandType;

  /** The stream the inbox row records. */
  private final StreamId recordedStreamId;

  /** The command type that presents the key. */
  private final String presentedCommandType;

  /** The stream the presenting command targets. */
  private final StreamId presentedStreamId;

  /** What the command bus found the recorded command type to be. */
  private final RecordedName recordedName;

  /**
   * Creates an {@link RecordedName#UNSTAMPED unstamped} conflict.
   *
   * @param key the key presented twice
   * @param recordedCommandType the command type the inbox row records
   * @param recordedStreamId the stream the inbox row records
   * @param presentedCommandType the command type that presents the key
   * @param presentedStreamId the stream the presenting command targets
   * @throws NullPointerException if any argument is {@code null}
   */
  public IdempotencyKeyConflictException(
      IdempotencyKey key,
      String recordedCommandType,
      StreamId recordedStreamId,
      String presentedCommandType,
      StreamId presentedStreamId) {
    this(
        key,
        recordedCommandType,
        recordedStreamId,
        presentedCommandType,
        presentedStreamId,
        RecordedName.UNSTAMPED);
  }

  private IdempotencyKeyConflictException(
      IdempotencyKey key,
      String recordedCommandType,
      StreamId recordedStreamId,
      String presentedCommandType,
      StreamId presentedStreamId,
      RecordedName recordedName) {
    super(
        message(
            Objects.requireNonNull(key, "key is required"),
            Objects.requireNonNull(recordedCommandType, "recordedCommandType is required"),
            Objects.requireNonNull(recordedStreamId, "recordedStreamId is required"),
            Objects.requireNonNull(presentedCommandType, "presentedCommandType is required"),
            Objects.requireNonNull(presentedStreamId, "presentedStreamId is required"),
            recordedName));
    this.key = key;
    this.recordedCommandType = recordedCommandType;
    this.recordedStreamId = recordedStreamId;
    this.presentedCommandType = presentedCommandType;
    this.presentedStreamId = presentedStreamId;
    this.recordedName = recordedName;
  }

  /**
   * Returns a copy of this conflict stamped with what the recorded command type is to the bus that
   * re-examined it. The copy keeps every field, the stack trace, the cause and the suppressed
   * exceptions; its message adds what the stamp means. A stamped conflict may be stamped again: the
   * bus that re-examines it last is the authority on its own registry.
   *
   * @param recordedName what the recorded command type is to the bus's registry: {@link
   *     RecordedName#KNOWN} or {@link RecordedName#UNKNOWN}
   * @return the stamped copy
   * @throws IllegalArgumentException if {@code recordedName} is {@link RecordedName#UNSTAMPED}
   * @throws NullPointerException if {@code recordedName} is {@code null}
   */
  public IdempotencyKeyConflictException withRecordedName(RecordedName recordedName) {
    Objects.requireNonNull(recordedName, "recordedName is required");
    if (recordedName == RecordedName.UNSTAMPED) {
      throw new IllegalArgumentException(
          "A stamp says what the recorded command type is: KNOWN or UNKNOWN, not UNSTAMPED");
    }
    var stamped =
        new IdempotencyKeyConflictException(
            key,
            recordedCommandType,
            recordedStreamId,
            presentedCommandType,
            presentedStreamId,
            recordedName);
    stamped.setStackTrace(getStackTrace());
    if (getCause() != null) {
      stamped.initCause(getCause());
    }
    for (Throwable suppressed : getSuppressed()) {
      stamped.addSuppressed(suppressed);
    }
    return stamped;
  }

  private static String message(
      IdempotencyKey key,
      String recordedCommandType,
      StreamId recordedStreamId,
      String presentedCommandType,
      StreamId presentedStreamId,
      RecordedName recordedName) {
    String conflict =
        "idempotency key '"
            + LogSanitizer.sanitizeForLog(key.value())
            + "' was recorded for command type "
            + LogSanitizer.sanitizeForLog(recordedCommandType)
            + " on stream "
            + LogSanitizer.sanitizeForLog(recordedStreamId.value())
            + " but was presented with "
            + LogSanitizer.sanitizeForLog(presentedCommandType)
            + " on stream "
            + LogSanitizer.sanitizeForLog(presentedStreamId.value())
            + " — keys must not be reused across commands";
    return switch (recordedName) {
      case UNSTAMPED -> conflict;
      case KNOWN ->
          conflict
              + "; the recorded command type names a registered command class: another class, or"
              + " this class on another stream";
      case UNKNOWN ->
          conflict
              + "; no command class answers to the recorded command type: if the command class"
              + " was renamed, pin the recorded name in the release that renames it, or, once a"
              + " release has stored its new name, keep that name and add the recorded one as an"
              + " alias";
    };
  }

  /**
   * The key presented twice.
   *
   * @return the key presented twice
   */
  public IdempotencyKey key() {
    return key;
  }

  /**
   * The command type the inbox row records, as stored.
   *
   * @return the command type the inbox row records, as stored
   */
  public String recordedCommandType() {
    return recordedCommandType;
  }

  /**
   * The stream the inbox row records.
   *
   * @return the stream the inbox row records
   */
  public StreamId recordedStreamId() {
    return recordedStreamId;
  }

  /**
   * The command type that presents the key.
   *
   * @return the command type that presents the key
   */
  public String presentedCommandType() {
    return presentedCommandType;
  }

  /**
   * The stream the presenting command targets.
   *
   * @return the stream the presenting command targets
   */
  public StreamId presentedStreamId() {
    return presentedStreamId;
  }

  /**
   * True when the presenting command targets the stream the inbox row records.
   *
   * @return {@code true} if both streams are the same
   */
  public boolean sameStream() {
    return recordedStreamId.equals(presentedStreamId);
  }

  /**
   * What the command bus found the recorded command type to be; {@link RecordedName#UNSTAMPED} when
   * no bus examined it.
   *
   * @return what the command bus found the recorded command type to be
   */
  public RecordedName recordedName() {
    return recordedName;
  }
}
