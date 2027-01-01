package org.streamrune.core.outbox;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.util.Objects;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StoredLength;
import org.streamrune.core.types.StreamId;

/**
 * An immutable snapshot of a single outbox message.
 *
 * <p>Use the {@link #pending} factories to create a new entry ready for delivery. The {@code
 * payload} is a JSON string (produced by the caller) and {@code payloadType} names the event type
 * for receivers. A store may normalise the payload text (whitespace, key order): an entry read back
 * from a store carries the same JSON document, not necessarily the same characters. {@code
 * payloadType} is at most {@value #MAX_PAYLOAD_TYPE_LENGTH} characters, counted in code points as
 * the {@code outbox_events.payload_type VARCHAR(255)} column counts it, so an entry that is
 * accepted here is stored by every outbox store.
 *
 * <p>{@code streamId} names the stream whose delivery order the consumer depends on — normally the
 * event's own stream. On a {@link OutboxOrderingMode#STRICT_PER_AGGREGATE} channel it is mandatory
 * (see {@link OutboxOrderingMode}); on an {@link OutboxOrderingMode#AVAILABILITY_FIRST} channel it
 * is an optional partition key. Publishers that support partitioned transports (e.g. Kafka) use its
 * text form {@code <aggregateType>:<aggregateId>} as the partition key, keeping all entries of one
 * stream on one partition. When {@code null}, publishers fall back to the entry id.
 *
 * <p>{@code lastError}, {@code processedAt}, and {@code nextRetryAt} are nullable — they are only
 * set after at least one delivery attempt. {@code skip} is the operator's audit record and is
 * non-null iff {@code status == SKIPPED}.
 *
 * <p>{@code traceLink} names the span of the command whose append wrote the entry, so the relay's
 * {@code outbox/publish} span links to that command's trace. It is never {@code null}: an entry
 * without a link carries {@link SpanLink#NONE}, which the {@link #pending} factories set and a
 * {@code null} argument reads as, and the span of such an entry has no link. The event store fills
 * it from the metadata of the event the entry was derived from (its {@link
 * org.streamrune.core.EventMetadata#spanContext() spanContext}, through {@link
 * SpanLink#of(org.streamrune.core.EventMetadata)}) when it writes the entry in the append
 * transaction, replacing any link a mapper or a caller set; an {@link OutboxEventMapper} builds its
 * entries without it. A standalone {@link OutboxStore#save} stores the link the entry carries. It
 * stays {@code NONE} when the command was not traced, and a store keeps only a link whose ids are
 * valid W3C ids ({@link SpanLink#isW3c()}): a stored link that is not one, or none at all, reads
 * back as {@code NONE}. In JSON the property is left out when it is {@code NONE}.
 *
 * <p>{@link #toString()} identifies the message and leaves out the payload and {@code lastError}: a
 * payload holds personal data in the clear, and a transport's error can quote it.
 *
 * @param id the entry identifier
 * @param payload the JSON payload
 * @param payloadType the event type name for receivers
 * @param streamId the stream whose delivery order the consumer depends on, or {@code null}
 * @param status the delivery status
 * @param attempts the number of delivery attempts; replaying a {@code FAILED} entry resets it to 0
 * @param lastError the error of the last failed attempt, or {@code null}
 * @param createdAt when the entry was created
 * @param processedAt when the entry was last marked {@code DELIVERED} or {@code FAILED}, or {@code
 *     null} if it never was
 * @param nextRetryAt the earliest time for the next attempt, set when an attempt fails and is to be
 *     retried, or {@code null}
 * @param skip the operator's skip audit, present only if the entry is {@code SKIPPED}
 * @param traceLink the link to the trace of the command that wrote the entry
 */
public record OutboxEntry(
    OutboxEntryId id,
    String payload,
    String payloadType,
    StreamId streamId,
    OutboxStatus status,
    int attempts,
    String lastError,
    Instant createdAt,
    Instant processedAt,
    Instant nextRetryAt,
    SkipRecord skip,
    @JsonInclude(JsonInclude.Include.NON_EMPTY) SpanLink traceLink) {

  /**
   * The audit of an operator skip: all three are set together in one statement and are non-null iff
   * {@code status == SKIPPED}. {@code processedAt} keeps the time the entry reached {@code FAILED};
   * {@code skippedAt} is the resolution time. {@link #toString()} shows {@code skippedAt} only: the
   * other two name a person and are free text.
   *
   * @param skippedAt when the entry was skipped
   * @param skippedBy the operator who skipped the entry
   * @param reason the reason for skipping the entry
   */
  public record SkipRecord(Instant skippedAt, String skippedBy, String reason) {
    /**
     * Creates the skip audit.
     *
     * @throws IllegalArgumentException if {@code skippedBy} is longer than {@value
     *     OutboxStore#MAX_SKIPPED_BY_LENGTH} characters (code points); see {@link
     *     OutboxStore#requireSkippedBy}
     */
    public SkipRecord {
      Objects.requireNonNull(skippedAt, "skippedAt is required");
      OutboxStore.requireSkippedBy(skippedBy);
      Objects.requireNonNull(reason, "reason is required");
    }

    @Override
    public String toString() {
      return "SkipRecord[skippedAt=" + skippedAt + "]";
    }
  }

  /**
   * The longest {@code payloadType}, in code points: the width of the {@code payload_type} column.
   */
  public static final int MAX_PAYLOAD_TYPE_LENGTH = 255;

  /**
   * Creates the entry.
   *
   * @throws IllegalArgumentException if {@code payloadType} is longer than {@value
   *     #MAX_PAYLOAD_TYPE_LENGTH} characters (code points), the message stating the length and not
   *     echoing the value; if {@code attempts} is negative; or if {@code skip} is present on an
   *     entry that is not {@code SKIPPED}, or missing on one that is
   */
  public OutboxEntry {
    Objects.requireNonNull(id, "id is required");
    Objects.requireNonNull(payload, "payload is required");
    Objects.requireNonNull(payloadType, "payloadType is required");
    StoredLength.requireAtMost(payloadType, MAX_PAYLOAD_TYPE_LENGTH, "payloadType");
    Objects.requireNonNull(status, "status is required");
    Objects.requireNonNull(createdAt, "createdAt is required");
    traceLink = traceLink == null ? SpanLink.NONE : traceLink;
    if (attempts < 0) {
      throw new IllegalArgumentException("attempts must be non-negative");
    }
    // The skip audit exists exactly when the entry is SKIPPED.
    if ((status == OutboxStatus.SKIPPED) != (skip != null)) {
      throw new IllegalArgumentException(
          "skip record must be present iff status == SKIPPED (status=" + status + ")");
    }
    // streamId, lastError, processedAt and nextRetryAt are nullable
  }

  @Override
  public String toString() {
    return LogSanitizer.sanitizeFreeText(
        "OutboxEntry[id="
            + id
            + ", payloadType="
            + payloadType
            + ", streamId="
            + streamId
            + ", status="
            + status
            + ", attempts="
            + attempts
            + ", createdAt="
            + createdAt
            + ", processedAt="
            + processedAt
            + ", nextRetryAt="
            + nextRetryAt
            + ", skip="
            + skip
            + ", traceLink="
            + traceLink
            + "]");
  }

  /**
   * The same entry with {@code traceLink} as its link to the trace of the command that wrote it.
   *
   * @param traceLink the link; {@link SpanLink#NONE} for none, as {@code null} reads
   * @return the entry with that link
   */
  public OutboxEntry withTraceLink(SpanLink traceLink) {
    return new OutboxEntry(
        id,
        payload,
        payloadType,
        streamId,
        status,
        attempts,
        lastError,
        createdAt,
        processedAt,
        nextRetryAt,
        skip,
        traceLink);
  }

  /**
   * Creates a new {@code PENDING} entry with zero attempts, no error, no stream id, and {@code
   * createdAt} set to {@link Instant#now()}. Only an {@link OutboxOrderingMode#AVAILABILITY_FIRST}
   * channel accepts such an entry; a {@link OutboxOrderingMode#STRICT_PER_AGGREGATE} store rejects
   * it at save time with {@link OutboxOrderingViolationException}.
   *
   * @param id the entry identifier
   * @param payload the JSON payload
   * @param payloadType the event type name for receivers
   * @return the new entry
   */
  public static OutboxEntry pending(OutboxEntryId id, String payload, String payloadType) {
    return pending(id, payload, payloadType, null);
  }

  /**
   * Creates a new {@code PENDING} entry with zero attempts, no error, no trace link ({@link
   * SpanLink#NONE}), and {@code createdAt} set to {@link Instant#now()}.
   *
   * @param streamId the stream whose delivery order the consumer depends on (also the partition key
   *     in partitioned transports); may be {@code null} only on an {@link
   *     OutboxOrderingMode#AVAILABILITY_FIRST} channel
   * @param id the entry identifier
   * @param payload the JSON payload
   * @param payloadType the event type name for receivers
   * @return the new entry
   */
  public static OutboxEntry pending(
      OutboxEntryId id, String payload, String payloadType, StreamId streamId) {
    return new OutboxEntry(
        id,
        payload,
        payloadType,
        streamId,
        OutboxStatus.PENDING,
        0,
        null,
        Instant.now(),
        null,
        null,
        null,
        SpanLink.NONE);
  }
}
