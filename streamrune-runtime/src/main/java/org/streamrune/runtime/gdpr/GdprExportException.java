package org.streamrune.runtime.gdpr;

import java.io.Serial;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SubjectId;

/**
 * Thrown when a {@link org.streamrune.core.gdpr.SubjectDataCollector} fails during export. Carries
 * the partial sections collected before the failure so callers can decide whether to surface them
 * to the data subject or discard them.
 *
 * <p>The raw subject id (which may itself be PII — an email/username) is kept available via {@link
 * #subjectId()} for callers that legitimately need it, but the exception {@code message} embeds
 * only its SHA-256 hash ({@code subject-hash=}), so a leak into application logs or an HTTP error
 * handler never re-materializes the identifier — parity with {@code ForgetSubjectService}'s
 * redaction on the erasure path. The collector name in the message goes through {@link
 * LogSanitizer#sanitizeForLog} for the same reason: it is an identifier the collector chose, and
 * the message is logged. {@link #failedCollectorName()} returns it as the collector gave it, or its
 * class name when the collector had no usable name.
 */
public final class GdprExportException extends RuntimeException {

  @Serial private static final long serialVersionUID = 1L;

  // The raw value, not the SubjectId record: the record is not Serializable and an exception is.
  /** The raw value of the subject id. */
  private final String subjectId;

  /** The name of the collector that failed. */
  private final String failedCollectorName;

  private final transient Map<String, Object> partialSections;

  /**
   * Creates the exception for a failed export.
   *
   * @param subjectId the subject whose export failed
   * @param failedCollectorName the name of the collector that failed
   * @param partialSections the sections collected before the failure
   * @param cause the cause of the failure
   */
  public GdprExportException(
      SubjectId subjectId,
      String failedCollectorName,
      Map<String, Object> partialSections,
      Throwable cause) {
    super(
        "GDPR export failed for subject-hash="
            + Objects.requireNonNull(subjectId, "subjectId").redacted()
            + " at collector="
            + LogSanitizer.sanitizeForLog(failedCollectorName),
        cause);
    this.subjectId = subjectId.value();
    this.failedCollectorName = failedCollectorName;
    this.partialSections =
        partialSections == null
            ? Map.of()
            : Collections.unmodifiableMap(new LinkedHashMap<>(partialSections));
  }

  /**
   * The subject whose export failed.
   *
   * @return the subject whose export failed
   */
  public SubjectId subjectId() {
    return SubjectId.of(subjectId);
  }

  /**
   * The name of the collector that failed.
   *
   * @return the name of the collector that failed
   */
  public String failedCollectorName() {
    return failedCollectorName;
  }

  /**
   * Immutable snapshot of the sections collected before the failure, in collector registration
   * order. The values are those a {@link org.streamrune.core.gdpr.SubjectExport} holds.
   *
   * @return the sections collected before the failure
   */
  public Map<String, Object> partialSections() {
    return partialSections;
  }
}
