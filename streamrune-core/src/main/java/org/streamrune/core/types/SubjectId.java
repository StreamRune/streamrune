package org.streamrune.core.types;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Identifies the GDPR data subject whose personal data is being encrypted, exported, or erased.
 * Used as the per-subject key handle in {@link org.streamrune.core.crypto.CryptoEngine} and the
 * GDPR service SPIs.
 *
 * <p>A value that holds half of a surrogate pair is refused ({@link
 * IdConstraints#requirePairedSurrogates}). The key stores name a subject's key by a hash of the
 * id's UTF-8 bytes, and UTF-8 writes every such half as {@code ?}: two such subjects would share
 * one key, and forgetting one would erase the other.
 *
 * @param value the subject identifier
 */
public record SubjectId(@JsonValue String value) {

  /** Checks that the value is not blank and has no unpaired surrogate. */
  @JsonCreator
  public SubjectId {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("subjectId is required");
    }
    IdConstraints.requirePairedSurrogates(value, "subjectId");
  }

  /**
   * Creates a subject ID with the given value.
   *
   * @return the subject ID with the given value
   */
  public static SubjectId of(String value) {
    return new SubjectId(value);
  }

  /**
   * A SHA-256 hex digest of {@link #value()} — the PII-safe form to embed anywhere a subject id
   * would otherwise be persisted or logged: crypto-engine exception messages, application logs, the
   * {@code dead_letter_queue.error_message} column, and GDPR {@code audit_log} rows.
   *
   * <p>A subject id may itself be personal data (an email address or username), so the raw {@link
   * #value()} must never land verbatim in a durable or logged string — otherwise the erasure flow
   * itself re-materializes the PII it was meant to remove. This is the <em>same</em> digest the
   * crypto engines store at rest ({@code JdbcSubjectKeyStore.storedSubjectId} of the PostgreSQL and
   * SQLite engines, the {@code FileSystemCryptoEngine} and {@code VaultCryptoEngine} key names), so
   * a redacted id in a log or DLQ row still correlates to the subject's stored key and tombstone
   * rows without exposing the identifier.
   *
   * <p>{@link #toString()} is intentionally left returning the raw value: internal key derivation
   * and existing callers depend on it. Redaction is applied only at the sites that persist or log,
   * not on the type itself.
   *
   * @return a hash of the subject ID, for logs and persisted text
   */
  public String redacted() {
    try {
      byte[] digest =
          MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest);
    } catch (NoSuchAlgorithmException _) {
      // SHA-256 is a mandated JCA algorithm; if it is somehow unavailable, never fall back to the
      // raw value — a stable non-PII marker is always preferable to leaking the identifier.
      return "subject-hash-unavailable";
    }
  }

  @Override
  public String toString() {
    return value;
  }
}
