package org.streamrune.crypto;

import com.fasterxml.jackson.core.JsonGenerator;
import java.io.IOException;
import org.streamrune.core.Internal;
import org.streamrune.core.crypto.CryptoMappingException;

/**
 * A check of the plaintext of every {@code @Encrypted} field, run in place of its encryption. An
 * event store serializes the events of an append once with this check set as the serialization
 * attribute keyed by {@code PlaintextCheck.class} ({@code ObjectWriter.withAttribute}) before it
 * encrypts anything, so a value of a later event that the store refuses creates no subject key for
 * an earlier one. Under the attribute {@link CryptoShreddingModule} encrypts nothing and writes no
 * plaintext: for each non-null {@code @Encrypted} field it writes the field name, then hands the
 * plaintext, and the most characters its stored text would take, to {@link #encryptedValue}, which
 * writes the field's value in its place.
 *
 * @hidden
 */
@Internal
public interface PlaintextCheck {

  /**
   * Checks the plaintext of an {@code @Encrypted} field whose name {@code gen} has just written,
   * and writes a value for it that carries none of the plaintext.
   *
   * @param gen the generator the field is written to
   * @param plaintext the field's plaintext
   * @param maxStoredLength the most characters the field's stored text, its ciphertext as Base64,
   *     would take: from the engine's {@code maxCiphertextLength} of the plaintext's UTF-8 length
   * @throws IOException if writing the value fails
   */
  void encryptedValue(JsonGenerator gen, String plaintext, long maxStoredLength) throws IOException;

  /**
   * Refuses an {@code @Encrypted} field, whose name {@code gen} has just written, because its
   * subject is not a {@link org.streamrune.core.types.SubjectId}: blank, or holding an unpaired
   * surrogate. A check that records refusals writes a value for the field that carries none of the
   * plaintext; this default refuses the write itself.
   *
   * @param gen the generator the field is written to
   * @param reason why the subject is refused, without its value
   * @throws IOException if writing the value fails
   * @throws CryptoMappingException with {@code reason}, by default
   */
  default void refusedSubject(JsonGenerator gen, String reason) throws IOException {
    throw new CryptoMappingException("Cannot encrypt a field: " + reason);
  }
}
