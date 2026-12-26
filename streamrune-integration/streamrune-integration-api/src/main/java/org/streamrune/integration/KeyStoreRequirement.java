package org.streamrune.integration;

import java.util.function.Supplier;
import org.streamrune.core.Internal;

/**
 * {@code streamrune.crypto.filesystem.require-existing-store}: whether the application starts only
 * when the key directory of the file-system key engine holds a key store. Off by default. The
 * engine decides, when it is built with {@code requireExistingKeyStore(true)}.
 *
 * @hidden
 */
@Internal
public final class KeyStoreRequirement {

  /** The property. */
  public static final String PROPERTY = "streamrune.crypto.filesystem.require-existing-store";

  private KeyStoreRequirement() {}

  /**
   * Builds the engine and names the property in its refusal.
   *
   * @param required the property's value
   * @param build builds the engine with that value
   * @param <T> the engine's type
   * @return the engine
   * @throws IllegalStateException when the key store is required and the engine refuses its
   *     directory
   */
  public static <T> T build(boolean required, Supplier<T> build) {
    try {
      return build.get();
    } catch (IllegalStateException refused) {
      if (!required) {
        throw refused;
      }
      throw new IllegalStateException(PROPERTY + "=true: " + refused.getMessage(), refused);
    }
  }
}
