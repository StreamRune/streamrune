package org.streamrune.quarkus;

import java.util.List;
import org.eclipse.microprofile.config.Config;
import org.streamrune.core.types.LogSanitizer;

/**
 * The look-up of a {@code streamrune.projections.<name>.*} key: with the name as the projection
 * declares it, and with that name in double quotes, the form a YAML file gives a name with a dot
 * ({@code streamrune.projections."orders.v2".enabled}).
 */
final class ProjectionProperties {

  private static final String PREFIX = "streamrune.projections.";

  private ProjectionProperties() {}

  /**
   * The spellings under which a key is read.
   *
   * @param key {@code streamrune.projections.<name>.<setting>}, the name as declared
   * @return the key and the key with its name in double quotes
   */
  static List<String> spellings(String key) {
    int setting = key.lastIndexOf('.');
    return List.of(
        key, PREFIX + '"' + key.substring(PREFIX.length(), setting) + '"' + key.substring(setting));
  }

  /**
   * The text of a key. Of two spellings the one from the source of higher precedence wins.
   *
   * @param config the configuration
   * @param key {@code streamrune.projections.<name>.<setting>}, the name as declared
   * @return the text, or {@code null} when neither spelling is set
   * @throws IllegalStateException when the two spellings differ in value and not in precedence
   */
  static String text(Config config, String key) {
    List<String> spellings = spellings(key);
    String plain = read(config, spellings.getFirst());
    String quoted = read(config, spellings.getLast());
    if (plain == null || quoted == null || plain.equals(quoted)) {
      return plain == null ? quoted : plain;
    }
    int precedence =
        Integer.compare(
            config.getConfigValue(spellings.getFirst()).getSourceOrdinal(),
            config.getConfigValue(spellings.getLast()).getSourceOrdinal());
    if (precedence == 0) {
      throw new IllegalStateException(
          LogSanitizer.sanitizeForLog(spellings.getFirst())
              + " and "
              + LogSanitizer.sanitizeForLog(spellings.getLast())
              + " set one projection to two values with the same precedence; keep one of them.");
    }
    return precedence > 0 ? plain : quoted;
  }

  private static String read(Config config, String key) {
    return config.getOptionalValue(key, String.class).orElse(null);
  }
}
