package org.streamrune.integration;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import org.streamrune.core.Internal;
import org.streamrune.core.types.LogSanitizer;

/**
 * The refusal of a {@code streamrune.projections.<name>.*} key whose {@code <name>} is the name of
 * no {@code @ProjectionConfig} projection, with one message on Spring, Quarkus and Micronaut.
 *
 * <p>The discovery looks every key up by the name of a projection it found, so a key with another
 * name is read by nothing. Quarkus checks every {@code <name>} key. Spring and Micronaut check the
 * keys of {@link #CHECKED_SUFFIXES}, which decide what a projection reads and where it begins.
 *
 * @hidden
 */
@Internal
public final class ProjectionNameCheck {

  /** The prefix of the keys. */
  public static final String PREFIX = "streamrune.projections.";

  /** The keys Spring and Micronaut check the name of, each written after the name. */
  public static final List<String> CHECKED_SUFFIXES =
      List.of(".batch-size", ".fetch-size", ".start-at");

  private ProjectionNameCheck() {}

  /**
   * The projection name in a key, without the prefix, that ends with one of {@code suffixes}.
   *
   * @param key the key after {@link #PREFIX}
   * @param suffixes the keys written after a name, each with its leading dot
   * @return the text before the suffix as written; {@code null} for any other key
   */
  public static String nameOf(String key, List<String> suffixes) {
    for (String suffix : suffixes) {
      if (key.endsWith(suffix) && key.length() > suffix.length()) {
        return key.substring(0, key.length() - suffix.length());
      }
    }
    return null;
  }

  /**
   * The message for keys that name no projection, without a final period.
   *
   * @param keys the refused keys with their prefix, as written, at least one
   * @param projections the names of the application's projections
   * @return the message, which lists the keys and the projections
   */
  public static String unknown(Collection<String> keys, Collection<String> projections) {
    return String.join(", ", sanitized(keys))
        + (keys.size() == 1 ? " names" : " name")
        + " no @ProjectionConfig projection; the projections are "
        + (projections.isEmpty() ? "none" : String.join(", ", sanitized(projections)));
  }

  /**
   * Refuses the keys that name no projection.
   *
   * @param named each key as written, with its prefix, and the name in it
   * @param known the names of the application's projections
   * @param same whether a written name reads the keys of a projection's name
   * @throws IllegalStateException with {@link #unknown} when there is such a key
   */
  public static void require(Map<String, String> named, Collection<String> known, SameName same) {
    Map<String, String> unknown = new TreeMap<>(named);
    unknown.values().removeIf(written -> known.stream().anyMatch(name -> same.test(written, name)));
    if (!unknown.isEmpty()) {
      throw new IllegalStateException(unknown(unknown.keySet(), known) + ".");
    }
  }

  private static TreeSet<String> sanitized(Collection<String> names) {
    TreeSet<String> sanitized = new TreeSet<>();
    names.forEach(name -> sanitized.add(LogSanitizer.sanitizeForLog(name)));
    return sanitized;
  }

  /** Whether the framework reads the key written with one name for a projection of another. */
  @FunctionalInterface
  public interface SameName {

    /**
     * @param written the name as written in a key
     * @param projection the name of a projection
     * @return whether a look-up by the projection's name finds the written key
     */
    boolean test(String written, String projection);
  }
}
