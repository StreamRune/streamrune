package org.streamrune.integration;

import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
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
 * <p>A framework reads a key in more than one spelling, and which ones differs between the three.
 * {@link #resembles} therefore finds a key in any spelling, and {@link #require} asks the
 * framework's own look-up whether it finds that key for one of the projections: a key passes when
 * it is read, and is refused when it is not.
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
   * Whether a key is one of {@link #CHECKED_SUFFIXES} under {@link #PREFIX} in any spelling: case,
   * {@code -}, {@code _}, dots, brackets and quotes make no difference.
   *
   * @param key a key of the configuration, as written
   * @return whether it is written for one of the checked settings of a projection
   */
  public static boolean resembles(String key) {
    String condensed = condensed(key);
    return condensed.startsWith(condensed(PREFIX))
        && CHECKED_SUFFIXES.stream().anyMatch(suffix -> condensed.endsWith(condensed(suffix)));
  }

  private static String condensed(String key) {
    var letters = new StringBuilder(key.length());
    key.chars().filter(Character::isLetterOrDigit).forEach(c -> letters.append((char) c));
    return letters.toString().toLowerCase(Locale.ROOT);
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
        + " no @ProjectionConfig projection of this application; the projections are "
        + (projections.isEmpty() ? "none" : String.join(", ", sanitized(projections)))
        + ". Write the name as the projection declares it, and set a key of a projection that"
        + " exists only under a profile or a condition in the configuration of that profile";
  }

  /**
   * Refuses the keys that are read for no projection.
   *
   * @param keys the keys to check as written, each of which {@link #resembles} one
   * @param known the names of the application's projections
   * @param lookUp for a key as written, the framework's look-up in a configuration that holds that
   *     key alone: whether it finds a value under the name it is asked for
   * @throws IllegalStateException with {@link #unknown} when there is such a key
   */
  public static void require(
      Collection<String> keys,
      Collection<String> known,
      Function<String, Predicate<String>> lookUp) {
    var unknown = new TreeSet<String>();
    for (String key : keys) {
      Predicate<String> finds = lookUp.apply(key);
      if (known.stream()
          .noneMatch(
              name ->
                  CHECKED_SUFFIXES.stream()
                      .anyMatch(suffix -> finds.test(PREFIX + name + suffix)))) {
        unknown.add(key);
      }
    }
    if (!unknown.isEmpty()) {
      throw new IllegalStateException(unknown(unknown, known) + ".");
    }
  }

  private static TreeSet<String> sanitized(Collection<String> names) {
    TreeSet<String> sanitized = new TreeSet<>();
    names.forEach(name -> sanitized.add(LogSanitizer.sanitizeForLog(name)));
    return sanitized;
  }
}
