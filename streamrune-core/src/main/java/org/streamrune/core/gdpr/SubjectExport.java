package org.streamrune.core.gdpr;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SubjectId;

/**
 * Immutable result of a GDPR data export.
 *
 * <p>A section is a JSON value made of plain Java types, so every JSON library an application
 * answers with (Jackson 2, Jackson 3, Micronaut Serde) writes the subject's data:
 *
 * <ul>
 *   <li>an object: a {@link Map} with {@link String} keys
 *   <li>an array: a {@link Collection}
 *   <li>a {@link String}, a {@link Boolean}
 *   <li>a number: {@link Byte}, {@link Short}, {@link Integer}, {@link Long}, {@link BigInteger},
 *       {@link BigDecimal}, or a finite {@link Float} or {@link Double}
 *   <li>{@code null}, inside an object or an array
 * </ul>
 *
 * <p>Objects and arrays may nest {@value #MAX_DEPTH} levels deep. The constructor copies every
 * section into unmodifiable maps and lists, in order, and refuses any other type: a date, an enum,
 * a record or a JSON library's own tree has no single JSON form, and what one library would write
 * for it another would not. Numbers and strings are held as given, with their full precision.
 *
 * <p>The JSON of an export always has the {@code sections} object, empty when no collector had
 * data.
 *
 * <p>{@link #toString()} shows the hash of the subject id and the section names, not the data.
 *
 * @param subjectId the data subject identifier
 * @param requestedAt when the export was generated
 * @param sections section name → payload, in collector registration order; never null, must not
 *     contain null values (filtering is the caller's responsibility — see {@link
 *     SubjectDataCollector#collect})
 */
public record SubjectExport(
    SubjectId subjectId,
    Instant requestedAt,
    @JsonInclude(JsonInclude.Include.ALWAYS) Map<String, Object> sections) {

  /**
   * How many levels the objects and arrays of one section may nest. Jackson 3 writes at most 500
   * levels by default; the document around the section takes some of them.
   */
  public static final int MAX_DEPTH = 256;

  /**
   * Copies the sections (see the record's description).
   *
   * @throws NullPointerException if {@code subjectId}, {@code requestedAt} or a section name is
   *     null
   * @throws IllegalArgumentException if a section is null or is not a JSON value
   */
  public SubjectExport {
    Objects.requireNonNull(subjectId, "subjectId must not be null");
    Objects.requireNonNull(requestedAt, "requestedAt must not be null");
    if (sections == null) {
      sections = Map.of();
    } else {
      Map<String, Object> copy = LinkedHashMap.newLinkedHashMap(sections.size());
      sections.forEach((name, value) -> copy.put(name, sectionValue(name, value)));
      sections = Collections.unmodifiableMap(copy);
    }
  }

  /**
   * Checks and copies the payload of one section.
   *
   * <p>The message of a refusal names the section and the type that is not JSON. It holds no value
   * and no object key, as either may be personal data.
   *
   * @param section the section name, for the message; must not be null, as a JSON key is a string
   * @param value the payload
   * @return an unmodifiable deep copy of {@code value}
   * @throws NullPointerException if {@code section} is null
   * @throws IllegalArgumentException if {@code value} is null, is or holds anything but the JSON
   *     values a section may hold, or nests deeper than {@link #MAX_DEPTH} levels
   */
  public static Object sectionValue(String section, Object value) {
    Objects.requireNonNull(section, "section name must not be null");
    if (value == null) {
      throw new IllegalArgumentException(
          "sections must not contain null values (key: "
              + LogSanitizer.sanitizeForLog(section)
              + ")");
    }
    return copy(section, value, 0);
  }

  private static Object copy(String section, Object value, int depth) {
    return switch (value) {
      case null -> null;
      case String _, Boolean _, Byte _, Short _, Integer _, Long _, BigInteger _, BigDecimal _ ->
          value;
      case Double number when Double.isFinite(number) -> value;
      case Float number when Float.isFinite(number) -> value;
      case Map<?, ?> object -> copyObject(section, object, nextLevel(section, depth));
      case Collection<?> array -> copyArray(section, array, nextLevel(section, depth));
      case Double _, Float _ ->
          throw refused(section, "a number that is not finite, which JSON cannot hold");
      default ->
          throw refused(
              section,
              "a "
                  + value.getClass().getName()
                  + ", which is not a JSON value: use a Map with String keys, a Collection, a"
                  + " String, a Boolean, a number or null (a JSON mapper converts a record to a"
                  + " Map)");
    };
  }

  private static Map<String, Object> copyObject(String section, Map<?, ?> object, int depth) {
    Map<String, Object> copy = LinkedHashMap.newLinkedHashMap(object.size());
    object.forEach(
        (key, value) -> {
          if (!(key instanceof String name)) {
            throw refused(
                section,
                "an object key that is "
                    + (key == null ? "null" : "a " + key.getClass().getName())
                    + "; a JSON object key is a String");
          }
          copy.put(name, copy(section, value, depth));
        });
    return Collections.unmodifiableMap(copy);
  }

  private static List<Object> copyArray(String section, Collection<?> array, int depth) {
    List<Object> copy = new ArrayList<>(array.size());
    array.forEach(value -> copy.add(copy(section, value, depth)));
    return Collections.unmodifiableList(copy);
  }

  private static int nextLevel(String section, int depth) {
    if (depth == MAX_DEPTH) {
      throw refused(section, "more than " + MAX_DEPTH + " nested levels, or holds itself");
    }
    return depth + 1;
  }

  private static IllegalArgumentException refused(String section, String what) {
    return new IllegalArgumentException(
        "section " + LogSanitizer.sanitizeForLog(section) + " holds " + what);
  }

  /**
   * The hash of the subject id, the time and the section names. The data is left out, as an object
   * that cannot be serialized may be rendered into a log.
   */
  @Override
  public String toString() {
    return "SubjectExport[subject-hash="
        + subjectId.redacted()
        + ", requestedAt="
        + requestedAt
        + ", sections="
        + sections.keySet().stream()
            .map(LogSanitizer::sanitizeForLog)
            .collect(Collectors.joining(", ", "[", "]"))
        + "]";
  }
}
