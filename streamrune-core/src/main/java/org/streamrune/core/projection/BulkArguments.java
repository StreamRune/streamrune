package org.streamrune.core.projection;

import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.streamrune.core.Internal;
import org.streamrune.core.types.ProjectionName;

/**
 * The argument rules and the row order of the bulk methods of {@link ProjectionRepository}, in one
 * place for the default methods and for the repositories that override them. Every method copies
 * the caller's collection while it checks it, so what was checked is what is then read or written.
 *
 * @hidden
 */
@Internal
public final class BulkArguments {

  /**
   * Unicode code-point order, the order of an id column under PostgreSQL's {@code COLLATE "C"}.
   * {@link String#compareTo} compares UTF-16 units and so orders a supplementary character before
   * the characters U+E000 to U+FFFF.
   */
  public static final Comparator<String> CODE_POINT_ORDER = BulkArguments::compareCodePoints;

  private BulkArguments() {}

  /**
   * Checks the arguments of {@code findAllById}.
   *
   * @param projectionName the projection
   * @param ids the ids to find
   * @param type the read-model type
   * @return the distinct ids in the order of their first occurrence, the order of the result
   * @throws IllegalArgumentException if an argument is {@code null}, or an id is {@code null},
   *     blank or holds an unpaired surrogate
   */
  public static Set<String> idsToFind(
      ProjectionName projectionName, Collection<String> ids, Class<?> type) {
    requireNameAndIds(projectionName, ids);
    require(type != null, "type cannot be null");
    var distinct = new LinkedHashSet<String>();
    for (String id : ids) {
      distinct.add(requireId(id));
    }
    return distinct;
  }

  /**
   * Checks the arguments of {@code deleteAllById}.
   *
   * @param projectionName the projection
   * @param ids the ids to delete
   * @return the distinct ids in ascending code-point order
   * @throws IllegalArgumentException if an argument is {@code null}, or an id is {@code null},
   *     blank or holds an unpaired surrogate
   */
  public static NavigableSet<String> idsToDelete(
      ProjectionName projectionName, Collection<String> ids) {
    requireNameAndIds(projectionName, ids);
    var ascending = new TreeSet<>(CODE_POINT_ORDER);
    for (String id : ids) {
      ascending.add(requireId(id));
    }
    return ascending;
  }

  /**
   * Checks the arguments of {@code saveAll}.
   *
   * @param projectionName the projection
   * @param readModels the read models by id
   * @param <T> the read-model type
   * @return the read models in ascending code-point order of their ids
   * @throws IllegalArgumentException if an argument is {@code null}, an id is {@code null}, blank
   *     or holds an unpaired surrogate, a read model is {@code null}, or two entries have equal ids
   */
  public static <T> NavigableMap<String, T> readModelsToSave(
      ProjectionName projectionName, Map<String, T> readModels) {
    require(projectionName != null, "projectionName cannot be null");
    require(readModels != null, "readModels cannot be null");
    var ascending = new TreeMap<String, T>(CODE_POINT_ORDER);
    readModels.forEach(
        (id, readModel) -> {
          requireId(id);
          require(readModel != null, "readModel cannot be null");
          require(ascending.put(id, readModel) == null, "readModels holds one id twice");
        });
    return ascending;
  }

  /**
   * The result of {@code findAllById}: the rows found, in the order of the ids asked for.
   *
   * @param ids the ids in the order of the result
   * @param found the rows found, by id
   * @param <T> the read-model type
   * @return an unmodifiable map that iterates in the order of {@code ids}
   */
  public static <T> Map<String, T> inOrderOf(Set<String> ids, Map<String, T> found) {
    var ordered = new LinkedHashMap<String, T>();
    for (String id : ids) {
      T readModel = found.get(id);
      if (readModel != null) {
        ordered.put(id, readModel);
      }
    }
    return Collections.unmodifiableMap(ordered);
  }

  private static void requireNameAndIds(ProjectionName projectionName, Collection<String> ids) {
    require(projectionName != null, "projectionName cannot be null");
    require(ids != null, "ids cannot be null");
  }

  private static String requireId(String id) {
    require(id != null && !id.isBlank(), "id cannot be null or blank");
    require(!holdsUnpairedSurrogate(id), "id holds an unpaired surrogate");
    return id;
  }

  /**
   * Whether {@code id} has half of a surrogate pair without the other half. Such a string has no
   * UTF-8 form: Java encodes the half as {@code ?}, so two different ids would name one row.
   */
  private static boolean holdsUnpairedSurrogate(String id) {
    // codePoints() gives a pair as one code point and an unpaired half as itself.
    return id.codePoints()
        .anyMatch(c -> c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE);
  }

  private static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }

  private static int compareCodePoints(String a, String b) {
    int i = 0;
    int j = 0;
    while (i < a.length() && j < b.length()) {
      int ca = a.codePointAt(i);
      int cb = b.codePointAt(j);
      if (ca != cb) {
        return Integer.compare(ca, cb);
      }
      i += Character.charCount(ca);
      j += Character.charCount(cb);
    }
    return Boolean.compare(i < a.length(), j < b.length());
  }
}
