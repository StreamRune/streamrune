package org.streamrune.integration;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import org.streamrune.core.Internal;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.types.LogSanitizer;

/**
 * Resolves the batch size and the fetch size of a discovered projection, so the three integrations
 * read the same numbers and refuse the same values: {@code
 * streamrune.projections.<name>.batch-size} and {@code .fetch-size}, then {@link
 * ProjectionConfig#batchSize()} and {@link ProjectionConfig#fetchSize()}, then {@link
 * ProjectionBatching#DEFAULT}.
 *
 * @hidden
 */
@Internal
public final class ProjectionBatchingSetting {

  private static final String PREFIX = "streamrune.projections.";

  /** The value of an annotation attribute that is not set. */
  private static final int UNSET = -1;

  private ProjectionBatchingSetting() {}

  /** A configured size and where it is written. */
  private record Sourced(int value, String source) {}

  /**
   * The sizes the projection runs with. One size given alone keeps the other at its default, unless
   * the batch would then be larger than the page: the size that is not given follows. Not for an
   * {@link ProjectionConfig.Mode#INLINE} projection, which has no sizes: see {@link
   * #warnOfInlineSizes}.
   *
   * @param config the projection's configuration
   * @param property the text of a configuration property by its name, {@code null} when it is not
   *     set; a blank text counts as not set
   * @return the sizes, whose batch size is never above the fetch size
   * @throws IllegalStateException if a size is not a whole number of at least 1, or both are given
   *     and the batch size is above the fetch size; the message names the projection and where the
   *     sizes are written
   */
  public static ProjectionBatching resolve(
      ProjectionConfig config, UnaryOperator<String> property) {
    Sourced batch = size(config.name(), "batch-size", "batchSize", config.batchSize(), property);
    Sourced fetch = size(config.name(), "fetch-size", "fetchSize", config.fetchSize(), property);
    if (batch == null) {
      return fetch == null ? ProjectionBatching.DEFAULT : ProjectionBatching.ofFetch(fetch.value());
    }
    if (fetch == null) {
      return ProjectionBatching.ofBatch(batch.value());
    }
    if (batch.value() > fetch.value()) {
      throw new IllegalStateException(
          "Projection '"
              + LogSanitizer.sanitizeForLog(config.name())
              + "': the batch size "
              + batch.value()
              + " ("
              + batch.source()
              + ") is above the fetch size "
              + fetch.value()
              + " ("
              + fetch.source()
              + "). A projection that catches up reads at most the fetch size at a time, so no batch"
              + " could be that large: raise the fetch size, or remove it to have it follow the"
              + " batch size.");
    }
    return new ProjectionBatching(batch.value(), fetch.value());
  }

  /**
   * Says that the sizes of an {@link ProjectionConfig.Mode#INLINE} projection do not apply, when
   * its annotation or a property gives one, whatever its value.
   *
   * @param config the projection's configuration
   * @param property as {@link #resolve}'s
   * @param warn logs the one line at WARN
   */
  public static void warnOfInlineSizes(
      ProjectionConfig config, UnaryOperator<String> property, Consumer<String> warn) {
    List<String> given = new ArrayList<>();
    if (config.batchSize() != UNSET) {
      given.add("@ProjectionConfig.batchSize");
    }
    if (config.fetchSize() != UNSET) {
      given.add("@ProjectionConfig.fetchSize");
    }
    for (String key : List.of("batch-size", "fetch-size")) {
      String text = property.apply(PREFIX + config.name() + "." + key);
      if (text != null && !text.isBlank()) {
        given.add(PREFIX + LogSanitizer.sanitizeForLog(config.name()) + "." + key);
      }
    }
    if (!given.isEmpty()) {
      warn.accept(
          "Projection '"
              + LogSanitizer.sanitizeForLog(config.name())
              + "': batchSize and fetchSize do not apply to an INLINE projection, whose batch is"
              + " the events of one command. Not read: "
              + String.join(", ", given));
    }
  }

  private static Sourced size(
      String name, String key, String attribute, int annotated, UnaryOperator<String> property) {
    String text = property.apply(PREFIX + name + "." + key);
    if (text != null && !text.isBlank()) {
      String source = PREFIX + LogSanitizer.sanitizeForLog(name) + "." + key;
      return new Sourced(number(name, source, text), source);
    }
    if (annotated == UNSET) {
      return null;
    }
    String source = "@ProjectionConfig." + attribute;
    if (annotated < 1) {
      throw refusal(name, source, Integer.toString(annotated));
    }
    return new Sourced(annotated, source);
  }

  private static int number(String name, String source, String text) {
    int value;
    try {
      value = Integer.parseInt(text.strip());
    } catch (NumberFormatException _) {
      throw refusal(name, source, text);
    }
    if (value < 1) {
      throw refusal(name, source, text);
    }
    return value;
  }

  private static IllegalStateException refusal(String name, String source, String value) {
    return new IllegalStateException(
        "Projection '"
            + LogSanitizer.sanitizeForLog(name)
            + "': "
            + source
            + " must be a whole number between 1 and "
            + Integer.MAX_VALUE
            + "; got: '"
            + LogSanitizer.sanitizeFreeText(value)
            + "'");
  }
}
