package org.streamrune.integration;

import java.util.Locale;
import java.util.function.UnaryOperator;
import org.streamrune.core.Internal;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.types.LogSanitizer;

/**
 * Resolves where a discovered projection starts, so the three integrations read the same positions
 * and refuse the same values: {@code streamrune.projections.<name>.start-at}, then {@link
 * ProjectionConfig#startAt()}. Without either the projection states no start.
 *
 * @hidden
 */
@Internal
public final class ProjectionStartSetting {

  private static final String PREFIX = "streamrune.projections.";

  private ProjectionStartSetting() {}

  /**
   * Adds the start the projection states to its options. Not for an {@link
   * ProjectionConfig.Mode#INLINE} projection, which has none: see {@link #requireNoneInline}.
   *
   * @param options the options to add it to
   * @param config the projection's configuration
   * @param property the text of a configuration property by its name, {@code null} when it is not
   *     set; a blank text counts as not set
   * @return the options with the start, or {@code options} when none is stated
   * @throws IllegalStateException if the property is neither {@code beginning} nor {@code head};
   *     the message names the projection and the property
   */
  public static ProjectionOptions applyTo(
      ProjectionOptions options, ProjectionConfig config, UnaryOperator<String> property) {
    String text = property.apply(PREFIX + config.name() + ".start-at");
    if (text != null && !text.isBlank()) {
      return options.startAt(position(config.name(), text));
    }
    return switch (config.startAt()) {
      case NOT_STATED -> options;
      case BEGINNING -> options.startAt(StartPosition.BEGINNING);
      case HEAD -> options.startAt(StartPosition.HEAD);
    };
  }

  /**
   * Refuses a start stated for an {@link ProjectionConfig.Mode#INLINE} projection, whatever its
   * value.
   *
   * @param config the projection's configuration
   * @param property as {@link #applyTo}'s
   * @throws IllegalStateException if the annotation or the property states one; the message names
   *     the projection and where it is stated
   */
  public static void requireNoneInline(ProjectionConfig config, UnaryOperator<String> property) {
    String text = property.apply(PREFIX + config.name() + ".start-at");
    String source;
    if (text != null && !text.isBlank()) {
      source = key(config.name());
    } else if (config.startAt() != ProjectionConfig.Start.NOT_STATED) {
      source = "@ProjectionConfig.startAt";
    } else {
      return;
    }
    throw new IllegalStateException(
        "Projection '"
            + LogSanitizer.sanitizeForLog(config.name())
            + "': "
            + source
            + " states a start, but the projection is INLINE: it handles the events of each command"
            + " as they are stored and has no checkpoint to start from. Remove the start, or give"
            + " the projection another mode.");
  }

  private static StartPosition position(String name, String text) {
    return switch (text.strip().toLowerCase(Locale.ROOT)) {
      case "beginning" -> StartPosition.BEGINNING;
      case "head" -> StartPosition.HEAD;
      default ->
          throw new IllegalStateException(
              "Projection '"
                  + LogSanitizer.sanitizeForLog(name)
                  + "': "
                  + key(name)
                  + " must be 'beginning' or 'head'; got: '"
                  + LogSanitizer.sanitizeFreeText(text)
                  + "'");
    };
  }

  private static String key(String name) {
    return PREFIX + LogSanitizer.sanitizeForLog(name) + ".start-at";
  }
}
