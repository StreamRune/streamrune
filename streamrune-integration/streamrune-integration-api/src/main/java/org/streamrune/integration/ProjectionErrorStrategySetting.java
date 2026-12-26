package org.streamrune.integration;

import java.util.Locale;
import org.streamrune.core.Internal;
import org.streamrune.core.projection.ProjectionErrorStrategy;

/**
 * Reads {@code streamrune.projections.<name>.error-strategy} for the Spring, Quarkus and Micronaut
 * integrations: the name of a {@link ProjectionErrorStrategy} in any letter case, whatever the
 * default locale of the JVM.
 *
 * @hidden
 */
@Internal
public final class ProjectionErrorStrategySetting {

  private ProjectionErrorStrategySetting() {}

  /**
   * The error strategy of a projection.
   *
   * @param text the property's text, {@code null} or blank when it is not set
   * @param declared the strategy the projection's {@code @ProjectionConfig} names
   * @param name the projection's name, for the message
   * @return the strategy the property names, or {@code declared} when it is not set
   * @throws IllegalStateException if the property names no strategy
   */
  public static ProjectionErrorStrategy resolve(
      String text, ProjectionErrorStrategy declared, String name) {
    if (text == null || text.isBlank()) {
      return declared;
    }
    try {
      return ProjectionErrorStrategy.valueOf(text.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(
          ProjectionDiscoveryMessages.invalidErrorStrategy(text, name), e);
    }
  }
}
