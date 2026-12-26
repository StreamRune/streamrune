package org.streamrune.spring;

import java.util.Collection;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;
import org.springframework.boot.context.properties.source.ConfigurationPropertyName;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.streamrune.integration.ProjectionNameCheck;

/**
 * Refuses a {@code streamrune.projections.<name>.batch-size}, {@code .fetch-size} or {@code
 * .start-at} whose name is no {@code @ProjectionConfig} projection of the application: the
 * discovery looks the keys up by the names of the projections it found, so such a key would be read
 * by nothing.
 *
 * <p>Every property source that lists its keys is read, except the process environment: a variable
 * is upper case with underscores for every separator, which cannot be told apart from another name.
 */
final class ProjectionNameProperties {

  private ProjectionNameProperties() {}

  /**
   * Runs the check.
   *
   * @param environment the application's environment
   * @param projections the names of the application's projections, asked only when a key is set
   * @throws IllegalStateException naming every refused key and the projections there are
   */
  static void check(Environment environment, Supplier<Collection<String>> projections) {
    Map<String, String> named = named(environment);
    if (!named.isEmpty()) {
      ProjectionNameCheck.require(named, projections.get(), ProjectionNameProperties::sameName);
    }
  }

  /** Every checked key as written, with the name in it. */
  private static Map<String, String> named(Environment environment) {
    Map<String, String> named = new TreeMap<>();
    if (!(environment instanceof ConfigurableEnvironment configurable)) {
      return named;
    }
    for (PropertySource<?> source : configurable.getPropertySources()) {
      if (source instanceof SystemEnvironmentPropertySource
          || !(source instanceof EnumerablePropertySource<?> enumerable)) {
        continue;
      }
      for (String key : enumerable.getPropertyNames()) {
        if (key.startsWith(ProjectionNameCheck.PREFIX)) {
          String name =
              ProjectionNameCheck.nameOf(
                  key.substring(ProjectionNameCheck.PREFIX.length()),
                  ProjectionNameCheck.CHECKED_SUFFIXES);
          if (name != null) {
            named.put(key, name);
          }
        }
      }
    }
    return named;
  }

  /**
   * Whether Spring finds the key written with {@code written} when the discovery asks for the
   * projection's: the same text, or, for a projection whose name is a canonical property name, one
   * that differs in case, {@code -} or {@code _} alone.
   */
  private static boolean sameName(String written, String projection) {
    if (written.equals(projection)) {
      return true;
    }
    String asked = ProjectionNameCheck.PREFIX + projection;
    return ConfigurationPropertyName.isValid(asked)
        && ConfigurationPropertyName.of(asked)
            .equals(ConfigurationPropertyName.adapt(ProjectionNameCheck.PREFIX + written, '.'));
  }
}
