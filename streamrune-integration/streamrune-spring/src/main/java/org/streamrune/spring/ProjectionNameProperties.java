package org.streamrune.spring;

import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.AbstractEnvironment;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.MapPropertySource;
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
    Set<String> keys = keys(environment);
    if (!keys.isEmpty()) {
      ProjectionNameCheck.require(keys, projections.get(), ProjectionNameProperties::lookUp);
    }
  }

  /** Every key to check, as written. */
  private static Set<String> keys(Environment environment) {
    Set<String> keys = new TreeSet<>();
    if (!(environment instanceof ConfigurableEnvironment configurable)) {
      return keys;
    }
    for (PropertySource<?> source : configurable.getPropertySources()) {
      if (source instanceof SystemEnvironmentPropertySource
          || !(source instanceof EnumerablePropertySource<?> enumerable)) {
        continue;
      }
      for (String key : enumerable.getPropertyNames()) {
        if (ProjectionNameCheck.resembles(key)) {
          keys.add(key);
        }
      }
    }
    return keys;
  }

  /** The look-up of the discovery in an environment that holds {@code key} alone. */
  private static Predicate<String> lookUp(String key) {
    // The environment of the base class has no property source of its own.
    var environment = new AbstractEnvironment() {};
    environment.getPropertySources().addFirst(new MapPropertySource("key", Map.of(key, "set")));
    ConfigurationPropertySources.attach(environment);
    return environment::containsProperty;
  }
}
