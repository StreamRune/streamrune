package org.streamrune.spring;

import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.AbstractEnvironment;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.streamrune.core.types.LogSanitizer;

/**
 * The look-up of a {@code streamrune.projections.<name>.*} key: with the name as the projection
 * declares it, and with that name in brackets, Spring Boot's form for a map key with a dot or
 * another special character ({@code streamrune.projections[orders.v2].enabled}).
 */
final class ProjectionProperties {

  private static final String PREFIX = "streamrune.projections.";

  private ProjectionProperties() {}

  /**
   * The text of a key. Of two spellings the one from the property source of higher precedence wins.
   *
   * @param environment the configuration
   * @param key {@code streamrune.projections.<name>.<setting>}, the name as declared
   * @return the text, or {@code null} when neither spelling is set
   * @throws IllegalStateException when one property source sets the two to different values
   */
  static String text(Environment environment, String key) {
    int setting = key.lastIndexOf('.');
    String bracketed =
        PREFIX.substring(0, PREFIX.length() - 1)
            + '['
            + key.substring(PREFIX.length(), setting)
            + ']'
            + key.substring(setting);
    String plainText = environment.getProperty(key);
    String bracketedText = environment.getProperty(bracketed);
    if (plainText == null || bracketedText == null || plainText.equals(bracketedText)) {
      return plainText == null ? bracketedText : plainText;
    }
    if (environment instanceof ConfigurableEnvironment configurable) {
      for (PropertySource<?> source : configurable.getPropertySources()) {
        if (ConfigurationPropertySources.isAttachedConfigurationPropertySource(source)) {
          continue;
        }
        Environment alone = alone(source);
        boolean plain = alone.containsProperty(key);
        if (plain != alone.containsProperty(bracketed)) {
          return plain ? plainText : bracketedText;
        }
        if (plain) {
          break;
        }
      }
    }
    throw new IllegalStateException(
        LogSanitizer.sanitizeForLog(key)
            + " and "
            + LogSanitizer.sanitizeForLog(bracketed)
            + " set one projection to two values in one property source; keep one of them.");
  }

  /** An environment that holds {@code source} alone. */
  static Environment alone(PropertySource<?> source) {
    // The environment of the base class has no property source of its own.
    var environment = new AbstractEnvironment() {};
    environment.getPropertySources().addFirst(source);
    ConfigurationPropertySources.attach(environment);
    return environment;
  }
}
