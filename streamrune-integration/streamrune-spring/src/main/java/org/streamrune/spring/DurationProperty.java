package org.streamrune.spring;

import java.time.Duration;
import java.util.Optional;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.streamrune.integration.ConfigurationSpelling;

/**
 * Reads a duration by its name, for a key that is no component of {@link StreamRuneProperties},
 * whose records have public constructors.
 */
final class DurationProperty {

  private DurationProperty() {}

  /**
   * The value of {@code key} as Spring binds a duration, empty when it is not set or blank.
   *
   * @throws IllegalStateException if the value is no duration with its unit; the message names the
   *     property and the value
   */
  static Optional<Duration> read(Environment environment, String key) {
    String raw = environment.getProperty(key);
    if (raw == null || raw.isBlank()) {
      return Optional.empty();
    }
    if (ConfigurationSpelling.isBareNumber(raw)) {
      throw new IllegalStateException(ConfigurationSpelling.bareNumber(key, raw));
    }
    try {
      return Optional.of(Binder.get(environment).bind(key, Duration.class).get());
    } catch (BindException unreadable) {
      throw new IllegalStateException(
          key + "=" + raw + ": cannot be read as Duration; " + ConfigurationSpelling.DURATION_HINT,
          unreadable);
    }
  }
}
