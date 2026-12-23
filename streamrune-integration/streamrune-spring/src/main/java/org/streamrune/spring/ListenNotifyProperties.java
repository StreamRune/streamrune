package org.streamrune.spring;

import java.time.Duration;
import java.util.Optional;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.streamrune.integration.ConfigurationSpelling;
import org.streamrune.integration.ListenNotifySetting;

/**
 * Reads {@link ListenNotifySetting#MIN_INTERVAL_PROPERTY} from the environment as Spring binds a
 * duration. The key is read by name, not bound as a component of {@link
 * StreamRuneProperties.Subscription}, whose constructor is public; {@link StreamRunePropertyKeys}
 * lists it with the bound durations, so a number without a unit is refused as it is for them.
 */
final class ListenNotifyProperties {

  private ListenNotifyProperties() {}

  /**
   * The configured minimum wake interval, empty when the property is not set or blank.
   *
   * @throws IllegalStateException if the value is no duration with its unit; the message names the
   *     property and the value
   */
  static Optional<Duration> minInterval(Environment environment) {
    String key = ListenNotifySetting.MIN_INTERVAL_PROPERTY;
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
