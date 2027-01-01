package org.streamrune.spring;

import java.time.Duration;
import org.springframework.core.env.Environment;
import org.streamrune.integration.StartupSettings;

/**
 * Reads {@link StartupSettings#BACKGROUND_STOP_TIMEOUT} from the environment. The key is read by
 * name, as {@link DurationProperty} says; {@link StreamRunePropertyKeys} lists it with the bound
 * durations.
 */
final class BackgroundProperties {

  private BackgroundProperties() {}

  /**
   * How long a stop waits for the work in flight of each background loop.
   *
   * @throws IllegalStateException if the value is no duration with its unit, or less than one
   *     millisecond; the message names the property and the value
   */
  static Duration stopTimeout(Environment environment) {
    return StartupSettings.requireBackgroundStopTimeout(
        DurationProperty.read(environment, StartupSettings.BACKGROUND_STOP_TIMEOUT)
            .orElse(StartupSettings.BACKGROUND_STOP_TIMEOUT_DEFAULT));
  }
}
