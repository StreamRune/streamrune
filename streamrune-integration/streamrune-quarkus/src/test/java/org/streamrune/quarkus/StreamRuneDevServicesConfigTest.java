package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThatCode;

import io.quarkus.runtime.StartupEvent;
import org.junit.jupiter.api.Test;

class StreamRuneDevServicesConfigTest {

  @Test
  @SuppressWarnings("removal")
  void theDeprecatedBeanStaysAndDoesNothing() {
    assertThatCode(() -> new StreamRuneDevServicesConfig().onStartup(new StartupEvent()))
        .doesNotThrowAnyException();
  }
}
