package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Locale;
import org.junit.jupiter.api.Test;
import org.streamrune.core.projection.ProjectionErrorStrategy;

class ProjectionErrorStrategySettingTest {

  @Test
  void withoutATextTheDeclaredStrategyHolds() {
    for (String text : new String[] {null, "", " "}) {
      assertThat(
              ProjectionErrorStrategySetting.resolve(text, ProjectionErrorStrategy.DLQ, "orders"))
          .isEqualTo(ProjectionErrorStrategy.DLQ);
    }
  }

  @Test
  void aTextIsReadInAnyCaseUnderAnyLocale() {
    Locale locale = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    try {
      for (String text : new String[] {"skip", " Skip ", "SKIP"}) {
        assertThat(
                ProjectionErrorStrategySetting.resolve(text, ProjectionErrorStrategy.DLQ, "orders"))
            .isEqualTo(ProjectionErrorStrategy.SKIP);
      }
    } finally {
      Locale.setDefault(locale);
    }
  }

  @Test
  void anotherTextIsRefused() {
    assertThatThrownBy(
            () ->
                ProjectionErrorStrategySetting.resolve(
                    "drop", ProjectionErrorStrategy.DLQ, "orders"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(ProjectionDiscoveryMessages.invalidErrorStrategy("drop", "orders"));
  }
}
