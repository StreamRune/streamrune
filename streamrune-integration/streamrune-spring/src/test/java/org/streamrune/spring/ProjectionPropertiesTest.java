package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.AbstractEnvironment;
import org.springframework.core.env.MapPropertySource;

/** The look-up of a projection's key with its name plain and in brackets. */
class ProjectionPropertiesTest {

  private static final String PLAIN = "streamrune.projections.orders.v2.enabled";
  private static final String BRACKETED = "streamrune.projections[orders.v2].enabled";

  @Test
  void eitherSpellingIsRead() {
    assertThat(text(Map.of(PLAIN, "false"), Map.of())).isEqualTo("false");
    assertThat(text(Map.of(BRACKETED, "false"), Map.of())).isEqualTo("false");
    assertThat(text(Map.of("streamrune.projections.[orders.v2].enabled", "false"), Map.of()))
        .isEqualTo("false");
    assertThat(text(Map.of(), Map.of())).isNull();
  }

  @Test
  void theSourceOfHigherPrecedenceWins() {
    assertThat(text(Map.of(PLAIN, "true"), Map.of(BRACKETED, "false"))).isEqualTo("true");
    assertThat(text(Map.of(BRACKETED, "true"), Map.of(PLAIN, "false"))).isEqualTo("true");
  }

  @Test
  void twoValuesInOneSourceAreRefused() {
    assertThat(text(Map.of(PLAIN, "true", BRACKETED, "true"), Map.of())).isEqualTo("true");
    assertThatThrownBy(() -> text(Map.of(PLAIN, "true", BRACKETED, "false"), Map.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(PLAIN)
        .hasMessageContaining(BRACKETED);
  }

  /** A name that is no configuration property name is read as written and in brackets. */
  @Test
  void aNameWithASlashIsReadInBrackets() {
    var environment = environment(Map.of("streamrune.projections[orders/v2].enabled", "false"));

    assertThat(ProjectionProperties.text(environment, "streamrune.projections.orders/v2.enabled"))
        .isEqualTo("false");
  }

  private static String text(Map<String, Object> commandLine, Map<String, Object> file) {
    return ProjectionProperties.text(environment(commandLine, file), PLAIN);
  }

  @SafeVarargs
  private static AbstractEnvironment environment(Map<String, Object>... sources) {
    var environment = new AbstractEnvironment() {};
    for (int i = 0; i < sources.length; i++) {
      environment.getPropertySources().addLast(new MapPropertySource("source-" + i, sources[i]));
    }
    ConfigurationPropertySources.attach(environment);
    return environment;
  }
}
