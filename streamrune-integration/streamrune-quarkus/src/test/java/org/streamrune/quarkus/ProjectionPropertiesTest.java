package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The look-up of a projection's key with its name plain and in double quotes. */
class ProjectionPropertiesTest {

  private static final String PLAIN = "streamrune.projections.orders.v2.enabled";
  private static final String QUOTED = "streamrune.projections.\"orders.v2\".enabled";

  @Test
  void eitherSpellingIsRead() {
    assertThat(text(Map.of(PLAIN, "false"), Map.of())).isEqualTo("false");
    assertThat(text(Map.of(QUOTED, "false"), Map.of())).isEqualTo("false");
    assertThat(text(Map.of(), Map.of())).isNull();
  }

  @Test
  void theSourceOfHigherPrecedenceWins() {
    assertThat(text(Map.of(PLAIN, "true"), Map.of(QUOTED, "false"))).isEqualTo("true");
    assertThat(text(Map.of(QUOTED, "true"), Map.of(PLAIN, "false"))).isEqualTo("true");
  }

  @Test
  void twoValuesOfOnePrecedenceAreRefused() {
    assertThat(text(Map.of(PLAIN, "true", QUOTED, "true"), Map.of())).isEqualTo("true");
    assertThatThrownBy(() -> text(Map.of(PLAIN, "true", QUOTED, "false"), Map.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(PLAIN)
        .hasMessageContaining(QUOTED);
  }

  private static String text(Map<String, String> system, Map<String, String> file) {
    SmallRyeConfig config =
        new SmallRyeConfigBuilder()
            .withSources(
                new PropertiesConfigSource(system, "system", 400),
                new PropertiesConfigSource(file, "file", 250))
            .build();
    return ProjectionProperties.text(config, PLAIN);
  }
}
