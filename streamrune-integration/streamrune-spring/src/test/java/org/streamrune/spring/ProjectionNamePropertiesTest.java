package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/** The check refuses exactly the keys the discovery's look-up does not find. */
class ProjectionNamePropertiesTest {

  @ParameterizedTest
  @CsvSource({
    "order-totals, order-totals",
    "order-totals, orderTotals",
    "order-totals, order_totals",
    "order_totals, order_totals",
    "order_totals, order-totals",
    "order-totals, order-total",
    "orders.v2, orders.v2"
  })
  void aKeyIsRefusedWhenTheLookUpMissesIt(String projection, String written) {
    var environment =
        environment(
            new MapPropertySource(
                "file", Map.of("streamrune.projections." + written + ".batch-size", "10")));
    boolean read =
        environment.getProperty("streamrune.projections." + projection + ".batch-size") != null;

    if (read) {
      assertThatCode(() -> ProjectionNameProperties.check(environment, () -> List.of(projection)))
          .doesNotThrowAnyException();
    } else {
      assertThatThrownBy(
              () -> ProjectionNameProperties.check(environment, () -> List.of(projection)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("streamrune.projections." + written + ".batch-size names no")
          .hasMessageContaining(projection);
    }
  }

  @Test
  void environmentVariablesAndOtherKeysAreNotChecked() {
    var environment =
        environment(
            new SystemEnvironmentPropertySource(
                "variables",
                Map.of(
                    "STREAMRUNE_PROJECTIONS_GONE_BATCHSIZE", "10",
                    "streamrune.projections.gone.batch-size", "10")),
            new MapPropertySource(
                "file",
                Map.of(
                    "streamrune.projections.gone.enabled", "false",
                    "streamrune.projections.gone.error-strategy", "skip",
                    "streamrune.projections.auto-discovery.enabled", "true")));

    assertThatCode(
            () ->
                ProjectionNameProperties.check(
                    environment,
                    () -> {
                      throw new AssertionError("no key needs the projections");
                    }))
        .doesNotThrowAnyException();
  }

  private static StandardEnvironment environment(PropertySource<?>... sources) {
    var environment = new StandardEnvironment();
    for (PropertySource<?> source : sources) {
      environment.getPropertySources().addFirst(source);
    }
    ConfigurationPropertySources.attach(environment);
    return environment;
  }
}
