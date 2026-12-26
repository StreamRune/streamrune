package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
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
    "order-totals, order-totals.batch-size, true",
    "order-totals, orderTotals.batch-size, true",
    "order-totals, order_totals.batch-size, true",
    "order-totals, ORDER-TOTALS.batch-size, true",
    "order-totals, order-totals.batchSize, true",
    "order-totals, order-totals.batch_size, true",
    "order-totals, order-total.batch-size, false",
    "order-totals, order-total.batchSize, false",
    "order-totals, order-total.batch_size, false",
    "order_totals, order_totals.batch-size, true",
    "order_totals, order-totals.batch-size, false",
    "order_totals, orderTotals.batch-size, false",
    "order_totals, order_totals.batchSize, false",
    "orderTotals, orderTotals.batch-size, true",
    "orderTotals, order-totals.batch-size, false",
    "orders.v2, orders.v2.batch-size, true",
    "orders.v2, orders.v3.batch-size, false"
  })
  void aKeyIsRefusedWhenTheLookUpMissesIt(String projection, String written, boolean read) {
    check(projection, "streamrune.projections." + written, read);
  }

  @ParameterizedTest
  @CsvSource({
    "StreamRune.projections.orders.batch-size, true",
    "STREAMRUNE.PROJECTIONS.ORDERS.BATCH-SIZE, true",
    "STREAMRUNE.PROJECTIONS.ORDRES.BATCH-SIZE, false",
    "streamrune.projections[orders].batch-size, true",
    "streamrune.projections[ordres].batch-size, false",
    "STREAMRUNE_PROJECTIONS_ORDERS_BATCHSIZE, false"
  })
  void theWholeKeyIsReadInItsSpelling(String key, boolean read) {
    check("orders", key, read);
  }

  private static void check(String projection, String key, boolean read) {
    var environment = environment(new MapPropertySource("file", Map.of(key, "10")));

    assertThat(environment.getProperty("streamrune.projections." + projection + ".batch-size"))
        .isEqualTo(read ? "10" : null);
    if (read) {
      assertThatCode(() -> ProjectionNameProperties.check(environment, () -> List.of(projection)))
          .doesNotThrowAnyException();
    } else {
      assertThatThrownBy(
              () -> ProjectionNameProperties.check(environment, () -> List.of(projection)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(key + " names no")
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
