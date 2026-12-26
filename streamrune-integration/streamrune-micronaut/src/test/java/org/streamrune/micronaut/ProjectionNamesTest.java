package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.env.PropertySource;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;

/**
 * The check refuses exactly the keys the discovery's look-up does not find. The application has no
 * event store, so no runner starts.
 */
class ProjectionNamesTest {

  private static final String SPEC = "ProjectionNamesTest";

  abstract static class Named implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  @ProjectionConfig(
      name = "product_search",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class ProductSearch extends Named {}

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  @ProjectionConfig(
      name = "orderTotals",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class OrderTotals extends Named {}

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  @ProjectionConfig(
      name = "daily-sales",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class DailySales extends Named {}

  @ParameterizedTest
  @CsvSource({
    "daily-sales, streamrune.projections.daily-sales.batch-size, true",
    "daily-sales, streamrune.projections.dailySales.batch-size, true",
    "daily-sales, streamrune.projections.daily_sales.batch-size, true",
    "daily-sales, streamrune.projections.daily-sales.batchSize, true",
    "daily-sales, streamrune.projections.daily-sales.batch_size, true",
    "daily-sales, streamrune.projections.daily-sale.batch-size, false",
    "daily-sales, streamrune.projections.daily-sale.batchSize, false",
    "daily-sales, streamrune.projections.daily-sale.batch_size, false",
    "daily-sales, STREAMRUNE.PROJECTIONS.DAILY-SALE.BATCH-SIZE, false",
    "product_search, streamrune.projections.product_search.batch-size, true",
    "product_search, streamrune.projections.product-search.batch-size, false",
    "product_search, streamrune.projections.productSearch.batch-size, false",
    "product_search, streamrune.projections.PRODUCT_SEARCH.batch-size, false",
    "orderTotals, streamrune.projections.orderTotals.batch-size, true",
    "orderTotals, streamrune.projections.order-totals.batch-size, false",
    "orderTotals, streamrune.projections.order_totals.batch-size, false"
  })
  void aKeyIsRefusedWhenTheLookUpMissesIt(String projection, String key, boolean read) {
    try (var context =
        ApplicationContext.builder()
            .eagerInitSingletons(false)
            .properties(Map.of("spec.name", SPEC, "streamrune.startup-log", "false"))
            .build()) {
      context
          .getEnvironment()
          .addPropertySource(PropertySource.of("application-under-test", Map.of(key, "10")));
      if (read) {
        assertDoesNotThrow(context::start);
      } else {
        var refusal = assertThrows(IllegalStateException.class, context::start);
        assertTrue(refusal.getMessage().startsWith(key + " names no"), refusal.getMessage());
        assertTrue(refusal.getMessage().contains(projection), refusal.getMessage());
      }
      assertEquals(
          read,
          context
              .getEnvironment()
              .getProperty("streamrune.projections." + projection + ".batch-size", String.class)
              .isPresent());
    }
  }

  @Test
  void anEnvironmentVariableIsNotChecked() {
    try (var context =
        ApplicationContext.builder()
            .properties(Map.of("spec.name", SPEC, "streamrune.startup-log", "false"))
            .build()) {
      context
          .getEnvironment()
          .addPropertySource(
              PropertySource.of(
                  "variables",
                  Map.of("STREAMRUNE_PROJECTIONS_GONE_BATCH_SIZE", "10"),
                  PropertySource.PropertyConvention.ENVIRONMENT_VARIABLE,
                  PropertySource.Origin.of("test")));
      assertDoesNotThrow(context::start);
    }
  }
}
