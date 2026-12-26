package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import jakarta.enterprise.inject.Instance;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.eclipse.microprofile.config.Config;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;

/**
 * Under {@code streamrune.projections.} the configuration accepts every key (the mapping declares
 * them as one map); the start is refused for a key, from a source other than the environment, that
 * the projection discovery does not read.
 */
class ProjectionKeysValidatorTest {

  @ProjectionConfig(name = "orders", deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class Orders implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @ProjectionConfig(
      name = "order-totals",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class OrderTotals implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @ProjectionConfig(
      name = "orders.v2",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class OrdersV2 implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** A projection without {@code @ProjectionConfig}: the discovery does not see it. */
  static class Unannotated implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  private static final List<Projection> PROJECTIONS =
      List.of(new Orders(), new OrderTotals(), new OrdersV2(), new Unannotated());

  private static final String HOW_TO_NAME_ONE =
      " Write the name as the projection declares it, and set a key of a projection that exists"
          + " only under a profile or a condition in the configuration of that profile.";

  @Test
  void theKeysTheDiscoveryReadsPass() {
    SmallRyeConfig config =
        configOf(
            Map.of(
                "streamrune.projections.auto-discovery.enabled", "true",
                "streamrune.projections.orders.enabled", "false",
                "streamrune.projections.\"orders.v2\".enabled", "false",
                "streamrune.projections.order-totals.error-strategy", "SKIP",
                "streamrune.projections.order-totals.batch-size", "200",
                "streamrune.projections.order-totals.start-at", "head",
                "streamrune.projections.orders.v2.fetch-size", "200"),
            Map.of());

    assertDoesNotThrow(() -> validate(config, PROJECTIONS));
  }

  @Test
  void aKeyTheDiscoveryDoesNotReadRefusesTheStartNamingIt() {
    SmallRyeConfig config =
        configOf(
            Map.of(
                "streamrune.projections.orders.enabeld", "false",
                "streamrune.projections.orders.enabled", "false",
                "streamrune.projections.order-totals.batchsize", "10"),
            Map.of());

    IllegalStateException refused =
        assertThrows(IllegalStateException.class, () -> validate(config, PROJECTIONS));

    assertEquals(
        "streamrune.projections.order-totals.batchsize, streamrune.projections.orders.enabeld"
            + " are not keys the projection discovery reads: under streamrune.projections. it"
            + " reads auto-discovery.enabled, <name>.enabled, <name>.error-strategy,"
            + " <name>.batch-size, <name>.fetch-size and <name>.start-at.",
        refused.getMessage());
  }

  @Test
  void oneRefusedKeyIsNamedAlone() {
    SmallRyeConfig config = configOf(Map.of("streamrune.projections.enabled", "false"), Map.of());

    IllegalStateException refused =
        assertThrows(IllegalStateException.class, () -> validate(config, PROJECTIONS));

    assertEquals(
        "streamrune.projections.enabled is not a key the projection discovery reads: under"
            + " streamrune.projections. it reads auto-discovery.enabled, <name>.enabled,"
            + " <name>.error-strategy, <name>.batch-size, <name>.fetch-size and <name>.start-at.",
        refused.getMessage());
  }

  @Test
  void aNameNoProjectionHasRefusesTheStartListingTheProjections() {
    SmallRyeConfig config =
        configOf(
            Map.of(
                "streamrune.projections.order-total.enabled", "false",
                "streamrune.projections.unannotated.batch-size", "10",
                "streamrune.projections.orders.paused", "true"),
            Map.of());

    IllegalStateException refused =
        assertThrows(IllegalStateException.class, () -> validate(config, PROJECTIONS));

    assertEquals(
        "streamrune.projections.orders.paused is not a key the projection discovery reads: under"
            + " streamrune.projections. it reads auto-discovery.enabled, <name>.enabled,"
            + " <name>.error-strategy, <name>.batch-size, <name>.fetch-size and <name>.start-at. streamrune.projections.order-total.enabled,"
            + " streamrune.projections.unannotated.batch-size name no @ProjectionConfig"
            + " projection of this application; the projections are order-totals, orders,"
            + " orders.v2."
            + HOW_TO_NAME_ONE,
        refused.getMessage());
  }

  @Test
  void oneUnknownNameWithoutProjectionsIsNamedAlone() {
    SmallRyeConfig config =
        configOf(Map.of("streamrune.projections.orders.enabled", "false"), Map.of());

    IllegalStateException refused =
        assertThrows(IllegalStateException.class, () -> validate(config, List.of()));

    assertEquals(
        "streamrune.projections.orders.enabled names no @ProjectionConfig projection of this"
            + " application; the projections are none."
            + HOW_TO_NAME_ONE,
        refused.getMessage());
  }

  @Test
  void aKeyFromTheEnvironmentIsNotChecked() {
    // STREAMRUNE_PROJECTIONS_ORDER_TOTALS_ERROR_STRATEGY is the map key
    // order.totals.error.strategy, the configuration's reading of the variable, which the
    // discovery's lookup of streamrune.projections.order-totals.error-strategy finds.
    SmallRyeConfig config =
        configOf(
            Map.of(),
            Map.of(
                "STREAMRUNE_PROJECTIONS_ORDER_TOTALS_ERROR_STRATEGY", "SKIP",
                "STREAMRUNE_PROJECTIONS_ORDERS_ENABELD", "false"));

    assertDoesNotThrow(() -> validate(config, PROJECTIONS));
    assertEquals(
        "SKIP",
        config.getValue("streamrune.projections.order-totals.error-strategy", String.class));
  }

  @Test
  void theCheckIsOffWhereTheConfigurationValidatesNoUnknownKey() {
    for (String switchKey :
        List.of(
            "quarkus.config.mapping.validate-unknown",
            "smallrye.config.mapping.validate-unknown")) {
      // Every spelling the configuration's boolean converter reads as false.
      for (String off : List.of("false", "off", "no", "0")) {
        Map<String, String> file = new HashMap<>();
        file.put("streamrune.projections.orders.enabeld", "false");
        file.put(switchKey, off);

        assertDoesNotThrow(
            () -> validate(configOf(file, Map.of()), PROJECTIONS), switchKey + "=" + off);
      }
    }
    Map<String, String> on = new HashMap<>();
    on.put("streamrune.projections.orders.enabeld", "false");
    on.put("quarkus.config.mapping.validate-unknown", "true");
    assertThrows(IllegalStateException.class, () -> validate(configOf(on, Map.of()), PROJECTIONS));
  }

  @Test
  void whileTheDiscoveryIsOffANameIsNotCheckedAndNoProjectionIsLookedUp() {
    @SuppressWarnings("unchecked")
    Instance<Projection> projections = mock(Instance.class);
    SmallRyeConfig config =
        configOf(
            Map.of(
                "streamrune.projections.auto-discovery.enabled", "false",
                "streamrune.projections.hand-wired.enabled", "false"),
            Map.of());

    new ProjectionKeysValidator(
            config.getConfigMapping(StreamRuneQuarkusProperties.class),
            configInstance(config),
            projections)
        .validate(null);

    verifyNoInteractions(projections);
    SmallRyeConfig misspelt =
        configOf(
            Map.of(
                "streamrune.projections.auto-discovery.enabled", "false",
                "streamrune.projections.hand-wired.enabeld", "false"),
            Map.of());
    assertThrows(IllegalStateException.class, () -> validate(misspelt, PROJECTIONS));
  }

  @Test
  void withoutANameKeyOutsideTheEnvironmentNoProjectionIsLookedUp() {
    @SuppressWarnings("unchecked")
    Instance<Projection> projections = mock(Instance.class);
    SmallRyeConfig config =
        configOf(
            Map.of("streamrune.projections.auto-discovery.enabled", "true"),
            Map.of("STREAMRUNE_PROJECTIONS_ORDERS_ENABLED", "false"));

    new ProjectionKeysValidator(
            config.getConfigMapping(StreamRuneQuarkusProperties.class),
            configInstance(config),
            projections)
        .validate(null);

    verifyNoInteractions(projections);
  }

  @Test
  void withoutAProjectionKeyNoProjectionIsLookedUp() {
    @SuppressWarnings("unchecked")
    Instance<Projection> projections = mock(Instance.class);
    SmallRyeConfig config = configOf(Map.of(), Map.of());

    new ProjectionKeysValidator(
            config.getConfigMapping(StreamRuneQuarkusProperties.class),
            configInstance(config),
            projections)
        .validate(null);

    verifyNoInteractions(projections);
  }

  @Test
  void withoutAnInjectedConfigTheConfigOfTheClassLoaderIsRead() {
    StreamRuneQuarkusProperties properties =
        TestProperties.of(Map.of("streamrune.projections.orders.enabeld", "false"));
    @SuppressWarnings("unchecked")
    Instance<Config> none = mock(Instance.class);
    when(none.isResolvable()).thenReturn(false);

    assertThrows(
        IllegalStateException.class,
        () ->
            new ProjectionKeysValidator(properties, none, projections(PROJECTIONS)).validate(null));
  }

  /** Every spelling is read by the discovery's look-up or refused; none is accepted and ignored. */
  @ParameterizedTest
  @CsvSource(
      quoteCharacter = '|',
      value = {
        "streamrune.projections.order-totals.batch-size, true",
        "streamrune.projections.orders.v2.batch-size, true",
        "streamrune.projections.order_totals.batch-size, false",
        "streamrune.projections.orderTotals.batch-size, false",
        "streamrune.projections.order-totals.batchSize, false",
        "streamrune.projections.order-totals.batch_size, false",
        "streamrune.projections.\"orders.v2\".batch-size, false",
        "STREAMRUNE.PROJECTIONS.ORDERS.BATCH-SIZE, false",
        "StreamRune.projections.orders.batch-size, false"
      })
  void aSpellingTheDiscoveryDoesNotReadIsRefused(String key, boolean read) {
    SmallRyeConfig config = configOf(Map.of(key, "10"), Map.of());

    assertEquals(
        read,
        Stream.of("orders", "order-totals", "orders.v2")
            .anyMatch(
                name ->
                    config
                        .getOptionalValue(
                            "streamrune.projections." + name + ".batch-size", String.class)
                        .isPresent()));
    if (read) {
      assertDoesNotThrow(() -> validate(config, PROJECTIONS));
    } else {
      var refused = assertThrows(IllegalStateException.class, () -> validate(config, PROJECTIONS));
      assertTrue(refused.getMessage().startsWith(key), refused.getMessage());
    }
  }

  private static void validate(SmallRyeConfig config, List<Projection> beans) {
    new ProjectionKeysValidator(
            config.getConfigMapping(StreamRuneQuarkusProperties.class),
            configInstance(config),
            projections(beans))
        .validate(null);
  }

  private static Instance<Config> configInstance(Config config) {
    @SuppressWarnings("unchecked")
    Instance<Config> instance = mock(Instance.class);
    when(instance.isResolvable()).thenReturn(true);
    when(instance.get()).thenReturn(config);
    return instance;
  }

  private static Instance<Projection> projections(List<Projection> beans) {
    @SuppressWarnings("unchecked")
    Instance<Projection> instance = mock(Instance.class);
    when(instance.iterator()).thenAnswer(invocation -> beans.iterator());
    return instance;
  }

  private static SmallRyeConfig configOf(Map<String, String> file, Map<String, String> env) {
    return new SmallRyeConfigBuilder()
        .withMapping(StreamRuneQuarkusProperties.class)
        .withSources(new PropertiesConfigSource(file, "application.properties", 250))
        .withSources(new EnvConfigSource(env, 300))
        .build();
  }
}
