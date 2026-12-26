package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link StreamRuneQuarkusProperties}. Binds the {@code @ConfigMapping} through a real
 * SmallRyeConfig — the same registration path Quarkus uses for indexed library archives — so these
 * tests verify the mapping actually resolves without an extension build step.
 */
class StreamRuneQuarkusPropertiesTest {

  @Test
  void defaultsMatchDocumented() {
    var p = TestProperties.defaults();
    assertEquals(100, p.snapshotEveryNEvents());
    assertEquals(3, p.retryMaxAttempts());
    assertEquals(Duration.ofMillis(50), p.retryInitialDelay());
    assertEquals(2.0, p.retryBackoffMultiplier());
    assertEquals(Duration.ofSeconds(5), p.pollingInterval());
    assertEquals(Duration.ofSeconds(1), p.pollingJitter());
    assertEquals(Duration.ofSeconds(5), p.lockTimeout());
    assertEquals(1024, p.stripeCount());
    assertEquals(5, p.circuitBreakerFailureThreshold());
    assertEquals(Duration.ofSeconds(30), p.circuitBreakerCooldown());
    assertFalse(p.eventAuditEnabled());
    assertFalse(p.projectionDlqEnabled());
    assertTrue(p.saga().enabled());
    // Defaults to the inbox retention window (7d), not longer.
    assertEquals(Duration.ofDays(7), p.saga().deadLetterRetentionMaxAge());
    assertFalse(p.outbox().enabled());
    assertEquals(100, p.outbox().batchSize());
    assertEquals(Duration.ofSeconds(5), p.outbox().flushInterval());
    assertEquals(Duration.ofSeconds(1), p.outbox().retryInitialDelay());
    assertEquals(2.0, p.outbox().retryBackoffMultiplier());
    assertEquals(Duration.ofDays(7), p.outbox().retentionMaxAge());
    assertEquals(Duration.ofDays(7), p.inbox().retentionMaxAge());
    assertTrue(p.eventStore().schema().autoInitialize());
    assertTrue(p.deadLetter().enabled());
    assertEquals(5, p.deadLetter().maxRetries());
    assertEquals(Duration.ofMinutes(1), p.deadLetter().retryInterval());
    // The inbox window: a keyed entry must not outlive the inbox row that deduplicates its replay.
    assertEquals(Duration.ofDays(7), p.deadLetter().retentionMaxAge());
    assertEquals("operator-only", p.deadLetter().unkeyedReplay());
    assertTrue(p.metrics().enabled());
    assertEquals("streamrune", p.metrics().prefix());
    assertTrue(p.validationEnabled());
    assertTrue(p.startupLog());
    assertTrue(p.metadata().baggageAllowlist().isEmpty());
  }

  @Test
  void baggageAllowlistBindsCommaSeparatedDocumentedKey() {
    var p = TestProperties.of(Map.of("streamrune.metadata.baggage-allowlist", "tracking,tenant"));
    assertEquals(
        java.util.List.of("tracking", "tenant"), p.metadata().baggageAllowlist().orElseThrow());
  }

  @Test
  void eventStoreSchemaAutoInitializeBindsDocumentedKey() {
    var p = TestProperties.of(Map.of("streamrune.event-store.schema.auto-initialize", "false"));
    assertFalse(p.eventStore().schema().autoInitialize());
  }

  @Test
  void eventStoreStatementTimeoutDefaultsTo30SecondsAndBindsTheDocumentedKey() {
    assertEquals(Duration.ofSeconds(30), TestProperties.defaults().eventStore().statementTimeout());
    var p = TestProperties.of(Map.of("streamrune.event-store.statement-timeout", "PT2M"));
    assertEquals(Duration.ofMinutes(2), p.eventStore().statementTimeout());
    var none = TestProperties.of(Map.of("streamrune.event-store.statement-timeout", "PT0S"));
    assertEquals(Duration.ZERO, none.eventStore().statementTimeout());
  }

  @Test
  void eventStoreMaxConcurrentAppendsDefaultsToFourAndBindsTheDocumentedKey() {
    assertEquals(4, TestProperties.defaults().eventStore().maxConcurrentAppends());
    var p = TestProperties.of(Map.of("streamrune.event-store.max-concurrent-appends", "8"));
    assertEquals(8, p.eventStore().maxConcurrentAppends());
  }

  @Test
  void eventStoreAppendModeDefaultsToSingleFlightAndBindsTheDocumentedKey() {
    assertEquals("single-flight", TestProperties.defaults().eventStore().appendMode());
    var p = TestProperties.of(Map.of("streamrune.event-store.append-mode", "group-commit"));
    assertEquals("group-commit", p.eventStore().appendMode());
  }

  @Test
  void outboxRetentionMaxAgeBindsDocumentedKey() {
    var p = TestProperties.of(Map.of("streamrune.outbox.retention-max-age", "PT336H"));
    assertEquals(Duration.ofDays(14), p.outbox().retentionMaxAge());
  }

  @Test
  void outboxRetentionMaxAgeCanBeDisabled() {
    var p = TestProperties.of(Map.of("streamrune.outbox.retention-max-age", "PT0S"));
    assertTrue(p.outbox().retentionMaxAge().isZero());
  }

  @Test
  void outboxSkippedRetentionMaxAgeDefaultsTo30Days() {
    assertEquals(Duration.ofDays(30), TestProperties.defaults().outbox().skippedRetentionMaxAge());
  }

  @Test
  void outboxSkippedRetentionMaxAgeBindsDocumentedKey() {
    var p = TestProperties.of(Map.of("streamrune.outbox.skipped-retention-max-age", "PT1440H"));
    assertEquals(Duration.ofDays(60), p.outbox().skippedRetentionMaxAge());
  }

  @Test
  void outboxSkippedRetentionMaxAgeCanBeDisabled() {
    var p = TestProperties.of(Map.of("streamrune.outbox.skipped-retention-max-age", "PT0S"));
    assertTrue(p.outbox().skippedRetentionMaxAge().isZero());
  }

  @Test
  void singleActiveConsumerEnabledByDefault() {
    assertTrue(
        org.streamrune.integration.SingleActiveConsumerSetting.enabled(
            TestProperties.defaults().subscription().singleActiveConsumer().enabled().orElse(null),
            "postgres"));
    assertFalse(
        org.streamrune.integration.SingleActiveConsumerSetting.enabled(
            TestProperties.defaults().subscription().singleActiveConsumer().enabled().orElse(null),
            "sqlite"));
  }

  @Test
  void leaseTtlDefaultsToFifteenSeconds() {
    assertEquals(
        Duration.ofSeconds(15),
        TestProperties.defaults().subscription().singleActiveConsumer().leaseTtl());
  }

  @Test
  void sseReapingKnobsDefaultToFiveMinutesAndThirtySeconds() {
    // Knob parity with Spring and Micronaut. Without these an operator could not
    // even mitigate leaking half-open SSE clients by configuration.
    assertEquals(Duration.ofMinutes(5), TestProperties.defaults().sse().timeout());
    assertEquals(Duration.ofSeconds(30), TestProperties.defaults().sse().keepAliveInterval());
  }

  @Test
  void sseReapingKnobsBindDocumentedKeys() {
    var p =
        TestProperties.of(
            Map.of(
                "streamrune.sse.timeout", "PT2M",
                "streamrune.sse.keep-alive-interval", "PT5S"));
    assertEquals(Duration.ofMinutes(2), p.sse().timeout());
    assertEquals(Duration.ofSeconds(5), p.sse().keepAliveInterval());
  }

  @Test
  void leaseTtlBindsDocumentedKey() {
    var p =
        TestProperties.of(
            Map.of("streamrune.subscription.single-active-consumer.lease-ttl", "PT30S"));
    assertEquals(Duration.ofSeconds(30), p.subscription().singleActiveConsumer().leaseTtl());
  }

  @Test
  void singleActiveConsumerCanBeDisabled() {
    var p =
        TestProperties.of(
            Map.of("streamrune.subscription.single-active-consumer.enabled", "false"));
    assertFalse(
        org.streamrune.integration.SingleActiveConsumerSetting.enabled(
            p.subscription().singleActiveConsumer().enabled().orElse(null), "postgres"));
  }

  @Test
  void inboxRetentionMaxAgeBindsDocumentedKey() {
    var p = TestProperties.of(Map.of("streamrune.inbox.retention-max-age", "PT336H"));
    assertEquals(Duration.ofDays(14), p.inbox().retentionMaxAge());
  }

  @Test
  void inboxRetentionMaxAgeCanBeDisabled() {
    var p = TestProperties.of(Map.of("streamrune.inbox.retention-max-age", "PT0S"));
    assertTrue(p.inbox().retentionMaxAge().isZero());
  }

  @Test
  void sagaDeadLetterRetentionMaxAgeBindsDocumentedKey() {
    var p = TestProperties.of(Map.of("streamrune.saga.dead-letter-retention-max-age", "PT1440H"));
    assertEquals(Duration.ofDays(60), p.saga().deadLetterRetentionMaxAge());
  }

  @Test
  void sagaForwardFenceDefaultsToAuto() {
    assertEquals("auto", TestProperties.defaults().saga().forwardFence());
  }

  @Test
  void sagaForwardFenceBindsAnUnquotedYamlOn() {
    // YAML 1.1 reads an unquoted `on` as a boolean; the Quarkus YAML source hands SmallRye the
    // text "true". The mapping keeps the String, and the setting reads it as on.
    var p = TestProperties.of(Map.of("streamrune.saga.forward-fence", "true"));
    assertEquals("true", p.saga().forwardFence());
    assertEquals(
        org.streamrune.integration.SagaForwardFenceSetting.ON,
        org.streamrune.integration.SagaForwardFenceSetting.parse(p.saga().forwardFence()));
  }

  @Test
  void sagaDeadLetterRetentionMaxAgeCanBeDisabled() {
    var p = TestProperties.of(Map.of("streamrune.saga.dead-letter-retention-max-age", "PT0S"));
    assertTrue(p.saga().deadLetterRetentionMaxAge().isZero());
  }

  @Test
  void bindsKebabCasePropertiesFromConfig() {
    var p =
        TestProperties.of(
            Map.of(
                "streamrune.snapshot-every-n-events", "50",
                "streamrune.retry-max-attempts", "5",
                "streamrune.retry-initial-delay", "PT0.01S",
                "streamrune.retry-backoff-multiplier", "1.5",
                "streamrune.lock-timeout", "PT1S",
                "streamrune.stripe-count", "16",
                "streamrune.circuit-breaker-failure-threshold", "10",
                "streamrune.circuit-breaker-cooldown", "PT60S",
                "streamrune.event-audit-enabled", "true",
                "streamrune.metrics.prefix", "custom"));
    assertEquals(50, p.snapshotEveryNEvents());
    assertEquals(5, p.retryMaxAttempts());
    assertEquals(Duration.ofMillis(10), p.retryInitialDelay());
    assertEquals(1.5, p.retryBackoffMultiplier());
    assertEquals(Duration.ofSeconds(1), p.lockTimeout());
    assertEquals(16, p.stripeCount());
    assertEquals(10, p.circuitBreakerFailureThreshold());
    assertEquals(Duration.ofSeconds(60), p.circuitBreakerCooldown());
    assertTrue(p.eventAuditEnabled());
    assertEquals("custom", p.metrics().prefix());
  }

  @Test
  void nestedGroupKeysBindFromConfig_matchingSpringScheme() {
    // The saga/outbox/dead-letter/metrics groups use the same nested keys as the Spring and
    // Micronaut integrations (streamrune.saga.enabled, ...) so configuration is portable.
    var p =
        TestProperties.of(
            Map.of(
                "streamrune.saga.enabled", "false",
                "streamrune.outbox.enabled", "true",
                "streamrune.outbox.batch-size", "42",
                "streamrune.outbox.flush-interval", "PT1.234S",
                "streamrune.dead-letter.enabled", "false",
                "streamrune.dead-letter.retry-interval", "PT9.876S",
                "streamrune.metrics.enabled", "false"));
    assertFalse(p.saga().enabled());
    assertTrue(p.outbox().enabled());
    assertEquals(42, p.outbox().batchSize());
    assertEquals(Duration.ofMillis(1234), p.outbox().flushInterval());
    assertFalse(p.deadLetter().enabled());
    assertEquals(Duration.ofMillis(9876), p.deadLetter().retryInterval());
    assertFalse(p.metrics().enabled());
    assertEquals(5, p.deadLetter().maxRetries(), "unset keys must keep defaults");
  }

  /**
   * The six interval keys are durations: in a Quarkus application each binds from the short form
   * the configuration reference writes ({@code 5s}) and from ISO-8601 ({@code PT5S}) alike;
   * SmallRye Config without Quarkus' converter reads the ISO-8601 form.
   */
  @Test
  void theIntervalKeysBindTheShortFormAndIso8601() {
    String[] keys = {
      "streamrune.retry-initial-delay",
      "streamrune.polling-interval",
      "streamrune.polling-jitter",
      "streamrune.dead-letter.retry-interval",
      "streamrune.outbox.flush-interval",
      "streamrune.outbox.retry-initial-delay"
    };
    for (String value : new String[] {"5s", "PT5S"}) {
      Map<String, String> source = new TreeMap<>();
      for (String key : keys) {
        source.put(key, value);
      }
      var p =
          new SmallRyeConfigBuilder()
              .withMapping(StreamRuneQuarkusProperties.class)
              .withConverter(Duration.class, 100, new DurationConverter())
              .withSources(new PropertiesConfigSource(source, "quarkus-application", 1000))
              .build()
              .getConfigMapping(StreamRuneQuarkusProperties.class);
      assertIntervalsAreFiveSeconds(p, value);
    }
    Map<String, String> iso = new TreeMap<>();
    for (String key : keys) {
      iso.put(key, "PT5S");
    }
    assertIntervalsAreFiveSeconds(TestProperties.of(iso), "PT5S without Quarkus' converter");
    assertEquals(
        2.5,
        TestProperties.of(Map.of("streamrune.outbox.retry-backoff-multiplier", "2.5"))
            .outbox()
            .retryBackoffMultiplier());
  }

  private static void assertIntervalsAreFiveSeconds(StreamRuneQuarkusProperties p, String value) {
    Duration five = Duration.ofSeconds(5);
    assertEquals(five, p.retryInitialDelay(), value);
    assertEquals(five, p.pollingInterval(), value);
    assertEquals(five, p.pollingJitter(), value);
    assertEquals(five, p.deadLetter().retryInterval(), value);
    assertEquals(five, p.outbox().flushInterval(), value);
    assertEquals(five, p.outbox().retryInitialDelay(), value);
  }

  @Test
  void queryCacheEnabled_defaultFalse() {
    var p = TestProperties.defaults();
    assertFalse(p.queryCache().enabled());
  }

  @Test
  void queryCacheEnabled_bindsDocumentedKey() {
    var p = TestProperties.of(Map.of("streamrune.query-cache.enabled", "true"));
    assertTrue(p.queryCache().enabled());
  }

  @Test
  void cryptoMappingBindsWithDefaultsOnly_optionalSecretsAbsent() {
    // Regression: token/region/kms-key-id are Optional so the mapping must
    // validate without them — otherwise every app without Vault/AWS fails startup.
    var crypto = TestProperties.crypto(Map.of());
    assertFalse(crypto.filesystem().enabled());
    assertFalse(crypto.postgres().enabled());
    assertFalse(crypto.vault().enabled());
    assertTrue(crypto.vault().token().isEmpty());
    assertFalse(crypto.aws().enabled());
    assertTrue(crypto.aws().region().isEmpty());
    assertTrue(crypto.aws().kmsKeyId().isEmpty());
    assertTrue(crypto.cache().enabled());
    assertEquals(10000, crypto.cache().maximumSize());
    assertEquals(Duration.ofMinutes(5), crypto.cache().expireAfterWrite());
    assertTrue(crypto.cache().expireAfterAccess().isEmpty());
    assertEquals(1000, crypto.aws().dataKeyCache().maximumSize());
    assertEquals(Duration.ofMinutes(5), crypto.aws().dataKeyCache().expireAfterWrite());
  }

  @Test
  void cryptoMappingBindsDocumentedKeys() {
    var crypto =
        TestProperties.crypto(
            Map.of(
                "streamrune.crypto.filesystem.enabled", "true",
                "streamrune.crypto.filesystem.key-directory", "/tmp/keys",
                "streamrune.crypto.vault.token", "s.token",
                "streamrune.crypto.aws.region", "eu-central-1",
                "streamrune.crypto.aws.kms-key-id", "key-1",
                "streamrune.crypto.aws.data-key-cache.maximum-size", "50",
                "streamrune.crypto.aws.data-key-cache.expire-after-write", "PT2M",
                "streamrune.crypto.cache.expire-after-write", "PT30M",
                "streamrune.crypto.cache.expire-after-access", "PT10M"));
    assertTrue(crypto.filesystem().enabled());
    assertEquals("/tmp/keys", crypto.filesystem().keyDirectory());
    assertEquals("s.token", crypto.vault().token().orElseThrow());
    assertEquals("eu-central-1", crypto.aws().region().orElseThrow());
    assertEquals("key-1", crypto.aws().kmsKeyId().orElseThrow());
    assertEquals(Duration.ofMinutes(30), crypto.cache().expireAfterWrite());
    assertEquals(Duration.ofMinutes(10), crypto.cache().expireAfterAccess().orElseThrow());
    assertEquals(50, crypto.aws().dataKeyCache().maximumSize());
    assertEquals(Duration.ofMinutes(2), crypto.aws().dataKeyCache().expireAfterWrite());
  }

  /**
   * In a Quarkus application, which converts durations with Quarkus' converter, the crypto cache
   * expiries take the {@code 5m} form as well as {@code PT5M}, like every other StreamRune
   * duration.
   */
  @Test
  void theCryptoExpiriesTakeTheDurationFormsOfAQuarkusApplication() {
    var crypto =
        new SmallRyeConfigBuilder()
            .withMapping(StreamRuneQuarkusCryptoProperties.class)
            .withConverter(Duration.class, 100, new DurationConverter())
            .withSources(
                new PropertiesConfigSource(
                    Map.of(
                        "streamrune.crypto.aws.data-key-cache.expire-after-write", "2m",
                        "streamrune.crypto.cache.expire-after-write", "30m",
                        "streamrune.crypto.cache.expire-after-access", "PT10M"),
                    "quarkus-application",
                    1000))
            .build()
            .getConfigMapping(StreamRuneQuarkusCryptoProperties.class);
    assertEquals(Duration.ofMinutes(2), crypto.aws().dataKeyCache().expireAfterWrite());
    assertEquals(Duration.ofMinutes(30), crypto.cache().expireAfterWrite());
    assertEquals(Duration.ofMinutes(10), crypto.cache().expireAfterAccess().orElseThrow());
  }

  /**
   * In a Quarkus application every duration key takes the short form the configuration reference
   * writes its default in ({@code 7d}, {@code 1m}, {@code 30s}, {@code 500ms}) as well as ISO-8601:
   * bound with each default written that way, the mappings read as they read with no source at all.
   * The mappings name their own duration converter, so SmallRye Config reads the short form even
   * without the converter a Quarkus application registers.
   */
  @Test
  void everyDurationTakesTheShortFormOfTheConfigurationReferenceInAQuarkusApplication() {
    var crypto = TestProperties.crypto(Map.of());
    Map<String, String> defaults =
        ConfigurationDocLintTest.oracleOf(TestProperties.defaults(), crypto).keys();
    Map<String, String> shortForms = new TreeMap<>();
    Map<String, String> cryptoShortForms = new TreeMap<>();
    defaults.forEach(
        (key, value) -> {
          if (value.matches("[0-9]+(?:ms|d|h|m|s)")) {
            (key.startsWith("streamrune.crypto.") ? cryptoShortForms : shortForms).put(key, value);
          }
        });
    assertTrue(shortForms.size() >= 10, "the duration keys must be found: " + shortForms);
    assertTrue(cryptoShortForms.size() >= 2, "the crypto duration keys: " + cryptoShortForms);

    var application =
        new SmallRyeConfigBuilder()
            .withMapping(StreamRuneQuarkusProperties.class)
            .withMapping(StreamRuneQuarkusCryptoProperties.class)
            .withConverter(Duration.class, 100, new DurationConverter())
            .withSources(
                new PropertiesConfigSource(
                    merged(shortForms, cryptoShortForms), "quarkus-application", 1000))
            .build();

    assertEquals(
        defaults,
        ConfigurationDocLintTest.oracleOf(
                application.getConfigMapping(StreamRuneQuarkusProperties.class),
                application.getConfigMapping(StreamRuneQuarkusCryptoProperties.class))
            .keys());
    assertEquals(
        defaults.entrySet().stream()
            .filter(entry -> !entry.getKey().startsWith("streamrune.crypto."))
            .collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)),
        ConfigurationDocLintTest.oracleOf(TestProperties.of(shortForms), crypto)
            .keys()
            .entrySet()
            .stream()
            .filter(entry -> !entry.getKey().startsWith("streamrune.crypto."))
            .collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)),
        "SmallRye Config without Quarkus' converter reads the short form too");
  }

  private static Map<String, String> merged(Map<String, String> a, Map<String, String> b) {
    Map<String, String> merged = new TreeMap<>(a);
    merged.putAll(b);
    return merged;
  }

  /** A crypto expiry that is not a duration fails the binding, and the failure names the key. */
  @Test
  void aCryptoExpiryThatIsNotADurationFailsTheBindingNamingTheKey() {
    for (String key :
        new String[] {
          "streamrune.crypto.aws.data-key-cache.expire-after-write",
          "streamrune.crypto.cache.expire-after-write",
          "streamrune.crypto.cache.expire-after-access"
        }) {
      var failure =
          assertThrows(RuntimeException.class, () -> TestProperties.crypto(Map.of(key, "xyz")));
      assertTrue(failure.getMessage().contains(key), failure.getMessage());
    }
  }

  /**
   * The projection keys the discovery reads by name bind from a properties source — SmallRye
   * refuses a key under {@code streamrune} that no member declares — while a name beside them stays
   * refused.
   */
  @Test
  void theProjectionKeysBindAndANameBesideThemIsStillRefused() {
    var p =
        TestProperties.of(
            Map.of(
                "streamrune.projections.auto-discovery.enabled", "true",
                "streamrune.projections.orders.enabled", "false",
                "streamrune.projections.order-totals.error-strategy", "SKIP"));
    assertEquals(
        Map.of(
            "auto-discovery.enabled", java.util.Optional.of("true"),
            "orders.enabled", java.util.Optional.of("false"),
            "order-totals.error-strategy", java.util.Optional.of("SKIP")),
        p.projections());

    RuntimeException failure =
        assertThrows(
            RuntimeException.class,
            () -> TestProperties.of(Map.of("streamrune.projection.orders.enabled", "false")));
    assertTrue(
        failure.getMessage().contains("streamrune.projection.orders.enabled"),
        failure.getMessage());
  }
}
