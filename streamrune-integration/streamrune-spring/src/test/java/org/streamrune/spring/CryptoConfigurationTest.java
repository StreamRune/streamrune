package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.time.Duration;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.annotation.UserConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.CryptoBackend;
import org.streamrune.crypto.aws.AwsKmsCryptoEngine;
import org.streamrune.crypto.postgres.PostgresCryptoBackend;

/** Tests for crypto engine auto-configuration beans. */
class CryptoConfigurationTest {

  /** The crypto backend the engine configurations take their stores and signals from. */
  private static final CryptoBackend CRYPTO_BACKEND = new PostgresCryptoBackend();

  @Test
  void awsKmsCryptoEngineCreatedWhenDataSourcePresent_durableErasure() {
    // With a DataSource present the durable JdbcForgottenSubjectStore is auto-wired and the
    // engine builds (the store is lazy — no DB access at construction).
    var props =
        CryptoTestProps.builder()
            .awsRegion("us-west-2")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();

    var config = new AwsKmsCryptoEngineConfiguration();
    CryptoEngine engine =
        config.awsKmsCryptoEngine(
            config.streamRuneKmsClient(props), mock(DataSource.class), props, null, CRYPTO_BACKEND);
    assertNotNull(engine);
  }

  private static CryptoTestProps awsProps() {
    return CryptoTestProps.builder()
        .awsRegion("us-west-2")
        .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id");
  }

  private static CryptoEngine awsEngine(StreamRuneCryptoProperties props) {
    var config = new AwsKmsCryptoEngineConfiguration();
    return config.awsKmsCryptoEngine(
        config.streamRuneKmsClient(props), mock(DataSource.class), props, null, CRYPTO_BACKEND);
  }

  @Test
  void awsKmsDataKeyCacheIsOffWhenTheCryptoCacheIsDisabled() {
    // streamrune.crypto.cache.enabled=false is the no-cache posture: no plaintext and no data key
    // in heap, whatever the data-key cache size says.
    var engine = awsEngine(awsProps().cacheEnabled(false).awsDataKeyCacheMaximumSize(500).build());
    var kms = assertInstanceOf(AwsKmsCryptoEngine.class, engine);
    assertEquals(0, kms.dataKeyCacheMaximumSize());
  }

  @Test
  void awsKmsDataKeyCacheTakesItsDefaultsAndItsTunedValues() throws Exception {
    try (var cached = (CachedCryptoEngine) awsEngine(awsProps().build())) {
      var kms = assertInstanceOf(AwsKmsCryptoEngine.class, cached.delegate());
      assertEquals(1_000, kms.dataKeyCacheMaximumSize());
      assertEquals(Duration.ofMinutes(5), kms.dataKeyCacheExpireAfterWrite());
    }
    try (var cached =
        (CachedCryptoEngine)
            awsEngine(
                awsProps()
                    .awsDataKeyCacheMaximumSize(50)
                    .awsDataKeyCacheExpireAfterWrite(Duration.ofMinutes(2))
                    .build())) {
      var kms = assertInstanceOf(AwsKmsCryptoEngine.class, cached.delegate());
      assertEquals(50, kms.dataKeyCacheMaximumSize());
      assertEquals(Duration.ofMinutes(2), kms.dataKeyCacheExpireAfterWrite());
    }
  }

  @Test
  void awsKmsDataKeyCacheRejectsInvalidValuesNamingTheKey() {
    for (boolean cacheEnabled : new boolean[] {true, false}) {
      // A negative size fails startup with the cache on and in the no-cache posture alike.
      var size =
          assertThrows(
              IllegalStateException.class,
              () ->
                  awsEngine(
                      awsProps()
                          .cacheEnabled(cacheEnabled)
                          .awsDataKeyCacheMaximumSize(-1)
                          .build()));
      assertTrue(
          size.getMessage().contains("streamrune.crypto.aws.data-key-cache.maximum-size"),
          size.getMessage());
    }
    for (Duration bad : new Duration[] {Duration.ZERO, Duration.ofSeconds(-1), null}) {
      var ttl =
          assertThrows(
              IllegalStateException.class,
              () -> awsEngine(awsProps().awsDataKeyCacheExpireAfterWrite(bad).build()));
      assertTrue(
          ttl.getMessage().contains("streamrune.crypto.aws.data-key-cache.expire-after-write"),
          ttl.getMessage());
    }
  }

  @Test
  void awsKmsCryptoEngineFailsClosed_whenNoDataSourceForDurableErasure() {
    // Without a DataSource there is no durable ForgottenSubjectStore, so the engine must FAIL
    // CLOSED instead of silently recording in-memory tombstones that vanish on restart.
    var props =
        CryptoTestProps.builder()
            .awsRegion("us-west-2")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();

    var config = new AwsKmsCryptoEngineConfiguration();
    var kmsClient = config.streamRuneKmsClient(props);
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> config.awsKmsCryptoEngine(kmsClient, null, props, null, CRYPTO_BACKEND));
    assertTrue(e.getMessage().contains("ForgottenSubjectStore"));
    assertTrue(e.getMessage().contains("durable GDPR erasure"));
  }

  @Test
  void awsKmsCryptoEngineRejectsBlankRegion() {
    var props =
        CryptoTestProps.builder()
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();
    // region stays null

    var config = new AwsKmsCryptoEngineConfiguration();
    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> config.streamRuneKmsClient(props));
    assertTrue(e.getMessage().contains("streamrune.crypto.aws.region"));
  }

  @Test
  void awsKmsCryptoEngineRejectsWhitespaceRegion() {
    var props =
        CryptoTestProps.builder()
            .awsRegion("   ")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();

    var config = new AwsKmsCryptoEngineConfiguration();
    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> config.streamRuneKmsClient(props));
    assertTrue(e.getMessage().contains("streamrune.crypto.aws.region"));
  }

  @Test
  void awsKmsCryptoEngineRejectsNullKmsKeyId() {
    var props = CryptoTestProps.builder().awsRegion("us-west-2").build();
    // kmsKeyId stays null

    var config = new AwsKmsCryptoEngineConfiguration();
    var kmsClient = config.streamRuneKmsClient(props);
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> config.awsKmsCryptoEngine(kmsClient, null, props, null, CRYPTO_BACKEND));
    assertTrue(e.getMessage().contains("streamrune.crypto.aws.kms-key-id"));
  }

  @Test
  void awsKmsCryptoEngineRejectsWhitespaceKmsKeyId() {
    var props = CryptoTestProps.builder().awsRegion("us-west-2").awsKmsKeyId("   ").build();

    var config = new AwsKmsCryptoEngineConfiguration();
    var kmsClient = config.streamRuneKmsClient(props);
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> config.awsKmsCryptoEngine(kmsClient, null, props, null, CRYPTO_BACKEND));
    assertTrue(e.getMessage().contains("streamrune.crypto.aws.kms-key-id"));
  }

  @Test
  void fileSystemCryptoEngineCreatedWhenKeyDirectoryProvided() {
    var props = CryptoTestProps.builder().keyDirectory("/var/lib/streamrune/keys").build();

    var config = new FileSystemCryptoEngineConfiguration();
    CryptoEngine engine =
        config.fileSystemCryptoEngine(
            mock(DataSource.class),
            props,
            null,
            CRYPTO_BACKEND,
            new org.springframework.mock.env.MockEnvironment());
    assertNotNull(engine);
  }

  @Test
  void fileSystemCryptoEngineRejectsBlankKeyDirectory() {
    var props = CryptoTestProps.builder().keyDirectory(null).build();

    var config = new FileSystemCryptoEngineConfiguration();
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                config.fileSystemCryptoEngine(
                    null,
                    props,
                    null,
                    CRYPTO_BACKEND,
                    new org.springframework.mock.env.MockEnvironment()));
    assertTrue(e.getMessage().contains("streamrune.crypto.filesystem.key-directory"));
  }

  @Test
  void fileSystemCryptoEngineRejectsWhitespaceKeyDirectory() {
    var props = CryptoTestProps.builder().keyDirectory("   ").build();

    var config = new FileSystemCryptoEngineConfiguration();
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                config.fileSystemCryptoEngine(
                    null,
                    props,
                    null,
                    CRYPTO_BACKEND,
                    new org.springframework.mock.env.MockEnvironment()));
    assertTrue(e.getMessage().contains("streamrune.crypto.filesystem.key-directory"));
  }

  @Test
  void vaultCryptoEngineCreatedWhenDataSourcePresent_terminalErasure() {
    // With a DataSource present the durable
    // JdbcForgottenSubjectStore
    // is auto-wired (lazy — no DB access at construction) and the engine builds.
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();

    var config = new VaultCryptoEngineConfiguration();
    CryptoEngine engine =
        config.vaultCryptoEngine(
            config.streamRuneVaultHttpClient(), mock(DataSource.class), props, CRYPTO_BACKEND);
    assertNotNull(engine);
  }

  @Test
  void vaultCryptoEngineFailsClosed_whenNoDataSourceForTerminalErasure() {
    // Without a DataSource there is no durable
    // ForgottenSubjectStore,
    // so the engine must FAIL CLOSED rather than shipping non-terminal Vault erasure (a post-forget
    // encrypt would otherwise resurrect the subject under a fresh Vault transit key).
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();

    var config = new VaultCryptoEngineConfiguration();
    var httpClient = config.streamRuneVaultHttpClient();
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> config.vaultCryptoEngine(httpClient, null, props, CRYPTO_BACKEND));
    assertTrue(e.getMessage().contains("ForgottenSubjectStore"));
  }

  @Test
  void vaultCryptoEngineRejectsBlankToken() {
    var props =
        CryptoTestProps.builder()
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();
    // token stays null

    var config = new VaultCryptoEngineConfiguration();
    var httpClient = config.streamRuneVaultHttpClient();
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                config.vaultCryptoEngine(
                    httpClient, mock(DataSource.class), props, CRYPTO_BACKEND));
    assertTrue(e.getMessage().contains("streamrune.crypto.vault.token"));
  }

  @Test
  void vaultCryptoEngineRejectsWhitespaceToken() {
    var props =
        CryptoTestProps.builder()
            .vaultToken("   ")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();

    var config = new VaultCryptoEngineConfiguration();
    var httpClient = config.streamRuneVaultHttpClient();
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                config.vaultCryptoEngine(
                    httpClient, mock(DataSource.class), props, CRYPTO_BACKEND));
    assertTrue(e.getMessage().contains("streamrune.crypto.vault.token"));
  }

  // ── streamrune.crypto.cache.enabled=false must skip the CachedCryptoEngine wrapper ──
  // (GDPR no-cache posture — parity with Quarkus, previously silently ignored on Spring).

  @Test
  void cacheEnabledByDefault_wrapsInCachedCryptoEngine() {
    var props = CryptoTestProps.builder().keyDirectory("/var/lib/streamrune/keys").build();
    assertTrue(props.cache().enabled(), "cache.enabled defaults to true");

    var config = new FileSystemCryptoEngineConfiguration();
    CryptoEngine engine =
        config.fileSystemCryptoEngine(
            mock(DataSource.class),
            props,
            null,
            CRYPTO_BACKEND,
            new org.springframework.mock.env.MockEnvironment());
    assertInstanceOf(
        org.streamrune.crypto.CachedCryptoEngine.class,
        engine,
        "default (cache enabled) must wrap in CachedCryptoEngine");
  }

  @Test
  void fileSystemCryptoEngineSkipsCache_whenCacheDisabled() {
    var props =
        CryptoTestProps.builder()
            .keyDirectory("/var/lib/streamrune/keys")
            .cacheEnabled(false)
            .build();

    var config = new FileSystemCryptoEngineConfiguration();
    CryptoEngine engine =
        config.fileSystemCryptoEngine(
            mock(DataSource.class),
            props,
            null,
            CRYPTO_BACKEND,
            new org.springframework.mock.env.MockEnvironment());
    assertFalse(
        engine instanceof org.streamrune.crypto.CachedCryptoEngine,
        "cache.enabled=false must NOT wrap in CachedCryptoEngine (no PII cached in heap)");
    assertInstanceOf(org.streamrune.crypto.filesystem.FileSystemCryptoEngine.class, engine);
  }

  @Test
  void postgresCryptoEngineSkipsCache_whenCacheDisabled() {
    var props = CryptoTestProps.builder().cacheEnabled(false).build();

    var config = new PostgresCryptoEngineConfiguration();
    CryptoEngine engine =
        config.postgresCryptoEngine(mock(DataSource.class), props, null, CRYPTO_BACKEND);
    assertFalse(
        engine instanceof org.streamrune.crypto.CachedCryptoEngine,
        "cache.enabled=false must NOT wrap the Postgres engine in CachedCryptoEngine");
  }

  @Test
  void vaultCryptoEngineSkipsCache_whenCacheDisabled() {
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .cacheEnabled(false)
            .build();

    var config = new VaultCryptoEngineConfiguration();
    CryptoEngine engine =
        config.vaultCryptoEngine(
            config.streamRuneVaultHttpClient(), mock(DataSource.class), props, CRYPTO_BACKEND);
    assertFalse(
        engine instanceof org.streamrune.crypto.CachedCryptoEngine,
        "cache.enabled=false must NOT wrap the Vault engine in CachedCryptoEngine");
  }

  @Test
  void awsKmsCryptoEngineSkipsCache_whenCacheDisabled() {
    var props =
        CryptoTestProps.builder()
            .awsRegion("us-west-2")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .cacheEnabled(false)
            .build();

    var config = new AwsKmsCryptoEngineConfiguration();
    CryptoEngine engine =
        config.awsKmsCryptoEngine(
            config.streamRuneKmsClient(props), mock(DataSource.class), props, null, CRYPTO_BACKEND);
    assertFalse(
        engine instanceof org.streamrune.crypto.CachedCryptoEngine,
        "cache.enabled=false must NOT wrap the AWS-KMS engine in CachedCryptoEngine");
  }

  @Test
  void bareEngineDisposesCleanly_underInferredDestroyMethod() {
    // Disposal safety: with cache disabled the crypto configs return the BARE delegate, which
    // (unlike CachedCryptoEngine) has no close() method. The configs therefore use an INFERRED
    // destroy method (plain @Bean) rather than @Bean(destroyMethod = "close"): Spring closes the
    // AutoCloseable CachedCryptoEngine on the enabled path but silently skips a bare engine with no
    // close(). This mirrors the production @Bean pattern; an explicit destroyMethod = "close" would
    // instead fail bean creation with "Invalid destruction signature" (proven while developing this
    // fix), which would break the no-cache posture at startup.
    new ApplicationContextRunner()
        .withConfiguration(UserConfigurations.of(BareEngineConfig.class))
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              assertThat(ctx.getBean(CryptoEngine.class))
                  .isInstanceOf(org.streamrune.crypto.filesystem.FileSystemCryptoEngine.class)
                  .isNotInstanceOf(org.streamrune.crypto.CachedCryptoEngine.class);
            });
    // Leaving run(...) closes the context; a throwing destroy method would surface here.
  }

  // ── Enabling a framework crypto backend on Spring must BOOT the context. ──
  // Regression guard for the advertised zero-config crypto path. The older tests above only invoke
  // the config methods directly, so they never exercise the properties binding — these runs go
  // through the real auto-config boot path. The immutable properties record is registered once via
  // CryptoPropertiesConfiguration's @EnableConfigurationProperties and bound by its constructor.

  private final ApplicationContextRunner cryptoContextRunner =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(
                  CryptoPropertiesConfiguration.class,
                  FileSystemCryptoEngineConfiguration.class,
                  PostgresCryptoEngineConfiguration.class));

  @Test
  void fileSystemBackendBootsContext_andBindsCryptoProperties() {
    cryptoContextRunner
        .withPropertyValues(
            "streamrune.crypto.filesystem.enabled=true",
            "streamrune.crypto.filesystem.key-directory=/var/lib/streamrune/keys",
            "streamrune.crypto.cache.maximum-size=42")
        .run(
            ctx -> {
              // (a) the context STARTS — before the fix this failed with
              // "No ConfigurationProperties annotation found on 'StreamRuneCryptoProperties'".
              assertThat(ctx).hasNotFailed();
              assertThat(ctx).hasSingleBean(CryptoEngine.class);
              // (b) the single properties bean exists and a value is bound from configuration
              // (relaxed binding: maximum-size -> maximumSize).
              assertThat(ctx).hasSingleBean(StreamRuneCryptoProperties.class);
              assertThat(ctx.getBean(StreamRuneCryptoProperties.class).cache().maximumSize())
                  .isEqualTo(42);
            });
  }

  @Test
  void postgresBackendBootsContext_andBindsCryptoProperties() {
    cryptoContextRunner
        .withBean(DataSource.class, () -> mock(DataSource.class))
        .withPropertyValues(
            "streamrune.crypto.postgres.enabled=true",
            // no-cache posture keeps the LISTEN/NOTIFY forget channel off the mock DataSource.
            "streamrune.crypto.cache.enabled=false",
            "streamrune.crypto.postgres.table-name=custom_encryption_keys",
            "streamrune.crypto.cache.maximum-size=42")
        .run(
            ctx -> {
              // (a) the context STARTS (same boot break as the filesystem backend before the fix).
              assertThat(ctx).hasNotFailed();
              assertThat(ctx).hasSingleBean(CryptoEngine.class);
              // (b) the single properties bean exists with values bound from configuration
              // (relaxed binding: table-name -> tableName, maximum-size -> maximumSize).
              assertThat(ctx).hasSingleBean(StreamRuneCryptoProperties.class);
              var props = ctx.getBean(StreamRuneCryptoProperties.class);
              assertThat(props.postgres().tableName()).isEqualTo("custom_encryption_keys");
              assertThat(props.cache().maximumSize()).isEqualTo(42);
            });
  }

  @Test
  void defaultsAreBoundWhenNothingIsConfigured() {
    cryptoContextRunner.run(
        ctx -> {
          assertThat(ctx).hasNotFailed();
          var props = ctx.getBean(StreamRuneCryptoProperties.class);
          assertThat(props.cache().enabled()).isTrue();
          assertThat(props.cache().maximumSize()).isEqualTo(10_000);
          assertThat(props.cache().expireAfterWrite()).isEqualTo(java.time.Duration.ofMinutes(5));
          assertThat(props.cache().expireAfterAccess()).isNull();
          assertThat(props.filesystem().keyDirectory()).isEqualTo("/var/lib/streamrune/keys");
          assertThat(props.postgres().tableName()).isEqualTo("encryption_keys");
          assertThat(props.vault().address()).isEqualTo("http://localhost:8200");
          assertThat(props.vault().engineMount()).isEqualTo("transit");
          assertThat(props.vault().token()).isNull();
          assertThat(props.aws().region()).isNull();
          assertThat(props.aws().kmsKeyId()).isNull();
        });
  }

  @Test
  void everyKeyBindsThroughTheConstructors() {
    cryptoContextRunner
        .withPropertyValues(
            "streamrune.crypto.cache.enabled=false",
            "streamrune.crypto.cache.maximum-size=500",
            "streamrune.crypto.cache.expire-after-write=1h",
            "streamrune.crypto.cache.expire-after-access=30m",
            "streamrune.crypto.filesystem.key-directory=/custom/keys",
            "streamrune.crypto.postgres.table-name=custom_keys",
            "streamrune.crypto.vault.address=http://vault:8200",
            "streamrune.crypto.vault.token=s.test",
            "streamrune.crypto.vault.engine-mount=custom-transit",
            "streamrune.crypto.aws.region=us-west-2",
            "streamrune.crypto.aws.kms-key-id=key-123")
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              var props = ctx.getBean(StreamRuneCryptoProperties.class);
              assertThat(props.cache().enabled()).isFalse();
              assertThat(props.cache().maximumSize()).isEqualTo(500);
              assertThat(props.cache().expireAfterWrite()).isEqualTo(java.time.Duration.ofHours(1));
              assertThat(props.cache().expireAfterAccess())
                  .isEqualTo(java.time.Duration.ofMinutes(30));
              assertThat(props.filesystem().keyDirectory()).isEqualTo("/custom/keys");
              assertThat(props.postgres().tableName()).isEqualTo("custom_keys");
              assertThat(props.vault().address()).isEqualTo("http://vault:8200");
              assertThat(props.vault().token()).isEqualTo("s.test");
              assertThat(props.vault().engineMount()).isEqualTo("custom-transit");
              assertThat(props.aws().region()).isEqualTo("us-west-2");
              assertThat(props.aws().kmsKeyId()).isEqualTo("key-123");
            });
  }

  @Test
  void propertiesAreImmutableRecordsWithoutSetters() {
    for (Class<?> type :
        new Class<?>[] {
          StreamRuneCryptoProperties.class,
          StreamRuneCryptoProperties.Cache.class,
          StreamRuneCryptoProperties.FileSystem.class,
          StreamRuneCryptoProperties.Postgres.class,
          StreamRuneCryptoProperties.Vault.class,
          StreamRuneCryptoProperties.Aws.class
        }) {
      assertTrue(type.isRecord(), type.getSimpleName() + " must be a record");
      for (var m : type.getMethods()) {
        assertFalse(
            m.getName().startsWith("set"),
            type.getSimpleName() + " must not expose the setter " + m.getName());
      }
    }
  }

  @org.springframework.context.annotation.Configuration
  static class BareEngineConfig {
    // Mirrors the production crypto configs: inferred destroy method, may return a bare engine.
    @org.springframework.context.annotation.Bean
    CryptoEngine cryptoEngine() {
      return org.streamrune.crypto.filesystem.FileSystemCryptoEngine.builder()
          .keyDirectory(java.nio.file.Path.of("/var/lib/streamrune/keys"))
          .build();
    }
  }

  @Test
  void everyEngineIsBuiltWithTheMetricsBean() throws Exception {
    var metrics = new org.streamrune.test.RecordingStreamRuneMetrics();
    CryptoEngine fileSystem =
        new FileSystemCryptoEngineConfiguration()
            .fileSystemCryptoEngine(
                null,
                CryptoTestProps.builder()
                    .keyDirectory(
                        java.nio.file.Files.createTempDirectory("sr-keys-metrics").toString())
                    .cacheEnabled(false)
                    .build(),
                metrics,
                CRYPTO_BACKEND,
                new org.springframework.mock.env.MockEnvironment());
    assertCountsRetriedDecryptions(fileSystem, metrics);
    CryptoEngine postgres =
        new PostgresCryptoEngineConfiguration()
            .postgresCryptoEngine(
                mock(DataSource.class),
                CryptoTestProps.builder().cacheEnabled(false).build(),
                metrics,
                CRYPTO_BACKEND);
    assertSame(metrics, metricsOf(postgres));
    var awsConfig = new AwsKmsCryptoEngineConfiguration();
    var awsProps = awsProps().cacheEnabled(false).build();
    CryptoEngine aws =
        awsConfig.awsKmsCryptoEngine(
            awsConfig.streamRuneKmsClient(awsProps),
            mock(DataSource.class),
            awsProps,
            metrics,
            CRYPTO_BACKEND);
    assertSame(metrics, metricsOf(aws));
  }

  /**
   * The engine's metrics collector, read from its own or its VerifiedCipher's private field, and
   * from the guard that wraps it there.
   */
  private static Object metricsOf(Object engine) throws ReflectiveOperationException {
    Object holder = engine;
    java.lang.reflect.Field field;
    try {
      field = holder.getClass().getDeclaredField("metrics");
    } catch (NoSuchFieldException _) {
      java.lang.reflect.Field verified = holder.getClass().getDeclaredField("verified");
      verified.setAccessible(true);
      holder = verified.get(holder);
      field = holder.getClass().getDeclaredField("metrics");
    }
    field.setAccessible(true);
    Object metrics = field.get(holder);
    if (metrics.getClass().getSimpleName().equals("CryptoMetricsGuard")) {
      java.lang.reflect.Field delegate = metrics.getClass().getDeclaredField("delegate");
      delegate.setAccessible(true);
      return delegate.get(metrics);
    }
    return metrics;
  }

  /** A decryption of an altered value is retried once, and the failed retry is counted. */
  private static void assertCountsRetriedDecryptions(
      CryptoEngine engine, org.streamrune.test.RecordingStreamRuneMetrics metrics) {
    var subject = org.streamrune.core.types.SubjectId.of("metrics-subject");
    byte[] blob = engine.encrypt(subject, "x".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    blob[blob.length - 1] ^= 0x01;
    assertThrows(
        org.streamrune.core.crypto.CryptoMappingException.class,
        () -> engine.decrypt(subject, blob));
    assertEquals(
        1,
        metrics.count(
            org.streamrune.core.metrics.MetricNames.CRYPTO_DECRYPT_RETRIED,
            org.streamrune.core.metrics.MetricNames.TAG_OUTCOME,
            "FAILED"));
  }
}
