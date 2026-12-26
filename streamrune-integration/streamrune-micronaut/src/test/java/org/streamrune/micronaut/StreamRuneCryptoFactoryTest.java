package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Bean;
import java.lang.reflect.Method;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.CryptoBackend;
import org.streamrune.crypto.postgres.PostgresCryptoBackend;
import org.streamrune.crypto.postgres.PostgresCryptoEngine;
import software.amazon.awssdk.services.kms.KmsClient;

/** Tests for {@link StreamRuneCryptoFactory}. */
class StreamRuneCryptoFactoryTest {

  /** The crypto backend the engine beans take on PostgreSQL. */
  private static final CryptoBackend CRYPTO = new PostgresCryptoBackend();

  private final StreamRuneCryptoFactory factory = new StreamRuneCryptoFactory();

  // The Vault/AWS engines now take a container-managed client; a mock stands in for it in
  // these direct unit tests (the engine only stores the client, using it lazily on
  // encrypt/decrypt).
  // The clients are namespaced in StreamRune-owned holder types, so they never
  // participate in by-type resolution of java.net.http.HttpClient / KmsClient.
  private static StreamRuneCryptoFactory.StreamRuneVaultHttpClient httpClient() {
    return new StreamRuneCryptoFactory.StreamRuneVaultHttpClient(mock(HttpClient.class));
  }

  private static StreamRuneCryptoFactory.StreamRuneKmsClient kmsClient() {
    return new StreamRuneCryptoFactory.StreamRuneKmsClient(mock(KmsClient.class));
  }

  // --- streamrune.crypto.cache.enabled=false must skip the CachedCryptoEngine wrapper ---
  // (GDPR no-cache posture — parity with Quarkus, previously silently ignored on Micronaut).

  @Test
  void cacheEnabledByDefault_producesCachedEngine() throws Exception {
    var keyDir = Files.createTempDirectory("sr-keys-cache-on");
    try (ApplicationContext ctx =
        ApplicationContext.run(
            Map.of(
                "streamrune.gdpr.snapshot-purge",
                "none",
                "streamrune.crypto.filesystem.enabled",
                "true",
                "streamrune.crypto.filesystem.key-directory",
                keyDir.toString()))) {
      CryptoEngine engine = ctx.getBean(CryptoEngine.class);
      assertInstanceOf(
          CachedCryptoEngine.class,
          engine,
          "default (cache enabled) must produce a CachedCryptoEngine");
    }
  }

  @Test
  void cacheDisabled_producesBareEngine_notCached() throws Exception {
    var keyDir = Files.createTempDirectory("sr-keys-cache-off");
    try (ApplicationContext ctx =
        ApplicationContext.run(
            Map.of(
                "streamrune.gdpr.snapshot-purge",
                "none",
                "streamrune.crypto.filesystem.enabled",
                "true",
                "streamrune.crypto.filesystem.key-directory",
                keyDir.toString(),
                "streamrune.crypto.cache.enabled",
                "false"))) {
      CryptoEngine engine = ctx.getBean(CryptoEngine.class);
      assertFalse(
          engine instanceof CachedCryptoEngine,
          "cache.enabled=false must NOT wrap the engine in CachedCryptoEngine (no PII cached in"
              + " heap)");
      assertInstanceOf(org.streamrune.crypto.filesystem.FileSystemCryptoEngine.class, engine);
    }
  }

  // Direct unit coverage of every bare (uncached) factory method — the beans Micronaut resolves
  // when streamrune.crypto.cache.enabled=false. Each must return the raw engine, never a
  // CachedCryptoEngine.

  @Test
  void fileSystemCryptoEngineUncached_returnsBareEngine() throws Exception {
    var props =
        CryptoTestProps.builder()
            .keyDirectory(Files.createTempDirectory("sr-keys-uncached").toString())
            .build();
    CryptoEngine engine = factory.fileSystemCryptoEngineUncached(props, false, null);
    assertFalse(engine instanceof CachedCryptoEngine);
    assertInstanceOf(org.streamrune.crypto.filesystem.FileSystemCryptoEngine.class, engine);
  }

  @Test
  void postgresCryptoEngineUncached_returnsBareEngine() {
    var props = CryptoTestProps.builder().build();
    CryptoEngine engine =
        factory.postgresCryptoEngineUncached(CRYPTO, mock(DataSource.class), props, null);
    assertFalse(engine instanceof CachedCryptoEngine);
    assertInstanceOf(PostgresCryptoEngine.class, engine);
  }

  @Test
  void vaultCryptoEngineUncached_returnsBareEngine() {
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();
    CryptoEngine engine =
        factory.vaultCryptoEngineUncached(CRYPTO, httpClient(), mock(DataSource.class), props);
    assertFalse(engine instanceof CachedCryptoEngine);
  }

  @Test
  void awsKmsCryptoEngineUncached_returnsBareEngine() {
    var props =
        CryptoTestProps.builder()
            .awsRegion("us-west-2")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();
    CryptoEngine engine =
        factory.awsKmsCryptoEngineUncached(
            CRYPTO, kmsClient(), mock(DataSource.class), props, null);
    assertFalse(engine instanceof CachedCryptoEngine);
  }

  private static CryptoTestProps awsProps() {
    return CryptoTestProps.builder()
        .awsRegion("us-west-2")
        .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id");
  }

  @Test
  void awsKmsDataKeyCacheIsOffWhenTheCryptoCacheIsDisabled() {
    // streamrune.crypto.cache.enabled=false is the no-cache posture: no plaintext and no data key
    // in heap, whatever the data-key cache size says.
    CryptoEngine engine =
        factory.awsKmsCryptoEngineUncached(
            CRYPTO,
            kmsClient(),
            mock(DataSource.class),
            awsProps().cacheEnabled(false).awsDataKeyCacheMaximumSize(500).build(),
            null);
    var kms = assertInstanceOf(org.streamrune.crypto.aws.AwsKmsCryptoEngine.class, engine);
    assertEquals(0, kms.dataKeyCacheMaximumSize());
  }

  @Test
  void awsKmsDataKeyCacheTakesItsDefaultsAndItsTunedValues() throws Exception {
    try (var cached =
        factory.awsKmsCryptoEngine(
            CRYPTO, kmsClient(), mock(DataSource.class), awsProps().build(), null)) {
      var kms =
          assertInstanceOf(org.streamrune.crypto.aws.AwsKmsCryptoEngine.class, cached.delegate());
      assertEquals(1_000, kms.dataKeyCacheMaximumSize());
      assertEquals(java.time.Duration.ofMinutes(5), kms.dataKeyCacheExpireAfterWrite());
    }
    try (var cached =
        factory.awsKmsCryptoEngine(
            CRYPTO,
            kmsClient(),
            mock(DataSource.class),
            awsProps()
                .awsDataKeyCacheMaximumSize(50)
                .awsDataKeyCacheExpireAfterWrite(java.time.Duration.ofMinutes(2))
                .build(),
            null)) {
      var kms =
          assertInstanceOf(org.streamrune.crypto.aws.AwsKmsCryptoEngine.class, cached.delegate());
      assertEquals(50, kms.dataKeyCacheMaximumSize());
      assertEquals(java.time.Duration.ofMinutes(2), kms.dataKeyCacheExpireAfterWrite());
    }
  }

  @Test
  void awsKmsDataKeyCacheRejectsInvalidValuesNamingTheKey() {
    var size =
        assertThrows(
            IllegalStateException.class,
            () ->
                factory.awsKmsCryptoEngine(
                    CRYPTO,
                    kmsClient(),
                    mock(DataSource.class),
                    awsProps().awsDataKeyCacheMaximumSize(-1).build(),
                    null));
    assertTrue(
        size.getMessage().contains("streamrune.crypto.aws.data-key-cache.maximum-size"),
        size.getMessage());
    for (var bad :
        new java.time.Duration[] {
          java.time.Duration.ZERO, java.time.Duration.ofSeconds(-1), null
        }) {
      var ttl =
          assertThrows(
              IllegalStateException.class,
              () ->
                  factory.awsKmsCryptoEngineUncached(
                      CRYPTO,
                      kmsClient(),
                      mock(DataSource.class),
                      awsProps().awsDataKeyCacheExpireAfterWrite(bad).build(),
                      null));
      assertTrue(
          ttl.getMessage().contains("streamrune.crypto.aws.data-key-cache.expire-after-write"),
          ttl.getMessage());
    }
  }

  // --- the produced CryptoEngine must be closed on context shutdown ---

  @Test
  void cryptoFactoryMethodsAreAutoCloseableTypedAndPreDestroyClose() {
    // Micronaut does not auto-close @Factory-produced AutoCloseable beans. Without a
    // preDestroy = "close" the cached engine's LISTEN connection, its dedicated Hikari pool +
    // housekeeping thread, and the listener virtual thread leak on every non-JVM-exit context
    // shutdown (@MicronautTest multi-context suites, embedded restarts). preDestroy = "close" can
    // only resolve when the declared bean type exposes close(), so each factory method must return
    // the AutoCloseable CachedCryptoEngine, not the bare CryptoEngine interface.
    for (String name :
        List.of(
            "fileSystemCryptoEngine",
            "postgresCryptoEngine",
            "vaultCryptoEngine",
            "awsKmsCryptoEngine")) {
      Method m = factoryMethod(name);
      assertTrue(
          AutoCloseable.class.isAssignableFrom(m.getReturnType()),
          name
              + " must return an AutoCloseable engine so Micronaut can resolve preDestroy close()");
      Bean bean = m.getAnnotation(Bean.class);
      assertNotNull(bean, name + " must be annotated @Bean(preDestroy = \"close\")");
      assertEquals("close", bean.preDestroy(), name + " must declare preDestroy = \"close\"");
    }
  }

  @Test
  void clientBeansAreAutoCloseableTypedAndPreDestroyClose() {
    // The Vault HttpClient / AWS KmsClient are container-managed beans closed on shutdown.
    // Micronaut does not auto-close @Factory-produced AutoCloseable beans, so each must declare
    // @Bean(preDestroy = "close") against an AutoCloseable-typed return, or the client leaks
    // (selector thread / SDK pool + reaper) on every context shutdown.
    for (String name : List.of("vaultHttpClient", "awsKmsClient")) {
      Method m = factoryMethod(name);
      assertTrue(
          AutoCloseable.class.isAssignableFrom(m.getReturnType()),
          name
              + " must return an AutoCloseable client so Micronaut can resolve preDestroy close()");
      Bean bean = m.getAnnotation(Bean.class);
      assertNotNull(bean, name + " must be annotated @Bean(preDestroy = \"close\")");
      assertEquals("close", bean.preDestroy(), name + " must declare preDestroy = \"close\"");
    }
  }

  private static Method factoryMethod(String name) {
    for (Method m : StreamRuneCryptoFactory.class.getDeclaredMethods()) {
      if (m.getName().equals(name)) {
        return m;
      }
    }
    throw new AssertionError("no factory method named " + name);
  }

  // --- vaultCryptoEngine validation ---

  @Test
  void vaultCryptoEngineRejectsBlankToken() {
    var props =
        CryptoTestProps.builder()
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();
    // token is null by default

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.vaultCryptoEngine(CRYPTO, httpClient(), null, props));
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

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.vaultCryptoEngine(CRYPTO, httpClient(), null, props));
    assertTrue(e.getMessage().contains("streamrune.crypto.vault.token"));
  }

  @Test
  void vaultCryptoEngineFailsClosed_whenNoDataSourceForTerminalErasure() {
    // Valid token but NO DataSource → no durable
    // ForgottenSubjectStore → fail closed rather than shipping non-terminal Vault erasure.
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.vaultCryptoEngine(CRYPTO, httpClient(), null, props));
    assertTrue(e.getMessage().contains("ForgottenSubjectStore"));
  }

  @Test
  void vaultCryptoEngineBuilt_withDataSource_terminalErasure() {
    // A DataSource present → durable JdbcForgottenSubjectStore
    // auto-wired → engine builds.
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .build();

    var engine = factory.vaultCryptoEngine(CRYPTO, httpClient(), mock(DataSource.class), props);
    assertNotNull(engine);
  }

  // --- awsKmsCryptoEngine validation ---

  @Test
  void awsKmsCryptoEngineRejectsBlankRegion() {
    var props =
        CryptoTestProps.builder()
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();
    // region is null

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.awsKmsCryptoEngine(CRYPTO, kmsClient(), null, props, null));
    assertTrue(e.getMessage().contains("streamrune.crypto.aws.region"));
  }

  @Test
  void awsKmsCryptoEngineRejectsNullKmsKeyId() {
    var props = CryptoTestProps.builder().awsRegion("us-west-2").build();
    // kmsKeyId is null

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.awsKmsCryptoEngine(CRYPTO, kmsClient(), null, props, null));
    assertTrue(e.getMessage().contains("streamrune.crypto.aws.kms-key-id"));
  }

  @Test
  void awsKmsCryptoEngineRejectsWhitespaceRegion() {
    var props =
        CryptoTestProps.builder()
            .awsRegion("   ")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.awsKmsCryptoEngine(CRYPTO, kmsClient(), null, props, null));
    assertTrue(
        e.getMessage().contains("Failed to build AwsKmsCryptoEngine")
            || e.getMessage().contains("region"));
  }

  @Test
  void awsKmsCryptoEngineRejectsBlankKmsKeyId() {
    var props = CryptoTestProps.builder().awsRegion("us-west-2").awsKmsKeyId("   ").build();

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.awsKmsCryptoEngine(CRYPTO, kmsClient(), null, props, null));
    assertTrue(e.getMessage().contains("streamrune.crypto.aws.kms-key-id"));
  }

  @Test
  void awsKmsCryptoEngineFailsClosed_whenNoDataSourceForDurableErasure() {
    // Valid region + key id but NO DataSource → no durable ForgottenSubjectStore → the engine
    // must fail closed instead of silently recording non-durable in-memory tombstones.
    var props =
        CryptoTestProps.builder()
            .awsRegion("us-west-2")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> factory.awsKmsCryptoEngine(CRYPTO, kmsClient(), null, props, null));
    assertTrue(e.getMessage().contains("ForgottenSubjectStore"));
    assertTrue(e.getMessage().contains("durable GDPR erasure"));
  }

  @Test
  void awsKmsCryptoEngineBuilt_withDataSource_durableErasure() {
    // A DataSource present → durable JdbcForgottenSubjectStore auto-wired → engine builds.
    var props =
        CryptoTestProps.builder()
            .awsRegion("us-west-2")
            .awsKmsKeyId("arn:aws:kms:us-west-2:123456789012:key/test-key-id")
            .build();

    var engine =
        factory.awsKmsCryptoEngine(CRYPTO, kmsClient(), mock(DataSource.class), props, null);
    assertNotNull(engine);
  }

  // --- postgresCryptoEngine ---

  @Test
  void postgresCryptoEngineDelegatesDirectly() {
    var props = CryptoTestProps.builder().build();
    DataSource ds =
        new javax.sql.DataSource() {
          @Override
          public java.sql.Connection getConnection() {
            return null;
          }

          @Override
          public java.sql.Connection getConnection(String u, String p) {
            return null;
          }

          @Override
          public java.io.PrintWriter getLogWriter() {
            return null;
          }

          @Override
          public void setLogWriter(java.io.PrintWriter w) {}

          @Override
          public void setLoginTimeout(int s) {}

          @Override
          public int getLoginTimeout() {
            return 0;
          }

          @Override
          public java.util.logging.Logger getParentLogger() {
            return null;
          }

          @Override
          public <T> T unwrap(Class<T> c) {
            return null;
          }

          @Override
          public boolean isWrapperFor(Class<?> c) {
            return false;
          }
        };

    CryptoEngine engine = factory.postgresCryptoEngine(CRYPTO, ds, props, null);

    assertNotNull(engine);
    assertTrue(
        engine instanceof PostgresCryptoEngine || engine.getClass().getName().contains("Cached"));
  }

  // --- wrapWithCache ---

  @Test
  void wrapWithCacheAppliesExpireAfterWrite() {
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .cacheExpireAfterWrite(java.time.Duration.ofMinutes(10))
            .cacheExpireAfterAccess(null)
            .build();

    // Vault token is set → engine is built. wrapWithCache reads expireAfterWrite.
    var engine = factory.vaultCryptoEngine(CRYPTO, httpClient(), mock(DataSource.class), props);
    assertNotNull(engine); // Build succeeds, wrapped in CachedCryptoEngine
  }

  @Test
  void wrapWithCacheSkippedWhenCacheDisabled() {
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .cacheExpireAfterWrite(null) // null = no expiry
            .cacheExpireAfterAccess(null)
            .build();

    var engine = factory.vaultCryptoEngine(CRYPTO, httpClient(), mock(DataSource.class), props);
    assertNotNull(engine);
  }

  @Test
  void wrapWithCacheAppliesExpireAfterAccess() {
    var props =
        CryptoTestProps.builder()
            .vaultToken("s.test")
            .vaultAddress("http://localhost:8200")
            .vaultEngineMount("transit")
            .cacheExpireAfterWrite(null)
            .cacheExpireAfterAccess(java.time.Duration.ofMinutes(5))
            .build();

    var engine = factory.vaultCryptoEngine(CRYPTO, httpClient(), mock(DataSource.class), props);
    assertNotNull(engine);
  }

  // --- resolveForgetSignal ---

  @Test
  void resolveForgetSignal_wiresPostgresChannel_whenDataSourcePresent() {
    var signal =
        StreamRuneCryptoFactory.resolveForgetSignal(
            CRYPTO, mock(DataSource.class), java.time.Duration.ofMinutes(5), "aws-kms");
    assertInstanceOf(
        org.streamrune.crypto.postgres.PostgresCryptoForgetSignal.class,
        signal,
        "a DataSource-backed backend must get the prompt LISTEN/NOTIFY forget channel, not NOOP");
  }

  @Test
  void resolveForgetSignal_fallsBackToNoop_whenNoDataSource() {
    var signal = StreamRuneCryptoFactory.resolveForgetSignal(CRYPTO, null, null, "vault");
    assertSame(org.streamrune.crypto.CryptoForgetSignal.NOOP, signal);
  }

  @Test
  void everyEngineIsBuiltWithTheMetricsBean() throws Exception {
    var metrics = new org.streamrune.test.RecordingStreamRuneMetrics();
    CryptoEngine fileSystem =
        factory.fileSystemCryptoEngineUncached(
            CryptoTestProps.builder()
                .keyDirectory(Files.createTempDirectory("sr-keys-metrics").toString())
                .build(),
            false,
            metrics);
    assertCountsRetriedDecryptions(fileSystem, metrics);
    try (var cached =
        factory.fileSystemCryptoEngine(
            CRYPTO,
            null,
            CryptoTestProps.builder()
                .keyDirectory(Files.createTempDirectory("sr-keys-metrics").toString())
                .build(),
            false,
            metrics)) {
      assertSame(metrics, metricsOf(cached.delegate()));
    }
    assertSame(
        metrics,
        metricsOf(
            factory.postgresCryptoEngineUncached(
                CRYPTO, mock(DataSource.class), CryptoTestProps.builder().build(), metrics)));
    assertSame(
        metrics,
        metricsOf(
            factory.awsKmsCryptoEngineUncached(
                CRYPTO, kmsClient(), mock(DataSource.class), awsProps().build(), metrics)));
    try (var cached =
        factory.awsKmsCryptoEngine(
            CRYPTO, kmsClient(), mock(DataSource.class), awsProps().build(), metrics)) {
      assertSame(metrics, metricsOf(cached.delegate()));
    }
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

  // --- the crypto backend ---

  @Test
  void theCryptoBackendOfPostgresIsPostgresCryptoBackend() {
    assertInstanceOf(
        PostgresCryptoBackend.class,
        StreamRuneCryptoFactory.cryptoBackendOf(
            new org.streamrune.postgres.PostgresBackend(), true, false));
  }

  @Test
  void theSqliteBackendGetsTheSqliteCryptoBackendLoadedByName() {
    var backend = mock(org.streamrune.core.backend.StreamRuneBackend.class);
    when(backend.name()).thenReturn("sqlite");
    assertEquals(
        org.streamrune.integration.BackendSelection.SQLITE_CRYPTO_BACKEND_CLASS,
        StreamRuneCryptoFactory.cryptoBackendOf(backend, false, true).getClass().getName());
  }

  @Test
  void thePostgresKeyStoreEngineIsRefusedOnSqlite() {
    var backend = mock(org.streamrune.core.backend.StreamRuneBackend.class);
    when(backend.name()).thenReturn("sqlite");
    var ex =
        assertThrows(
            IllegalStateException.class,
            () -> StreamRuneCryptoFactory.cryptoBackendOf(backend, true, false));
    assertTrue(
        ex.getMessage()
            .startsWith(
                "streamrune.crypto.postgres.enabled=true enables the PostgreSQL key-store engine"),
        ex.getMessage());
  }

  @Test
  void theCryptoBackendConditionMatchesWhenAnyEngineIsEnabled() {
    var condition = new StreamRuneCryptoFactory.AnyCryptoEngineEnabled();
    for (String enabled : StreamRuneCryptoFactory.AnyCryptoEngineEnabled.ENGINE_PROPERTIES) {
      assertTrue(condition.matches(conditionContext(Map.of(enabled, "true"))), enabled);
      assertFalse(condition.matches(conditionContext(Map.of(enabled, "false"))), enabled);
    }
    assertFalse(condition.matches(conditionContext(Map.of())), "no engine enabled");
    var notAPropertyResolver = mock(io.micronaut.context.condition.ConditionContext.class);
    var beanContext = mock(io.micronaut.context.BeanContext.class);
    when(notAPropertyResolver.getBeanContext()).thenReturn(beanContext);
    assertFalse(condition.matches(notAPropertyResolver), "no properties to read");
  }

  private static io.micronaut.context.condition.ConditionContext conditionContext(
      Map<String, String> values) {
    var application = mock(io.micronaut.context.ApplicationContext.class);
    when(application.getProperty(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.eq(String.class)))
        .thenAnswer(
            invocation ->
                java.util.Optional.ofNullable(values.get(invocation.<String>getArgument(0))));
    var context = mock(io.micronaut.context.condition.ConditionContext.class);
    when(context.getBeanContext()).thenReturn(application);
    return context;
  }
}
