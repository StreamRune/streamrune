package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.inject.Disposes;
import java.net.http.HttpClient;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.CachedCryptoEngine;
import software.amazon.awssdk.services.kms.KmsClient;

/**
 * Tests for {@link StreamRuneCryptoProducers}. Properties are bound through a real SmallRyeConfig
 * ({@link TestProperties#crypto}), so these tests exercise the documented {@code
 * streamrune.crypto.*} keys end to end.
 */
class StreamRuneCryptoProducersTest {

  private final StreamRuneCryptoProducers producers = new StreamRuneCryptoProducers();

  private static StreamRuneQuarkusCryptoProperties props(Map<String, String> overrides) {
    return TestProperties.crypto(overrides);
  }

  private static Map<String, String> vaultEnabled(Map<String, String> extra) {
    var map = new HashMap<String, String>();
    map.put("streamrune.crypto.vault.enabled", "true");
    map.putAll(extra);
    return map;
  }

  private static Map<String, String> awsEnabled(Map<String, String> extra) {
    var map = new HashMap<String, String>();
    map.put("streamrune.crypto.aws.enabled", "true");
    map.putAll(extra);
    return map;
  }

  // --- build-property gates must match the documented config keys ---

  /**
   * The gates live on the nested producer CLASSES, not on the producer methods. Arc consults
   * {@code @VetoedProducer} — what a false {@code @IfBuildProperty} becomes — only where it
   * collects producers; the loop that collects {@code @Disposes} methods never looks at it. A
   * method-level gate therefore deletes a producer and keeps its disposer, and Arc fails
   * augmentation. A class-level gate takes both, because a vetoed class stops being a bean class
   * before any of its methods are examined. Pinned end-to-end against a real Arc container in
   * {@code QuarkusConditionalDisposerTest}; pinned here so the intent is stated where the
   * annotation is read.
   */
  @Test
  void buildPropertyGatesLiveOnTheProducerClassesAndMatchDocumentedKeys() {
    assertClassGate(
        StreamRuneCryptoProducers.FileSystemCryptoProducer.class,
        "streamrune.crypto.filesystem.enabled");
    assertClassGate(
        StreamRuneCryptoProducers.PostgresCryptoProducer.class,
        "streamrune.crypto.postgres.enabled");
    assertClassGate(
        StreamRuneCryptoProducers.VaultCryptoProducer.class, "streamrune.crypto.vault.enabled");
    assertClassGate(
        StreamRuneCryptoProducers.AwsKmsCryptoProducer.class, "streamrune.crypto.aws.enabled");
  }

  private static void assertClassGate(Class<?> producerClass, String expectedKey) {
    var gate = producerClass.getAnnotation(IfBuildProperty.class);
    assertNotNull(gate, producerClass.getSimpleName() + " must be gated by @IfBuildProperty");
    assertEquals(expectedKey, gate.name());
    assertEquals("true", gate.stringValue());
    assertFalse(gate.enableIfMissing());
  }

  /**
   * The other half of the same invariant: no producer method may carry its own gate, because that
   * is exactly the shape that can outlive — or be outlived by — its disposer.
   */
  @Test
  void noProducerMethodCarriesItsOwnBuildPropertyGate() {
    for (Class<?> producerClass : StreamRuneCryptoProducers.class.getDeclaredClasses()) {
      for (var method : producerClass.getDeclaredMethods()) {
        if (method.isAnnotationPresent(jakarta.enterprise.inject.Produces.class)) {
          assertNull(
              method.getAnnotation(IfBuildProperty.class),
              producerClass.getSimpleName()
                  + "#"
                  + method.getName()
                  + " must be gated by its declaring class, not by a method-level"
                  + " @IfBuildProperty that its disposer cannot follow");
        }
      }
    }
  }

  // --- fileSystemCryptoEngine ---

  @Test
  void fileSystemCryptoEngineBuilt_cachedByDefault() {
    var engine =
        producers.buildFileSystemCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(
                Map.of(
                    "streamrune.crypto.filesystem.enabled", "true",
                    "streamrune.crypto.filesystem.key-directory", "/var/lib/streamrune/keys")),
            org.streamrune.core.StreamRuneMetrics.NOOP);
    assertNotNull(engine);
    assertInstanceOf(CachedCryptoEngine.class, engine);
  }

  @Test
  void fileSystemCryptoEngineBuilt_uncachedWhenCacheDisabled() {
    var engine =
        producers.buildFileSystemCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(
                Map.of(
                    "streamrune.crypto.filesystem.enabled", "true",
                    "streamrune.crypto.cache.enabled", "false")),
            org.streamrune.core.StreamRuneMetrics.NOOP);
    assertNotNull(engine);
    assertFalse(engine instanceof CachedCryptoEngine);
  }

  @Test
  void fileSystemCryptoEngineBuilt_withExpiryConfig() {
    var engine =
        producers.buildFileSystemCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(
                Map.of(
                    "streamrune.crypto.filesystem.enabled", "true",
                    "streamrune.crypto.cache.expire-after-write", "PT30M",
                    "streamrune.crypto.cache.expire-after-access", "PT10M")),
            org.streamrune.core.StreamRuneMetrics.NOOP);
    assertNotNull(engine);
    assertInstanceOf(CachedCryptoEngine.class, engine);
  }

  /**
   * In a Quarkus application an empty {@code expire-after-access} is no access expiry, as when the
   * key is absent: the engine is built and its entries expire by write age only.
   */
  @Test
  void fileSystemCryptoEngineBuilt_anEmptyAccessExpiryInAQuarkusApplicationIsNone() {
    var crypto =
        new io.smallrye.config.SmallRyeConfigBuilder()
            .withMapping(StreamRuneQuarkusCryptoProperties.class)
            .withConverter(
                java.time.Duration.class,
                100,
                new io.quarkus.runtime.configuration.DurationConverter())
            .withSources(
                new io.smallrye.config.PropertiesConfigSource(
                    Map.of(
                        "streamrune.crypto.filesystem.enabled", "true",
                        "streamrune.crypto.cache.expire-after-access", "  "),
                    "quarkus-application",
                    1000))
            .build()
            .getConfigMapping(StreamRuneQuarkusCryptoProperties.class);
    assertTrue(crypto.cache().expireAfterAccess().isEmpty());
    var engine =
        producers.buildFileSystemCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            crypto,
            org.streamrune.core.StreamRuneMetrics.NOOP);
    assertInstanceOf(CachedCryptoEngine.class, engine);
  }

  @Test
  void fileSystemCryptoEngineThrows_whenRuntimeDisabledAfterBuildTimeEnabled() {
    // The bean only exists because the key was true at build time; flipping it to
    // false at runtime must fail fast, not produce a broken null engine.
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildFileSystemCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(Map.of()),
                    org.streamrune.core.StreamRuneMetrics.NOOP));
    assertTrue(ex.getMessage().contains("streamrune.crypto.filesystem.enabled"));
  }

  // --- postgresCryptoEngine ---

  @Test
  void postgresCryptoEngineBuilt() {
    var engine =
        producers.buildPostgresCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(Map.of("streamrune.crypto.postgres.enabled", "true")),
            org.streamrune.core.StreamRuneMetrics.NOOP);
    assertNotNull(engine);
    assertInstanceOf(CachedCryptoEngine.class, engine);
  }

  /** The key-store engine and the forget signal are the crypto backend's. */
  @Test
  void postgresCryptoEngineTakesItsEngineAndSignalFromTheCryptoBackend() {
    var cryptoBackend = mock(org.streamrune.crypto.CryptoBackend.class);
    var keyStore = mock(org.streamrune.core.crypto.CryptoEngine.class);
    var signal = mock(org.streamrune.crypto.CryptoForgetSignal.class);
    var dataSource = mock(DataSource.class);
    var metrics = mock(org.streamrune.core.StreamRuneMetrics.class);
    when(cryptoBackend.keyStoreEngine(
            org.mockito.ArgumentMatchers.same(dataSource), org.mockito.ArgumentMatchers.any()))
        .thenReturn(keyStore);
    when(cryptoBackend.forgetSignal(dataSource)).thenReturn(signal);

    var engine =
        producers.buildPostgresCryptoEngine(
            cryptoBackend,
            dataSource,
            props(
                Map.of(
                    "streamrune.crypto.postgres.enabled", "true",
                    "streamrune.crypto.postgres.table-name", "tenant_keys")),
            metrics);

    assertSame(keyStore, ((CachedCryptoEngine) engine).delegate());
    verify(cryptoBackend)
        .keyStoreEngine(
            dataSource,
            new org.streamrune.crypto.CryptoBackend.KeyStoreEngineSettings("tenant_keys", metrics));
    verify(cryptoBackend).forgetSignal(dataSource);
  }

  @Test
  void postgresCryptoEngineThrows_whenRuntimeDisabled() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildPostgresCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(Map.of()),
                    org.streamrune.core.StreamRuneMetrics.NOOP));
    assertTrue(ex.getMessage().contains("streamrune.crypto.postgres.enabled"));
  }

  // --- vaultCryptoEngine ---

  @Test
  void vaultCryptoEngineBuilt_withToken() {
    var engine =
        producers.buildVaultCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(vaultEnabled(Map.of("streamrune.crypto.vault.token", "s.test"))));
    assertNotNull(engine);
    assertInstanceOf(CachedCryptoEngine.class, engine);
  }

  @Test
  void vaultCryptoEngineBuilt_uncachedWhenCacheDisabled() {
    var engine =
        producers.buildVaultCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(
                vaultEnabled(
                    Map.of(
                        "streamrune.crypto.vault.token", "s.test",
                        "streamrune.crypto.cache.enabled", "false"))));
    assertNotNull(engine);
    assertFalse(engine instanceof CachedCryptoEngine);
  }

  @Test
  void vaultCryptoEngineFailsFast_whenTokenMissing() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildVaultCryptoEngine(
                    TestBackends.CRYPTO, mock(DataSource.class), props(vaultEnabled(Map.of()))));
    assertTrue(ex.getMessage().contains("streamrune.crypto.vault.token"));
  }

  @Test
  void vaultCryptoEngineFailsFast_whenTokenBlank() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildVaultCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(vaultEnabled(Map.of("streamrune.crypto.vault.token", "  ")))));
    assertTrue(ex.getMessage().contains("streamrune.crypto.vault.token"));
  }

  @Test
  void vaultCryptoEngineThrows_whenRuntimeDisabled() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildVaultCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(Map.of("streamrune.crypto.vault.token", "s.test"))));
    assertTrue(ex.getMessage().contains("streamrune.crypto.vault.enabled"));
  }

  @Test
  void vaultCryptoEngineFailsClosed_whenNoDataSourceForTerminalErasure() {
    // Valid config but NO DataSource → no durable
    // ForgottenSubjectStore → fail closed rather than shipping non-terminal Vault erasure (build()
    // throws, rewrapped here).
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildVaultCryptoEngine(
                    TestBackends.CRYPTO,
                    null,
                    props(vaultEnabled(Map.of("streamrune.crypto.vault.token", "s.test")))));
    assertTrue(ex.getMessage().contains("Failed to build VaultCryptoEngine"));
    assertTrue(ex.getCause().getMessage().contains("ForgottenSubjectStore"));
  }

  // --- awsKmsCryptoEngine ---

  @Test
  void awsKmsCryptoEngineBuilt_withRegionAndKeyId_andDataSource_durableErasure() {
    // A DataSource present → durable JdbcForgottenSubjectStore auto-wired → engine builds.
    var engine =
        producers.buildAwsKmsCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(
                awsEnabled(
                    Map.of(
                        "streamrune.crypto.aws.region", "us-west-2",
                        "streamrune.crypto.aws.kms-key-id",
                            "arn:aws:kms:us-west-2:123456789012:key/test-key-id"))),
            org.streamrune.core.StreamRuneMetrics.NOOP);
    assertNotNull(engine);
    assertInstanceOf(CachedCryptoEngine.class, engine);
  }

  @Test
  void awsKmsCryptoEngineBuilt_uncachedWhenCacheDisabled() {
    var engine =
        producers.buildAwsKmsCryptoEngine(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            props(
                awsEnabled(
                    Map.of(
                        "streamrune.crypto.aws.region", "us-west-2",
                        "streamrune.crypto.aws.kms-key-id", "key-1",
                        "streamrune.crypto.cache.enabled", "false"))),
            org.streamrune.core.StreamRuneMetrics.NOOP);
    assertNotNull(engine);
    assertFalse(engine instanceof CachedCryptoEngine);
  }

  private CryptoEngine awsEngine(Map<String, String> extra) {
    var map = new HashMap<String, String>();
    map.put("streamrune.crypto.aws.region", "us-west-2");
    map.put("streamrune.crypto.aws.kms-key-id", "key-1");
    map.putAll(extra);
    return producers.buildAwsKmsCryptoEngine(
        TestBackends.CRYPTO,
        mock(KmsClient.class),
        mock(DataSource.class),
        props(awsEnabled(map)),
        org.streamrune.core.StreamRuneMetrics.NOOP);
  }

  @Test
  void awsKmsDataKeyCacheIsOffWhenTheCryptoCacheIsDisabled() {
    // streamrune.crypto.cache.enabled=false is the no-cache posture: no plaintext and no data key
    // in heap, whatever the data-key cache size says.
    var engine =
        awsEngine(
            Map.of(
                "streamrune.crypto.cache.enabled", "false",
                "streamrune.crypto.aws.data-key-cache.maximum-size", "500"));
    var kms = assertInstanceOf(org.streamrune.crypto.aws.AwsKmsCryptoEngine.class, engine);
    assertEquals(0, kms.dataKeyCacheMaximumSize());
  }

  @Test
  void awsKmsDataKeyCacheTakesItsDefaultsAndItsTunedValues() throws Exception {
    try (var cached = (CachedCryptoEngine) awsEngine(Map.of())) {
      var kms =
          assertInstanceOf(org.streamrune.crypto.aws.AwsKmsCryptoEngine.class, cached.delegate());
      assertEquals(1_000, kms.dataKeyCacheMaximumSize());
      assertEquals(java.time.Duration.ofMinutes(5), kms.dataKeyCacheExpireAfterWrite());
    }
    try (var cached =
        (CachedCryptoEngine)
            awsEngine(
                Map.of(
                    "streamrune.crypto.aws.data-key-cache.maximum-size", "50",
                    "streamrune.crypto.aws.data-key-cache.expire-after-write", "PT2M"))) {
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
            () -> awsEngine(Map.of("streamrune.crypto.aws.data-key-cache.maximum-size", "-1")));
    assertTrue(
        size.getMessage().contains("streamrune.crypto.aws.data-key-cache.maximum-size"),
        size.getMessage());
    // A data key cached for no time, or for a negative one, is a configuration error.
    for (String bad : new String[] {"PT0S", "PT-1S"}) {
      var ttl =
          assertThrows(
              IllegalStateException.class,
              () ->
                  awsEngine(Map.of("streamrune.crypto.aws.data-key-cache.expire-after-write", bad)),
              bad);
      assertTrue(
          ttl.getMessage().contains("streamrune.crypto.aws.data-key-cache.expire-after-write"),
          ttl.getMessage());
    }
  }

  @Test
  void awsKmsCryptoEngineFailsClosed_whenNoDataSourceForDurableErasure() {
    // Valid config but NO DataSource → no durable ForgottenSubjectStore → fail closed rather
    // than silently recording non-durable in-memory tombstones (build() throws, rewrapped here).
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildAwsKmsCryptoEngine(
                    TestBackends.CRYPTO,
                    null,
                    props(
                        awsEnabled(
                            Map.of(
                                "streamrune.crypto.aws.region", "us-west-2",
                                "streamrune.crypto.aws.kms-key-id", "key-1"))),
                    org.streamrune.core.StreamRuneMetrics.NOOP));
    assertTrue(ex.getMessage().contains("Failed to build AwsKmsCryptoEngine"));
    assertTrue(ex.getCause().getMessage().contains("ForgottenSubjectStore"));
    assertTrue(ex.getCause().getMessage().contains("durable GDPR erasure"));
  }

  @Test
  void awsKmsCryptoEngineFailsFast_whenRegionMissing() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildAwsKmsCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(awsEnabled(Map.of("streamrune.crypto.aws.kms-key-id", "key-1"))),
                    org.streamrune.core.StreamRuneMetrics.NOOP));
    assertTrue(ex.getMessage().contains("streamrune.crypto.aws.region"));
  }

  @Test
  void awsKmsCryptoEngineFailsFast_whenKmsKeyIdMissing() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildAwsKmsCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(awsEnabled(Map.of("streamrune.crypto.aws.region", "us-west-2"))),
                    org.streamrune.core.StreamRuneMetrics.NOOP));
    assertTrue(ex.getMessage().contains("streamrune.crypto.aws.kms-key-id"));
  }

  @Test
  void awsKmsCryptoEngineFailsFast_whenKmsKeyIdBlank() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildAwsKmsCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(
                        awsEnabled(
                            Map.of(
                                "streamrune.crypto.aws.region", "us-west-2",
                                "streamrune.crypto.aws.kms-key-id", "  "))),
                    org.streamrune.core.StreamRuneMetrics.NOOP));
    assertTrue(ex.getMessage().contains("streamrune.crypto.aws.kms-key-id"));
  }

  @Test
  void awsKmsCryptoEngineThrows_whenRuntimeDisabled() {
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                producers.buildAwsKmsCryptoEngine(
                    TestBackends.CRYPTO,
                    mock(DataSource.class),
                    props(
                        Map.of(
                            "streamrune.crypto.aws.region", "us-west-2",
                            "streamrune.crypto.aws.kms-key-id", "key-1")),
                    org.streamrune.core.StreamRuneMetrics.NOOP));
    assertTrue(ex.getMessage().contains("streamrune.crypto.aws.enabled"));
  }

  // --- disposer: the produced CryptoEngine must be closed on context shutdown ---

  /**
   * CDI/Arc disposes a {@code @Produces} bean only via a matching {@code @Disposes} method. Without
   * one the CachedCryptoEngine's LISTEN connection, its dedicated Hikari pool + housekeeping
   * thread, and the listener virtual thread leak on every non-JVM-exit context shutdown (dev-mode
   * reload, multi-context test suites).
   *
   * <p>Every backend declares its own, in the same class as its producer — that co-location is what
   * makes the class-level gate able to remove both at once.
   */
  @Test
  void everyBackendDeclaresItsOwnEngineDisposer() throws Exception {
    for (Class<?> producerClass :
        List.of(
            StreamRuneCryptoProducers.FileSystemCryptoProducer.class,
            StreamRuneCryptoProducers.PostgresCryptoProducer.class,
            StreamRuneCryptoProducers.VaultCryptoProducer.class,
            StreamRuneCryptoProducers.AwsKmsCryptoProducer.class)) {
      var m = producerClass.getDeclaredMethod("disposeCryptoEngine", CryptoEngine.class);
      assertTrue(
          Arrays.stream(m.getParameterAnnotations()[0])
              .anyMatch(a -> a.annotationType() == Disposes.class),
          producerClass.getSimpleName()
              + "#disposeCryptoEngine's CryptoEngine parameter must be @Disposes so Arc invokes"
              + " it");
    }
  }

  @Test
  void disposerClosesAnAutoCloseableEngine() {
    // The produced engine is a CachedCryptoEngine (AutoCloseable); close() releases the forget
    // signal's LISTEN connection/pool/thread. The disposer must invoke it.
    CryptoEngine engine =
        mock(CryptoEngine.class, withSettings().extraInterfaces(AutoCloseable.class));

    StreamRuneCryptoProducers.closeEngine(engine);

    try {
      verify((AutoCloseable) engine).close();
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  @Test
  void disposerToleratesANonAutoCloseableEngine() {
    // An uncached (cache-disabled) engine may not be AutoCloseable; disposing it must be a no-op,
    // never a failure.
    CryptoEngine engine = mock(CryptoEngine.class);
    assertDoesNotThrow(() -> StreamRuneCryptoProducers.closeEngine(engine));
  }

  // --- the inline-built Vault HttpClient / AWS KmsClient must be container-closed ---

  @Test
  void vaultHttpClientDisposer_isDisposes_andClosesTheClient() throws Exception {
    // The Vault HttpClient is a container-managed bean (parity with Spring's vaultHttpClient
    // bean); Arc closes it on shutdown via the @Disposes method, instead of leaking a selector
    // thread + connection pool per dev-mode reload / @QuarkusTest context.
    var m =
        StreamRuneCryptoProducers.VaultCryptoProducer.class.getDeclaredMethod(
            "closeVaultHttpClient", StreamRuneCryptoProducers.StreamRuneVaultHttpClient.class);
    assertTrue(
        Arrays.stream(m.getParameterAnnotations()[0])
            .anyMatch(a -> a.annotationType() == Disposes.class),
        "closeVaultHttpClient's HttpClient parameter must be @Disposes so Arc closes the client");
    m.setAccessible(true);
    HttpClient client = mock(HttpClient.class);

    m.invoke(
        new StreamRuneCryptoProducers.VaultCryptoProducer(),
        new StreamRuneCryptoProducers.StreamRuneVaultHttpClient(client));

    verify(client).close();
  }

  @Test
  void awsKmsClientDisposer_isDisposes_andClosesTheClient() throws Exception {
    // The AWS KmsClient is a container-managed bean (parity with Spring's kmsClient bean);
    // Arc closes it on shutdown, instead of leaking the SDK's connection pool + reaper thread.
    var m =
        StreamRuneCryptoProducers.AwsKmsCryptoProducer.class.getDeclaredMethod(
            "closeAwsKmsClient", StreamRuneCryptoProducers.StreamRuneKmsClient.class);
    assertTrue(
        Arrays.stream(m.getParameterAnnotations()[0])
            .anyMatch(a -> a.annotationType() == Disposes.class),
        "closeAwsKmsClient's KmsClient parameter must be @Disposes so Arc closes the client");
    m.setAccessible(true);
    KmsClient client = mock(KmsClient.class);

    m.invoke(
        new StreamRuneCryptoProducers.AwsKmsCryptoProducer(),
        new StreamRuneCryptoProducers.StreamRuneKmsClient(client));

    verify(client).close();
  }

  // --- resolveForgetSignal ---

  @Test
  void resolveForgetSignal_wiresPostgresChannel_whenDataSourcePresent() {
    var signal =
        StreamRuneCryptoProducers.resolveForgetSignal(
            TestBackends.CRYPTO,
            mock(DataSource.class),
            java.time.Duration.ofMinutes(5),
            "aws-kms");
    assertInstanceOf(
        org.streamrune.crypto.postgres.PostgresCryptoForgetSignal.class,
        signal,
        "a DataSource-backed backend must get the prompt LISTEN/NOTIFY forget channel, not NOOP");
  }

  @Test
  void resolveForgetSignal_fallsBackToNoop_whenNoDataSource() {
    var signal =
        StreamRuneCryptoProducers.resolveForgetSignal(
            TestBackends.CRYPTO, null, CachedCryptoEngine.DEFAULT_EXPIRE_AFTER_WRITE, "vault");
    assertSame(org.streamrune.crypto.CryptoForgetSignal.NOOP, signal);
  }

  @Test
  void everyEngineIsBuiltWithTheMetricsBean() throws Exception {
    var metrics = new org.streamrune.test.RecordingStreamRuneMetrics();
    CryptoEngine fileSystem =
        producers.buildFileSystemCryptoEngine(
            TestBackends.CRYPTO,
            null,
            props(
                Map.of(
                    "streamrune.crypto.filesystem.enabled", "true",
                    "streamrune.crypto.filesystem.key-directory",
                        java.nio.file.Files.createTempDirectory("sr-keys-metrics").toString(),
                    "streamrune.crypto.cache.enabled", "false")),
            metrics);
    assertCountsRetriedDecryptions(fileSystem, metrics);
    assertSame(
        metrics,
        metricsOf(
            producers.buildPostgresCryptoEngine(
                TestBackends.CRYPTO,
                mock(DataSource.class),
                props(
                    Map.of(
                        "streamrune.crypto.postgres.enabled", "true",
                        "streamrune.crypto.cache.enabled", "false")),
                metrics)));
    assertSame(
        metrics,
        metricsOf(
            producers.buildAwsKmsCryptoEngine(
                TestBackends.CRYPTO,
                mock(KmsClient.class),
                mock(DataSource.class),
                props(
                    awsEnabled(
                        Map.of(
                            "streamrune.crypto.aws.region", "us-west-2",
                            "streamrune.crypto.aws.kms-key-id", "key-1",
                            "streamrune.crypto.cache.enabled", "false"))),
                metrics)));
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

  // ---- the crypto backend follows the storage backend -----------------------------------------

  @Test
  void thePostgresBackendsCryptoBackendIsThePostgresOne() {
    assertTrue(
        StreamRuneCryptoProducers.cryptoBackendOf(
                new org.streamrune.postgres.PostgresBackend(), TestProperties.crypto(Map.of()))
            instanceof org.streamrune.crypto.postgres.PostgresCryptoBackend);
  }

  @Test
  void aBackendIsGivenTheCryptoBackendOfItsName_notOfItsClass() {
    org.streamrune.core.backend.StreamRuneBackend wrapped =
        new org.streamrune.core.backend.StreamRuneBackend() {
          @Override
          public String name() {
            return "postgres";
          }

          @Override
          public void verify(javax.sql.DataSource dataSource) {}

          @Override
          public org.streamrune.core.backend.BackendStores open(
              org.streamrune.core.backend.BackendContext context) {
            throw new UnsupportedOperationException();
          }
        };
    assertTrue(
        StreamRuneCryptoProducers.cryptoBackendOf(wrapped, TestProperties.crypto(Map.of()))
            instanceof org.streamrune.crypto.postgres.PostgresCryptoBackend);
  }
}
