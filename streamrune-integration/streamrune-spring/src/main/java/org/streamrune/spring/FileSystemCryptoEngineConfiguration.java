package org.streamrune.spring;

import java.nio.file.Path;
import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.CryptoBackend;
import org.streamrune.crypto.filesystem.FileSystemCryptoEngine;
import org.streamrune.integration.KeyStoreRequirement;

/**
 * Creates the file-system crypto engine when {@code streamrune.crypto.filesystem.enabled} is {@code
 * true}.
 */
@Configuration
@ConditionalOnClass(CryptoEngine.class)
@Import(CryptoBackendConfiguration.class)
@ConditionalOnProperty(
    prefix = "streamrune.crypto.filesystem",
    name = "enabled",
    havingValue = "true")
public class FileSystemCryptoEngineConfiguration {
  /** Creates the configuration. */
  public FileSystemCryptoEngineConfiguration() {}

  // Inferred destroy method (not an explicit destroyMethod = "close"). When the cache is
  // enabled the bean is an AutoCloseable CachedCryptoEngine, so Spring still closes it on shutdown;
  // when cache.enabled=false the bare FileSystemCryptoEngine has no close() and inference simply
  // skips it — an explicit destroyMethod = "close" would fail bean creation with "Invalid
  // destruction signature".
  @Bean
  CryptoEngine fileSystemCryptoEngine(
      @Nullable DataSource dataSource,
      StreamRuneCryptoProperties props,
      @Nullable StreamRuneMetrics metrics,
      CryptoBackend cryptoBackend,
      Environment environment) {
    String keyDirectory = props.filesystem().keyDirectory();
    if (keyDirectory == null || keyDirectory.isBlank()) {
      throw new IllegalStateException(
          "streamrune.crypto.filesystem.key-directory must be set when streamrune.crypto.filesystem.enabled is true");
    }
    // Read by name, not bound as a component of StreamRuneCryptoProperties.FileSystem, whose
    // constructor is public. The configuration validator holds its spelling to true or false.
    boolean requireExistingStore =
        environment.getProperty(KeyStoreRequirement.PROPERTY, Boolean.class, false);
    // The metrics count discarded encryptions and retried decryptions; NOOP without a bean.
    var delegate =
        KeyStoreRequirement.build(
            requireExistingStore,
            () ->
                FileSystemCryptoEngine.builder()
                    .keyDirectory(Path.of(keyDirectory))
                    .requireExistingKeyStore(requireExistingStore)
                    .metrics(metrics != null ? metrics : StreamRuneMetrics.NOOP)
                    .build());

    var cacheProps = props.cache();
    // Honor streamrune.crypto.cache.enabled=false (parity with Quarkus) — return the bare
    // engine so no decrypted PII is retained in heap (the deliberate no-cache GDPR posture).
    if (!cacheProps.enabled()) {
      return delegate;
    }
    // Even the filesystem backend (whose own key tombstone is node-local)
    // needs cross-replica cache eviction on a shared read model. Wire the LISTEN/NOTIFY forget
    // channel when a DataSource is present; else NOOP + a startup WARN naming the write-TTL
    // ceiling.
    return CachedCryptoEngine.builder()
        .delegate(delegate)
        .maximumSize(cacheProps.maximumSize())
        .expireAfterWrite(cacheProps.expireAfterWrite())
        .expireAfterAccess(cacheProps.expireAfterAccess())
        .forgetSignal(
            SpringCryptoForgetSignals.resolve(
                cryptoBackend, dataSource, cacheProps.expireAfterWrite(), "filesystem"))
        .build();
  }
}
