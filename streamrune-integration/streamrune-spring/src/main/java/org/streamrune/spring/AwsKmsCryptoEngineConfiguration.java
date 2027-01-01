package org.streamrune.spring;

import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.lang.Nullable;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.CryptoBackend;
import org.streamrune.crypto.aws.AwsKmsCryptoEngine;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;

/** Creates the AWS KMS crypto engine when {@code streamrune.crypto.aws.enabled} is {@code true}. */
@Configuration
@ConditionalOnClass(CryptoEngine.class)
@Import(CryptoBackendConfiguration.class)
@ConditionalOnProperty(prefix = "streamrune.crypto.aws", name = "enabled", havingValue = "true")
public class AwsKmsCryptoEngineConfiguration {
  /** Creates the configuration. */
  public AwsKmsCryptoEngineConfiguration() {}

  /**
   * The framework's own KMS client, wrapped in a StreamRune-owned holder type.
   *
   * <p>This client is a bean so the container closes its connection pool and idle-connection-reaper
   * thread on shutdown. Registering it as a plain {@code @Bean KmsClient} broke every
   * AWS-integrated application that already owns a {@code KmsClient} bean the moment the operator
   * set {@code streamrune.crypto.aws.enabled=true} — a {@code NoUniqueBeanDefinitionException}, or
   * (when the app's bean was also named {@code kmsClient}, the obvious name) a {@code
   * BeanDefinitionOverrideException} that silently replaced one of the two.
   *
   * <p>Holding the client inside a type only StreamRune declares keeps the shutdown-close property
   * while keeping the framework out of by-type resolution of {@code KmsClient} entirely. See {@link
   * VaultCryptoEngineConfiguration#streamRuneVaultHttpClient()} for the full rationale, including
   * why {@code @ConditionalOnMissingBean} is the wrong direction.
   */
  @Bean
  StreamRuneKmsClient streamRuneKmsClient(StreamRuneCryptoProperties props) {
    String region = props.aws().region();
    if (region == null || region.isBlank()) {
      throw new IllegalStateException(
          "streamrune.crypto.aws.region must be set when streamrune.crypto.aws.enabled is true");
    }
    return new StreamRuneKmsClient(KmsClient.builder().region(Region.of(region)).build());
  }

  /**
   * StreamRune-owned holder for the AWS {@link KmsClient}. Package-private: it is wiring, not API.
   */
  record StreamRuneKmsClient(KmsClient client) implements AutoCloseable {
    @Override
    public void close() {
      client.close();
    }
  }

  /**
   * Builds the KMS-backed engine. AWS-KMS erasure is durable only if a persistent {@link
   * org.streamrune.crypto.ForgottenSubjectStore} is wired. When a {@link DataSource} is present, a
   * durable {@link org.streamrune.crypto.ForgottenSubjectStore} from the {@link CryptoBackend}
   * ({@code JdbcForgottenSubjectStore} on Postgres) is auto-wired so KMS erasure survives restarts
   * out of the box; when no DataSource is available, {@code build()} fails closed (no silent
   * in-memory tombstone). Requires the crypto Flyway migration ({@code forgotten_subjects} table)
   * on that DataSource's database.
   */
  // Inferred destroy method (not explicit destroyMethod = "close"). Cache enabled → the bean
  // is an AutoCloseable CachedCryptoEngine and is still closed on shutdown; cache.enabled=false →
  // the bare AwsKmsCryptoEngine has no close() and inference skips it (an explicit
  // destroyMethod = "close" would fail bean creation with "Invalid destruction signature").
  @Bean
  CryptoEngine awsKmsCryptoEngine(
      StreamRuneKmsClient kmsClient,
      @Nullable DataSource dataSource,
      StreamRuneCryptoProperties props,
      @Nullable StreamRuneMetrics metrics,
      CryptoBackend cryptoBackend) {
    String kmsKeyId = props.aws().kmsKeyId();
    if (kmsKeyId == null || kmsKeyId.isBlank()) {
      throw new IllegalStateException(
          "streamrune.crypto.aws.kms-key-id must be set when streamrune.crypto.aws.enabled is true");
    }
    var cacheProps = props.cache();
    var dataKeyCache = props.aws().dataKeyCache();
    // Validated whether or not the cache is on, as on Quarkus and Micronaut.
    int dataKeyCacheMaximumSize =
        requireNotNegative(
            dataKeyCache.maximumSize(), "streamrune.crypto.aws.data-key-cache.maximum-size");
    var builder =
        AwsKmsCryptoEngine.builder()
            .kmsClient(kmsClient.client())
            .kmsKeyId(kmsKeyId)
            // Counts discarded encryptions and retried decryptions; NOOP without a metrics bean.
            .metrics(metrics != null ? metrics : StreamRuneMetrics.NOOP)
            .dataKeyCacheExpireAfterWrite(
                requirePositive(
                    dataKeyCache.expireAfterWrite(),
                    "streamrune.crypto.aws.data-key-cache.expire-after-write"))
            // streamrune.crypto.cache.enabled=false is the no-cache posture: neither decrypted
            // plaintext nor plaintext data keys are kept in heap.
            .dataKeyCacheMaximumSize(cacheProps.enabled() ? dataKeyCacheMaximumSize : 0);
    if (dataSource != null) {
      builder.forgottenSubjectStore(cryptoBackend.forgottenSubjects(dataSource));
    }
    // No DataSource → no durable store → build() fails closed rather than silently recording
    // in-memory tombstones that would resurrect erased PII on restart.
    var delegate = builder.build();

    // Honor streamrune.crypto.cache.enabled=false (parity with Quarkus) — return the bare
    // engine, its data-key cache off, so no decrypted PII and no data key is retained in heap (the
    // deliberate no-cache GDPR posture).
    if (!cacheProps.enabled()) {
      return delegate;
    }
    // The DataSource that backs the durable tombstone store
    // also wires the LISTEN/NOTIFY forget channel, so a deleteKey on any replica promptly evicts
    // the forgotten subject's cached plaintext on every peer (not just via the write-TTL ceiling).
    return CachedCryptoEngine.builder()
        .delegate(delegate)
        .maximumSize(cacheProps.maximumSize())
        .expireAfterWrite(cacheProps.expireAfterWrite())
        .expireAfterAccess(cacheProps.expireAfterAccess())
        .forgetSignal(
            SpringCryptoForgetSignals.resolve(
                cryptoBackend, dataSource, cacheProps.expireAfterWrite(), "aws-kms"))
        .build();
  }

  private static int requireNotNegative(int value, String key) {
    if (value < 0) {
      throw new IllegalStateException(
          key + " must be 0 or more (0 disables the data-key cache), got " + value);
    }
    return value;
  }

  private static java.time.Duration requirePositive(java.time.Duration value, String key) {
    if (value == null || value.isZero() || value.isNegative()) {
      throw new IllegalStateException(key + " must be a positive duration, got " + value);
    }
    return value;
  }
}
