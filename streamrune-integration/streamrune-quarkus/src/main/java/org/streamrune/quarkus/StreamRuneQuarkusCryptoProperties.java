package org.streamrune.quarkus;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithConverter;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;
import java.time.Duration;
import java.util.Optional;

/**
 * Configuration properties for StreamRune crypto engine auto-configuration in Quarkus applications.
 *
 * <p>Maps to the {@code streamrune.crypto.} configuration prefix. Each backing-engine section is
 * gated by an {@code enabled} flag — set to {@code true} to activate that engine.
 */
@ConfigMapping(prefix = "streamrune.crypto")
public interface StreamRuneQuarkusCryptoProperties {

  /**
   * File-system backing store config (stores keys as files on disk).
   *
   * @return the file-system engine settings
   */
  FileSystemConfig filesystem();

  /**
   * PostgreSQL backing store config (stores keys in a database table).
   *
   * @return the PostgreSQL engine settings
   */
  PostgresConfig postgres();

  /**
   * SQLite backing store config (stores keys in the application's SQLite database).
   *
   * @return the SQLite engine settings
   */
  SqliteConfig sqlite();

  /**
   * HashiCorp Vault backing store config (uses Vault Transit engine).
   *
   * @return the Vault engine settings
   */
  VaultConfig vault();

  /**
   * AWS KMS backing store config (uses AWS KMS for key management).
   *
   * @return the AWS KMS engine settings
   */
  AwsConfig aws();

  /**
   * Shared caching config applied to whichever engine is active.
   *
   * @return the settings of the cache over the active engine
   */
  CacheConfig cache();

  /** File-system engine configuration. */
  interface FileSystemConfig {
    /**
     * Whether the file-system engine is active.
     *
     * @return {@code true} to activate the file-system engine. Default {@code false}
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * Directory in which per-subject AES-256 keys are stored. Key: {@code
     * streamrune.crypto.filesystem.key-directory}, shared with the Spring and Micronaut
     * integrations.
     *
     * @return the directory of the per-subject keys. Default {@code /var/lib/streamrune/keys}
     */
    @WithDefault("/var/lib/streamrune/keys")
    String keyDirectory();

    /**
     * Whether the application starts only when {@link #keyDirectory()} holds a key store. Key:
     * {@code streamrune.crypto.filesystem.require-existing-store}.
     *
     * @return {@code true} to start only when the key directory holds a key store. Default {@code
     *     false}
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean requireExistingStore();
  }

  /** PostgreSQL engine configuration. */
  interface PostgresConfig {
    /**
     * Whether the PostgreSQL engine is active.
     *
     * @return {@code true} to activate the PostgreSQL engine. Default {@code false}
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * Key-table name (default {@code encryption_keys}), shared with the Spring and Micronaut
     * integrations ({@code streamrune.crypto.postgres.table-name}). Must be a plain SQL identifier;
     * the engine rejects anything else at construction. The shipped Flyway migration always creates
     * the default-named table, so a custom name requires the operator to create that table.
     *
     * @return the name of the key table. Default {@code encryption_keys}
     */
    @WithDefault("encryption_keys")
    String tableName();
  }

  /**
   * SQLite engine configuration ({@code streamrune.crypto.sqlite.*}): needs {@code
   * streamrune.backend=sqlite} and the module {@code org.streamrune:streamrune-sqlite-crypto}.
   * SQLite has no key-table name property; the engine uses its default key table.
   */
  interface SqliteConfig {
    /**
     * Whether the SQLite engine is active.
     *
     * @return {@code true} to activate the SQLite engine. Default {@code false}
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();
  }

  /** HashiCorp Vault engine configuration. */
  interface VaultConfig {
    /**
     * Whether the Vault engine is active.
     *
     * @return {@code true} to activate the Vault engine. Default {@code false}
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * Base URL of the Vault server (e.g. {@code http://localhost:8200}).
     *
     * @return the base URL of the Vault server. Default {@code http://localhost:8200}
     */
    @WithDefault("http://localhost:8200")
    String address();

    /**
     * Vault token with permission to call the transit engine. Should be sourced from {@code
     * ${VAULT_TOKEN}} or a secrets mount. Required when {@code enabled=true}; optional in the
     * mapping so that applications not using Vault start without it.
     *
     * @return the Vault token, or empty when it is not set
     */
    Optional<String> token();

    /**
     * Mount point of the Vault transit engine (default: {@code transit}).
     *
     * @return the mount point of the Vault transit engine. Default {@code transit}
     */
    @WithDefault("transit")
    String engineMount();
  }

  /** AWS KMS engine configuration. */
  interface AwsConfig {
    /**
     * Whether the AWS KMS engine is active.
     *
     * @return {@code true} to activate the AWS KMS engine. Default {@code false}
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * AWS region for the KMS client (e.g. {@code eu-central-1}). Required when {@code
     * enabled=true}.
     *
     * @return the AWS region of the KMS client, or empty when it is not set
     */
    Optional<String> region();

    /**
     * ARN or ID of the KMS symmetric key used for encrypt/decrypt operations. Required when {@code
     * enabled=true}.
     *
     * @return the ARN or ID of the KMS symmetric key, or empty when it is not set
     */
    @WithName("kms-key-id")
    Optional<String> kmsKeyId();

    /**
     * The engine's cache of plaintext data keys ({@code streamrune.crypto.aws.data-key-cache.*});
     * off whenever {@code streamrune.crypto.cache.enabled=false}.
     *
     * @return the settings of the data-key cache of the AWS KMS engine
     */
    @WithName("data-key-cache")
    DataKeyCacheConfig dataKeyCache();

    /** The AWS KMS engine's data-key cache. */
    interface DataKeyCacheConfig {
      /**
       * Entries per data-key map; {@code 0} disables the data-key cache.
       *
       * @return the number of entries per data-key map. Default {@code 1000}, {@code 0} disables
       *     the cache
       */
      @WithDefault("1000")
      int maximumSize();

      /**
       * How long a cached data key lives after it was stored (default five minutes); must be
       * positive. A duration like every other StreamRune duration: {@code PT5M}, or {@code 5m} in a
       * Quarkus application.
       *
       * @return how long a cached data key lives after it was stored. Default {@code PT5M}, five
       *     minutes
       */
      @WithDefault("PT5M")
      @WithConverter(StrictDurationConverter.class)
      Duration expireAfterWrite();
    }
  }

  /** Caching layer applied over the active crypto engine. */
  interface CacheConfig {
    /**
     * Whether caching is enabled. When {@code false}, no cache wrapper is applied.
     *
     * @return {@code true} to cache decrypted entries. Default {@code true}
     */
    @WithDefault("true")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * Maximum number of decrypted entries held in the cache.
     *
     * @return the maximum number of decrypted entries held in the cache. Default {@code 10000}
     */
    @WithDefault("10000")
    int maximumSize();

    /**
     * Time after which an entry is expired, counted from when it was written (default five minutes,
     * the {@link org.streamrune.crypto.CachedCryptoEngine#DEFAULT_EXPIRE_AFTER_WRITE} ceiling the
     * engine applies without one). A duration: {@code PT5M}, or {@code 5m} in a Quarkus
     * application.
     *
     * @return how long an entry lives after it was written. Default {@code PT5M}, five minutes
     */
    @WithDefault("PT5M")
    @WithConverter(StrictDurationConverter.class)
    Duration expireAfterWrite();

    /**
     * Time after which an entry is expired, counted from its last access; unset, entries expire by
     * write age only. A duration: {@code PT10M}, or {@code 10m} in a Quarkus application.
     *
     * @return how long an entry lives after its last access, or empty to expire entries by write
     *     age only
     */
    @WithConverter(StrictDurationConverter.class)
    Optional<Duration> expireAfterAccess();
  }
}
