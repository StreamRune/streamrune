package org.streamrune.quarkus;

import java.util.Optional;
import java.util.OptionalInt;
import javax.sql.DataSource;
import org.streamrune.integration.BackendStartup;
import org.streamrune.postgres.ConnectionPools;

/**
 * Reads the maximum size of the application's connection pool: from an Agroal {@code DataSource}
 * when the application's is one (quarkus-agroal's), from a HikariCP pool otherwise. Agroal is a
 * compile-only dependency of this module, so its types are touched only for a {@code DataSource}
 * that is an Agroal one. Shared by {@link SagaParallelismStartupCheck} and the SQLite pool-size
 * check of {@link StreamRuneProducers#streamRuneBackendStores}.
 */
final class ConnectionPoolSizes {

  /** Where the SQLite pool check tells an application on Agroal to raise the pool's maximum. */
  static final String AGROAL_MAX_SIZE_SETTING =
      "quarkus.datasource.jdbc.max-size for the default datasource";

  /** What sizes a HikariCP pool, which a Quarkus application produces itself. */
  static final String HIKARI_MAX_SIZE_SETTING =
      "maximumPoolSize of the HikariCP pool the application produces";

  private ConnectionPoolSizes() {}

  /**
   * The pool's maximum size.
   *
   * @param pool the application's {@code DataSource}; may be {@code null}
   * @return the maximum; empty when the pool is neither Agroal nor HikariCP
   */
  static OptionalInt maximum(DataSource pool) {
    if (pool == null) {
      return OptionalInt.empty();
    }
    if (AgroalTypes.isAgroal(pool.getClass())) {
      return AgroalPools.maximumSize(pool);
    }
    return ConnectionPools.maximumSize(pool);
  }

  /**
   * Refuses a pool too small for the SQLite backend, through {@link
   * BackendStartup#requireSqlitePoolSize}; the refusal names {@value #AGROAL_MAX_SIZE_SETTING} for
   * an Agroal pool and the HikariCP pool's {@code maximumPoolSize} otherwise.
   *
   * @param backend the parsed backend name
   * @param pool the application's {@code DataSource}
   * @return the INFO text when the pool's size cannot be read and was logged
   * @throws IllegalStateException on {@code sqlite} when the pool's maximum is below 2
   */
  static Optional<String> requireForBackend(String backend, DataSource pool) {
    java.util.Objects.requireNonNull(pool, "pool is required");
    String sizeSetting =
        AgroalTypes.isAgroal(pool.getClass()) ? AGROAL_MAX_SIZE_SETTING : HIKARI_MAX_SIZE_SETTING;
    return BackendStartup.requireSqlitePoolSize(
        backend, pool, ConnectionPoolSizes::maximum, sizeSetting);
  }

  /** Touches Agroal types; loaded only for a {@code DataSource} that is an Agroal one. */
  private static final class AgroalPools {
    private AgroalPools() {}

    static OptionalInt maximumSize(DataSource pool) {
      int max =
          ((io.agroal.api.AgroalDataSource) pool)
              .getConfiguration()
              .connectionPoolConfiguration()
              .maxSize();
      return max > 0 ? OptionalInt.of(max) : OptionalInt.empty();
    }
  }
}
