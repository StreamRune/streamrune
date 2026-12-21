package org.streamrune.quarkus;

import java.util.OptionalInt;
import javax.sql.DataSource;

/**
 * The only way into the classes of this module that name Agroal types ({@link AgroalPoolSizes},
 * {@link AgroalForgetListenPool}). Agroal is a compile-only dependency: an application on
 * quarkus-agroal has it, an application that produces its own pool (a HikariCP pool on SQLite, say)
 * does not. Its callers check first that the {@code DataSource} is an Agroal one ({@link
 * AgroalTypes}), so on the JVM an application without Agroal never loads an Agroal type.
 *
 * <p>No signature of this class names an Agroal type. A native image is analysed before it runs,
 * and Quarkus links every class at image build time, so the image builder would parse the Agroal
 * classes behind these methods and fail on the missing types ({@code Discovered unresolved type
 * during parsing: io.agroal.api.AgroalDataSource}). A native image without Agroal therefore
 * replaces both methods with ones that throw ({@code
 * org.streamrune.quarkus.graal.Target_AgroalAccess}); they are never called there, since no {@code
 * DataSource} of such an image is an Agroal one.
 */
final class AgroalAccess {

  private AgroalAccess() {}

  /**
   * The maximum size of an Agroal pool.
   *
   * @param pool an {@code AgroalDataSource} (or a client proxy of one)
   * @return the maximum; empty when Agroal reports none
   */
  static OptionalInt maximumSize(DataSource pool) {
    return AgroalPoolSizes.maximumSize(pool);
  }

  /**
   * Opens the crypto-forget LISTEN pool from an Agroal datasource's connection settings.
   *
   * @param dataSource an {@code AgroalDataSource} (or a client proxy of one)
   * @return the dedicated pool
   */
  static DataSource openForgetListenPool(DataSource dataSource) {
    return AgroalForgetListenPool.open(dataSource);
  }

  /**
   * Opens the LISTEN pool of the append signal from an Agroal datasource's connection settings.
   *
   * @param dataSource an {@code AgroalDataSource} (or a client proxy of one)
   * @return the dedicated pool
   */
  static DataSource openEventsListenPool(DataSource dataSource) {
    return AgroalForgetListenPool.openEventsListen(dataSource);
  }
}
