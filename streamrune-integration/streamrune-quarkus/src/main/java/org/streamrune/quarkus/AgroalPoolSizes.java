package org.streamrune.quarkus;

import io.agroal.api.AgroalDataSource;
import java.util.OptionalInt;
import javax.sql.DataSource;

/**
 * Reads the maximum size of an Agroal pool from its configuration. Names Agroal types, so it is
 * reached only through {@link AgroalAccess}, for a {@code DataSource} that is an Agroal one.
 */
final class AgroalPoolSizes {

  private AgroalPoolSizes() {}

  /**
   * The pool's maximum size.
   *
   * @param pool an {@code AgroalDataSource} (or a client proxy of one)
   * @return the maximum; empty when Agroal reports none
   */
  static OptionalInt maximumSize(DataSource pool) {
    int max = ((AgroalDataSource) pool).getConfiguration().connectionPoolConfiguration().maxSize();
    return max > 0 ? OptionalInt.of(max) : OptionalInt.empty();
  }
}
