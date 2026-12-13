package org.streamrune.quarkus.graal;

import java.util.function.BooleanSupplier;

/**
 * True when the image has no Agroal: {@code io.agroal.api.AgroalDataSource} does not load. The
 * condition of the Agroal substitutions in this package; the image builder evaluates it once, while
 * it builds the image.
 */
final class AgroalAbsent implements BooleanSupplier {

  static final String AGROAL_DATA_SOURCE = "io.agroal.api.AgroalDataSource";

  @Override
  public boolean getAsBoolean() {
    try {
      Class.forName(AGROAL_DATA_SOURCE, false, AgroalAbsent.class.getClassLoader());
      return false;
    } catch (ClassNotFoundException | LinkageError _) {
      return true;
    }
  }

  /**
   * What a substituted Agroal method throws: in an image without Agroal no {@code DataSource} is an
   * Agroal one, so the callers, which check that first, never reach it.
   */
  static IllegalStateException unreachable() {
    return new IllegalStateException(
        "No DataSource is an Agroal one in a native image without Agroal");
  }
}
