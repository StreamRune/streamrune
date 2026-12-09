package org.streamrune.sqlite;

import java.util.Locale;

/**
 * Recognizes a first connection that failed because the JVM denies the sqlite-jdbc driver native
 * access, and turns it into the {@link SqliteGuardException} the instance guard throws for its own
 * denied native access, which names the option to start the JVM with.
 *
 * <p>The driver loads its native library on its first connection, a restricted method (JEP 472):
 * under {@code --illegal-native-access=deny}, with no {@code --enable-native-access} for the
 * driver, the load throws an {@link IllegalCallerException} that the driver wraps in an {@code
 * SQLException} ("Error opening connection"), and a pool may wrap that in an unchecked exception of
 * its own. So the start fails before the guard binds {@code flock}.
 */
final class SqliteDriverNativeAccess {

  private SqliteDriverNativeAccess() {}

  /**
   * Throws the guard's exception when {@code failure}, what borrowing the first connection threw,
   * was caused by denied native access; returns otherwise.
   *
   * @throws SqliteGuardException if an {@link IllegalCallerException} about native access is in the
   *     cause chain of {@code failure}; its cause is {@code failure}
   */
  static void refuseIfDenied(Throwable failure) {
    int depth = 0;
    for (Throwable t = failure; t != null && depth < 32; t = t.getCause(), depth++) {
      if (t instanceof IllegalCallerException denied
          && denied.getMessage() != null
          && denied.getMessage().toLowerCase(Locale.ROOT).contains("native access")) {
        throw new SqliteGuardException(
            "The sqlite-jdbc driver cannot load its native library: this JVM denies it native"
                + " access ("
                + denied.getMessage()
                + "). Start the JVM with --enable-native-access=ALL-UNNAMED (or the names of the"
                + " modules that hold the driver and StreamRune); the SQLite instance guard needs"
                + " native access as well.",
            failure);
      }
    }
  }
}
