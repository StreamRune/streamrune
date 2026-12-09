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
 * its own. So the start fails before the guard binds {@code flock}. The driver tries the load once
 * per JVM: after it failed, every later connection fails with an {@link UnsatisfiedLinkError} on a
 * method of {@code org.sqlite.core.NativeDB}, which is recognized as well.
 */
final class SqliteDriverNativeAccess {

  /** The class of the driver whose native methods fail once its library did not load. */
  private static final String DRIVER_NATIVES = "org.sqlite.core.NativeDB";

  private static final String START_WITH =
      "start the JVM with --enable-native-access=ALL-UNNAMED (or the names of the modules that hold"
          + " the driver and StreamRune); the SQLite instance guard needs native access as well.";

  private SqliteDriverNativeAccess() {}

  /**
   * Throws the guard's exception when {@code failure}, what borrowing a connection threw, was
   * caused by denied native access, or by the driver's native library that did not load in this
   * JVM; returns otherwise.
   *
   * @throws SqliteGuardException if an {@link IllegalCallerException} about native access, or an
   *     {@link UnsatisfiedLinkError} of the driver's {@code NativeDB}, is in the cause chain of
   *     {@code failure}; its cause is {@code failure}
   */
  static void refuseIfDenied(Throwable failure) {
    int depth = 0;
    for (Throwable t = failure; t != null && depth < 32; t = t.getCause(), depth++) {
      String message = t.getMessage();
      if (message == null) {
        continue;
      }
      if (t instanceof IllegalCallerException
          && message.toLowerCase(Locale.ROOT).contains("native access")) {
        throw new SqliteGuardException(
            "The sqlite-jdbc driver cannot load its native library: this JVM denies it native"
                + " access ("
                + message
                + "); "
                + START_WITH,
            failure);
      }
      if (t instanceof UnsatisfiedLinkError && message.contains(DRIVER_NATIVES)) {
        throw new SqliteGuardException(
            "The sqlite-jdbc driver's native library did not load in this JVM ("
                + message
                + "); the first connection that tried it failed with the reason. If the JVM denies"
                + " native access (--illegal-native-access=deny), "
                + START_WITH,
            failure);
      }
    }
  }
}
