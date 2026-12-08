package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.sql.SQLException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import org.junit.jupiter.api.function.Executable;
import org.streamrune.core.EventStoreException;

/**
 * The check of the storage-outage cases of the contract suites: a call of a store whose storage
 * fails throws the store's exception, {@link EventStoreException} or one of its subtypes, with an
 * {@link SQLException} in its cause chain.
 */
final class StorageOutageAssertions {

  private StorageOutageAssertions() {}

  /**
   * Asserts that {@code call} fails as a store fails during a storage outage.
   *
   * @param kind how the storage fails, for the failure message
   * @param operation the store operation {@code call} makes, for the failure message
   * @param call the call of the store whose storage fails
   */
  static void assertStoreFailure(StorageFailure kind, String operation, Executable call) {
    EventStoreException thrown =
        assertThrows(
            EventStoreException.class,
            call,
            () -> operation + " on " + kind + " storage failure: the store's exception");
    if (!hasSqlExceptionInItsCauseChain(thrown)) {
      fail(
          operation
              + " on "
              + kind
              + " storage failure: no SQLException in the cause chain of "
              + thrown);
    }
  }

  /** Whether {@code failure} or one of its causes is an {@link SQLException}; a cycle ends. */
  static boolean hasSqlExceptionInItsCauseChain(Throwable failure) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable t = failure; t != null && seen.add(t); t = t.getCause()) {
      if (t instanceof SQLException) {
        return true;
      }
    }
    return false;
  }
}
