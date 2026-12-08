package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.opentest4j.AssertionFailedError;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StoreBusyException;

class StorageOutageAssertionsTest {

  private static final StorageFailure KIND = StorageFailure.UNCHECKED;

  @Test
  void theStoresExceptionWithAnSqlExceptionDeeperInItsChainPasses() {
    assertDoesNotThrow(
        () ->
            StorageOutageAssertions.assertStoreFailure(
                KIND,
                "save",
                () -> {
                  throw new EventStoreException(
                      "save failed",
                      new SQLException(
                          "Borrowing a connection failed",
                          new IllegalStateException("pool closed")));
                }));
    assertDoesNotThrow(
        () ->
            StorageOutageAssertions.assertStoreFailure(
                KIND,
                "append",
                () -> {
                  throw new StoreBusyException(
                      "busy", new RuntimeException(new SQLException("timeout", "57014")));
                }));
  }

  @Test
  void anUnwrappedFailureFails() {
    var thrown =
        assertThrows(
            AssertionFailedError.class,
            () ->
                StorageOutageAssertions.assertStoreFailure(
                    KIND,
                    "save",
                    () -> {
                      throw new IllegalStateException("pool closed");
                    }));
    assertTrue(thrown.getMessage().contains("save on UNCHECKED storage failure"));
  }

  @Test
  void theStoresExceptionWithoutAnSqlExceptionFails() {
    var thrown =
        assertThrows(
            AssertionFailedError.class,
            () ->
                StorageOutageAssertions.assertStoreFailure(
                    KIND,
                    "read",
                    () -> {
                      throw new EventStoreException(
                          "read failed", new IllegalArgumentException("bad row"));
                    }));
    assertTrue(thrown.getMessage().contains("no SQLException in the cause chain"));
  }

  @Test
  void aCallThatSucceedsFails() {
    assertThrows(
        AssertionFailedError.class,
        () -> StorageOutageAssertions.assertStoreFailure(KIND, "read", () -> {}));
  }

  @Test
  void aCyclicCauseChainEndsTheWalk() {
    var first = new RuntimeException("first");
    var second = new RuntimeException("second", first);
    first.initCause(second);
    assertFalse(StorageOutageAssertions.hasSqlExceptionInItsCauseChain(first));
  }
}
