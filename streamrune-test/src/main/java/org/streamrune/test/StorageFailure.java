package org.streamrune.test;

/**
 * How the storage of a store fails in the storage-outage cases of the contract suites: the store a
 * suite's {@code storeWithFailingStorage(kind)} returns gets this failure from every request for a
 * connection. Either way the store reports the outage as the {@link
 * org.streamrune.core.EventStoreException} javadoc describes: as the store's exception, with an
 * {@link java.sql.SQLException} in its cause chain, so that every caller reads it as a failure a
 * retry may heal.
 */
public enum StorageFailure {
  /** The request throws an {@link java.sql.SQLException}, as an unreachable database does. */
  CHECKED,
  /**
   * The request throws an unchecked exception, as a closed pool or a routing, lazy or
   * transaction-aware data source of the application can.
   */
  UNCHECKED
}
