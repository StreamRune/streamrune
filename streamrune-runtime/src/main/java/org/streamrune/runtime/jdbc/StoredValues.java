package org.streamrune.runtime.jdbc;

import java.sql.SQLException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.Internal;

/**
 * The one way a JDBC store decodes the values it read into objects: value objects, enums, numbers,
 * timestamps, JSON.
 *
 * <p>A stored value the types refuse (a corrupt row, a row written by a newer release, a
 * hand-edited one) is a failure of the storage, not of the caller's input and not of the store's
 * code. It is therefore reported as a plain {@link EventStoreException} with the decode failure as
 * its direct cause: never as the top-level {@link IllegalArgumentException} that means "the
 * caller's argument is wrong", and never with an {@link SQLException} placed above it, which every
 * classifier of a failure reads as a condition of the storage that a retry heals, so corrupt data
 * would be retried without bound.
 *
 * @hidden
 */
@Internal
public final class StoredValues {

  private StoredValues() {}

  /**
   * Reads columns of the current row and decodes them; it may read, so it may fail with SQL.
   *
   * @param <T> the type that the row is decoded into
   */
  @FunctionalInterface
  public interface Decode<T> {

    /**
     * Reads and decodes.
     *
     * @return the decoded value
     * @throws SQLException if a column read fails
     */
    T decode() throws SQLException;
  }

  /**
   * Runs {@code decode}. An {@link SQLException} of a column read propagates unchanged, for the
   * store to wrap as it wraps any failed statement; an {@link EventStoreException} propagates
   * unchanged; any other {@link RuntimeException} becomes a plain {@link EventStoreException} with
   * {@code failureMessage} and it as the direct cause; an {@link Error} propagates unchanged.
   *
   * @param failureMessage the message of a decode failure (may name an id, sanitized)
   * @param decode the reads and the decoding of the current row
   * @param <T> the decoded value
   * @return the decoded value
   * @throws SQLException if a column read fails
   * @throws EventStoreException if a stored value cannot be decoded
   */
  public static <T> T decode(String failureMessage, Decode<T> decode) throws SQLException {
    try {
      return decode.decode();
    } catch (EventStoreException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new EventStoreException(failureMessage, e);
    }
  }
}
