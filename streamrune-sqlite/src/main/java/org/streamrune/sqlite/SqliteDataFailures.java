package org.streamrune.sqlite;

import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;

/**
 * Tells a row SQLite refused from a failure of the database, in the terms of JDBC.
 *
 * <p>The driver reports every failure as an {@link SQLiteException} with a result code and no
 * SQLSTATE, so nothing outside this module can see that a constraint failed: {@link
 * org.streamrune.core.projection.ProjectionErrorClassifier#DEFAULT} would take it for a failure of
 * the database and have the batch retried. A store passes the failure of a statement that writes a
 * row through {@link #translated} before it wraps it.
 */
final class SqliteDataFailures {
  private SqliteDataFailures() {}

  /**
   * {@code failure} as JDBC names it when SQLite refused the row: {@code SQLITE_CONSTRAINT} in any
   * extended form (a trigger's {@code RAISE} included) as an {@link
   * SQLIntegrityConstraintViolationException} with SQLSTATE {@code 23000}, {@code SQLITE_TOOBIG}
   * and {@code SQLITE_MISMATCH} as an {@link SQLDataException} with SQLSTATE {@code 22000}. The new
   * exception has the message and the primary result code of {@code failure}, which is its cause.
   * Any other failure is returned as it is.
   */
  static SQLException translated(SQLException failure) {
    if (!(failure instanceof SQLiteException sqlite) || sqlite.getResultCode() == null) {
      return failure;
    }
    int code = sqlite.getResultCode().code & 0xff;
    if (code == SQLiteErrorCode.SQLITE_CONSTRAINT.code) {
      return new SQLIntegrityConstraintViolationException(
          failure.getMessage(), "23000", code, failure);
    }
    if (code == SQLiteErrorCode.SQLITE_TOOBIG.code
        || code == SQLiteErrorCode.SQLITE_MISMATCH.code) {
      return new SQLDataException(failure.getMessage(), "22000", code, failure);
    }
    return failure;
  }
}
