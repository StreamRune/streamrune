package org.streamrune.runtime.gdpr;

import java.sql.SQLException;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.runtime.jdbc.Causes;

/**
 * How the GDPR services describe a failure of a purger, a collector or the query cache in their
 * audit rows and log lines: by its exception type and, when a {@link SQLException} caused it, that
 * exception's type and SQLState. Never by a message. Those components work on the subject's data,
 * and the message of their failure can quote it: a JDBC driver puts the key that a foreign key
 * still references into the message of a refused {@code DELETE} (pgjdbc's {@code Detail: Key
 * (customer_id)=(...)}), a parser the text it could not parse. The audit log keeps its rows for
 * good and no erasure reaches a log, so the subject's data must not get there through a failure.
 * The caller still receives the failure itself ({@link ForgetResult.PurgeOutcome#detail()}, the
 * cause of {@link GdprExportException}) and decides what to do with its message.
 *
 * <p>Package-private; internal collaborator of {@link ForgetSubjectService} and {@link
 * ExportSubjectDataService}.
 */
final class GdprFailures {

  private GdprFailures() {}

  /**
   * The failure's class name, then {@code caused by} and the class name of the first {@link
   * SQLException} in its cause chain when that is another throwable, then {@code (SQLState xxxxx)}
   * when that exception carries a SQLState: for example {@code
   * org.springframework.dao.DataIntegrityViolationException caused by
   * org.postgresql.util.PSQLException (SQLState 23503)}.
   *
   * @param failure the failure; not {@code null}
   * @return the description, with no message of any throwable in it
   */
  static String describe(Throwable failure) {
    StringBuilder description = new StringBuilder(failure.getClass().getName());
    SQLException sql = Causes.find(failure, SQLException.class);
    if (sql == null) {
      return description.toString();
    }
    if (sql != failure) {
      description.append(" caused by ").append(sql.getClass().getName());
    }
    String state = sql.getSQLState();
    if (state != null) {
      description.append(" (SQLState ").append(LogSanitizer.sanitizeForLog(state)).append(')');
    }
    return description.toString();
  }
}
