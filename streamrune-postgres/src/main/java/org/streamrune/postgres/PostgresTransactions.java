package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.function.Predicate;
import javax.sql.DataSource;
import org.postgresql.core.TransactionState;
import org.postgresql.jdbc.PgConnection;
import org.postgresql.util.PSQLState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.runtime.jdbc.CommittedWrites;
import org.streamrune.runtime.jdbc.Connections;

/**
 * The exit rule the Postgres stores share for a write transaction that did not commit.
 *
 * <p>An uncommitted write transaction is rolled back before anything restores autoCommit, because
 * pgjdbc's {@code setAutoCommit(true)} COMMITS an open transaction. When the rollback itself fails,
 * with a {@code SQLException}, a {@code RuntimeException} or an {@link Error}, the transaction may
 * still be open, and nothing after it may commit it: not an autoCommit restore by the store, and
 * not the pool's reset when the store closes the connection. HikariCP rolls a dirty connection back
 * on return, but Agroal, the Quarkus pool, resets a changed autoCommit with {@code
 * setAutoCommit(true)} and no rollback first, and pgjdbc commits the open transaction there
 * (confirmed against a live Agroal 3.0 pool). So a failed rollback aborts the physical connection
 * instead, and the server discards the transaction.
 *
 * <p>Callers restore autoCommit only after a successful commit or a successful rollback, that is
 * when {@link #rollbackOrAbort} returned {@code true}.
 *
 * <p>{@link #commitIfManual} is the entry rule for every store write that is not an explicit
 * multi-statement transaction: a pool may hand out connections with {@code autoCommit=false} (for
 * example {@code spring.datasource.hikari.auto-commit=false}, the usual Hibernate tuning), and on
 * such a connection the driver opens a transaction implicitly on the first statement. A write that
 * assumed {@code autoCommit=true} then never committed; HikariCP rolled it back when the connection
 * returned to the pool, and the store's caller saw a success.
 *
 * <p>{@link #onBorrowed} borrows the connection for such a write and closes it: once the write
 * committed, a failure to close the connection does not make the write a failure.
 */
final class PostgresTransactions {

  private static final Logger log = LoggerFactory.getLogger(PostgresTransactions.class);

  private PostgresTransactions() {}

  /** Work run on a borrowed connection by {@link #commitIfManual}. */
  @FunctionalInterface
  interface ConnectionWork<T> {
    T run(Connection conn) throws SQLException;
  }

  /**
   * Runs {@code work} on {@code conn} and makes its writes durable whatever the connection's
   * autoCommit mode. With {@code autoCommit=true} every statement commits itself and nothing is
   * added. With {@code autoCommit=false} the statements run in the transaction the driver opens
   * implicitly, and this method commits it once {@code work} returns; every exit without a commit
   * (a {@code SQLException}, a {@code RuntimeException} or an {@link Error}) rolls the transaction
   * back through {@link #rollbackOrAbort}, so neither the pool's reset nor its rollback-on-return
   * decides what the caller observed. The autoCommit setting itself is never changed: the pool
   * configured it, and the pool keeps it.
   *
   * <p>A failed commit propagates as a {@code SQLException} after the rollback attempt; nothing of
   * {@code work} is durable then, exactly as under {@code autoCommit=true} when the statement
   * itself failed, and the store's idempotent statements converge on a rerun.
   *
   * @param conn the borrowed connection, in whatever autoCommit mode the pool hands out
   * @param transaction what the work is, for the log record of a failed rollback (a constant, never
   *     an id)
   * @param work the statements to run; their result is returned
   */
  static <T> T commitIfManual(Connection conn, String transaction, ConnectionWork<T> work)
      throws SQLException {
    if (conn.getAutoCommit()) {
      return work.run(conn);
    }
    boolean committed = false;
    try {
      T result = work.run(conn);
      conn.commit();
      committed = true;
      return result;
    } finally {
      if (!committed) {
        rollbackOrAbort(conn, transaction);
      }
    }
  }

  /**
   * Borrows a connection from {@code dataSource}, runs {@code work} on it through {@link
   * #commitIfManual} and closes it. Once the work's writes are committed (the {@code commit()}
   * returned on a connection in manual commit, the work returned on one in autocommit), the write
   * succeeded and its result is returned: a {@link SQLException} or {@link RuntimeException} from
   * closing the connection afterwards is logged at WARN on {@code storeLog} and suppressed, because
   * the caller would otherwise act on a write that is in the database ({@link CommittedWrites}). An
   * {@link Error} from the close propagates. A failure before that, the {@code commit()}'s
   * included, propagates as {@link #runAndClose} describes.
   *
   * <p>The work prepares and closes its own statements. On a connection in manual commit they are
   * closed before the commit; on one in autocommit each statement committed when it returned, so a
   * failing statement close after it fails the work (pgjdbc closes a statement without a round
   * trip).
   *
   * @param dataSource the pool to borrow from
   * @param storeLog the store's logger, for the WARN of a close that fails after the commit
   * @param transaction what the work is, for the log records of a failed rollback or close (a
   *     constant, never an id)
   * @param work the statements, run on the borrowed connection
   * @param <T> the work's result
   * @return the work's result
   * @throws SQLException if borrowing the connection, the work or the commit fails
   */
  static <T> T onBorrowed(
      DataSource dataSource, Logger storeLog, String transaction, ConnectionWork<T> work)
      throws SQLException {
    return runAndClose(
        dataSource, storeLog, transaction, conn -> commitIfManual(conn, transaction, work));
  }

  /**
   * As {@link #onBorrowed}, for a work of several statements that must commit together: on a
   * connection in autocommit it switches autocommit off for the work and restores it after the
   * commit or a successful rollback. A failure to restore it is logged, never thrown.
   *
   * @param dataSource the pool to borrow from
   * @param storeLog the store's logger, for the WARN of a cleanup that fails after the commit
   * @param transaction what the work is, for the log records of a failed cleanup (a constant, never
   *     an id)
   * @param work the statements, run in one transaction
   * @param <T> the work's result
   * @return the work's result
   * @throws SQLException if borrowing the connection, the work or the commit fails
   */
  static <T> T inOneTransaction(
      DataSource dataSource, Logger storeLog, String transaction, ConnectionWork<T> work)
      throws SQLException {
    return runAndClose(
        dataSource,
        storeLog,
        transaction,
        conn -> {
          if (!conn.getAutoCommit()) {
            return commitIfManual(conn, transaction, work);
          }
          conn.setAutoCommit(false);
          boolean committed = false;
          try {
            T result = work.run(conn);
            conn.commit();
            committed = true;
            return result;
          } finally {
            // After a failed rollback the connection is aborted and autocommit left alone: pgjdbc's
            // setAutoCommit(true) would commit the open transaction.
            if (committed) {
              restoreAutoCommitAfterCommit(conn, true, storeLog, transaction);
            } else if (rollbackOrAbort(conn, transaction)) {
              restoreAutoCommitAfterRollback(conn, transaction);
            }
          }
        });
  }

  private static void restoreAutoCommitAfterRollback(Connection conn, String transaction) {
    try {
      conn.setAutoCommit(true);
    } catch (SQLException | RuntimeException restoreFailure) {
      log.debug(
          "Restoring autoCommit after the rollback of a {} transaction failed; the pool resets it"
              + " on return: {}",
          transaction,
          restoreFailure.toString());
    }
  }

  /**
   * Borrows a connection from {@code dataSource}, runs {@code work} on it and closes it, for a work
   * that commits its writes itself and returns only once they are committed (a reading statement
   * after the commit is part of the work). Once the work returned, its result is returned: a {@link
   * SQLException} or {@link RuntimeException} from closing the connection afterwards is logged at
   * WARN on {@code storeLog} and suppressed ({@link CommittedWrites}); an {@link Error} from the
   * close propagates. When the work failed, its failure propagates and a failure of the close is
   * handled by {@link CommittedWrites#cleanupFailedOnFailure}: added to it as suppressed, unless it
   * is the same throwable, or an {@link Error} under a failure that is not one, which is thrown in
   * its place.
   *
   * @param dataSource the pool to borrow from
   * @param storeLog the store's logger, for the WARN of a close that fails after the commit
   * @param transaction what the work is, for the log record of a failed close (a constant, never an
   *     id)
   * @param work the work, which commits its writes before it returns
   * @param <T> the work's result
   * @return the work's result
   * @throws SQLException if borrowing the connection or the work fails
   */
  static <T> T runAndClose(
      DataSource dataSource, Logger storeLog, String transaction, ConnectionWork<T> work)
      throws SQLException {
    return runAndClose(dataSource, storeLog, transaction, work, result -> true);
  }

  /**
   * As {@link #runAndClose(DataSource, Logger, String, ConnectionWork)}, for a work that can also
   * return without writing anything, after rolling back: {@code committed} tells from the work's
   * result which way it returned, so that the WARN of a failing close says what happened ({@link
   * CommittedWrites#closeFailedAfterRollback} when it is {@code false}).
   *
   * @param dataSource the pool to borrow from
   * @param storeLog the store's logger, for the WARN of a close that fails after the work
   * @param transaction what the work is, for the log record of a failed close (a constant, never an
   *     id)
   * @param work the work, which commits its writes, or rolls back, before it returns
   * @param committed whether a result of the work means that it committed
   * @param <T> the work's result
   * @return the work's result
   * @throws SQLException if borrowing the connection or the work fails
   */
  static <T> T runAndClose(
      DataSource dataSource,
      Logger storeLog,
      String transaction,
      ConnectionWork<T> work,
      Predicate<? super T> committed)
      throws SQLException {
    Connection conn = Connections.borrow(dataSource);
    T result;
    try {
      result = work.run(conn);
    } catch (Throwable workFailure) {
      // Error exemption (cleanup then rethrow unchanged).
      try {
        conn.close();
      } catch (Throwable closeFailure) {
        // Error exemption (cleanup then rethrow unchanged).
        CommittedWrites.cleanupFailedOnFailure(workFailure, closeFailure);
      }
      throw workFailure;
    }
    try {
      conn.close();
    } catch (SQLException | RuntimeException closeFailure) {
      if (committed.test(result)) {
        CommittedWrites.cleanupFailed(
            storeLog, transaction, CommittedWrites.Cleanup.CLOSE, closeFailure);
      } else {
        CommittedWrites.closeFailedAfterRollback(storeLog, transaction, closeFailure);
      }
    }
    return result;
  }

  /**
   * Refuses to go on with a transaction in which a statement failed, for a transaction that runs
   * application code: the code may have caught the failure and returned. PostgreSQL answers the
   * COMMIT of such a transaction with a ROLLBACK, and pgjdbc's {@code commit()} returns normally,
   * so the caller would take the discarded writes for committed. The driver keeps the state the
   * server last reported, so a transaction that lives costs no round trip. A statement that failed
   * and was undone by a rollback to a savepoint does not count.
   *
   * <p>In a failed transaction, and on a connection that does not unwrap to pgjdbc's or that throws
   * when asked, one statement is sent: it fails in a failed transaction, and the driver attaches
   * the failure that came first.
   *
   * @param conn the transaction's connection, before its {@code commit()}
   * @param transaction what the transaction is (a constant, never an id)
   * @throws SQLException with SQLState {@code 25P02} if the transaction has failed, with the
   *     driver's exception and, beneath it, the first failure as causes
   */
  static void requireNotFailed(Connection conn, String transaction) throws SQLException {
    Optional<TransactionState> state = driverState(conn);
    if (state.isPresent() && state.get() != TransactionState.FAILED) {
      return;
    }
    try (var statement = conn.createStatement()) {
      statement.execute("SELECT 1");
    } catch (SQLException e) {
      if (!PSQLState.IN_FAILED_SQL_TRANSACTION.getState().equals(e.getSQLState())) {
        throw e;
      }
      throw new SQLException(
          "A statement of the "
              + transaction
              + " transaction failed and its exception was caught, so PostgreSQL discards the whole"
              + " transaction. Let the exception of a failed read or write propagate",
          e.getSQLState(),
          e);
    }
  }

  /** The transaction state pgjdbc holds for {@code conn}, or empty if it cannot be reached. */
  private static Optional<TransactionState> driverState(Connection conn) {
    try {
      return conn.isWrapperFor(PgConnection.class)
          ? Optional.of(conn.unwrap(PgConnection.class).getTransactionState())
          : Optional.empty();
    } catch (SQLException | RuntimeException notUnwrapped) {
      // A wrapper may throw instead of answering. That says nothing about the transaction.
      return Optional.empty();
    }
  }

  /**
   * Restores autoCommit after a {@code commit()} that returned. A {@link SQLException} or {@link
   * RuntimeException} is logged at WARN on {@code storeLog} and suppressed: the write is committed,
   * and the pool resets the flag on return. An {@link Error} propagates.
   *
   * @param conn the connection whose transaction committed
   * @param autoCommit the flag to restore
   * @param storeLog the store's logger
   * @param transaction what the transaction is (a constant, never an id)
   */
  static void restoreAutoCommitAfterCommit(
      Connection conn, boolean autoCommit, Logger storeLog, String transaction) {
    try {
      conn.setAutoCommit(autoCommit);
    } catch (SQLException | RuntimeException restoreFailure) {
      CommittedWrites.cleanupFailed(
          storeLog, transaction, CommittedWrites.Cleanup.AUTOCOMMIT_RESTORE, restoreFailure);
    }
  }

  /**
   * Rolls back {@code conn}'s open transaction and returns {@code true}. When the rollback fails it
   * aborts the physical connection ({@link #abortPhysicalQuietly}) and returns {@code false}; the
   * caller must then leave autoCommit alone. A {@code SQLException} or {@code RuntimeException}
   * from the rollback is logged, never thrown, so it cannot replace the exception in flight; an
   * {@link Error} from the rollback propagates, after the abort.
   *
   * @param conn the connection whose transaction did not commit
   * @param transaction what the transaction was, for the log record (a constant, never an id)
   */
  static boolean rollbackOrAbort(Connection conn, String transaction) {
    boolean rolledBack = false;
    try {
      conn.rollback();
      rolledBack = true;
    } catch (SQLException | RuntimeException rollbackFailure) {
      log.warn(
          "Rollback of an uncommitted {} transaction failed; aborting the connection so that"
              + " neither an autoCommit restore nor the pool's reset can commit it: {}",
          transaction,
          rollbackFailure.toString());
    } finally {
      if (!rolledBack) {
        abortPhysicalQuietly(conn);
      }
    }
    return rolledBack;
  }

  /**
   * Ends a read transaction on {@code conn} that did not commit, while {@code inFlight} propagates:
   * rolls it back, then restores autoCommit. A {@link SQLException} or {@link RuntimeException}
   * from either is added to {@code inFlight} as suppressed (unless it is {@code inFlight} itself,
   * which a proxy can throw again) and never replaces it; after a failed rollback autoCommit is
   * left alone (the pool resets it, and the transaction wrote nothing). An {@link Error}
   * propagates.
   *
   * @param conn the connection of the read transaction
   * @param inFlight the failure that ended the transaction
   */
  static void endFailedRead(Connection conn, Exception inFlight) {
    try {
      conn.rollback();
    } catch (SQLException | RuntimeException rollbackFailure) {
      if (rollbackFailure != inFlight) {
        inFlight.addSuppressed(rollbackFailure);
      }
      return;
    }
    try {
      conn.setAutoCommit(true);
    } catch (SQLException | RuntimeException restoreFailure) {
      if (restoreFailure != inFlight) {
        inFlight.addSuppressed(restoreFailure);
      }
    }
  }

  /**
   * Aborts the physical connection under {@code conn}, so the server discards its open transaction
   * and the pool's reset on the caller's {@code close()} fails on a closed connection: HikariCP
   * then evicts it, and Agroal destroys it under the PostgreSQL exception sorter Quarkus configures
   * (SQLState 08). The physical connection, not the pool's wrapper: Agroal's wrapper {@code
   * abort()} only marks the wrapper closed and never returns the connection to the pool, which
   * leaks it with the transaction open.
   *
   * <p>This relies on {@code unwrap(Connection.class)} returning the physical connection: the
   * HikariCP and Agroal wrappers do, and raw pgjdbc returns itself. The JDBC {@code Wrapper}
   * contract also lets a wrapper that implements {@code Connection} return itself; a proxy layered
   * above the pool that does so and forwards {@code abort()} to the pool's wrapper would leak the
   * connection idle in transaction until a server timeout. Nothing commits on that path, so it
   * costs liveness (the transaction's row locks), not correctness. Never throws a {@code
   * SQLException} or {@code RuntimeException}.
   */
  static void abortPhysicalQuietly(Connection conn) {
    try {
      conn.unwrap(Connection.class).abort(Runnable::run);
    } catch (SQLException | RuntimeException abortFailure) {
      log.warn(
          "Failed to abort a connection whose rollback failed; its pool may commit the open"
              + " transaction: {}",
          abortFailure.toString());
    }
  }
}
