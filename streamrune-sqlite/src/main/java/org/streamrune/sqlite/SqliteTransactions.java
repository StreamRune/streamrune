package org.streamrune.sqlite;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.function.Predicate;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sqlite.SQLiteConnection;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;
import org.streamrune.core.Internal;
import org.streamrune.runtime.jdbc.Causes;
import org.streamrune.runtime.jdbc.CommittedWrites;
import org.streamrune.runtime.jdbc.Connections;

/**
 * How the SQLite stores run a write transaction on a borrowed connection: with SQL statements, on a
 * connection the driver keeps in autocommit.
 *
 * <p><b>Why statements.</b> sqlite-jdbc (3.54) ties a transaction to the connection's autocommit
 * flag in a way no store can make safe. {@code setAutoCommit(false)} issues {@code BEGIN IMMEDIATE}
 * at once; {@link Connection#commit()} and {@link Connection#rollback()} each issue the next {@code
 * BEGIN IMMEDIATE} right after their {@code COMMIT} or {@code ROLLBACK}, so a connection in manual
 * commit holds the database's write lock between operations, and a {@code BEGIN} that times out
 * after a durable {@code COMMIT} reports the commit as failed; {@link Connection#abort} does
 * nothing. A connection whose flag stays wrong after a failure goes back to the pool and refuses or
 * holds every later write. The flag is therefore never touched: {@link #begin} runs {@code BEGIN
 * IMMEDIATE}, {@link #commit} runs {@code COMMIT}, {@link #rollback} runs {@code ROLLBACK}, each as
 * a statement, and neither the driver's flag nor the pool's bookkeeping ever changes. (After each
 * statement in autocommit the driver runs its own autocommit check, which leaves an open
 * transaction alone: the write lock stays held from {@code BEGIN IMMEDIATE} to {@code COMMIT}.)
 *
 * <p><b>Begin.</b> {@code BEGIN IMMEDIATE} takes SQLite's write lock up front, waiting at most the
 * connection's {@code busy_timeout}, so writers queue for the lock instead of failing later on a
 * read-to-write upgrade. A begin that fails is rolled back, because the driver can throw after the
 * begin took effect; when it took none, the rollback finds nothing open and counts as done. A begin
 * refused the write lock ({@code SQLITE_BUSY}) opened nothing and is not followed by a rollback. A
 * begin refused because the connection already has a transaction open (one the application began)
 * neither commits nor rolls back that transaction: it is not the helper's.
 *
 * <p><b>Rollback.</b> {@link #rollback} runs {@code ROLLBACK}, which does not take the write lock
 * again. When SQLite has already rolled the transaction back by itself (it does so on {@code
 * SQLITE_FULL}, for one), the statement reports that no transaction is active, and the transaction
 * is taken as rolled back. When the statement fails for any other reason, the physical connection
 * is closed: SQLite rolls back the open transaction and releases the lock as it does for a
 * connection that closes, or a process that dies, inside one. Every call on that connection then
 * fails cleanly, and it holds no lock. The write connection of a {@link SqliteDatabase} handle is
 * returned to the pool and replaced on the next write ({@link SqliteWriter}).
 *
 * <p><b>Where the stores write.</b> Every store write runs on the write connection of its {@link
 * SqliteDatabase} handle, while its thread holds the database file's write mutex ({@link
 * SqliteWriter}, which also holds the lock order and the waits). This class holds only the rules of
 * one transaction on one connection.
 *
 * <p><b>Autocommit connections only.</b> A connection that arrives in manual-commit mode is refused
 * with {@link IllegalStateException}: such a connection holds the write lock while it is not in
 * use, and a transaction on it is not this helper's to commit. {@link SqliteDatabase#open} refuses
 * a data source that hands one out; the check before every write also catches a connection that
 * changed later.
 *
 * <p>Public for {@code streamrune-sqlite-crypto}, whose key store runs its writes the same way
 * ({@link #inWriteTransaction}): one implementation of the begin, commit and rollback rules, and
 * one write connection per handle, for every SQLite store.
 *
 * @hidden
 */
@Internal
public final class SqliteTransactions {

  private static final Logger log = LoggerFactory.getLogger(SqliteTransactions.class);

  /** The message of the refusal of a connection in manual-commit mode. */
  static final String MANUAL_COMMIT_CONNECTION =
      "The SQLite connection is in manual-commit mode (autoCommit=false). Either the connection pool"
          + " hands out connections with autoCommit=false, or the connection is enlisted in an"
          + " application transaction (Spring, JTA). With transaction_mode=IMMEDIATE the driver"
          + " opens a write transaction as soon as a connection enters manual commit, so such a"
          + " connection holds the database's write lock while it is not in use and blocks every"
          + " other writer, and a transaction on it is not the store's to commit. Configure the"
          + " pool to hand out connections in autocommit mode (for HikariCP: autoCommit=true, its"
          + " default), and call the store outside an application transaction.";

  /** The message of the refusal of a step that needs the caller's open transaction. */
  static final String NO_OPEN_TRANSACTION =
      "This SQLite step must run inside the caller's open write transaction (BEGIN IMMEDIATE ..."
          + " COMMIT, as SqliteTransactions.inTransaction runs it, together with the writes it"
          + " guards), but the connection has no transaction open. Outside one, each statement"
          + " commits on its own and a check reads a row another writer can change before the"
          + " guarded write lands; nothing was written.";

  /** What SQLite says when BEGIN finds a transaction open. */
  private static final String TRANSACTION_WITHIN_TRANSACTION =
      "cannot start a transaction within a transaction";

  /** What SQLite says when ROLLBACK finds no transaction: it rolled back by itself. */
  private static final String NO_TRANSACTION_ACTIVE = "no transaction is active";

  private SqliteTransactions() {}

  /**
   * Work run inside one write transaction by {@link #inTransaction}.
   *
   * @param <T> the work's result
   */
  @FunctionalInterface
  public interface Work<T> {
    /**
     * Runs the work on the transaction's connection.
     *
     * @param conn the connection of the open transaction
     * @return the work's result
     * @throws SQLException if a statement fails
     */
    T run(Connection conn) throws SQLException;
  }

  /**
   * Runs {@code work} in one write transaction on the write connection of {@code database}, or,
   * when {@code database} is closed, of the open handle on the same file and data source ({@link
   * SqliteDatabase#sharedWriter}): the entry point of {@code streamrune-sqlite-crypto}'s key store,
   * the same as every SQLite store's ({@link SqliteWriter#inTransaction}). The file's write mutex
   * is held from before the begin until after the commit or rollback; the work reports its outcome
   * as its result.
   *
   * @param database the handle whose write connection runs the work
   * @param storeLog the store's logger, for the WARN of a close that fails after the commit on a
   *     closed handle
   * @param transaction what the work is, for the log records of a failed rollback or close (a
   *     constant, never an id)
   * @param work the work to run in the transaction
   * @param <T> the work's result
   * @return the work's result
   * @throws IllegalStateException if the write connection is in manual-commit mode, before anything
   *     is written
   * @throws SQLException with {@code SQLITE_BUSY} if the mutex or SQLite's write lock is not
   *     granted within {@code busy_timeout}, or if this thread's own batch holds the file's write
   *     lock ({@link WriteLockHeldByOwnBatch}); if borrowing the write connection fails; or if the
   *     begin, a statement of the work or the commit fails (rolled back)
   */
  public static <T> T inWriteTransaction(
      SqliteDatabase database, Logger storeLog, String transaction, Work<T> work)
      throws SQLException {
    return database.sharedWriter().inTransaction(storeLog, transaction, work);
  }

  /**
   * Runs {@code work}, an erasure, as {@link #inWriteTransaction} runs a write, on a connection
   * whose {@code secure_delete=ON} is read back before the transaction begins: the entry point of
   * the key erasure of {@code streamrune-sqlite-crypto}. {@link SqliteDatabase#open} checks the
   * setting on one connection of the pool; this check covers the one that deletes. With it SQLite
   * overwrites with zeros the rows the transaction deletes and the pages it frees.
   *
   * <p>The pages as they were before stay in the database file and in earlier frames of the {@code
   * -wal} file until a checkpoint copies the new pages into the database file and the {@code -wal}
   * file is truncated: {@link #truncateWal} does that, once the erasure's follow-up writes (the
   * read-model purges) have run too.
   *
   * @param database the handle whose write connection runs the work
   * @param storeLog the store's logger, for the WARN of a close that fails after the commit on a
   *     closed handle
   * @param transaction what the work is, for the log records of a failed rollback or close (a
   *     constant, never an id)
   * @param work the erasure's statements
   * @param <T> the work's result
   * @return the work's result
   * @throws IllegalStateException if the write connection is in manual-commit mode or runs without
   *     {@code secure_delete=ON}, before anything is written
   * @throws SQLException as {@link #inWriteTransaction} throws
   */
  public static <T> T inErasureTransaction(
      SqliteDatabase database, Logger storeLog, String transaction, Work<T> work)
      throws SQLException {
    return database
        .sharedWriter()
        .onWriteConnection(
            storeLog,
            transaction,
            conn -> {
              SqliteSetup.requireSecureDelete(SqliteSetup.sqliteConnection(conn));
              return inTransaction(conn, transaction, work);
            });
  }

  /** The longest a {@link #truncateWal} waits for the connections that still use the file. */
  public static final int WAL_TRUNCATION_WAIT_MILLIS = 200;

  /**
   * Checkpoints the database's {@code -wal} file into the database file and truncates it to zero
   * bytes ({@code PRAGMA wal_checkpoint(TRUNCATE)}), waiting at most {@link
   * #WAL_TRUNCATION_WAIT_MILLIS} (or the connection's {@code busy_timeout}, when that is shorter)
   * for the connections that still use the file: so that the earlier page images of what an erasure
   * deleted leave the files of the database.
   *
   * <p>It runs on the write connection while this thread holds the file's write mutex, like a store
   * write, and waits for the mutex as a store write does. While it checkpoints, it holds the mutex
   * and SQLite's write lock: every other writer of the file waits for it, at most the bound above.
   * The connection's {@code busy_timeout} is lowered to the bound for the checkpoint and restored
   * afterwards; a connection whose {@code busy_timeout} cannot be restored is closed, so that it is
   * replaced. It writes no data, so it has no crash point: an interrupted truncation leaves the
   * files as they were, and the next one, or SQLite when the last connection to the file closes,
   * does the work.
   *
   * @param database the handle whose write connection runs it
   * @param storeLog the store's logger, for the WARN of a close that fails on a closed handle
   * @param transaction what it is, for the log record of a failed close (a constant)
   * @return {@code true} when the file was truncated; {@code false} when another connection kept
   *     using it longer than the bound (a long read, a WAL-shipping replicator), so that it was not
   * @throws SQLException if the mutex is not granted within {@code busy_timeout}, the connection
   *     cannot be borrowed, or the checkpoint fails
   */
  public static boolean truncateWal(SqliteDatabase database, Logger storeLog, String transaction)
      throws SQLException {
    return database
        .sharedWriter()
        .onWriteConnection(storeLog, transaction, SqliteTransactions::truncateWalOn);
  }

  private static boolean truncateWalOn(Connection conn) throws SQLException {
    int busyTimeout = queryInt(conn, "PRAGMA busy_timeout");
    execute(conn, "PRAGMA busy_timeout = " + Math.min(busyTimeout, WAL_TRUNCATION_WAIT_MILLIS));
    boolean truncated;
    try (Statement statement = conn.createStatement();
        ResultSet result = statement.executeQuery("PRAGMA wal_checkpoint(TRUNCATE)")) {
      result.next();
      truncated = result.getInt(1) == 0;
    } catch (SQLException | RuntimeException checkpointFailure) {
      restoreBusyTimeout(conn, busyTimeout, checkpointFailure);
      throw checkpointFailure;
    }
    restoreBusyTimeout(conn, busyTimeout, null);
    return truncated;
  }

  /**
   * Restores the write connection's {@code busy_timeout}. A connection that cannot be restored must
   * not keep the short wait: it is closed, so that it is replaced. The restore's failure rides on
   * {@code checkpointFailure} as suppressed when there is one, and is thrown otherwise.
   */
  private static void restoreBusyTimeout(
      Connection conn, int busyTimeout, Exception checkpointFailure) throws SQLException {
    try {
      execute(conn, "PRAGMA busy_timeout = " + busyTimeout);
    } catch (SQLException | RuntimeException restoreFailure) {
      closePhysicalQuietly(conn);
      if (checkpointFailure == null) {
        throw restoreFailure;
      }
      checkpointFailure.addSuppressed(restoreFailure);
    }
  }

  private static int queryInt(Connection conn, String sql) throws SQLException {
    try (Statement statement = conn.createStatement();
        ResultSet result = statement.executeQuery(sql)) {
      result.next();
      return result.getInt(1);
    }
  }

  /**
   * Borrows a connection from {@code dataSource}, runs {@code work} on it and closes it, for a work
   * that commits its writes itself, or rolls back, before it returns: the write of a closed {@link
   * SqliteDatabase} handle ({@link SqliteWriter}). Once the work returned, its result is returned:
   * a {@link SQLException} or {@link RuntimeException} from closing the connection afterwards is
   * logged at WARN on {@code storeLog} and suppressed, because the caller would otherwise act on a
   * write that is in the database ({@link CommittedWrites}); {@code committed} tells from the
   * work's result whether it committed, so that the WARN says what happened ({@link
   * CommittedWrites#closeFailedAfterRollback} when it is {@code false}). An {@link Error} from that
   * close propagates.
   *
   * <p>When the work failed, its failure propagates and a failure of the close is handled by {@link
   * CommittedWrites#cleanupFailedOnFailure}: added to it as suppressed, unless it is the same
   * throwable, or an {@link Error} under a failure that is not one, which is thrown in its place.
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
  static <T> T onBorrowed(
      DataSource dataSource,
      Logger storeLog,
      String transaction,
      Work<T> work,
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
   * Runs {@code work} in one write transaction on {@code conn} and commits it; any exit without the
   * commit rolls the transaction back through {@link #rollback}. The caller holds the file's write
   * mutex ({@link SqliteWriter}).
   *
   * @param conn the connection, in autocommit mode
   * @param transaction what the work is, for the log record of a failed rollback (a constant, never
   *     an id)
   * @param work the work to run in the transaction
   * @param <T> the work's result
   * @return the work's result
   * @throws IllegalStateException if {@code conn} is in manual-commit mode
   * @throws SQLException if SQLite's write lock is not granted within {@code busy_timeout}, or the
   *     begin, a statement of the work or the commit fails (rolled back)
   */
  static <T> T inTransaction(Connection conn, String transaction, Work<T> work)
      throws SQLException {
    try (OpenTransaction open = open(conn, transaction)) {
      T result = work.run(conn);
      open.commit();
      return result;
    }
  }

  /**
   * Opens a write transaction on {@code conn} ({@link #begin}); the caller holds the file's write
   * mutex ({@link SqliteWriter}). The caller runs its statements, calls {@link
   * OpenTransaction#commit()} and closes the returned transaction, in a try-with-resources: closing
   * it without a commit rolls back ({@link #rollback}). A failed begin is rolled back unless it
   * proves the open transaction is not this call's ({@link #undoBegin}), and the failure propagates
   * unchanged.
   *
   * @param conn the connection, in autocommit mode
   * @param transaction what the transaction is, for the log record of a failed rollback (a
   *     constant, never an id)
   * @return the open transaction
   * @throws IllegalStateException if {@code conn} is in manual-commit mode
   * @throws SQLException if SQLite's write lock is not granted within {@code busy_timeout} ({@code
   *     SQLITE_BUSY}), or the begin fails otherwise
   */
  static OpenTransaction open(Connection conn, String transaction) throws SQLException {
    // Built before the begin: nothing is allocated between a begin that succeeded and the return,
    // so nothing thrown there can leave a transaction open with no one to end it.
    OpenTransaction open = new OpenTransaction(conn, transaction);
    try {
      begin(conn);
    } catch (Throwable beginFailure) {
      // Error exemption (cleanup then rethrow unchanged).
      undoBegin(conn, transaction, beginFailure);
      throw beginFailure;
    }
    return open;
  }

  /**
   * Ends what a failed {@link #open} may have begun. The driver can throw after {@code BEGIN
   * IMMEDIATE} took effect (from its own code after the native step, or from closing the
   * statement), so the transaction is rolled back first, as {@link OpenTransaction#close()} rolls
   * back: a pool returns an autocommit connection as it is, and one left with the transaction open
   * would hold SQLite's write lock, refuse its next begin, and keep the writes of its next
   * one-statement write from committing. A rollback that finds nothing open counts as done ({@link
   * #rollback}). Three failures prove that the begin opened nothing and skip the rollback: SQLite's
   * refusal of the write lock ({@code SQLITE_BUSY} and its extended codes), after which no
   * transaction is open, so a write that waited out {@code busy_timeout} issues no statement more;
   * and, where a rollback would end a transaction that is not this call's, the refusal of a
   * connection in manual-commit mode and SQLite's refusal of a begin inside an open transaction. An
   * Error of the rollback rides on {@code failure} as suppressed.
   */
  private static void undoBegin(Connection conn, String transaction, Throwable failure) {
    try {
      if (!beganNothing(failure)) {
        rollback(conn, transaction);
      }
    } catch (Throwable rollbackFailure) {
      // Error exemption (cleanup then rethrow unchanged).
      if (rollbackFailure != failure) {
        failure.addSuppressed(rollbackFailure);
      }
    }
  }

  /** Whether {@code failure} of a begin proves that the begin opened nothing of its own. */
  private static boolean beganNothing(Throwable failure) {
    return (failure instanceof IllegalStateException
            && MANUAL_COMMIT_CONNECTION.equals(failure.getMessage()))
        || (failure instanceof SQLiteException sqlite
            && (isTransactionWithinTransaction(sqlite) || isBusy(sqlite)));
  }

  /**
   * Whether {@code e}'s cause chain holds SQLite's refusal of a lock it waited for: {@code
   * SQLITE_BUSY}, {@code SQLITE_BUSY_TIMEOUT} or {@code SQLITE_BUSY_RECOVERY} on the first {@link
   * SQLiteException} of the chain. Another connection, or another process, held the database's lock
   * longer than {@code busy_timeout} (or was recovering a WAL file after a crash); this thread's
   * own batch holding the file's write lock is reported with {@code SQLITE_BUSY} as well ({@link
   * WriteLockHeldByOwnBatch}). {@code SQLITE_BUSY_SNAPSHOT} is not: it reports a stale read
   * snapshot, which the append paths map as a version conflict, not a lock not granted.
   *
   * <p>Public for {@code streamrune-sqlite-crypto}, whose key store tells the same condition apart.
   *
   * @param e the failure, or {@code null}
   * @return {@code true} when SQLite refused a lock it waited for
   */
  public static boolean isBusy(Throwable e) {
    SQLiteException sqlite = Causes.find(e, SQLiteException.class);
    if (sqlite == null) {
      return false;
    }
    SQLiteErrorCode code = sqlite.getResultCode();
    return code == SQLiteErrorCode.SQLITE_BUSY
        || code == SQLiteErrorCode.SQLITE_BUSY_TIMEOUT
        || code == SQLiteErrorCode.SQLITE_BUSY_RECOVERY;
  }

  /**
   * The refusal of a store write whose own thread holds the database file's write lock: the
   * projection batch or replay the thread runs on the same file, from inside whose updater the
   * write was made without joining the batch. It could not run before the updater returns, so it is
   * refused at once ({@link SqliteWriter}), with SQLite's code for a lock not granted, {@code
   * SQLITE_BUSY}. {@link SqliteEventStore#lockFailure} reports it as the misuse it is, an {@link
   * IllegalStateException} whose message says whose lock it is, with this exception attached as
   * suppressed, not as its cause.
   */
  static final class WriteLockHeldByOwnBatch extends SQLiteException {

    private static final long serialVersionUID = 1L;

    WriteLockHeldByOwnBatch(String message) {
      super(message, SQLiteErrorCode.SQLITE_BUSY);
    }
  }

  /**
   * Whether {@code e}, or a cause of it, is a {@link WriteLockHeldByOwnBatch}: the driver-level
   * failure that {@link SqliteEventStore#lockFailure} reports as an {@link IllegalStateException}.
   *
   * @param e the failure of a write, before it is mapped
   * @return {@code true} when this thread's own batch held the write lock the write waited for
   */
  static boolean isHeldByOwnBatch(Throwable e) {
    return Causes.find(e, WriteLockHeldByOwnBatch.class) != null;
  }

  /**
   * A write transaction {@link #open} began: holds SQLite's write lock until it is closed. Used by
   * one thread, the one that opened it, while it holds the file's write mutex.
   */
  static final class OpenTransaction implements AutoCloseable {

    private final Connection conn;
    private final String transaction;
    private boolean committed;

    private OpenTransaction(Connection conn, String transaction) {
      this.conn = conn;
      this.transaction = transaction;
    }

    /**
     * Commits the transaction. A failure propagates; the transaction may still be open, and {@link
     * #close()} rolls it back.
     *
     * @throws SQLException if the {@code COMMIT} fails
     */
    void commit() throws SQLException {
      SqliteTransactions.commit(conn);
      committed = true;
    }

    /**
     * Rolls the transaction back unless it committed. Never throws a {@code SQLException} or {@code
     * RuntimeException} (see {@link SqliteTransactions#rollback}).
     */
    @Override
    public void close() {
      if (!committed) {
        rollback(conn, transaction);
      }
    }
  }

  /**
   * Begins a write transaction with {@code BEGIN IMMEDIATE}. A failure, for example the write lock
   * not granted within {@code busy_timeout}, opened nothing and propagates. The statement alone:
   * the stores begin through {@link #open} or {@link #inTransaction}.
   *
   * @throws IllegalStateException if {@code conn} is in manual-commit mode
   */
  static void begin(Connection conn) throws SQLException {
    requireAutoCommit(conn);
    execute(conn, "BEGIN IMMEDIATE");
  }

  /**
   * Refuses a connection in manual-commit mode, before a write: also the check of a write that is
   * one statement in autocommit, which on such a connection would join a transaction that is not
   * the store's.
   *
   * @throws IllegalStateException if {@code conn} is in manual-commit mode
   */
  static void requireAutoCommit(Connection conn) throws SQLException {
    if (!conn.getAutoCommit()) {
      throw new IllegalStateException(MANUAL_COMMIT_CONNECTION);
    }
  }

  /**
   * Refuses a connection that has no transaction open, before a step whose checks are only sound
   * inside the caller's write transaction. sqlite-jdbc exposes no transaction state, so this probes
   * the way the driver itself does after each autocommit statement: a deferred {@code BEGIN}, which
   * takes no lock, fails with SQLITE_ERROR ("cannot start a transaction within a transaction") when
   * a transaction is open, and nothing changes. When it succeeds, no transaction was open: the
   * probe's own empty transaction is rolled back and the step refused.
   *
   * <p>The probe cannot see two steps the caller split across two transactions; keeping a check and
   * the write it guards in one transaction stays the caller's contract.
   *
   * @throws IllegalStateException if {@code conn} has no transaction open ({@link
   *     #NO_OPEN_TRANSACTION}); nothing is left open
   * @throws SQLException if the probe fails for another reason
   */
  static void requireOpenTransaction(Connection conn) throws SQLException {
    if (!hasOpenTransaction(conn)) {
      throw new IllegalStateException(NO_OPEN_TRANSACTION);
    }
  }

  /**
   * Whether {@code conn} has a transaction open, probed as {@link #requireOpenTransaction} probes
   * it: a deferred {@code BEGIN}, which takes no lock, refused inside an open transaction; when it
   * succeeds, its own empty transaction is rolled back and nothing changes.
   *
   * @throws SQLException if the probe fails for another reason
   */
  static boolean hasOpenTransaction(Connection conn) throws SQLException {
    try (Statement statement = conn.createStatement()) {
      try {
        statement.execute("BEGIN");
      } catch (SQLiteException e) {
        if (isTransactionWithinTransaction(e)) {
          return true;
        }
        throw e;
      }
      statement.execute("ROLLBACK");
    }
    return false;
  }

  /** Whether {@code e} is SQLite's SQLITE_ERROR refusing a BEGIN inside an open transaction. */
  private static boolean isTransactionWithinTransaction(SQLiteException e) {
    String message = e.getMessage();
    return e.getResultCode() == SQLiteErrorCode.SQLITE_ERROR
        && message != null
        && message.contains(TRANSACTION_WITHIN_TRANSACTION);
  }

  /**
   * Commits the transaction {@link #begin} opened. A failure propagates; the transaction may still
   * be open, so the caller rolls it back.
   */
  static void commit(Connection conn) throws SQLException {
    execute(conn, "COMMIT");
  }

  /**
   * Rolls back the transaction {@link #begin} opened, and returns {@code true}; returns {@code
   * false} when the rollback failed and the physical connection was closed instead. A {@code
   * SQLException} or {@code RuntimeException} is logged, never thrown, so it cannot replace the
   * exception in flight; an {@link Error} propagates, after the close.
   *
   * @param transaction what the transaction was, for the log record (a constant, never an id)
   */
  static boolean rollback(Connection conn, String transaction) {
    boolean rolledBack = false;
    try {
      execute(conn, "ROLLBACK");
      rolledBack = true;
    } catch (SQLException rollbackFailure) {
      if (isNoTransactionActive(rollbackFailure)) {
        // SQLite rolled the transaction back by itself (SQLITE_FULL, SQLITE_IOERR, ...).
        rolledBack = true;
      } else {
        logRollbackFailure(transaction, rollbackFailure);
      }
    } catch (RuntimeException rollbackFailure) {
      logRollbackFailure(transaction, rollbackFailure);
    } finally {
      if (!rolledBack) {
        closePhysicalQuietly(conn);
      }
    }
    return rolledBack;
  }

  /** Whether {@code e} is SQLite's SQLITE_ERROR "cannot rollback - no transaction is active". */
  private static boolean isNoTransactionActive(SQLException e) {
    String message = e.getMessage();
    return e instanceof SQLiteException sqlite
        && sqlite.getResultCode() == SQLiteErrorCode.SQLITE_ERROR
        && message != null
        && message.contains(NO_TRANSACTION_ACTIVE);
  }

  private static void logRollbackFailure(String transaction, Exception rollbackFailure) {
    log.warn(
        "Rollback of an uncommitted {} transaction failed; closing the SQLite connection so that"
            + " SQLite rolls it back and releases the write lock: {}",
        transaction,
        rollbackFailure.toString());
  }

  /**
   * Closes the physical SQLite connection under {@code conn}: SQLite rolls back its open
   * transaction and releases the write lock. The pool does not learn of it when the caller returns
   * its wrapper: HikariCP evicts it when a borrow finds it unused for longer than the alive-bypass
   * window (500 ms) and validates it, when its keepalive check validates it while it idles, or when
   * {@code maxLifetime} retires it; until then every call on it fails cleanly and it holds no lock
   * (see the class Javadoc). Never throws a {@code SQLException} or {@code RuntimeException}.
   */
  static void closePhysicalQuietly(Connection conn) {
    try {
      conn.unwrap(SQLiteConnection.class).close();
    } catch (SQLException | RuntimeException closeFailure) {
      log.warn(
          "Failed to close a SQLite connection whose rollback failed: {}", closeFailure.toString());
    }
  }

  private static void execute(Connection conn, String sql) throws SQLException {
    try (Statement statement = conn.createStatement()) {
      statement.execute(sql);
    }
  }
}
