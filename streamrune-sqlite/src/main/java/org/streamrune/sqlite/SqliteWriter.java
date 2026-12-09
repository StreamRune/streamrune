package org.streamrune.sqlite;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sqlite.SQLiteConnection;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;
import org.streamrune.core.EventStoreException;
import org.streamrune.runtime.jdbc.Connections;

/**
 * The store writes of one {@link SqliteDatabase} handle: every write of a SQLite store runs here,
 * on the handle's write connection, one at a time per database file. Reads do not come here; they
 * borrow from the application's pool.
 *
 * <p><b>The write connection.</b> SQLite lets one connection write to a file at a time, so a writer
 * needs one connection, and it need not come from the pool on every write. The handle borrows one
 * connection from the application's {@link DataSource} on its first store write and keeps it until
 * {@link #close()}. Every store write runs on it ({@link SqliteTransactions} holds the begin,
 * commit and rollback rules), so store writes never compete with reads for the pool's connections:
 * a writer that waits holds none, and a write does not wait for one that a read holds. The
 * connection stays in autocommit between writes, so it holds no lock and no read snapshot while it
 * idles.
 *
 * <p><b>The file's write mutex.</b> SQLite's write lock is waited for inside the driver's native
 * call, where its busy handler sleeps: a virtual thread waiting there never unmounts, it keeps its
 * carrier for up to {@code busy_timeout}. So each database file has one mutex in this process,
 * fair, first come first served, shared by every handle on the file. A store write takes it before
 * it touches the write connection and releases it after its {@code COMMIT} or {@code ROLLBACK}:
 * writers queue in Java, where a virtual thread parks and frees its carrier, and the holder finds
 * SQLite's lock free. The mutex also guards the write connection: only its holder uses it. The wait
 * is bounded by the {@code busy_timeout} {@link SqliteDatabase#open} read from a connection of the
 * data source, is not interruptible (as the native wait is not; the interrupt status is kept), and
 * ends in the failure SQLite itself reports for a lock not granted, {@code SQLITE_BUSY}, so every
 * store reports it as it reports SQLite's own refusal.
 *
 * <p><b>The first write, and a replacement.</b> The connection is borrowed under the mutex, only
 * when the handle holds none: on the first store write, and after the handle dropped a broken one.
 * That borrow waits at most the pool's own connection timeout, and it is the only place a store
 * write waits for the pool. A write that finds the connection closed (a failed {@code ROLLBACK}
 * closed the physical connection, see {@link SqliteTransactions#rollback}; the pool or the
 * application closed it) returns it to the pool and borrows another first. A write that failed
 * leaves the connection held only when it is usable and has no transaction open; otherwise the
 * connection goes back to the pool at once and the next write borrows another. A pool may hand the
 * broken connection straight back (HikariCP validates only a connection that idled longer than its
 * alive-bypass window); a borrow that gets a closed connection borrows once more while it holds
 * that one, so the pool hands out another, and returns it. A connection in manual-commit mode is
 * refused with {@link IllegalStateException} ({@link SqliteTransactions#MANUAL_COMMIT_CONNECTION})
 * and returned.
 *
 * <p><b>The same thread.</b> A thread that holds the mutex is inside a store write of the file: the
 * only one whose work runs application code is a projection batch or dead-letter replay, whose
 * updater runs while the batch holds the write lock. A store write from inside that updater that
 * does not join the batch ({@link SqliteWriteTransaction}) could not run before the batch ends, so
 * it is refused at once with {@link SqliteTransactions.WriteLockHeldByOwnBatch}, a {@code
 * SQLITE_BUSY} that {@link SqliteEventStore#lockFailure} reports as the misuse it is, an {@link
 * IllegalStateException} naming the thread's own batch. A write that joins the batch runs on the
 * batch's connection and comes nowhere near this class.
 *
 * <p><b>Close.</b> {@link #close()} (also the release of {@code
 * BackendStores.releaseConnections()}) waits for the mutex (at most {@code busy_timeout}), returns
 * the connection to the pool and releases the mutex; a writer that never borrowed returns at once.
 * When a write of any handle on the file holds the mutex longer, close logs it and returns, and the
 * thread that releases the mutex next returns the connection. A store built on a closed handle
 * still writes, as before the close: each write borrows a connection of its own, waits for the
 * mutex holding it, writes and returns it ({@link SqliteTransactions#onBorrowed}). The products of
 * the SQLite crypto backend, built on a handle that is closed once they are built, write through
 * the open handle on the same data source when there is one ({@link SqliteDatabase#sharedWriter}).
 *
 * <p><b>Lock order.</b> A store write takes, in this order: the file's mutex (bounded by {@code
 * busy_timeout}, holding nothing of this write); on the first write or after a replacement only, a
 * connection of the pool (bounded by the pool's connection timeout); SQLite's write lock ({@code
 * BEGIN IMMEDIATE}, or the one statement of a write in autocommit, bounded by {@code
 * busy_timeout}); then, inside the transaction, what its statements and, for a batch, the
 * application's updater need. Every wait has a bound of its own, so a wait cycle ends when its
 * first wait does. The cycles that can form, each with its bound:
 *
 * <ul>
 *   <li>The pool, against a batch's updater: the batch holds the mutex and the write connection
 *       while its updater borrows a connection of the pool (bounded by the pool's timeout). A
 *       queued store writer holds no connection, so only threads that hold a connection of their
 *       own while they wait for the mutex can stand in its way: an application thread that keeps a
 *       connection of the same pool around a store call, or a write through a closed handle. Each
 *       of those waits at most {@code busy_timeout}. Readers hold connections but wait for nothing
 *       the batch holds.
 *   <li>The pool, against the first borrow: the writer that borrows the write connection holds the
 *       mutex while it waits for the pool, against the same two kinds of thread; the bounds are the
 *       pool's timeout and their {@code busy_timeout}. While it waits, the writers queued behind it
 *       spend their own {@code busy_timeout}.
 *   <li>SQLite's lock: an application transaction on the same file, or the schema migration, holds
 *       it without the mutex. The mutex's holder then waits for it in the driver, at most {@code
 *       busy_timeout}, and the writers behind it wait for the mutex. A writer can so wait {@code
 *       busy_timeout} for the mutex and, in this case only, {@code busy_timeout} again for SQLite's
 *       lock. An application thread that calls a store inside its own transaction waits for the
 *       mutex while it holds the lock the holder waits for; one of the two fails after {@code
 *       busy_timeout}.
 *   <li>Two files: a batch on one file whose updater writes to a store of another takes the second
 *       file's mutex inside the first. Two such batches in opposite directions wait for each other,
 *       and one fails after {@code busy_timeout}.
 *   <li>The same thread and file: refused at once, as above; no wait.
 *   <li>The crypto cache's subject stripe ({@code CachedCryptoEngine}): a batch decrypting on a
 *       cache miss waits at most 250 ms for the stripe an erasure holds, then decrypts without it;
 *       the erasure waits for the mutex, holding no connection, at most {@code busy_timeout}.
 *   <li>The table-creation monitor of {@link SqliteProjectionRepository}: the thread that creates a
 *       table holds it while it waits for the mutex, at most {@code busy_timeout}.
 *   <li>The instance-guard registry lock: taken to open and to release a handle's guard. Its holder
 *       never takes the mutex, so no cycle runs through it; a handle closed from inside a write
 *       takes it while that write's thread holds the mutex, which is harmless for that reason.
 *   <li>Close: waits for the mutex holding nothing, at most {@code busy_timeout}; from inside the
 *       batch's own updater, or for a writer that never borrowed, it does not wait.
 *   <li>The {@code -wal} truncation after an erasure ({@link SqliteTransactions#truncateWal}): it
 *       takes the mutex like a store write, then, holding it, SQLite's write lock while it waits
 *       for the connections that still read the {@code -wal} file, at most {@link
 *       SqliteTransactions#WAL_TRUNCATION_WAIT_MILLIS} (its connection's {@code busy_timeout} is
 *       lowered to that for the checkpoint). The writers behind it, and an application writer
 *       outside the mutex, wait that long at most; when the readers do not finish in time it gives
 *       up and holds nothing.
 * </ul>
 *
 * <p>It is memory only: it changes no statement and no crash point.
 */
final class SqliteWriter {

  private static final Logger log = LoggerFactory.getLogger(SqliteWriter.class);

  /** The message of the mutex's timeout, which carries SQLite's code for a lock not granted. */
  static final String WRITE_LOCK_TIMEOUT =
      "[SQLITE_BUSY] The database file is locked (another write transaction of this process held"
          + " the write lock for longer than this connection's busy_timeout of %d ms)";

  /** The message of a store write refused because its own thread holds the file's write lock. */
  static final String OWN_WRITE_LOCK =
      "[SQLITE_BUSY] The database file is locked (this thread holds the file's write lock itself,"
          + " in a write transaction that cannot end before this write returns)";

  /**
   * The write mutex of one database file, shared by every handle on the file, and the writers of
   * the file whose {@link #close()} gave up waiting for it while still holding a connection: the
   * next thread that releases the mutex returns their connections.
   */
  private static final class FileWriteLock {
    private final ReentrantLock mutex = new ReentrantLock(true);
    private final Set<SqliteWriter> returnPending = ConcurrentHashMap.newKeySet();
  }

  /**
   * The write locks by canonical database file. One entry per database file this process writes
   * through the stores; never removed.
   */
  private static final ConcurrentHashMap<Path, FileWriteLock> LOCK_BY_FILE =
      new ConcurrentHashMap<>();

  private final DataSource dataSource;
  private final Path file;
  private final FileWriteLock fileLock;
  private final ReentrantLock mutex;
  private final long busyTimeoutMillis;

  /** Set by {@link #close()}: the write connection goes back, and later writes borrow their own. */
  private volatile boolean closed;

  /**
   * Set before a write connection is borrowed and cleared once it is returned: a writer that holds
   * nothing has nothing to return, and its {@link #close()} does not wait. Both writes happen under
   * the mutex; {@link #close()} reads it after it set {@link #closed}, and a write that borrows
   * reads {@link #closed} when it releases the mutex, so with both volatile either the close sees
   * the borrow or the write sees the close and returns what it borrowed.
   */
  private volatile boolean mayHold;

  /** The write connection, or {@code null}; guarded by {@link #mutex}. */
  private Connection held;

  /** Whether a write of this handle runs on {@link #held} right now; guarded by {@link #mutex}. */
  private boolean inUse;

  /** Whether the write running now borrowed {@link #held} itself; guarded by {@link #mutex}. */
  private boolean borrowedNow;

  /**
   * @param dataSource the application's pool, which lends the write connection
   * @param file the canonical database file, which keys the write mutex
   * @param busyTimeoutMillis the bound of the wait for the mutex: the connections' {@code
   *     busy_timeout}
   */
  SqliteWriter(DataSource dataSource, Path file, long busyTimeoutMillis) {
    this.dataSource = dataSource;
    this.file = file;
    this.fileLock = LOCK_BY_FILE.computeIfAbsent(file, f -> new FileWriteLock());
    this.mutex = fileLock.mutex;
    this.busyTimeoutMillis = Math.max(0, busyTimeoutMillis);
  }

  /**
   * The one way a SQLite store runs a write transaction: runs {@code work} in one write transaction
   * on the write connection ({@link #inTransaction}). The work reports its outcome (a row count, a
   * stale view) as its result, never as an exception.
   *
   * <p>Failures, the same for every store that calls it:
   *
   * <ul>
   *   <li>the file's write mutex or SQLite's write lock not granted within {@code busy_timeout}: a
   *       {@link org.streamrune.core.StoreBusyException} whose message names {@code what} and the
   *       cause; a write from inside the thread's own batch: an {@link IllegalStateException} that
   *       says so, with no cause; a same-connection lock ({@code SQLITE_LOCKED}): an {@link
   *       EventStoreException} whose message names {@code what} and the cause ({@link
   *       SqliteEventStore#lockFailure});
   *   <li>any other {@link SQLException}, from borrowing the connection (an unchecked failure of
   *       the {@link DataSource} included, which the borrow reports as one), the work or the {@code
   *       COMMIT}: an {@link EventStoreException} with {@code failureMessage};
   *   <li>an {@link UnsupportedOperationException}, of the driver, a connection wrapper or the
   *       work: an {@link EventStoreException} with {@code failureMessage}, since a runner reads
   *       one from a store write it probes as "this store does not implement it";
   *   <li>any other {@link RuntimeException} raised by the work itself, or by the checks before the
   *       write (a connection in manual-commit mode: {@link IllegalStateException} ({@link
   *       SqliteTransactions#MANUAL_COMMIT_CONNECTION}), before anything is written, a
   *       configuration error a retry cannot heal): unchanged.
   * </ul>
   *
   * Every failure before the commit rolls the transaction back.
   *
   * @param storeLog the store's logger, for the WARN of a close that fails after the commit on a
   *     closed handle
   * @param transaction what the work is, for the log records of a failed rollback or close (a
   *     constant, never an id)
   * @param what what the write is, for the message of a lock failure (may name an id, sanitized)
   * @param failureMessage the message of any other failure (may name an id, sanitized)
   * @param work the work to run in the transaction
   * @param <T> the work's result
   * @return the work's result
   * @throws IllegalStateException if the connection is in manual-commit mode, or the write is made
   *     from inside the thread's own batch
   * @throws EventStoreException if the write fails, also with an {@link
   *     UnsupportedOperationException} of the driver or the work as the cause
   */
  <T> T write(
      Logger storeLog,
      String transaction,
      String what,
      String failureMessage,
      SqliteTransactions.Work<T> work) {
    try {
      return inTransaction(storeLog, transaction, work);
    } catch (SQLException e) {
      RuntimeException lockFailure = SqliteEventStore.lockFailure(e, what);
      throw lockFailure != null ? lockFailure : new EventStoreException(failureMessage, e);
    } catch (UnsupportedOperationException e) {
      // A runner reads one from a store write it probes (the saga dead-letter shield clear) as
      // "this store does not implement it"; one the driver or a connection wrapper raises is a
      // failure of the storage.
      throw new EventStoreException(failureMessage, e);
    }
  }

  /**
   * Runs {@code work} in one write transaction on the write connection ({@link
   * SqliteTransactions#inTransaction}), under the rule of {@link #onWriteConnection}.
   *
   * @param storeLog the store's logger, for the WARN of a close that fails after the commit on a
   *     closed handle
   * @param transaction what the work is, for the log records of a failed rollback (a constant)
   * @param work the work to run in the transaction
   * @param <T> the work's result
   * @return the work's result
   * @throws IllegalStateException if the connection is in manual-commit mode, before anything is
   *     written
   * @throws SQLException as {@link #onWriteConnection} and {@link SqliteTransactions#inTransaction}
   *     throw
   */
  <T> T inTransaction(Logger storeLog, String transaction, SqliteTransactions.Work<T> work)
      throws SQLException {
    return onWriteConnection(
        storeLog, transaction, conn -> SqliteTransactions.inTransaction(conn, transaction, work));
  }

  /**
   * Runs {@code statement}, one write in autocommit with no {@code BEGIN}, on the write connection,
   * under the rule of {@link #onWriteConnection}: SQLite runs it as one transaction of its own,
   * which takes the write lock when the statement starts (waiting at most {@code busy_timeout}) and
   * commits all of it or nothing.
   *
   * @param storeLog the store's logger, for the WARN of a close that fails after the statement on a
   *     closed handle
   * @param transaction what the write is, for the log record of a failed close (a constant)
   * @param statement the one write statement
   * @param <T> the statement's result
   * @return the statement's result
   * @throws IllegalStateException if the connection is in manual-commit mode, before anything is
   *     written
   * @throws SQLException as {@link #onWriteConnection} throws, or if the statement fails
   */
  <T> T writeStatement(Logger storeLog, String transaction, SqliteTransactions.Work<T> statement)
      throws SQLException {
    return onWriteConnection(storeLog, transaction, statement);
  }

  /**
   * As {@link #onWriteConnection(Logger, String, SqliteTransactions.Work, Predicate)}, for a work
   * whose every result means that it committed.
   */
  <T> T onWriteConnection(Logger storeLog, String transaction, SqliteTransactions.Work<T> work)
      throws SQLException {
    return onWriteConnection(storeLog, transaction, work, result -> true);
  }

  /**
   * Runs {@code work} on the write connection while this thread holds the file's write mutex, for a
   * work that commits its writes itself, or rolls back, before it returns (it opens its transaction
   * with {@link SqliteTransactions#open} or {@link SqliteTransactions#inTransaction}). The mutex is
   * released, and the connection left held only when it is usable and has no transaction open, on
   * every exit.
   *
   * <p>On a closed handle the work runs on a connection borrowed for it, returned afterwards under
   * the rule of {@link SqliteTransactions#onBorrowed}; {@code committed} tells that rule from the
   * work's result whether it committed.
   *
   * @param storeLog the store's logger, for the WARN of a close that fails after the work on a
   *     closed handle
   * @param transaction what the work is, for the log record of a failed close (a constant)
   * @param work the work, which commits its writes, or rolls back, before it returns
   * @param committed whether a result of the work means that it committed
   * @param <T> the work's result
   * @return the work's result
   * @throws IllegalStateException if the connection is in manual-commit mode, before anything is
   *     written
   * @throws SQLException with {@code SQLITE_BUSY} if this thread already holds the file's write
   *     lock ({@link SqliteTransactions.WriteLockHeldByOwnBatch}) or the mutex is not granted
   *     within {@code busy_timeout}; if borrowing the connection fails; or as the work throws
   */
  <T> T onWriteConnection(
      Logger storeLog,
      String transaction,
      SqliteTransactions.Work<T> work,
      Predicate<? super T> committed)
      throws SQLException {
    if (mutex.isHeldByCurrentThread()) {
      throw new SqliteTransactions.WriteLockHeldByOwnBatch(OWN_WRITE_LOCK);
    }
    if (closed) {
      return SqliteTransactions.onBorrowed(
          dataSource,
          storeLog,
          transaction,
          conn -> {
            SqliteTransactions.requireAutoCommit(conn);
            awaitMutex();
            try {
              return work.run(conn);
            } finally {
              releaseMutex();
            }
          },
          committed);
    }
    awaitMutex();
    try {
      return onHeldConnection(work);
    } finally {
      releaseMutex();
    }
  }

  /** Runs {@code work} on the write connection, borrowing it first when the handle holds none. */
  private <T> T onHeldConnection(SqliteTransactions.Work<T> work) throws SQLException {
    boolean failed = true;
    try {
      Connection conn = writeConnection();
      inUse = true;
      T result = work.run(conn);
      failed = false;
      return result;
    } finally {
      inUse = false;
      if (failed) {
        keepOnlyIfClean();
      }
    }
  }

  /**
   * The write connection, in autocommit: the one held, when it is usable; otherwise one borrowed
   * now.
   */
  private Connection writeConnection() throws SQLException {
    if (held != null && !usable(held)) {
      returnHeld();
    }
    borrowedNow = false;
    if (held == null) {
      mayHold = true;
      held = borrowUsable();
      borrowedNow = true;
    }
    try {
      SqliteTransactions.requireAutoCommit(held);
    } catch (IllegalStateException manualCommit) {
      returnHeld();
      throw manualCommit;
    }
    return held;
  }

  /**
   * A connection borrowed from the pool, usable when the pool has one. A pool can hand back at once
   * the broken connection this writer just returned (HikariCP validates only a connection that
   * idled longer than its alive-bypass window, 500 ms): then a second one is borrowed while the
   * broken one is still held, so the pool hands out another, and the broken one is returned.
   */
  private Connection borrowUsable() throws SQLException {
    Connection borrowed = Connections.borrow(dataSource);
    if (usable(borrowed)) {
      return borrowed;
    }
    try {
      return Connections.borrow(dataSource);
    } finally {
      returnQuietly(borrowed);
    }
  }

  /**
   * After a failed write: returns the connection unless it is usable and has no transaction open,
   * so the next write never inherits a broken connection or a transaction left open. A transaction
   * open on a connection an earlier write of this handle borrowed can only be this handle's own, on
   * a pool that lends a physical connection to one borrower at a time (the pool rule of the guide),
   * since nothing else runs statements on it: its physical connection is closed first, so SQLite
   * rolls it back and releases the write lock (a pool's return does not end a transaction on a
   * connection in autocommit). On a connection borrowed by this very write the transaction may be
   * someone else's (a data source that hands out one physical connection), and it is left alone.
   */
  private void keepOnlyIfClean() {
    if (held == null) {
      return;
    }
    if (!usable(held)) {
      returnHeld();
    } else if (hasTransactionOpen(held)) {
      if (!borrowedNow) {
        SqliteTransactions.closePhysicalQuietly(held);
      }
      returnHeld();
    }
  }

  /** Whether the connection and its physical SQLite connection are open. */
  private static boolean usable(Connection conn) {
    try {
      return !conn.isClosed() && !conn.unwrap(SQLiteConnection.class).isClosed();
    } catch (SQLException | RuntimeException _) {
      return false;
    }
  }

  /**
   * Whether {@code conn} has a transaction open; {@code true} when that cannot be told. The probe
   * runs on the driver's connection ({@link SqliteTransactions#hasOpenTransaction}).
   */
  private static boolean hasTransactionOpen(Connection conn) {
    try {
      return SqliteTransactions.hasOpenTransaction(conn.unwrap(SQLiteConnection.class));
    } catch (SQLException | RuntimeException _) {
      return true;
    }
  }

  /**
   * Returns the held connection to the pool and drops it; does nothing when none is held. A {@code
   * SQLException} or {@code RuntimeException} of the return is logged, never thrown, so it cannot
   * fail a write that committed or replace the failure in flight; an {@link Error} propagates.
   */
  private void returnHeld() {
    Connection conn = held;
    if (conn == null) {
      return;
    }
    held = null;
    // Nothing is held any more: a close after this has nothing to wait for. A later borrow sets
    // the flag again before it borrows.
    mayHold = false;
    returnQuietly(conn);
  }

  /** Returns {@code conn} to the pool; a failure is logged as {@link #returnHeld} says. */
  private void returnQuietly(Connection conn) {
    try {
      conn.close();
    } catch (SQLException | RuntimeException closeFailure) {
      log.warn(
          "Returning the write connection of the SQLite database {} to the pool failed: {}",
          file,
          closeFailure.toString());
    }
  }

  /**
   * Waits for the file's write mutex, at most {@code busy_timeout}. The wait is not interruptible:
   * an interrupt leaves the thread's interrupt status set and the wait goes on, as the wait for
   * SQLite's own lock does.
   *
   * @throws SQLException with {@code SQLITE_BUSY} if the mutex is not granted in time; then nothing
   *     is held
   */
  private void awaitMutex() throws SQLException {
    if (!tryLockUninterruptibly(mutex, busyTimeoutMillis)) {
      throw new SQLiteException(
          String.format(WRITE_LOCK_TIMEOUT, busyTimeoutMillis), SQLiteErrorCode.SQLITE_BUSY);
    }
  }

  /**
   * Releases the mutex this thread holds. Before that, on a closed handle the held connection goes
   * back, and so do the connections of every writer of the file whose {@link #close()} gave up
   * waiting ({@link #returnPending()}).
   */
  private void releaseMutex() {
    try {
      if (closed) {
        returnHeld();
      }
      returnPending();
    } finally {
      mutex.unlock();
    }
    returnPendingIfFree();
  }

  /**
   * Returns the connections of the writers of the file whose {@link #close()} gave up waiting for
   * the mutex, each once: the writers pending when the pass starts. Called while this thread holds
   * the mutex and its own write has ended: the holder is the only thread inside a write of the
   * file, so none of those connections is in use.
   */
  private void returnPending() {
    for (SqliteWriter pending : List.copyOf(fileLock.returnPending)) {
      if (fileLock.returnPending.remove(pending)) {
        pending.returnHeld();
      }
    }
  }

  /**
   * After this thread unlocked the file's mutex: while writers are pending and the mutex is free,
   * takes it and returns their connections.
   *
   * <p>No pending writer is left behind. A closer joins the set before it tries the mutex, and
   * every thread that unlocks the mutex looks at the set after its unlock. When the closer's try
   * fails, some thread holds the mutex at that moment; its unlock comes after the joining, so its
   * look after the unlock finds the entry and it takes the mutex again, or finds it taken by a
   * thread that will look in turn after its own unlock. When the closer's try succeeds, it returns
   * the entry itself. So an entry is returned no later than the end of the hold that was in
   * progress when it joined, plus the passes of the threads that pass the mutex on.
   *
   * <p>Each connection is returned once: an entry leaves the set by a {@code remove} that succeeds
   * once, under the mutex, and {@link #returnHeld()} clears the field before it returns the
   * connection. The loop ends: each turn either fails to take the mutex, which ends it, or takes it
   * and removes every entry present at that moment; it turns again only for entries that joined
   * after, each from a close that waited {@code busy_timeout} first.
   */
  private void returnPendingIfFree() {
    while (!fileLock.returnPending.isEmpty() && mutex.tryLock()) {
      try {
        returnPending();
      } finally {
        mutex.unlock();
      }
    }
  }

  /**
   * Returns the write connection to the pool, waiting at most {@code busy_timeout} for a write in
   * flight; later writes borrow a connection of their own. A writer that never borrowed returns at
   * once. When this thread's own write runs on the connection (a batch's updater closing the
   * handle), that write returns it when it ends. When the wait times out, the writer joins the
   * file's pending returns, and the threads that unlock the file's mutex return the connection,
   * once, no later than the end of the hold in progress when it joined ({@link
   * #returnPendingIfFree()}). Calling it again returns nothing more.
   */
  void close() {
    closed = true;
    if (!mayHold) {
      // Nothing is held. A write racing this close sets mayHold before it borrows and reads closed
      // when it releases the mutex, so it returns what it borrowed.
      return;
    }
    if (mutex.isHeldByCurrentThread()) {
      if (!inUse) {
        returnHeld();
      }
      return;
    }
    if (tryLockUninterruptibly(mutex, busyTimeoutMillis)) {
      try {
        returnHeld();
        returnPending();
      } finally {
        mutex.unlock();
      }
      returnPendingIfFree();
      return;
    }
    log.warn(
        "Returning the write connection of the SQLite database {} waited longer than busy_timeout"
            + " ({} ms) for a write in flight; the connection goes back to the pool when the write"
            + " that holds the file's write lock ends",
        file,
        busyTimeoutMillis);
    fileLock.returnPending.add(this);
    returnPendingIfFree();
  }

  /**
   * {@link ReentrantLock#tryLock(long, TimeUnit)} that an interrupt does not end: the wait goes on
   * for what is left of {@code millis}, and the thread's interrupt status is set when it returns. A
   * thread whose status is already set waits too.
   */
  private static boolean tryLockUninterruptibly(ReentrantLock lock, long millis) {
    boolean interrupted = Thread.interrupted();
    try {
      long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
      while (true) {
        try {
          return lock.tryLock(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException _) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
