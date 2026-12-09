package org.streamrune.sqlite;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sqlite.SQLiteConnection;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.types.LogSanitizer;

/**
 * A SQLite database file opened for StreamRune: the {@link DataSource} of the application's pool,
 * checked, and guarded against a second application instance.
 *
 * <p>Every SQLite store takes a {@code SqliteDatabase}, never a bare {@link DataSource}, so no
 * store exists on a file that is not guarded. {@link #open(DataSource)} borrows one connection and
 * fails at startup, before anything is written, when:
 *
 * <ul>
 *   <li>the data source does not produce SQLite connections;
 *   <li>the database is in-memory or temporary ({@code jdbc:sqlite::memory:}, {@code mode=memory},
 *       an empty file name): each pooled connection would get a private database;
 *   <li>the connection has other databases attached ({@code ATTACH DATABASE}): their files would be
 *       outside the instance guard;
 *   <li>the SQLite library is older than {@code 3.45.0};
 *   <li>a connection setting differs from what StreamRune requires: {@code journal_mode=WAL},
 *       {@code synchronous=FULL} (or the stricter {@code EXTRA}), {@code foreign_keys=ON}, a {@code
 *       busy_timeout} above 0 (5000 ms is the documented value), {@code transaction_mode=IMMEDIATE}
 *       and {@code secure_delete=ON}, with which SQLite overwrites what it deletes and the pages a
 *       delete frees, so that an erased key or a purged row does not stay in its page. The
 *       application sets them in the pool's connection properties, for example as JDBC URL
 *       parameters;
 *   <li>the database file has more than one hard link, another process holds the instance guard of
 *       the file, or the guard cannot be taken ({@link SqliteGuardException}).
 * </ul>
 *
 * <p><b>The instance guard.</b> A SQLite database serves exactly one application instance: a second
 * instance on the same file would apply projections twice and deliver outbox entries twice. The
 * guard is an exclusive operating-system lock on {@code <database-file>.lock}, next to the database
 * file. Every handle on one file in this JVM shares the lock and counts as one reference to it; the
 * lock is released when the last handle closes, and the operating system releases it when the
 * process ends, so a crashed instance never blocks a restart. On Linux and macOS the lock is a
 * {@code flock(2)}, so other code that opens and closes the lock file does not release it.
 *
 * <p>The guard identifies a database by the canonical path it is opened under, so it cannot see
 * through three setups, which therefore must not be used:
 *
 * <ul>
 *   <li>deleting the lock file while an instance runs: a second instance would lock a new file of
 *       that name. This JVM refuses to open the database again when it notices;
 *   <li>hard links: a second name of the database file would get a lock file of its own. A file
 *       with more than one link is refused on POSIX systems;
 *   <li>mounting the database <em>file</em> on its own into two containers (a single-file bind
 *       mount): each container would create its own lock file next to its mount point. Mount the
 *       directory that holds the database instead. This cannot be detected.
 * </ul>
 *
 * <p><b>Schema.</b> {@link #migrate(SqliteSchemaSeries)} applies a schema series with Flyway and
 * {@link #validate(SqliteSchemaSeries)} checks it; both run on this handle's data source, under the
 * instance guard.
 *
 * <p><b>The write connection.</b> Every store write of the handle runs on one connection, which the
 * handle borrows from the data source on its first store write and keeps until {@link #close()};
 * reads borrow from the data source as they go. So store writes never wait for a connection a read
 * holds, and a store writer that waits for another write holds none. The data source must therefore
 * allow one connection per open handle, held for its writes, plus at least one for the reads. A
 * pool that reports connections held longer than a threshold (HikariCP's {@code
 * leakDetectionThreshold}) reports this one. A container that may close the data source before the
 * handle calls {@link #releaseWriteConnection()} first. See {@link SqliteWriter}.
 *
 * <p>{@link #close()} returns the write connection and releases this handle's reference to the
 * guard. It does not close the data source, which belongs to the application: close the handle
 * first.
 */
public final class SqliteDatabase implements AutoCloseable {

  private static final Logger log = LoggerFactory.getLogger(SqliteDatabase.class);

  /** The refusal of a data source that hands out connections in manual-commit mode. */
  static final String MANUAL_COMMIT_POOL =
      "The data source hands out SQLite connections in manual-commit mode (autoCommit=false)."
          + " With transaction_mode=IMMEDIATE the driver opens a write transaction as soon as a"
          + " connection enters manual commit, so every such connection idling in the pool holds"
          + " the database's write lock, and no other connection can write. Configure the pool"
          + " to hand out connections in autocommit mode (for HikariCP: autoCommit=true, its"
          + " default).";

  /**
   * What the open handles of one database file share: the handles themselves, so that a closed
   * handle's crypto products find the long-lived handle on the same data source ({@link
   * #sharedWriter()}), and the file's append signal.
   */
  private static final class OpenFile {
    private final Set<SqliteDatabase> handles = ConcurrentHashMap.newKeySet();
    private final SqliteAppendSignal appendSignal = new SqliteAppendSignal();
  }

  /** The open files by canonical path; a file leaves with its last handle. */
  private static final ConcurrentHashMap<Path, OpenFile> OPEN_BY_FILE = new ConcurrentHashMap<>();

  private final DataSource dataSource;
  private final InstanceGuardRegistry.Lease guard;
  private final SqliteWriter writer;
  private final SqliteAppendSignal appendSignal;

  private SqliteDatabase(
      DataSource dataSource,
      InstanceGuardRegistry.Lease guard,
      long busyTimeoutMillis,
      SqliteAppendSignal appendSignal) {
    this.dataSource = dataSource;
    this.guard = guard;
    this.appendSignal = appendSignal;
    this.writer = new SqliteWriter(dataSource, guard.databaseFile(), busyTimeoutMillis);
  }

  /**
   * Opens the SQLite database behind {@code dataSource}: checks the connection, then takes a
   * reference to the instance guard of its file.
   *
   * <p>All checks read one borrowed connection and write nothing; it also tells the {@code
   * busy_timeout} that bounds a store write's wait for the file's write mutex. The guard is taken
   * last, after the connection is returned, so a refused database leaves no reference behind. The
   * write connection is borrowed later, by the first store write.
   *
   * @param dataSource the application's pool of SQLite connections
   * @return the open handle; close it when the application stops
   * @throws IllegalArgumentException if {@code dataSource} is {@code null}
   * @throws IllegalStateException if the connections are not SQLite, the database is in-memory or
   *     temporary or has other databases attached, the SQLite library is older than {@code 3.45.0},
   *     or a required connection setting is wrong (the message names the setting and its expected
   *     value), or the data source hands out connections in manual-commit mode
   * @throws SqliteGuardException if another process holds the guard, or the lock file cannot be
   *     created, opened or locked, or the JVM denies native access to the guard or to the
   *     sqlite-jdbc driver, or the driver's library did not load in this JVM on an earlier
   *     connection (the message names {@code --enable-native-access})
   * @throws EventStoreException if no connection can be borrowed or read
   */
  public static SqliteDatabase open(DataSource dataSource) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource must not be null");
    }
    Path file;
    long busyTimeoutMillis;
    try (Connection connection = dataSource.getConnection()) {
      file = checkSetup(connection);
      busyTimeoutMillis = SqliteSetup.busyTimeoutMillis(SqliteSetup.sqliteConnection(connection));
    } catch (RuntimeException e) {
      // A pool may wrap the driver's failure to load its native library in an exception of its own.
      SqliteDriverNativeAccess.refuseIfDenied(e);
      throw e;
    } catch (UnsatisfiedLinkError e) {
      // The driver's library did not load in this JVM, on an earlier connection.
      SqliteDriverNativeAccess.refuseIfDenied(e);
      throw e;
    } catch (SQLException e) {
      SqliteDriverNativeAccess.refuseIfDenied(e);
      throw new EventStoreException(
          "Cannot open the SQLite database: " + LogSanitizer.sanitizeFreeText(e.getMessage()), e);
    }
    InstanceGuardRegistry.Lease guard = InstanceGuardRegistry.acquire(file);
    AtomicReference<SqliteDatabase> opened = new AtomicReference<>();
    OPEN_BY_FILE.compute(
        guard.databaseFile(),
        (f, open) -> {
          OpenFile shared = open != null ? open : new OpenFile();
          var database =
              new SqliteDatabase(dataSource, guard, busyTimeoutMillis, shared.appendSignal);
          shared.handles.add(database);
          opened.set(database);
          return shared;
        });
    return opened.get();
  }

  /**
   * Runs every check of {@link #open(DataSource)} on {@code connection}, reading only, and returns
   * the database file; takes no guard. {@code SqliteBackend.verify} runs the same checks, so a
   * startup check needs no handle.
   *
   * @param connection a connection borrowed from the application's data source
   * @return the file of the {@code main} database, as SQLite resolved it
   * @throws IllegalStateException as {@link #open(DataSource)} documents, except the guard's
   *     refusals
   * @throws SQLException if the connection cannot be read
   */
  static Path checkSetup(Connection connection) throws SQLException {
    SQLiteConnection sqlite = SqliteSetup.sqliteConnection(connection);
    Path file = SqliteSetup.databaseFile(sqlite);
    SqliteSetup.refuseAttachedDatabases(sqlite);
    SqliteVersion.require(SqliteSetup.libraryVersion(sqlite));
    SqliteSetup.verify(sqlite);
    if (!connection.getAutoCommit()) {
      throw new IllegalStateException(MANUAL_COMMIT_POOL);
    }
    return file;
  }

  /**
   * The application's data source this handle was opened on.
   *
   * @return the data source
   */
  public DataSource dataSource() {
    return dataSource;
  }

  /**
   * The canonical path of the database file: absolute, with symbolic links resolved.
   *
   * @return the database file
   */
  public Path file() {
    return guard.databaseFile();
  }

  /**
   * Applies {@code series} to this database: every script of the series that its history table does
   * not record yet. Running it again applies nothing. The series is recorded in its own history
   * table, so several series and the application's own tables share one file.
   *
   * <p>Each script runs in one transaction with the history row that records it, so a script that
   * fails or is interrupted leaves nothing behind and the next run applies it again from its start.
   *
   * @param series the series to apply
   * @throws IllegalArgumentException if {@code series} is {@code null}
   * @throws IllegalStateException if this handle is closed, or a script of the series is not on the
   *     class path (nothing is written then)
   * @throws EventStoreException if the migration fails; the message names the history table
   */
  public void migrate(SqliteSchemaSeries series) {
    requireOpen(series);
    SqliteSchemaMigration.migrate(series, dataSource);
  }

  /**
   * Checks that this database holds {@code series}: its tables, the columns the runtime reads and
   * writes, the global-offset counter row of the event store, and the version its history table
   * records. Warnings (a missing history table, a schema ahead of this build) are logged.
   *
   * @param series the series to check
   * @throws IllegalArgumentException if {@code series} is {@code null}
   * @throws IllegalStateException if this handle is closed, or the schema is missing a table, a
   *     column or the counter row, or is behind this build; the message lists every such issue
   */
  public void validate(SqliteSchemaSeries series) {
    requireOpen(series);
    List<SqliteSchemaValidator.Issue> issues = SqliteSchemaValidator.validate(dataSource, series);
    boolean failed = false;
    for (SqliteSchemaValidator.Issue issue : issues) {
      if (issue.severity() == SqliteSchemaValidator.Severity.WARNING) {
        log.warn("Schema validation warning [{}]: {}", issue.table(), issue.message());
      } else {
        failed = true;
      }
    }
    if (failed) {
      throw new IllegalStateException(SqliteSchemaValidator.failureMessage(issues));
    }
  }

  private void requireOpen(SqliteSchemaSeries series) {
    if (series == null) {
      throw new IllegalArgumentException("series must not be null");
    }
    if (guard.isReleased()) {
      throw new IllegalStateException(
          this + " is closed; open a new handle to migrate or validate its schema");
    }
  }

  /**
   * The signal every event store on this database file gives after an append it committed: shared
   * by all handles of this process that have the file open, so it does not matter which of them an
   * event store was built on. Pass it to the subscriptions that poll those stores ({@code
   * PollingEventSubscription.Builder.appendSignal}), so that they read at once instead of at their
   * next polling interval.
   *
   * <p>The signal lives as long as one handle of the file is open. Once the last one is closed, a
   * handle opened later on the same file has a new signal: an event store kept from the earlier
   * handle, which still writes (see {@link #close()}), signals the earlier one, and subscriptions
   * given the new signal read its appends at their polling interval.
   *
   * @return the append signal of the file
   */
  public AppendSignal appendSignal() {
    return appendSignal;
  }

  /** The same signal, for the event stores that give it. */
  SqliteAppendSignal signalToGive() {
    return appendSignal;
  }

  /**
   * Where the stores of this handle run their writes: on its write connection, one at a time per
   * database file.
   */
  SqliteWriter writer() {
    return writer;
  }

  /**
   * The writer of a write that may run on another handle's write connection: this handle's own
   * while it is open; once it is closed, the writer of an open handle on the same file and the same
   * {@link DataSource} instance, if there is one, otherwise this handle's own, which borrows a
   * connection per write. {@code SqliteCryptoBackend} builds its products on a handle it closes at
   * once, so their key-store and tombstone writes run on the write connection of the long-lived
   * handle the application opened on the same data source (the bundle's), and follow its release
   * and its close.
   */
  SqliteWriter sharedWriter() {
    if (!guard.isReleased()) {
      return writer;
    }
    OpenFile open = OPEN_BY_FILE.get(file());
    if (open != null) {
      for (SqliteDatabase other : open.handles) {
        if (other.dataSource == dataSource && !other.guard.isReleased()) {
          return other.writer;
        }
      }
    }
    return writer;
  }

  /**
   * Returns the write connection to the data source, as an explicit shutdown step for a container
   * that may close the data source before this handle; the instance guard stays held until {@link
   * #close()}. Waits at most {@code busy_timeout} for a store write in flight; when one runs
   * longer, the thread that releases the file's write lock next returns the connection. The stores
   * built on this handle stay usable: each later write borrows a connection for itself and returns
   * it. Idempotent, and {@link #close()} works after it. {@code SqliteBackend}'s stores do this in
   * {@code releaseConnections()}; call it for a handle the application opened itself.
   */
  public void releaseWriteConnection() {
    writer.close();
  }

  /**
   * Refuses a closed handle: a store built on it would write without the instance guard, even when
   * no schema step would notice that the handle is closed.
   *
   * @throws IllegalStateException if this handle is closed
   */
  void requireOpen() {
    if (guard.isReleased()) {
      throw new IllegalStateException(
          this + " is closed; open a new handle to build a store on it");
    }
  }

  /**
   * Returns the write connection to the data source, then releases this handle's reference to the
   * instance guard; the last handle on a file releases its lock. A store write in flight is waited
   * for at most {@code busy_timeout}; when it runs longer, close goes on and that write returns the
   * connection when it ends. A store built on the handle still writes after the close, each write
   * on a connection it borrows and returns. Calling it again does nothing more. The data source
   * stays open.
   *
   * @throws SqliteGuardException if the lock file's descriptor cannot be closed
   */
  @Override
  public void close() {
    OPEN_BY_FILE.computeIfPresent(
        file(),
        (f, open) -> {
          open.handles.remove(this);
          return open.handles.isEmpty() ? null : open;
        });
    try {
      writer.close();
    } finally {
      guard.release();
    }
  }

  @Override
  public String toString() {
    return "SqliteDatabase[" + file() + "]";
  }
}
