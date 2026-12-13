package org.streamrune.sqlite;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.StreamRuneBackend;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.LogSanitizer;

/**
 * The SQLite backend, selected by {@code streamrune.backend=sqlite}, for a small service that runs
 * as one instance on one database file.
 *
 * <p>{@link #open(BackendContext)} opens one {@link SqliteDatabase} on the context's {@code
 * DataSource}, and every store of the bundle is built on that one handle, so all of them work on
 * one file under one instance guard. The saga store and the saga dead-letter store in particular
 * must share a file, because the dead-letter store writes its entry and the shield on the saga's
 * {@code saga_state} row in one transaction; the bundle gives no way to build them on different
 * handles. What each accessor builds:
 *
 * <ul>
 *   <li>{@link BackendStores#eventStoreFactory eventStoreFactory} returns a {@link
 *       SqliteEventStoreFactory} configured with the context's schema switches ({@link
 *       BackendContext#migrateSchema()} as {@code autoInitializeSchema}, {@link
 *       BackendContext#validateSchema()} as {@code validateSchema}), its tracing (guarded and
 *       counted in its metrics), metrics, clock and crypto engine, and the options' upcasters,
 *       snapshot migrations and outbox, inbox and audit stores. The factory is memoized per equal
 *       options, and every {@link SqliteEventStoreFactory#create() create()} on it builds a new
 *       {@link SqliteEventStore}, migrating and validating the schema again, as on Postgres.
 *   <li>{@link BackendStores#sagaStore() sagaStore} is a {@link SqliteSagaStore} whose mapper is
 *       {@link SqliteSagaStore#createObjectMapper(org.streamrune.core.crypto.CryptoEngine,
 *       org.streamrune.core.StreamRuneMetrics)}, and {@link BackendStores#defaultReadModelStore()
 *       defaultReadModelStore} a {@link SqliteReadModelStore} named {@code sqlite} whose mapper is
 *       {@link SqliteProjectionRepository#createObjectMapper(
 *       org.streamrune.core.crypto.CryptoEngine, org.streamrune.core.StreamRuneMetrics)}: a saga
 *       keeps its timestamps numeric, a read model writes ISO-8601 text, and both take the
 *       context's crypto engine, {@code null} for a crypto-blind mapper. The read-model store
 *       applies and validates the read-model series as {@link
 *       BackendContext#migrateReadModelSchema()} and {@link BackendContext#validateSchema()} say,
 *       when it is first asked for.
 *   <li>{@link BackendStores#leadership leadership} is {@link SubscriptionLeadership#NOOP} for
 *       every lease duration, before and after {@link BackendStores#close()}: the instance guard
 *       already keeps a second instance off the file, and NOOP holds nothing, so closing it is a
 *       no-op and a leadership asked for after {@code close()} is as closed as it can be.
 *   <li>{@link BackendStores#appendSignal() appendSignal} is the signal of the database file
 *       ({@link SqliteDatabase#appendSignal()}), which every event store on the file gives after an
 *       append it committed.
 *   <li>Every other store is the SQLite class built on the handle alone, with the context's clock
 *       where the class takes one, for example {@link SqliteOffsetStore}, and {@link
 *       BackendStores#outboxStore outboxStore} a {@link SqliteOutboxStore} with the options' claim
 *       lease and ordering mode.
 * </ul>
 *
 * <p>The event store writes the outbox, the command inbox and the event audit store inside its own
 * append transaction, so {@code eventStoreFactory} accepts only {@link SqliteOutboxStore}, {@link
 * SqliteCommandInbox} and {@link SqliteEventAuditStore}, wherever they were built: from this bundle
 * or by the application. Any other store is refused with an {@link IllegalArgumentException} naming
 * its role, the store's backend (or its class when no backend owns it) and {@code sqlite}. A SQLite
 * store built over another database file is refused by the factory's {@code create()}. An outbox
 * store without an outbox event mapper, or a mapper without a store, configures no outbox, as on
 * Postgres.
 *
 * <p>SQLite has no statement timeout (a write waits for the write lock at most the connection's
 * {@code busy_timeout}) and writes one at a time, so the options' statement timeout and limit of
 * appends in flight are ignored, whatever their values. Its append mode is single flight: {@link
 * org.streamrune.core.backend.AppendMode#GROUP_COMMIT} is refused by {@code eventStoreFactory} with
 * a {@link org.streamrune.core.backend.BackendOptionException} whose {@code option()} is {@code
 * "appendMode"}, since SQLite has one writer; {@code null} and {@code SINGLE_FLIGHT} are accepted.
 *
 * <p>Opening the bundle borrows one connection to check the setup ({@link
 * SqliteDatabase#open(DataSource)}) and takes the instance guard of the file; it runs no schema
 * SQL. Only {@code defaultReadModelStore()}, the event store factory's {@code create()} and the
 * stores' own operations reach the tables. {@link BackendStores#close()} closes the handle, which
 * releases the bundle's reference to the guard, and is idempotent; none of the stores holds
 * anything to close of its own.
 *
 * <p><b>After {@code close()}.</b> Every store accessor, and the {@code create()} of an event store
 * factory obtained before, refuses with an {@link IllegalStateException}, memoized stores included:
 * a store handed out after the guard is released would write without it. {@code backendName()}
 * still answers, and {@code leadership} still returns {@link SubscriptionLeadership#NOOP}, already
 * as closed as it can be, as {@link BackendStores} documents. A store obtained <em>before</em>
 * {@code close()} cannot notice it: it keeps the handle's writer, which after {@code close()}
 * borrows a connection per write, so it goes on writing, without the guard, and a second process
 * may then open the file. Close the bundle only after every user of its stores has stopped. The
 * refusal is a check, then an act, so an accessor racing {@code close()} on another thread may
 * still hand out a store just after the release; the same rule covers it.
 *
 * <p>The backend is stateless and thread-safe; so is the bundle.
 */
public final class SqliteBackend implements StreamRuneBackend {

  /** The backend's name: the {@code streamrune.backend} value and the default store's name. */
  static final String NAME = "sqlite";

  /** The product name the SQLite driver reports. */
  private static final String PRODUCT_NAME = "SQLite";

  /** Creates the backend; it holds no state. */
  public SqliteBackend() {
    // Nothing to initialise: the instance holds no state.
  }

  @Override
  public String name() {
    return NAME;
  }

  /**
   * Refuses a {@code DataSource} that is not a SQLite database StreamRune can run on, in one
   * connection checkout: the product, then every check {@link SqliteDatabase#open(DataSource)} runs
   * before it takes the guard (a database file rather than an in-memory one, no attached database,
   * the SQLite library version, the connection settings, autocommit connections). It reads only and
   * takes no instance guard, so it can run at startup before the bundle is opened; whether another
   * process holds the guard is found when the bundle opens.
   *
   * @param dataSource the application's {@code DataSource}
   * @throws IllegalArgumentException if {@code dataSource} is {@code null}
   * @throws IllegalStateException if the database is not SQLite (the message names the {@code
   *     sqlite} backend and the database's product and version), or a check of {@link
   *     SqliteDatabase#open(DataSource)} refuses it
   * @throws SqliteGuardException if the JVM denies the sqlite-jdbc driver native access, or the
   *     driver's library did not load in this JVM on an earlier connection (the message names
   *     {@code --enable-native-access})
   * @throws EventStoreException if no connection can be borrowed or read
   */
  @Override
  public void verify(DataSource dataSource) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    try (Connection connection = dataSource.getConnection()) {
      DatabaseMetaData meta = connection.getMetaData();
      String product = meta.getDatabaseProductName();
      if (!PRODUCT_NAME.equalsIgnoreCase(product)) {
        throw new IllegalStateException(
            "The '"
                + NAME
                + "' backend (streamrune.backend="
                + NAME
                + ") needs a SQLite database, but the DataSource connects to "
                + LogSanitizer.sanitizeForLog(product)
                + " "
                + LogSanitizer.sanitizeForLog(meta.getDatabaseProductVersion())
                + ". Point the DataSource at a SQLite database file, or select the backend of this"
                + " database.");
      }
      SqliteDatabase.checkSetup(connection);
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
          "Cannot verify the SQLite database: " + LogSanitizer.sanitizeFreeText(e.getMessage()), e);
    }
  }

  /**
   * Opens the store bundle: opens one {@link SqliteDatabase} on the context's {@code DataSource},
   * which checks the setup and takes the instance guard, and runs no schema SQL.
   *
   * @param context the {@code DataSource} and shared settings
   * @return the bundle; closing it closes the handle
   * @throws IllegalArgumentException if {@code context} is {@code null}
   * @throws IllegalStateException if {@link SqliteDatabase#open(DataSource)} refuses the database
   * @throws SqliteGuardException if another process holds the guard, or it cannot be taken
   * @throws EventStoreException if no connection can be borrowed or read
   */
  @Override
  public BackendStores open(BackendContext context) {
    if (context == null) {
      throw new IllegalArgumentException("context is required");
    }
    return new SqliteBackendStores(context, SqliteDatabase.open(context.dataSource()));
  }
}
