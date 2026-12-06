package org.streamrune.integration;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Function;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Internal;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.StreamRuneBackend;
import org.streamrune.core.types.LogSanitizer;

/**
 * The startup checks of the selected storage backend that the Spring, Quarkus and Micronaut
 * integrations share, in one place so the three refuse or warn alike: opening the backend's stores
 * ({@link #open}), the pool size SQLite needs ({@link #requireSqlitePoolSize}), the statement
 * timeout and the append limit SQLite ignores ({@link #statementTimeoutIgnored}, {@link
 * #maxConcurrentAppendsIgnored}), the append mode ({@link #appendMode}) and the append limit handed
 * on with it ({@link #maxConcurrentAppendsFor}), and the key-store engine of the other backend
 * ({@link #requireKeyStoreEngineOfBackend}). The leadership default of SQLite lives in {@link
 * SingleActiveConsumerSetting}, which every reader of that property goes through.
 *
 * @hidden
 */
@Internal
public final class BackendStartup {

  /** The statement-timeout property of the event store, {@value}. */
  public static final String STATEMENT_TIMEOUT_PROPERTY =
      "streamrune.event-store.statement-timeout";

  /** The limit of appends in flight of the event store, {@value}. */
  public static final String MAX_CONCURRENT_APPENDS_PROPERTY =
      "streamrune.event-store.max-concurrent-appends";

  /** The append-mode property of the event store, {@value}. */
  public static final String APPEND_MODE_PROPERTY = "streamrune.event-store.append-mode";

  /** The switch of the PostgreSQL key-store engine, {@value}. */
  public static final String POSTGRES_KEY_STORE_PROPERTY = "streamrune.crypto.postgres.enabled";

  /** The switch of the SQLite key-store engine, {@value}. */
  public static final String SQLITE_KEY_STORE_PROPERTY = "streamrune.crypto.sqlite.enabled";

  /**
   * The fewest connections the application's pool must allow on the SQLite backend, {@value}: one
   * held by the {@code SqliteDatabase} handle for its store writes, at least one for the reads.
   */
  public static final int SQLITE_MINIMUM_POOL_SIZE = 2;

  private static final Logger LOG = LoggerFactory.getLogger(BackendStartup.class);

  private static final String WHY_TWO_CONNECTIONS =
      "each SqliteDatabase handle holds one connection for its store writes until it closes, and"
          + " the reads need at least one more";

  private static final String POOL_SIZE_GUIDE =
      "see the SQLite guide, section Pool size (docs/guide/sqlite.md#pool-size).";

  private static final String POSTGRES = "postgres";
  private static final String SQLITE = "sqlite";

  private BackendStartup() {}

  /**
   * Opens the backend's stores on the context's {@code DataSource}, as each integration's {@code
   * BackendStores} bean does.
   *
   * <ul>
   *   <li><b>Verify first, unless the backend is {@code postgres}.</b> A backend whose {@code open}
   *       touches the database is verified before it: {@code verify} names the backend and the
   *       database the {@code DataSource} connects to when they disagree (for example {@code
   *       streamrune.backend=sqlite} on a PostgreSQL {@code DataSource}), and checks the connection
   *       setup. The Postgres backend's {@code open} touches nothing, and its stores read the
   *       server's version when they first reach the database; verifying it here would add a
   *       connection borrow to every Postgres application at a point where none happens, so its
   *       checks stay where they are.
   *   <li><b>{@code verify} passing does not mean the application may start.</b> It takes no
   *       instance guard: only {@code open} finds that another process holds the SQLite file, and
   *       it runs right after, in this call.
   *   <li><b>One name.</b> The default read-model store is named after {@code backend.name()} by
   *       some beans and after {@link BackendStores#backendName()} by others, so a bundle that
   *       reports another name is closed and refused.
   * </ul>
   *
   * @param backend the selected backend
   * @param context the {@code DataSource} and shared settings
   * @return the opened stores
   * @throws NullPointerException if an argument is {@code null}
   * @throws IllegalStateException if the bundle reports a name other than the backend's, or as
   *     {@code verify} and {@code open} document
   */
  public static BackendStores open(StreamRuneBackend backend, BackendContext context) {
    Objects.requireNonNull(backend, "backend is required");
    Objects.requireNonNull(context, "context is required");
    if (!POSTGRES.equals(backend.name())) {
      backend.verify(context.dataSource());
    }
    BackendStores stores = backend.open(context);
    if (!backend.name().equals(stores.backendName())) {
      String reported = stores.backendName();
      stores.close();
      throw new IllegalStateException(
          "The '"
              + backend.name()
              + "' backend opened stores that report the backend name '"
              + reported
              + "'; the default read-model store must have one name");
    }
    return stores;
  }

  /**
   * Logs one WARN when the statement timeout is configured for a backend that cannot honour it:
   * SQLite has no statement timeout (the driver's query timeout only shortens {@code busy_timeout}
   * for a while and does not stop a statement that is computing), so the value is ignored there and
   * waiting for the write lock stays bounded by the connection's {@code busy_timeout}.
   *
   * @param backend the parsed backend name
   * @param configured the property's value as the application configured it, or {@code null} when
   *     it is not set (its default applies, and nothing is logged)
   * @return the WARN text when one was logged
   */
  public static Optional<String> statementTimeoutIgnored(String backend, String configured) {
    if (!SQLITE.equals(backend) || configured == null) {
      return Optional.empty();
    }
    String message =
        STATEMENT_TIMEOUT_PROPERTY
            + "="
            + LogSanitizer.sanitizeForLog(configured)
            + " is ignored on SQLite: SQLite has no statement timeout. Waiting for the write lock"
            + " stays bounded by the connection's busy_timeout; remove the property.";
    LOG.warn(message);
    return Optional.of(message);
  }

  /**
   * Logs one WARN when the limit of appends in flight is configured for a backend that has none:
   * SQLite runs one write at a time, so the value is ignored there.
   *
   * @param backend the parsed backend name
   * @param configured the property's value as the application configured it, or {@code null} when
   *     it is not set (its default applies, and nothing is logged)
   * @return the WARN text when one was logged
   */
  public static Optional<String> maxConcurrentAppendsIgnored(String backend, String configured) {
    if (!SQLITE.equals(backend) || configured == null) {
      return Optional.empty();
    }
    String message =
        MAX_CONCURRENT_APPENDS_PROPERTY
            + "="
            + LogSanitizer.sanitizeForLog(configured)
            + " is ignored on SQLite: SQLite runs one write at a time and has no limit of appends"
            + " in flight; remove the property.";
    LOG.warn(message);
    return Optional.of(message);
  }

  /**
   * The append mode a configured {@value #APPEND_MODE_PROPERTY} names: {@code single-flight} or
   * {@code group-commit}, in any case; {@code null} (not configured) is {@link
   * AppendMode#SINGLE_FLIGHT}.
   *
   * @param configured the property's value, or {@code null}
   * @return the mode it names
   * @throws IllegalStateException if the value names neither mode; the message names the property
   *     and both values
   */
  public static AppendMode appendMode(String configured) {
    if (configured == null) {
      return AppendMode.SINGLE_FLIGHT;
    }
    try {
      return AppendMode.parse(configured);
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(
          APPEND_MODE_PROPERTY + ": " + LogSanitizer.sanitizeFreeText(e.getMessage()), e);
    }
  }

  /**
   * The limit of appends in flight to hand to the backend. Group commit has no such limit: its
   * batcher runs one batch at a time, so a limit the application did not set is not passed on, and
   * the store logs its one WARN only for a limit the application did set.
   *
   * @param mode the append mode
   * @param configured the bound value of the property, its default when the application did not set
   *     it
   * @param explicit the property's value as the application configured it, or {@code null} when it
   *     is not set
   * @return {@code configured}, or {@code null} in group-commit mode when the application did not
   *     set the property
   */
  public static Integer maxConcurrentAppendsFor(AppendMode mode, int configured, String explicit) {
    return mode == AppendMode.GROUP_COMMIT && explicit == null ? null : configured;
  }

  /**
   * Refuses a key-store engine of another backend: the backend's own key-store engine keeps its
   * keys in that backend's database, so {@value #POSTGRES_KEY_STORE_PROPERTY} needs {@code
   * streamrune.backend=postgres} and {@value #SQLITE_KEY_STORE_PROPERTY} needs {@code sqlite}.
   *
   * @param backend the parsed backend name
   * @param postgresKeyStore whether {@value #POSTGRES_KEY_STORE_PROPERTY} is on
   * @param sqliteKeyStore whether {@value #SQLITE_KEY_STORE_PROPERTY} is on
   * @throws IllegalStateException if an enabled key-store engine is not the backend's
   */
  public static void requireKeyStoreEngineOfBackend(
      String backend, boolean postgresKeyStore, boolean sqliteKeyStore) {
    if (postgresKeyStore && !POSTGRES.equals(backend)) {
      throw otherBackendsEngine(POSTGRES_KEY_STORE_PROPERTY, "PostgreSQL", POSTGRES, backend);
    }
    if (sqliteKeyStore && !SQLITE.equals(backend)) {
      throw otherBackendsEngine(SQLITE_KEY_STORE_PROPERTY, "SQLite", SQLITE, backend);
    }
  }

  private static IllegalStateException otherBackendsEngine(
      String property, String database, String engineBackend, String backend) {
    return new IllegalStateException(
        property
            + "=true enables the "
            + database
            + " key-store engine, but "
            + BackendSelection.PROPERTY
            + "="
            + backend
            + ": the key-store engine keeps its keys in the selected backend's database. Set "
            + "streamrune.crypto."
            + backend
            + ".enabled=true instead, or select "
            + BackendSelection.PROPERTY
            + "="
            + engineBackend
            + ".");
  }

  /**
   * Refuses a connection pool too small for the SQLite backend: each {@code SqliteDatabase} handle
   * holds one connection of the pool for its store writes until it closes, and the reads need at
   * least one more, so a pool whose maximum is below {@value #SQLITE_MINIMUM_POOL_SIZE} is refused.
   * The integrations call it before they open the stores. A pool whose maximum cannot be read is
   * not refused: one INFO line names the {@code DataSource}'s class and the minimum. Nothing is
   * read or logged for another backend.
   *
   * @param backend the parsed backend name
   * @param dataSource the application's {@code DataSource}
   * @param poolMaximum reads the pool's maximum size, empty when it cannot be read; called only for
   *     {@code sqlite}
   * @param sizeSetting where the application raises the pool's maximum, named in the refusal as a
   *     hint, for example the property of the framework's default datasource
   * @return the INFO text when one was logged
   * @throws NullPointerException if an argument is {@code null}
   * @throws IllegalStateException on {@code sqlite} when the pool's maximum is below {@value
   *     #SQLITE_MINIMUM_POOL_SIZE}
   */
  public static Optional<String> requireSqlitePoolSize(
      String backend,
      DataSource dataSource,
      Function<? super DataSource, OptionalInt> poolMaximum,
      String sizeSetting) {
    Objects.requireNonNull(backend, "backend is required");
    Objects.requireNonNull(dataSource, "dataSource is required");
    Objects.requireNonNull(poolMaximum, "poolMaximum is required");
    Objects.requireNonNull(sizeSetting, "sizeSetting is required");
    if (!SQLITE.equals(backend)) {
      return Optional.empty();
    }
    OptionalInt maximum = poolMaximum.apply(dataSource);
    if (maximum.isEmpty()) {
      String message =
          "StreamRune: the maximum size of the connection pool ("
              + dataSource.getClass().getName()
              + ") cannot be read, so it is not checked. "
              + BackendSelection.PROPERTY
              + "=sqlite needs a pool of at least "
              + SQLITE_MINIMUM_POOL_SIZE
              + " connections: "
              + WHY_TWO_CONNECTIONS
              + "; "
              + POOL_SIZE_GUIDE;
      LOG.info(message);
      return Optional.of(message);
    }
    int max = maximum.getAsInt();
    if (max < SQLITE_MINIMUM_POOL_SIZE) {
      throw new IllegalStateException(
          "StreamRune: "
              + BackendSelection.PROPERTY
              + "=sqlite needs a connection pool of at least "
              + SQLITE_MINIMUM_POOL_SIZE
              + " connections, but the pool's maximum is "
              + max
              + ": "
              + WHY_TWO_CONNECTIONS
              + ". Raise the pool's maximum size to at least "
              + SQLITE_MINIMUM_POOL_SIZE
              + " ("
              + sizeSetting
              + "); "
              + POOL_SIZE_GUIDE);
    }
    return Optional.empty();
  }
}
