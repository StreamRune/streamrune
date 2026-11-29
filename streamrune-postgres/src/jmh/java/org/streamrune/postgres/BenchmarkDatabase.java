package org.streamrune.postgres;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import javax.sql.DataSource;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The PostgreSQL database a benchmark trial runs against: a schema of its own, created empty when
 * the trial starts and migrated by the framework's own Flyway series through {@link
 * PostgresEventStoreFactory}, behind a small HikariCP pool.
 *
 * <p><b>Which server.</b> When the environment variable {@value #URL_ENV} is set, the benchmarks
 * connect to that server as {@value #USER_ENV} with {@value #PASSWORD_ENV}; the nightly workflow
 * points them at the job's PostgreSQL service this way. Environment variables, because JMH runs
 * every benchmark in a JVM of its own, which inherits the environment and not the system
 * properties. Without the URL the first trial of a JVM starts a Testcontainers {@code
 * PostgreSQLContainer} on {@link PostgresTestImage#NAME}, which every later trial of the same JVM
 * reuses. The container runs the server with its default settings, {@code fsync} on, like the
 * nightly service: Testcontainers starts PostgreSQL with {@code fsync=off} unless told otherwise,
 * and a commit that never waits for its WAL flush would hide the cost an append pays on a real
 * server.
 *
 * <p><b>A fresh schema per trial.</b> {@link #open()} drops and creates the schema {@value #SCHEMA}
 * and nothing else, so a server shared with other data keeps it; the pool's connections use that
 * schema as their search path. A trial therefore never sees the rows of an earlier one, whatever
 * the order JMH runs them in.
 *
 * <p><b>The pool.</b> {@link #open()} opens two connections, enough for a benchmark that runs on
 * one thread. A benchmark that appends from several threads opens the pool with {@link #open(int,
 * String)}, one connection per thread, so a thread never waits for a connection and the pool is
 * never what the measurement shows; it can also set {@code synchronous_commit} on every connection
 * of the pool, which leaves the server's setting and every other session as they are.
 */
final class BenchmarkDatabase implements AutoCloseable {

  static final String URL_ENV = "STREAMRUNE_BENCH_JDBC_URL";
  static final String USER_ENV = "STREAMRUNE_BENCH_JDBC_USER";
  static final String PASSWORD_ENV = "STREAMRUNE_BENCH_JDBC_PASSWORD";

  /** The schema every trial recreates; the benchmarks write nowhere else. */
  static final String SCHEMA = "streamrune_bench";

  /** The values {@link #open(int, String)} accepts for {@code synchronous_commit}. */
  private static final Set<String> SYNCHRONOUS_COMMIT_VALUES =
      Set.of("on", "off", "local", "remote_write", "remote_apply");

  /** The connections Flyway's migration holds at once: its lock, and the migration. */
  private static final int MIGRATION_CONNECTIONS = 2;

  /** The tables an append writes, emptied by {@link #clearEvents()}. */
  private static final String APPEND_TABLES =
      "event_stream, outbox_events, command_inbox, event_audit_log";

  private static PostgreSQLContainer container;

  private final HikariDataSource dataSource;

  private BenchmarkDatabase(HikariDataSource dataSource) {
    this.dataSource = dataSource;
  }

  /** Recreates {@value #SCHEMA} empty and opens a pool of two connections on it. */
  static BenchmarkDatabase open() {
    return open(MIGRATION_CONNECTIONS, null);
  }

  /**
   * Recreates {@value #SCHEMA} empty and opens a pool of {@code poolSize} connections on it, all
   * opened up front, and never fewer than two: the migration in the first {@code create()} of a
   * trial holds Flyway's lock on one connection and migrates on a second.
   *
   * @param poolSize the connections the benchmark uses at once, at least one
   * @param synchronousCommit the {@code synchronous_commit} every connection of the pool sets when
   *     it opens ({@code on}, {@code off}, {@code local}, {@code remote_write} or {@code
   *     remote_apply}), or {@code null} for the server's setting
   * @throws IllegalArgumentException if {@code poolSize} is below one or {@code synchronousCommit}
   *     is none of those values
   */
  static BenchmarkDatabase open(int poolSize, String synchronousCommit) {
    if (poolSize < 1) {
      throw new IllegalArgumentException("poolSize must be at least 1, not " + poolSize);
    }
    if (synchronousCommit != null && !SYNCHRONOUS_COMMIT_VALUES.contains(synchronousCommit)) {
      throw new IllegalArgumentException(
          "synchronousCommit must be one of "
              + SYNCHRONOUS_COMMIT_VALUES
              + ", not "
              + synchronousCommit);
    }
    Server server = server();
    try (var connection =
            DriverManager.getConnection(server.url(), server.user(), server.password());
        var statement = connection.createStatement()) {
      statement.execute("DROP SCHEMA IF EXISTS " + SCHEMA + " CASCADE");
      statement.execute("CREATE SCHEMA " + SCHEMA);
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot recreate the benchmark schema " + SCHEMA, e);
    }
    var config = new HikariConfig();
    config.setJdbcUrl(server.url());
    config.setUsername(server.user());
    config.setPassword(server.password());
    config.setSchema(SCHEMA);
    int connections = Math.max(poolSize, MIGRATION_CONNECTIONS);
    config.setMaximumPoolSize(connections);
    config.setMinimumIdle(connections);
    if (synchronousCommit != null) {
      config.setConnectionInitSql("SET synchronous_commit = " + synchronousCommit);
    }
    config.setPoolName("streamrune-bench");
    return new BenchmarkDatabase(new HikariDataSource(config));
  }

  /**
   * Builds an event store the way an application does, through {@link PostgresEventStoreFactory}:
   * the first call of a trial applies the migrations to the empty schema, every call validates it.
   */
  EventStore eventStore(EventTypeRegistry registry, List<EventUpcaster> upcasters) {
    return factory(registry).upcasters(upcasters).create();
  }

  /**
   * A {@link PostgresEventStoreFactory} on the pool, for a benchmark that configures the store
   * further (outbox, command inbox, event audit) before it calls {@code create()}.
   */
  PostgresEventStoreFactory factory(EventTypeRegistry registry) {
    return new PostgresEventStoreFactory(dataSource, registry);
  }

  /** The pool, for the stores a benchmark hands to {@link #factory(EventTypeRegistry)}. */
  DataSource dataSource() {
    return dataSource;
  }

  /**
   * Empties the tables an append writes (the event stream, and the outbox, command inbox and event
   * audit rows an append can write in its transaction) and rewinds the global-offset counter, as an
   * empty store starts, so an iteration of an append benchmark starts on empty tables instead of on
   * every row the iterations before it wrote.
   */
  void clearEvents() {
    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement()) {
      statement.execute("TRUNCATE " + APPEND_TABLES);
      statement.execute("UPDATE global_offset_sequence SET next_value = 0 WHERE id = 1");
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot clear the benchmark event stream", e);
    }
  }

  /** The rows of {@code table} in {@value #SCHEMA}, for the smoke tests. */
  long count(String table) {
    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
      rows.next();
      return rows.getLong(1);
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot count the rows of " + table, e);
    }
  }

  @Override
  public void close() {
    dataSource.close();
  }

  private static synchronized Server server() {
    String url = setting(URL_ENV);
    if (url != null) {
      return new Server(url, setting(USER_ENV), setting(PASSWORD_ENV));
    }
    if (container == null) {
      // The bare server command replaces Testcontainers' default "-c fsync=off".
      var started = new PostgreSQLContainer(PostgresTestImage.NAME).withCommand("postgres");
      started.start();
      container = started;
    }
    return new Server(container.getJdbcUrl(), container.getUsername(), container.getPassword());
  }

  private static String setting(String name) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? null : value;
  }

  private record Server(String url, String user, String password) {}
}
