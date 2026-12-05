package org.streamrune.postgres;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.locks.LockSupport;
import javax.sql.DataSource;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The PostgreSQL database a benchmark trial runs against: a schema of its own, created empty when
 * the trial starts and migrated by the framework's own Flyway series through {@link
 * PostgresEventStoreFactory}, behind a HikariCP pool.
 *
 * <p><b>Which server.</b> When the environment variable {@value #URL_ENV} is set, the benchmarks
 * connect to that server as {@value #USER_ENV} with {@value #PASSWORD_ENV}; the nightly workflow
 * points them at the job's PostgreSQL service this way. Environment variables, because JMH runs
 * every benchmark in a JVM of its own, which inherits the environment and not the system
 * properties. Without the URL the first trial of a JVM starts a Testcontainers {@code
 * PostgreSQLContainer} on {@link PostgresTestImage#NAME}, which every later trial of the same JVM
 * reuses.
 *
 * <p><b>A durable server.</b> Testcontainers starts PostgreSQL with {@code fsync=off} unless told
 * otherwise, as the module's tests run it; the container here runs the server with its default
 * settings, {@code fsync} on, like the nightly service. {@link #open(int, String)} refuses a server
 * with {@code fsync} off, the container and a configured server alike: there a commit never waits
 * for its WAL flush, and an append would measure less than it costs on a durable server. Every
 * trial prints one line with the server version, {@code fsync}, {@code wal_sync_method}, the pool's
 * {@code synchronous_commit} and the pool size, so a result can be read against the server that
 * produced it.
 *
 * <p><b>A fresh schema per trial.</b> {@link #open()} drops and creates the schema {@value #SCHEMA}
 * and nothing else, so a server shared with other data keeps it; the pool's connections use that
 * schema as their search path. A trial therefore never sees the rows of an earlier one, whatever
 * the order JMH runs them in.
 *
 * <p><b>The pool.</b> {@link #open()} opens two connections, enough for a benchmark that runs on
 * one thread. A benchmark that appends from several threads opens the pool with {@link #open(int,
 * String)}, with a pool size the benchmark names (a connection per thread, and never fewer than the
 * appends admitted at a time plus the one the {@code NOTIFY} of committed appends borrows), so a
 * thread never waits for a connection and the pool is never what the measurement shows; it can also
 * set {@code synchronous_commit} on every connection of the pool, which leaves the server's setting
 * and every other session as they are.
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

  /** How long {@link #open(int, String)} waits for the pool to open all its connections. */
  private static final Duration POOL_FILL_TIMEOUT = Duration.ofSeconds(30);

  /** The tables an append writes, emptied by {@link #clearEvents()}. */
  private static final String APPEND_TABLES =
      "event_stream, outbox_events, command_inbox, event_audit_log";

  private static PostgreSQLContainer container;

  private final HikariDataSource dataSource;
  private final int poolSize;

  private BenchmarkDatabase(HikariDataSource dataSource, int poolSize) {
    this.dataSource = dataSource;
    this.poolSize = poolSize;
  }

  /** Recreates {@value #SCHEMA} empty and opens a pool of two connections on it. */
  static BenchmarkDatabase open() {
    return open(MIGRATION_CONNECTIONS, null);
  }

  /**
   * Recreates {@value #SCHEMA} empty and opens a pool of {@code poolSize} connections on it, and
   * never fewer than two: the migration in the first {@code create()} of a trial holds Flyway's
   * lock on one connection and migrates on a second. HikariCP opens the first connection when the
   * pool starts and the others in the background; this method returns once all of them are open, so
   * the first iteration does not pay for opening them.
   *
   * @param poolSize the connections the benchmark needs: those it uses at once and what else
   *     borrows from the pool, at least one
   * @param synchronousCommit the {@code synchronous_commit} every connection of the pool sets when
   *     it opens ({@code on}, {@code off}, {@code local}, {@code remote_write} or {@code
   *     remote_apply}), or {@code null} for the server's setting
   * @throws IllegalArgumentException if {@code poolSize} is below one or {@code synchronousCommit}
   *     is none of those values
   * @throws IllegalStateException if the server runs with {@code fsync} off, or the pool cannot
   *     open all its connections within 30 seconds (the server's {@code max_connections}, or a
   *     limit of the role, is below what the pool needs)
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
      String fsync = show(statement, "fsync");
      if (!"on".equals(fsync)) {
        throw new IllegalStateException(
            "The benchmark server runs with fsync="
                + fsync
                + ": a commit would not wait for its WAL flush, so an append would measure less"
                + " than it costs on a durable server. Run the server with fsync on.");
      }
      statement.execute("DROP SCHEMA IF EXISTS " + SCHEMA + " CASCADE");
      statement.execute("CREATE SCHEMA " + SCHEMA);
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot recreate the benchmark schema " + SCHEMA, e);
    }
    int connections = Math.max(poolSize, MIGRATION_CONNECTIONS);
    var config = new HikariConfig();
    config.setJdbcUrl(server.url());
    config.setUsername(server.user());
    config.setPassword(server.password());
    config.setSchema(SCHEMA);
    config.setMaximumPoolSize(connections);
    config.setMinimumIdle(connections);
    if (synchronousCommit != null) {
      config.setConnectionInitSql("SET synchronous_commit = " + synchronousCommit);
    }
    config.setPoolName("streamrune-bench");
    var pool = new HikariDataSource(config);
    try {
      awaitConnections(pool, connections);
    } catch (RuntimeException e) {
      pool.close();
      throw e;
    }
    var database = new BenchmarkDatabase(pool, connections);
    // On a line of its own: JMH has already printed the start of its first iteration line.
    System.out.println();
    System.out.println(database.describe());
    return database;
  }

  /**
   * Builds an event store the way an application does, through {@link PostgresEventStoreFactory}:
   * the first call of a trial applies the migrations to the empty schema, every call validates it.
   */
  EventStore eventStore(EventTypeRegistry registry, List<EventUpcaster> upcasters) {
    return new PostgresEventStoreFactory(dataSource, registry).upcasters(upcasters).create();
  }

  /** The pool, for a benchmark that builds its stores on it. */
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
      throw new IllegalStateException("Cannot clear the tables an append writes", e);
    }
  }

  /** The connections the pool holds open, idle or in use. */
  int openConnections() {
    return dataSource.getHikariPoolMXBean().getTotalConnections();
  }

  /** A setting as one of the pool's connections sees it ({@code SHOW name}). */
  String setting(String name) {
    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement()) {
      return show(statement, name);
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot read the setting " + name, e);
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

  /** The line a trial prints: the server and the settings its numbers depend on. */
  String describe() {
    return "Benchmark database: PostgreSQL "
        + setting("server_version")
        + ", fsync "
        + setting("fsync")
        + ", wal_sync_method "
        + setting("wal_sync_method")
        + ", synchronous_commit "
        + setting("synchronous_commit")
        + " (pool), pool of "
        + poolSize
        + " connections";
  }

  @Override
  public void close() {
    dataSource.close();
  }

  private static void awaitConnections(HikariDataSource pool, int connections) {
    long deadline = System.nanoTime() + POOL_FILL_TIMEOUT.toNanos();
    while (pool.getHikariPoolMXBean().getTotalConnections() < connections) {
      if (System.nanoTime() > deadline) {
        throw new IllegalStateException(
            "The benchmark pool opened "
                + pool.getHikariPoolMXBean().getTotalConnections()
                + " of its "
                + connections
                + " connections within "
                + POOL_FILL_TIMEOUT.toSeconds()
                + " seconds: the server's max_connections, or a connection limit of the role, is"
                + " below what the benchmark needs");
      }
      LockSupport.parkNanos(Duration.ofMillis(10).toNanos());
    }
  }

  private static String show(Statement statement, String name) throws SQLException {
    try (var rows = statement.executeQuery("SHOW " + name)) {
      rows.next();
      return rows.getString(1);
    }
  }

  private static synchronized Server server() {
    String url = environment(URL_ENV);
    if (url != null) {
      return new Server(url, environment(USER_ENV), environment(PASSWORD_ENV));
    }
    if (container == null) {
      // The bare server command replaces Testcontainers' default "-c fsync=off".
      var started = new PostgreSQLContainer(PostgresTestImage.NAME).withCommand("postgres");
      started.start();
      container = started;
    }
    return new Server(container.getJdbcUrl(), container.getUsername(), container.getPassword());
  }

  private static String environment(String name) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? null : value;
  }

  private record Server(String url, String user, String password) {}
}
