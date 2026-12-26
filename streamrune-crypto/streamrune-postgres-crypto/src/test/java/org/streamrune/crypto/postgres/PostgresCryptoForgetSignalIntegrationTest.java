package org.streamrune.crypto.postgres;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * End-to-end: two {@link CachedCryptoEngine} instances (two replicas) over one shared PostgreSQL
 * key store, each with its own {@link PostgresCryptoForgetSignal} listening on the same {@code
 * LISTEN/NOTIFY} channel. Asserts that a {@code deleteKey} on replica A promptly stops replica B
 * from serving the forgotten subject's cached plaintext — the fleet-effective-erasure guarantee.
 */
@Testcontainers
class PostgresCryptoForgetSignalIntegrationTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_test");

  private static PGSimpleDataSource dataSource;
  private static PostgresCryptoEngine delegate;

  @BeforeAll
  static void init() throws Exception {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    applyMigration("/db/crypto-migration/V001__crypto_baseline.sql");
    delegate = PostgresCryptoEngine.builder().dataSource(dataSource).build();
  }

  private static void applyMigration(String resource) throws Exception {
    String ddl;
    try (var in = PostgresCryptoForgetSignalIntegrationTest.class.getResourceAsStream(resource)) {
      assertNotNull(in, "shipped migration must be on the classpath: " + resource);
      ddl = new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(ddl);
    }
  }

  @Test
  void deleteKeyOnOneReplicaStopsAnotherReplicaServingCachedPlaintextViaNotify() throws Exception {
    SubjectId subject = SubjectId.of("gdpr-erasure-subject");
    byte[] ciphertext =
        delegate.encrypt(subject, "alice@example.com".getBytes(StandardCharsets.UTF_8));

    // Two replicas over the same delegate + DB, each with its own real NOTIFY channel.
    String replicaBName = unique("replica-b");
    var replicaA =
        CachedCryptoEngine.builder()
            .delegate(delegate)
            .forgetSignal(new PostgresCryptoForgetSignal(dataSource))
            .build();
    var replicaB =
        CachedCryptoEngine.builder()
            .delegate(delegate)
            .forgetSignal(new PostgresCryptoForgetSignal(dataSourceNamed(replicaBName)))
            .build();
    try {
      // B caches the decrypted plaintext for the subject (a cache hit is served without the
      // delegate).
      assertArrayEquals(
          "alice@example.com".getBytes(StandardCharsets.UTF_8),
          replicaB.decrypt(subject, ciphertext),
          "B should decrypt and cache the plaintext");

      // A's forget reaches B only if B is listening when it is published.
      awaitListening(replicaBName);

      // A processes the GDPR erasure: deletes the DB key AND publishes the cross-replica forget.
      replicaA.deleteKey(subject);

      // B must stop serving the cached plaintext promptly: once its cache is invalidated by the
      // NOTIFY, the next decrypt misses the cache, hits the (now key-less) delegate, and throws
      // KeyNotFoundException. Without the signal, B would keep serving the cached plaintext until
      // the
      // write-TTL (default 5 min), so this bounded wait would time out — the fail-first behavior.
      awaitCacheInvalidated(replicaB, subject, ciphertext, Duration.ofSeconds(15));
    } finally {
      replicaA.close();
      replicaB.close();
    }
  }

  private static void awaitCacheInvalidated(
      CachedCryptoEngine engine, SubjectId subject, byte[] ciphertext, Duration timeout)
      throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      try {
        engine.decrypt(subject, ciphertext);
        // Still served from cache (stale plaintext) — keep waiting for the NOTIFY to land.
        Thread.sleep(100);
      } catch (KeyNotFoundException _) {
        // Cache was invalidated and the delegate's key is gone: erasure is now fleet-effective on
        // B.
        return;
      }
    }
    // One last attempt so the failure surfaces as the actual behavior rather than a bare timeout.
    assertThrows(
        KeyNotFoundException.class,
        () -> engine.decrypt(subject, ciphertext),
        "B kept serving cached plaintext past the wait — the cross-replica forget signal did not"
            + " invalidate its cache");
    fail("unreachable");
  }

  @Test
  void publishToleratesTransportFailureWithoutThrowing() {
    // Best-effort contract: a publish that cannot reach the DB must NOT throw (it would otherwise
    // fail the originating deleteKey). Point the channel at an unreachable server and publish.
    var broken = new PGSimpleDataSource();
    broken.setUrl("jdbc:postgresql://127.0.0.1:1/nonexistent");
    broken.setConnectTimeout(1);
    var channel = new PostgresCryptoForgetSignal(broken);
    assertDoesNotThrow(
        () -> {
          try (channel) {
            channel.publish("some-opaque-token");
          }
        });
  }

  @Test
  void closeIsIdempotentAfterASuccessfulSubscribe() throws Exception {
    // Exercises the double-close path: the first close() hands the dedicated LISTEN pool over for
    // closing, so the second finds none and closes nothing.
    String name = unique("double-close");
    var channel = new PostgresCryptoForgetSignal(dataSourceNamed(name));
    BlockingQueue<String> received = new LinkedBlockingQueue<>();
    channel.subscribe(received::add);
    awaitListening(name);
    channel.publish("double-close-token");
    assertEquals(
        "double-close-token",
        received.poll(15, TimeUnit.SECONDS),
        "LISTEN must be established before exercising close()");

    channel.close();
    assertDoesNotThrow(
        channel::close, "a second close() on an already-closed pool must be a no-op");
  }

  @Test
  void theListenPoolItOpensTurnsOnTcpKeepAlive() {
    try (HikariDataSource pool = PostgresCryptoForgetSignal.createListenDataSource(dataSource)) {
      assertEquals("true", pool.getDataSourceProperties().getProperty("tcpKeepAlive"));
    }
  }

  @Test
  void subscribeUsesHikariAccessorsDirectlyWhenTheAppDataSourceIsHikari() throws Exception {
    // Exercises the `dataSource instanceof HikariDataSource` branch of createListenDataSource: the
    // app's own DataSource is itself Hikari-backed, so its jdbcUrl/username/password are read via
    // the direct getters rather than the reflective firstString() fallback.
    String name = unique("hikari-branch");
    var hikari = new HikariDataSource();
    hikari.setJdbcUrl(jdbcUrlNamed(name));
    hikari.setUsername(PG.getUsername());
    hikari.setPassword(PG.getPassword());
    hikari.setMaximumPoolSize(2);
    hikari.setPoolName("test-app-hikari-pool");
    try (hikari;
        var channel = new PostgresCryptoForgetSignal(hikari)) {
      BlockingQueue<String> received = new LinkedBlockingQueue<>();
      channel.subscribe(received::add);
      awaitListening(name);
      channel.publish("hikari-instanceof-branch-token");
      assertEquals("hikari-instanceof-branch-token", received.poll(15, TimeUnit.SECONDS));
    }
  }

  @Test
  void subscribeSucceedsWhenDataSourceExposesOnlyAUrlWithEmbeddedCredentials() throws Exception {
    // getJdbcUrl() alone is present (credentials embedded as URL query params);
    // getUsername()/getUser()/getPassword() are absent, so firstString() must return null for both
    // and createListenDataSource must still build a working pool from the URL alone.
    String name = unique("url-only-branch");
    String urlWithCredentials =
        jdbcUrlNamed(name) + "&user=" + PG.getUsername() + "&password=" + PG.getPassword();
    var minimal = new UrlOnlyDataSource(urlWithCredentials);
    try (var channel = new PostgresCryptoForgetSignal(minimal)) {
      BlockingQueue<String> received = new LinkedBlockingQueue<>();
      channel.subscribe(received::add);
      awaitListening(name);
      channel.publish("url-only-branch-token");
      assertEquals("url-only-branch-token", received.poll(15, TimeUnit.SECONDS));
    }
  }

  @Test
  void listensOnASuppliedPoolWhoseConnectionsDoNotAutoCommit() throws Exception {
    // A LISTEN issued inside an open transaction registers only when that transaction commits, so
    // on a pool that hands out non-auto-commit connections nothing would ever arrive unless the
    // channel switches its connection to auto-commit itself.
    var listenPool = new HikariDataSource();
    listenPool.setJdbcUrl(PG.getJdbcUrl());
    listenPool.setUsername(PG.getUsername());
    listenPool.setPassword(PG.getPassword());
    listenPool.setAutoCommit(false);
    listenPool.setMaximumPoolSize(1);
    listenPool.setPoolName("test-supplied-listen-pool");
    var channel = new PostgresCryptoForgetSignal(dataSource, () -> listenPool);
    try (channel) {
      BlockingQueue<String> received = new LinkedBlockingQueue<>();
      channel.subscribe(received::add);
      awaitDelivered(received, "supplied-pool-token");
    }
    assertTrue(listenPool.isClosed(), "closing the channel closes the LISTEN pool it was handed");
  }

  /**
   * An application name no other test uses, short enough that the LISTEN session keeps its suffix.
   */
  private static String unique(String prefix) {
    return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
  }

  /** The container's JDBC URL with {@code applicationName} as the session's application name. */
  private static String jdbcUrlNamed(String applicationName) {
    String base = PG.getJdbcUrl();
    return base + (base.contains("?") ? "&" : "?") + "ApplicationName=" + applicationName;
  }

  /**
   * A data source whose sessions carry {@code applicationName}; the sessions of the LISTEN pool a
   * channel opens from its URL carry that name followed by the LISTEN suffix.
   */
  private static PGSimpleDataSource dataSourceNamed(String applicationName) {
    var named = new PGSimpleDataSource();
    named.setUrl(jdbcUrlNamed(applicationName));
    named.setUser(PG.getUsername());
    named.setPassword(PG.getPassword());
    return named;
  }

  /**
   * Waits until the LISTEN session of the application named {@code applicationName}, found by its
   * own name, has completed its {@code LISTEN} on the channel.
   *
   * <p>{@code subscribe} returns when the channel's own thread is started; that thread opens the
   * connection and issues the LISTEN. PostgreSQL delivers a NOTIFY to the sessions that listen when
   * it is committed, so a token published before the LISTEN never reaches the channel: prompt
   * eviction is best effort, and the cache's write TTL is what bounds a signal that is missed. A
   * test that publishes once therefore waits for the session first. The session shows the LISTEN as
   * its last statement and is idle once that statement is committed; the channel sends nothing else
   * on it before its first liveness probe, after 30 s of silence — longer than this waits.
   */
  private static void awaitListening(String applicationName) throws Exception {
    String listenName = PostgresCryptoForgetSignal.listenApplicationName(null, applicationName);
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (System.nanoTime() < deadline) {
      try (var conn = dataSource.getConnection();
          var ps =
              conn.prepareStatement(
                  "SELECT count(*) FROM pg_stat_activity"
                      + " WHERE application_name = ? AND query = ? AND state = 'idle'")) {
        ps.setString(1, listenName);
        ps.setString(2, "LISTEN " + PostgresCryptoForgetSignal.CHANNEL);
        try (var rs = ps.executeQuery()) {
          rs.next();
          if (rs.getInt(1) > 0) {
            return;
          }
        }
      }
      Thread.sleep(50);
    }
    fail("no session of '" + applicationName + "' ever completed its LISTEN on the channel");
  }

  /**
   * Publishes {@code token} until it arrives: the LISTEN is issued by the channel's own thread, so
   * one publish right after subscribe can precede it.
   */
  private static void awaitDelivered(BlockingQueue<String> received, String token)
      throws InterruptedException {
    var publisher = new PostgresCryptoForgetSignal(dataSource);
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (System.nanoTime() < deadline) {
      publisher.publish(token);
      if (token.equals(received.poll(250, TimeUnit.MILLISECONDS))) {
        return;
      }
    }
    fail("the published token never reached the listener");
  }

  /**
   * A minimal {@link DataSource} exposing only {@code getJdbcUrl()} (with embedded credentials) —
   * no {@code getUsername()}/{@code getUser()}/{@code getPassword()} accessors at all — so {@link
   * PostgresCryptoForgetSignal}'s reflective {@code firstString} must fall through to null for
   * both, exercising the username/password-absent branches of {@code createListenDataSource}.
   */
  private static final class UrlOnlyDataSource implements DataSource {
    private final String jdbcUrl;

    UrlOnlyDataSource(String jdbcUrl) {
      this.jdbcUrl = jdbcUrl;
    }

    /** Reflectively discovered by name via {@code PostgresCryptoForgetSignal.firstString}. */
    public String getJdbcUrl() {
      return jdbcUrl;
    }

    @Override
    public Connection getConnection() throws SQLException {
      return java.sql.DriverManager.getConnection(jdbcUrl);
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
      return getConnection();
    }

    @Override
    public java.io.PrintWriter getLogWriter() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void setLogWriter(java.io.PrintWriter out) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void setLoginTimeout(int seconds) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getLoginTimeout() {
      throw new UnsupportedOperationException();
    }

    @Override
    public java.util.logging.Logger getParentLogger() {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> T unwrap(Class<T> iface) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
      return false;
    }
  }

  /** TLS set as a driver property applies to the LISTEN connection as to the application's. */
  @Test
  void theListenPoolItOpensKeepsTheDriverSettingsOfTheApplicationsPool() {
    try (var application = new HikariDataSource()) {
      application.setJdbcUrl("jdbc:postgresql://db.invalid/app");
      application.setDriverClassName("org.postgresql.Driver");
      application.addDataSourceProperty("sslmode", "verify-full");
      application.addDataSourceProperty("tcpKeepAlive", "false");
      application.addDataSourceProperty("ApplicationName", "shop");

      try (HikariDataSource pool = PostgresCryptoForgetSignal.createListenDataSource(application)) {
        assertEquals("verify-full", pool.getDataSourceProperties().getProperty("sslmode"));
        assertEquals("false", pool.getDataSourceProperties().getProperty("tcpKeepAlive"));
        assertEquals("org.postgresql.Driver", pool.getDriverClassName());
        assertEquals(
            "jdbc:postgresql://db.invalid/app"
                + "?ApplicationName=shop-streamrune-crypto-forget-listen",
            pool.getJdbcUrl());
        assertEquals(null, pool.getDataSourceProperties().getProperty("ApplicationName"));
      }
      assertEquals("shop", application.getDataSourceProperties().getProperty("ApplicationName"));
    }
  }
}
