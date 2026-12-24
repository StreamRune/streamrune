package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.api.exceptionsorter.PostgreSQLExceptionSorter;
import io.agroal.api.security.NamePrincipal;
import io.agroal.api.security.SimplePassword;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@link PgNotificationListener#close()} is prompt whatever its connection comes from. The listen
 * thread spends its life inside the driver's timed wait for notifications, and a pool resets a
 * connection that is handed back to it: a connection handed back by another thread during that wait
 * has its network timeout replaced under the read, which then never times out while it holds the
 * driver's lock. Agroal resets the timeout once a liveness probe has changed it, so the tests close
 * a listener whose connection has been probed.
 */
@Testcontainers
@Timeout(60)
class PgNotificationListenerCloseTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_listener_close");

  private static final Duration PROMPT = Duration.ofSeconds(5);
  private static final long PROBE_INTERVAL_MS = 50;

  /** A probe that outlasts every bound of a test: {@code close()} must not wait for its end. */
  private static final long LONG_PROBE_MS = 60_000;

  /** Where the listener's connection comes from. */
  enum Source {
    /** A pool of the application the listener borrows from: it resets every changed attribute. */
    AGROAL,
    /** A pool behind a proxy: it resets an attribute that differs from its own value. */
    BORROWED_HIKARI,
    /** A HikariCP pool as it is: the listener opens a pool of one from its settings. */
    HIKARI,
    /** No pool: every connection is a new one. */
    PLAIN
  }

  /** Names the sessions of one test in {@code pg_stat_activity}. */
  private final String session = "close-" + UUID.randomUUID();

  private final List<AutoCloseable> pools = new ArrayList<>();
  private SilentPeerProxy proxy;

  @BeforeEach
  void openProxy() throws Exception {
    proxy = new SilentPeerProxy(PG.getHost(), PG.getFirstMappedPort());
  }

  @AfterEach
  void closePools() throws Exception {
    proxy.close();
    for (AutoCloseable pool : pools) {
      pool.close();
    }
  }

  @ParameterizedTest
  @EnumSource(Source.class)
  void closeIsPromptOnceTheConnectionHasBeenProbed(Source source) throws Exception {
    var listenThread = new AtomicReference<Thread>();
    var listener = listening(open(source, 0), listenThread, PROBE_INTERVAL_MS, 500);
    awaitProbed();

    assertTimeoutPreemptively(PROMPT, listener::close);

    assertFalse(listener.isRunning());
    assertFalse(listenThread.get().isAlive(), "close() returned before the listen thread ended");
  }

  @ParameterizedTest
  @EnumSource(
      value = Source.class,
      names = {"AGROAL", "BORROWED_HIKARI"})
  void aBorrowedConnectionGoesBackToItsPoolAsItCame(Source source) throws Exception {
    DataSource pool = open(source, 7);
    int pid;
    int networkTimeout;
    try (Connection conn = pool.getConnection()) {
      pid = backendPid(conn);
      networkTimeout = conn.getNetworkTimeout();
    }
    assertEquals(7_000, networkTimeout);
    var listener = listening(pool, new AtomicReference<>(), PROBE_INTERVAL_MS, 500);
    awaitProbed();

    assertTimeoutPreemptively(PROMPT, listener::close);

    // The pool holds one connection, so this is the one the listener had.
    try (Connection conn = pool.getConnection()) {
      assertEquals(pid, backendPid(conn), "the healthy connection was not kept by its pool");
      assertEquals(List.of(), listenedChannels(conn), "a LISTEN is still registered on it");
      assertEquals(networkTimeout, conn.getNetworkTimeout());
      assertTrue(conn.getAutoCommit());
    }
  }

  @ParameterizedTest
  @EnumSource(Source.class)
  void closeDoesNotWaitForAProbeThatAVanishedServerDoesNotAnswer(Source source) throws Exception {
    var listenThread = new AtomicReference<Thread>();
    var listener = listening(open(source, 0), listenThread, PROBE_INTERVAL_MS, LONG_PROBE_MS);
    awaitProbed();
    proxy.silenceOpenConnections();
    awaitInProbe(listenThread.get());

    assertTimeoutPreemptively(PROMPT, listener::close);

    assertFalse(listenThread.get().isAlive(), "close() returned before the listen thread ended");
  }

  @ParameterizedTest
  @EnumSource(
      value = Source.class,
      names = {"AGROAL", "BORROWED_HIKARI"})
  void aConnectionToAVanishedServerIsNotLentOnByItsPool(Source source) throws Exception {
    DataSource pool = open(source, 0);
    int pid;
    try (Connection conn = pool.getConnection()) {
      pid = backendPid(conn);
    }
    var listener = listening(pool, new AtomicReference<>(), LONG_PROBE_MS, LONG_PROBE_MS);
    proxy.silenceOpenConnections();

    assertTimeoutPreemptively(PROMPT, listener::close);

    int next =
        assertTimeoutPreemptively(
            PROMPT,
            () -> {
              try (Connection conn = pool.getConnection()) {
                return backendPid(conn);
              }
            },
            "the pool lent the connection to the vanished server on");
    assertNotEquals(pid, next);
  }

  @Test
  void aConnectionThatKeepsItsRegistrationIsAbortedBeforeItGoesBack() throws Exception {
    Connection conn = mock(Connection.class);
    Statement stmt = mock(Statement.class);
    PGConnection driver =
        mock(PGConnection.class, withSettings().extraInterfaces(Connection.class));
    when(conn.getAutoCommit()).thenReturn(true);
    when(conn.createStatement()).thenReturn(stmt);
    when(conn.unwrap(PGConnection.class)).thenReturn(driver);
    when(driver.getNotifications(anyInt()))
        .thenAnswer(
            wait -> {
              Thread.sleep(5);
              return null;
            });
    when(stmt.execute("UNLISTEN \"streamrune_events\""))
        .thenThrow(new SQLException("cannot execute UNLISTEN", "25006"));
    DataSource pool = mock(DataSource.class);
    when(pool.getConnection()).thenReturn(conn);
    var listener = listening(pool, new AtomicReference<>(), LONG_PROBE_MS, LONG_PROBE_MS);

    listener.close();

    var order = inOrder(driver, conn);
    order.verify((Connection) driver).abort(any());
    order.verify(conn).close();
    verify(conn, times(1)).close();
  }

  @Test
  void anInterruptedCloseLeavesNoThreadWaitingForAVanishedServer() throws Exception {
    var listenThread = new AtomicReference<Thread>();
    var listener = listening(open(Source.PLAIN, 0), listenThread, PROBE_INTERVAL_MS, LONG_PROBE_MS);
    awaitProbed();
    proxy.silenceOpenConnections();
    awaitInProbe(listenThread.get());
    var stillInterrupted = new AtomicBoolean();

    Thread closer =
        Thread.ofPlatform()
            .start(
                () -> {
                  Thread.currentThread().interrupt();
                  listener.close();
                  stillInterrupted.set(Thread.currentThread().isInterrupted());
                });

    assertTrue(closer.join(PROMPT), "an interrupted close() did not return");
    assertTrue(stillInterrupted.get(), "close() swallowed the interrupt of its caller");
    assertTrue(listenThread.get().join(PROMPT), "the listen thread did not end");
  }

  @Test
  void everyConcurrentCloseReturnsOnceTheListenThreadHasEnded() throws Exception {
    var listenThread = new AtomicReference<Thread>();
    var listener = listening(open(Source.AGROAL, 0), listenThread, PROBE_INTERVAL_MS, 500);
    awaitProbed();
    var endedFirst = new boolean[8];
    var closers = new ArrayList<Thread>();
    for (int i = 0; i < endedFirst.length; i++) {
      int closer = i;
      closers.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    listener.close();
                    endedFirst[closer] = !listenThread.get().isAlive();
                  }));
    }

    for (int i = 0; i < endedFirst.length; i++) {
      assertTrue(closers.get(i).join(PROMPT), "a concurrent close() did not return");
      assertTrue(endedFirst[i], "close() returned before the listen thread ended");
    }
  }

  @ParameterizedTest
  @EnumSource(Source.class)
  void aListenerClosedFromItsOwnCallbackReleasesItsConnection(Source source) throws Exception {
    DataSource dataSource = open(source, 0);
    var self = new AtomicReference<PgNotificationListener>();
    var listenThread = new AtomicReference<Thread>();
    var listener =
        PgNotificationListener.builder()
            .dataSource(dataSource)
            .onNotification(() -> self.get().close())
            .onListening(() -> listenThread.set(Thread.currentThread()))
            .build();
    self.set(listener);
    listener.start();
    await(listener::isListening, "the listener never listened");

    try (Connection conn = direct();
        var stmt = conn.createStatement()) {
      stmt.execute("NOTIFY streamrune_events");
    }

    assertTrue(listenThread.get().join(PROMPT), "the listen thread did not end");
    assertFalse(listener.isRunning());
    if (source == Source.AGROAL || source == Source.BORROWED_HIKARI) {
      try (Connection conn = dataSource.getConnection()) {
        assertEquals(List.of(), listenedChannels(conn), "a LISTEN is still registered on it");
      }
    } else {
      await(() -> sessions().isEmpty(), "the listener left a session open");
    }
  }

  private PgNotificationListener listening(
      DataSource dataSource,
      AtomicReference<Thread> listenThread,
      long probeIntervalMs,
      long probeTimeoutMs)
      throws Exception {
    var listener =
        PgNotificationListener.builder()
            .dataSource(dataSource)
            .onNotification(() -> {})
            .onListening(() -> listenThread.set(Thread.currentThread()))
            .livenessProbe(probeIntervalMs, probeTimeoutMs)
            .build();
    listener.start();
    await(listener::isListening, "the listener never listened");
    return listener;
  }

  /** Waits until the listener has probed its connection, so that a wait for notifications runs. */
  private void awaitProbed() throws Exception {
    await(() -> sessions().contains("SELECT 1"), "the listener never probed its connection");
  }

  private static void awaitInProbe(Thread listenThread) throws Exception {
    await(
        () -> {
          for (StackTraceElement frame : listenThread.getStackTrace()) {
            if (frame.getMethodName().equals("probeIfQuiet")) {
              return true;
            }
          }
          return false;
        },
        "the listener never probed the silent connection");
  }

  /** The last statement of every session of this test. */
  private List<String> sessions() throws SQLException {
    try (Connection conn = direct();
        var stmt =
            conn.prepareStatement(
                "SELECT query FROM pg_stat_activity"
                    + " WHERE application_name LIKE ? AND state = 'idle'")) {
      stmt.setString(1, session + "%");
      var queries = new ArrayList<String>();
      try (var rows = stmt.executeQuery()) {
        while (rows.next()) {
          queries.add(rows.getString(1));
        }
      }
      return queries;
    }
  }

  private static int backendPid(Connection conn) throws SQLException {
    try (var stmt = conn.createStatement();
        var rows = stmt.executeQuery("SELECT pg_backend_pid()")) {
      rows.next();
      return rows.getInt(1);
    }
  }

  private static List<String> listenedChannels(Connection conn) throws SQLException {
    var channels = new ArrayList<String>();
    try (var stmt = conn.createStatement();
        var rows = stmt.executeQuery("SELECT pg_listening_channels()")) {
      while (rows.next()) {
        channels.add(rows.getString(1));
      }
    }
    return channels;
  }

  private static Connection direct() throws SQLException {
    return DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
  }

  /** Opens {@code source} through the proxy; a pool holds one connection. */
  private DataSource open(Source source, int networkTimeoutSeconds) throws SQLException {
    String url =
        proxy.jdbcUrl(PG.getDatabaseName())
            + "?ApplicationName="
            + session
            + "&socketTimeout="
            + networkTimeoutSeconds;
    return switch (source) {
      case AGROAL -> agroal(url, networkTimeoutSeconds);
      case BORROWED_HIKARI -> new BorrowedDataSource(hikari(url, 1));
      case HIKARI -> hikari(url, 0);
      case PLAIN -> {
        var plain = new PGSimpleDataSource();
        plain.setUrl(url);
        plain.setUser(PG.getUsername());
        plain.setPassword(PG.getPassword());
        yield plain;
      }
    };
  }

  private AgroalDataSource agroal(String url, int networkTimeoutSeconds) throws SQLException {
    var pool =
        AgroalDataSource.from(
            new AgroalDataSourceConfigurationSupplier()
                .connectionPoolConfiguration(
                    config ->
                        config
                            .maxSize(1)
                            // As Quarkus sets it: a pool without one lends a closed connection on.
                            .exceptionSorter(new PostgreSQLExceptionSorter())
                            .acquisitionTimeout(Duration.ofSeconds(5))
                            .connectionFactoryConfiguration(
                                factory ->
                                    factory
                                        .jdbcUrl(url)
                                        .networkTimeout(Duration.ofSeconds(networkTimeoutSeconds))
                                        .principal(new NamePrincipal(PG.getUsername()))
                                        .credential(new SimplePassword(PG.getPassword())))));
    pools.add(pool);
    return pool;
  }

  private HikariDataSource hikari(String url, int minimumIdle) {
    var config = new HikariConfig();
    config.setJdbcUrl(url);
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(1);
    config.setMinimumIdle(minimumIdle);
    config.setInitializationFailTimeout(-1);
    var pool = new HikariDataSource(config);
    pools.add(pool);
    return pool;
  }

  private interface Condition {
    boolean holds() throws Exception;
  }

  private static void await(Condition condition, String failure) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.holds()) {
        return;
      }
      Thread.sleep(10);
    }
    fail(failure);
  }
}
