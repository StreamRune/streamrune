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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.api.exceptionsorter.PostgreSQLExceptionSorter;
import io.agroal.api.security.NamePrincipal;
import io.agroal.api.security.SimplePassword;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@link PgNotificationListener#close()} is prompt whatever its connection comes from. The listen
 * thread spends its life inside the driver's timed wait for notifications, and a pool resets a
 * connection that is handed back to it: a connection handed back by another thread during that wait
 * has its network timeout replaced under the read, which then never times out while it holds the
 * driver's lock. Agroal resets the timeout once the listener has changed it, which it does for the
 * LISTEN and for each liveness probe.
 */
@Testcontainers
@Timeout(180)
class PgNotificationListenerCloseTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_listener_close");

  /**
   * Tells a close() that ends from one that hangs, or waits for a bound meant to be out of reach:
   * far above what a slow machine needs, below {@link #OUT_OF_REACH_MS}.
   */
  private static final Duration PROMPT = Duration.ofSeconds(20);

  /** A bound that a test must not depend on. */
  private static final long OUT_OF_REACH_MS = 60_000;

  /** The grace before the abort in the tests that are about the abort. */
  private static final long SHORT_GRACE_MS = 300;

  private static final long PROBE_INTERVAL_MS = 50;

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
  @EnumSource(Source.class)
  void closeIsPromptOnAConnectionThatWasNeverProbed(Source source) throws Exception {
    var listenThread = new AtomicReference<Thread>();
    var listener = listening(open(source, 0), listenThread, OUT_OF_REACH_MS, OUT_OF_REACH_MS);
    awaitInFrame(listenThread.get(), "getNotifications", "the listener never waited");

    assertTimeoutPreemptively(PROMPT, listener::close);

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
    var listener = listening(pool, new AtomicReference<>(), PROBE_INTERVAL_MS, 10_000);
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
    var listener =
        listening(open(source, 0), listenThread, PgNotificationListenerCloseTest::abortedSoon);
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
    var listener = listening(pool, new AtomicReference<>(), OUT_OF_REACH_MS, OUT_OF_REACH_MS);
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
    var listener = listening(pool, new AtomicReference<>(), OUT_OF_REACH_MS, OUT_OF_REACH_MS);

    listener.close();

    var order = inOrder(driver, conn);
    order.verify((Connection) driver).abort(any());
    order.verify(conn).close();
    verify(conn, times(1)).close();
  }

  @Test
  void anInterruptedCloseLeavesNoThreadWaitingForAVanishedServer() throws Exception {
    var listenThread = new AtomicReference<Thread>();
    var listener =
        listening(open(Source.PLAIN, 0), listenThread, PROBE_INTERVAL_MS, OUT_OF_REACH_MS);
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

  @ParameterizedTest
  @EnumSource(
      value = Source.class,
      names = {"AGROAL", "BORROWED_HIKARI"})
  void closeEndsAWaitForAConnectionOfAnExhaustedPool(Source source) throws Exception {
    DataSource pool = open(source, 0);
    var listenThread = new AtomicReference<Thread>();
    var listener =
        PgNotificationListener.builder()
            .dataSource(recording(pool, listenThread))
            .onNotification(() -> {})
            .closeBounds(OUT_OF_REACH_MS, OUT_OF_REACH_MS)
            .build();
    try (Connection held = pool.getConnection()) {
      listener.start();
      await(
          () ->
              listenThread.get() != null
                  && listenThread.get().getState() == Thread.State.TIMED_WAITING,
          "the listener never waited for a connection");

      assertTimeoutPreemptively(PROMPT, listener::close);

      assertFalse(listenThread.get().isAlive());
      assertTrue(held.isValid(5));
    }
  }

  @Test
  void duringTheBackoffNothingIsHeldAndCloseEndsIt() throws Exception {
    DataSource pool = open(Source.AGROAL, 0);
    var listenThread = new AtomicReference<Thread>();
    var listener =
        listening(
            pool,
            listenThread,
            tuned ->
                tuned
                    .backoff(OUT_OF_REACH_MS, OUT_OF_REACH_MS)
                    .closeBounds(OUT_OF_REACH_MS, OUT_OF_REACH_MS));
    terminateSessions();

    await(() -> !listener.isListening(), "a listener without a connection says it is listening");
    assertTrue(listener.isRunning());
    awaitInFrame(listenThread.get(), "sleep", "the listener never waited to reconnect");
    try (Connection conn = assertTimeoutPreemptively(PROMPT, () -> pool.getConnection())) {
      assertEquals(List.of(), listenedChannels(conn));
    }

    assertTimeoutPreemptively(PROMPT, listener::close);

    assertFalse(listenThread.get().isAlive());
  }

  @ParameterizedTest
  @EnumSource(
      value = Source.class,
      names = {"AGROAL", "BORROWED_HIKARI"})
  void closeAbortsAFirstListenThatAVanishedServerDoesNotAnswer(Source source) throws Exception {
    DataSource pool = open(source, 0);
    int pid;
    try (Connection conn = pool.getConnection()) {
      pid = backendPid(conn);
    }
    proxy.silenceOpenConnections();
    var listenThread = new AtomicReference<Thread>();
    var listener =
        abortedSoon(
                PgNotificationListener.builder()
                    .dataSource(recording(pool, listenThread))
                    .onNotification(() -> {}))
            .build();
    listener.start();
    await(() -> listenThread.get() != null, "the listener never asked for a connection");
    awaitInFrame(listenThread.get(), "execute", "the listener never sent its LISTEN");
    assertFalse(listener.isListening());

    assertTimeoutPreemptively(PROMPT, listener::close);

    assertFalse(listenThread.get().isAlive());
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
  void anErrorOfTheCallbackStopsTheListenerAndGivesTheConnectionBack() throws Exception {
    DataSource pool = open(Source.AGROAL, 0);
    var listenThread = new AtomicReference<Thread>();
    var listener =
        listening(
            pool,
            listenThread,
            tuned ->
                tuned.onNotification(
                    () -> {
                      // The error ends the thread; keep its stack trace out of the test output.
                      Thread.currentThread().setUncaughtExceptionHandler((thread, error) -> {});
                      throw new AssertionError("the callback failed");
                    }));

    notifyChannel();

    assertTrue(listenThread.get().join(PROMPT), "the listen thread did not end");
    assertFalse(listener.isRunning());
    assertFalse(listener.isListening());
    try (Connection conn = pool.getConnection()) {
      assertEquals(List.of(), listenedChannels(conn), "a LISTEN is still registered on it");
    }
    assertTimeoutPreemptively(PROMPT, listener::close);
  }

  @Test
  void closeLeavesTheConnectionOfARunningCallbackAlone() throws Exception {
    DataSource pool = open(Source.AGROAL, 0);
    int pid;
    try (Connection conn = pool.getConnection()) {
      pid = backendPid(conn);
    }
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    var listenThread = new AtomicReference<Thread>();
    var listener =
        listening(
            pool,
            listenThread,
            tuned ->
                tuned
                    .closeBounds(50, OUT_OF_REACH_MS)
                    .onNotification(
                        () -> {
                          entered.countDown();
                          awaitUninterruptibly(finish);
                        }));
    notifyChannel();
    assertTrue(entered.await(20, TimeUnit.SECONDS), "the callback never ran");
    Thread closer = Thread.ofPlatform().daemon().start(listener::close);
    assertFalse(closer.join(Duration.ofSeconds(1)), "close() did not wait for the callback");
    finish.countDown();

    assertTrue(closer.join(PROMPT), "close() did not return after the callback");

    try (Connection conn = pool.getConnection()) {
      assertEquals(pid, backendPid(conn), "a healthy connection was aborted");
      assertEquals(List.of(), listenedChannels(conn));
    }
  }

  @Test
  void aCloseThatGivesUpOnACallbackSaysSo() throws Exception {
    var logger =
        (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(PgNotificationListener.class);
    var lines = new ListAppender<ILoggingEvent>();
    lines.start();
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    var listenThread = new AtomicReference<Thread>();
    var listener =
        listening(
            open(Source.AGROAL, 0),
            listenThread,
            tuned ->
                tuned
                    .closeBounds(20, 100)
                    .onNotification(
                        () -> {
                          entered.countDown();
                          awaitUninterruptibly(finish);
                        }));
    notifyChannel();
    assertTrue(entered.await(20, TimeUnit.SECONDS), "the callback never ran");
    logger.addAppender(lines);
    try {
      assertTimeoutPreemptively(PROMPT, listener::close);
    } finally {
      logger.detachAppender(lines);
      finish.countDown();
    }

    assertEquals(
        1,
        List.copyOf(lines.list).stream()
            .filter(line -> line.getLevel() == Level.WARN)
            .filter(line -> line.getFormattedMessage().contains("'streamrune_events' did not stop"))
            .count());
    assertTrue(listenThread.get().join(PROMPT), "the listen thread did not end");
  }

  @Test
  void anInterruptedCloseLeavesTheDedicatedPoolToTheListenThread() throws Exception {
    var pool = new RecordingListenDataSource(open(Source.HIKARI, 0));
    var listenThread = new AtomicReference<Thread>();
    var listener = listening(pool, listenThread, OUT_OF_REACH_MS, OUT_OF_REACH_MS);

    Thread closer =
        Thread.ofPlatform()
            .start(
                () -> {
                  Thread.currentThread().interrupt();
                  listener.close();
                });

    assertTrue(closer.join(PROMPT), "an interrupted close() did not return");
    assertTrue(listenThread.get().join(PROMPT), "the listen thread did not end");
    assertEquals(
        listenThread.get(),
        pool.closedBy.getFirst(),
        "the pool was closed under the listen thread, or not by it");
    assertFalse(
        pool.interruptedAtClose.contains(true),
        "an interrupted thread closed the pool: HikariCP leaves its session open then");
    await(() -> sessions().isEmpty(), "the pool left a session open");
  }

  @Test
  void anInterruptedCloseOfAnUnstartedListenerClosesTheDedicatedPoolInFull() throws Exception {
    var pool = new RecordingListenDataSource(open(Source.HIKARI, 0));
    var listener = new PgNotificationListener(pool, () -> {});

    Thread.currentThread().interrupt();
    listener.close();

    assertTrue(Thread.interrupted(), "close() lost the interrupt of its caller");
    assertEquals(List.of(false), pool.interruptedAtClose);
  }

  @Test
  void aCloseFromTheCallbackIsNotDisturbedByTheInterruptOfAnotherClose() throws Exception {
    var pool = new RecordingListenDataSource(open(Source.HIKARI, 0));
    var self = new AtomicReference<PgNotificationListener>();
    var listenThread = new AtomicReference<Thread>();
    var other = new AtomicReference<Thread>();
    self.set(
        listening(
            pool,
            listenThread,
            tuned ->
                tuned
                    .closeBounds(OUT_OF_REACH_MS, OUT_OF_REACH_MS)
                    .onNotification(() -> self.get().close())));
    // While the listen thread closes the pool, another thread closes the listener and waits.
    pool.duringFirstClose =
        () -> {
          other.set(Thread.ofPlatform().daemon().start(self.get()::close));
          while (other.get().getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
          }
        };

    notifyChannel();

    assertTrue(listenThread.get().join(PROMPT), "the listen thread did not end");
    assertTrue(other.get().join(PROMPT), "the other close() did not return");
    assertFalse(
        pool.interruptedAtClose.contains(true),
        "the other close() interrupted the thread that closes the pool");
  }

  @Test
  void aReturnedConnectionCarriesNoNotification() throws Exception {
    DataSource pool = open(Source.AGROAL, 0);
    var self = new AtomicReference<PgNotificationListener>();
    var listenThread = new AtomicReference<Thread>();
    var listener =
        listening(
            pool,
            listenThread,
            tuned ->
                tuned.onNotification(
                    () -> {
                      try {
                        // Arrives before the answer to the UNLISTEN of the close below.
                        notifyChannel();
                        Thread.sleep(300);
                      } catch (SQLException | InterruptedException e) {
                        throw new IllegalStateException(e);
                      }
                      self.get().close();
                    }));
    self.set(listener);

    notifyChannel();

    assertTrue(listenThread.get().join(PROMPT), "the listen thread did not end");
    try (Connection conn = pool.getConnection()) {
      var left = conn.unwrap(PGConnection.class).getNotifications();
      assertTrue(left == null || left.length == 0, "the pool got a notification with it");
    }
  }

  @Test
  void aCloseThatRacesTheStartLeavesNoThreadBehind() throws Exception {
    DataSource unreachable = mock(DataSource.class);
    when(unreachable.getConnection()).thenThrow(new SQLException("connection refused", "08001"));
    for (int i = 0; i < 500; i++) {
      var listener = new PgNotificationListener(unreachable, () -> {});
      var before = listenThreads();
      Thread starter = Thread.ofPlatform().start(listener::start);
      while (!listener.isRunning()) {
        Thread.onSpinWait();
      }
      listener.close();
      var after = listenThreads();
      starter.join();
      after.addAll(listenThreads());
      after.removeAll(before);
      assertEquals(Set.of(), after, "close() returned before the listen thread ended");
    }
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

    notifyChannel();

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

  /** A listener whose connection is never aborted within a test: it has to stop on its own. */
  private static PgNotificationListener listening(
      DataSource dataSource,
      AtomicReference<Thread> listenThread,
      long probeIntervalMs,
      long probeTimeoutMs)
      throws Exception {
    return listening(
        dataSource,
        listenThread,
        listener ->
            listener
                .livenessProbe(probeIntervalMs, probeTimeoutMs)
                .closeBounds(OUT_OF_REACH_MS, OUT_OF_REACH_MS));
  }

  private static PgNotificationListener listening(
      DataSource dataSource,
      AtomicReference<Thread> listenThread,
      UnaryOperator<PgNotificationListener.Builder> tuning)
      throws Exception {
    var listener =
        tuning
            .apply(
                PgNotificationListener.builder()
                    .dataSource(dataSource)
                    .onNotification(() -> {})
                    .onListening(() -> listenThread.set(Thread.currentThread())))
            .build();
    listener.start();
    await(listener::isListening, "the listener never listened");
    return listener;
  }

  private static PgNotificationListener.Builder abortedSoon(
      PgNotificationListener.Builder listener) {
    return listener
        .livenessProbe(PROBE_INTERVAL_MS, OUT_OF_REACH_MS)
        .closeBounds(SHORT_GRACE_MS, OUT_OF_REACH_MS);
  }

  private static void notifyChannel() throws SQLException {
    try (Connection conn = direct();
        var stmt = conn.createStatement()) {
      stmt.execute("NOTIFY streamrune_events");
    }
  }

  private static void awaitInFrame(Thread thread, String method, String failure) throws Exception {
    await(
        () -> {
          for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getMethodName().equals(method)) {
              return true;
            }
          }
          return false;
        },
        failure);
  }

  /** Lends what {@code pool} lends, and tells which thread asks for it. */
  private static DataSource recording(DataSource pool, AtomicReference<Thread> asking)
      throws SQLException {
    DataSource recording = mock(DataSource.class);
    when(recording.getConnection())
        .thenAnswer(
            call -> {
              asking.set(Thread.currentThread());
              return pool.getConnection();
            });
    return recording;
  }

  /** Records each closing thread, and whether it was interrupted. */
  private static final class RecordingListenDataSource implements ListenDataSource {
    private final ListenDataSource pool;
    final List<Boolean> interruptedAtClose = new CopyOnWriteArrayList<>();
    final List<Thread> closedBy = new CopyOnWriteArrayList<>();
    volatile Runnable duringFirstClose = () -> {};

    RecordingListenDataSource(DataSource pool) {
      this.pool = new PooledListenDataSource(pool);
    }

    @Override
    public Connection getConnection() throws SQLException {
      return pool.getConnection();
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
      return pool.getConnection(username, password);
    }

    @Override
    public void close() {
      Runnable first = duringFirstClose;
      duringFirstClose = () -> {};
      first.run();
      closedBy.add(Thread.currentThread());
      interruptedAtClose.add(Thread.currentThread().isInterrupted());
      pool.close();
    }

    @Override
    public PrintWriter getLogWriter() throws SQLException {
      return pool.getLogWriter();
    }

    @Override
    public void setLogWriter(PrintWriter out) throws SQLException {
      pool.setLogWriter(out);
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
      pool.setLoginTimeout(seconds);
    }

    @Override
    public int getLoginTimeout() throws SQLException {
      return pool.getLoginTimeout();
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
      return pool.getParentLogger();
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
      return pool.unwrap(iface);
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws SQLException {
      return pool.isWrapperFor(iface);
    }
  }

  /** Waits until the listener has probed its connection, so that a wait for notifications runs. */
  private void awaitProbed() throws Exception {
    await(() -> sessions().contains("SELECT 1"), "the listener never probed its connection");
  }

  private static void awaitInProbe(Thread listenThread) throws Exception {
    awaitInFrame(listenThread, "probeIfQuiet", "the listener never probed the silent connection");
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

  private static Set<Thread> listenThreads() {
    var threads = new HashSet<Thread>();
    for (Thread thread : Thread.getAllStackTraces().keySet()) {
      if (thread.getName().equals("streamrune-pg-listener")) {
        threads.add(thread);
      }
    }
    return threads;
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    while (true) {
      try {
        latch.await();
        return;
      } catch (InterruptedException _) {
        // The interrupt of close() does not end this callback.
      }
    }
  }

  private void terminateSessions() throws SQLException {
    try (Connection conn = direct();
        var stmt =
            conn.prepareStatement(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                    + " WHERE application_name LIKE ?")) {
      stmt.setString(1, session + "%");
      stmt.execute();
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
                            .acquisitionTimeout(Duration.ofMillis(OUT_OF_REACH_MS))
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
    config.setConnectionTimeout(OUT_OF_REACH_MS);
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
