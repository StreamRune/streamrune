package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

import ch.qos.logback.classic.Level;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.streamrune.core.StreamRuneMetrics;

/**
 * Verifies that {@link PgNotificationListener} does not permanently give up after a small fixed
 * number of reconnects. It survives many more consecutive reconnect failures than the old cap of 5,
 * reconnects once the connection recovers, and emits a reconnect metric on each failure. A finite
 * {@code maxReconnectAttempts} still stops the listener (making the dead push path observable).
 */
class PgNotificationListenerResilienceTest {

  /** Counts reconnect-metric calls. */
  private static final class CountingMetrics implements StreamRuneMetrics {
    final AtomicInteger reconnects = new AtomicInteger();

    @Override
    public void recordListenerReconnect(String channel) {
      reconnects.incrementAndGet();
    }
  }

  /**
   * A DataSource whose {@link #getConnection()} throws {@code failuresBeforeSuccess} times, then
   * returns a working mock connection that reports one notification per {@code getNotifications}
   * call. The failure count drives the reconnect loop.
   */
  private static final class FlakyDataSource implements DataSource {
    private final int failuresBeforeSuccess;
    final AtomicInteger connectionAttempts = new AtomicInteger();
    final AtomicInteger notificationsFired = new AtomicInteger();

    FlakyDataSource(int failuresBeforeSuccess) {
      this.failuresBeforeSuccess = failuresBeforeSuccess;
    }

    @Override
    public Connection getConnection() throws SQLException {
      int attempt = connectionAttempts.incrementAndGet();
      if (attempt <= failuresBeforeSuccess) {
        throw new SQLException("simulated connection failure #" + attempt);
      }
      return workingConnection();
    }

    private Connection workingConnection() throws SQLException {
      Connection conn = mock(Connection.class);
      Statement stmt = mock(Statement.class);
      when(conn.createStatement()).thenReturn(stmt);
      PGConnection pgConn = mock(PGConnection.class);
      when(conn.unwrap(PGConnection.class)).thenReturn(pgConn);
      // Return a single notification on the first poll so the callback fires, then null (block).
      PGNotification note = mock(PGNotification.class);
      when(pgConn.getNotifications(anyInt()))
          .thenAnswer(
              inv -> {
                notificationsFired.incrementAndGet();
                return new PGNotification[] {note};
              });
      return conn;
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
      return getConnection();
    }

    @Override
    public PrintWriter getLogWriter() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void setLogWriter(PrintWriter out) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void setLoginTimeout(int seconds) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getLoginTimeout() {
      return 0;
    }

    @Override
    public Logger getParentLogger() {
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

  @Test
  void survivesManyReconnectFailuresBeyondOldCapAndRecovers() throws Exception {
    // 8 consecutive failures — well beyond the old hard cap of 5 — then success.
    var ds = new FlakyDataSource(8);
    var metrics = new CountingMetrics();
    var listener =
        PgNotificationListener.builder()
            .dataSource(ds)
            .onNotification(() -> {})
            .metrics(metrics)
            .backoff(5, 20) // fast backoff so 8 failures finish within the test window
            // Default is UNBOUNDED_RECONNECTS; assert the default survives past 5.
            .build();

    listener.start();
    try (listener) {
      // Wait until the listener finally connects (9th attempt) and fires a notification.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (ds.notificationsFired.get() == 0 && System.nanoTime() < deadline) {
        Thread.sleep(50);
      }
      assertTrue(
          ds.notificationsFired.get() > 0,
          "listener should have reconnected and delivered after 8 failures (old cap was 5)");
      assertTrue(listener.isRunning(), "listener should still be running after recovery");
      // Each of the 8 failures emitted a reconnect metric.
      assertTrue(
          metrics.reconnects.get() >= 8,
          "expected >=8 reconnect metrics, got " + metrics.reconnects.get());
    }
  }

  @Test
  void anOutageLogsItsStackTraceOnce() throws Exception {
    var ds = new FlakyDataSource(4);
    var logger =
        (ch.qos.logback.classic.Logger)
            org.slf4j.LoggerFactory.getLogger(PgNotificationListener.class);
    var lines =
        new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
    lines.start();
    logger.addAppender(lines);
    try (var listener =
        PgNotificationListener.builder()
            .dataSource(ds)
            .onNotification(() -> {})
            .backoff(5, 20)
            .build()) {
      listener.start();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (ds.notificationsFired.get() == 0 && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
    } finally {
      logger.detachAppender(lines);
    }
    var lost =
        java.util.List.copyOf(lines.list).stream()
            .filter(
                line ->
                    line.getFormattedMessage().contains("simulated")
                        || line.getThrowableProxy() != null)
            .toList();
    assertEquals(4, lost.size(), "one line per failed attempt");
    assertEquals(1, lost.stream().filter(line -> line.getThrowableProxy() != null).count());
  }

  @Test
  void finiteCapStopsListenerAfterExhaustion() throws Exception {
    // Never succeeds; with a finite cap of 3 the listener must stop and report not-running.
    var ds = new FlakyDataSource(Integer.MAX_VALUE);
    var metrics = new CountingMetrics();
    var listener =
        PgNotificationListener.builder()
            .dataSource(ds)
            .onNotification(() -> {})
            .metrics(metrics)
            .maxReconnectAttempts(3)
            .backoff(5, 20)
            .build();

    listener.start();
    // The listener stops itself once the finite cap is exhausted.
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (listener.isRunning() && System.nanoTime() < deadline) {
      Thread.sleep(50);
    }
    assertFalse(
        listener.isRunning(), "finite cap exhausted → listener stops, push path observable");
    assertTrue(metrics.reconnects.get() >= 3, "each attempt emitted the reconnect metric");
    listener.close();
  }

  /**
   * A data source that answers no connection, and a connection that unwraps to no PostgreSQL
   * connection, each fail the attempt as a lost connection does: counted, backed off, and stopped
   * by a finite cap. The cap is reached: a connection that cannot deliver notifications never
   * counts as listening.
   */
  @Test
  void aMissingConnectionOrPostgresConnectionFailsTheAttempt() throws Exception {
    DataSource noConnection = mock(DataSource.class);
    DataSource noPostgresConnection = mock(DataSource.class);
    when(noPostgresConnection.getConnection()).thenAnswer(inv -> mock(Connection.class));
    for (DataSource ds : new DataSource[] {noConnection, noPostgresConnection}) {
      var metrics = new CountingMetrics();
      var listener =
          PgNotificationListener.builder()
              .dataSource(ds)
              .onNotification(() -> {})
              .metrics(metrics)
              .maxReconnectAttempts(3)
              .backoff(5, 20)
              .build();
      listener.start();
      try (listener) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (listener.isRunning() && System.nanoTime() < deadline) {
          Thread.sleep(20);
        }
        assertFalse(listener.isRunning(), "the finite cap closes the listener");
        assertFalse(listener.isListening(), "nothing was ever listening");
        assertEquals(3, metrics.reconnects.get(), "each failed attempt is counted");
      }
    }
  }

  @Test
  void errorFromTheCallbackClosesTheListenerInsteadOfLeavingItLiveWithNoThread() throws Exception {
    // The working mock connection reports a notification on every poll, so the callback fires at
    // once. An Error from it must not kill the listen thread while the state still says RUNNING:
    // isRunning() would then report a live push path that nothing serves, forever.
    var ds = new FlakyDataSource(0);
    var listener =
        PgNotificationListener.builder()
            .dataSource(ds)
            .onNotification(
                () -> {
                  throw new AssertionError("simulated Error from the notification callback");
                })
            .backoff(5, 20)
            .build();

    listener.start();
    try (listener) {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (listener.isRunning() && System.nanoTime() < deadline) {
        Thread.sleep(50);
      }
      assertTrue(ds.notificationsFired.get() > 0, "the callback must have been invoked");
      assertFalse(listener.isRunning(), "an Error ends the listener as CLOSED, not as LIVE");
    }
  }

  @Test
  void connectFailureWhileCreatingTheDedicatedPoolGoesThroughTheReconnectLoop() throws Exception {
    // A HikariCP source makes the listener derive a dedicated one-connection pool. Nothing listens
    // on port 1, so the first connection fails: that failure must be the reconnect loop's (one
    // reconnect metric, then the finite cap closes the listener), not the pool constructor's,
    // which would end the push path before the loop ever ran.
    var config = new HikariConfig();
    config.setJdbcUrl("jdbc:postgresql://127.0.0.1:1/nowhere");
    config.setUsername("nobody");
    config.setPassword("nothing");
    config.setInitializationFailTimeout(-1); // the outer pool itself must construct
    config.setMaximumPoolSize(1);
    var metrics = new CountingMetrics();
    try (var outer = new HikariDataSource(config)) {
      var listener =
          PgNotificationListener.builder()
              .dataSource(outer)
              .onNotification(() -> {})
              .metrics(metrics)
              .maxReconnectAttempts(1)
              .backoff(5, 20)
              .build();
      listener.start();
      try (listener) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (listener.isRunning() && System.nanoTime() < deadline) {
          Thread.sleep(50);
        }
        assertFalse(listener.isRunning(), "the finite cap closes the listener");
        assertEquals(
            1,
            metrics.reconnects.get(),
            "the connect failure must be counted by the reconnect loop, not swallowed by the"
                + " pool constructor");
      }
    }
  }

  @Test
  void builderRejectsInvalidMaxReconnectAttempts() {
    var ds = new FlakyDataSource(0);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new PgNotificationListener(
                ds, () -> {}, "streamrune_events", -2, StreamRuneMetrics.NOOP));
  }

  /** Both callbacks: neither says anything about the connection, so neither costs it. */
  @Test
  void anExceptionOfACallbackIsLoggedAndCostsNoConnection() throws Exception {
    var ds = new FlakyDataSource(0);
    var metrics = new CountingMetrics();
    var calls = new AtomicInteger();
    var recovered = new CountDownLatch(1);
    var listener =
        PgNotificationListener.builder()
            .dataSource(ds)
            .onListening(
                () -> {
                  throw new IllegalStateException("the first read failed");
                })
            .onNotification(
                () -> {
                  if (calls.incrementAndGet() <= 5) {
                    throw new IllegalStateException("the wake-up failed");
                  }
                  recovered.countDown();
                })
            .metrics(metrics)
            .maxReconnectAttempts(1)
            .backoff(5, 20)
            .build();

    try (LogCapture log = LogCapture.attach(PgNotificationListener.class)) {
      listener.start();
      try (listener) {
        assertTrue(recovered.await(10, TimeUnit.SECONDS), "the listener goes on after a failure");
        assertTrue(listener.isListening());
        assertEquals(1, ds.connectionAttempts.get(), "one connection served all of it");
        assertEquals(0, metrics.reconnects.get(), "a failed callback is no reconnect");
      }
      var warnings = log.events(Level.WARN);
      assertEquals(6, warnings.size());
      assertEquals(
          1,
          warnings.stream().filter(e -> e.getThrowableProxy() != null).count(),
          "the stack trace once in a run of failures");
      assertTrue(warnings.getFirst().getFormattedMessage().startsWith("The callback of channel"));
    }
  }
}
