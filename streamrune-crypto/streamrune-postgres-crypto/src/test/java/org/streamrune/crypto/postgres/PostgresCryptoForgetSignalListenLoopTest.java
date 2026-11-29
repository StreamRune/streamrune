package org.streamrune.crypto.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

/**
 * The listen loop of {@link PostgresCryptoForgetSignal} against LISTEN connections the test drives:
 * what each wait for notifications yields, whether the connection answers its liveness probe, and
 * when the pool hands out the next connection. The same behaviour against a real PostgreSQL is
 * covered by {@link PostgresCryptoForgetListenWindowIntegrationTest}.
 */
class PostgresCryptoForgetSignalListenLoopTest {

  private static final long ONE_HOUR_MS = Duration.ofHours(1).toMillis();

  @Test
  void theChannelStopsReportingThatItListensAsSoonAsItsConnectionFails() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    // A reconnect backoff of an hour: the loop is still backing off when the test looks.
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, ONE_HOUR_MS);
    try (signal) {
      signal.subscribe(token -> {});
      awaitUntil(signal::isListening, "the channel never listened");

      first.deliveries.add(new SQLException("connection reset"));

      awaitUntil(
          () -> !signal.isListening(),
          "the channel reported that it listens while it waits to reconnect");
      assertEquals(1, pool.borrows.get(), "the loop is still in its reconnect backoff");
      assertTrue(first.closed.get());
    }
  }

  @Test
  void aConnectionThatStopsAnsweringIsReplacedAndItsSubscribersEvictAgain() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, 50, 10);
    var listeningRounds = new AtomicInteger();
    try (signal) {
      signal.subscribe(token -> {}, listeningRounds::incrementAndGet);
      awaitUntil(signal::isListening, "the channel never listened");
      assertEquals(1, listeningRounds.get());

      // The server vanished without closing the connection: every wait for notifications returns
      // nothing and no error ever arrives; only a probe that needs an answer can tell.
      first.answersProbe.set(false);

      awaitUntil(
          () -> !signal.isListening(),
          "a connection that failed its liveness probe was still reported listening");
      assertTrue(first.aborted.get(), "the dead connection is aborted, not handed back for reuse");
      assertTrue(first.closed.get());

      pool.handOutNext();
      awaitUntil(signal::isListening, "the channel never listened on the replacement connection");
      assertEquals(
          2, listeningRounds.get(), "subscribers evict again once the replacement LISTEN works");
      assertEquals(2, pool.borrows.get());
    }
  }

  @Test
  void aDeadConnectionWhoseAbortFailsIsReplacedAllTheSame() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    first.abortFails = true;
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, 50, 10);
    var listeningRounds = new AtomicInteger();
    try (signal) {
      signal.subscribe(token -> {}, listeningRounds::incrementAndGet);
      awaitUntil(signal::isListening, "the channel never listened");

      first.answersProbe.set(false);
      awaitUntil(() -> !signal.isListening(), "the dead connection was still reported listening");
      pool.handOutNext();

      awaitUntil(() -> listeningRounds.get() == 2, "the channel never listened again");
      assertTrue(first.aborted.get());
    }
  }

  @Test
  void aQuietConnectionThatAnswersItsProbeIsKept() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, 20, 10);
    var listeningRounds = new AtomicInteger();
    try (signal) {
      signal.subscribe(token -> {}, listeningRounds::incrementAndGet);

      awaitUntil(() -> first.probes.get() >= 3, "a quiet connection was never probed");

      assertTrue(signal.isListening());
      assertEquals(1, pool.borrows.get(), "a connection that answers is kept");
      assertEquals(1, listeningRounds.get(), "nothing is evicted while the connection answers");
    }
  }

  @Test
  void aSubscriberCallbackThatThrowsARuntimeExceptionDoesNotStopTheChannel() throws Exception {
    var pool = new FakeListenPool();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    BlockingQueue<String> heard = new LinkedBlockingQueue<>();
    var listeningRounds = new AtomicInteger();
    try (LogCapture logs = LogCapture.attach(PostgresCryptoForgetSignal.class);
        signal) {
      signal.subscribe(
          token -> {
            throw new IllegalStateException("a subscriber that fails on every token");
          },
          () -> {
            throw new IllegalStateException("a subscriber that fails when the channel listens");
          });
      signal.subscribe(heard::add, listeningRounds::incrementAndGet);
      // The pool hands out its connection once every subscriber is registered.
      FakeListenConnection first = pool.handOutNext();

      awaitUntil(signal::isListening, "an exception thrown by onListening stopped the channel");
      assertEquals(
          1, listeningRounds.get(), "the other subscriber is told that the channel listens");
      first.deliveries.add("token-1");
      first.deliveries.add("token-2");

      assertEquals("token-1", heard.poll(15, TimeUnit.SECONDS), "the other subscriber hears");
      assertEquals("token-2", heard.poll(15, TimeUnit.SECONDS), "the thread keeps listening");
      assertTrue(signal.isListening(), "an exception thrown by onForget stopped the channel");
      assertFalse(signal.isListeningTerminated());
      assertEquals(1, pool.borrows.get(), "the connection is kept");
      assertEquals(3, logs.warnings().size(), "each failed callback is logged");
      assertTrue(logs.errors().isEmpty());
    }
  }

  @Test
  void anErrorFromAForgetCallbackEndsTheListenThreadForGood() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    BlockingQueue<String> heardBefore = new LinkedBlockingQueue<>();
    BlockingQueue<String> heardAfter = new LinkedBlockingQueue<>();
    try (LogCapture logs = LogCapture.attach(PostgresCryptoForgetSignal.class);
        signal) {
      signal.subscribe(heardBefore::add);
      signal.subscribe(
          token -> {
            throw new AssertionError("a subscriber that cannot go on");
          });
      signal.subscribe(heardAfter::add);
      awaitUntil(signal::isListening, "the channel never listened");
      assertFalse(signal.isListeningTerminated());

      first.deliveries.add("token-1");
      awaitUntil(signal::isListeningTerminated, "an Error did not end the listen thread");

      assertFalse(signal.isListening(), "a channel whose thread ended does not listen");
      assertTrue(signal.isSubscribed(), "it stays subscribed until it is closed");
      assertEquals("token-1", heardBefore.poll(15, TimeUnit.SECONDS));
      assertTrue(heardAfter.isEmpty(), "the subscribers after the one that threw are skipped");
      assertTrue(first.closed.get(), "the LISTEN connection is given back");

      // Nothing reconnects: a connection the pool has ready is never borrowed.
      pool.handOutNext();
      awaitUntil(() -> logs.errors().size() == 1, "the end of the listen thread was not logged");
      assertTrue(
          logs.errors().getFirst().getFormattedMessage().contains("restart this replica"),
          logs.errors().getFirst().getFormattedMessage());
      assertFalse(logs.errors().getFirst().getFormattedMessage().contains("token-1"));
      Thread.sleep(100);
      assertEquals(1, pool.borrows.get());
      assertFalse(signal.isListening());
    }
    assertTrue(signal.isListeningTerminated(), "closing the channel does not start it again");
  }

  @Test
  void aListenThreadThatEndedOnAnErrorClosesItsListenPoolOnce() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    try (signal) {
      signal.subscribe(token -> {});
      awaitUntil(signal::isListening, "the channel never listened");
      assertEquals(0, pool.closes.get());

      first.deliveries.add(new AssertionError("a driver that cannot go on"));

      awaitUntil(() -> pool.closes.get() == 1, "the ended thread left its LISTEN pool open");
      assertTrue(signal.isListeningTerminated());
      assertTrue(first.closed.get(), "the connection went back before the pool was closed");
    }
    signal.close();
    assertEquals(1, pool.closes.get(), "close() finds no pool left to close");
  }

  @Test
  void aListenPoolThatCannotBeClosedDoesNotKeepTheEndedThreadFromBeingReported() throws Exception {
    var pool = new FakeListenPool();
    pool.closeFails = true;
    FakeListenConnection first = pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    try (LogCapture logs = LogCapture.attach(PostgresCryptoForgetSignal.class);
        signal) {
      signal.subscribe(token -> {});
      awaitUntil(signal::isListening, "the channel never listened");

      first.deliveries.add(new AssertionError("a driver that cannot go on"));

      awaitUntil(() -> pool.closes.get() == 1, "the ended thread never tried to close its pool");
      awaitUntil(() -> logs.warnings().size() == 1, "the failed close was not logged");
      assertTrue(signal.isListeningTerminated());
      assertEquals(1, logs.errors().size());
    }
  }

  @Test
  void closingAChannelWhoseThreadStillListensClosesItsListenPoolOnce() throws Exception {
    var pool = new FakeListenPool();
    pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    signal.subscribe(token -> {});
    awaitUntil(signal::isListening, "the channel never listened");

    signal.close();
    signal.close();

    assertEquals(1, pool.closes.get());
    assertFalse(signal.isListeningTerminated());
  }

  @Test
  void anErrorWhileTheChannelStartsListeningEndsTheThreadBeforeItListens() throws Exception {
    var pool = new FakeListenPool();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    var listenedWhenTold = new AtomicBoolean(true);
    var laterSubscribersTold = new AtomicInteger();
    BlockingQueue<String> heard = new LinkedBlockingQueue<>();
    try (signal) {
      signal.subscribe(
          token -> {},
          () -> {
            listenedWhenTold.set(signal.isListening());
            throw new AssertionError("a subscriber that cannot drop what it holds");
          });
      signal.subscribe(heard::add, laterSubscribersTold::incrementAndGet);
      // The pool hands out its connection once every subscriber is registered.
      FakeListenConnection first = pool.handOutNext();

      awaitUntil(signal::isListeningTerminated, "an Error did not end the listen thread");

      assertFalse(listenedWhenTold.get());
      assertFalse(signal.isListening(), "the channel was never marked listening");
      assertEquals(0, laterSubscribersTold.get());
      first.deliveries.add("token-1");
      Thread.sleep(100);
      assertTrue(heard.isEmpty(), "a thread that ended delivers nothing");
      assertEquals(1, pool.borrows.get());
    }
  }

  @Test
  void anErrorOfTheListenLoopItselfEndsTheThreadForGood() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    try (signal) {
      signal.subscribe(token -> {});
      awaitUntil(signal::isListening, "the channel never listened");

      first.deliveries.add(new AssertionError("a driver that cannot go on"));

      awaitUntil(signal::isListeningTerminated, "an Error did not end the listen thread");
      assertFalse(signal.isListening());
      pool.handOutNext();
      Thread.sleep(100);
      assertEquals(1, pool.borrows.get(), "an Error is not retried on a new connection");
    }
  }

  @Test
  void aConnectionThatFailsWithARuntimeExceptionIsReplaced() throws Exception {
    var pool = new FakeListenPool();
    FakeListenConnection first = pool.handOutNext();
    var signal = new PostgresCryptoForgetSignal(pool, () -> pool, ONE_HOUR_MS, 10);
    var listeningRounds = new AtomicInteger();
    try (signal) {
      signal.subscribe(token -> {}, listeningRounds::incrementAndGet);
      awaitUntil(signal::isListening, "the channel never listened");

      first.deliveries.add(new IllegalStateException("a driver that fails unchecked"));
      awaitUntil(() -> !signal.isListening(), "the failed connection was still reported listening");
      pool.handOutNext();

      awaitUntil(() -> listeningRounds.get() == 2, "the channel never listened again");
      assertTrue(signal.isListening());
    }
  }

  @Test
  void theProbeIntervalAndTheReconnectBackoffMustBePositive() {
    var pool = new FakeListenPool();
    assertThrows(
        IllegalArgumentException.class,
        () -> new PostgresCryptoForgetSignal(pool, () -> pool, 0, 10));
    assertThrows(
        IllegalArgumentException.class,
        () -> new PostgresCryptoForgetSignal(pool, () -> pool, 10, 0));
  }

  /** Waits until {@code condition} holds, checking it every 10 ms for up to 15 s. */
  private static void awaitUntil(BooleanSupplier condition, String failure)
      throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(10);
    }
    fail(failure);
  }

  // -------------------------------------------------------------------------
  // Test doubles
  // -------------------------------------------------------------------------

  /**
   * A LISTEN connection the test drives. Each wait for notifications takes the next delivery: a
   * token is returned as a notification, a {@link Throwable} is thrown; with none queued the wait
   * returns nothing after its timeout, as on a quiet channel.
   */
  private static final class FakeListenConnection implements InvocationHandler {
    final BlockingQueue<Object> deliveries = new LinkedBlockingQueue<>();
    final AtomicBoolean answersProbe = new AtomicBoolean(true);
    final AtomicInteger probes = new AtomicInteger();
    final AtomicBoolean aborted = new AtomicBoolean();
    final AtomicBoolean closed = new AtomicBoolean();
    volatile boolean abortFails;

    final Connection connection =
        (Connection)
            Proxy.newProxyInstance(
                FakeListenConnection.class.getClassLoader(),
                new Class<?>[] {Connection.class, PGConnection.class},
                this);

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
      return switch (method.getName()) {
        case "getAutoCommit" -> true;
        case "createStatement" -> statement();
        case "unwrap" -> proxy;
        case "getNotifications" -> nextNotifications(args == null ? 0 : (int) args[0]);
        case "isValid" -> {
          probes.incrementAndGet();
          yield answersProbe.get();
        }
        case "abort" -> {
          aborted.set(true);
          if (abortFails) {
            throw new SQLException("abort failed");
          }
          yield null;
        }
        case "close" -> {
          closed.set(true);
          yield null;
        }
        case "isClosed" -> closed.get();
        case "hashCode" -> System.identityHashCode(proxy);
        case "equals" -> proxy == args[0];
        case "toString" -> "FakeListenConnection";
        default -> throw new UnsupportedOperationException(method.getName());
      };
    }

    private PGNotification[] nextNotifications(int timeoutMs) throws Throwable {
      Object next;
      try {
        next = deliveries.poll(timeoutMs, TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new SQLException("interrupted", e);
      }
      if (next == null) {
        return new PGNotification[0];
      }
      if (next instanceof Throwable failure) {
        throw failure;
      }
      return new PGNotification[] {notification((String) next)};
    }

    private static Statement statement() {
      return (Statement)
          Proxy.newProxyInstance(
              FakeListenConnection.class.getClassLoader(),
              new Class<?>[] {Statement.class},
              (proxy, method, args) ->
                  switch (method.getName()) {
                    case "execute" -> false;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                  });
    }

    private static PGNotification notification(String token) {
      return new PGNotification() {
        @Override
        public String getName() {
          return PostgresCryptoForgetSignal.CHANNEL;
        }

        @Override
        public int getPID() {
          return 0;
        }

        @Override
        public String getParameter() {
          return token;
        }
      };
    }
  }

  /** Hands out the connections the test queued, one per borrow, and waits while none is queued. */
  private static final class FakeListenPool implements DataSource, AutoCloseable {
    private final BlockingQueue<FakeListenConnection> next = new LinkedBlockingQueue<>();
    final AtomicInteger borrows = new AtomicInteger();
    final AtomicInteger closes = new AtomicInteger();
    volatile boolean closeFails;

    FakeListenConnection handOutNext() {
      var connection = new FakeListenConnection();
      next.add(connection);
      return connection;
    }

    @Override
    public Connection getConnection() throws SQLException {
      try {
        Connection connection = next.take().connection;
        borrows.incrementAndGet();
        return connection;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new SQLException("interrupted while waiting for a connection", e);
      }
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
      return getConnection();
    }

    @Override
    public void close() {
      closes.incrementAndGet();
      if (closeFails) {
        throw new IllegalStateException("the pool cannot be closed");
      }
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
      throw new UnsupportedOperationException();
    }

    @Override
    public java.util.logging.Logger getParentLogger() {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
      throw new SQLException("not a wrapper");
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
      return false;
    }
  }
}
