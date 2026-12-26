package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.runtime.PushListenerAware.PushListenerState;

/**
 * {@link PostgresAppendSignal} without a database: the fan-out of one wake-up to every waiter, its
 * lifecycle, and where its {@code LISTEN} connection comes from. The live listen loop is covered by
 * {@link PostgresAppendSignalIntegrationTest}.
 */
class PostgresAppendSignalTest {

  /** A data source whose settings name a server nothing listens on: the listener never connects. */
  private static PGSimpleDataSource unreachable() {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl("jdbc:postgresql://127.0.0.1:1/none");
    dataSource.setUser("nobody");
    return dataSource;
  }

  @Test
  void oneNotificationWakesEveryWaiter() throws Exception {
    try (var signal = PostgresAppendSignal.builder().dataSource(unreachable()).build()) {
      long seen = signal.current();
      List<CompletableFuture<Boolean>> waiters = new ArrayList<>();
      for (int i = 0; i < 8; i++) {
        waiters.add(
            CompletableFuture.supplyAsync(
                () -> {
                  try {
                    return signal.awaitChange(seen, Duration.ofSeconds(30));
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                  }
                },
                java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()));
      }
      Thread.sleep(100);
      signal.notified();
      for (var waiter : waiters) {
        assertThat(waiter.get(5, TimeUnit.SECONDS)).isTrue();
      }
      assertThat(signal.current()).isNotEqualTo(seen);
    }
  }

  @Test
  void aWaitWithoutNotificationEndsWithItsTimeout() throws Exception {
    try (var signal = PostgresAppendSignal.builder().dataSource(unreachable()).build()) {
      long started = System.nanoTime();
      assertThat(signal.awaitChange(signal.current(), Duration.ofMillis(50))).isFalse();
      assertThat(System.nanoTime() - started).isGreaterThanOrEqualTo(40_000_000L);
    }
  }

  @Test
  void aChangeBeforeTheWaitEndsItAtOnce() throws Exception {
    try (var signal = PostgresAppendSignal.builder().dataSource(unreachable()).build()) {
      long seen = signal.current();
      signal.notified();
      assertThat(signal.awaitChange(seen, Duration.ofHours(1))).isTrue();
    }
  }

  @Test
  void isStoppedUntilStartedAndAfterClose() {
    var signal = PostgresAppendSignal.builder().dataSource(unreachable()).build();
    assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
    signal.start();
    // Connecting to a port nothing listens on, within the reconnect grace.
    assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.CONNECTING);
    signal.close();
    assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
    assertThat(signal.listener().isRunning()).isFalse();
    signal.close(); // idempotent
  }

  @Test
  void aListenerWithoutAConnectionPastItsGraceIsReconnecting() throws Exception {
    try (var signal =
        PostgresAppendSignal.builder()
            .dataSource(unreachable())
            .listenerTuning(b -> b.reconnectGrace(0).backoff(10, 20))
            .build()) {
      signal.start();
      Thread.sleep(20);
      assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.RECONNECTING);
    }
  }

  @Test
  void startsOnceAndNeverAfterClose() {
    var signal = PostgresAppendSignal.builder().dataSource(unreachable()).build();
    signal.start();
    assertThatThrownBy(signal::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("already started");
    signal.close();
    assertThatThrownBy(signal::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("closed");
    var neverStarted = PostgresAppendSignal.builder().dataSource(unreachable()).build();
    neverStarted.close();
    assertThatThrownBy(neverStarted::start).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void needsADataSource() {
    assertThatThrownBy(() -> PostgresAppendSignal.builder().build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("dataSource");
    assertThatThrownBy(() -> PostgresAppendSignal.builder().metrics(null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void opensAPoolOfOneConnectionOfItsOwnFromReadableSettings() {
    try (var signal = PostgresAppendSignal.builder().dataSource(unreachable()).build()) {
      signal.start();
      assertThat(signal.borrowsApplicationConnection()).isFalse();
    }
    var listenPool =
        PostgresNotificationSubscription.createListenPool(
            unreachable(),
            PostgresAppendSignal.LISTEN_APPLICATION_NAME,
            PostgresAppendSignal.LISTEN_POOL_NAME);
    try (listenPool) {
      assertThat(listenPool.getMaximumPoolSize()).isEqualTo(1);
      assertThat(listenPool.getPoolName()).isEqualTo("streamrune-events-listen");
      assertThat(listenPool.getDataSourceProperties().getProperty("ApplicationName"))
          .isEqualTo("streamrune-events-listen");
    }
  }

  @Test
  void theApplicationNameFollowsThePoolsOwn() {
    var settings = new HikariDataSource();
    settings.setJdbcUrl("jdbc:postgresql://127.0.0.1:1/none");
    settings.addDataSourceProperty("ApplicationName", "shop");
    var listenPool =
        PostgresNotificationSubscription.createListenPool(
            settings,
            PostgresAppendSignal.LISTEN_APPLICATION_NAME,
            PostgresAppendSignal.LISTEN_POOL_NAME);
    try (listenPool) {
      assertThat(listenPool.getDataSourceProperties().getProperty("ApplicationName"))
          .isEqualTo("shop-streamrune-events-listen");
    }
  }

  @Test
  void readsTheSettingsOfAHikariPoolBehindAWrapper() throws SQLException {
    var hikari = new HikariDataSource();
    hikari.setJdbcUrl("jdbc:postgresql://127.0.0.1:1/none");
    DataSource wrapper = mock(DataSource.class);
    when(wrapper.isWrapperFor(HikariDataSource.class)).thenReturn(true);
    when(wrapper.unwrap(HikariDataSource.class)).thenReturn(hikari);
    try (var signal = PostgresAppendSignal.builder().dataSource(wrapper).build()) {
      signal.start();
      assertThat(signal.borrowsApplicationConnection()).isFalse();
    }
  }

  @Test
  void readsTheSettingsOfADriverDataSourceBehindAWrapper() throws SQLException {
    DataSource wrapper = mock(DataSource.class);
    when(wrapper.isWrapperFor(PGSimpleDataSource.class)).thenReturn(true);
    when(wrapper.unwrap(PGSimpleDataSource.class)).thenReturn(unreachable());
    try (var signal = PostgresAppendSignal.builder().dataSource(wrapper).build()) {
      signal.start();
      assertThat(signal.borrowsApplicationConnection()).isFalse();
    }
  }

  @Test
  void borrowsAConnectionOfADataSourceWhoseSettingsCannotBeRead() throws SQLException {
    DataSource opaque = mock(DataSource.class);
    when(opaque.isWrapperFor(HikariDataSource.class)).thenThrow(new SQLException("no"));
    try (var signal = PostgresAppendSignal.builder().dataSource(opaque).build()) {
      signal.start();
      assertThat(signal.borrowsApplicationConnection()).isTrue();
      // Lent as it is, never wrapped in a pool or closed by the listener.
      assertThat(signal.listener().isRunning()).isTrue();
    }
    verify(opaque, org.mockito.Mockito.never()).unwrap(HikariDataSource.class);
  }

  @Test
  void closesAHandedListenPoolWithItself() throws Exception {
    DataSource pool =
        mock(
            DataSource.class,
            org.mockito.Mockito.withSettings().extraInterfaces(AutoCloseable.class));
    var signal = PostgresAppendSignal.builder().listenDataSource(pool).build();
    signal.close();
    verify((AutoCloseable) pool).close();
  }

  @Test
  void aHandedListenDataSourceIsListenedOnAsItIsAndClosed() throws SQLException {
    ListenDataSource listen =
        PostgresNotificationSubscription.createListenDataSource(unreachable());
    var signal = PostgresAppendSignal.builder().listenDataSource(listen).build();
    signal.close();
    assertThat(listen.unwrap(HikariDataSource.class).isClosed()).isTrue();
  }

  @Test
  void theListenSessionNamesItselfInTheUrlOfADataSourceThatWritesItsSettingsThere() {
    var settings = unreachable();
    settings.setApplicationName("shop");
    var listenPool =
        PostgresNotificationSubscription.createListenPool(
            settings,
            PostgresAppendSignal.LISTEN_APPLICATION_NAME,
            PostgresAppendSignal.LISTEN_POOL_NAME);
    try (listenPool) {
      assertThat(
              PostgresNotificationSubscription.urlParameter(
                  listenPool.getJdbcUrl(), "ApplicationName"))
          .isEqualTo("shop-streamrune-events-listen");
    }
  }

  @Test
  void readsAndWritesAQueryParameterOfAUrl() {
    assertThat(PostgresNotificationSubscription.urlParameter("jdbc:postgresql://h/db", "a"))
        .isNull();
    assertThat(PostgresNotificationSubscription.urlParameter("jdbc:postgresql://h/db?b=1&=x", "a"))
        .isNull();
    assertThat(PostgresNotificationSubscription.urlParameter("jdbc:postgresql://h/db?a=x+y", "a"))
        .isEqualTo("x y");
    assertThat(
            PostgresNotificationSubscription.withUrlParameter("jdbc:postgresql://h/db", "a", "v"))
        .isEqualTo("jdbc:postgresql://h/db?a=v");
    assertThat(
            PostgresNotificationSubscription.withUrlParameter(
                "jdbc:postgresql://h/db?a=old&&b=1", "a", "n w"))
        .isEqualTo("jdbc:postgresql://h/db?b=1&a=n+w");
  }

  /** Accepts and counts TCP connections on a local port, closing each at once. */
  private static final class CountingPort implements AutoCloseable {
    private final java.net.ServerSocket socket;
    private final java.util.concurrent.atomic.AtomicInteger accepted =
        new java.util.concurrent.atomic.AtomicInteger();
    private final Thread acceptor;

    CountingPort() throws java.io.IOException {
      socket = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
      acceptor =
          Thread.ofVirtual()
              .start(
                  () -> {
                    while (!socket.isClosed()) {
                      try (var ignored = socket.accept()) {
                        accepted.incrementAndGet();
                      } catch (java.io.IOException closed) {
                        return;
                      }
                    }
                  });
    }

    PGSimpleDataSource dataSource() {
      var dataSource = new PGSimpleDataSource();
      dataSource.setUrl("jdbc:postgresql://127.0.0.1:" + socket.getLocalPort() + "/none");
      dataSource.setUser("nobody");
      return dataSource;
    }

    int accepted() {
      return accepted.get();
    }

    @Override
    public void close() throws java.io.IOException {
      socket.close();
      acceptor.interrupt();
    }
  }

  /** HikariCP does not join the threads it stops, so the count settles a moment after a close. */
  private static void awaitNoListenThreads() throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (listenThreads() > 0 && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertThat(listenThreads()).isZero();
  }

  private static long listenThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(Thread::isAlive)
        .map(Thread::getName)
        .filter(
            name ->
                name.startsWith(PostgresAppendSignal.LISTEN_POOL_NAME)
                    || name.equals("streamrune-pg-listener"))
        .count();
  }

  @Test
  void buildOpensNoConnectionAndNoThreadUntilStart() throws Exception {
    awaitNoListenThreads();
    try (var port = new CountingPort()) {
      var signal = PostgresAppendSignal.builder().dataSource(port.dataSource()).build();
      Thread.sleep(600);
      assertThat(port.accepted()).isZero();
      assertThat(listenThreads()).isZero();
      assertThat(signal.listener()).isNull();

      signal.start();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (port.accepted() == 0 && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertThat(port.accepted()).isPositive();
      signal.close();
      awaitNoListenThreads();
    }
  }

  @Test
  void aSignalThatIsNeverStartedLeavesNothingToClose() throws Exception {
    awaitNoListenThreads();
    try (var port = new CountingPort()) {
      var opened = new java.util.concurrent.atomic.AtomicInteger();
      var supplied =
          PostgresAppendSignal.builder()
              .listenDataSource(
                  () -> {
                    opened.incrementAndGet();
                    return port.dataSource();
                  })
              .build();
      PostgresAppendSignal.builder().dataSource(port.dataSource()).build();
      Thread.sleep(300);
      supplied.close();
      assertThat(opened).hasValue(0);
      assertThat(port.accepted()).isZero();
      assertThat(listenThreads()).isZero();
    }
  }

  @Test
  void aSuppliedListenPoolIsOpenedByStartAndClosedWithTheSignal() throws Exception {
    DataSource pool =
        mock(
            DataSource.class,
            org.mockito.Mockito.withSettings().extraInterfaces(AutoCloseable.class));
    var opened = new java.util.concurrent.atomic.AtomicInteger();
    var signal =
        PostgresAppendSignal.builder()
            .listenDataSource(
                () -> {
                  opened.incrementAndGet();
                  return pool;
                })
            .listenerTuning(b -> b.backoff(10, 20))
            .build();
    assertThat(opened).hasValue(0);
    signal.start();
    assertThat(opened).hasValue(1);
    signal.close();
    verify((AutoCloseable) pool, org.mockito.Mockito.atLeastOnce()).close();
    assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
  }

  @Test
  void aListenPoolThatCannotBeOpenedLeavesTheSignalStoppedWithoutFailingTheStart() {
    try (var signal =
        PostgresAppendSignal.builder()
            .listenDataSource(
                () -> {
                  throw new IllegalStateException("Agroal refuses");
                })
            .build()) {
      signal.start();
      assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
      assertThat(signal.listener()).isNull();
    }
    var noDriver = new HikariDataSource();
    noDriver.setJdbcUrl("jdbc:nosuchdriver://127.0.0.1:1/none");
    try (var signal = PostgresAppendSignal.builder().dataSource(noDriver).build()) {
      signal.start();
      assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
      assertThat(signal.borrowsApplicationConnection()).isFalse();
    }
    try (var signal = PostgresAppendSignal.builder().listenDataSource(() -> null).build()) {
      signal.start();
      assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
    }
  }

  @Test
  void opensItsPoolOverTheDataSourceOfAHikariPoolConfiguredWithOne() throws Exception {
    var underlying = unreachable();
    var hikari = new HikariDataSource();
    hikari.setDataSource(underlying);
    hikari.setUsername("nobody");
    try (var listenPool =
        PostgresNotificationSubscription.createListenPool(
            hikari,
            PostgresAppendSignal.LISTEN_APPLICATION_NAME,
            PostgresAppendSignal.LISTEN_POOL_NAME)) {
      assertThat(listenPool.getDataSource().unwrap(PGSimpleDataSource.class)).isSameAs(underlying);
      assertThat(listenPool.getMaximumPoolSize()).isEqualTo(1);
      assertThat(listenPool.getMinimumIdle()).isZero();
      assertThat(listenPool.getUsername()).isEqualTo("nobody");
    }
    try (var signal = PostgresAppendSignal.builder().dataSource(hikari).build()) {
      signal.start();
      assertThat(signal.borrowsApplicationConnection()).isFalse();
      assertThat(signal.pushListenerState()).isNotEqualTo(PushListenerState.STOPPED);
    }
  }

  @Test
  void aListenPoolOverTheApplicationsInstanceLeavesItsSettingsAlone() throws Exception {
    var underlying = unreachable();
    underlying.setLoginTimeout(30);
    String url = underlying.getUrl();
    var hikari = new HikariDataSource();
    hikari.setDataSource(underlying);
    try (var listenPool = PostgresNotificationSubscription.createListenPool(hikari)) {
      assertThat(listenPool.getDataSource().getLoginTimeout()).isEqualTo(5);
      assertThat(underlying.getLoginTimeout()).isEqualTo(30);
      assertThat(underlying.getUrl()).isEqualTo(url);
    }
    try (var listen = PostgresNotificationSubscription.createListenDataSource(hikari)) {
      assertThat(underlying.getUrl()).isEqualTo(url);
    }
    assertThat(underlying.getUrl()).isEqualTo(url);
  }

  @Test
  void aConnectionThatIsNotTheDriversOwnIsUsedAsItIs() throws SQLException {
    DataSource pool = mock(DataSource.class);
    var handle = mock(java.sql.Connection.class);
    when(pool.getConnection()).thenReturn(handle);
    var view = BorrowedDataSource.underAListenPool(pool, "listen");
    view.setLoginTimeout(5);
    view.setLogWriter(null);
    verify(pool, org.mockito.Mockito.never())
        .setLoginTimeout(org.mockito.ArgumentMatchers.anyInt());
    verify(pool, org.mockito.Mockito.never()).setLogWriter(org.mockito.ArgumentMatchers.any());
    assertThat(view.getConnection()).isSameAs(handle);
    assertThat(view.getConnection()).isSameAs(handle);
    org.mockito.Mockito.verifyNoInteractions(handle);
  }

  @Test
  void theApplicationNameKeepsItsEndWithinWhatPostgresKeeps() {
    String suffix = PostgresAppendSignal.LISTEN_APPLICATION_NAME;
    assertThat(PostgresNotificationSubscription.listenApplicationName(null, suffix))
        .isEqualTo(suffix);
    assertThat(
            PostgresNotificationSubscription.listenApplicationName(
                "PostgreSQL JDBC Driver", suffix))
        .isEqualTo(suffix);
    assertThat(PostgresNotificationSubscription.listenApplicationName("a".repeat(80), suffix))
        .hasSize(63)
        .endsWith("a-" + suffix);
    // PostgreSQL stores each of the two bytes of this letter as a four-character escape.
    assertThat(PostgresNotificationSubscription.listenApplicationName("č".repeat(80), suffix))
        .isEqualTo("č".repeat(4) + "-" + suffix);
  }

  @Test
  void aUrlOfAnotherDriverIsLeftAsItIs() {
    var settings = new HikariDataSource();
    settings.setJdbcUrl("jdbc:tc:postgresql:17:///db");
    settings.setDriverClassName("org.postgresql.Driver");
    // HikariCP asks the driver whether it accepts the URL, so read what the pool is given.
    assertThatThrownBy(
            () ->
                PostgresNotificationSubscription.createListenPool(
                    settings,
                    PostgresAppendSignal.LISTEN_APPLICATION_NAME,
                    PostgresAppendSignal.LISTEN_POOL_NAME))
        .hasStackTraceContaining("jdbc:tc:postgresql:17:///db")
        .satisfies(
            refused ->
                assertThat(String.valueOf(refused.getMessage())).doesNotContain("ApplicationName"));
  }

  @Test
  void aJndiNameWithoutADataSourceLeavesTheSignalStopped() {
    var hikari = new HikariDataSource();
    hikari.setDataSourceJNDI("java:comp/env/jdbc/none");
    try (var signal = PostgresAppendSignal.builder().dataSource(hikari).build()) {
      signal.start();
      assertThat(signal.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
      assertThat(signal.borrowsApplicationConnection()).isFalse();
    }
  }

  @Test
  void aHikariPoolWhoseSettingsCannotBeReadIsBorrowedFromThroughAView() {
    // Neither URL, class name, DataSource nor JNDI name: HikariCP refuses to open a pool from it.
    var hikari = new HikariDataSource();
    try (var signal =
        PostgresAppendSignal.builder()
            .dataSource(hikari)
            .listenerTuning(b -> b.backoff(10, 20))
            .build()) {
      signal.start();
      assertThat(signal.borrowsApplicationConnection()).isTrue();
      assertThat(signal.listener().isRunning()).isTrue();
    }
    assertThat(hikari.isClosed()).isFalse();
  }

  @Test
  void asksTheLoopsItWakesForItsMinimumWakeInterval() {
    try (var signal = PostgresAppendSignal.builder().dataSource(unreachable()).build()) {
      assertThat(signal.minWakeInterval())
          .isEqualTo(PostgresAppendSignal.DEFAULT_MIN_WAKE_INTERVAL)
          .isEqualTo(Duration.ofMillis(250));
    }
    try (var signal =
        PostgresAppendSignal.builder()
            .dataSource(unreachable())
            .minWakeInterval(Duration.ofSeconds(1))
            .build()) {
      assertThat(signal.minWakeInterval()).isEqualTo(Duration.ofSeconds(1));
      // A notification wakes the waiters at once: the loop applies the interval, not the signal.
      long before = signal.current();
      signal.notified();
      signal.notified();
      assertThat(signal.current()).isNotEqualTo(before);
    }
    try (var signal =
        PostgresAppendSignal.builder()
            .dataSource(unreachable())
            .minWakeInterval(Duration.ofMillis(-5))
            .build()) {
      assertThat(signal.minWakeInterval()).isEqualTo(Duration.ofMillis(10));
    }
    assertThatThrownBy(() -> PostgresAppendSignal.builder().minWakeInterval(null))
        .isInstanceOf(NullPointerException.class);
  }
}
