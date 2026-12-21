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
      assertThat(signal.borrowsApplicationConnection()).isFalse();
    }
  }

  @Test
  void readsTheSettingsOfADriverDataSourceBehindAWrapper() throws SQLException {
    DataSource wrapper = mock(DataSource.class);
    when(wrapper.isWrapperFor(PGSimpleDataSource.class)).thenReturn(true);
    when(wrapper.unwrap(PGSimpleDataSource.class)).thenReturn(unreachable());
    try (var signal = PostgresAppendSignal.builder().dataSource(wrapper).build()) {
      assertThat(signal.borrowsApplicationConnection()).isFalse();
    }
  }

  @Test
  void borrowsAConnectionOfADataSourceWhoseSettingsCannotBeRead() throws SQLException {
    DataSource opaque = mock(DataSource.class);
    when(opaque.isWrapperFor(HikariDataSource.class)).thenThrow(new SQLException("no"));
    try (var signal = PostgresAppendSignal.builder().dataSource(opaque).build()) {
      assertThat(signal.borrowsApplicationConnection()).isTrue();
    }
  }

  @Test
  void closesAHandedListenPoolWithItself() throws Exception {
    DataSource pool =
        mock(
            DataSource.class,
            org.mockito.Mockito.withSettings().extraInterfaces(AutoCloseable.class));
    var signal = PostgresAppendSignal.builder().listenDataSource(pool).build();
    assertThat(signal.borrowsApplicationConnection()).isFalse();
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
}
