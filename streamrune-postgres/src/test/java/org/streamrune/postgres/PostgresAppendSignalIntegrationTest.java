package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.runtime.PushListenerAware.PushListenerState;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@link PostgresAppendSignal} on a live database: a {@code NOTIFY} wakes a waiter in milliseconds,
 * the {@code LISTEN} session is the one connection of a pool of its own and names itself in {@code
 * pg_stat_activity}, and a terminated {@code LISTEN} session is replaced, after which the waiters
 * are woken once and notifications reach them again.
 */
@Testcontainers
class PostgresAppendSignalIntegrationTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_append_signal_test");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void init() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
  }

  private static void notifyEvents() throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("NOTIFY streamrune_events");
    }
  }

  /** The {@code LISTEN} sessions the signals of this test hold, by their application name. */
  private static int listenSessions() throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rows =
            stmt.executeQuery(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = '"
                    + PostgresAppendSignal.LISTEN_APPLICATION_NAME
                    + "'")) {
      rows.next();
      return rows.getInt(1);
    }
  }

  private static void terminateListenSessions() throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '"
              + PostgresAppendSignal.LISTEN_APPLICATION_NAME
              + "'");
    }
  }

  private static void await(BooleanSupplier condition, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError(what + " (waited 30s)");
      }
      Thread.sleep(10);
    }
  }

  @Test
  void aNotifyWakesTheWaiterInMilliseconds() throws Exception {
    try (var signal = PostgresAppendSignal.builder().dataSource(dataSource).build()) {
      signal.start();
      await(() -> signal.pushListenerState() == PushListenerState.LISTENING, "listening");
      assertThat(listenSessions()).isEqualTo(1);
      long seen = signal.current();
      long sent = System.nanoTime();
      notifyEvents();
      assertThat(signal.awaitChange(seen, Duration.ofSeconds(10))).isTrue();
      long tookMs = (System.nanoTime() - sent) / 1_000_000;
      assertThat(tookMs).isLessThan(2_000);
    }
    await(
        () -> {
          try {
            return listenSessions() == 0;
          } catch (SQLException e) {
            return false;
          }
        },
        "close() ends the LISTEN session");
  }

  @Test
  void aTerminatedListenSessionIsReplacedAndWakesTheWaiters() throws Exception {
    var metrics = new RecordingStreamRuneMetrics();
    try (var signal =
        PostgresAppendSignal.builder()
            .dataSource(dataSource)
            .metrics(metrics)
            .listenerTuning(b -> b.backoff(50, 200))
            .build()) {
      signal.start();
      await(() -> signal.pushListenerState() == PushListenerState.LISTENING, "listening");

      long beforeLoss = signal.current();
      terminateListenSessions();
      // The LISTEN that takes effect on the new connection changes the signal by itself: what was
      // sent while none was registered is made up by one read of every waiter.
      assertThat(signal.awaitChange(beforeLoss, Duration.ofSeconds(30))).isTrue();
      await(() -> signal.pushListenerState() == PushListenerState.LISTENING, "listening again");
      assertThat(metrics.count(MetricNames.SUBSCRIPTIONS_LISTENER_RECONNECTS)).isPositive();
      assertThat(listenSessions()).isEqualTo(1);

      long afterReconnect = signal.current();
      notifyEvents();
      assertThat(signal.awaitChange(afterReconnect, Duration.ofSeconds(10))).isTrue();
    }
  }

  @Test
  void listensThroughAHikariPoolConfiguredOverADataSourceInstance() throws Exception {
    var config = new com.zaxxer.hikari.HikariConfig();
    config.setDataSource(dataSource);
    config.setMaximumPoolSize(1);
    try (var application = new com.zaxxer.hikari.HikariDataSource(config);
        var signal = PostgresAppendSignal.builder().dataSource(application).build()) {
      signal.start();
      await(() -> signal.pushListenerState() == PushListenerState.LISTENING, "listening");
      try (Connection only = application.getConnection()) {
        assertThat(only.isValid(2)).as("the application's only connection is still free").isTrue();
      }
      long seen = signal.current();
      notifyEvents();
      assertThat(signal.awaitChange(seen, Duration.ofSeconds(10))).isTrue();
    }
  }
}
