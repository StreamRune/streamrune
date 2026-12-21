package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.api.security.NamePrincipal;
import io.agroal.api.security.SimplePassword;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.postgres.PostgresAppendSignal;
import org.streamrune.runtime.PushListenerAware.PushListenerState;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The append signal Quarkus builds over the datasource quarkus-agroal injects: Agroal exposes no
 * JDBC URL accessor, so the {@code LISTEN} connection is the one connection of an Agroal pool
 * opened from the datasource's connection configuration, named after the application, never one of
 * the application pool's, and closed with the signal.
 */
@Testcontainers
class QuarkusAppendSignalAgroalTest {

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  private static PGSimpleDataSource plain;

  @BeforeAll
  static void init() {
    plain = new PGSimpleDataSource();
    plain.setUrl(PG.getJdbcUrl());
    plain.setUser(PG.getUsername());
    plain.setPassword(PG.getPassword());
  }

  @Test
  void listensOnAPoolOfItsOwnOpenedFromTheAgroalConfiguration() throws Exception {
    String app = "shop-" + UUID.randomUUID().toString().substring(0, 8);
    try (AgroalDataSource pool = agroalPool(app)) {
      var signal = StreamRuneProducers.appendSignalBuilder(pool).build();
      try (signal) {
        signal.start();
        await(
            () -> signal.pushListenerState() == PushListenerState.LISTENING, "the signal listens");
        assertEquals(1, sessions(app + "-" + PostgresAppendSignal.LISTEN_APPLICATION_NAME));
        try (Connection only = pool.getConnection()) {
          assertTrue(only.isValid(2), "the application's only connection is still free");
        }

        long seen = signal.current();
        try (Connection conn = plain.getConnection();
            var stmt = conn.createStatement()) {
          stmt.execute("NOTIFY streamrune_events");
        }
        assertTrue(signal.awaitChange(seen, Duration.ofSeconds(10)), "a NOTIFY wakes the signal");
      }
      await(
          () -> sessions(app + "-" + PostgresAppendSignal.LISTEN_APPLICATION_NAME) == 0,
          "closing the signal closes its LISTEN pool");
    }
  }

  @Test
  void theSignalOpensItsAgroalPoolWhenItStartsNotWhenItIsBuilt() throws Exception {
    String app = "shop-" + UUID.randomUUID().toString().substring(0, 8);
    try (AgroalDataSource pool = agroalPool(app)) {
      var signal = StreamRuneProducers.appendSignalBuilder(pool).build();
      var producers = new StreamRuneProducers();
      producers.startWithTheRunners(signal);
      Thread.sleep(500);
      assertEquals(0, sessions(app + "-" + PostgresAppendSignal.LISTEN_APPLICATION_NAME));
      assertEquals(PushListenerState.STOPPED, signal.pushListenerState());

      producers.openBackendStoresAtStartup(null, unsatisfied());
      await(() -> signal.pushListenerState() == PushListenerState.LISTENING, "the signal listens");
      // A signal handed over after the start starts at once.
      var late = StreamRuneProducers.appendSignalBuilder(pool).build();
      producers.startWithTheRunners(late);
      await(() -> late.pushListenerState() == PushListenerState.LISTENING, "the late one listens");
      producers.openBackendStoresAtStartup(null, unsatisfied()); // once

      producers.closeAppendSignal(signal);
      producers.closeAppendSignal(late);
      assertEquals(PushListenerState.STOPPED, signal.pushListenerState());
      assertEquals(PushListenerState.STOPPED, late.pushListenerState());
      await(
          () -> sessions(app + "-" + PostgresAppendSignal.LISTEN_APPLICATION_NAME) == 0,
          "the disposer closes the LISTEN pools");
    }
  }

  @Test
  void theDisposerClosesTheSignalItProduced() {
    var signal = StreamRuneProducers.appendSignalBuilder(plain).build();
    signal.start();
    new StreamRuneProducers().closeAppendSignal(signal);
    assertEquals(PushListenerState.STOPPED, signal.pushListenerState());
    // Any other signal is not the producer's to close.
    new StreamRuneProducers().closeAppendSignal(org.streamrune.core.subscription.AppendSignal.NOOP);
  }

  @SuppressWarnings("unchecked")
  private static jakarta.enterprise.inject.Instance<org.streamrune.core.backend.BackendStores>
      unsatisfied() {
    var instance = org.mockito.Mockito.mock(jakarta.enterprise.inject.Instance.class);
    org.mockito.Mockito.when(instance.isResolvable()).thenReturn(false);
    return instance;
  }

  private static AgroalDataSource agroalPool(String applicationName) throws SQLException {
    var config =
        new AgroalDataSourceConfigurationSupplier()
            .connectionPoolConfiguration(
                pool ->
                    pool.maxSize(1)
                        .acquisitionTimeout(Duration.ofSeconds(2))
                        .connectionFactoryConfiguration(
                            factory ->
                                factory
                                    .jdbcUrl(PG.getJdbcUrl())
                                    .principal(new NamePrincipal(PG.getUsername()))
                                    .credential(new SimplePassword(PG.getPassword()))
                                    .jdbcProperty("ApplicationName", applicationName)));
    return AgroalDataSource.from(config.get());
  }

  private static int sessions(String applicationName) {
    try (Connection conn = plain.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = ?")) {
      ps.setString(1, applicationName);
      try (var rows = ps.executeQuery()) {
        rows.next();
        return rows.getInt(1);
      }
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void await(BooleanSupplier condition, String what) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        fail(what + " (waited 20s)");
      }
      Thread.sleep(20);
    }
  }
}
