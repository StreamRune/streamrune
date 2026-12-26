package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.api.security.NamePrincipal;
import io.agroal.api.security.SimplePassword;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.ConnectionFailureClassifier;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class PostgresConnectionFailuresTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("connection_failures");

  private static PGSimpleDataSource dataSource() {
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl());
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    return ds;
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "57P01", "57P02", "57P03", "57P05", "53300", "53100", "58030", "28P01", "28000", "25006"
      })
  void thePostgresCodesAreConnectionFailures_andOnlyThroughThePostgresClassifier(String state) {
    SQLException failure = new SQLException("x", state);

    assertThat(PostgresConnectionFailures.CLASSIFIER.isConnectionFailure(failure)).isTrue();
    assertThat(ConnectionFailureClassifier.GENERIC.isConnectionFailure(failure)).isFalse();
  }

  /** One saga's own statement can cause each of these; the other sagas of the page go on. */
  @ParameterizedTest
  @ValueSource(strings = {"53200", "53400", "57014", "55P03", "40001", "40P01", "23505"})
  void whatOneStatementCausesIsNoConnectionFailure(String state) {
    assertThat(
            PostgresConnectionFailures.CLASSIFIER.isConnectionFailure(new SQLException("x", state)))
        .isFalse();
  }

  @Test
  void thePostgresSagaStoreContributesThem() {
    var store = new PostgresSagaStore(dataSource(), new ObjectMapper());

    assertThat(store.connectionFailureClassifier()).isSameAs(PostgresConnectionFailures.CLASSIFIER);
  }

  /** The pool of Quarkus, whose connections all wait for a database that does not answer. */
  @Test
  void theAcquisitionTimeoutOfAgroalIsAConnectionFailure() throws Exception {
    try (var pool =
            AgroalDataSource.from(
                new AgroalDataSourceConfigurationSupplier()
                    .connectionPoolConfiguration(
                        p ->
                            p.maxSize(1)
                                .acquisitionTimeout(Duration.ofSeconds(3))
                                .connectionFactoryConfiguration(
                                    f ->
                                        f.jdbcUrl(PG.getJdbcUrl())
                                            .principal(new NamePrincipal(PG.getUsername()))
                                            .credential(new SimplePassword(PG.getPassword())))));
        var _ = pool.getConnection()) {
      SQLException timeout = null;
      try (var _ = pool.getConnection()) {
        // not reached: the only connection is taken
      } catch (SQLException e) {
        timeout = e;
      }

      assertThat((Throwable) timeout).isNotNull();
      assertThat(timeout.getSQLState()).as("nothing but its text says what it is").isNull();
      assertThat(PostgresConnectionFailures.CLASSIFIER.isConnectionFailure(timeout)).isTrue();
      assertThat(ConnectionFailureClassifier.GENERIC.isConnectionFailure(timeout)).isTrue();
    }
  }

  @Test
  void aKilledBackendIsAConnectionFailure_aStatementTimeoutIsNot() throws Exception {
    var ds = dataSource();
    try (Connection victim = ds.getConnection();
        Connection killer = ds.getConnection()) {
      int pid;
      try (var st = victim.createStatement();
          var rs = st.executeQuery("SELECT pg_backend_pid()")) {
        rs.next();
        pid = rs.getInt(1);
      }
      try (var st = killer.createStatement()) {
        st.execute("SELECT pg_terminate_backend(" + pid + ")");
      }
      SQLException killed = null;
      try (Statement st = victim.createStatement()) {
        st.execute("SELECT 1");
      } catch (SQLException e) {
        killed = e;
      }
      assertThat((Throwable) killed).isNotNull();
      assertThat(PostgresConnectionFailures.CLASSIFIER.isConnectionFailure(killed)).isTrue();
    }

    try (Connection c = ds.getConnection();
        Statement st = c.createStatement()) {
      st.execute("SET statement_timeout = 1");
      SQLException timeout = null;
      try {
        st.execute("SELECT pg_sleep(1)");
      } catch (SQLException e) {
        timeout = e;
      }
      assertThat((Throwable) timeout).isNotNull();
      assertThat(PostgresConnectionFailures.CLASSIFIER.isConnectionFailure(timeout)).isFalse();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"08000", "08003", "08006", "08P01", "25P04", "57P01", "57P02", "57P03"})
  void aLostSessionLeavesTheOutcomeUnknown(String state) {
    assertThat(PostgresConnectionFailures.outcomeUnknown(new SQLException("x", state))).isTrue();
  }

  @Test
  void aFailureWithoutSqlStateLeavesTheOutcomeUnknown() {
    assertThat(PostgresConnectionFailures.outcomeUnknown(new SQLException("x"))).isTrue();
  }

  /** The driver's own out of memory comes after it read on to the end of the text. */
  @Test
  void anOutOfMemoryTheServerDidNotReportLeavesTheOutcomeUnknown() {
    assertThat(
            PostgresConnectionFailures.outcomeUnknown(
                new org.postgresql.util.PSQLException(
                    "Ran out of memory retrieving query results.",
                    org.postgresql.util.PSQLState.OUT_OF_MEMORY)))
        .isTrue();
    assertThat(PostgresConnectionFailures.outcomeUnknown(new SQLException("x", "53200"))).isTrue();
  }

  @Test
  void theServersOutOfMemoryProvesThatNothingWasCommitted() {
    var server =
        new org.postgresql.util.PSQLException(
            new org.postgresql.util.ServerErrorMessage("SERROR\0C53200\0Mout of memory\0"));
    assertThat(server.getSQLState()).isEqualTo("53200");
    assertThat(PostgresConnectionFailures.outcomeUnknown(server)).isFalse();
  }

  /** A loss anywhere in the chains of the failure counts, as the batch's other rules read them. */
  @Test
  void aWrappedLossLeavesTheOutcomeUnknown() {
    SQLException wrapped = new SQLException("x", "XX000", new SQLException("lost", "08006"));
    SQLException next = new SQLException("x", "XX000");
    next.setNextException(new SQLException("ended", "57P01"));

    assertThat(PostgresConnectionFailures.outcomeUnknown(wrapped)).isTrue();
    assertThat(PostgresConnectionFailures.outcomeUnknown(next)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"23505", "40001", "40P01", "57014", "53300", "SR409", "SR414"})
  void anErrorOfALiveSessionProvesThatNothingWasCommitted(String state) {
    assertThat(PostgresConnectionFailures.outcomeUnknown(new SQLException("x", state))).isFalse();
  }
}
