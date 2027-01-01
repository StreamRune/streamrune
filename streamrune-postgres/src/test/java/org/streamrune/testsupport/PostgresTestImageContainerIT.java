package org.streamrune.testsupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import java.net.InetAddress;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** The connections to a {@link PostgresTestImage#container()} on a busy machine. */
@Testcontainers
class PostgresTestImageContainerIT {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("test_image_container");

  @Test
  void aConnectionDoesNotAskForSsl() throws Exception {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());

    assertThat(dataSource.getSslMode()).isEqualTo("disable");
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        ResultSet ssl =
            statement.executeQuery("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")) {
      assertThat(ssl.next()).isTrue();
      assertThat(ssl.getBoolean(1)).isFalse();
    }
  }

  /**
   * On a Mac the port is published on every address, which Docker Desktop forwards without using up
   * the ports of its virtual machine, and its number lies below the ones handed out automatically,
   * so no process gets it on the loopback address by chance. Elsewhere the port is published on the
   * loopback address the tests connect to.
   */
  @Test
  void thePortIsPublishedWhereItsConnectionsAreReliable() throws Exception {
    InetAddress host = InetAddress.getByName(PG.getHost());
    assumeTrue(host.isLoopbackAddress(), "Docker runs on another machine: " + PG.getHost());
    assumeTrue(
        !"false".equalsIgnoreCase(System.getenv(PostgresTestImage.BIND_LOOPBACK_ENV)),
        "the choice of the port is switched off");

    Ports.Binding[] bindings =
        PG.getContainerInfo()
            .getNetworkSettings()
            .getPorts()
            .getBindings()
            .get(ExposedPort.tcp(PostgreSQLContainer.POSTGRESQL_PORT));
    if (System.getProperty("os.name").startsWith("Mac")) {
      assertThat(bindings).extracting(Ports.Binding::getHostIp).contains("0.0.0.0");
      assertThat(PG.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT))
          .isGreaterThanOrEqualTo(PostgresTestImage.FIRST_PORT)
          .isLessThan(PostgresTestImage.END_PORT);
    } else {
      assertThat(bindings).extracting(Ports.Binding::getHostIp).containsOnly(host.getHostAddress());
    }
  }
}
