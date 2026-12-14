package org.streamrune.testsupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import java.net.BindException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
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
   * Another process cannot listen on the database's port at {@code 127.0.0.1}, where the tests
   * connect to it. Published on every address instead, macOS lets it, and the tests then talk to
   * that process.
   */
  @Test
  void theDatabasePortCannotBeTakenOnTheLoopbackAddress() throws Exception {
    InetAddress host = InetAddress.getByName(PG.getHost());
    assumeTrue(host.isLoopbackAddress(), "Docker runs on another machine: " + PG.getHost());
    int port = PG.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT);

    Ports.Binding[] bindings =
        PG.getContainerInfo()
            .getNetworkSettings()
            .getPorts()
            .getBindings()
            .get(ExposedPort.tcp(PostgreSQLContainer.POSTGRESQL_PORT));
    assertThat(bindings).extracting(Ports.Binding::getHostIp).containsOnly("127.0.0.1");

    try (var other = new ServerSocket()) {
      other.setReuseAddress(true);
      assertThatThrownBy(
              () -> other.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port)))
          .isInstanceOf(BindException.class);
    }
  }
}
