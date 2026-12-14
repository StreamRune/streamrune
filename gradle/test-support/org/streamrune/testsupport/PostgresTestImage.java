package org.streamrune.testsupport;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.net.InetAddress;
import java.net.UnknownHostException;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The one PostgreSQL image every Testcontainers-backed test in this repository starts.
 *
 * <p>StreamRune declares PostgreSQL 17 or newer and its CI proves it on both ends of that range:
 * the default build runs on {@value #DEFAULT} and the {@code postgres-17} CI job re-runs the
 * PostgreSQL-backed suites on {@code postgres:17-alpine}. A test therefore never names an image
 * itself — it asks this class, so a single switch moves the whole suite to another server version.
 *
 * <p>The switch is the {@value #PROPERTY} system property. Gradle sets it on the PostgreSQL-backed
 * modules' test tasks from the project property {@code -PpostgresImage}:
 *
 * <pre>{@code
 * ./gradlew postgresTest -PpostgresImage=postgres:17-alpine
 * }</pre>
 *
 * <p>A test takes its container from {@link #container()}, which also makes the connections to it
 * reliable on a busy machine (see there).
 *
 * <p>This file lives outside any module and is compiled into the test source set of each module
 * listed in the root build's {@code postgresBackedModules}; the root build's {@code
 * verifyPostgresTestImage} check fails the build when a test starts a PostgreSQL container without
 * going through it.
 */
public final class PostgresTestImage {

  /** System property naming the image to start. */
  public static final String PROPERTY = "streamrune.test.postgres.image";

  /** The image used when {@link #PROPERTY} is unset or blank: the newest supported server. */
  public static final String DEFAULT = "postgres:18-alpine";

  /** The image {@link #container()} starts. */
  public static final String NAME = resolve(System.getProperty(PROPERTY));

  private PostgresTestImage() {}

  /**
   * A PostgreSQL container of {@link #NAME} whose connections do not fail on a busy machine.
   *
   * <ul>
   *   <li>Its JDBC URL carries {@code sslmode=disable}. The server in the image offers no SSL, and
   *       under the driver's default {@code sslmode=prefer} every connection first asks for it and
   *       waits for the answer at most {@code sslResponseTimeout}, 5 seconds. A server that forks
   *       its backend late, as on a loaded machine, then fails the connection with a {@code
   *       SocketTimeoutException}. Without the request a connection waits for the server as long as
   *       its own timeouts allow.
   *   <li>When Docker runs on this machine, its port is published on {@code 127.0.0.1} alone.
   *       Docker publishes on every address by default, and on macOS a process that binds {@code
   *       127.0.0.1} to the same port is still allowed to; the connections to {@code localhost}
   *       then reach that process instead of the database, and fail while setting up SSL or the
   *       session. Published on {@code 127.0.0.1}, the port cannot be taken there by anyone else.
   * </ul>
   *
   * @return a container that is not started
   */
  public static PostgreSQLContainer container() {
    return new PostgreSQLContainer(NAME)
        .withUrlParam("sslmode", "disable")
        .withCreateContainerCmdModifier(
            command -> {
              if (dockerRunsHere()) {
                command
                    .getHostConfig()
                    .withPortBindings(
                        new PortBinding(
                            Ports.Binding.bindIp("127.0.0.1"),
                            ExposedPort.tcp(PostgreSQLContainer.POSTGRESQL_PORT)));
              }
            });
  }

  /** Whether the address the tests reach Docker's published ports on is this machine's loopback. */
  private static boolean dockerRunsHere() {
    try {
      return InetAddress.getByName(DockerClientFactory.instance().dockerHostIpAddress())
          .isLoopbackAddress();
    } catch (UnknownHostException e) {
      return false;
    }
  }

  /**
   * Resolves the image from a configured value.
   *
   * @param configured the {@link #PROPERTY} value, possibly {@code null} or blank
   * @return the trimmed configured image, or {@link #DEFAULT} when none is configured
   */
  static String resolve(String configured) {
    if (configured == null || configured.isBlank()) {
      return DEFAULT;
    }
    return configured.strip();
  }
}
