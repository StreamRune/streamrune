package org.streamrune.testsupport;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.UnknownHostException;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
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

  /**
   * Environment variable that, set to {@code false}, keeps Docker's default publication of the port
   * on every address: for a Docker endpoint on a loopback address whose daemon runs elsewhere, as
   * behind a tunnel. A test task the build cache restores does not see a change of it; run such a
   * task with {@code --rerun}.
   */
  public static final String BIND_LOOPBACK_ENV = "STREAMRUNE_TEST_POSTGRES_BIND_LOOPBACK";

  /** The image {@link #container()} starts. */
  public static final String NAME = resolve(System.getProperty(PROPERTY));

  /** The first port {@link #container()} publishes a database on when it picks the port. */
  static final int FIRST_PORT = 20_000;

  /**
   * The end, exclusive, of the ports {@link #container()} picks from: the ports Linux (32768),
   * macOS (49152) and Docker Desktop (55000) hand out by themselves all start here or above.
   */
  static final int END_PORT = 32_768;

  /**
   * Starts of a container on a Mac before its test fails: the picked port can be taken in between.
   */
  private static final int MAC_STARTUP_ATTEMPTS = 3;

  private static final boolean IS_MAC = System.getProperty("os.name").startsWith("Mac");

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
   *   <li>When Docker is reached on a loopback address of a Mac, the port is published on every
   *       address, under a number this class picks below the range macOS and Docker hand out by
   *       themselves. Docker Desktop forwards a port published on {@code 127.0.0.1} by opening one
   *       connection inside its virtual machine for each connection of a test. A closed one keeps
   *       its local port for a minute, the machine has about 10,500 of them for one database
   *       address, and the containers of successive test classes get the same address. A suite that
   *       connects often runs out, and Docker then accepts a connection and closes it: the driver
   *       reports an {@code EOFException}. A port published on every address is forwarded without
   *       those connections. Its number is picked here because macOS lets a process bind {@code
   *       127.0.0.1} to a port that is published on every address, and connections to {@code
   *       localhost} then reach that process instead of the database. A number from the range
   *       handed out automatically can belong to such a process already or be given to one later.
   *   <li>When Docker is reached on a loopback address elsewhere, the port is published on that
   *       address alone ({@code 127.0.0.1} for {@code localhost}).
   *   <li>With {@value #BIND_LOOPBACK_ENV} set to {@code false}, or a Docker on another machine,
   *       Docker's default publication stays as it is.
   * </ul>
   *
   * @return a container that is not started
   */
  public static PostgreSQLContainer container() {
    return new PostgreSQLContainer(NAME)
        .withUrlParam("sslmode", "disable")
        .withStartupAttempts(IS_MAC ? MAC_STARTUP_ATTEMPTS : 1)
        .withCreateContainerCmdModifier(
            command ->
                loopbackAddress()
                    .ifPresent(
                        address ->
                            command
                                .getHostConfig()
                                .withPortBindings(
                                    new PortBinding(
                                        IS_MAC
                                            ? Ports.Binding.bindPort(freePort(address))
                                            : Ports.Binding.bindIp(address.getHostAddress()),
                                        ExposedPort.tcp(PostgreSQLContainer.POSTGRESQL_PORT)))));
  }

  /**
   * A port of [{@value #FIRST_PORT}, {@value #END_PORT}) nothing listens on. Another process can
   * take it before Docker does; the container then starts again with another one.
   */
  private static int freePort(InetAddress loopback) {
    for (int attempt = 0; attempt < 100; attempt++) {
      int port = ThreadLocalRandom.current().nextInt(FIRST_PORT, END_PORT);
      if (canBind(new InetSocketAddress(port)) && canBind(new InetSocketAddress(loopback, port))) {
        return port;
      }
    }
    throw new IllegalStateException(
        "No free port found between " + FIRST_PORT + " and " + (END_PORT - 1));
  }

  private static boolean canBind(InetSocketAddress address) {
    try (var socket = new ServerSocket()) {
      socket.setReuseAddress(false);
      socket.bind(address);
      return true;
    } catch (IOException _) {
      return false;
    }
  }

  /**
   * The address the tests reach Docker's published ports on, when it is a loopback address and
   * {@value #BIND_LOOPBACK_ENV} is not {@code false}.
   */
  private static Optional<InetAddress> loopbackAddress() {
    if ("false".equalsIgnoreCase(System.getenv(BIND_LOOPBACK_ENV))) {
      return Optional.empty();
    }
    try {
      InetAddress host =
          InetAddress.getByName(DockerClientFactory.instance().dockerHostIpAddress());
      return host.isLoopbackAddress() ? Optional.of(host) : Optional.empty();
    } catch (UnknownHostException _) {
      return Optional.empty();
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
