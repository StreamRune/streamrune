package org.streamrune.crypto.postgres;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A replica whose database does not answer while it starts hears its peers' forgets once the
 * database answers, like one that lost its connection later.
 */
@Testcontainers
class CryptoForgetListenAfterOutageAtStartTest {

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  @Test
  void hearsForgetsAfterTheDatabaseWasAwayAtStart() throws Exception {
    try (var gate = new Gate(PG.getHost(), PG.getMappedPort(5432));
        var replicaPool = pool(gate.port());
        var peerPool = pool(PG.getMappedPort(5432));
        var replica = new PostgresCryptoForgetSignal(replicaPool);
        var peer = new PostgresCryptoForgetSignal(peerPool)) {
      gate.close(true);
      Set<String> heard = ConcurrentHashMap.newKeySet();
      replica.subscribe(heard::add, () -> {});

      gate.close(false);

      assertTrue(hears(peer, heard, "after-start"), "forget heard once the database answers");
    }
  }

  @Test
  void hearsForgetsAfterTheDatabaseWasAwayLater() throws Exception {
    try (var gate = new Gate(PG.getHost(), PG.getMappedPort(5432));
        var replicaPool = pool(gate.port());
        var peerPool = pool(PG.getMappedPort(5432));
        var replica = new PostgresCryptoForgetSignal(replicaPool);
        var peer = new PostgresCryptoForgetSignal(peerPool)) {
      Set<String> heard = ConcurrentHashMap.newKeySet();
      replica.subscribe(heard::add, () -> {});
      assertTrue(hears(peer, heard, "before-outage"), "forget heard before the outage");

      gate.close(true);
      Thread.sleep(1_000);
      gate.close(false);

      assertTrue(hears(peer, heard, "after-outage"), "forget heard after the outage");
    }
  }

  /** Publishes {@code token} once a second for up to 45 seconds, until it was heard. */
  private static boolean hears(PostgresCryptoForgetSignal peer, Set<String> heard, String token)
      throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(45).toNanos();
    while (System.nanoTime() < end) {
      peer.publish(token);
      Thread.sleep(1_000);
      if (heard.contains(token)) {
        return true;
      }
    }
    return false;
  }

  /** An application pool that starts without its database. */
  private static HikariDataSource pool(int port) {
    var config = new HikariConfig();
    config.setJdbcUrl(
        "jdbc:postgresql://" + PG.getHost() + ":" + port + "/" + PG.getDatabaseName());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(2);
    config.setInitializationFailTimeout(-1);
    return new HikariDataSource(config);
  }

  /** Forwards TCP connections to the database; while closed it hangs up on every one. */
  private static final class Gate implements AutoCloseable {
    private final ServerSocket server;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    Gate(String host, int port) throws IOException {
      server = new ServerSocket(0, 50, InetAddress.getByName("localhost"));
      Thread.ofVirtual()
          .start(
              () -> {
                while (!server.isClosed()) {
                  try {
                    Socket client = server.accept();
                    if (closed) {
                      client.close();
                      continue;
                    }
                    Socket database = new Socket(host, port);
                    sockets.add(client);
                    sockets.add(database);
                    pipe(client, database);
                    pipe(database, client);
                  } catch (IOException _) {
                    // the next connection attempt is accepted, or the server socket is closed
                  }
                }
              });
    }

    int port() {
      return server.getLocalPort();
    }

    void close(boolean hangUp) {
      closed = hangUp;
      if (hangUp) {
        hangUpAll();
      }
    }

    private void hangUpAll() {
      sockets.forEach(Gate::closeQuietly);
      sockets.clear();
    }

    private static void pipe(Socket from, Socket to) {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  from.getInputStream().transferTo(to.getOutputStream());
                } catch (IOException _) {
                  // either side hung up
                } finally {
                  closeQuietly(from);
                  closeQuietly(to);
                }
              });
    }

    private static void closeQuietly(Socket socket) {
      try {
        socket.close();
      } catch (IOException _) {
        // nothing is read from it again
      }
    }

    @Override
    public void close() throws IOException {
      hangUpAll();
      server.close();
    }
  }
}
