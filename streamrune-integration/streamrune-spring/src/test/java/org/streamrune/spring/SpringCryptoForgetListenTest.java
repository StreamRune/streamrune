package org.streamrune.spring;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.postgres.PostgresCryptoBackend;
import org.streamrune.crypto.postgres.PostgresCryptoEngine;
import org.streamrune.crypto.postgres.PostgresCryptoForgetSignal;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The crypto engine Spring wires hears a forget of another replica although the database refused
 * its first LISTEN connection: it stops serving the erased subject's cached plaintext long before
 * the cache's write TTL of five minutes.
 */
@Testcontainers
class SpringCryptoForgetListenTest {

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  @BeforeAll
  static void schema() throws Exception {
    try (var in =
            SpringCryptoForgetListenTest.class.getResourceAsStream(
                "/db/crypto-migration/V001__crypto_baseline.sql");
        var pool = pool(PG.getHost(), PG.getMappedPort(5432));
        var conn = pool.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(new String(in.readAllBytes(), UTF_8));
    }
  }

  @Test
  void hearsForgetsAlthoughTheDatabaseRefusedTheFirstConnection() throws Exception {
    var subject = SubjectId.of("alice");
    byte[] plaintext = "alice@example.com".getBytes(UTF_8);
    try (var database = new RefusingAtFirst(PG.getHost(), PG.getMappedPort(5432));
        var application = pool("localhost", database.port());
        var engine =
            (CachedCryptoEngine)
                new PostgresCryptoEngineConfiguration()
                    .postgresCryptoEngine(
                        application,
                        CryptoTestProps.builder().build(),
                        null,
                        new PostgresCryptoBackend());
        var peerPool = pool(PG.getHost(), PG.getMappedPort(5432));
        var peer = new PostgresCryptoForgetSignal(peerPool)) {
      await("a refused connection", () -> database.refused > 0);
      database.refusing = false;
      byte[] value = engine.encrypt(subject, plaintext);
      assertArrayEquals(plaintext, engine.decrypt(subject, value), "cached from here on");

      var peerEngine =
          CachedCryptoEngine.builder()
              .delegate(PostgresCryptoEngine.builder().dataSource(peerPool).build())
              .forgetSignal(peer)
              .build();
      peerEngine.deleteKey(subject);

      await("the forget of the peer", () -> isErased(engine, subject, value));
    }
  }

  private static boolean isErased(CryptoEngine engine, SubjectId subject, byte[] value) {
    try {
      engine.decrypt(subject, value);
      return false;
    } catch (KeyNotFoundException _) {
      return true;
    }
  }

  private static void await(String what, BooleanSupplier reached) throws InterruptedException {
    long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (!reached.getAsBoolean()) {
      assertTrue(System.nanoTime() < end, () -> "not within 30 s: " + what);
      Thread.sleep(50);
    }
  }

  /** An application pool that connects on demand only, so it starts without its database. */
  private static HikariDataSource pool(String host, int port) {
    var config = new HikariConfig();
    config.setJdbcUrl("jdbc:postgresql://" + host + ":" + port + "/" + PG.getDatabaseName());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(2);
    config.setMinimumIdle(0);
    config.setInitializationFailTimeout(-1);
    return new HikariDataSource(config);
  }

  /** Forwards TCP connections to the database, and hangs up on each one while refusing. */
  private static final class RefusingAtFirst implements AutoCloseable {
    private final ServerSocket server;
    private volatile boolean refusing = true;
    private volatile int refused;

    RefusingAtFirst(String host, int port) throws IOException {
      server = new ServerSocket(0, 50, InetAddress.getByName("localhost"));
      Thread.ofVirtual().start(() -> serve(host, port));
    }

    private void serve(String host, int port) {
      while (!server.isClosed()) {
        try {
          Socket client = server.accept();
          if (refusing) {
            client.close();
            refused++;
          } else {
            Socket database = new Socket(host, port);
            Thread.ofVirtual().start(() -> copy(client, database));
            Thread.ofVirtual().start(() -> copy(database, client));
          }
        } catch (IOException _) {
          // the server socket is closed, or the next connection attempt is accepted
        }
      }
    }

    private static void copy(Socket from, Socket to) {
      try (from;
          to) {
        from.getInputStream().transferTo(to.getOutputStream());
      } catch (IOException _) {
        // one side hung up; both are closed
      }
    }

    int port() {
      return server.getLocalPort();
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }
}
