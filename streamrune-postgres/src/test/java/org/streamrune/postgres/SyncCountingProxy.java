package org.streamrune.postgres;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Test-only TCP forwarder in front of PostgreSQL that reads the frontend messages it forwards: it
 * counts the {@code Sync}, {@code Parse} and {@code Describe} ones and keeps the texts of the
 * simple {@code Query} ones.
 *
 * <p>A client waits for the server at a {@code Sync}, and at a {@code Query} unless it has more to
 * send (the driver sends its {@code BEGIN} as one and goes on). A message is counted before it is
 * forwarded, so its answer cannot reach the client first. {@link #holdAnswersUntilSync()} proves
 * that a client waits nowhere else. The connection must be neither encrypted nor negotiate
 * encryption: {@link #jdbcUrl} turns both off.
 */
final class SyncCountingProxy implements AutoCloseable {

  /** How long answers are held from a client that does not send its {@code Sync}. */
  private static final Duration GIVE_WAY = Duration.ofSeconds(5);

  private final ServerSocket server;
  private final String targetHost;
  private final int targetPort;
  private final List<Socket> sockets = new CopyOnWriteArrayList<>();
  private final AtomicLong syncs = new AtomicLong();
  private final List<String> queries = new CopyOnWriteArrayList<>();
  private final AtomicLong parses = new AtomicLong();
  private final AtomicLong describes = new AtomicLong();
  private final AtomicLong savepoints = new AtomicLong();
  private final AtomicLong heldUntilSyncs = new AtomicLong();
  private final AtomicLong gaveWay = new AtomicLong();

  SyncCountingProxy(String targetHost, int targetPort) throws IOException {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
    this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread.ofPlatform().daemon(true).name("sync-counting-proxy-accept").start(this::acceptLoop);
  }

  /** A JDBC URL that reaches the target database through this proxy. */
  String jdbcUrl(String database) {
    return "jdbc:postgresql://127.0.0.1:"
        + server.getLocalPort()
        + "/"
        + database
        + "?sslmode=disable&gssEncMode=disable";
  }

  /** {@code Sync} messages forwarded so far. */
  long syncs() {
    return syncs.get();
  }

  /** The texts of the simple {@code Query} messages forwarded so far. */
  List<String> queries() {
    return queries;
  }

  /** {@code Parse} messages forwarded so far. */
  long parses() {
    return parses.get();
  }

  /** {@code Describe} messages that describe a statement, not a portal, forwarded so far. */
  long statementDescribes() {
    return describes.get();
  }

  /** {@code SAVEPOINT} statements forwarded so far, as a {@code Parse} or a {@code Query}. */
  long savepoints() {
    return savepoints.get();
  }

  /**
   * From now on nothing the server sends reaches the client before the next {@code Sync} was
   * forwarded. A client that waits for an answer before it sends its {@code Sync} is let go after
   * {@link #GIVE_WAY} and counted by {@link #gaveWay()}.
   */
  void holdAnswersUntilSync() {
    heldUntilSyncs.set(syncs.get() + 1);
  }

  /** How often a client waited for the server before its {@code Sync} while answers were held. */
  long gaveWay() {
    return gaveWay.get();
  }

  private void awaitSync() {
    long deadline = System.nanoTime() + GIVE_WAY.toNanos();
    while (syncs.get() < heldUntilSyncs.get()) {
      if (System.nanoTime() > deadline) {
        gaveWay.incrementAndGet();
        heldUntilSyncs.set(0);
        return;
      }
      LockSupport.parkNanos(100_000);
    }
  }

  private void acceptLoop() {
    while (true) {
      try {
        Socket client = server.accept();
        sockets.add(client);
        Socket upstream = new Socket(targetHost, targetPort);
        sockets.add(upstream);
        Thread.ofVirtual().start(() -> forwardMessages(client, upstream));
        Thread.ofVirtual().start(() -> forwardAnswers(upstream, client));
      } catch (IOException _) {
        return;
      }
    }
  }

  private void forwardMessages(Socket client, Socket upstream) {
    try (client;
        upstream) {
      var in = new DataInputStream(new BufferedInputStream(client.getInputStream()));
      var out = new DataOutputStream(new BufferedOutputStream(upstream.getOutputStream()));
      // The startup message is the one message without a type byte.
      copyBody(in, out);
      out.flush();
      int type;
      while ((type = in.read()) >= 0) {
        out.writeByte(type);
        byte[] body = copyBody(in, out);
        switch (type) {
          case 'S' -> syncs.incrementAndGet();
          case 'Q' -> {
            queries.add(new String(body, 0, body.length - 1, StandardCharsets.UTF_8));
            countSavepoint(body);
          }
          case 'P' -> {
            parses.incrementAndGet();
            countSavepoint(body);
          }
          case 'D' -> {
            if (body[0] == 'S') {
              describes.incrementAndGet();
            }
          }
          default -> {
            // not counted
          }
        }
        if (in.available() == 0) {
          out.flush();
        }
      }
    } catch (IOException _) {
      // one side went away
    }
  }

  private void countSavepoint(byte[] body) {
    if (new String(body, StandardCharsets.UTF_8).contains("SAVEPOINT PGJDBC_AUTOSAVE")) {
      savepoints.incrementAndGet();
    }
  }

  private static byte[] copyBody(DataInputStream in, DataOutputStream out) throws IOException {
    int length = in.readInt();
    byte[] body = new byte[length - Integer.BYTES];
    in.readFully(body);
    out.writeInt(length);
    out.write(body);
    return body;
  }

  private void forwardAnswers(Socket from, Socket to) {
    try (from;
        to) {
      InputStream in = from.getInputStream();
      OutputStream out = to.getOutputStream();
      byte[] buffer = new byte[8192];
      int read;
      while ((read = in.read(buffer)) >= 0) {
        awaitSync();
        out.write(buffer, 0, read);
      }
    } catch (IOException _) {
      // one side went away
    }
  }

  @Override
  public void close() throws IOException {
    server.close();
    for (Socket socket : sockets) {
      socket.close();
    }
  }
}
