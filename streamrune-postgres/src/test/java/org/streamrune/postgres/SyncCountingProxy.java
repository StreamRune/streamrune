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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-only TCP forwarder in front of PostgreSQL that reads the frontend messages it forwards: it
 * counts the {@code Sync}, {@code Parse} and {@code Describe} ones and keeps the texts of the
 * simple {@code Query} ones.
 *
 * <p>A client waits for the server at a {@code Sync}, and at a {@code Query} unless it has more to
 * send (the driver sends its {@code BEGIN} as one and goes on). A message is counted before it is
 * forwarded, so its answer cannot reach the client first. The connection must be neither encrypted
 * nor negotiate encryption: {@link #jdbcUrl} turns both off.
 */
final class SyncCountingProxy implements AutoCloseable {

  private final ServerSocket server;
  private final String targetHost;
  private final int targetPort;
  private final List<Socket> sockets = new CopyOnWriteArrayList<>();
  private final AtomicLong syncs = new AtomicLong();
  private final List<String> queries = new CopyOnWriteArrayList<>();
  private final AtomicLong parses = new AtomicLong();
  private final AtomicLong describes = new AtomicLong();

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

  private void acceptLoop() {
    while (true) {
      try {
        Socket client = server.accept();
        sockets.add(client);
        Socket upstream = new Socket(targetHost, targetPort);
        sockets.add(upstream);
        Thread.ofVirtual().start(() -> forwardMessages(client, upstream));
        Thread.ofVirtual().start(() -> forwardBytes(upstream, client));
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
          case 'Q' -> queries.add(new String(body, 0, body.length - 1, StandardCharsets.UTF_8));
          case 'P' -> parses.incrementAndGet();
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

  private static byte[] copyBody(DataInputStream in, DataOutputStream out) throws IOException {
    int length = in.readInt();
    byte[] body = new byte[length - Integer.BYTES];
    in.readFully(body);
    out.writeInt(length);
    out.write(body);
    return body;
  }

  private static void forwardBytes(Socket from, Socket to) {
    try (from;
        to) {
      InputStream in = from.getInputStream();
      OutputStream out = to.getOutputStream();
      in.transferTo(out);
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
