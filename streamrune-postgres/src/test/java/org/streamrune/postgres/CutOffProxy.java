package org.streamrune.postgres;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Test-only TCP forwarder in front of PostgreSQL that cuts a client off in the middle of what it
 * sends, at a frontend message the test chooses.
 *
 * <p>From the cut on nothing is forwarded in either direction and both sockets stay open. The
 * server has read the messages before the cut, without a {@code Sync} after them, and waits for the
 * rest; the client waits for an answer. What the server sends after the cut is read and the
 * SQLSTATE of its first error is {@link #errorAfterTheCut()}. The connection must be neither
 * encrypted nor negotiate encryption: {@link #jdbcUrl} turns both off.
 */
final class CutOffProxy implements AutoCloseable {

  /** Where the client is cut off, decided message by message. */
  @FunctionalInterface
  interface Cut {

    /**
     * How many bytes of the body of the message the server still gets.
     *
     * @param type the type of the message
     * @param body its body
     * @return all of them ({@code body.length}) to go on; fewer to stop there, after the type and
     *     the length of the whole message; {@link #BEFORE} to stop before the message
     */
    int at(char type, byte[] body);
  }

  /** Nothing of the message is forwarded. */
  static final int BEFORE = -1;

  private final ServerSocket server;
  private final String targetHost;
  private final int targetPort;
  private final Cut cut;
  private final List<Socket> sockets = new CopyOnWriteArrayList<>();
  private final CompletableFuture<Void> cutOff = new CompletableFuture<>();
  private final CompletableFuture<String> errorAfterTheCut = new CompletableFuture<>();

  CutOffProxy(String targetHost, int targetPort, Cut cut) throws IOException {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
    this.cut = cut;
    this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread.ofPlatform().daemon(true).name("cut-off-proxy-accept").start(this::acceptLoop);
  }

  /** Stops before the {@code Parse} message of the text {@code statement}. */
  static Cut beforeParseOf(String statement) {
    return (type, body) -> isParseOf(type, body, statement) ? BEFORE : body.length;
  }

  /** Stops before the first {@code Parse} message of a text that starts with {@code prefix}. */
  static Cut beforeParseOfTextStartingWith(String prefix) {
    return (type, body) ->
        type == 'P' && parsedText(body).startsWith(prefix) ? BEFORE : body.length;
  }

  /** Stops in the middle of the {@code Parse} message of the text {@code statement}. */
  static Cut insideParseOf(String statement) {
    return (type, body) -> isParseOf(type, body, statement) ? body.length / 2 : body.length;
  }

  /** Stops {@code bytes} bytes into the first {@code Bind} message longer than that. */
  static Cut insideBindAfter(int bytes) {
    return (type, body) -> type == 'B' && body.length > bytes ? bytes : body.length;
  }

  private static boolean isParseOf(char type, byte[] body, String statement) {
    return type == 'P' && parsedText(body).equals(statement);
  }

  /** The text of a {@code Parse} message: it follows the statement's name, each ended by a zero. */
  private static String parsedText(byte[] body) {
    return new String(body, StandardCharsets.UTF_8).split("\0", 3)[1].strip();
  }

  /** A JDBC URL that reaches the target database through this proxy. */
  String jdbcUrl(String database) {
    return "jdbc:postgresql://127.0.0.1:"
        + server.getLocalPort()
        + "/"
        + database
        + "?sslmode=disable&gssEncMode=disable";
  }

  /**
   * Completes once a client was cut off. The server may not have run what was forwarded before the
   * cut: a test that depends on what the session holds then has to wait for that itself.
   */
  CompletableFuture<Void> cutOff() {
    return cutOff;
  }

  /** The SQLSTATE of the first error the server sent after the cut. */
  CompletableFuture<String> errorAfterTheCut() {
    return errorAfterTheCut;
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
    try {
      var in = new DataInputStream(new BufferedInputStream(client.getInputStream()));
      var out = new DataOutputStream(upstream.getOutputStream());
      // The startup message is the one message without a type byte.
      byte[] startup = body(in);
      out.writeInt(startup.length + Integer.BYTES);
      out.write(startup);
      int type;
      while ((type = in.read()) >= 0) {
        byte[] body = body(in);
        int forwarded = cut.at((char) type, body);
        if (forwarded != BEFORE) {
          out.writeByte(type);
          out.writeInt(body.length + Integer.BYTES);
          out.write(body, 0, forwarded);
        }
        if (forwarded != body.length) {
          cutOff.complete(null);
          return;
        }
      }
    } catch (IOException _) {
      // one side went away
    }
  }

  private static byte[] body(DataInputStream in) throws IOException {
    byte[] body = new byte[in.readInt() - Integer.BYTES];
    in.readFully(body);
    return body;
  }

  private void forwardAnswers(Socket from, Socket to) {
    try {
      var in = new DataInputStream(new BufferedInputStream(from.getInputStream()));
      var out = new DataOutputStream(to.getOutputStream());
      int type;
      while ((type = in.read()) >= 0) {
        byte[] body = body(in);
        if (!cutOff.isDone()) {
          out.writeByte(type);
          out.writeInt(body.length + Integer.BYTES);
          out.write(body);
        } else if (type == 'E') {
          errorAfterTheCut.complete(sqlState(body));
        }
      }
    } catch (IOException _) {
      // one side went away
    }
  }

  /** The field {@code C} of an error message: fields of a type byte and a text. */
  private static String sqlState(byte[] error) {
    for (String field : new String(error, StandardCharsets.UTF_8).split("\0")) {
      if (field.startsWith("C")) {
        return field.substring(1);
      }
    }
    return "none";
  }

  @Override
  public void close() throws IOException {
    server.close();
    for (Socket socket : sockets) {
      socket.close();
    }
  }
}
