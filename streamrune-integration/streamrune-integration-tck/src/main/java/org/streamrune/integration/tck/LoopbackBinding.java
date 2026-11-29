package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.BindException;
import java.net.ConnectException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.Socket;
import java.net.SocketException;
import java.net.StandardSocketOptions;
import java.nio.channels.ServerSocketChannel;
import java.util.Optional;

/**
 * What the HTTP tests need of the servers they start: each listens on {@code localhost}, the
 * address the tests call, and on no other.
 *
 * <p>A server on the wildcard address is not enough. On macOS another process may listen on {@code
 * 127.0.0.1} at the same port, and the kernel can give a wildcard bind to port {@code 0} a port
 * such a listener already holds. A request to {@code localhost} then reaches that process, the more
 * specific listener, instead of the server under test.
 *
 * <p>{@link #assertTheHostAddressDoesNotServe} fails for a wildcard server on macOS and on Linux,
 * on a host that has an address besides loopback. {@link #assertTheLoopbackPortIsHeld} states the
 * property itself, but it fails for a wildcard server on macOS only, where a second listener can
 * take the server's loopback port; Linux refuses that bind either way.
 */
public final class LoopbackBinding {

  private static final int CONNECT_TIMEOUT_MILLIS = 2_000;

  private LoopbackBinding() {}

  /**
   * Fails unless no second listener can take {@code port} on {@code localhost}.
   *
   * @param port the port of a running server
   * @throws IOException if no socket can be opened
   */
  public static void assertTheLoopbackPortIsHeld(int port) throws IOException {
    try (ServerSocketChannel other = ServerSocketChannel.open()) {
      // What a server that allows its address to be reused asks for, as Netty's and the JDK's do.
      other.setOption(StandardSocketOptions.SO_REUSEADDR, true);
      InetSocketAddress address = new InetSocketAddress(InetAddress.getByName("localhost"), port);
      assertThrows(
          BindException.class,
          () -> other.bind(address),
          "a second listener took " + address + " from the server under test");
    }
  }

  /**
   * Fails unless this host refuses a connection to {@code port} on {@link #requireHostAddress its
   * other address}.
   *
   * @param port the port of a running server
   * @throws IOException if no socket can be opened
   */
  public static void assertTheHostAddressDoesNotServe(int port) throws IOException {
    InetAddress host = requireHostAddress();
    try (Socket socket = new Socket()) {
      InetSocketAddress address = new InetSocketAddress(host, port);
      // A refusal only: a connection that times out, because something drops it, shows nothing.
      assertThrows(
          ConnectException.class,
          () -> socket.connect(address, CONNECT_TIMEOUT_MILLIS),
          "the connection to " + address + " was not refused: is the server bound to localhost?");
    }
  }

  /**
   * An IPv4 address, not link-local, of an interface of this host that is up and neither loopback
   * nor point-to-point. A host without one skips the test, except in CI (the {@code CI} environment
   * variable is set), where the test fails: on Linux nothing else detects a wildcard server.
   */
  static InetAddress requireHostAddress() {
    Optional<InetAddress> host = hostAddress();
    String missing = "this host has no IPv4 address besides loopback to check a server against";
    if (host.isEmpty() && System.getenv("CI") != null) {
      fail(missing);
    }
    assumeTrue(host.isPresent(), missing);
    return host.orElseThrow();
  }

  private static Optional<InetAddress> hostAddress() {
    try {
      for (NetworkInterface network : NetworkInterface.networkInterfaces().toList()) {
        if (network.isUp() && !network.isLoopback() && !network.isPointToPoint()) {
          Optional<InetAddress> address =
              network
                  .inetAddresses()
                  .filter(a -> a instanceof Inet4Address && !a.isLinkLocalAddress())
                  .findFirst();
          if (address.isPresent()) {
            return address;
          }
        }
      }
      return Optional.empty();
    } catch (SocketException e) {
      throw new UncheckedIOException(e);
    }
  }
}
