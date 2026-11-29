package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import org.junit.jupiter.api.Test;

/** {@link LoopbackBinding}, against a server socket bound each way. */
class LoopbackBindingTest {

  @Test
  void aServerOnTheLoopbackAddressPassesBothChecks() throws IOException {
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("localhost"))) {
      assertDoesNotThrow(() -> LoopbackBinding.assertTheLoopbackPortIsHeld(server.getLocalPort()));
      LoopbackBinding.requireHostAddress();
      assertDoesNotThrow(
          () -> LoopbackBinding.assertTheHostAddressDoesNotServe(server.getLocalPort()));
    }
  }

  @Test
  void aServerOnTheWildcardAddressIsReachableOnTheHostAddress() throws IOException {
    // Outside assertThrows, which would take the failure for a host without an address as the
    // one it expects.
    LoopbackBinding.requireHostAddress();
    try (ServerSocket server = new ServerSocket()) {
      server.bind(new InetSocketAddress(0));

      assertThrows(
          AssertionError.class,
          () -> LoopbackBinding.assertTheHostAddressDoesNotServe(server.getLocalPort()));
    }
  }

  @Test
  void aPortNothingHoldsFailsTheCheckThatItIsHeld() throws IOException {
    int free;
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("localhost"))) {
      free = server.getLocalPort();
    }
    assertThrows(AssertionError.class, () -> LoopbackBinding.assertTheLoopbackPortIsHeld(free));
  }
}
