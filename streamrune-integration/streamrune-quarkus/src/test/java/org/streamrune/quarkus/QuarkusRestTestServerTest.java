package org.streamrune.quarkus;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import org.junit.jupiter.api.Test;
import org.streamrune.integration.tck.LoopbackBinding;

/**
 * {@link QuarkusRestTestServer} listens where the tests of this module call it, and nowhere else.
 */
class QuarkusRestTestServerTest {

  @Path("/ping")
  public static final class PingResource {
    @GET
    public String ping() {
      return "pong";
    }
  }

  @Test
  void noOtherListenerCanTakeTheServersPortOnLocalhost() throws Exception {
    try (var server = QuarkusRestTestServer.start(new PingResource())) {
      LoopbackBinding.assertTheLoopbackPortIsHeld(server.port());
    }
  }

  @Test
  void theServerDoesNotListenOnTheHostsOtherAddresses() throws Exception {
    try (var server = QuarkusRestTestServer.start(new PingResource())) {
      LoopbackBinding.assertTheHostAddressDoesNotServe(server.port());
    }
  }
}
