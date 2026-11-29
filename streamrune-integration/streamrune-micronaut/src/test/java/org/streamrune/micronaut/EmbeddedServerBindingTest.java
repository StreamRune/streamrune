package org.streamrune.micronaut;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.runtime.server.EmbeddedServer;
import jakarta.inject.Singleton;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.integration.tck.LoopbackBinding;
import org.streamrune.test.InMemoryEventStore;

/**
 * An embedded server of this module's tests listens on {@code localhost}, which the tests call, and
 * nowhere else: {@code src/test/resources/application.properties} sets {@code
 * micronaut.server.host}. On the wildcard address Micronaut binds a random port again when a
 * loopback listener already holds it, which does not keep a listener from taking the port later.
 */
class EmbeddedServerBindingTest {

  private static final String SPEC = "EmbeddedServerBindingTest";

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class ModuleBeans {
    @Singleton
    EventStore eventStore() {
      return new InMemoryEventStore(SimpleEventTypeRegistry.builder().build());
    }
  }

  private static EmbeddedServer start() {
    return ApplicationContext.run(
        EmbeddedServer.class,
        Map.of(
            "spec.name", SPEC,
            "micronaut.server.port", "-1",
            "micronaut.security.enabled", "false"));
  }

  @Test
  void noOtherListenerCanTakeTheServersPortOnLocalhost() throws Exception {
    try (EmbeddedServer server = start()) {
      LoopbackBinding.assertTheLoopbackPortIsHeld(server.getPort());
    }
  }

  @Test
  void theServerDoesNotListenOnTheHostsOtherAddresses() throws Exception {
    try (EmbeddedServer server = start()) {
      LoopbackBinding.assertTheHostAddressDoesNotServe(server.getPort());
    }
  }
}
