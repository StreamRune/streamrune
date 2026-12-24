package org.streamrune.micronaut;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.server.exceptions.ExceptionHandler;
import io.micronaut.runtime.server.EmbeddedServer;
import io.micronaut.serde.annotation.SerdeImport;
import jakarta.inject.Singleton;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.integration.tck.MalformedIdRequests;
import org.streamrune.integration.tck.MalformedIdRequests.TextRequest;
import org.streamrune.integration.tck.MalformedIdRequests.TypedRequest;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.test.InMemoryEventStore;

/** {@link MalformedIdRequests} against a Micronaut application. */
class MalformedIdHttpTest {

  private static final String SPEC = "MalformedIdHttpTest";

  @Controller
  @Requires(property = "spec.name", value = SPEC)
  @SerdeImport(TypedRequest.class)
  @SerdeImport(TextRequest.class)
  @SerdeImport(AggregateId.class)
  static class Routes {

    private final CommandBus commandBus;

    Routes(CommandBus commandBus) {
      this.commandBus = commandBus;
    }

    @Post(MalformedIdRequests.TYPED_PATH)
    String typed(@Body TypedRequest request) {
      return execute(request.id().value());
    }

    @Post(MalformedIdRequests.TEXT_PATH)
    String text(@Body TextRequest request) {
      return execute(request.id());
    }

    private String execute(String id) {
      commandBus.execute(new ContractBeans.ContractCommand(id));
      return "executed";
    }
  }

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class ApplicationBeans {

    @Singleton
    EventTypeRegistry eventTypes() {
      return new ContractBeans.ContractEventTypes().get();
    }

    @Singleton
    EventStore eventStore(EventTypeRegistry eventTypes) {
      return new InMemoryEventStore(eventTypes);
    }

    @Singleton
    DeciderRegistration<
            ContractBeans.ContractCommand,
            ContractBeans.ContractCommandState,
            ContractBeans.ContractCommandExecuted>
        command() {
      return new ContractBeans.ContractCommandRegistration().get();
    }

    @Singleton
    ExceptionHandler<IllegalArgumentException, HttpResponse<?>> badRequest() {
      return (HttpRequest request, IllegalArgumentException refused) -> HttpResponse.badRequest();
    }
  }

  @Test
  void anIdWithHalfASurrogatePairIsABadRequest() {
    try (EmbeddedServer server =
        ApplicationContext.run(
            EmbeddedServer.class,
            Map.of(
                "spec.name",
                SPEC,
                "micronaut.server.port",
                -1,
                "micronaut.security.enabled",
                false))) {
      MalformedIdRequests.assertAnswered(server.getPort());
    }
  }
}
