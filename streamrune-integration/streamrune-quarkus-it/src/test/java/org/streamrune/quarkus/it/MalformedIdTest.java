package org.streamrune.quarkus.it;

import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import java.net.URI;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.integration.tck.MalformedIdRequests;
import org.streamrune.integration.tck.MalformedIdRequests.TextRequest;
import org.streamrune.integration.tck.MalformedIdRequests.TypedRequest;
import org.streamrune.runtime.DeciderRegistration;

/** {@link MalformedIdRequests} against a Quarkus application. */
@QuarkusTest
@TestProfile(MalformedIdTest.Application.class)
@QuarkusTestResource(PostgresResource.class)
class MalformedIdTest {

  private static final String ENABLED = "malformed-id-test.enabled";

  /** The application under test. */
  public static class Application implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(ENABLED, "true");
    }
  }

  /** Registers the command the routes execute. */
  @ApplicationScoped
  @IfBuildProperty(name = ENABLED, stringValue = "true")
  public static class Beans {

    @Produces
    @Singleton
    DeciderRegistration<
            ContractBeans.ContractCommand,
            ContractBeans.ContractCommandState,
            ContractBeans.ContractCommandExecuted>
        command() {
      return new ContractBeans.ContractCommandRegistration().get();
    }

    @Produces
    @Singleton
    EventTypeRegistry eventTypes() {
      return new ContractBeans.ContractEventTypes().get();
    }
  }

  /** The two routes of {@link MalformedIdRequests}. */
  @Path("/")
  @IfBuildProperty(name = ENABLED, stringValue = "true")
  public static class Routes {

    @Inject CommandBus commandBus;

    @POST
    @Path(MalformedIdRequests.TYPED_PATH)
    public String typed(TypedRequest request) {
      return execute(request.id().value());
    }

    @POST
    @Path(MalformedIdRequests.TEXT_PATH)
    public String text(TextRequest request) {
      return execute(request.id());
    }

    private String execute(String id) {
      commandBus.execute(new ContractBeans.ContractCommand(id));
      return "executed";
    }
  }

  /** The application's answer to an argument the framework refuses. */
  @Provider
  @IfBuildProperty(name = ENABLED, stringValue = "true")
  public static class BadRequestMapper implements ExceptionMapper<IllegalArgumentException> {
    @Override
    public Response toResponse(IllegalArgumentException refused) {
      return Response.status(Response.Status.BAD_REQUEST).build();
    }
  }

  @TestHTTPResource("/")
  URI server;

  @Test
  void anIdWithHalfASurrogatePairIsABadRequest() {
    MalformedIdRequests.assertAnswered(server.getPort());
  }
}
