package org.streamrune.quarkus.it;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Priorities;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.jboss.resteasy.reactive.server.ServerExceptionMapper;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.CommandAuthorizationPolicy;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.runtime.DeciderRegistration;

/**
 * The beans of {@link AuthorizationExceptionMappingTest}: a command the authorization policy
 * refuses, the resource that dispatches it, and the exception mappers an application may declare.
 * Each is part of an application whose build-time configuration names it.
 */
final class DeniedCommandApplication {

  /** The build-time key that adds the refused command and its resource. */
  static final String ENABLED = "denial-test.enabled";

  /** The build-time key that names the application's exception mapper. */
  static final String MAPPER = "denial-test.mapper";

  private DeniedCommandApplication() {}

  /** Registers the command and the policy that refuses it. */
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

    @Produces
    @Singleton
    CommandAuthorizationPolicy policy() {
      return new ContractBeans.DenyingPolicy();
    }
  }

  /** Dispatches the refused command. */
  @Path("/denied")
  @IfBuildProperty(name = ENABLED, stringValue = "true")
  public static class DeniedResource {

    @Inject CommandBus commandBus;

    @GET
    public String denied() {
      commandBus.execute(new ContractBeans.ContractCommand("order-1"));
      return "executed";
    }

    /** Fails with the denial inside a {@code CompletionException}. */
    @GET
    @Path("/later")
    public CompletionStage<String> deniedLater() {
      return CompletableFuture.supplyAsync(this::denied);
    }

    /** Throws the {@code CompletionException} itself. */
    @GET
    @Path("/joined")
    public String joined() {
      return CompletableFuture.supplyAsync(this::denied).join();
    }

    /** An exception no mapper of the application or of the integration is for. */
    @GET
    @Path("/unmapped")
    public String unmapped() {
      throw new DomainException("unmapped");
    }
  }

  /** The application's mapper of every exception, as a JAX-RS provider. */
  @Provider
  @IfBuildProperty(name = MAPPER, stringValue = "throwable")
  public static class CatchAllMapper implements ExceptionMapper<Throwable> {
    @Override
    public Response toResponse(Throwable failure) {
      return Response.status(418).entity("provider").build();
    }
  }

  /**
   * The application's mapper of the denial itself, as a JAX-RS provider with a priority number
   * above the default one.
   */
  @Provider
  @Priority(Priorities.USER + 100)
  @IfBuildProperty(name = MAPPER, stringValue = "exact")
  public static class DenialMapper implements ExceptionMapper<AuthorizationException> {
    @Override
    public Response toResponse(AuthorizationException denial) {
      return Response.status(418).entity("exact").build();
    }
  }

  /** The application's mapper of runtime exceptions, as a Quarkus REST mapper method. */
  @ApplicationScoped
  @IfBuildProperty(name = MAPPER, stringValue = "method")
  public static class MapperMethod {
    @ServerExceptionMapper
    public Uni<Response> failed(RuntimeException failure) {
      return Uni.createFrom().item(Response.status(418).entity("method").build());
    }
  }
}
