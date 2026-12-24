package org.streamrune.quarkus.classic;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import org.streamrune.core.CommandAuthorizationPolicy;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.quarkus.StreamRuneRequestContextHolder;
import org.streamrune.runtime.DeciderRegistration;

/** The resource of the application: it answers a request, and dispatches a refused command. */
@Path("/")
public class CommandResource {

  @Inject CommandBus commandBus;

  @Inject StreamRuneRequestContextHolder holder;

  @GET
  @Path("/hello")
  public String hello() {
    return "hello";
  }

  /** The user the integration's request filter resolved for the request. */
  @GET
  @Path("/caller")
  public String caller() {
    return holder.context().userId().value();
  }

  @GET
  @Path("/denied")
  public String denied() {
    commandBus.execute(new ContractBeans.ContractCommand("order-1"));
    return "executed";
  }

  /** The command and the policy that refuses it. */
  @ApplicationScoped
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
}
