package org.streamrune.quarkus;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Providers;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import org.jboss.resteasy.reactive.server.ServerExceptionMapper;
import org.jboss.resteasy.reactive.server.spi.AsyncExceptionMapperContext;
import org.jboss.resteasy.reactive.server.spi.ResteasyReactiveAsyncExceptionMapper;
import org.jboss.resteasy.reactive.server.spi.ResteasyReactiveContainerRequestContext;
import org.jboss.resteasy.reactive.server.spi.ResteasyReactiveExceptionMapper;
import org.jboss.resteasy.reactive.server.spi.ServerRequestContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.DomainException;
import org.streamrune.core.Internal;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.integration.AuthorizationExceptionMapping;

/**
 * Answers an {@link AuthorizationException} the application does not handle with the fixed answer
 * of {@link AuthorizationExceptionMapping}, in the place of Quarkus' own {@code 500}.
 *
 * <p><b>The last resort.</b> Quarkus REST takes the mapper of the exact exception type before the
 * mapper of a supertype, and this one is the exact type's. So it asks for the application's mapper
 * of {@link DomainException} or of a supertype of that first and hands the exception over to it.
 * The application's own mapper of {@link AuthorizationException} replaces this one: of two mappers
 * of one type the lower priority number stands, and this one has the highest number there is. A
 * mapper local to the resource class is found before either.
 *
 * <p>Switched off, and with no mapper to hand over to, it throws the exception again, which ends
 * the request as an exception without a mapper does.
 *
 * <p><b>A {@link ServerExceptionMapper} method, not a {@code @Provider}.</b> Only Quarkus REST
 * reads the annotation: its build generates the mapper around the method and makes this class a
 * bean. An application without Quarkus REST never loads the class. RESTEasy Classic loads every
 * {@code @Provider} class it finds, and would fail to start on the types of Quarkus REST this one
 * names.
 *
 * @hidden
 */
@Internal
public class AuthorizationExceptionMapper {

  private static final Logger logger = LoggerFactory.getLogger(AuthorizationExceptionMapper.class);

  private final BooleanSupplier enabled;
  private final Providers providers;

  /**
   * Creates the mapper. Quarkus REST creates it while the application initializes statically,
   * before the runtime configuration exists, so the property is read when a denial arrives.
   *
   * @param properties the bound StreamRune Quarkus properties
   * @param providers the JAX-RS providers of the application
   */
  @Inject
  public AuthorizationExceptionMapper(
      Instance<StreamRuneQuarkusProperties> properties, Providers providers) {
    this(
        () ->
            AuthorizationExceptionMapping.enabled(
                properties.get().web().authorizationExceptionMapping().enabled()),
        providers);
  }

  AuthorizationExceptionMapper(BooleanSupplier enabled, Providers providers) {
    this.enabled = enabled;
    this.providers = providers;
  }

  /**
   * Answers the denial, or has the application's mapper of a supertype answer it.
   *
   * @param denial the unhandled denial
   * @param request the request that ended with it
   * @return the response
   */
  @ServerExceptionMapper(priority = Integer.MAX_VALUE)
  public Uni<Response> answer(AuthorizationException denial, ContainerRequestContext request) {
    ExceptionMapper<DomainException> application =
        providers.getExceptionMapper(DomainException.class);
    if (application != null) {
      return handOver(application, denial, request);
    }
    if (!enabled.getAsBoolean()) {
      throw denial;
    }
    if (logger.isDebugEnabled()) {
      logger.debug(
          "Answering an unhandled denial with {}: {}",
          AuthorizationExceptionMapping.STATUS,
          LogSanitizer.sanitizeFreeText(denial.getMessage()));
    }
    return Uni.createFrom()
        .item(
            Response.status(AuthorizationExceptionMapping.STATUS)
                .type(AuthorizationExceptionMapping.CONTENT_TYPE)
                .entity(AuthorizationExceptionMapping.BODY)
                .build());
  }

  /**
   * Calls the application's mapper as Quarkus REST calls it, at once and on this thread, so that an
   * exception it throws leaves this method too. The first two kinds are what a {@link
   * ServerExceptionMapper} method compiles to, and their plain {@code toResponse} throws.
   */
  private static Uni<Response> handOver(
      ExceptionMapper<DomainException> application,
      AuthorizationException denial,
      ContainerRequestContext request) {
    if (application instanceof ResteasyReactiveAsyncExceptionMapper<DomainException> async) {
      PendingAnswer answer = new PendingAnswer(serverContext(request));
      async.asyncResponse(denial, answer);
      return answer.afterTheCall();
    }
    Response response =
        application instanceof ResteasyReactiveExceptionMapper<DomainException> reactive
            ? reactive.toResponse(denial, serverContext(request))
            : application.toResponse(denial);
    return Uni.createFrom().item(orNoContent(response));
  }

  private static ServerRequestContext serverContext(ContainerRequestContext request) {
    return ((ResteasyReactiveContainerRequestContext) request).getServerRequestContext();
  }

  /** A mapper that answers {@code null} answers {@code 204}, as it does called by Quarkus REST. */
  private static Response orNoContent(Response response) {
    return response == null ? Response.noContent().build() : response;
  }

  /** The answer of an asynchronous mapper: complete when it resumes, or returns unsuspended. */
  private static final class PendingAnswer implements AsyncExceptionMapperContext {

    private final ServerRequestContext serverContext;
    private final CompletableFuture<Response> answered = new CompletableFuture<>();
    private volatile Response response;
    private volatile boolean suspended;

    PendingAnswer(ServerRequestContext serverContext) {
      this.serverContext = serverContext;
    }

    @Override
    public ServerRequestContext serverRequestContext() {
      return serverContext;
    }

    @Override
    public void suspend() {
      suspended = true;
    }

    @Override
    public void resume() {
      answered.complete(orNoContent(response));
    }

    @Override
    public void setResponse(Response response) {
      this.response = response;
    }

    Uni<Response> afterTheCall() {
      if (!suspended) {
        resume();
      }
      return Uni.createFrom().completionStage(answered);
    }
  }
}
