package org.streamrune.quarkus;

import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.ws.rs.Priorities;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import jakarta.ws.rs.ext.Providers;
import java.util.function.BooleanSupplier;
import org.jboss.resteasy.reactive.server.core.ResteasyReactiveRequestContext;
import org.jboss.resteasy.reactive.server.spi.AsyncExceptionMapperContext;
import org.jboss.resteasy.reactive.server.spi.ResteasyReactiveAsyncExceptionMapper;
import org.jboss.resteasy.reactive.server.spi.ResteasyReactiveExceptionMapper;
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
 * of one type the lower priority number stands, and {@link Priorities#USER} is the default. A
 * mapper local to the resource class is found before either.
 *
 * <p>Switched off, and with no mapper to hand over to, it throws the exception again, which ends
 * the request as an exception without a mapper does.
 *
 * <p>{@link ExceptionMapper} is named although the other interface extends it: Quarkus REST finds
 * the providers in the Jandex index of the application, which does not hold its own interfaces, so
 * a mapper that implements only the other one is never registered.
 *
 * <p>{@code @Provider} and no scope annotation, as {@link StreamRuneRequestFilter}: Quarkus REST
 * makes the class a bean, and an application without Quarkus REST never loads it.
 *
 * @hidden
 */
@Internal
@Provider
@Priority(Priorities.USER + 1)
public class AuthorizationExceptionMapper
    implements ResteasyReactiveAsyncExceptionMapper<AuthorizationException>,
        ExceptionMapper<AuthorizationException> {

  private static final Logger logger = LoggerFactory.getLogger(AuthorizationExceptionMapper.class);

  private final BooleanSupplier enabled;

  /**
   * Creates the mapper. Quarkus REST creates it while the application initializes statically,
   * before the runtime configuration exists, so the property is read when a denial arrives.
   *
   * @param properties the bound StreamRune Quarkus properties
   */
  @Inject
  public AuthorizationExceptionMapper(Instance<StreamRuneQuarkusProperties> properties) {
    this(
        () ->
            AuthorizationExceptionMapping.enabled(
                properties.get().web().authorizationExceptionMapping().enabled()));
  }

  AuthorizationExceptionMapper(BooleanSupplier enabled) {
    this.enabled = enabled;
  }

  @Override
  public void asyncResponse(AuthorizationException denial, AsyncExceptionMapperContext context) {
    // Read off the request, so that the mapper needs no injected Providers.
    Providers providers =
        ((ResteasyReactiveRequestContext) context.serverRequestContext()).getProviders();
    ExceptionMapper<DomainException> application =
        providers.getExceptionMapper(DomainException.class);
    if (application != null) {
      handOver(application, denial, context);
      return;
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
    context.setResponse(
        Response.status(AuthorizationExceptionMapping.STATUS)
            .type(AuthorizationExceptionMapping.CONTENT_TYPE)
            .entity(AuthorizationExceptionMapping.BODY)
            .build());
  }

  /**
   * Calls the application's mapper as Quarkus REST calls it. The first two kinds are what a
   * {@code @ServerExceptionMapper} method compiles to, and their plain {@code toResponse} throws.
   */
  private static void handOver(
      ExceptionMapper<DomainException> application,
      AuthorizationException denial,
      AsyncExceptionMapperContext context) {
    if (application instanceof ResteasyReactiveAsyncExceptionMapper<DomainException> async) {
      async.asyncResponse(denial, context);
    } else if (application instanceof ResteasyReactiveExceptionMapper<DomainException> reactive) {
      context.setResponse(reactive.toResponse(denial, context.serverRequestContext()));
    } else {
      context.setResponse(application.toResponse(denial));
    }
  }
}
