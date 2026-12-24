package org.streamrune.micronaut;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Secondary;
import io.micronaut.context.condition.Condition;
import io.micronaut.context.condition.ConditionContext;
import io.micronaut.core.type.Argument;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Produces;
import io.micronaut.http.server.exceptions.ExceptionHandler;
import io.micronaut.inject.BeanDefinition;
import jakarta.inject.Singleton;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Internal;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.integration.AuthorizationExceptionMapping;

/**
 * Answers an {@link AuthorizationException} the application does not handle with the fixed answer
 * of {@link AuthorizationExceptionMapping}, in the place of Micronaut's own {@code 500}.
 *
 * <p><b>The last resort.</b> Micronaut asks the {@code @Error} routes first, then the one {@link
 * ExceptionHandler} bean whose type is closest to the exception's. This bean would be closer than
 * an application's handler of {@code DomainException} or {@code Throwable}, so it exists only in an
 * application that declares no handler matching the exception ({@link NoHandlerOfTheApplication}).
 */
@Singleton
@Secondary
@Produces(MediaType.TEXT_PLAIN)
@Requires(condition = AuthorizationExceptionHandler.Enabled.class)
@Requires(condition = AuthorizationExceptionHandler.NoHandlerOfTheApplication.class)
final class AuthorizationExceptionHandler
    implements ExceptionHandler<AuthorizationException, HttpResponse<?>> {

  private static final Logger logger = LoggerFactory.getLogger(AuthorizationExceptionHandler.class);

  @Override
  public HttpResponse<?> handle(HttpRequest request, AuthorizationException denial) {
    if (logger.isDebugEnabled()) {
      logger.debug(
          "Answering an unhandled denial with {}: {}",
          AuthorizationExceptionMapping.STATUS,
          LogSanitizer.sanitizeFreeText(denial.getMessage()));
    }
    return HttpResponse.status(HttpStatus.valueOf(AuthorizationExceptionMapping.STATUS))
        .body(AuthorizationExceptionMapping.BODY)
        .contentType(AuthorizationExceptionMapping.CONTENT_TYPE);
  }

  /**
   * Matches unless {@code streamrune.web.authorization-exception-mapping.enabled} switches the
   * answer off, read with the parser Spring and Quarkus read it with. Public only because Micronaut
   * instantiates it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class Enabled implements Condition {
    @Override
    public boolean matches(ConditionContext context) {
      if (!(context.getBeanContext() instanceof ApplicationContext applicationContext)) {
        return true;
      }
      return AuthorizationExceptionMapping.enabled(
          applicationContext
              .getProperty(AuthorizationExceptionMapping.PROPERTY, String.class)
              .orElse(null));
    }
  }

  /**
   * Matches when no other {@link ExceptionHandler} bean handles {@link AuthorizationException} or a
   * supertype of it. {@link ConditionContext#findBeanDefinitions} leaves out the bean under
   * evaluation, so the condition does not evaluate itself. Public only because Micronaut
   * instantiates it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class NoHandlerOfTheApplication implements Condition {
    @Override
    public boolean matches(ConditionContext context) {
      ConditionContext<?> beans = context;
      for (BeanDefinition<ExceptionHandler> definition :
          beans.findBeanDefinitions(ExceptionHandler.class)) {
        List<Argument<?>> handled = definition.getTypeArguments(ExceptionHandler.class);
        if (!handled.isEmpty()
            && handled.getFirst().getType().isAssignableFrom(AuthorizationException.class)) {
          return false;
        }
      }
      return true;
    }
  }
}
