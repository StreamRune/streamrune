package org.streamrune.spring;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.web.servlet.HandlerExceptionResolver;
import org.springframework.web.servlet.ModelAndView;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.integration.AuthorizationExceptionMapping;

/**
 * Answers an {@link AuthorizationException} that nothing else resolved with the fixed answer of
 * {@link AuthorizationExceptionMapping}, in the place of the {@code 500} the servlet container
 * gives an unhandled exception.
 *
 * <p><b>Last of all resolvers.</b> The dispatcher servlet asks the resolver beans of the context in
 * their order and stops at the first that resolves. This one has the lowest precedence, so Spring
 * MVC's own list ({@code @ExceptionHandler} methods of the controller and of every advice, {@code
 * ResponseStatusException}, the defaults) and the application's resolvers are asked before it. A
 * resolver of the application with the lowest precedence too stands before this one, because the
 * application's beans are defined before the auto-configured ones and the sort keeps that order.
 *
 * <p><b>The answer is written here</b>, never handed to {@code sendError}: an error dispatch gives
 * the status and the body to the application's error page, which prints the message of the
 * exception when {@code server.error.include-message} is {@code always}.
 */
final class AuthorizationExceptionResolver implements HandlerExceptionResolver, Ordered {

  private static final Logger logger =
      LoggerFactory.getLogger(AuthorizationExceptionResolver.class);

  private static final byte[] BODY =
      AuthorizationExceptionMapping.BODY.getBytes(StandardCharsets.UTF_8);

  @Override
  public ModelAndView resolveException(
      HttpServletRequest request, HttpServletResponse response, Object handler, Exception failure) {
    AuthorizationException denial = AuthorizationExceptionMapping.denialOf(failure);
    if (denial == null || response.isCommitted()) {
      return null;
    }
    if (logger.isDebugEnabled()) {
      logger.debug(
          "Answering an unhandled denial with {}: {}",
          AuthorizationExceptionMapping.STATUS,
          LogSanitizer.sanitizeFreeText(denial.getMessage()));
    }
    try {
      OutputStream body = outputStreamOf(response);
      response.setStatus(AuthorizationExceptionMapping.STATUS);
      response.setContentType(AuthorizationExceptionMapping.CONTENT_TYPE);
      // Replaces a length the handler announced for the body it did not write.
      response.setContentLength(BODY.length);
      body.write(BODY);
    } catch (IOException e) {
      // The client is gone. The denial is answered all the same: passed on, it would be logged as
      // an unhandled exception.
      logger.debug("The client did not take the answer to a denial", e);
    }
    return new ModelAndView();
  }

  /**
   * The output stream of the response, also when the handler took the writer. That writer keeps the
   * charset it was taken in, which can be another one than the answer's, and only a reset gives it
   * up. The reset drops the headers too, so they are put back.
   */
  private static OutputStream outputStreamOf(HttpServletResponse response) throws IOException {
    try {
      return response.getOutputStream();
    } catch (IllegalStateException writerInUse) {
      Map<String, List<String>> headers = new LinkedHashMap<>();
      for (String name : response.getHeaderNames()) {
        headers.put(name, List.copyOf(response.getHeaders(name)));
      }
      response.reset();
      headers.forEach((name, values) -> values.forEach(value -> response.addHeader(name, value)));
      return response.getOutputStream();
    }
  }

  @Override
  public int getOrder() {
    return Ordered.LOWEST_PRECEDENCE;
  }
}
