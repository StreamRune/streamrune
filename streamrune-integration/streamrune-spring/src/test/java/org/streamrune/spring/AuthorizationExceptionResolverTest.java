package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.servlet.ModelAndView;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.DomainException;
import org.streamrune.integration.AuthorizationExceptionMapping;

class AuthorizationExceptionResolverTest {

  private static final AuthorizationException DENIAL =
      new AuthorizationException("Required role: vault-keeper");

  private final AuthorizationExceptionResolver resolver = new AuthorizationExceptionResolver();

  private ModelAndView resolve(HttpServletResponse response, Exception failure) {
    return resolver.resolveException(new MockHttpServletRequest(), response, null, failure);
  }

  private static void assertRefused(MockHttpServletResponse response) throws Exception {
    assertThat(response.getStatus()).isEqualTo(403);
    assertThat(response.getContentType()).isEqualTo(AuthorizationExceptionMapping.CONTENT_TYPE);
    assertThat(response.getContentAsString()).isEqualTo("Forbidden");
    assertThat(response.getErrorMessage()).as("sendError is not called").isNull();
  }

  @Test
  void aDenialAndTheWrappersOfAFutureAreAnswered() throws Exception {
    for (Exception failure :
        new Exception[] {
          DENIAL, new CompletionException(DENIAL), new ExecutionException("x", DENIAL)
        }) {
      var response = new MockHttpServletResponse();
      response.setHeader("X-Trace", "kept");
      response.setContentLength(5000);

      ModelAndView resolved = resolve(response, failure);

      assertThat(resolved).isNotNull();
      assertThat(resolved.isEmpty()).as("resolved, with no view to render").isTrue();
      assertRefused(response);
      assertThat(response.getContentLength()).isEqualTo("Forbidden".length());
      assertThat(response.getHeader("X-Trace")).isEqualTo("kept");
    }
  }

  @Test
  void anyOtherExceptionIsLeftToTheNextResolver() {
    var response = new MockHttpServletResponse();

    assertThat(resolve(response, new DomainException("rule"))).isNull();
    assertThat(resolve(response, new IllegalStateException(DENIAL))).isNull();
    assertThat(response.getStatus()).isEqualTo(200);
  }

  @Test
  void aCommittedResponseIsLeftAlone() {
    var response = new MockHttpServletResponse();
    response.setCommitted(true);

    assertThat(resolve(response, DENIAL)).isNull();
    assertThat(response.getStatus()).isEqualTo(200);
  }

  @Test
  void aHandlerThatTookTheWriterIsAnsweredWithTheHeadersKept() throws Exception {
    var response =
        new MockHttpServletResponse() {
          private boolean writerInUse = true;

          @Override
          public ServletOutputStream getOutputStream() {
            if (writerInUse) {
              throw new IllegalStateException("getWriter() has already been called");
            }
            return super.getOutputStream();
          }

          @Override
          public void reset() {
            super.reset();
            writerInUse = false;
          }
        };
    response.getWriter();
    response.addHeader("X-Trace", "first");
    response.addHeader("X-Trace", "second");

    assertThat(resolve(response, DENIAL)).isNotNull();
    assertRefused(response);
    assertThat(response.getContentLength()).isEqualTo("Forbidden".length());
    assertThat(response.getHeaders("X-Trace")).containsExactly("first", "second");
  }

  /** Captures what the resolver logs, at every level. */
  private static List<ILoggingEvent> loggedDuring(Level level, Runnable body) {
    var logger = (Logger) LoggerFactory.getLogger(AuthorizationExceptionResolver.class);
    var appender = new ListAppender<ILoggingEvent>();
    appender.start();
    Level before = logger.getLevel();
    logger.setLevel(level);
    logger.addAppender(appender);
    try {
      body.run();
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(before);
    }
    return appender.list;
  }

  @Test
  void theMessageOfTheDenialIsLoggedOnceAtDebugOnOneLine() {
    var forged = new AuthorizationException("Required role: a\r\n12:00:00 ERROR forged");

    List<ILoggingEvent> logged =
        loggedDuring(Level.ALL, () -> resolve(new MockHttpServletResponse(), forged));

    assertThat(logged).hasSize(1);
    assertThat(logged.getFirst().getLevel()).isEqualTo(Level.DEBUG);
    assertThat(logged.getFirst().getFormattedMessage())
        .isEqualTo(
            "Answering an unhandled denial with 403: Required role: a 12:00:00 ERROR forged");
    assertThat(loggedDuring(Level.INFO, () -> resolve(new MockHttpServletResponse(), forged)))
        .isEmpty();
  }

  @Test
  void aClientThatIsGoneIsNoFailureOfTheRequest() throws Exception {
    var response = mock(HttpServletResponse.class);
    var body = mock(ServletOutputStream.class);
    when(response.getOutputStream()).thenReturn(body);
    doThrow(new IOException("broken pipe")).when(body).write(any(byte[].class));

    assertThat(resolve(response, DENIAL)).isNotNull();
    verify(response).setStatus(403);
  }

  @Test
  void theResolverIsTheLastOne() {
    assertThat(resolver.getOrder()).isEqualTo(Ordered.LOWEST_PRECEDENCE);
  }
}
