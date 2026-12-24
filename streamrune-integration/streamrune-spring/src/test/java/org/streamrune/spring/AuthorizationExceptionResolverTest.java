package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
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
    assertThat(response.getContentLength()).isEqualTo("Forbidden".length());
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
  void aHandlerThatTookTheWriterIsAnsweredThroughTheWriter() throws Exception {
    var response =
        new MockHttpServletResponse() {
          @Override
          public jakarta.servlet.ServletOutputStream getOutputStream() {
            throw new IllegalStateException("getWriter() has already been called");
          }
        };
    response.getWriter();

    assertThat(resolve(response, DENIAL)).isNotNull();
    assertRefused(response);
  }

  @Test
  void aClientThatIsGoneIsNoFailureOfTheRequest() throws Exception {
    var response = mock(HttpServletResponse.class);
    when(response.getOutputStream()).thenThrow(new IOException("broken pipe"));

    assertThat(resolve(response, DENIAL)).isNotNull();
    verify(response).setStatus(403);
  }

  @Test
  void theResolverIsTheLastOne() {
    assertThat(resolver.getOrder()).isEqualTo(Ordered.LOWEST_PRECEDENCE);
  }
}
