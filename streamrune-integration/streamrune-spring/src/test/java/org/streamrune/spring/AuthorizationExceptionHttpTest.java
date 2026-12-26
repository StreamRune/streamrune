package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.context.LifecycleAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.http.converter.autoconfigure.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.boot.webmvc.autoconfigure.DispatcherServletAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.WebMvcAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.error.ErrorMvcAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.ResponseEntity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.HandlerExceptionResolver;
import org.springframework.web.servlet.ModelAndView;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.integration.AuthorizationExceptionMapping;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;
import org.streamrune.test.InMemoryEventStore;

/**
 * An unhandled {@link AuthorizationException} on an embedded Tomcat with Spring Boot's error
 * handling, told to show the message and the stack trace of an exception: the integration answers
 * {@code 403} without an error dispatch, and every handler of the application answers before it.
 */
class AuthorizationExceptionHttpTest {

  private static final String MARKER = "vault-keeper";
  private static final String BEAN = "streamRuneAuthorizationExceptionResolver";

  private static final AtomicInteger ERROR_DISPATCHES = new AtomicInteger();

  /** The servlet web stack with Boot's error handling and the StreamRune auto-configuration. */
  @Configuration(proxyBeanMethods = false)
  @ImportAutoConfiguration({
    PropertyPlaceholderAutoConfiguration.class,
    LifecycleAutoConfiguration.class,
    TomcatServletWebServerAutoConfiguration.class,
    DispatcherServletAutoConfiguration.class,
    WebMvcAutoConfiguration.class,
    ErrorMvcAutoConfiguration.class,
    HttpMessageConvertersAutoConfiguration.class,
    JacksonAutoConfiguration.class,
    StreamRuneAutoConfiguration.class
  })
  static class Application {

    @Bean
    DataSource dataSource() {
      return mock(DataSource.class, org.mockito.Answers.RETURNS_DEEP_STUBS);
    }

    @Bean
    EventStore eventStore() {
      return new InMemoryEventStore(SimpleEventTypeRegistry.builder().build());
    }

    @Bean
    DeniedController deniedController() {
      return new DeniedController();
    }

    /** Counts the error dispatches of the container. */
    @Bean
    FilterRegistrationBean<Filter> errorDispatchCounter() {
      Filter counter =
          (request, response, chain) -> {
            ERROR_DISPATCHES.incrementAndGet();
            chain.doFilter(request, response);
          };
      var registration = new FilterRegistrationBean<>(counter);
      registration.setDispatcherTypes(DispatcherType.ERROR);
      return registration;
    }
  }

  @RestController
  static class DeniedController {

    @GetMapping("/denied")
    String denied() {
      throw new AuthorizationException("Required role: " + MARKER);
    }

    @GetMapping("/denied-later")
    CompletableFuture<String> deniedLater() {
      return CompletableFuture.supplyAsync(this::denied);
    }

    @GetMapping("/joined")
    String joined() {
      return deniedLater().join();
    }

    /** Takes the response's writer in a charset of its own, and announces a length, first. */
    @GetMapping("/denied-in-utf-16")
    void deniedWithTheWriterTaken(HttpServletResponse response) throws IOException {
      response.setContentType("text/plain;charset=UTF-16");
      response.setContentLength(5000);
      response.setHeader("X-Trace", "kept");
      response.getWriter();
      denied();
    }
  }

  /**
   * An application with a Spring Security filter chain where Spring Boot puts it, which admits the
   * controller's path and refuses every other one, {@code /error} included.
   */
  @Configuration(proxyBeanMethods = false)
  @EnableWebSecurity
  static class Secured {

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
      return http.authorizeHttpRequests(
              rules -> rules.requestMatchers("/denied").permitAll().anyRequest().denyAll())
          .build();
    }

    @Bean
    FilterRegistrationBean<Filter> securityFilterChainRegistration(
        @Qualifier("springSecurityFilterChain") Filter springSecurityFilterChain) {
      var registration = new FilterRegistrationBean<>(springSecurityFilterChain);
      registration.setOrder(-100);
      registration.setDispatcherTypes(
          DispatcherType.REQUEST, DispatcherType.ASYNC, DispatcherType.ERROR);
      return registration;
    }
  }

  /** An application that handles every exception. */
  @RestControllerAdvice
  static class CatchAllAdvice {
    @ExceptionHandler(Exception.class)
    ResponseEntity<String> failed(Exception failure) {
      return ResponseEntity.status(418).body("the application's answer");
    }
  }

  /** An application with a resolver of its own that states no order. */
  @Configuration(proxyBeanMethods = false)
  static class UnorderedResolver {
    @Bean
    HandlerExceptionResolver applicationResolver() {
      return (request, response, handler, failure) -> {
        response.setStatus(418);
        return new ModelAndView();
      };
    }
  }

  /** An application that asks for the exception resolvers of the context. */
  @Configuration(proxyBeanMethods = false)
  static class ResolverInjection {
    @Bean
    InjectedResolvers injectedResolvers(ObjectProvider<HandlerExceptionResolver> resolvers) {
      return new InjectedResolvers(resolvers.stream().toList());
    }
  }

  record InjectedResolvers(List<HandlerExceptionResolver> resolvers) {}

  private ConfigurableApplicationContext context;

  @AfterEach
  void stop() {
    if (context != null) {
      context.close();
    }
  }

  private void start(Map<String, Object> properties, Class<?>... more) {
    ERROR_DISPATCHES.set(0);
    context =
        new SpringApplicationBuilder(Application.class)
            .sources(more)
            .web(WebApplicationType.SERVLET)
            .registerShutdownHook(false)
            .properties(
                "server.port=0",
                "spring.main.banner-mode=off",
                "spring.web.error.include-message=always",
                "spring.web.error.include-stacktrace=always",
                "spring.web.error.include-exception=true")
            .properties(properties)
            .run();
  }

  private HttpResponse get(String path) {
    int port = ((WebServerApplicationContext) context).getWebServer().getPort();
    return ContractHttp.send(port, "GET", path, Map.of(), null);
  }

  @Test
  void aDenialIsAnsweredWithoutAnErrorDispatchThatCouldShowItsMessage() {
    start(Map.of());

    for (String path : List.of("/denied", "/denied-later", "/joined")) {
      HttpResponse response = get(path);

      assertThat(response.status()).as("%s: %s", path, response).isEqualTo(403);
      assertThat(response.body()).isEqualTo(AuthorizationExceptionMapping.BODY);
      assertThat(response.header("Content-Type"))
          .isEqualTo(AuthorizationExceptionMapping.CONTENT_TYPE);
      assertThat(response.toString()).doesNotContain(MARKER);
    }
    assertThat(ERROR_DISPATCHES).as("no error dispatch is started").hasValue(0);
  }

  @Test
  void aWriterTheHandlerTookInAnotherCharsetGetsTheWholeAnswer() throws Exception {
    start(Map.of());
    int port = ((WebServerApplicationContext) context).getWebServer().getPort();

    try (HttpClient client = HttpClient.newHttpClient()) {
      var response =
          client.send(
              HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/denied-in-utf-16"))
                  .timeout(Duration.ofSeconds(10))
                  .build(),
              BodyHandlers.ofString());

      assertThat(response.statusCode()).isEqualTo(403);
      assertThat(response.body()).isEqualTo(AuthorizationExceptionMapping.BODY);
      assertThat(response.headers().firstValue("Content-Type"))
          .hasValue(AuthorizationExceptionMapping.CONTENT_TYPE);
      assertThat(response.headers().firstValue("X-Trace")).hasValue("kept");
    }
  }

  @Test
  void behindSpringSecurityTheDenialIsAnsweredTheSame() {
    start(Map.of(), Secured.class);

    HttpResponse response = get("/denied");

    assertThat(response.status()).as("%s", response).isEqualTo(403);
    assertThat(response.body()).isEqualTo(AuthorizationExceptionMapping.BODY);
    assertThat(response.header("Content-Type"))
        .isEqualTo(AuthorizationExceptionMapping.CONTENT_TYPE);
    assertThat(ERROR_DISPATCHES).hasValue(0);
    HttpResponse refusedByTheChain = get("/denied-later");
    assertThat(refusedByTheChain.status()).isEqualTo(403);
    assertThat(refusedByTheChain.body()).isNotEqualTo(AuthorizationExceptionMapping.BODY);
  }

  /** What the answer keeps out of the response: the error page of this application shows it. */
  @Test
  void switchedOffTheErrorPageOfTheApplicationAnswers() {
    start(Map.of(AuthorizationExceptionMapping.PROPERTY, "false"));

    HttpResponse response = get("/denied");

    assertThat(context.containsBean(BEAN)).isFalse();
    assertThat(response.status()).isEqualTo(500);
    assertThat(response.body()).contains(MARKER);
    assertThat(ERROR_DISPATCHES).hasValue(1);
  }

  @Test
  void anAdviceForEveryExceptionAnswersFirst() {
    start(Map.of(), CatchAllAdvice.class);

    assertThat(get("/denied").status()).isEqualTo(418);
    assertThat(get("/denied-later").status()).isEqualTo(418);
  }

  /** Both have the lowest precedence; the application's bean is defined first and stays first. */
  @Test
  void aResolverOfTheApplicationThatStatesNoOrderAnswersFirst() {
    start(Map.of(), UnorderedResolver.class);

    assertThat(context.containsBean(BEAN)).isTrue();
    assertThat(get("/denied").status()).isEqualTo(418);
  }

  @Test
  void anInjectionPointForExceptionResolversDoesNotSeeTheIntegrationsResolver() {
    start(Map.of(), ResolverInjection.class);

    assertThat(context.containsBean(BEAN)).isTrue();
    assertThat(context.getBean(InjectedResolvers.class).resolvers())
        .noneMatch(AuthorizationExceptionResolver.class::isInstance);
  }

  @Test
  void anApplicationThatServesNoHttpHasNoResolver() {
    context =
        new SpringApplicationBuilder(Application.class)
            .web(WebApplicationType.NONE)
            .registerShutdownHook(false)
            .run();

    assertThat(context.containsBean(BEAN)).isFalse();
  }
}
