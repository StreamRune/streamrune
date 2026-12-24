package org.streamrune.spring;

import static org.mockito.Mockito.mock;

import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.context.LifecycleAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.http.converter.autoconfigure.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.webmvc.autoconfigure.DispatcherServletAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.WebMvcAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.error.ErrorMvcAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.integration.tck.MalformedIdRequests;
import org.streamrune.integration.tck.MalformedIdRequests.TextRequest;
import org.streamrune.integration.tck.MalformedIdRequests.TypedRequest;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.test.InMemoryEventStore;

/** {@link MalformedIdRequests} against a Spring Boot application on an embedded Tomcat. */
class MalformedIdHttpTest {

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
    EventTypeRegistry eventTypes() {
      return new ContractBeans.ContractEventTypes().get();
    }

    @Bean
    EventStore eventStore(EventTypeRegistry eventTypes) {
      return new InMemoryEventStore(eventTypes);
    }

    @Bean
    DeciderRegistration<
            ContractBeans.ContractCommand,
            ContractBeans.ContractCommandState,
            ContractBeans.ContractCommandExecuted>
        command() {
      return new ContractBeans.ContractCommandRegistration().get();
    }

    @Bean
    Routes routes(CommandBus commandBus) {
      return new Routes(commandBus);
    }

    @Bean
    BadRequestAdvice badRequestAdvice() {
      return new BadRequestAdvice();
    }
  }

  @RestController
  static class Routes {

    private final CommandBus commandBus;

    Routes(CommandBus commandBus) {
      this.commandBus = commandBus;
    }

    @PostMapping(MalformedIdRequests.TYPED_PATH)
    String typed(@RequestBody TypedRequest request) {
      return execute(request.id().value());
    }

    @PostMapping(MalformedIdRequests.TEXT_PATH)
    String text(@RequestBody TextRequest request) {
      return execute(request.id());
    }

    private String execute(String id) {
      commandBus.execute(new ContractBeans.ContractCommand(id));
      return "executed";
    }
  }

  @RestControllerAdvice
  static class BadRequestAdvice {
    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<Void> refused(IllegalArgumentException refused) {
      return ResponseEntity.badRequest().build();
    }
  }

  @Test
  void anIdWithHalfASurrogatePairIsABadRequest() {
    try (var context =
        new SpringApplicationBuilder(Application.class)
            .web(WebApplicationType.SERVLET)
            .registerShutdownHook(false)
            .properties("server.port=0", "spring.main.banner-mode=off")
            .run()) {
      int port = ((WebServerApplicationContext) context).getWebServer().getPort();
      MalformedIdRequests.assertAnswered(port);
    }
  }
}
