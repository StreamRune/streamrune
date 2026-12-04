package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.http.converter.autoconfigure.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.webmvc.autoconfigure.DispatcherServletAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.WebMvcAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.streamrune.integration.tck.ForgetResultSample;
import org.streamrune.runtime.gdpr.ForgetResult;

/**
 * A controller that returns a {@link ForgetResult} answers with the outcome of the erasure, written
 * by the JSON mapper Spring Boot configures by default (Jackson 3).
 */
class ForgetResultHttpTest {

  @Configuration(proxyBeanMethods = false)
  @ImportAutoConfiguration({
    TomcatServletWebServerAutoConfiguration.class,
    DispatcherServletAutoConfiguration.class,
    WebMvcAutoConfiguration.class,
    HttpMessageConvertersAutoConfiguration.class,
    JacksonAutoConfiguration.class
  })
  @Import(ForgetController.class)
  static class Application {}

  @RestController
  static class ForgetController {
    @GetMapping("/forget/partial")
    ForgetResult partial() {
      return ForgetResultSample.partial();
    }

    @GetMapping("/forget/without-purgers")
    ForgetResult withoutPurgers() {
      return ForgetResultSample.withoutPurgers();
    }
  }

  @Test
  void aControllerReturnsTheOutcomeOfAnErasure() throws Exception {
    try (ConfigurableApplicationContext context =
        new SpringApplicationBuilder(Application.class)
            .web(WebApplicationType.SERVLET)
            .registerShutdownHook(false)
            .properties("server.port=0", "spring.main.banner-mode=off")
            .run()) {
      assertThat(context.getBeansOfType(tools.jackson.databind.ObjectMapper.class)).hasSize(1);
      int port = ((WebServerApplicationContext) context).getWebServer().getPort();

      ForgetResultSample.assertIsPartial(get(port, "/forget/partial"));
      ForgetResultSample.assertIsWithoutPurgers(get(port, "/forget/without-purgers"));
    }
  }

  private static String get(int port, String path) throws Exception {
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                    .timeout(Duration.ofSeconds(30))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return response.body();
  }
}
