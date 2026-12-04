package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.runtime.server.EmbeddedServer;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.integration.tck.ForgetResultSample;
import org.streamrune.runtime.gdpr.ForgetResult;
import org.streamrune.test.InMemoryEventStore;

/**
 * A controller that returns a {@link ForgetResult} answers with the outcome of the erasure, written
 * by Micronaut Serde. The application declares no serialization of the type: {@link
 * GdprResultSerde} does.
 */
@MicronautTest
@Property(name = "spec.name", value = "ForgetResultHttpTest")
@Property(name = "micronaut.security.enabled", value = "false")
class ForgetResultHttpTest {

  @Inject EmbeddedServer server;

  @Controller("/forget")
  @Requires(property = "spec.name", value = "ForgetResultHttpTest")
  static class ForgetController {
    @Get("/partial")
    ForgetResult partial() {
      return ForgetResultSample.partial();
    }

    @Get("/without-purgers")
    ForgetResult withoutPurgers() {
      return ForgetResultSample.withoutPurgers();
    }
  }

  @Factory
  @Requires(property = "spec.name", value = "ForgetResultHttpTest")
  static class ModuleBeans {
    @Singleton
    EventStore eventStore() {
      return new InMemoryEventStore(SimpleEventTypeRegistry.builder().build());
    }
  }

  @Test
  void aControllerReturnsTheOutcomeOfAnErasure() throws Exception {
    ForgetResultSample.assertIsPartial(get("/forget/partial"));
  }

  /** Serde leaves empty properties out by default; a result always lists its outcomes. */
  @Test
  void aResultWithoutPurgersKeepsItsEmptyOutcomes() throws Exception {
    ForgetResultSample.assertIsWithoutPurgers(get("/forget/without-purgers"));
  }

  private String get(String path) throws Exception {
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(server.getURI().resolve(path))
                    .timeout(Duration.ofSeconds(30))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return response.body();
  }
}
