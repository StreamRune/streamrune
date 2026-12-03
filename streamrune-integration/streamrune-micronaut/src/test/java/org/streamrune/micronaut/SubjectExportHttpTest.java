package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.runtime.server.EmbeddedServer;
import io.micronaut.serde.ObjectMapper;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.gdpr.SubjectExport;
import org.streamrune.integration.tck.SubjectExportSample;
import org.streamrune.test.InMemoryEventStore;

/**
 * A controller that returns a {@link SubjectExport} answers with the subject's data, written by
 * Micronaut Serde. The application declares no serialization of the type: {@link
 * SubjectExportSerde} does.
 */
@MicronautTest
@Property(name = "spec.name", value = "SubjectExportHttpTest")
@Property(name = "micronaut.security.enabled", value = "false")
class SubjectExportHttpTest {

  @Inject EmbeddedServer server;

  @Inject ObjectMapper serde;

  @Controller("/export")
  @Requires(property = "spec.name", value = "SubjectExportHttpTest")
  static class ExportController {
    @Get
    SubjectExport export() {
      return SubjectExportSample.export();
    }
  }

  @Factory
  @Requires(property = "spec.name", value = "SubjectExportHttpTest")
  static class ModuleBeans {
    @Singleton
    EventStore eventStore() {
      return new InMemoryEventStore(SimpleEventTypeRegistry.builder().build());
    }
  }

  @Test
  void aControllerReturnsTheSubjectsData() throws Exception {
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(server.getURI().resolve("/export"))
                    .timeout(Duration.ofSeconds(30))
                    .build(),
                HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    SubjectExportSample.assertIsTheSubjectsData(response.body());
  }

  /** Serde leaves empty properties out by default; an export always says what it holds. */
  @Test
  void anExportOfNoDataKeepsItsEmptySections() throws Exception {
    var export = new SubjectExport(SubjectExportSample.SUBJECT, Instant.EPOCH, Map.of());

    assertThat(serde.writeValueAsString(export))
        .isEqualTo(
            "{\"subjectId\":\"customer-42\",\"requestedAt\":\"1970-01-01T00:00:00Z\","
                + "\"sections\":{}}");
  }
}
