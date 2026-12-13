package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * With the MicroProfile Health extension the StreamRune check is a readiness check of the
 * application: {@code /q/health/ready} lists it, with its data, beside the datasource check Quarkus
 * registers, and {@code /q/health/live} does not.
 */
@QuarkusTest
@QuarkusTestResource(PostgresResource.class)
class ReadinessCheckTest {

  @TestHTTPResource("/q/health/ready")
  URI ready;

  @TestHTTPResource("/q/health/live")
  URI live;

  @Test
  void theStreamRuneCheckIsAReadinessCheck() throws Exception {
    String readiness = get(ready);

    assertThat(readiness)
        .contains("\"name\": \"streamrune\"")
        .contains("eventStore.lastGlobalOffset");
    assertThat(get(live)).doesNotContain("streamrune");
  }

  static String get(URI uri) throws Exception {
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(30)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return response.body();
  }
}
