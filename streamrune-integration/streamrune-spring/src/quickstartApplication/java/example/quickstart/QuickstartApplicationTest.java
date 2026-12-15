package example.quickstart;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.streamrune.testsupport.PostgresTestImage;

/**
 * Starts the application of {@code docs/QUICKSTART.md}, section 8, on the class path its
 * dependencies give a consumer, against PostgreSQL, places an order over HTTP, reads its summary
 * back from the read model, confirms it, sees a second confirm answered {@code 409} and finds the
 * StreamRune component UP in the health response.
 *
 * <p>The class path is the one the module publishes for its consumers: the module's jar and its
 * {@code api} and {@code implementation} dependencies, never a {@code compileOnly} one or a test
 * dependency of the module. Every library the Spring Boot BOM manages runs at the BOM's version, as
 * in a Spring Boot application. The {@code quickstartApplicationTest} Gradle task runs this class.
 */
class QuickstartApplicationTest {

  /**
   * The optional dependencies the module compiles against and does not publish are absent, so the
   * start below is the start of an application that has none of them.
   */
  @Test
  void theClassPathHasNoOptionalDependencyOfTheModule() {
    assertThatThrownBy(() -> Class.forName("io.opentelemetry.api.OpenTelemetry"))
        .isInstanceOf(ClassNotFoundException.class);
    assertThatThrownBy(() -> Class.forName("org.springframework.security.core.Authentication"))
        .isInstanceOf(ClassNotFoundException.class);
    assertThat(Arrays.asList(System.getProperty("java.class.path").split(File.pathSeparator)))
        .as("no jar of the module's tests")
        .noneMatch(entry -> entry.contains("spring-boot-starter-test"))
        .noneMatch(entry -> entry.contains("opentelemetry"));
  }

  @Test
  void theApplicationStartsAndPlacesAnOrder() throws Exception {
    try (var postgres = PostgresTestImage.container()) {
      postgres.start();
      try (ConfigurableApplicationContext context =
              SpringApplication.run(
                  QuickstartApplication.class,
                  "--spring.datasource.url=" + postgres.getJdbcUrl(),
                  "--spring.datasource.username=" + postgres.getUsername(),
                  "--spring.datasource.password=" + postgres.getPassword(),
                  "--server.port=0",
                  "--server.address=localhost",
                  "--management.endpoint.health.show-details=always");
          HttpClient client =
              HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
        int port = ((WebServerApplicationContext) context).getWebServer().getPort();

        HttpResponse<String> response =
            client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/orders"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .POST(
                        HttpRequest.BodyPublishers.ofString(
                            "{\"orderId\":\"o-1\",\"productId\":\"p-1\",\"quantity\":1}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo("order:o-1");

        // The projection applies the order after the command: the guide's read polls.
        HttpRequest read =
            HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/orders/o-1"))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
        HttpResponse<String> summary = client.send(read, HttpResponse.BodyHandlers.ofString());
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (summary.statusCode() == 404 && System.nanoTime() < deadline) {
          Thread.sleep(100);
          summary = client.send(read, HttpResponse.BodyHandlers.ofString());
        }
        assertThat(summary.statusCode()).isEqualTo(200);
        assertThat(summary.body())
            .contains("\"orderId\":\"o-1\"")
            .contains("\"status\":\"PLACED\"");

        // Confirming updates the row in place; a second confirm is rejected with 409.
        HttpRequest confirm =
            HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/orders/o-1/confirm"))
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        assertThat(client.send(confirm, HttpResponse.BodyHandlers.ofString()).statusCode())
            .isEqualTo(200);
        summary = client.send(read, HttpResponse.BodyHandlers.ofString());
        deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!summary.body().contains("\"status\":\"CONFIRMED\"")
            && System.nanoTime() < deadline) {
          Thread.sleep(100);
          summary = client.send(read, HttpResponse.BodyHandlers.ofString());
        }
        assertThat(summary.body()).contains("\"status\":\"CONFIRMED\"");
        HttpResponse<String> again = client.send(confirm, HttpResponse.BodyHandlers.ofString());
        assertThat(again.statusCode()).isEqualTo(409);
        assertThat(again.body()).contains("already confirmed");

        HttpResponse<String> health =
            client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health"))
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(health.body()).containsPattern("\"streamRune\":\\{[^}]*\"status\":\"UP\"");
      }
    }
  }
}
