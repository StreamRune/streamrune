package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import java.net.URI;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;

/**
 * The {@code ExceptionMapper<AuthorizationException>} of a Quarkus application answers a denial in
 * the integration's place, whatever its priority number: Quarkus keeps one mapper per exception
 * type, the one with the lowest number, and this one's is above the default.
 */
@QuarkusTest
@TestProfile(ExactExceptionMapperWinsTest.Application.class)
@QuarkusTestResource(PostgresResource.class)
class ExactExceptionMapperWinsTest {

  /** The application under test. */
  public static class Application implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          DeniedCommandApplication.ENABLED, "true", DeniedCommandApplication.MAPPER, "exact");
    }
  }

  @TestHTTPResource("/")
  URI server;

  private HttpResponse get(String path) {
    return ContractHttp.send(
        server.getPort(), "GET", path, Map.of("X-User-Id", "alice", "Accept", "text/plain"), null);
  }

  @Test
  void theApplicationsMapperAnswersTheDenial() {
    HttpResponse response = get("/denied");

    assertThat(response.status()).as("%s", response).isEqualTo(418);
    assertThat(response.body()).isEqualTo("exact");
  }
}
