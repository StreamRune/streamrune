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
import org.streamrune.integration.AuthorizationExceptionMapping;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;

/**
 * With {@code streamrune.web.authorization-exception-mapping.enabled=false} a denial ends as an
 * exception without a mapper does: the application answers as it answers an exception no mapper is
 * for.
 */
@QuarkusTest
@TestProfile(AuthorizationExceptionMappingSwitchedOffTest.Application.class)
@QuarkusTestResource(PostgresResource.class)
class AuthorizationExceptionMappingSwitchedOffTest {

  /** The application under test. */
  public static class Application implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          DeniedCommandApplication.ENABLED,
          "true",
          AuthorizationExceptionMapping.PROPERTY,
          "false");
    }
  }

  @TestHTTPResource("/")
  URI server;

  private HttpResponse get(String path) {
    return ContractHttp.send(
        server.getPort(), "GET", path, Map.of("X-User-Id", "alice", "Accept", "text/plain"), null);
  }

  @Test
  void quarkusAnswersADenialAsEveryExceptionWithoutAMapper() {
    HttpResponse denied = get("/denied");
    HttpResponse unmapped = get("/denied/unmapped");

    assertThat(denied.status()).as("%s", denied).isEqualTo(500);
    assertThat(unmapped.status()).isEqualTo(500);
    assertThat(denied.header("Content-Type")).isEqualTo(unmapped.header("Content-Type"));
    assertThat(shape(denied)).as("%s", denied).isEqualTo(shape(unmapped));
  }

  /** The answer without what differs from one exception to the next: its id and its trace. */
  private static String shape(HttpResponse response) {
    return response.body().lines().findFirst().orElse("").replaceAll("[0-9a-f-]{36}(-\\d+)?", "ID");
  }
}
