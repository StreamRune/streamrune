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
import org.streamrune.integration.tck.ContractBeans.DenyingPolicy;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;

/**
 * A Quarkus application without an exception mapper: a command the authorization refuses is
 * answered with {@code 403} and the fixed text.
 */
@QuarkusTest
@TestProfile(AuthorizationExceptionMappingTest.Application.class)
@QuarkusTestResource(PostgresResource.class)
class AuthorizationExceptionMappingTest {

  /** The application under test. */
  public static class Application implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(DeniedCommandApplication.ENABLED, "true");
    }
  }

  @TestHTTPResource("/")
  URI server;

  private HttpResponse get(String path) {
    return ContractHttp.send(
        server.getPort(), "GET", path, Map.of("X-User-Id", "alice", "Accept", "text/plain"), null);
  }

  @Test
  void aDenialIsAnsweredWithTheFixedText() {
    for (String path : new String[] {"/denied", "/denied/later"}) {
      HttpResponse response = get(path);

      assertThat(response.status()).as("%s: %s", path, response).isEqualTo(403);
      assertThat(response.header("Content-Type"))
          .isEqualTo(AuthorizationExceptionMapping.CONTENT_TYPE);
      assertThat(response.body()).isEqualTo(AuthorizationExceptionMapping.BODY);
      assertThat(response.toString()).doesNotContain(DenyingPolicy.MARKER);
    }
  }

  /** Quarkus REST looks for a mapper of the wrapper, which the application may ask it to open. */
  @Test
  void aJoinedFutureThrowsTheWrapperWhichNoMapperIsFor() {
    assertThat(get("/denied/joined").status()).isEqualTo(500);
  }
}
