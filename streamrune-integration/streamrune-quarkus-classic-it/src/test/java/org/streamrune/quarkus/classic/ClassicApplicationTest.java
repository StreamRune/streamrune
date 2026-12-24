package org.streamrune.quarkus.classic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import java.net.URI;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;

/**
 * An application on RESTEasy Classic starts and serves its resources with streamrune-quarkus on its
 * class path. RESTEasy Classic loads every {@code @Provider} class of the index once the
 * application has a resource, so no provider of the integration may name a type of Quarkus REST.
 */
@QuarkusTest
class ClassicApplicationTest {

  @TestHTTPResource("/")
  URI server;

  private HttpResponse get(String path) {
    return ContractHttp.send(
        server.getPort(), "GET", path, Map.of("X-User-Id", "alice", "Accept", "text/plain"), null);
  }

  @Test
  void quarkusRestIsReallyAbsent() {
    assertThatThrownBy(
            () -> Class.forName("org.jboss.resteasy.reactive.server.ServerExceptionMapper"))
        .isInstanceOf(ClassNotFoundException.class);
  }

  @Test
  void aResourceAnswers() {
    HttpResponse response = get("/hello");

    assertThat(response.status()).as("%s", response).isEqualTo(200);
    assertThat(response.body()).isEqualTo("hello");
  }

  @Test
  void theRequestFilterOfTheIntegrationRuns() {
    assertThat(get("/caller").body()).isEqualTo("alice");
  }

  /** The mapping of a denial is for Quarkus REST: here it is an exception without a mapper. */
  @Test
  void aDenialIsNotMapped() {
    HttpResponse response = get("/denied");

    assertThat(response.status()).as("%s", response).isEqualTo(500);
    assertThat(response.body()).isNotEqualTo("Forbidden");
  }
}
