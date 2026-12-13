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

/** The documented switch takes the StreamRune check out of {@code /q/health/ready}. */
@QuarkusTest
@TestProfile(ReadinessCheckSwitchedOffTest.CheckOff.class)
@QuarkusTestResource(PostgresResource.class)
class ReadinessCheckSwitchedOffTest {

  /** The switch the production guide documents. */
  public static class CheckOff implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "quarkus.smallrye-health.check.\"org.streamrune.quarkus.StreamRuneHealthCheck\".enabled",
          "false");
    }
  }

  @TestHTTPResource("/q/health/ready")
  URI ready;

  @Test
  void theSwitchRemovesTheStreamRuneCheck() throws Exception {
    String readiness = ReadinessCheckTest.get(ready);

    assertThat(readiness).doesNotContain("streamrune").contains("\"status\": \"UP\"");
  }
}
