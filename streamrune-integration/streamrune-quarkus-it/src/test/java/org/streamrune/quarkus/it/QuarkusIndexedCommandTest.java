package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.quarkus.test.junit.main.Launch;
import io.quarkus.test.junit.main.LaunchResult;
import io.quarkus.test.junit.main.QuarkusMainTest;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The application of {@link QuarkusCommandIndexTest} with the command's module indexed through
 * {@code quarkus.index-dependency}, the remedy the refusal names: the validator knows the command's
 * constraint and the start goes on, which the probe ends with exit code 2 once every startup
 * observer has run.
 */
@QuarkusMainTest
@TestProfile(QuarkusIndexedCommandTest.IndexedCommand.class)
@QuarkusTestResource(PostgresResource.class)
class QuarkusIndexedCommandTest {

  /** The command registered and its module indexed. */
  public static class IndexedCommand implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          ConstrainedCommandRegistrationBean.REGISTER,
          "true",
          StartedThreadsProbe.RECORD,
          "true",
          "quarkus.index-dependency.commands.group-id",
          "org.streamrune",
          "quarkus.index-dependency.commands.artifact-id",
          "streamrune-integration-tck");
    }
  }

  @Test
  @Launch(
      value = {},
      exitCode = 2)
  void anIndexedConstrainedCommandStarts(LaunchResult result) {
    assertThat(result.getOutput() + result.getErrorOutput()).doesNotContain("does not know of");
  }
}
