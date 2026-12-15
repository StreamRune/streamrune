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
import org.streamrune.integration.tck.ContractBeans;

/**
 * A Quarkus application with {@code quarkus-hibernate-validator} that registers a constrained
 * command compiled in a module Quarkus does not index: Quarkus builds its validator over the
 * classes of its index, so that validator does not know the command's constraint, and the start is
 * refused, naming the command and how to index its module.
 */
@QuarkusMainTest
@TestProfile(QuarkusCommandIndexTest.UnindexedCommand.class)
@QuarkusTestResource(PostgresResource.class)
class QuarkusCommandIndexTest {

  /** The command registered; the probe ends a start that goes on with exit code 2. */
  public static class UnindexedCommand implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          ConstrainedCommandRegistrationBean.REGISTER, "true", StartedThreadsProbe.RECORD, "true");
    }
  }

  @Test
  @Launch(
      value = {},
      exitCode = 1)
  void aConstrainedCommandOutsideTheIndexRefusesTheStart(LaunchResult result) {
    assertThat(result.getOutput() + result.getErrorOutput())
        .contains(ContractBeans.ConstrainedCommand.class.getName())
        .contains("quarkus.index-dependency");
  }
}
