package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.quarkus.test.junit.main.Launch;
import io.quarkus.test.junit.main.LaunchResult;
import io.quarkus.test.junit.main.QuarkusMainTest;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandExecuted;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractCommandState;
import org.streamrune.integration.tck.ContractBeans.ContractEventTypes;
import org.streamrune.runtime.DeciderRegistration;

/** An application with two snapshot policies does not start: the framework cannot choose one. */
@QuarkusMainTest
@TestProfile(TwoSnapshotPoliciesTest.TwoBeans.class)
@QuarkusTestResource(PostgresResource.class)
class TwoSnapshotPoliciesTest {

  private static final String ENABLED = "two-snapshot-policies.enabled";

  public static class TwoBeans implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(ENABLED, "true");
    }
  }

  @Singleton
  @IfBuildProperty(name = ENABLED, stringValue = "true")
  static class Beans {
    @Produces
    @Singleton
    SnapshotPolicy first() {
      return SnapshotPolicy.everyNEvents(1);
    }

    @Produces
    @Singleton
    SnapshotPolicy second() {
      return SnapshotPolicy.everyNEvents(1);
    }

    @Produces
    @Singleton
    EventTypeRegistry eventTypes() {
      return new ContractEventTypes().get();
    }

    @Produces
    @Singleton
    DeciderRegistration<ContractCommand, ContractCommandState, ContractCommandExecuted> command() {
      return new ContractCommandRegistration().get();
    }
  }

  @Test
  @Launch(
      value = {},
      exitCode = 1)
  void theStartIsRefused(LaunchResult result) {
    assertThat(result.getOutput() + result.getErrorOutput())
        .contains("AmbiguousResolutionException", "SnapshotPolicy");
  }
}
