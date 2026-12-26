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
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.test.InMemoryDeadLetterQueue;

/** An application with two dead letter queues does not start: the framework cannot choose one. */
@QuarkusMainTest
@TestProfile(TwoDeadLetterQueuesTest.TwoQueues.class)
@QuarkusTestResource(PostgresResource.class)
class TwoDeadLetterQueuesTest {

  private static final String ENABLED = "two-dead-letter-queues.enabled";
  private static final InMemoryDeadLetterQueue FIRST = new InMemoryDeadLetterQueue();
  private static final InMemoryDeadLetterQueue SECOND = new InMemoryDeadLetterQueue();

  public static class TwoQueues implements QuarkusTestProfile {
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
    DeadLetterQueue first() {
      return FIRST;
    }

    @Produces
    @Singleton
    DeadLetterQueue second() {
      return SECOND;
    }
  }

  @Test
  @Launch(
      value = {},
      exitCode = 1)
  void theStartIsRefused(LaunchResult result) {
    assertThat(result.getOutput() + result.getErrorOutput())
        .contains("AmbiguousResolutionException", "DeadLetterQueue");
  }
}
