package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;

/**
 * An application with two beans of a type the command bus takes one of: the bus is refused, instead
 * of being built without the component. One bean of the type is wired.
 */
class QuarkusSeveralBeansOfOneTypeTest {

  @ApplicationScoped
  public static class OneDeadLetterQueue {
    @Produces
    @Singleton
    public DeadLetterQueue only() {
      return new InMemoryDeadLetterQueue();
    }
  }

  @ApplicationScoped
  public static class TwoDeadLetterQueues {
    @Produces
    @Singleton
    public DeadLetterQueue first() {
      return new InMemoryDeadLetterQueue();
    }

    @Produces
    @Singleton
    public DeadLetterQueue second() {
      return new InMemoryDeadLetterQueue();
    }
  }

  @ApplicationScoped
  public static class TwoInboxes {
    @Produces
    @Singleton
    public CommandInbox first() {
      return new InMemoryCommandInbox();
    }

    @Produces
    @Singleton
    public CommandInbox second() {
      return new InMemoryCommandInbox();
    }
  }

  @ApplicationScoped
  public static class TwoMetrics {
    @Produces
    @Singleton
    public StreamRuneMetrics first() {
      return mock(StreamRuneMetrics.class);
    }

    @Produces
    @Singleton
    public StreamRuneMetrics second() {
      return mock(StreamRuneMetrics.class);
    }
  }

  @ApplicationScoped
  public static class TwoSnapshotPolicies {
    @Produces
    @Singleton
    public SnapshotPolicy first() {
      return SnapshotPolicy.everyNEvents(10);
    }

    @Produces
    @Singleton
    public SnapshotPolicy second() {
      return SnapshotPolicy.everyNEvents(20);
    }
  }

  @Test
  void oneDeadLetterQueueIsWired() throws Exception {
    try (var arc = boot(OneDeadLetterQueue.class)) {
      assertThat(arc.container().instance(VirtualThreadCommandBus.class).get()).isNotNull();
    }
  }

  @ParameterizedTest
  @ValueSource(
      classes = {
        TwoDeadLetterQueues.class,
        TwoInboxes.class,
        TwoMetrics.class,
        TwoSnapshotPolicies.class
      })
  void twoBeansRefuseTheCommandBus(Class<?> beans) throws Exception {
    try (var arc = boot(beans)) {
      assertThatThrownBy(() -> arc.container().instance(VirtualThreadCommandBus.class).get())
          .hasStackTraceContaining(" beans are @Default and StreamRune takes one: ")
          .hasStackTraceContaining("give every other one a qualifier of its own");
    }
  }

  private static RealArcTestContainer boot(Class<?> beans) throws Exception {
    return RealArcTestContainer.boot(
        List.of(
            StreamRuneProducers.class,
            QuarkusBeanWiringTest.ApplicationInfrastructure.class,
            QuarkusBeanWiringTest.ApplicationEventStoreOverride.class,
            QuarkusBeanWiringTest.ApplicationEventTypes.class,
            beans));
  }
}
