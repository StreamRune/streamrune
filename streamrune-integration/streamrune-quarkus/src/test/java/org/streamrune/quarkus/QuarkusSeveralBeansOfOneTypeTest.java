package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import jakarta.ws.rs.container.ContainerRequestContext;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.UserRoleResolver;
import org.streamrune.integration.RequestIdentityPolicy;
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
  public static class TwoRoleResolvers {
    @Produces
    @Singleton
    public UserRoleResolver first() {
      return mock(UserRoleResolver.class);
    }

    @Produces
    @Singleton
    public UserRoleResolver second() {
      return mock(UserRoleResolver.class);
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
        TwoRoleResolvers.class,
        TwoSnapshotPolicies.class
      })
  void twoBeansRefuseTheCommandBus(Class<?> beans) throws Exception {
    try (var arc = boot(beans)) {
      assertThatThrownBy(() -> arc.container().instance(VirtualThreadCommandBus.class).get())
          .hasStackTraceContaining(" beans are @Default and StreamRune takes one: ")
          .hasStackTraceContaining("give every other one a qualifier of its own");
    }
  }

  @Test
  void twoMetricsRefuseTheCryptoEngine() throws Exception {
    try (var arc = boot(TwoMetrics.class)) {
      var metrics = arc.container().select(StreamRuneMetrics.class);

      assertThatThrownBy(() -> StreamRuneCryptoProducers.resolvedOrNoop(metrics))
          .hasMessageStartingWith("Several StreamRuneMetrics beans are @Default");
    }
  }

  @Test
  void twoRoleResolversFailTheRequest() throws Exception {
    try (var arc = boot(TwoRoleResolvers.class)) {
      var roles = arc.container().select(UserRoleResolver.class);
      StreamRuneQuarkusProperties settings =
          mock(StreamRuneQuarkusProperties.class, RETURNS_DEEP_STUBS);
      Instance<StreamRuneQuarkusProperties> properties = mock();
      when(properties.get()).thenReturn(settings);
      when(settings.metadata().baggageAllowlist()).thenReturn(Optional.empty());
      Instance<RequestIdentityPolicy> identity = mock();
      when(identity.get()).thenReturn(RequestIdentityPolicy.of(null, false));
      var filter =
          new StreamRuneRequestFilter(
              new StreamRuneRequestContextHolder(), properties, identity, roles);
      ContainerRequestContext request = mock(RETURNS_DEEP_STUBS);

      assertThatThrownBy(() -> filter.filter(request))
          .hasMessageStartingWith("Several UserRoleResolver beans are @Default");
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
