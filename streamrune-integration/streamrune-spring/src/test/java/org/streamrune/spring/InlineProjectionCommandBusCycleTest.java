package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.runtime.InlineProjectionInterceptor;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * An {@code INLINE} projection runs in the command bus, so a projection bean that needs the bus to
 * be built — directly, or through a bean it injects — closes a cycle: the bus needs its inline
 * interceptor, the interceptor needs the projection, the projection needs the bus. Whichever bean
 * the context creates first, the start is refused with a message that names the projection and the
 * way out; an application that breaks the cycle with {@code ObjectProvider<CommandBus>} or a
 * {@code @Lazy} injection starts with the projection on the bus.
 */
class InlineProjectionCommandBusCycleTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(StreamRuneAutoConfiguration.class, ProjectionAutoConfig.class))
          .withBean(
              DataSource.class,
              () -> mock(DataSource.class, org.mockito.Answers.RETURNS_DEEP_STUBS))
          .withBean(EventStore.class, () -> mock(EventStore.class))
          .withBean(EventStoreFactory.class, SpringTestMocks::eventStoreFactoryReturningMockStore);

  @Test
  void aProjectionThatInjectsTheBusRefusesTheStart() {
    runner
        .withUserConfiguration(InjectsTheBus.class)
        .run(
            ctx ->
                assertThat(ctx)
                    .getFailure()
                    .hasStackTraceContaining("'cycle_inline'")
                    .hasStackTraceContaining("CommandBus")
                    .hasStackTraceContaining("ObjectProvider"));
  }

  @Test
  void aProjectionThatReachesTheBusThroughAnotherBeanRefusesTheStart() {
    runner
        .withUserConfiguration(ReachesTheBusThroughAService.class)
        .run(
            ctx ->
                assertThat(ctx)
                    .getFailure()
                    .hasStackTraceContaining("'cycle_inline'")
                    .hasStackTraceContaining("CommandBus"));
  }

  @Test
  void theStartIsRefusedWhenTheBusIsCreatedBeforeTheProjection() {
    // The application's bean that needs the bus comes first: the bus, its inline interceptor and
    // the projection are then created from the bus's side of the cycle.
    runner
        .withUserConfiguration(BusFirst.class)
        .run(
            ctx ->
                assertThat(ctx)
                    .getFailure()
                    .hasStackTraceContaining("'cycle_inline'")
                    .hasStackTraceContaining("CommandBus"));
  }

  @Test
  void aProjectionThatResolvesTheBusWhenItNeedsItRunsOnTheBus() {
    runner
        .withUserConfiguration(ResolvesTheBusLater.class)
        .run(ctx -> assertTheProjectionIsOnTheBus(ctx.getBean(VirtualThreadCommandBus.class)));
  }

  @Test
  void aProjectionThatInjectsALazyBusRunsOnTheBus() {
    runner
        .withUserConfiguration(InjectsALazyBus.class)
        .run(ctx -> assertTheProjectionIsOnTheBus(ctx.getBean(VirtualThreadCommandBus.class)));
  }

  @Test
  void aProjectionDeclaredAsProjectionThatInjectsTheBusRefusesTheStart() {
    // The definition's type is Projection: the mode shows only once the bean exists.
    runner
        .withUserConfiguration(DeclaredAsProjection.class)
        .run(
            ctx ->
                assertThat(ctx)
                    .getFailure()
                    .hasStackTraceContaining("'cycle_inline'")
                    .hasStackTraceContaining("CommandBus"));
  }

  @Test
  void theStartIsRefusedWhenTheBusIsCreatedBeforeAProjectionDeclaredAsProjection() {
    runner
        .withUserConfiguration(BusFirstDeclaredAsProjection.class)
        .run(
            ctx ->
                assertThat(ctx)
                    .getFailure()
                    .hasStackTraceContaining("'cycle_inline'")
                    .hasStackTraceContaining("CommandBus"));
  }

  @Test
  void aDisabledProjectionThatInjectsTheBusStarts() {
    runner
        .withUserConfiguration(InjectsTheBus.class)
        .withPropertyValues("streamrune.projections.cycle_inline.enabled=false")
        .run(ctx -> assertThat(ctx).hasNotFailed());
  }

  @Test
  void aContinuousProjectionThatInjectsTheBusStartsOnItsRunner() {
    runner
        .withUserConfiguration(ContinuousInjectsTheBus.class)
        .withBean(
            org.streamrune.core.projection.ReadModelStore.class,
            InlineProjectionCommandBusCycleTest::memoryDefaultStore)
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              // The runner exists only when it discovered a CONTINUOUS projection: this one.
              assertThat(
                      ctx.getBeanProvider(org.streamrune.runtime.MultiProjectionRunner.class)
                          .getIfAvailable())
                  .isNotNull();
            });
  }

  @Test
  void aContinuousProjectionThatInjectsItsRunnerRefusesTheStart() {
    runner
        .withUserConfiguration(ContinuousInjectsItsRunner.class)
        .run(
            ctx ->
                assertRefusedNaming(
                    ctx,
                    "Projection 'cycle_continuous' (CONTINUOUS) needs a projection runner",
                    "ObjectProvider<MultiProjectionRunner>"));
  }

  @Test
  void aScheduledProjectionThatInjectsItsRunnerRefusesTheStart() {
    runner
        .withUserConfiguration(ScheduledInjectsItsRunner.class)
        .run(
            ctx ->
                assertRefusedNaming(
                    ctx,
                    "Projection 'cycle_scheduled' (SCHEDULED) needs a projection runner",
                    "ObjectProvider<ScheduledProjectionRunner>"));
  }

  @Test
  void aFactoryBeanWhoseProjectionInjectsTheBusRefusesTheStart() {
    runner
        .withUserConfiguration(FactoryBeanProjection.class)
        .run(ctx -> assertRefusedNaming(ctx, "'cycle_inline'", "CommandBus"));
  }

  @Test
  void aContinuousProjectionDeclaredAsProjectionThatInjectsTheBusStarts() {
    runner
        .withUserConfiguration(ContinuousDeclaredAsProjection.class)
        .withBean(
            org.streamrune.core.projection.ReadModelStore.class,
            InlineProjectionCommandBusCycleTest::memoryDefaultStore)
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              assertThat(
                      ctx.getBeanProvider(org.streamrune.runtime.MultiProjectionRunner.class)
                          .getIfAvailable())
                  .isNotNull();
            });
  }

  @Test
  void theRefusalIsTheRootCauseAndCarriesTheContainersFailureSuppressed() {
    // As the root cause, the refusal is what Spring Boot prints: its analysis of a circular
    // reference would claim a BeanCurrentlyInCreationException there.
    runner
        .withUserConfiguration(BusFirst.class)
        .run(
            ctx -> {
              Throwable root = ctx.getStartupFailure();
              while (root.getCause() != null) {
                root = root.getCause();
              }
              assertThat(root)
                  .isInstanceOf(IllegalStateException.class)
                  .hasMessageContaining("'cycle_inline' (INLINE) needs CommandBus");
              assertThat(root.getSuppressed())
                  .singleElement()
                  .isInstanceOf(org.springframework.beans.factory.BeanCreationException.class);
            });
  }

  @Test
  void aProjectionLeftOutOfSeveralDiscoveriesIsRefusedForEach() {
    // The routes discover CONTINUOUS and SCHEDULED projections while the runner is built: the
    // projection is left out of both, and refused as the CONTINUOUS one it is.
    runner
        .withUserConfiguration(ContinuousDeclaredAsProjectionInjectsItsRunner.class)
        .withBean(
            org.streamrune.core.projection.ReadModelStore.class,
            InlineProjectionCommandBusCycleTest::memoryDefaultStore)
        .run(
            ctx ->
                assertRefusedNaming(
                    ctx, "Projection 'cycle_continuous' (CONTINUOUS) needs a projection runner"));
  }

  @Test
  void theRefusalCarriesTheFailureOfTheDiscoveryOfItsMode() {
    // Left out of the inline discovery (it needs the bus) and of the runner's (it needs the
    // runner): refused as the CONTINUOUS projection it is, with the runner discovery's failure.
    runner
        .withUserConfiguration(BusUser.class, ContinuousNeedsTheBusAndItsRunner.class)
        .withBean(
            org.streamrune.core.projection.ReadModelStore.class,
            InlineProjectionCommandBusCycleTest::memoryDefaultStore)
        .run(
            ctx -> {
              Throwable root = ctx.getStartupFailure();
              while (root.getCause() != null) {
                root = root.getCause();
              }
              assertThat(root)
                  .hasMessageContaining(
                      "'cycle_continuous' (CONTINUOUS) needs a projection runner");
              assertThat(root.getSuppressed())
                  .singleElement()
                  .satisfies(
                      failure ->
                          assertThat(
                                  ((org.springframework.beans.factory.BeanCreationException)
                                          failure)
                                      .getMostSpecificCause())
                              .isInstanceOf(
                                  org.springframework.beans.factory.BeanCurrentlyInCreationException
                                      .class)
                              // Not the inline discovery's: the bus it needs, legally.
                              .hasMessageNotContaining("virtualThreadCommandBus"));
            });
  }

  @Test
  void withoutTheAutoConfigurationTheStartupCountIsZero() {
    new ApplicationContextRunner()
        .withBean(
            "streamRuneMultiProjectionRunner",
            org.streamrune.runtime.MultiProjectionRunner.class,
            () -> mock(org.streamrune.runtime.MultiProjectionRunner.class))
        .run(ctx -> assertThat(ProjectionAutoConfig.runningProjectionCount(ctx)).isZero());
  }

  /** The start was refused, and its failure's messages carry every fragment. */
  private static void assertRefusedNaming(
      org.springframework.boot.test.context.assertj.AssertableApplicationContext ctx,
      String... fragments) {
    var failure = assertThat(ctx).getFailure();
    for (String fragment : fragments) {
      failure.hasStackTraceContaining(fragment);
    }
  }

  @Test
  void aProjectionBeanMethodThatReturnsNullStarts() {
    runner.withUserConfiguration(NullProjection.class).run(ctx -> assertThat(ctx).hasNotFailed());
  }

  /** An in-memory store under the default store's name: the DataSource here is a mock. */
  private static org.streamrune.core.projection.ReadModelStore memoryDefaultStore() {
    var repository = new org.streamrune.test.InMemoryProjectionRepository();
    return org.streamrune.core.projection.ReadModelStore.of(
        "postgres", repository, repository, repository);
  }

  private static void assertTheProjectionIsOnTheBus(VirtualThreadCommandBus bus) {
    assertThat(bus.interceptors())
        .as("the inline interceptor carries the projection into the bus")
        .hasAtLeastOneElementOfType(InlineProjectionInterceptor.class);
  }

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class BusDependentProjection implements Projection {
    BusDependentProjection(Object dependency) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @ProjectionConfig(
      name = "cycle_continuous",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class ContinuousBusProjection implements Projection {
    ContinuousBusProjection(CommandBus bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  record CommandService(CommandBus bus) {}

  record BusUser(CommandBus bus) {}

  @Configuration(proxyBeanMethods = false)
  static class InjectsTheBus {
    @Bean
    BusDependentProjection cycleInline(CommandBus bus) {
      return new BusDependentProjection(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class DeclaredAsProjection {
    @Bean
    Projection cycleInline(CommandBus bus) {
      return new BusDependentProjection(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class BusFirstDeclaredAsProjection {
    @Bean
    BusUser busUser(CommandBus bus) {
      return new BusUser(bus);
    }

    @Bean
    Projection cycleInline(CommandBus bus) {
      return new BusDependentProjection(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ContinuousInjectsTheBus {
    @Bean
    ContinuousBusProjection cycleContinuous(CommandBus bus) {
      return new ContinuousBusProjection(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ContinuousInjectsItsRunner {
    @Bean
    ContinuousBusProjection cycleContinuous(org.streamrune.runtime.MultiProjectionRunner runner) {
      return new ContinuousBusProjection(null);
    }
  }

  @ProjectionConfig(
      name = "cycle_scheduled",
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "0 0 * * * *",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class ScheduledRunnerProjection implements Projection {
    ScheduledRunnerProjection(Object runner) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @Configuration(proxyBeanMethods = false)
  static class ScheduledInjectsItsRunner {
    @Bean
    ScheduledRunnerProjection cycleScheduled(
        org.streamrune.runtime.ScheduledProjectionRunner runner) {
      return new ScheduledRunnerProjection(runner);
    }
  }

  /** A FactoryBean whose product, an INLINE projection, needs the bus. */
  static class BusProjectionFactoryBean
      implements org.springframework.beans.factory.FactoryBean<Projection> {
    private final ObjectProvider<CommandBus> bus;

    BusProjectionFactoryBean(ObjectProvider<CommandBus> bus) {
      this.bus = bus;
    }

    @Override
    public Projection getObject() {
      return new BusDependentProjection(bus.getObject());
    }

    @Override
    public Class<?> getObjectType() {
      return Projection.class;
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class FactoryBeanProjection {
    @Bean
    BusProjectionFactoryBean cycleInline(ObjectProvider<CommandBus> bus) {
      return new BusProjectionFactoryBean(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ContinuousDeclaredAsProjection {
    @Bean
    Projection cycleContinuous(CommandBus bus) {
      return new ContinuousBusProjection(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ContinuousDeclaredAsProjectionInjectsItsRunner {
    @Bean
    Projection cycleContinuous(org.streamrune.runtime.MultiProjectionRunner runner) {
      return new ContinuousBusProjection(null);
    }

    @Bean
    AnotherContinuousProjection anotherContinuous() {
      return new AnotherContinuousProjection();
    }
  }

  @ProjectionConfig(
      name = "another_continuous",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class AnotherContinuousProjection extends ContinuousBusProjection {
    AnotherContinuousProjection() {
      super(null);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ContinuousNeedsTheBusAndItsRunner {
    @Bean
    Projection cycleContinuous(
        CommandBus bus, org.streamrune.runtime.MultiProjectionRunner runner) {
      return new ContinuousBusProjection(bus);
    }

    @Bean
    AnotherContinuousProjection anotherContinuous() {
      return new AnotherContinuousProjection();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class NullProjection {
    @Bean
    BusDependentProjection absentProjection() {
      return null;
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ReachesTheBusThroughAService {
    @Bean
    CommandService commandService(CommandBus bus) {
      return new CommandService(bus);
    }

    @Bean
    BusDependentProjection cycleInline(CommandService service) {
      return new BusDependentProjection(service);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class BusFirst {
    @Bean
    BusUser busUser(CommandBus bus) {
      return new BusUser(bus);
    }

    @Bean
    BusDependentProjection cycleInline(CommandBus bus) {
      return new BusDependentProjection(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ResolvesTheBusLater {
    @Bean
    BusDependentProjection cycleInline(ObjectProvider<CommandBus> bus) {
      return new BusDependentProjection(bus);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class InjectsALazyBus {
    @Bean
    BusDependentProjection cycleInline(@Lazy CommandBus bus) {
      return new BusDependentProjection(bus);
    }
  }
}
