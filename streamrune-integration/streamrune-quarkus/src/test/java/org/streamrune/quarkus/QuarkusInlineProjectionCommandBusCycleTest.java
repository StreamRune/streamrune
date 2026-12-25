package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.runtime.InlineProjectionInterceptor;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryProjectionRepository;

/**
 * An {@code INLINE} projection runs in the command bus, so a projection bean that needs the bus to
 * be created closes a cycle: the bus needs its inline interceptor, the interceptor needs the
 * projection, the projection needs the bus. Arc does not follow it across the producers, so the
 * integration detects it: the start is refused with a message that names the projection and the way
 * out; a normal-scoped projection, whose client proxy creates it when it is first used, or one that
 * injects {@code Instance<CommandBus>}, runs on the bus. A projection of another mode that injects
 * the bus is not created while the bus is built, and runs on its runner.
 *
 * <p>Boots a REAL Arc container ({@link RealArcTestContainer}): the cycle runs through Arc's own
 * bean creation.
 */
class QuarkusInlineProjectionCommandBusCycleTest {

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  @Singleton
  public static class SingletonBusProjection implements Projection {
    @Inject
    public SingletonBusProjection(CommandBus bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  @ApplicationScoped
  public static class ScopedBusProjection implements Projection {
    /** The constructor of the client proxy's superclass. */
    protected ScopedBusProjection() {}

    @Inject
    public ScopedBusProjection(CommandBus bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  @Singleton
  public static class LaterBusProjection implements Projection {
    @Inject
    public LaterBusProjection(Instance<CommandBus> bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  @jakarta.enterprise.context.Dependent
  public static class DependentBusProjection implements Projection {
    @Inject
    public DependentBusProjection(CommandBus bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** An application bean that injects the bus, between the projection and the bus. */
  @Singleton
  public static class CommandService {
    @Inject
    public CommandService(CommandBus bus) {}
  }

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  @Singleton
  public static class IndirectBusProjection implements Projection {
    @Inject
    public IndirectBusProjection(CommandService service) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static class UndeclaredProjection implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** Declares an INLINE projection by a producer whose type is {@code Projection}. */
  @ApplicationScoped
  public static class UndeclaredProjectionProducer {
    @Produces
    @Singleton
    public Projection cycleInline(CommandBus bus) {
      return new UndeclaredProjection();
    }
  }

  @ProjectionConfig(
      name = "cycle_continuous",
      deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
  @Singleton
  public static class ContinuousBusProjection implements Projection {
    @Inject
    public ContinuousBusProjection(CommandBus bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}

    @Override
    public void process(
        List<EventEnvelope> batch,
        org.streamrune.core.projection.ProjectionRepository repository) {}

    @Override
    public boolean writesThroughRepository() {
      return true;
    }
  }

  /**
   * MicroProfile Config for the producer, which raw Arc does not wire, and an in-memory read-model
   * store named {@code postgres} that replaces the default store: the {@code DataSource} here is a
   * mock the default store cannot be created on.
   */
  @ApplicationScoped
  public static class ConfigBeans {
    @Produces
    @Singleton
    public org.eclipse.microprofile.config.Config config() {
      return new io.smallrye.config.SmallRyeConfigBuilder().addDefaultSources().build();
    }

    @Produces
    @Singleton
    public ReadModelStore memoryStore() {
      var repository = new InMemoryProjectionRepository();
      return ReadModelStore.of("postgres", repository, repository, repository);
    }
  }

  private static RealArcTestContainer boot(Class<?>... applicationBeans) throws Exception {
    var beans =
        new java.util.ArrayList<Class<?>>(
            List.of(
                StreamRuneProducers.class,
                ProjectionProducer.class,
                FrameworkRunners.class,
                QuarkusBeanWiringTest.ApplicationInfrastructure.class,
                QuarkusBeanWiringTest.ApplicationEventStoreOverride.class,
                ConfigBeans.class));
    beans.addAll(List.of(applicationBeans));
    return RealArcTestContainer.boot(beans);
  }

  @Test
  void aSingletonProjectionThatInjectsTheBusRefusesTheBus_whenTheBusIsCreatedFirst()
      throws Exception {
    try (var arc = boot(SingletonBusProjection.class)) {
      Throwable failure =
          assertThrows(
              RuntimeException.class,
              () -> arc.container().instance(VirtualThreadCommandBus.class).get());

      assertRefusal(failure);
    }
  }

  @Test
  void theProjectionCreatedFirstIsRefusedToo() throws Exception {
    try (var arc = boot(SingletonBusProjection.class)) {
      Throwable failure =
          assertThrows(
              RuntimeException.class,
              () -> arc.container().instance(SingletonBusProjection.class).get());

      assertRefusal(failure);
    }
  }

  @Test
  void aDependentProjectionThatInjectsTheBusRefusesTheBus() throws Exception {
    try (var arc = boot(DependentBusProjection.class)) {
      assertRefusal(
          assertThrows(
              RuntimeException.class,
              () -> arc.container().instance(VirtualThreadCommandBus.class).get()));
    }
  }

  @Test
  void aProjectionThatReachesTheBusThroughAnotherBeanRefusesTheBus() throws Exception {
    try (var arc = boot(CommandService.class, IndirectBusProjection.class)) {
      assertRefusal(
          assertThrows(
              RuntimeException.class,
              () -> arc.container().instance(VirtualThreadCommandBus.class).get()));
    }
  }

  @Test
  void aProjectionWhoseDeclaredTypeHidesItsModeIsRefusedNamingItsProducer() throws Exception {
    try (var arc = boot(UndeclaredProjectionProducer.class)) {
      String messages =
          messages(
              assertThrows(
                  RuntimeException.class,
                  () -> arc.container().instance(VirtualThreadCommandBus.class).get()));

      assertTrue(
          messages.contains(
                  "The projection bean of type 'org.streamrune.core.projection.Projection'"
                      + " declared by '"
                      + UndeclaredProjectionProducer.class.getName()
                      + "'")
              && messages.contains("inject Instance<CommandBus>")
              && !messages.contains("@ApplicationScoped"),
          () -> "expected the hidden-type refusal, got: " + messages);
    }
  }

  @Test
  void aDisabledProjectionThatInjectsTheBusIsNotCreated() throws Exception {
    System.setProperty("streamrune.projections.cycle_inline.enabled", "false");
    try (var arc = boot(SingletonBusProjection.class)) {
      assertFalse(hasInlineInterceptor(arc), "a disabled INLINE projection: no interceptor");
    } finally {
      System.clearProperty("streamrune.projections.cycle_inline.enabled");
    }
  }

  @Test
  void aNormalScopedProjectionThatInjectsTheBusRunsOnTheBus() throws Exception {
    try (var arc = boot(ScopedBusProjection.class)) {
      assertTrue(hasInlineInterceptor(arc));
    }
  }

  @Test
  void aProjectionThatInjectsInstanceOfTheBusRunsOnTheBus() throws Exception {
    try (var arc = boot(LaterBusProjection.class)) {
      assertTrue(hasInlineInterceptor(arc));
    }
  }

  @Test
  void aContinuousProjectionThatInjectsTheBusRunsOnItsRunner() throws Exception {
    try (var arc = boot(ContinuousBusProjection.class)) {
      assertFalse(hasInlineInterceptor(arc), "no INLINE projection: no inline interceptor");
      assertInstanceOf(
          MultiProjectionRunner.class,
          arc.container()
              .instance(
                  MultiProjectionRunner.class,
                  jakarta.enterprise.inject.literal.NamedLiteral.of(
                      ProjectionProducer.FRAMEWORK_MULTI_RUNNER))
              .get());
    }
  }

  private static boolean hasInlineInterceptor(RealArcTestContainer arc) {
    return arc.container().instance(VirtualThreadCommandBus.class).get().interceptors().stream()
        .anyMatch(InlineProjectionInterceptor.class::isInstance);
  }

  private static void assertRefusal(Throwable failure) {
    String messages = messages(failure);
    assertTrue(
        messages.contains("Projection 'cycle_inline' (INLINE) needs CommandBus")
            && messages.contains("@ApplicationScoped")
            && messages.contains("Instance<CommandBus>"),
        () -> "expected the cycle refusal, got: " + messages);
  }

  private static String messages(Throwable failure) {
    StringBuilder all = new StringBuilder();
    for (Throwable t = failure; t != null; t = t.getCause()) {
      all.append(t.getMessage()).append(" | ");
    }
    return all.toString();
  }
}
