package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.literal.NamedLiteral;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.eclipse.microprofile.config.Config;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionRepository;

/**
 * The framework's projection runner on a real Arc container, at the injection points an application
 * may give it: before the framework starts it, around a failed build, beside a runner of the
 * application's own, and from a bean the runner itself needs.
 */
class QuarkusFrameworkRunnerInjectionTest {

  private static final ProjectionName ORDERS = ProjectionName.of("injected_orders");

  static volatile MultiProjectionRunner injectedEarly;
  static final AtomicInteger projectionsDestroyed = new AtomicInteger();
  static final AtomicInteger buildsToFail = new AtomicInteger();

  @BeforeEach
  void reset() {
    injectedEarly = null;
    projectionsDestroyed.set(0);
    buildsToFail.set(0);
  }

  /** An application without a database, whose stores are in memory. */
  @ApplicationScoped
  public static class Infrastructure {
    @Produces
    @Singleton
    public StreamRuneQuarkusProperties properties() {
      return TestProperties.of(
          Map.of("streamrune.subscription.single-active-consumer.enabled", "false"));
    }

    @Produces
    @Singleton
    public DataSource dataSource() {
      return new QuarkusIntegrationWiringContractTest.NoDatabase();
    }

    @Produces
    @Singleton
    public Config config() {
      return TestProperties.config(Map.of());
    }

    @Produces
    @Singleton
    public EventStore eventStore() {
      return new InMemoryEventStore(SimpleEventTypeRegistry.builder().build());
    }

    @Produces
    @Singleton
    public OffsetStore offsetStore() {
      return new InMemoryOffsetStore();
    }
  }

  /** Replaces the default read-model store, which would be built on the database. */
  @ApplicationScoped
  public static class InMemoryReadModelStore {
    @Produces
    @Singleton
    public ReadModelStore store() {
      var repository = new InMemoryProjectionRepository();
      return ReadModelStore.of("postgres", repository, repository, repository);
    }
  }

  /** Dependent-scoped, so it lives as long as what it was created for. */
  @Dependent
  @ProjectionConfig(
      name = "injected_orders",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static class OrdersProjection implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}

    @PreDestroy
    public void destroyed() {
      projectionsDestroyed.incrementAndGet();
    }
  }

  /** Is handed the runner before the framework starts it; its parameter dies with the call. */
  @ApplicationScoped
  public static class EarlyObserver {
    public void onStart(
        @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event,
        MultiProjectionRunner runner) {
      injectedEarly = runner;
    }
  }

  @Test
  void aRunnerInjectedBeforeTheFrameworkStartsItIsTheOneItStarts() throws Exception {
    try (var arc = boot(OrdersProjection.class, EarlyObserver.class)) {
      fire(arc, new StartupEvent());

      assertThat(injectedEarly).isNotNull().isSameAs(started(arc));
      assertThat(runner(arc)).isSameAs(started(arc));
      assertThatThrownBy(() -> injectedEarly.reset(ORDERS))
          .isInstanceOf(IllegalStateException.class);
      assertThat(projectionsDestroyed)
          .as("the running projections outlive the observer call that first asked for the runner")
          .hasValue(0);
    }
  }

  /** Releasing an injection point ends neither the runner nor what it uses. */
  @Test
  void destroyingAnInjectedRunnerLeavesTheRunningOneAlone() throws Exception {
    try (var arc = boot(OrdersProjection.class)) {
      fire(arc, new StartupEvent());
      var handle =
          arc.container()
              .instance(
                  MultiProjectionRunner.class,
                  NamedLiteral.of(ProjectionProducer.FRAMEWORK_MULTI_RUNNER));
      assertThat(handle.get()).isSameAs(started(arc));

      handle.destroy();

      assertThat(projectionsDestroyed).hasValue(0);
      assertThatThrownBy(() -> started(arc).start()).isInstanceOf(IllegalStateException.class);
    }
  }

  /** The stop of one container ends its runner; the next one in the JVM builds its own. */
  @Test
  void aRestartBuildsARunnerOfItsOwn() throws Exception {
    MultiProjectionRunner first;
    try (var arc = boot(OrdersProjection.class)) {
      fire(arc, new StartupEvent());
      first = started(arc);
      fire(arc, new ShutdownEvent());
      // Stopped: a reset, which a started runner refuses, is accepted.
      first.reset(ORDERS);
    }
    try (var arc = boot(OrdersProjection.class)) {
      fire(arc, new StartupEvent());
      assertThat(started(arc)).isNotNull().isNotSameAs(first);
      assertThatThrownBy(() -> runner(arc).reset(ORDERS)).isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void withoutAProjectionEveryInjectionPointGetsNull() throws Exception {
    try (var arc = boot()) {
      fire(arc, new StartupEvent());

      assertThat(started(arc)).isNull();
      assertThat(runner(arc)).isNull();
      assertThat(
              arc.container()
                  .instance(
                      ScheduledProjectionRunner.class,
                      NamedLiteral.of(ProjectionProducer.FRAMEWORK_SCHEDULED_RUNNER))
                  .get())
          .isNull();
    }
  }

  /** A bean the runner needs, whose creation fails while {@link #buildsToFail} says so. */
  @ApplicationScoped
  public static class FailingClassifier {
    @Produces
    @Dependent
    public ProjectionErrorClassifier classifier() {
      if (buildsToFail.getAndDecrement() > 0) {
        throw new IllegalStateException("the classifier is not ready");
      }
      return ProjectionErrorClassifier.DEFAULT;
    }
  }

  @Test
  void aFailedBuildIsNotKept() throws Exception {
    buildsToFail.set(1);
    try (var arc = boot(OrdersProjection.class, FailingClassifier.class)) {
      assertThatThrownBy(() -> runner(arc)).hasStackTraceContaining("the classifier is not ready");

      fire(arc, new StartupEvent());

      assertThat(started(arc)).isNotNull().isSameAs(runner(arc));
    }
  }

  /** Needs the runner to be created, as the runner needs it. */
  @Dependent
  @ProjectionConfig(
      name = "self_rebuilding",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static class ProjectionThatInjectsItsRunner implements Projection {
    @Inject public MultiProjectionRunner runner;

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** The same, looking the runner up when it uses it. */
  @Dependent
  @ProjectionConfig(
      name = "self_rebuilding",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static class ProjectionThatLooksItsRunnerUp implements Projection {
    @Inject public Instance<MultiProjectionRunner> runner;

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @Test
  void aProjectionThatInjectsItsOwnRunnerRefusesTheStartWithTheWayOut() throws Exception {
    try (var arc = boot(ProjectionThatInjectsItsRunner.class)) {
      assertThatThrownBy(() -> fire(arc, new StartupEvent()))
          .hasStackTraceContaining("MultiProjectionRunner needs a bean that itself injects")
          .hasStackTraceContaining("Instance<MultiProjectionRunner>");
    }
    try (var arc = boot(ProjectionThatLooksItsRunnerUp.class)) {
      fire(arc, new StartupEvent());
      assertThat(started(arc)).isNotNull();
    }
  }

  /** The application's own runner, unqualified, as an application declares one. */
  @ApplicationScoped
  public static class ApplicationRunner {
    @Produces
    @Singleton
    public MultiProjectionRunner applicationRunner(EventStore events, OffsetStore offsets) {
      var checkpoints = new InMemoryProjectionRepository();
      return MultiProjectionRunner.builder()
          .eventStore(events)
          .offsetStore(checkpoints)
          .atomicProcessor(checkpoints)
          .register(
              ProjectionName.of("own"),
              new OrdersProjection(),
              ProjectionErrorStrategy.HALT,
              ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
          .build();
    }
  }

  @Test
  void theApplicationsOwnRunnerIsTheInjectedOneAndTheFrameworkStartsNone() throws Exception {
    try (var arc = boot(OrdersProjection.class, ApplicationRunner.class)) {
      fire(arc, new StartupEvent());

      assertThat(started(arc)).isNull();
      MultiProjectionRunner own = arc.container().instance(MultiProjectionRunner.class).get();
      assertThat(own.status()).containsOnlyKeys(ProjectionName.of("own"));
      // Asked for by its name, the framework's runner is one object too, and not started.
      assertThat(runner(arc)).isSameAs(runner(arc)).isNotSameAs(own);
      runner(arc).reset(ORDERS);
    }
  }

  private static RealArcTestContainer boot(Class<?>... application) throws Exception {
    List<Class<?>> beans =
        new ArrayList<>(
            List.of(
                StreamRuneProducers.class,
                ProjectionProducer.class,
                FrameworkRunners.class,
                StreamRuneLifecycle.class,
                Infrastructure.class,
                InMemoryReadModelStore.class));
    beans.addAll(List.of(application));
    return RealArcTestContainer.boot(beans);
  }

  private static <E> void fire(RealArcTestContainer arc, E event) {
    @SuppressWarnings("unchecked")
    Class<E> type = (Class<E>) event.getClass();
    arc.container().beanManager().getEvent().select(type).fire(event);
  }

  private static MultiProjectionRunner started(RealArcTestContainer arc) {
    return arc.container().instance(StreamRuneLifecycle.class).get().multiProjectionRunner();
  }

  private static MultiProjectionRunner runner(RealArcTestContainer arc) {
    return arc.container()
        .instance(
            MultiProjectionRunner.class, NamedLiteral.of(ProjectionProducer.FRAMEWORK_MULTI_RUNNER))
        .get();
  }
}
