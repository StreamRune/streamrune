package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.arc.ClientProxy;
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
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.eclipse.microprofile.config.Config;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DeadLetterQueue;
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
  static volatile ScheduledProjectionRunner scheduledEarly;
  static final AtomicInteger projectionsDestroyed = new AtomicInteger();
  static final AtomicInteger buildsToFail = new AtomicInteger();

  @BeforeEach
  void reset() {
    injectedEarly = null;
    scheduledEarly = null;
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
      assertThat(runner(arc))
          .as("a second runner over the same projections, whatever way it is asked for")
          .isNull();
    }
  }

  @Dependent
  @ProjectionConfig(
      name = "injected_report",
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "0 0 0 1 1 *",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static class ReportProjection implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** Starts two injected runners itself, before the framework's observer. */
  @ApplicationScoped
  public static class EarlyStarter {
    public void onStart(
        @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event,
        MultiProjectionRunner runner,
        ScheduledProjectionRunner scheduledRunner) {
      injectedEarly = runner;
      scheduledEarly = scheduledRunner;
      runner.start();
      scheduledRunner.start();
    }
  }

  @Test
  void aRunnerTheApplicationStartedFirstRefusesTheStartAndSaysWhoseCallToRemove() throws Exception {
    try (var arc = boot(OrdersProjection.class, ReportProjection.class, EarlyStarter.class)) {
      assertThatThrownBy(() -> fire(arc, new StartupEvent()))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("The application started the framework's MultiProjectionRunner")
          .hasMessageContaining("Remove the application's call to start()")
          .hasRootCauseMessage("MultiProjectionRunner already started");
    }
    // The refused start's container stopped both runners the application had started, the one that
    // refused the start and the one the framework had yet to start: a reset is accepted.
    injectedEarly.reset(ORDERS);
    scheduledEarly.reset(ProjectionName.of("injected_report"));
  }

  /** Its queue is needed by the last runners the framework builds, and cannot be created. */
  @ApplicationScoped
  public static class FailingDeadLetterQueue {
    @Produces
    @Singleton
    public DeadLetterQueue queue() {
      throw new IllegalStateException("the queue is not there");
    }
  }

  @Test
  void aRunnerThatCannotBeBuiltRefusesTheStartBeforeAnyRunnerHasStarted() throws Exception {
    try (var arc =
        boot(OrdersProjection.class, EarlyObserver.class, FailingDeadLetterQueue.class)) {
      assertThatThrownBy(() -> fire(arc, new StartupEvent()))
          .hasStackTraceContaining("the queue is not there");

      // Not started: a reset, which a started runner refuses, is accepted.
      injectedEarly.reset(ORDERS);
    }
  }

  static volatile CountDownLatch beanBeingCreated;
  static volatile CountDownLatch runnerBeingBuilt;

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(30, TimeUnit.SECONDS)) {
        throw new IllegalStateException("the other thread did not get there");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /** The runner needs it, and it asks for the runner while the container creates it. */
  @Singleton
  public static class CrossedBean {
    @Inject
    public CrossedBean(
        @Named(ProjectionProducer.FRAMEWORK_SCHEDULED_RUNNER)
            Instance<ScheduledProjectionRunner> runner) {
      beanBeingCreated.countDown();
      await(runnerBeingBuilt);
      runner.get();
    }
  }

  @Dependent
  @ProjectionConfig(
      name = "crossed",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static class CrossedProjection implements Projection {
    @Inject
    public CrossedProjection(Instance<CrossedBean> bean) {
      runnerBeingBuilt.countDown();
      // Held by the other thread, which waits for the runner this one builds.
      bean.get();
    }

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * One thread builds a runner and waits for the container to finish a bean; the other creates that
   * bean and waits for a runner. The container's lock on the bean takes part, so it takes more than
   * one lock for all runners to end this.
   */
  @Test
  void crossedInjectionsOnTwoThreadsDoNotWaitForEver() throws Exception {
    beanBeingCreated = new CountDownLatch(1);
    runnerBeingBuilt = new CountDownLatch(1);
    try (var arc = boot(CrossedProjection.class, CrossedBean.class);
        var threads = Executors.newVirtualThreadPerTaskExecutor()) {
      var runners = ClientProxy.unwrap(arc.container().instance(FrameworkRunners.class).get());
      runners.buildWait = Duration.ofMillis(300);
      Future<?> bean = threads.submit(() -> arc.container().instance(CrossedBean.class).get());
      await(beanBeingCreated);
      Future<?> build = threads.submit(() -> runner(arc));

      assertThatThrownBy(() -> bean.get(30, TimeUnit.SECONDS))
          .hasStackTraceContaining("another thread has been building a background runner")
          .hasStackTraceContaining("the lookup succeeds once it has finished")
          .hasStackTraceContaining("Instance<ScheduledProjectionRunner>");
      // Released, the build creates the bean on its own thread, where the runner is at hand.
      assertThat(build.get(30, TimeUnit.SECONDS)).isNotNull();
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
