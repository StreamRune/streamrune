package org.streamrune.quarkus;

import io.quarkus.arc.DefaultBean;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.eclipse.microprofile.config.Config;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.integration.ProjectionRoutes;
import org.streamrune.postgres.PostgresCommandInbox;
import org.streamrune.postgres.PostgresSagaDeadLetterStore;
import org.streamrune.runtime.BackgroundRelayHealthContributor;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.InboxRetentionSweeper;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.OutboxRetentionSweeper;
import org.streamrune.runtime.SagaDeadLetterRetentionSweeper;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * The background runners of the framework as beans: one of each type in a container, whoever asks
 * for it. The runner an application injects is the one {@link StreamRuneLifecycle} starts and
 * stops.
 *
 * <p>Each producer method is dependent-scoped, because only a dependent bean may be {@code null},
 * the answer when a runner has nothing to do ({@link ProjectionProducer} and {@link
 * StreamRuneProducers} decide that, and build the runner) and when the application declares its own
 * bean of the type: the framework's would then be a second runner over the same work. It answers
 * every injection point with the one object the first call built, {@code null} included. A build
 * that throws is not kept: the next caller builds again. The runners are fields of this
 * application-scoped bean, so a container started later in the same JVM builds its own.
 *
 * <p>What a runner uses is looked up through the {@link Instance}s of this bean, not through
 * parameters of the producer methods: a dependent bean it is given, a projection for example, then
 * lives as long as the application. Through a parameter it would belong to the injection point that
 * asked first, and be destroyed with it while the runner runs.
 *
 * @hidden
 */
@Internal
@ApplicationScoped
public class FrameworkRunners {

  private final ProjectionProducer projectionProducer;
  private final StreamRuneProducers producers;
  private final StreamRuneQuarkusProperties properties;
  private final Instance<Config> config;
  private final Instance<Projection> projections;
  private final Instance<EventStore> eventStore;
  private final Instance<ProjectionRoutes> projectionRoutes;
  private final Instance<ProjectionDeadLetterStore> projectionDeadLetterStore;
  private final Instance<ProjectionErrorClassifier> projectionErrorClassifier;
  private final Instance<SubscriptionHealthContributor> subscriptionHealth;
  private final Instance<SubscriptionLeadership> leadership;
  private final Instance<AppendSignal> appendSignal;
  private final Instance<StreamRuneMetrics> metrics;
  private final Instance<StreamRuneTracing> tracing;
  private final Instance<BackgroundRelayHealthContributor> relayHealth;
  private final Instance<OutboxStore> outboxStore;
  private final Instance<OutboxPublisher> outboxPublisher;
  private final Instance<BackendStores> backendStores;
  private final Instance<PostgresCommandInbox> applicationInbox;
  private final Instance<PostgresSagaDeadLetterStore> applicationSagaDeadLetterStore;
  private final Instance<DeadLetterQueue> deadLetterQueue;
  private final Instance<CommandBus> commandBus;
  private final Instance<VirtualThreadCommandBus> commandBuses;
  private final Instance<CommandTypeRegistry> commandTypeRegistries;
  private final Instance<CryptoEngine> cryptoEngine;
  private final BeanManager beanManager;

  /**
   * How long a caller waits for another thread's build: longer than a build that creates the event
   * store and its schema takes. Not private, so that a test need not wait as long.
   */
  volatile Duration buildWait = Duration.ofMinutes(1);

  /**
   * One lock for the eight runners. A build creates beans of the application, and one of them may
   * inject another runner: with a lock for each runner, two threads could each hold what the other
   * needs. The wait is bounded because the container holds locks of its own while it creates a
   * bean: a thread that is creating a bean and asks for a runner in it may hold what the thread
   * that builds a runner waits for.
   */
  private final ReentrantLock buildLock = new ReentrantLock();

  private final Once<MultiProjectionRunner> multiProjectionRunner =
      new Once<>(MultiProjectionRunner.class, ProjectionProducer.FRAMEWORK_MULTI_RUNNER);
  private final Once<ScheduledProjectionRunner> scheduledProjectionRunner =
      new Once<>(ScheduledProjectionRunner.class, ProjectionProducer.FRAMEWORK_SCHEDULED_RUNNER);
  private final Once<OutboxPoller> outboxPoller =
      new Once<>(OutboxPoller.class, StreamRuneProducers.FRAMEWORK_OUTBOX_POLLER);
  private final Once<OutboxRetentionSweeper> outboxRetentionSweeper =
      new Once<>(
          OutboxRetentionSweeper.class, StreamRuneProducers.FRAMEWORK_OUTBOX_RETENTION_SWEEPER);
  private final Once<InboxRetentionSweeper> inboxRetentionSweeper =
      new Once<>(
          InboxRetentionSweeper.class, StreamRuneProducers.FRAMEWORK_INBOX_RETENTION_SWEEPER);
  private final Once<SagaDeadLetterRetentionSweeper> sagaDeadLetterRetentionSweeper =
      new Once<>(
          SagaDeadLetterRetentionSweeper.class,
          StreamRuneProducers.FRAMEWORK_SAGA_DEAD_LETTER_RETENTION_SWEEPER);
  private final Once<DeadLetterRetentionSweeper> deadLetterRetentionSweeper =
      new Once<>(
          DeadLetterRetentionSweeper.class,
          StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETENTION_SWEEPER);
  private final Once<DeadLetterRetryRunner> deadLetterRetryRunner =
      new Once<>(
          DeadLetterRetryRunner.class, StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETRY_RUNNER);

  @Inject
  public FrameworkRunners(
      ProjectionProducer projectionProducer,
      StreamRuneProducers producers,
      StreamRuneQuarkusProperties properties,
      Instance<Config> config,
      Instance<Projection> projections,
      Instance<EventStore> eventStore,
      Instance<ProjectionRoutes> projectionRoutes,
      Instance<ProjectionDeadLetterStore> projectionDeadLetterStore,
      Instance<ProjectionErrorClassifier> projectionErrorClassifier,
      Instance<SubscriptionHealthContributor> subscriptionHealth,
      Instance<SubscriptionLeadership> leadership,
      Instance<AppendSignal> appendSignal,
      Instance<StreamRuneMetrics> metrics,
      Instance<StreamRuneTracing> tracing,
      Instance<BackgroundRelayHealthContributor> relayHealth,
      Instance<OutboxStore> outboxStore,
      Instance<OutboxPublisher> outboxPublisher,
      Instance<BackendStores> backendStores,
      Instance<PostgresCommandInbox> applicationInbox,
      Instance<PostgresSagaDeadLetterStore> applicationSagaDeadLetterStore,
      Instance<DeadLetterQueue> deadLetterQueue,
      Instance<CommandBus> commandBus,
      @Any Instance<VirtualThreadCommandBus> commandBuses,
      Instance<CommandTypeRegistry> commandTypeRegistries,
      Instance<CryptoEngine> cryptoEngine,
      BeanManager beanManager) {
    this.projectionProducer = projectionProducer;
    this.producers = producers;
    this.properties = properties;
    this.config = config;
    this.projections = projections;
    this.eventStore = eventStore;
    this.projectionRoutes = projectionRoutes;
    this.projectionDeadLetterStore = projectionDeadLetterStore;
    this.projectionErrorClassifier = projectionErrorClassifier;
    this.subscriptionHealth = subscriptionHealth;
    this.leadership = leadership;
    this.appendSignal = appendSignal;
    this.metrics = metrics;
    this.tracing = tracing;
    this.relayHealth = relayHealth;
    this.outboxStore = outboxStore;
    this.outboxPublisher = outboxPublisher;
    this.backendStores = backendStores;
    this.applicationInbox = applicationInbox;
    this.applicationSagaDeadLetterStore = applicationSagaDeadLetterStore;
    this.deadLetterQueue = deadLetterQueue;
    this.commandBus = commandBus;
    this.commandBuses = commandBuses;
    this.commandTypeRegistries = commandTypeRegistries;
    this.cryptoEngine = cryptoEngine;
    this.beanManager = beanManager;
  }

  /**
   * Client-proxy constructor — see {@link StreamRuneConfigValidator#StreamRuneConfigValidator()}
   * for the rationale. Never used for a real instance.
   */
  protected FrameworkRunners() {
    this.projectionProducer = null;
    this.producers = null;
    this.properties = null;
    this.config = null;
    this.projections = null;
    this.eventStore = null;
    this.projectionRoutes = null;
    this.projectionDeadLetterStore = null;
    this.projectionErrorClassifier = null;
    this.subscriptionHealth = null;
    this.leadership = null;
    this.appendSignal = null;
    this.metrics = null;
    this.tracing = null;
    this.relayHealth = null;
    this.outboxStore = null;
    this.outboxPublisher = null;
    this.backendStores = null;
    this.applicationInbox = null;
    this.applicationSagaDeadLetterStore = null;
    this.deadLetterQueue = null;
    this.commandBus = null;
    this.commandBuses = null;
    this.commandTypeRegistries = null;
    this.cryptoEngine = null;
    this.beanManager = null;
  }

  /**
   * The continuous projections' runner; see {@link ProjectionProducer#multiProjectionRunner}.
   *
   * @return the runner of the continuous projections, or {@code null} when there is none to run or
   *     the application declares its own
   */
  @Produces
  @DefaultBean
  @Named(ProjectionProducer.FRAMEWORK_MULTI_RUNNER)
  public MultiProjectionRunner multiProjectionRunner() {
    return multiProjectionRunner.get(
        () ->
            projectionProducer.multiProjectionRunner(
                projections,
                eventStore.get(),
                projectionRoutes,
                projectionDeadLetterStore,
                metrics,
                leadership,
                projectionErrorClassifier,
                subscriptionHealth,
                properties,
                config.get(),
                tracing.get(),
                appendSignal));
  }

  /**
   * The scheduled ones'; see {@link ProjectionProducer#scheduledProjectionRunner}.
   *
   * @return the runner of the scheduled projections, or {@code null} when there is none to run or
   *     the application declares its own
   */
  @Produces
  @DefaultBean
  @Named(ProjectionProducer.FRAMEWORK_SCHEDULED_RUNNER)
  public ScheduledProjectionRunner scheduledProjectionRunner() {
    return scheduledProjectionRunner.get(
        () ->
            projectionProducer.scheduledProjectionRunner(
                projections,
                eventStore.get(),
                projectionRoutes,
                projectionDeadLetterStore,
                metrics,
                leadership,
                projectionErrorClassifier,
                subscriptionHealth,
                config.get(),
                tracing.get()));
  }

  /**
   * The outbox relay; see {@link StreamRuneProducers#outboxPoller}.
   *
   * @return the outbox relay, or {@code null} when the producer builds none or the application
   *     declares its own
   */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_OUTBOX_POLLER)
  public OutboxPoller outboxPoller() {
    return outboxPoller.get(
        () ->
            producers.outboxPoller(
                outboxStore,
                outboxPublisher,
                properties,
                metrics,
                relayHealth,
                tracing.get(),
                appendSignal));
  }

  /**
   * See {@link StreamRuneProducers#outboxRetentionSweeper}.
   *
   * @return the outbox retention sweeper, or {@code null} when the producer builds none or the
   *     application declares its own
   */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_OUTBOX_RETENTION_SWEEPER)
  public OutboxRetentionSweeper outboxRetentionSweeper() {
    return outboxRetentionSweeper.get(
        () -> producers.outboxRetentionSweeper(outboxStore, properties, metrics, relayHealth));
  }

  /**
   * See {@link StreamRuneProducers#inboxRetentionSweeper}.
   *
   * @return the command-inbox retention sweeper, or {@code null} when the producer builds none or
   *     the application declares its own
   */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_INBOX_RETENTION_SWEEPER)
  public InboxRetentionSweeper inboxRetentionSweeper() {
    return inboxRetentionSweeper.get(
        () ->
            producers.inboxRetentionSweeper(
                applicationInbox, backendStores, properties, metrics, relayHealth));
  }

  /**
   * See {@link StreamRuneProducers#sagaDeadLetterRetentionSweeper}.
   *
   * @return the saga dead-letter retention sweeper, or {@code null} when the producer builds none
   *     or the application declares its own
   */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_SAGA_DEAD_LETTER_RETENTION_SWEEPER)
  public SagaDeadLetterRetentionSweeper sagaDeadLetterRetentionSweeper() {
    return sagaDeadLetterRetentionSweeper.get(
        () ->
            producers.sagaDeadLetterRetentionSweeper(
                applicationSagaDeadLetterStore, backendStores, properties, metrics, relayHealth));
  }

  /**
   * See {@link StreamRuneProducers#deadLetterRetentionSweeper}.
   *
   * @return the dead-letter retention sweeper, or {@code null} when the producer builds none or the
   *     application declares its own
   */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETENTION_SWEEPER)
  public DeadLetterRetentionSweeper deadLetterRetentionSweeper() {
    return deadLetterRetentionSweeper.get(
        () ->
            producers.deadLetterRetentionSweeper(
                deadLetterQueue, properties, metrics, relayHealth));
  }

  /**
   * See {@link StreamRuneProducers#deadLetterRetryRunner}.
   *
   * @return the dead-letter retry runner, or {@code null} when the producer builds none or the
   *     application declares its own
   */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETRY_RUNNER)
  public DeadLetterRetryRunner deadLetterRetryRunner() {
    return deadLetterRetryRunner.get(
        () ->
            producers.deadLetterRetryRunner(
                deadLetterQueue,
                commandBus,
                cryptoEngine,
                leadership,
                metrics,
                relayHealth,
                commandBuses,
                commandTypeRegistries,
                properties));
  }

  /** The outcome of one build. */
  private final class Once<T> {

    private final Class<T> type;
    private final String beanName;
    private boolean building;
    private boolean built;
    private T runner;

    Once(Class<T> type, String beanName) {
      this.type = type;
      this.beanName = beanName;
    }

    T get(Supplier<T> build) {
      lockForBuild();
      try {
        // Only the building thread can see the mark: its build created a bean that asks for the
        // runner. Without the mark the two would create each other until the stack overflows.
        if (building) {
          throw needsItself();
        }
        if (!built) {
          building = true;
          try {
            runner =
                StreamRuneLifecycle.applicationOwns(beanManager, type, beanName)
                    ? null
                    : build.get();
            built = true;
          } finally {
            building = false;
          }
        }
        return runner;
      } finally {
        buildLock.unlock();
      }
    }

    private void lockForBuild() {
      Duration wait = buildWait;
      boolean locked;
      try {
        locked = buildLock.tryLock(wait.toMillis(), TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(
            "Interrupted while another thread builds a background runner of the framework, so the "
                + type.getSimpleName()
                + " cannot be looked up.",
            e);
      }
      if (!locked) {
        String name = type.getSimpleName();
        throw new IllegalStateException(
            "The framework's "
                + name
                + " cannot be looked up: another thread has been building a background runner of"
                + " the framework for "
                + wait
                + ". Either that build is slow, on a database that does not answer for example, and the"
                + " lookup succeeds once it has finished; or it waits for the bean this thread is"
                + " creating. In the second case: "
                + wayOut(name));
      }
    }

    private IllegalStateException needsItself() {
      String name = type.getSimpleName();
      return new IllegalStateException(
          "The framework's "
              + name
              + " needs a bean that itself injects the "
              + name
              + ", so neither can be created first. "
              + wayOut(name));
    }

    private static String wayOut(String name) {
      return "Inject Instance<"
          + name
          + "> into that bean and call get() on it when the bean uses the runner, not while it is"
          + " created.";
    }
  }
}
