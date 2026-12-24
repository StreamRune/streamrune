package org.streamrune.quarkus;

import io.quarkus.arc.DefaultBean;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Named;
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
 * StreamRuneProducers} decide that, and build the runner). It answers every injection point with
 * the one object the first call built, {@code null} included. A build that throws is not kept: the
 * next caller builds again. The runners are fields of this application-scoped bean, so a container
 * started later in the same JVM builds its own.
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

  private final Once<MultiProjectionRunner> multiProjectionRunner =
      new Once<>(MultiProjectionRunner.class);
  private final Once<ScheduledProjectionRunner> scheduledProjectionRunner =
      new Once<>(ScheduledProjectionRunner.class);
  private final Once<OutboxPoller> outboxPoller = new Once<>(OutboxPoller.class);
  private final Once<OutboxRetentionSweeper> outboxRetentionSweeper =
      new Once<>(OutboxRetentionSweeper.class);
  private final Once<InboxRetentionSweeper> inboxRetentionSweeper =
      new Once<>(InboxRetentionSweeper.class);
  private final Once<SagaDeadLetterRetentionSweeper> sagaDeadLetterRetentionSweeper =
      new Once<>(SagaDeadLetterRetentionSweeper.class);
  private final Once<DeadLetterRetentionSweeper> deadLetterRetentionSweeper =
      new Once<>(DeadLetterRetentionSweeper.class);
  private final Once<DeadLetterRetryRunner> deadLetterRetryRunner =
      new Once<>(DeadLetterRetryRunner.class);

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
      Instance<CryptoEngine> cryptoEngine) {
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
  }

  /** The continuous projections' runner; see {@link ProjectionProducer#multiProjectionRunner}. */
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

  /** The scheduled ones'; see {@link ProjectionProducer#scheduledProjectionRunner}. */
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

  /** The outbox relay; see {@link StreamRuneProducers#outboxPoller}. */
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

  /** See {@link StreamRuneProducers#outboxRetentionSweeper}. */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_OUTBOX_RETENTION_SWEEPER)
  public OutboxRetentionSweeper outboxRetentionSweeper() {
    return outboxRetentionSweeper.get(
        () -> producers.outboxRetentionSweeper(outboxStore, properties, metrics, relayHealth));
  }

  /** See {@link StreamRuneProducers#inboxRetentionSweeper}. */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_INBOX_RETENTION_SWEEPER)
  public InboxRetentionSweeper inboxRetentionSweeper() {
    return inboxRetentionSweeper.get(
        () ->
            producers.inboxRetentionSweeper(
                applicationInbox, backendStores, properties, metrics, relayHealth));
  }

  /** See {@link StreamRuneProducers#sagaDeadLetterRetentionSweeper}. */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_SAGA_DEAD_LETTER_RETENTION_SWEEPER)
  public SagaDeadLetterRetentionSweeper sagaDeadLetterRetentionSweeper() {
    return sagaDeadLetterRetentionSweeper.get(
        () ->
            producers.sagaDeadLetterRetentionSweeper(
                applicationSagaDeadLetterStore, backendStores, properties, metrics, relayHealth));
  }

  /** See {@link StreamRuneProducers#deadLetterRetentionSweeper}. */
  @Produces
  @DefaultBean
  @Named(StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETENTION_SWEEPER)
  public DeadLetterRetentionSweeper deadLetterRetentionSweeper() {
    return deadLetterRetentionSweeper.get(
        () ->
            producers.deadLetterRetentionSweeper(
                deadLetterQueue, properties, metrics, relayHealth));
  }

  /** See {@link StreamRuneProducers#deadLetterRetryRunner}. */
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

  /**
   * The outcome of one build. Each runner has a lock of its own: a build creates beans of the
   * application, and one of them may inject another runner, so with one lock for all, two threads
   * that each hold what the other needs would wait for each other for ever.
   */
  private static final class Once<T> {

    private final Class<T> type;
    private final ReentrantLock lock = new ReentrantLock();
    private boolean built;
    private T runner;

    Once(Class<T> type) {
      this.type = type;
    }

    T get(Supplier<T> build) {
      // Entered again by the build itself: it creates a bean that injects the runner. Without this
      // the two would create each other until the stack overflows.
      if (lock.isHeldByCurrentThread()) {
        String name = type.getSimpleName();
        throw new IllegalStateException(
            "The framework's "
                + name
                + " needs a bean that itself injects the "
                + name
                + ", so neither can be created first. Inject Instance<"
                + name
                + "> into that bean and call get() on it when the bean uses the runner, not while"
                + " it is created.");
      }
      lock.lock();
      try {
        if (!built) {
          runner = build.get();
          built = true;
        }
        return runner;
      } finally {
        lock.unlock();
      }
    }
  }
}
