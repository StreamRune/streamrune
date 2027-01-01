package org.streamrune.quarkus;

import io.quarkus.arc.DefaultBean;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;
import org.eclipse.microprofile.config.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.integration.ProjectionBatchingSetting;
import org.streamrune.integration.ProjectionDiscoveryMessages;
import org.streamrune.integration.ProjectionErrorStrategySetting;
import org.streamrune.integration.ProjectionRoutes;
import org.streamrune.integration.ProjectionStartSetting;
import org.streamrune.integration.ProjectionStoreRouting;
import org.streamrune.integration.ReadModelStores;
import org.streamrune.runtime.CacheAwareProjection;
import org.streamrune.runtime.CacheInvalidator;
import org.streamrune.runtime.InlineProjectionInterceptor;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.runtime.TracingProjectionDecorator;

/**
 * Quarkus CDI producer that discovers {@link ProjectionConfig @ProjectionConfig}-annotated {@link
 * Projection} beans and produces {@link MultiProjectionRunner}, {@link ScheduledProjectionRunner},
 * and {@link InlineProjectionInterceptor}.
 *
 * <p>Per-projection properties at {@code streamrune.projections.<name>.*} override annotation
 * values. A projection can be disabled via {@code streamrune.projections.<name>.enabled=false}.
 *
 * <p>Every registration carries the {@link ProjectionDeliveryMode} its {@code
 * ProjectionConfig.deliveryMode()} declares, and is routed on its own by {@link
 * ProjectionStoreRouting#route} — once, for both runners, into the {@link ProjectionRoutes} bean
 * ({@link #projectionRoutes}) the {@link ProjectionIndexDeclarer} reads too — to the {@link
 * CheckpointTarget} it reads its position from and commits through: a {@link ReadModelStore}'s (one
 * of the {@link ReadModelStores} — the application's store beans, and the default {@code postgres}
 * store unless one of them takes its name — named by {@code ProjectionConfig.readModelStore()},
 * matched by the projection's {@code writeTarget()}, or the one transactional store for a
 * transactional registration with no write target), or, for an {@code AT_LEAST_ONCE_IDEMPOTENT}
 * registration that matches no store, the event store's subscription checkpoint (the {@code
 * CheckpointTarget} bean named {@code streamRuneSubscriptionCheckpoint}). The routed processor must
 * carry what the registration needs — {@link AtomicBatchProcessor#transactional()} for a
 * transactional mode, {@link AtomicBatchProcessor#fencesCheckpoint()} under real leadership — or
 * the runner is not produced and the start fails. The runners get no runner-wide offset store or
 * processor: every registration reads and commits through the pair it was routed to. An INLINE
 * registration must declare {@code AT_LEAST_ONCE_IDEMPOTENT}.
 *
 * <p>A projection whose {@code ProjectionConfig.invalidatesQueryCache()} is {@code true} is
 * registered, in every mode, inside a {@link CacheAwareProjection} over the application's {@link
 * CacheInvalidator} bean; without such a bean it is registered as it is, and an INFO line says so.
 *
 * <p>All three are optional: the methods return {@code null} when no projection of the relevant
 * mode is registered. The interceptor's is a dependent-scoped producer method (CDI permits a null
 * product only for {@code @Dependent} beans). The runners' are called by {@link FrameworkRunners},
 * whose beans they are: one runner of each kind in a container, started and stopped by {@link
 * StreamRuneLifecycle}.
 */
@ApplicationScoped
public class ProjectionProducer {

  private static final Logger log = LoggerFactory.getLogger(ProjectionProducer.class);

  /**
   * Bean name of the framework-assembled continuous runner. {@link StreamRuneLifecycle} injects the
   * runner by THIS name so it starts/stops only the runner the framework assembled from
   * {@code @ProjectionConfig} beans — never a user-supplied {@code MultiProjectionRunner} bean,
   * which the user owns (matching Spring's {@code @ConditionalOnBean(name = ...)} contract).
   */
  static final String FRAMEWORK_MULTI_RUNNER = "streamRuneMultiProjectionRunner";

  /**
   * Bean name of the framework-assembled scheduled runner (see {@link #FRAMEWORK_MULTI_RUNNER}).
   */
  static final String FRAMEWORK_SCHEDULED_RUNNER = "streamRuneScheduledProjectionRunner";

  private final Instance<CacheInvalidator> cacheInvalidators;

  /** A producer of an application without a {@link CacheInvalidator}. */
  public ProjectionProducer() {
    this(null);
  }

  /**
   * The producer of a Quarkus application.
   *
   * @param cacheInvalidators the application's {@link CacheInvalidator}, resolved when a projection
   *     that declares {@code invalidatesQueryCache} is registered and not before; {@code null} for
   *     none
   * @hidden
   */
  @org.streamrune.core.Internal
  @Inject
  public ProjectionProducer(Instance<CacheInvalidator> cacheInvalidators) {
    this.cacheInvalidators = cacheInvalidators;
  }

  static boolean autoDiscoveryEnabled(Config config) {
    return org.streamrune.integration.RelaxedBoolean.parse(
        config
            .getOptionalValue("streamrune.projections.auto-discovery.enabled", String.class)
            .orElse(null),
        true);
  }

  /**
   * Builds a {@link MultiProjectionRunner} from all enabled CONTINUOUS projections. Returns {@code
   * null} when no CONTINUOUS projection is found. Each registration is routed to its {@link
   * CheckpointTarget} (see the class javadoc): a {@code TRANSACTIONAL_LOCAL} / {@code
   * EXTERNAL_EFFECT} registration's writes and its checkpoint commit in its store's one
   * transaction.
   *
   * @param projections the {@link Projection} beans of the application
   * @param eventStore the event store the projections read
   * @param routesInstance the projection routes, if the application declares any
   * @param dlqInstance the dead-letter stores of the projections, if any
   * @param metricsInstance the metrics collector, if one exists
   * @param leadershipInstance the single-active-consumer leadership, if one exists
   * @param classifierInstance the poison-versus-transient classifier, if one exists
   * @param healthInstance the subscription health contributor, if one exists
   * @param properties the StreamRune configuration
   * @param config the configuration of the application, read for the auto-discovery switch
   * @param tracing the tracing that starts the projection spans
   * @param appendSignalInstance the signal that wakes the runner after an append, if one exists
   * @return the runner, or {@code null} when projection auto-discovery is off or no CONTINUOUS
   *     projection is found
   * @throws IllegalStateException if the store set is invalid or a registration cannot be routed
   *     ({@link ProjectionStoreRouting#route})
   * @hidden
   */
  @org.streamrune.core.Internal
  public MultiProjectionRunner multiProjectionRunner(
      Instance<Projection> projections,
      EventStore eventStore,
      Instance<ProjectionRoutes> routesInstance,
      Instance<ProjectionDeadLetterStore> dlqInstance,
      Instance<StreamRuneMetrics> metricsInstance,
      Instance<SubscriptionLeadership> leadershipInstance,
      Instance<ProjectionErrorClassifier> classifierInstance,
      Instance<SubscriptionHealthContributor> healthInstance,
      StreamRuneQuarkusProperties properties,
      Config config,
      StreamRuneTracing tracing,
      Instance<AppendSignal> appendSignalInstance) {

    // streamrune.projections.auto-discovery.enabled=false is the framework kill switch
    // (parity with Spring/Micronaut) — assemble nothing, so the user owns runner lifecycle.
    if (!autoDiscoveryEnabled(config)) {
      return null;
    }

    var entries = discover(projections, config, ProjectionConfig.Mode.CONTINUOUS);
    if (entries.isEmpty()) {
      return null;
    }

    // streamrune.polling-interval / polling-jitter drive the catch-up polling cadence of each
    // projection's event subscription, the safety net. The push is the AppendSignal bean below: on
    // PostgreSQL a PostgresAppendSignal, whose one LISTEN connection wakes every projection's
    // PollingEventSubscription on NOTIFY; the listenNotifyEnabled flag of the config is not read by
    // a PollingEventSubscription. Same wiring as the Spring and Micronaut integrations.
    var subscriptionConfig =
        new SubscriptionConfig(true, properties.pollingInterval(), properties.pollingJitter());

    var builder =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(subscriptionConfig)
            // The append signal (SQLite's file signal, PostgreSQL's NOTIFY) wakes each
            // subscription.
            .appendSignal(AppendSignalInstances.resolve(appendSignalInstance))
            // Each projection's batches start projection/{name}/process.
            .tracing(tracing);

    ProjectionDeadLetterStore dlq = resolveOrNull(dlqInstance);
    if (dlq != null) {
      builder.deadLetterStore(dlq);
    } else {
      requireNoDlqStrategy(entries);
    }

    SubscriptionLeadership leadership = LeadershipInstances.resolve(leadershipInstance);

    // Propagate the metrics collector (e.g. the auto-produced MicrometerStreamRuneMetrics) so
    // projections.* meters are recorded; absent collector leaves projection metrics unchanged.
    StreamRuneMetrics metrics = resolveOrNull(metricsInstance);
    if (metrics != null) {
      builder.metrics(metrics);
    }

    // Thread the single-active-consumer leadership bean (LeaseBasedLeadership when a
    // DataSource is present and the knob is on) into every per-projection runner; NOOP (always
    // leader) when absent.
    builder.leadership(leadership);

    // Optional user-supplied poison-vs-transient classifier; DEFAULT when absent.
    ProjectionErrorClassifier classifier = resolveOrNull(classifierInstance);
    if (classifier != null) {
      builder.classifier(classifier);
    }

    // Wire the subscription health contributor so each continuous projection registers its live
    // subscription and feeds delivery outcomes; absent contributor leaves health tracking a no-op.
    SubscriptionHealthContributor health = resolveOrNull(healthInstance);
    if (health != null) {
      builder.healthContributor(health);
    }

    // Each registration is routed on its own: the runner sets no runner-wide offset store or
    // processor, so every registration reads and commits through the pair it was routed to.
    ProjectionRoutes routes = routesInstance.get();
    for (var e : entries) {
      builder.register(
          ProjectionName.of(e.name()),
          registered(e),
          e.errorStrategy(),
          e.deliveryMode(),
          routes.target(e.name()),
          ProjectionStartSetting.applyTo(
              ProjectionOptions.DEFAULT.batching(
                  ProjectionBatchingSetting.resolve(e.config(), textOf(config))),
              e.config(),
              textOf(config)));
    }

    return builder.build();
  }

  /**
   * Builds a {@link ScheduledProjectionRunner} from all enabled SCHEDULED projections. Returns
   * {@code null} when no SCHEDULED projection is found. Each registration is routed as the
   * continuous runner's are.
   *
   * @param projections the {@link Projection} beans of the application
   * @param eventStore the event store the projections read
   * @param routesInstance the projection routes, if the application declares any
   * @param dlqInstance the dead-letter stores of the projections, if any
   * @param metricsInstance the metrics collector, if one exists
   * @param leadershipInstance the single-active-consumer leadership, if one exists
   * @param classifierInstance the poison-versus-transient classifier, if one exists
   * @param healthInstance the subscription health contributor, if one exists
   * @param config the configuration of the application
   * @param tracing the tracing that starts the projection spans
   * @return the runner, or {@code null} when projection auto-discovery is off or no SCHEDULED
   *     projection is found
   * @throws IllegalStateException if a projection has no cron, the store set is invalid, or a
   *     registration cannot be routed ({@link ProjectionStoreRouting#route})
   * @hidden
   */
  @org.streamrune.core.Internal
  public ScheduledProjectionRunner scheduledProjectionRunner(
      Instance<Projection> projections,
      EventStore eventStore,
      Instance<ProjectionRoutes> routesInstance,
      Instance<ProjectionDeadLetterStore> dlqInstance,
      Instance<StreamRuneMetrics> metricsInstance,
      Instance<SubscriptionLeadership> leadershipInstance,
      Instance<ProjectionErrorClassifier> classifierInstance,
      Instance<SubscriptionHealthContributor> healthInstance,
      Config config,
      StreamRuneTracing tracing) {

    // Auto-discovery kill switch (parity with Spring/Micronaut) — see multiProjectionRunner.
    if (!autoDiscoveryEnabled(config)) {
      return null;
    }

    var entries = discover(projections, config, ProjectionConfig.Mode.SCHEDULED);
    if (entries.isEmpty()) {
      return null;
    }

    var builder = ScheduledProjectionRunner.builder().eventStore(eventStore).tracing(tracing);

    ProjectionDeadLetterStore dlq = resolveOrNull(dlqInstance);
    if (dlq != null) {
      builder.deadLetterStore(dlq);
    } else {
      requireNoDlqStrategy(entries);
    }

    SubscriptionLeadership leadership = LeadershipInstances.resolve(leadershipInstance);

    // Propagate the metrics collector so projections.* meters are recorded for scheduled runs;
    // absent collector leaves projection metrics unchanged.
    StreamRuneMetrics metrics = resolveOrNull(metricsInstance);
    if (metrics != null) {
      builder.metrics(metrics);
    }

    // Only a leader drains on each tick; NOOP (always leader) when no leadership bean exists.
    builder.leadership(leadership);

    // Optional user-supplied poison-vs-transient classifier; DEFAULT when absent.
    ProjectionErrorClassifier classifier = resolveOrNull(classifierInstance);
    if (classifier != null) {
      builder.classifier(classifier);
    }

    // Wire the subscription health contributor so each scheduled projection registers itself and
    // feeds per-chunk outcomes; absent contributor leaves health tracking a no-op.
    SubscriptionHealthContributor health = resolveOrNull(healthInstance);
    if (health != null) {
      builder.healthContributor(health);
    }

    for (var e : entries) {
      String cron = e.cron();
      if (cron == null || cron.isBlank()) {
        throw new IllegalStateException(ProjectionDiscoveryMessages.cronRequired(e.name()));
      }
    }
    // The same routing as the CONTINUOUS runner: a TRANSACTIONAL_LOCAL scheduled chunk's read-model
    // write and its checkpoint commit in its store's one transaction, with the same split-brain
    // guard as CONTINUOUS.
    ProjectionRoutes routes = routesInstance.get();
    for (var e : entries) {
      builder.register(
          ProjectionName.of(e.name()),
          registered(e),
          e.cron(),
          e.errorStrategy(),
          e.deliveryMode(),
          routes.target(e.name()),
          ProjectionStartSetting.applyTo(
              ProjectionOptions.DEFAULT.batching(
                  ProjectionBatchingSetting.resolve(e.config(), textOf(config))),
              e.config(),
              textOf(config)));
    }

    return builder.build();
  }

  /**
   * Produces an {@link InlineProjectionInterceptor} from all enabled INLINE projections. Returns
   * {@code null} when no INLINE projection is found. Every INLINE projection must declare {@code
   * AT_LEAST_ONCE_IDEMPOTENT}; each one is logged once at INFO and recorded on the {@code
   * delivery_mode} gauge when a metrics bean exists. Each one is decorated with a {@link
   * TracingProjectionDecorator} over the {@link StreamRuneTracing} bean, so its batch starts {@code
   * projection/{name}/process} under the command's span.
   *
   * @param projections the {@link Projection} beans of the application
   * @param config the configuration of the application
   * @param metricsInstance the metrics collector, if one exists
   * @param tracing the tracing that starts the projection spans
   * @return the interceptor, or {@code null} when projection auto-discovery is off or no INLINE
   *     projection is found
   */
  @Produces
  @DefaultBean
  public InlineProjectionInterceptor inlineProjectionInterceptor(
      Instance<Projection> projections,
      Config config,
      Instance<StreamRuneMetrics> metricsInstance,
      StreamRuneTracing tracing) {

    // Entered again while its discovery creates a projection, or while the CacheInvalidator of one
    // is resolved: that bean needs the bus.
    requireNoInlineCycle();
    // Honor the auto-discovery kill switch for INLINE too. Without this,
    // INLINE @ProjectionConfig projections keep running (the interceptor is picked up by the
    // command bus) when the operator set auto-discovery.enabled=false — corrupting a read model
    // during a rebuild/migration. Spring gates the whole @Configuration and Micronaut the whole
    // @Factory, so this restores 3-framework parity (CDI permits a null product for this @Dependent
    // producer).
    if (!autoDiscoveryEnabled(config)) {
      return null;
    }

    var entries = discoverWhileTheBusIsBuilt(projections, config);
    if (entries.isEmpty()) {
      return null;
    }

    StreamRuneMetrics metrics = resolveOrNull(metricsInstance);
    var builder = InlineProjectionInterceptor.builder();
    // The tracing meets the metrics bean here: one guard for the inline projections, which
    // counts its failures there.
    StreamRuneTracing inlineTracing = org.streamrune.runtime.GuardedTracing.of(tracing, metrics);
    for (var e : entries) {
      // INLINE has no checkpoint to be transactional with: only AT_LEAST_ONCE_IDEMPOTENT boots.
      ProjectionStoreRouting.requireInlineMode(e.name(), e.deliveryMode());
      warnNoInlineRecoveryPath(e.name());
      ProjectionStartSetting.requireNoneInline(e.config(), textOf(config));
      ProjectionBatchingSetting.warnOfInlineSizes(e.config(), textOf(config), log::warn);
      log.info(ProjectionStoreRouting.INLINE_INFO, LogSanitizer.sanitizeForLog(e.name()));
      if (metrics != null) {
        metrics.recordProjectionDeliveryMode(ProjectionName.of(e.name()), e.deliveryMode());
      }
      ProjectionName name = ProjectionName.of(e.name());
      builder.register(
          name, TracingProjectionDecorator.traced(name, registeredInline(e), inlineTracing));
    }

    return builder.build();
  }

  /**
   * The projection a registration runs: the discovered bean, inside a {@link CacheAwareProjection}
   * when it declares {@code invalidatesQueryCache} and the application has a {@link
   * CacheInvalidator}. The invalidator is resolved for such a projection only: it needs the caching
   * query bus and, through it, the application's {@code QueryAuthorizer}.
   *
   * @throws IllegalStateException if several {@link CacheInvalidator} beans exist and none is
   *     resolvable as the default
   */
  private Projection registered(DiscoveredEntry e) {
    if (!e.invalidatesQueryCache()) {
      return e.projection();
    }
    if (cacheInvalidators != null && cacheInvalidators.isAmbiguous()) {
      throw new IllegalStateException(
          "Multiple CacheInvalidator beans exist but none is resolvable as default — StreamRune"
              + " cannot decide which one a projection that declares invalidatesQueryCache = true"
              + " notifies; mark one @Default/@Priority or remove the extra bean");
    }
    CacheInvalidator invalidator =
        cacheInvalidators == null ? null : resolveOrNull(cacheInvalidators);
    if (invalidator == null) {
      log.info(
          ProjectionDiscoveryMessages.NO_CACHE_INVALIDATOR_INFO,
          LogSanitizer.sanitizeForLog(e.name()));
      return e.projection();
    }
    log.info(
        ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO, LogSanitizer.sanitizeForLog(e.name()));
    return new CacheAwareProjection(e.projection(), invalidator);
  }

  /**
   * As {@link #registered}, while the command bus is built: it marks the projection whose {@link
   * CacheInvalidator} it resolves (see {@link #RESOLVING_THE_INVALIDATOR_OF}).
   */
  private Projection registeredInline(DiscoveredEntry e) {
    RESOLVING_THE_INVALIDATOR_OF.set(e.name());
    try {
      return registered(e);
    } finally {
      RESOLVING_THE_INVALIDATOR_OF.remove();
    }
  }

  /**
   * Warns at boot that an INLINE projection has no automatic recovery path.
   *
   * <p>An INLINE projection has no automatic recovery path: if {@code process()} throws, {@code
   * InlineProjectionInterceptor} logs and rethrows, but {@code VirtualThreadCommandBus}'s {@code
   * after()} invoker catches and swallows that (the command result is already decided), so the
   * command still reports SUCCESS while the read-model update for it is silently and permanently
   * lost.
   *
   * <p>The framework's own mitigation — also registering the same projection under {@code
   * CONTINUOUS} or {@code SCHEDULED} so a failed inline update is eventually reapplied — is
   * structurally unreachable through {@code @ProjectionConfig} today: {@code Mode} is single-valued
   * and {@code discover()} rejects a second registration of the same {@code name} under any mode,
   * so one projection bean can never be both INLINE and runner-backed. Closing that gap needs a
   * {@code streamrune-core} change (e.g. {@code ProjectionConfig.modes()} accepting more than one
   * {@link ProjectionConfig.Mode}), out of this producer's reach.
   *
   * <p>Until then, surface the risk at boot instead of leaving it documented only in {@code
   * InlineProjectionInterceptor}'s javadoc — a WARN (not a hard failure: every current INLINE
   * deployment would trip it, and some inline projections are legitimately cheap/idempotent enough
   * that an operator has already accepted this risk) so it shows up where operators actually look.
   */
  private static void warnNoInlineRecoveryPath(String projectionName) {
    log.warn(
        "Projection '{}' is registered in INLINE mode with no automatic recovery path: if its"
            + " process() throws, the triggering command still reports SUCCESS and that command's"
            + " read-model update is silently and permanently lost (see"
            + " InlineProjectionInterceptor's javadoc). Consider whether this projection's failure"
            + " mode is acceptable, or register a companion CONTINUOUS/SCHEDULED projection under"
            + " a different name over the same read model as a recovery path.",
        LogSanitizer.sanitizeForLog(projectionName));
  }

  /**
   * Resolves an optional bean: returns {@code null} when no bean exists or when the producer
   * yielded a null product (dependent-scoped optional beans in this module).
   */
  private static <T> T resolveOrNull(Instance<T> instance) {
    return instance.isUnsatisfied() ? null : instance.get();
  }

  /**
   * Routes every registration of both runners — each enabled {@code CONTINUOUS} and {@code
   * SCHEDULED} projection — once, each on its own ({@link ProjectionStoreRouting#route}), over the
   * {@link ReadModelStores} (selected and validated once, so a duplicate store name or write target
   * fails as a store error before any registration is routed). The runners register each
   * registration on its route, and the {@link ProjectionIndexDeclarer} declares each {@code
   * ProjectionIndex} on the store its projection is routed to. With projection auto-discovery off,
   * or no registration, it routes nothing and touches no store.
   *
   * @param projections the projection beans
   * @param config the per-projection property overrides
   * @param stores the read-model stores
   * @param subscriptionCheckpoint the event store's subscription checkpoint, rule 4's target
   * @param leadershipInstance the single-active-consumer leadership, {@code NOOP} when absent
   * @return the routes
   * @throws IllegalStateException if the store set is invalid, or a registration cannot be routed
   *     or its routed processor lacks a capability it needs
   * @hidden
   */
  @Produces
  @Singleton
  @org.streamrune.core.Internal
  public ProjectionRoutes projectionRoutes(
      Instance<Projection> projections,
      Config config,
      ReadModelStores stores,
      @Named(StreamRuneProducers.SUBSCRIPTION_CHECKPOINT) CheckpointTarget subscriptionCheckpoint,
      Instance<SubscriptionLeadership> leadershipInstance) {
    if (!autoDiscoveryEnabled(config)) {
      return ProjectionRoutes.none();
    }
    var registrations = new ArrayList<ProjectionStoreRouting.Registration>();
    for (var mode : List.of(ProjectionConfig.Mode.CONTINUOUS, ProjectionConfig.Mode.SCHEDULED)) {
      for (var e : discover(projections, config, mode)) {
        registrations.add(
            new ProjectionStoreRouting.Registration(
                e.name(), e.deliveryMode(), e.readModelStore(), e.projection()));
      }
    }
    return ProjectionRoutes.route(
        registrations,
        stores,
        () -> subscriptionCheckpoint,
        LeadershipInstances.resolve(leadershipInstance));
  }

  // === discovery + property override ===

  /**
   * How many projections the integration runs, for the startup line: none while auto-discovery is
   * off; otherwise those {@link #discover} registers in each mode whose runner or interceptor the
   * application does not replace. A runner is replaced by the rule {@link StreamRuneLifecycle}
   * starts it by, the inline interceptor by the rule the command bus collects its interceptors by
   * ({@link CommandInterceptorBeans}). No runner or interceptor is created.
   */
  static int runningProjectionCount(
      Instance<Projection> projections, Config config, BeanManager beanManager) {
    if (!autoDiscoveryEnabled(config)) {
      return 0;
    }
    var modes = EnumSet.noneOf(ProjectionConfig.Mode.class);
    for (var mode : ProjectionConfig.Mode.values()) {
      boolean replaced =
          switch (mode) {
            case CONTINUOUS ->
                StreamRuneLifecycle.applicationOwns(
                    beanManager, MultiProjectionRunner.class, FRAMEWORK_MULTI_RUNNER);
            case SCHEDULED ->
                StreamRuneLifecycle.applicationOwns(
                    beanManager, ScheduledProjectionRunner.class, FRAMEWORK_SCHEDULED_RUNNER);
            case INLINE ->
                CommandInterceptorBeans.applicationReplaces(
                    beanManager, InlineProjectionInterceptor.class);
          };
      if (!replaced) {
        modes.add(mode);
      }
    }
    return modes.isEmpty() ? 0 : discover(projections, config, modes, false).size();
  }

  private static List<DiscoveredEntry> discover(
      Instance<Projection> projections, Config config, ProjectionConfig.Mode mode) {
    return discover(projections, config, EnumSet.of(mode), false);
  }

  /**
   * The inline interceptor's discovery, which runs while the command bus is built: it marks each
   * bean it creates (see {@link #CREATING_FOR_THE_BUS}).
   */
  private static List<DiscoveredEntry> discoverWhileTheBusIsBuilt(
      Instance<Projection> projections, Config config) {
    return discover(projections, config, EnumSet.of(ProjectionConfig.Mode.INLINE), true);
  }

  /**
   * The projection bean the inline interceptor's discovery on this thread is creating, or {@code
   * null}. Creating it can need the command bus, whose interceptors include the inline interceptor:
   * the producer is then entered again on the same thread while it waits for that bean, and refuses
   * the start, naming it, instead of recursing until the stack overflows.
   */
  private static final ThreadLocal<Bean<?>> CREATING_FOR_THE_BUS = new ThreadLocal<>();

  /**
   * The name of the inline projection whose {@link CacheInvalidator} this thread is resolving, or
   * {@code null}. Creating the invalidator can need the command bus, through the query cache's
   * authorizer for example: the inline interceptor's producer is then entered again on the same
   * thread, and refuses the start as for {@link #CREATING_FOR_THE_BUS}.
   */
  private static final ThreadLocal<String> RESOLVING_THE_INVALIDATOR_OF = new ThreadLocal<>();

  /**
   * The registrations of {@code modes}. A bean whose class shows its {@code @ProjectionConfig} is
   * read from its class, and created only when that configuration is an enabled one of {@code
   * modes}; a bean whose class does not show one is created to read it from the instance.
   *
   * @param createsForTheBus whether this is the inline interceptor's discovery, which marks the
   *     beans it creates (see {@link #CREATING_FOR_THE_BUS})
   */
  private static List<DiscoveredEntry> discover(
      Instance<Projection> projections,
      Config config,
      Set<ProjectionConfig.Mode> modes,
      boolean createsForTheBus) {

    var seen = new HashSet<String>();
    var entries = new ArrayList<DiscoveredEntry>();

    for (Instance.Handle<Projection> handle : projections.handles()) {
      // A bean of another mode, or a disabled one, is not created here: creating it would need
      // what it injects, and the inline interceptor's discovery runs while the command bus is
      // built, so a projection that injects the bus would need the bus first.
      ProjectionConfig declared =
          findProjectionConfig(CommandInterceptorBeans.implementationClass(handle.getBean()));
      if (declared != null && !(modes.contains(declared.mode()) && enabled(config, declared))) {
        // Check for duplicate names across ALL registrations BEFORE filtering by mode, so a
        // cross-mode duplicate (e.g. a CONTINUOUS and a SCHEDULED projection both named "orders")
        // fails loudly at boot instead of booting silently and sharing one checkpoint row —
        // where whichever runner commits later advances the offset past events the other never
        // processed. Matches the Spring/Micronaut order.
        requireUniqueName(seen, declared.name());
        continue;
      }
      Projection bean = create(handle, createsForTheBus);
      if (bean == null) {
        // A @Dependent producer that returned null: no projection.
        continue;
      }
      // What the class shows decides, as for a bean left out above.
      ProjectionConfig pc = declared != null ? declared : findProjectionConfig(bean.getClass());
      if (pc == null) {
        continue;
      }

      String name = pc.name();
      requireUniqueName(seen, name);
      if (!modes.contains(pc.mode()) || !enabled(config, pc)) {
        continue;
      }

      ProjectionErrorStrategy strategy =
          ProjectionErrorStrategySetting.resolve(
              ProjectionProperties.text(
                  config, "streamrune.projections." + name + ".error-strategy"),
              pc.errorStrategy(),
              name);

      entries.add(
          new DiscoveredEntry(
              name,
              bean,
              pc.cron(),
              strategy,
              pc.deliveryMode(),
              pc.readModelStore(),
              pc.invalidatesQueryCache(),
              pc));
    }

    return entries;
  }

  /** Whether {@code streamrune.projections.<name>.enabled} leaves the projection enabled. */
  private static boolean enabled(Config config, ProjectionConfig pc) {
    return org.streamrune.integration.RelaxedBoolean.parse(
        ProjectionProperties.text(config, "streamrune.projections." + pc.name() + ".enabled"),
        true);
  }

  private static void requireUniqueName(Set<String> seen, String name) {
    if (!seen.add(name)) {
      throw new IllegalStateException(ProjectionDiscoveryMessages.duplicateName(name));
    }
  }

  /**
   * Creates a projection bean (for a normal-scoped bean, its client proxy). The inline
   * interceptor's discovery marks the bean it creates; see {@link #CREATING_FOR_THE_BUS}.
   */
  private static Projection create(Instance.Handle<Projection> handle, boolean createsForTheBus) {
    if (!createsForTheBus) {
      return handle.get();
    }
    CREATING_FOR_THE_BUS.set(handle.getBean());
    try {
      return handle.get();
    } finally {
      CREATING_FOR_THE_BUS.remove();
    }
  }

  /**
   * Refuses the start when the inline interceptor is produced again while its discovery on this
   * thread creates a projection bean, or while this thread resolves the {@link CacheInvalidator} of
   * an inline projection: that bean needs the command bus.
   */
  private static void requireNoInlineCycle() {
    String resolving = RESOLVING_THE_INVALIDATOR_OF.get();
    if (resolving != null) {
      throw new IllegalStateException(
          ProjectionDiscoveryMessages.cacheInvalidatorNeedsTheCommandBus(
              resolving, "inject Instance<CommandBus>"));
    }
    Bean<?> creating = CREATING_FOR_THE_BUS.get();
    if (creating == null) {
      return;
    }
    Class<?> type = CommandInterceptorBeans.implementationClass(creating);
    ProjectionConfig declared = findProjectionConfig(type);
    throw new IllegalStateException(
        declared != null
            ? ProjectionDiscoveryMessages.dependsOnWhatRunsIt(
                declared.name(),
                ProjectionConfig.Mode.INLINE,
                "CommandBus",
                "make the projection a normal-scoped bean (@ApplicationScoped), whose client proxy"
                    + " creates it when it is first used, or inject Instance<CommandBus>")
            // A client proxy of a type that does not show the configuration would hide it too.
            : ProjectionDiscoveryMessages.undeclaredProjectionNeedsTheCommandBus(
                type.getName(), creating.getBeanClass().getName(), "inject Instance<CommandBus>"));
  }

  /**
   * Walks the class hierarchy to find {@link ProjectionConfig}, supporting CDI-proxied beans where
   * the annotation may be on a superclass.
   */
  static ProjectionConfig findProjectionConfig(Class<?> clazz) {
    while (clazz != null && clazz != Object.class) {
      ProjectionConfig pc = clazz.getAnnotation(ProjectionConfig.class);
      if (pc != null) {
        return pc;
      }
      clazz = clazz.getSuperclass();
    }
    return null;
  }

  private static void requireNoDlqStrategy(List<DiscoveredEntry> entries) {
    boolean any = entries.stream().anyMatch(e -> e.errorStrategy() == ProjectionErrorStrategy.DLQ);
    if (any) {
      throw new IllegalStateException(
          "DLQ error strategy requested but no ProjectionDeadLetterStore bean is available");
    }
  }

  /** The text of a property by its name, {@code null} when it is not set. */
  private static UnaryOperator<String> textOf(Config config) {
    return key -> ProjectionProperties.text(config, key);
  }

  private record DiscoveredEntry(
      String name,
      Projection projection,
      String cron,
      ProjectionErrorStrategy errorStrategy,
      ProjectionDeliveryMode deliveryMode,
      String readModelStore,
      boolean invalidatesQueryCache,
      ProjectionConfig config) {}
}
