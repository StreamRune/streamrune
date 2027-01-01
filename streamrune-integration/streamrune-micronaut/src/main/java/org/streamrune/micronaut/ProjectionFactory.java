package org.streamrune.micronaut;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.BeanContext;
import io.micronaut.context.BeanProvider;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Secondary;
import io.micronaut.context.condition.Condition;
import io.micronaut.context.condition.ConditionContext;
import io.micronaut.context.env.Environment;
import io.micronaut.context.env.PropertySource;
import io.micronaut.context.env.PropertySourcePropertyResolver;
import io.micronaut.context.exceptions.DisabledBeanException;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.order.OrderUtil;
import io.micronaut.inject.BeanDefinition;
import io.micronaut.inject.qualifiers.Qualifiers;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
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
import org.streamrune.integration.ProjectionNameCheck;
import org.streamrune.integration.ProjectionRoutes;
import org.streamrune.integration.ProjectionStartSetting;
import org.streamrune.integration.ProjectionStoreRouting;
import org.streamrune.integration.ReadModelStores;
import org.streamrune.integration.RelaxedBoolean;
import org.streamrune.runtime.CacheAwareProjection;
import org.streamrune.runtime.CacheInvalidator;
import org.streamrune.runtime.InlineProjectionInterceptor;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.runtime.TracingProjectionDecorator;

/**
 * Micronaut factory that discovers {@link ProjectionConfig @ProjectionConfig}-annotated {@link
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
 * the runner is not created and the start fails. The runners get no runner-wide offset store or
 * processor: every registration reads and commits through the pair it was routed to. The stores are
 * collected with {@code BeanContext#getBeansOfType}, the codebase's established multi-bean
 * collection pattern, which also sees a store registered as a runtime singleton before the context
 * starts ({@code StreamRuneMicronautModule#readModelStores}). An INLINE registration must declare
 * {@code AT_LEAST_ONCE_IDEMPOTENT}.
 *
 * <p>A projection whose {@code ProjectionConfig.invalidatesQueryCache()} is {@code true} is
 * registered, in every mode, inside a {@link CacheAwareProjection} over the application's {@link
 * CacheInvalidator} bean; without such a bean it is registered as it is, and an INFO line says so.
 *
 * <p>Disabled when {@code streamrune.projections.auto-discovery.enabled=false} (or any other
 * canonical-false spelling — see {@code AutoDiscoveryEnabled}).
 */
@Factory
@Requires(condition = ProjectionFactory.AutoDiscoveryEnabled.class)
public class ProjectionFactory {

  private static final String PROJECTION_PROPERTY_PREFIX = "streamrune.projections.";

  private static final Logger log = LoggerFactory.getLogger(ProjectionFactory.class);

  /**
   * Bean name of the framework-assembled continuous runner. {@link StreamRuneLifecycle} injects the
   * runner by THIS name so it starts/stops only the runner the framework assembled from
   * {@code @ProjectionConfig} beans — never a user-supplied {@code MultiProjectionRunner} bean,
   * which the user owns (matching Spring's named-bean ownership contract).
   *
   * <p>Named ownership is only half of Spring's contract: it decides who <em>starts</em> a given
   * instance, not whether the framework's instance is <em>defined</em> at all. Spring pairs it with
   * {@code @ConditionalOnMissingBean} and Quarkus with {@code @DefaultBean}, so a user runner
   * replaces the framework's. Micronaut needs {@code @Requires(missingBeans = ...)} for that — see
   * {@link #multiProjectionRunner}. With both in place the name resolves to the framework's runner
   * when it exists and to nothing when the user replaced it, and the {@code @Nullable} lifecycle
   * parameter simply stays null.
   */
  static final String FRAMEWORK_MULTI_RUNNER = "streamRuneMultiProjectionRunner";

  /**
   * Bean name of the framework-assembled scheduled runner (see {@link #FRAMEWORK_MULTI_RUNNER}).
   */
  static final String FRAMEWORK_SCHEDULED_RUNNER = "streamRuneScheduledProjectionRunner";

  private final @Nullable BeanContext beanContext;

  /** Creates the projection factory without a container: of several beans none is chosen. */
  public ProjectionFactory() {
    this(null);
  }

  /**
   * Creates the projection factory.
   *
   * @param beanContext the container, which chooses the {@code @Primary} one of several beans
   */
  @jakarta.inject.Inject
  ProjectionFactory(@Nullable BeanContext beanContext) {
    this.beanContext = beanContext;
  }

  /**
   * Routes every registration of both runners — each enabled {@code CONTINUOUS} and {@code
   * SCHEDULED} projection — once, each on its own ({@link ProjectionStoreRouting#route}), over the
   * {@link ReadModelStores} (selected and validated once, so a duplicate store name or write target
   * fails as a store error before any registration is routed). The runners register each
   * registration on its route, and the {@link ProjectionIndexDeclarer} declares each {@code
   * ProjectionIndex} on the store its projection is routed to. Present on the runners' own
   * condition (an event store and an offset store); with no registration it routes nothing and
   * touches no store.
   *
   * @param projections all {@link Projection} beans in the context
   * @param env the Micronaut environment for property access
   * @param stores the read-model stores
   * @param subscriptionCheckpoint the event store's subscription checkpoint, where an {@code
   *     AT_LEAST_ONCE_IDEMPOTENT} registration that matches no store is routed
   * @param leadership optional single-active-consumer leadership
   * @return the routes
   * @throws IllegalStateException if the store set is invalid, or a registration cannot be routed
   *     or its routed processor lacks a capability it needs
   * @hidden
   */
  @Singleton
  @Requires(beans = {EventStore.class, OffsetStore.class})
  @Internal
  public ProjectionRoutes projectionRoutes(
      List<Projection> projections,
      Environment env,
      ReadModelStores stores,
      @Named(StreamRuneMicronautModule.SUBSCRIPTION_CHECKPOINT)
          CheckpointTarget subscriptionCheckpoint,
      @Nullable SubscriptionLeadership leadership) {
    var registrations = new ArrayList<ProjectionStoreRouting.Registration>();
    for (var mode : List.of(ProjectionConfig.Mode.CONTINUOUS, ProjectionConfig.Mode.SCHEDULED)) {
      for (var e : discover(projections, env, mode)) {
        registrations.add(
            new ProjectionStoreRouting.Registration(
                e.name(), e.deliveryMode(), e.readModelStore(), e.projection()));
      }
    }
    return ProjectionRoutes.route(
        registrations,
        stores,
        () -> subscriptionCheckpoint,
        leadership != null ? leadership : SubscriptionLeadership.NOOP);
  }

  /**
   * Produces a {@link MultiProjectionRunner} from all enabled CONTINUOUS projections. The bean is
   * only created when at least one enabled CONTINUOUS projection exists (see {@code
   * HasContinuousProjections}) — Micronaut factory methods must not return {@code null}.
   *
   * <p>Each registration is routed to its {@link CheckpointTarget} (see the class javadoc): a
   * {@code TRANSACTIONAL_LOCAL} / {@code EXTERNAL_EFFECT} registration's writes and its checkpoint
   * commit in its store's one transaction.
   *
   * @param projections all {@link Projection} beans in the context
   * @param eventStore the event store
   * @param routes the routes of both runners' registrations ({@link #projectionRoutes}), resolved
   *     where the registrations are routed
   * @param dlqs optional dead-letter stores
   * @param metrics optional metrics collector
   * @param leadership optional single-active-consumer leadership
   * @param classifier optional poison-vs-transient classifier
   * @param healthContributor optional subscription health contributor
   * @param properties the StreamRune configuration properties
   * @param env the Micronaut environment for property access
   * @param tracing the tracing it starts its spans through
   * @param appendSignal the signal that wakes the runner after an append, if any. Without one
   *     {@code AppendSignal.NOOP} is used
   * @param invalidator the application's cache invalidator, resolved only for a projection that
   *     declares {@code invalidatesQueryCache}
   * @return a new runner
   * @throws io.micronaut.context.exceptions.DisabledBeanException if no enabled CONTINUOUS
   *     projection is found: the bean is then absent
   * @throws IllegalStateException if the store set is invalid or a registration cannot be routed
   *     ({@link ProjectionStoreRouting#route})
   * @hidden
   */
  @Singleton
  @Secondary
  @Named(FRAMEWORK_MULTI_RUNNER)
  @Requires(beans = {EventStore.class, OffsetStore.class})
  @Requires(condition = HasContinuousProjections.class)
  // Back off entirely when the application defines its own
  // MultiProjectionRunner — the same self-excluding pattern the StreamRuneMicronautModule
  // background factories use, and the type-level back-off Spring
  // (@ConditionalOnMissingBean(MultiProjectionRunner.class) on streamRuneMultiProjectionRunner) and
  // Quarkus (@DefaultBean on multiProjectionRunner) have always had. @Secondary + @Named alone was
  // NOT parity: @Secondary only demotes in ambiguous single-injection-point selection and never
  // removes the definition, and the named-bean ownership contract below governs only who STARTS a
  // given instance — it says nothing about two DIFFERENT instances covering the same projections.
  // The user's documented path for a custom subscription (a HybridEventSubscription, say, which
  // listens on a LISTEN connection of its own) is to define their own runner over the same
  // @ProjectionConfig beans.
  // The framework then still assembled its runner from ALL of them and the lifecycle started it by
  // name, so both processed projection "orders" concurrently IN ONE PROCESS. The single
  // SubscriptionLeadership bean cannot fence them apart (one LeaseBasedLeadership = one holder id,
  // so both are simultaneously "leader" for the same subscription name): with a non-atomic
  // processor every committed event applies TWICE to the read model, silently; with the atomic
  // processor the two subscriptions race the offset CAS every batch, producing persistent
  // offset-commit conflicts misread as lost leadership. Same damage class as
  // two pollers on one table and double-applied inline
  // projections). @Named is KEPT: StreamRuneLifecycle's @Nullable @Named parameter resolves to null
  // when this definition backs off (a user bean carries a different name), so the user still owns
  // their runner's lifecycle exactly as the named-bean ownership contract intends.
  @Requires(missingBeans = MultiProjectionRunner.class)
  @Bean(preDestroy = "close")
  @Internal
  public MultiProjectionRunner multiProjectionRunner(
      List<Projection> projections,
      EventStore eventStore,
      BeanProvider<ProjectionRoutes> routes,
      List<ProjectionDeadLetterStore> dlqs,
      @Nullable StreamRuneMetrics metrics,
      @Nullable SubscriptionLeadership leadership,
      @Nullable ProjectionErrorClassifier classifier,
      @Nullable SubscriptionHealthContributor healthContributor,
      StreamRuneMicronautProperties properties,
      Environment env,
      StreamRuneTracing tracing,
      @Nullable AppendSignal appendSignal,
      BeanProvider<CacheInvalidator> invalidator) {

    var entries = discover(projections, env, ProjectionConfig.Mode.CONTINUOUS);
    if (entries.isEmpty()) {
      // The condition read a bean's declared type, and the container disabled the bean when the
      // factory created it: as for any bean its factory disables, this one is absent.
      throw new DisabledBeanException("No enabled CONTINUOUS projections found");
    }

    // streamrune.polling-interval / polling-jitter drive the catch-up polling cadence of each
    // projection's event subscription, the safety net. The push is the AppendSignal bean below: on
    // PostgreSQL a PostgresAppendSignal, whose one LISTEN connection wakes every projection's
    // PollingEventSubscription on NOTIFY; the listenNotifyEnabled flag of the config is not read by
    // a PollingEventSubscription. Same wiring as the Spring and Quarkus integrations.
    var subscriptionConfig =
        new SubscriptionConfig(true, properties.pollingInterval(), properties.pollingJitter());

    var builder =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(subscriptionConfig)
            // The append signal (SQLite's file signal, PostgreSQL's NOTIFY) wakes each
            // subscription.
            .appendSignal(appendSignal != null ? appendSignal : AppendSignal.NOOP)
            // Each projection's batches start projection/{name}/process.
            .tracing(tracing);

    SubscriptionLeadership resolvedLeadership =
        leadership != null ? leadership : SubscriptionLeadership.NOOP;

    // Propagate the metrics collector (e.g. the auto-configured MicrometerStreamRuneMetrics) so
    // projections.* meters are recorded; absent collector leaves projection metrics unchanged.
    if (metrics != null) {
      builder.metrics(metrics);
    }

    // Thread the single-active-consumer leadership bean (LeaseBasedLeadership when a
    // DataSource is present and the knob is on) into every per-projection runner; NOOP (always
    // leader) when absent.
    builder.leadership(resolvedLeadership);

    // Optional user-supplied poison-vs-transient classifier; DEFAULT when absent.
    if (classifier != null) {
      builder.classifier(classifier);
    }

    // Wire the subscription health contributor so each continuous projection registers its live
    // subscription and feeds delivery outcomes; absent contributor leaves health tracking a no-op.
    if (healthContributor != null) {
      builder.healthContributor(healthContributor);
    }

    ProjectionDeadLetterStore dlq = resolveSingleDlq(dlqs);
    if (dlq != null) {
      builder.deadLetterStore(dlq);
    } else {
      requireNoDlqStrategy(entries);
    }

    // Each registration is routed on its own: the runner sets no runner-wide offset store or
    // processor, so every registration reads and commits through the pair it was routed to.
    ProjectionRoutes routed = routes.get();
    for (var e : entries) {
      builder.register(
          ProjectionName.of(e.name()),
          registered(e, () -> orNull(invalidator)),
          e.errorStrategy(),
          e.deliveryMode(),
          routed.target(e.name()),
          ProjectionStartSetting.applyTo(
              ProjectionOptions.DEFAULT.batching(
                  ProjectionBatchingSetting.resolve(e.config(), textOf(env))),
              e.config(),
              textOf(env)));
    }

    return builder.build();
  }

  /**
   * Produces a {@link ScheduledProjectionRunner} from all enabled SCHEDULED projections. The bean
   * is only created when at least one enabled SCHEDULED projection exists (see {@code
   * HasScheduledProjections}).
   *
   * <p>Each registration is routed as the continuous runner's are ({@link #multiProjectionRunner}).
   *
   * @param projections all {@link Projection} beans in the context
   * @param eventStore the event store
   * @param routes the routes of both runners' registrations ({@link #projectionRoutes}), resolved
   *     where the registrations are routed
   * @param dlqs optional dead-letter stores
   * @param metrics optional metrics collector
   * @param leadership optional single-active-consumer leadership
   * @param classifier optional poison-vs-transient classifier
   * @param healthContributor optional subscription health contributor
   * @param env the Micronaut environment for property access
   * @param tracing the tracing it starts its spans through
   * @param invalidator the application's cache invalidator, resolved only for a projection that
   *     declares {@code invalidatesQueryCache}
   * @return a new runner
   * @throws io.micronaut.context.exceptions.DisabledBeanException if no enabled SCHEDULED
   *     projection is found: the bean is then absent
   * @throws IllegalStateException if a projection has no cron, the store set is invalid, or a
   *     registration cannot be routed ({@link ProjectionStoreRouting#route})
   * @hidden
   */
  @Singleton
  @Secondary
  @Named(FRAMEWORK_SCHEDULED_RUNNER)
  @Requires(beans = {EventStore.class, OffsetStore.class})
  @Requires(condition = HasScheduledProjections.class)
  // See {@link #multiProjectionRunner} — a user-supplied runner
  // must REPLACE this default, not run beside it against the same @ProjectionConfig projections.
  @Requires(missingBeans = ScheduledProjectionRunner.class)
  @Bean(preDestroy = "close")
  @Internal
  public ScheduledProjectionRunner scheduledProjectionRunner(
      List<Projection> projections,
      EventStore eventStore,
      BeanProvider<ProjectionRoutes> routes,
      List<ProjectionDeadLetterStore> dlqs,
      @Nullable StreamRuneMetrics metrics,
      @Nullable SubscriptionLeadership leadership,
      @Nullable ProjectionErrorClassifier classifier,
      @Nullable SubscriptionHealthContributor healthContributor,
      Environment env,
      StreamRuneTracing tracing,
      BeanProvider<CacheInvalidator> invalidator) {

    var entries = discover(projections, env, ProjectionConfig.Mode.SCHEDULED);
    if (entries.isEmpty()) {
      // The condition read a bean's declared type, and the container disabled the bean when the
      // factory created it: as for any bean its factory disables, this one is absent.
      throw new DisabledBeanException("No enabled SCHEDULED projections found");
    }

    var builder = ScheduledProjectionRunner.builder().eventStore(eventStore).tracing(tracing);

    SubscriptionLeadership resolvedLeadership =
        leadership != null ? leadership : SubscriptionLeadership.NOOP;

    // Propagate the metrics collector so projections.* meters are recorded for scheduled runs;
    // absent collector leaves projection metrics unchanged.
    if (metrics != null) {
      builder.metrics(metrics);
    }

    // Only a leader drains on each tick; NOOP (always leader) when no leadership bean exists.
    builder.leadership(resolvedLeadership);

    // Optional user-supplied poison-vs-transient classifier; DEFAULT when absent.
    if (classifier != null) {
      builder.classifier(classifier);
    }

    // Wire the subscription health contributor so each scheduled projection registers itself and
    // feeds per-chunk outcomes; absent contributor leaves health tracking a no-op.
    if (healthContributor != null) {
      builder.healthContributor(healthContributor);
    }

    ProjectionDeadLetterStore dlq = resolveSingleDlq(dlqs);
    if (dlq != null) {
      builder.deadLetterStore(dlq);
    } else {
      requireNoDlqStrategy(entries);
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
    ProjectionRoutes routed = routes.get();
    for (var e : entries) {
      builder.register(
          ProjectionName.of(e.name()),
          registered(e, () -> orNull(invalidator)),
          e.cron(),
          e.errorStrategy(),
          e.deliveryMode(),
          routed.target(e.name()),
          ProjectionStartSetting.applyTo(
              ProjectionOptions.DEFAULT.batching(
                  ProjectionBatchingSetting.resolve(e.config(), textOf(env))),
              e.config(),
              textOf(env)));
    }

    return builder.build();
  }

  /**
   * Produces an {@link InlineProjectionInterceptor} from all enabled INLINE projections. The bean
   * is only created when at least one enabled INLINE projection exists (see {@code
   * HasInlineProjections}). Every INLINE projection must declare {@code AT_LEAST_ONCE_IDEMPOTENT};
   * each one is logged once at INFO and recorded on the {@code delivery_mode} gauge when a metrics
   * bean exists.
   *
   * @param context the context whose {@link Projection} beans it discovers
   * @param env the Micronaut environment for property access
   * @param metrics optional metrics collector
   * @param tracing the tracing it starts its spans through
   * @return a new interceptor
   * @throws io.micronaut.context.exceptions.DisabledBeanException if no enabled INLINE projection
   *     is found: the bean is then absent
   */
  @Singleton
  @Secondary
  // Back off entirely when the application defines its own
  // InlineProjectionInterceptor. @Secondary only demotes single-candidate resolution; the command
  // bus injects List<CommandInterceptor>, and collection injection INCLUDES @Secondary beans — so
  // without missingBeans a user override JOINED the framework default in the chain and both after()
  // hooks ran, applying every inline projection to each committed event TWICE (double-counted read
  // models, duplicate rows) with no error or log. CommandInterceptorOrdering.sorted() only sorts;
  // it does not dedupe by type. Matches Spring's @ConditionalOnMissingBean and Quarkus's
  // @DefaultBean back-off semantics for the same bean.
  @Requires(missingBeans = InlineProjectionInterceptor.class)
  @Requires(condition = HasInlineProjections.class)
  public InlineProjectionInterceptor inlineProjectionInterceptor(
      ApplicationContext context,
      Environment env,
      @Nullable StreamRuneMetrics metrics,
      StreamRuneTracing tracing) {

    // Entered again while its condition or discovery creates a projection, or while the
    // CacheInvalidator of one is resolved: that bean needs the bus.
    requireNoInlineCycle();
    return buildInlineProjectionInterceptor(
        candidatesWhileTheBusIsBuilt(context),
        env,
        metrics,
        tracing,
        () -> context.findBean(CacheInvalidator.class).orElse(null));
  }

  /**
   * As {@link #inlineProjectionInterceptor(ApplicationContext, Environment, StreamRuneMetrics,
   * StreamRuneTracing)}, over projection beans already created, without a {@link CacheInvalidator}.
   */
  InlineProjectionInterceptor inlineProjectionInterceptorOf(
      List<Projection> projections,
      Environment env,
      @Nullable StreamRuneMetrics metrics,
      StreamRuneTracing tracing) {
    return buildInlineProjectionInterceptor(
        candidates(projections), env, metrics, tracing, () -> null);
  }

  private static InlineProjectionInterceptor buildInlineProjectionInterceptor(
      List<Candidate> candidates,
      Environment env,
      @Nullable StreamRuneMetrics metrics,
      StreamRuneTracing tracing,
      Supplier<@Nullable CacheInvalidator> invalidator) {
    var entries = discoverCandidates(candidates, env, EnumSet.of(ProjectionConfig.Mode.INLINE));
    if (entries.isEmpty()) {
      // The condition read a bean's declared type, and the container disabled the bean when the
      // factory created it: as for any bean its factory disables, this one is absent.
      throw new DisabledBeanException("No enabled INLINE projections found");
    }

    var builder = InlineProjectionInterceptor.builder();
    // The tracing meets the metrics bean here: one guard for the inline projections, which
    // counts its failures there.
    StreamRuneTracing inlineTracing = org.streamrune.runtime.GuardedTracing.of(tracing, metrics);
    for (var e : entries) {
      // INLINE has no checkpoint to be transactional with: only AT_LEAST_ONCE_IDEMPOTENT boots.
      ProjectionStoreRouting.requireInlineMode(e.name(), e.deliveryMode());
      warnNoInlineRecoveryPath(e.name());
      ProjectionStartSetting.requireNoneInline(e.config(), textOf(env));
      ProjectionBatchingSetting.warnOfInlineSizes(e.config(), textOf(env), log::warn);
      log.info(ProjectionStoreRouting.INLINE_INFO, LogSanitizer.sanitizeForLog(e.name()));
      if (metrics != null) {
        metrics.recordProjectionDeliveryMode(ProjectionName.of(e.name()), e.deliveryMode());
      }
      ProjectionName name = ProjectionName.of(e.name());
      builder.register(
          name,
          TracingProjectionDecorator.traced(name, registeredInline(e, invalidator), inlineTracing));
    }

    return builder.build();
  }

  /**
   * The projection a registration runs: the discovered bean, inside a {@link CacheAwareProjection}
   * when it declares {@code invalidatesQueryCache} and the application has a {@link
   * CacheInvalidator}. The invalidator is resolved for such a projection only: it needs the caching
   * query bus and, through it, the application's {@code QueryAuthorizer}.
   *
   * @param invalidator resolves the application's invalidator, {@code null} when there is none
   */
  private static Projection registered(
      DiscoveredEntry e, Supplier<@Nullable CacheInvalidator> invalidator) {
    if (!e.invalidatesQueryCache()) {
      return e.projection();
    }
    CacheInvalidator resolved = invalidator.get();
    if (resolved == null) {
      log.info(
          ProjectionDiscoveryMessages.NO_CACHE_INVALIDATOR_INFO,
          LogSanitizer.sanitizeForLog(e.name()));
      return e.projection();
    }
    log.info(
        ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO, LogSanitizer.sanitizeForLog(e.name()));
    return new CacheAwareProjection(e.projection(), resolved);
  }

  /**
   * As {@link #registered}, while the command bus is built: it marks the projection whose {@link
   * CacheInvalidator} it resolves (see {@link #RESOLVING_THE_INVALIDATOR_OF}).
   */
  private static Projection registeredInline(
      DiscoveredEntry e, Supplier<@Nullable CacheInvalidator> invalidator) {
    RESOLVING_THE_INVALIDATOR_OF.set(e.name());
    try {
      return registered(e, invalidator);
    } finally {
      RESOLVING_THE_INVALIDATOR_OF.remove();
    }
  }

  /** The provider's bean, or {@code null} without one; several beans fail as an injected one. */
  private static @Nullable CacheInvalidator orNull(BeanProvider<CacheInvalidator> invalidator) {
    return invalidator.isPresent() ? invalidator.get() : null;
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
   * {@link ProjectionConfig.Mode}), out of this factory's reach.
   *
   * <p>Until then, surface the risk at boot instead of leaving it documented only in {@code
   * InlineProjectionInterceptor}'s javadoc — a WARN (not a hard failure: every current INLINE
   * deployment would trip it, and some inline projections are legitimately cheap/idempotent enough
   * that an operator has already accepted this risk) so it shows up where operators actually look.
   */
  private static void warnNoInlineRecoveryPath(String projectionName) {
    log.warn(INLINE_NO_RECOVERY_WARNING_TEMPLATE, LogSanitizer.sanitizeForLog(projectionName));
  }

  /**
   * Package-private (not a string literal inline in {@link #warnNoInlineRecoveryPath}) so a test
   * can reconstruct the exact formatted message via {@code
   * org.slf4j.helpers.MessageFormatter.format(...)} without depending on a real logging backend —
   * when this was written this module's test environment bound SLF4J to a NOP logger, so no
   * appender/handler-based capture (Logback or JUL, contrast the Spring and Quarkus siblings of
   * this same fix) could observe anything logged here; a real Micronaut deployment always ships a
   * real logging backend, so that was a test-environment limitation, not a production gap.
   */
  static final String INLINE_NO_RECOVERY_WARNING_TEMPLATE =
      "Projection '{}' is registered in INLINE mode with no automatic recovery path: if its"
          + " process() throws, the triggering command still reports SUCCESS and that command's"
          + " read-model update is silently and permanently lost (see"
          + " InlineProjectionInterceptor's javadoc). Consider whether this projection's failure"
          + " mode is acceptable, or register a companion CONTINUOUS/SCHEDULED projection under a"
          + " different name over the same read model as a recovery path.";

  // === conditions ===

  /**
   * Reads the property through {@link org.streamrune.integration.RelaxedBoolean}, as Quarkus's
   * {@code ProjectionProducer} and this same class's OWN per-projection {@code enabled} flag (see
   * {@link ProjectionModeCondition}, below, and {@code discover()}) do. A literal
   * {@code @Requires(property = ..., notEquals = "false")} would treat a non-canonical FALSE
   * spelling ({@code off}, {@code no}, {@code 0}) as "not equal to false" and leave this whole
   * factory ENABLED, the opposite of the operator's intent. Absent (or blank) defaults to enabled.
   *
   * <p>Public only because Micronaut instantiates it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class AutoDiscoveryEnabled implements Condition {
    @Override
    public boolean matches(ConditionContext context) {
      if (!(context.getBeanContext() instanceof ApplicationContext applicationContext)) {
        return true;
      }
      return org.streamrune.integration.RelaxedBoolean.parse(
          applicationContext
              .getProperty("streamrune.projections.auto-discovery.enabled", String.class)
              .orElse(null),
          true);
    }
  }

  /**
   * Matches when at least one enabled CONTINUOUS projection bean exists. Public only because
   * Micronaut instantiates it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class HasContinuousProjections extends ProjectionModeCondition {
    /** Creates the condition. */
    public HasContinuousProjections() {
      // Instantiated by Micronaut for @Requires(condition = ...); the mode is all it carries.
    }

    @Override
    ProjectionConfig.Mode mode() {
      return ProjectionConfig.Mode.CONTINUOUS;
    }
  }

  /**
   * Matches when at least one enabled SCHEDULED projection bean exists. Public only because
   * Micronaut instantiates it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class HasScheduledProjections extends ProjectionModeCondition {
    /** Creates the condition. */
    public HasScheduledProjections() {
      // Instantiated by Micronaut for @Requires(condition = ...); the mode is all it carries.
    }

    @Override
    ProjectionConfig.Mode mode() {
      return ProjectionConfig.Mode.SCHEDULED;
    }
  }

  /**
   * Matches when at least one enabled INLINE projection bean exists. Public only because Micronaut
   * instantiates it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class HasInlineProjections extends ProjectionModeCondition {
    /** Creates the condition. */
    public HasInlineProjections() {
      // Instantiated by Micronaut for @Requires(condition = ...); the mode is all it carries.
    }

    @Override
    ProjectionConfig.Mode mode() {
      return ProjectionConfig.Mode.INLINE;
    }
  }

  /**
   * Condition that matches when at least one enabled {@link ProjectionConfig}-annotated {@link
   * Projection} bean of the given mode exists, by the rules of the factory methods' discovery. It
   * reads a bean's declared type without creating the bean; a factory method that finds no enabled
   * projection after all (the container disabled a bean when the factory created it) disables its
   * own bean, as the container disables any bean its factory refuses.
   *
   * <p>The mode is a method, not a field: Micronaut instantiates a condition into the bean
   * definition's compile-time annotation metadata, which a GraalVM native image keeps in its image
   * heap, and a {@link ProjectionConfig.Mode} held there failed the native build ("An object of
   * type 'org.streamrune.core.ProjectionConfig$Mode' was found in the image heap"; the enum is
   * initialized at run time). {@code ArchitectureTest} keeps every condition free of instance
   * state.
   */
  abstract static class ProjectionModeCondition implements Condition {

    /** The projection mode this condition looks for; read when {@link #matches} runs. */
    abstract ProjectionConfig.Mode mode();

    @Override
    public boolean matches(ConditionContext context) {
      if (!(context.getBeanContext() instanceof ApplicationContext applicationContext)) {
        return false;
      }
      ProjectionConfig.Mode mode = mode();
      boolean whileTheBusIsBuilt = mode == ProjectionConfig.Mode.INLINE;
      if (whileTheBusIsBuilt) {
        // Entered again while it creates a projection: that one needs the bus.
        requireNoInlineCycle();
      }
      // The configuration the declared type shows decides without creating the bean, which can
      // need the command bus that this condition's bean is collected into; only a bean whose type
      // does not show one is created to read it.
      for (Candidate candidate : candidates(applicationContext, whileTheBusIsBuilt)) {
        if (candidate.declared() != null) {
          if (candidate.declared().mode() == mode
              && enabled(applicationContext, candidate.declared())) {
            return true;
          }
          continue;
        }
        for (ProjectionInOrder bean : candidate.beans().get()) {
          ProjectionConfig pc = findProjectionConfig(bean.projection().getClass());
          if (pc != null && pc.mode() == mode && enabled(applicationContext, pc)) {
            return true;
          }
        }
      }
      return false;
    }
  }

  // === discovery + property override ===

  /**
   * How many projections the integration runs, for the startup line: those {@link #discover}
   * registers in each mode whose runner or interceptor this factory defines in the context, a
   * runner only while the {@link StreamRuneLifecycle} that starts it is there too ({@code
   * streamrune.runner-lifecycle-enabled}). The factory defines none of them while auto-discovery is
   * off, and not the one of a mode whose runner or interceptor the application declares itself. No
   * runner or interceptor is created.
   */
  static int runningProjectionCount(ApplicationContext context) {
    boolean startsRunners = context.containsBean(StreamRuneLifecycle.class);
    var modes = EnumSet.noneOf(ProjectionConfig.Mode.class);
    for (var mode : ProjectionConfig.Mode.values()) {
      boolean runs =
          switch (mode) {
            case CONTINUOUS ->
                startsRunners
                    && context.containsBean(
                        MultiProjectionRunner.class, Qualifiers.byName(FRAMEWORK_MULTI_RUNNER));
            case SCHEDULED ->
                startsRunners
                    && context.containsBean(
                        ScheduledProjectionRunner.class,
                        Qualifiers.byName(FRAMEWORK_SCHEDULED_RUNNER));
            case INLINE ->
                context.getBeanDefinitions(InlineProjectionInterceptor.class).stream()
                    .anyMatch(
                        definition ->
                            definition
                                .getDeclaringType()
                                .filter(ProjectionFactory.class::equals)
                                .isPresent());
          };
      if (runs) {
        modes.add(mode);
      }
    }
    return modes.isEmpty()
        ? 0
        : discover(
                List.copyOf(context.getBeansOfType(Projection.class)),
                context.getEnvironment(),
                modes)
            .size();
  }

  /** The configuration of every {@link ProjectionConfig} projection bean, enabled or not. */
  private static List<ProjectionConfig> declared(ApplicationContext context) {
    var declared = new ArrayList<ProjectionConfig>();
    for (Candidate candidate : candidates(context, false)) {
      if (candidate.declared() != null) {
        declared.add(candidate.declared());
        continue;
      }
      for (ProjectionInOrder bean : candidate.beans().get()) {
        ProjectionConfig config = findProjectionConfig(bean.projection().getClass());
        if (config != null) {
          declared.add(config);
        }
      }
    }
    return declared;
  }

  /** Whether this factory's discovery runs in the application. */
  private static boolean discovers(ApplicationContext context) {
    return RelaxedBoolean.parse(
        context
            .getProperty("streamrune.projections.auto-discovery.enabled", String.class)
            .orElse(null),
        true);
  }

  /**
   * Refuses the start when an enabled continuous or scheduled projection has an {@link EventStore}
   * to read and no {@link OffsetStore} to keep its position in: the runners' beans need both, so
   * the projection would never run, without a word. A mode whose runner the application declares
   * itself is not checked.
   *
   * @throws IllegalStateException naming the projections
   */
  static void requireOffsetStore(ApplicationContext context) {
    if (!discovers(context)
        || !context.containsBean(EventStore.class)
        || context.containsBean(OffsetStore.class)) {
      return;
    }
    List<String> stranded =
        declared(context).stream()
            .filter(config -> enabled(context, config))
            .filter(
                config ->
                    switch (config.mode()) {
                      case CONTINUOUS -> !context.containsBean(MultiProjectionRunner.class);
                      case SCHEDULED -> !context.containsBean(ScheduledProjectionRunner.class);
                      case INLINE -> false;
                    })
            .map(config -> LogSanitizer.sanitizeForLog(config.name()))
            .sorted()
            .toList();
    if (!stranded.isEmpty()) {
      throw new IllegalStateException(
          "No OffsetStore bean: the projection runners keep the position of a projection in it, so "
              + String.join(", ", stranded)
              + " would never run. Define a DataSource bean (the backend's offset store is then"
              + " used) or an OffsetStore bean, or disable the projection with"
              + " streamrune.projections.<name>.enabled=false.");
    }
  }

  /**
   * Refuses a {@code streamrune.projections.<name>.batch-size}, {@code .fetch-size} or {@code
   * .start-at} whose name is no {@link ProjectionConfig} projection of the application: the
   * discovery looks the keys up by the names of the projections it found, so such a key would be
   * read by nothing. A key from an environment variable is not checked: a variable is upper case
   * with underscores for every separator, which cannot be told apart from another name.
   *
   * @throws IllegalStateException naming every refused key and the projections there are
   */
  static void requireKnownNames(ApplicationContext context) {
    if (!discovers(context)) {
      return;
    }
    Map<String, PropertySource.PropertyConvention> keys = new TreeMap<>();
    for (PropertySource source : context.getEnvironment().getPropertySources()) {
      if (source.getConvention() == PropertySource.PropertyConvention.ENVIRONMENT_VARIABLE) {
        continue;
      }
      for (String key : source) {
        if (ProjectionNameCheck.resembles(key)) {
          keys.put(key, source.getConvention());
        }
      }
    }
    if (!keys.isEmpty()) {
      ProjectionNameCheck.require(
          keys.keySet(),
          declared(context).stream().map(ProjectionConfig::name).toList(),
          key -> {
            var alone =
                new PropertySourcePropertyResolver(
                    PropertySource.of(
                        "key",
                        Map.of(key, "set"),
                        keys.get(key),
                        PropertySource.Origin.of("streamrune")));
            return asked -> alone.getProperty(asked, String.class).isPresent();
          });
    }
  }

  private static List<DiscoveredEntry> discover(
      List<Projection> projections, Environment env, ProjectionConfig.Mode mode) {
    return discover(projections, env, EnumSet.of(mode));
  }

  private static List<DiscoveredEntry> discover(
      List<Projection> projections, Environment env, Set<ProjectionConfig.Mode> modes) {
    return discoverCandidates(candidates(projections), env, modes);
  }

  /** How an application breaks the cycle {@link #CREATING_FOR_THE_BUS} detects. */
  private static final String INLINE_CYCLE_REMEDY =
      "inject Provider<CommandBus> or BeanProvider<CommandBus>";

  /**
   * The projection bean definition the inline interceptor's condition or discovery on this thread
   * is creating, or {@code null}. Creating it can need the command bus, whose interceptors include
   * the inline interceptor: its condition or its factory method is then entered again on the same
   * thread while it waits for that bean, and refuses the start, naming it, instead of recursing
   * until the stack overflows.
   */
  private static final ThreadLocal<BeanDefinition<?>> CREATING_FOR_THE_BUS = new ThreadLocal<>();

  /**
   * The name of the inline projection whose {@link CacheInvalidator} this thread is resolving, or
   * {@code null}. Creating the invalidator can need the command bus, through the query cache's
   * authorizer for example: the inline interceptor's condition or factory method is then entered
   * again on the same thread, and refuses the start as for {@link #CREATING_FOR_THE_BUS}.
   */
  private static final ThreadLocal<String> RESOLVING_THE_INVALIDATOR_OF = new ThreadLocal<>();

  /**
   * A projection bean discovery may register: the {@code @ProjectionConfig} its declared type
   * shows, if it shows one, and how to get the bean, or the beans of a container bean, each with
   * its order. The inline discovery does not create a bean whose declared type shows a disabled
   * configuration or another mode, and reads the configuration a declared type shows rather than
   * its instance's.
   */
  private record Candidate(
      @Nullable ProjectionConfig declared, Supplier<List<ProjectionInOrder>> beans) {}

  /** A discovered registration and the order of its bean. */
  private record EntryInOrder(int order, DiscoveredEntry entry) {}

  /** A projection bean and its order: {@code @Order} on its definition, or {@code Ordered}. */
  private record ProjectionInOrder(Projection projection, int order) {}

  /** The candidates of beans the container has created already, in their order in the list. */
  private static List<Candidate> candidates(List<Projection> projections) {
    return projections.stream()
        .map(p -> new Candidate(null, () -> List.of(new ProjectionInOrder(p, 0))))
        .toList();
  }

  /**
   * The candidates of every projection bean definition, for the inline interceptor's discovery,
   * which runs while the command bus is built: each bean it creates is marked (see {@link
   * #CREATING_FOR_THE_BUS}).
   */
  private static List<Candidate> candidatesWhileTheBusIsBuilt(ApplicationContext context) {
    return candidates(context, true);
  }

  /**
   * The candidates of every projection bean definition. Their beans are collected as {@code
   * getBeansOfType} collects them: a definition the container disables when it creates the bean
   * ({@code DisabledBeanException}) has none, a container definition (a {@code List<Projection>}
   * bean) has its elements, and each has the order of its definition's {@code @Order} or of its
   * {@code Ordered} instance.
   *
   * @param whileTheBusIsBuilt whether the inline interceptor's condition or discovery asks, which
   *     mark each bean they create (see {@link #CREATING_FOR_THE_BUS})
   */
  private static List<Candidate> candidates(
      ApplicationContext context, boolean whileTheBusIsBuilt) {
    return context.getBeanDefinitions(Projection.class).stream()
        .map(
            definition ->
                new Candidate(
                    findProjectionConfig(definition.getBeanType()),
                    () -> create(context, definition, whileTheBusIsBuilt)))
        .toList();
  }

  /** The projections a definition gives: its bean, a container bean's elements, or none. */
  private static List<ProjectionInOrder> create(
      ApplicationContext context,
      BeanDefinition<Projection> definition,
      boolean whileTheBusIsBuilt) {
    if (whileTheBusIsBuilt) {
      CREATING_FOR_THE_BUS.set(definition);
    }
    Object bean;
    try {
      bean = context.getBean(definition);
    } catch (DisabledBeanException _) {
      // As getBeansOfType: a bean its factory disables is absent.
      return List.of();
    } finally {
      if (whileTheBusIsBuilt) {
        CREATING_FOR_THE_BUS.remove();
      }
    }
    var projections = new ArrayList<ProjectionInOrder>();
    if (definition.isContainerType() && bean instanceof Iterable<?> elements) {
      elements.forEach(element -> addProjection(projections, definition, element));
    } else if (definition.isContainerType() && bean instanceof Object[] elements) {
      for (Object element : elements) {
        addProjection(projections, definition, element);
      }
    } else {
      addProjection(projections, definition, bean);
    }
    return projections;
  }

  private static void addProjection(
      List<ProjectionInOrder> projections,
      BeanDefinition<Projection> definition,
      @Nullable Object bean) {
    if (bean instanceof Projection projection) {
      projections.add(
          new ProjectionInOrder(
              projection, OrderUtil.getOrder(definition.getAnnotationMetadata(), bean)));
    }
  }

  /**
   * Refuses the start when the inline interceptor's condition or factory method is entered while
   * one of them creates a projection bean on this thread, or while the factory method resolves the
   * {@link CacheInvalidator} of an inline projection: that bean needs the command bus.
   */
  private static void requireNoInlineCycle() {
    String resolving = RESOLVING_THE_INVALIDATOR_OF.get();
    if (resolving != null) {
      throw new IllegalStateException(
          ProjectionDiscoveryMessages.cacheInvalidatorNeedsTheCommandBus(
              resolving, INLINE_CYCLE_REMEDY));
    }
    BeanDefinition<?> creating = CREATING_FOR_THE_BUS.get();
    if (creating == null) {
      return;
    }
    Class<?> type = creating.getBeanType();
    ProjectionConfig declared = findProjectionConfig(type);
    throw new IllegalStateException(
        declared != null
            ? ProjectionDiscoveryMessages.dependsOnWhatRunsIt(
                declared.name(), ProjectionConfig.Mode.INLINE, "CommandBus", INLINE_CYCLE_REMEDY)
            : ProjectionDiscoveryMessages.undeclaredProjectionNeedsTheCommandBus(
                type.getName(),
                creating.getDeclaringType().orElse(type).getName(),
                INLINE_CYCLE_REMEDY));
  }

  private static List<DiscoveredEntry> discoverCandidates(
      List<Candidate> candidates, Environment env, Set<ProjectionConfig.Mode> modes) {

    var seen = new HashSet<String>();
    var ordered = new ArrayList<EntryInOrder>();

    for (Candidate candidate : candidates) {
      ProjectionConfig declared = candidate.declared();
      if (declared != null && !(modes.contains(declared.mode()) && enabled(env, declared))) {
        requireUniqueName(seen, declared.name());
        continue;
      }
      for (ProjectionInOrder bean : candidate.beans().get()) {
        ProjectionConfig pc =
            declared != null ? declared : findProjectionConfig(bean.projection().getClass());
        if (pc == null) {
          continue;
        }

        String name = pc.name();
        requireUniqueName(seen, name);
        if (!enabled(env, pc) || !modes.contains(pc.mode())) {
          continue;
        }

        ProjectionErrorStrategy strategy =
            ProjectionErrorStrategySetting.resolve(
                env.getProperty(PROJECTION_PROPERTY_PREFIX + name + ".error-strategy", String.class)
                    .orElse(null),
                pc.errorStrategy(),
                name);

        ordered.add(
            new EntryInOrder(
                bean.order(),
                new DiscoveredEntry(
                    name,
                    bean.projection(),
                    pc.cron(),
                    strategy,
                    pc.deliveryMode(),
                    pc.readModelStore(),
                    pc.invalidatesQueryCache(),
                    pc)));
      }
    }

    // A stable sort: beans of one order keep the order of their definitions.
    ordered.sort(Comparator.comparingInt(EntryInOrder::order));
    return ordered.stream().map(EntryInOrder::entry).toList();
  }

  /** Whether {@code streamrune.projections.<name>.enabled} leaves the projection enabled. */
  private static boolean enabled(
      io.micronaut.core.value.PropertyResolver properties, ProjectionConfig pc) {
    return org.streamrune.integration.RelaxedBoolean.parse(
        properties
            .getProperty(PROJECTION_PROPERTY_PREFIX + pc.name() + ".enabled", String.class)
            .orElse(null),
        true);
  }

  private static void requireUniqueName(Set<String> seen, String name) {
    if (!seen.add(name)) {
      throw new IllegalStateException(ProjectionDiscoveryMessages.duplicateName(name));
    }
  }

  /**
   * Walks the class hierarchy to find {@link ProjectionConfig}, supporting Micronaut-proxied beans
   * where the annotation may be on a superclass.
   */
  private static ProjectionConfig findProjectionConfig(Class<?> clazz) {
    while (clazz != null && clazz != Object.class) {
      ProjectionConfig pc = clazz.getAnnotation(ProjectionConfig.class);
      if (pc != null) {
        return pc;
      }
      clazz = clazz.getSuperclass();
    }
    return null;
  }

  /**
   * The {@link ProjectionDeadLetterStore} the runners dead-letter to: the one bean, or the
   * {@code @Primary} one of several. Several without a primary one are refused, as on Spring and
   * Quarkus: the first of them would take the dead letters by chance.
   *
   * @return the store, or {@code null} when none is present
   */
  ProjectionDeadLetterStore resolveSingleDlq(List<ProjectionDeadLetterStore> dlqs) {
    return PrimaryBean.of(
        dlqs,
        beanContext,
        ProjectionDeadLetterStore.class,
        count ->
            "Multiple ProjectionDeadLetterStore beans are present ("
                + count
                + ") but StreamRune cannot decide which to use for projection dead-lettering —"
                + " silently picking the first would route dead-lettered events to an arbitrary"
                + " store. Ensure exactly one ProjectionDeadLetterStore bean is resolvable (remove"
                + " duplicates or qualify one with @Primary).");
  }

  private static void requireNoDlqStrategy(List<DiscoveredEntry> entries) {
    boolean any = entries.stream().anyMatch(e -> e.errorStrategy() == ProjectionErrorStrategy.DLQ);
    if (any) {
      throw new IllegalStateException(
          "DLQ error strategy requested but no ProjectionDeadLetterStore bean is available");
    }
  }

  /** The text of a property by its name, {@code null} when it is not set. */
  private static UnaryOperator<String> textOf(Environment env) {
    return key -> env.getProperty(key, String.class).orElse(null);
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
