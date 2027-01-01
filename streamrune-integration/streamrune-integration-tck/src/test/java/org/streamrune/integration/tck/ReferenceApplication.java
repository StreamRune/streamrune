package org.streamrune.integration.tck;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.TracerProvider;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.CommandAuthorizationPolicy;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxOrderingViolationException;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.integration.AuthorizationExceptionMapping;
import org.streamrune.integration.BackendSelection;
import org.streamrune.integration.CommandDeadLetterRetentionValidator;
import org.streamrune.integration.CommandNamesWiring;
import org.streamrune.integration.ConfigurationSpelling;
import org.streamrune.integration.EventTypeRegistryWiringMessages;
import org.streamrune.integration.ListenNotifySetting;
import org.streamrune.integration.MisspelledPropertyNames;
import org.streamrune.integration.OutboxWiringMessages;
import org.streamrune.integration.ProjectionBatchingSetting;
import org.streamrune.integration.ProjectionDiscoveryMessages;
import org.streamrune.integration.ProjectionStartSetting;
import org.streamrune.integration.RequestIdentityPolicy;
import org.streamrune.integration.SagaParallelismSetting;
import org.streamrune.integration.SingleActiveConsumerSetting;
import org.streamrune.integration.SnapshotPurgeSetting;
import org.streamrune.integration.SseAuthorizer;
import org.streamrune.integration.StartupSettings;
import org.streamrune.integration.SubscriptionLeadershipResolution;
import org.streamrune.integration.tck.ContractBeans.ApplicationAuthorizationHandler;
import org.streamrune.integration.tck.ContractBeans.ApplicationDomainExceptionHandler;
import org.streamrune.integration.tck.ContractBeans.BackendOutboxStore;
import org.streamrune.integration.tck.ContractBeans.BusQueryAuthorizer;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractProjection;
import org.streamrune.integration.tck.ContractBeans.ContractScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.DefaultAliasProjection;
import org.streamrune.integration.tck.ContractBeans.DispatchingRoute;
import org.streamrune.integration.tck.ContractBeans.EffectRecordingProjection;
import org.streamrune.integration.tck.ContractBeans.EvictingInlineProjection;
import org.streamrune.integration.tck.ContractBeans.RecordingAuditStore;
import org.streamrune.runtime.BackgroundStopTimeout;
import org.streamrune.runtime.CacheAwareProjection;
import org.streamrune.runtime.CacheInvalidator;
import org.streamrune.runtime.CachingQueryBus;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.DerivedCommandTypes;
import org.streamrune.runtime.GraalJitGuard;
import org.streamrune.runtime.InboxRetentionSweeper;
import org.streamrune.runtime.InlineProjectionInterceptor;
import org.streamrune.runtime.LocalStripedLocker;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.OpenTelemetryTracing;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.OutboxRetentionSweeper;
import org.streamrune.runtime.SagaAppendSignal;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaDeadLetterRetentionSweeper;
import org.streamrune.runtime.SagaLeaseWiring;
import org.streamrune.runtime.SagaParallelismDefault;
import org.streamrune.runtime.SagaParallelismSettings;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.SagaTypeOwnership;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.SimpleQueryBus;
import org.streamrune.runtime.SseEventFeed;
import org.streamrune.runtime.SseEventPublisher;
import org.streamrune.runtime.TracingCommandInterceptor;
import org.streamrune.runtime.TracingProjectionDecorator;
import org.streamrune.runtime.TracingSettings;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * An application that keeps every rule of {@link IntegrationWiringContract} with a few lines each,
 * through the integration-api pieces the three integrations share: what the contract's own tests
 * run it against. {@link Rule} names the rules; an application started with one of them in {@code
 * broken} does not keep it, which is how the contract's tests show that each test fails on an
 * application that breaks its rule.
 */
final class ReferenceApplication implements Application {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(ContractBeans.ContractCommandExecuted.class)
          .registerState("ContractCommandState", ContractBeans.ContractCommandState.class)
          .build();

  /** The rules the reference application keeps unless told to break one. */
  enum Rule {
    OUTBOX_RELAY,
    ONE_LEADERSHIP,
    SNAPSHOT_PURGE_DECISION,
    DEAD_LETTER_RETENTION,
    FAIL_CLOSED_IDENTITY,
    HEALTH_DETAILS,
    HEALTH_READS_THE_HEAD,
    UNGATED_SAGA_WARNING,
    ONE_RUNNER_OF_EACH_KIND,
    RUNNERS_STOP_FIRST,
    DOCUMENTED_DEFAULTS,
    ROUTE_CALLER_AUDITED,
    DENIAL_ANSWERS_403,
    DENIAL_MAPPING_SWITCH,
    APPLICATION_DENIAL_HANDLER_WINS,
    APPLICATION_SUPERTYPE_HANDLER_WINS,
    BUS_ANSWERS_BY_RUNNER_RULES,
    JVM_CHECK_OPT_OUT_REACHES_THE_BUS,
    STORE_TRACED,
    EVENT_STORE_SWITCH,
    AREA_SWITCHES,
    MASTER_SWITCH,
    APPLICATION_TRACING_WINS,
    ONE_COMMAND_INTERCEPTOR,
    GLOBAL_OPENTELEMETRY,
    NOOP_WITHOUT_OPENTELEMETRY,
    OPENTELEMETRY_SWITCHED_OFF,
    ASYNC_CONTINUES_TRACE,
    APPLICATION_LOCKER_TRACED,
    TRACING_FAILURES_COUNTED,
    READABLE_VALUES,
    MISSPELLED_NAMES,
    ZERO_WITH_ITS_UNIT,
    LOCK_TIMEOUT,
    STOP_TIMEOUT_REACHES_THE_LOOPS,
    STOP_TIMEOUT_FLOOR,
    BARE_NUMBERS,
    SWITCHES,
    GLOBAL_SAGA_PARALLELISM,
    BUILDER_SAGA_PARALLELISM,
    SUBSCRIPTION_SAGA_PARALLELISM,
    KNOWN_SAGA_SUBSCRIPTIONS,
    BACKEND_STORES_EXPOSED,
    DEFAULT_ALIAS_ROUTED,
    OUTBOX_IN_THE_APPEND,
    SINGLE_INSTANCE_REFUSES_A_LEASE,
    STARTUP_LINE_COUNTS_RUNNING_PROJECTIONS,
    STARTUP_LINE_LEAVES_OUT_REPLACED_MODES,
    INLINE_PROJECTION_NEEDING_THE_BUS_REFUSED,
    CONTINUOUS_PROJECTIONS_EVICT,
    SCHEDULED_PROJECTIONS_EVICT,
    INLINE_PROJECTIONS_EVICT,
    EVICTING_KEEPS_THE_ERROR_STRATEGY,
    CONTINUOUS_PROJECTIONS_SIZED,
    CONTINUOUS_SIZE_PROPERTIES,
    SCHEDULED_PROJECTIONS_SIZED,
    ONE_SIZE_FOLLOWS_THE_OTHER,
    BATCH_ABOVE_THE_PAGE_REFUSED,
    UNREADABLE_SIZES_REFUSED,
    INLINE_SIZES_WARNED,
    DISABLED_SIZES_NOT_READ,
    DECLARED_START_APPLIED,
    START_PROPERTY_WINS,
    HISTORY_WITHOUT_A_START_REFUSED,
    UNREADABLE_START_REFUSED,
    INLINE_START_REFUSED,
    DISABLED_START_NOT_READ,
    MISSING_INVALIDATOR_STARTS,
    EVICTS_THE_QUERY_CACHE,
    ONE_CACHE_INVALIDATOR,
    INVALIDATOR_NEEDING_THE_BUS_REFUSED,
    CACHE_AWARE_PROJECTION_BEAN_IGNORED,
    APPENDS_WAKE_SUBSCRIPTIONS,
    APPENDS_WAKE_THE_RELAY,
    APPLICATION_APPEND_SIGNAL_WINS,
    UPCASTERS_CHECKED,
    EVENT_TYPE_REGISTRY_DECLARED,
    COMMAND_BUS_BUILT_AT_START,
    COMMAND_NAMES_APPLIED,
    COMMAND_TYPE_REGISTRY_APPLIED,
    ONE_SOURCE_OF_COMMAND_NAMES,
    ONE_COMMAND_NAMES,
    IGNORED_COMMAND_NAMES_REFUSED,
    EVERY_BUS_BUILT_WITH_THE_NAMES,
    BUSES_NAME_ALIKE,
    BUSES_SHARE_NO_NAME,
    ONE_COMMAND_TYPE_REGISTRY,
    RUNNER_READS_THE_BUS_NAMES,
    UNCLAIMED_SAGA_TYPES_REFUSED,
    OTHER_SERVICE_TYPES_READ,
    TIMEOUT_RUNNERS_COMPARED,
    UNREADABLE_SAGA_STORE_REFUSED,
    SAGA_STORES_READ_AFTER_THE_MIGRATION,
    LEADERSHIP_READ_BY_THE_SAGA_TYPE_CHECK,
    SAGA_TYPES_WATCHED,
    UNCHECKED_CONSTRAINTS_REFUSED,
    VALIDATION_SWITCH_READ,
    NO_VALIDATION_WARNING_WITHOUT_CONSTRAINTS
  }

  /** The durations among the keys the contract sets, read as an integration binds them. */
  private static final Set<String> DURATION_KEYS =
      Set.of(
          "streamrune.lock-timeout",
          "streamrune.outbox.flush-interval",
          "streamrune.inbox.retention-max-age",
          "streamrune.dead-letter.retention-max-age",
          "streamrune.dead-letter.retry-interval",
          "streamrune.saga.compensation-retry-interval",
          "streamrune.polling-interval",
          "streamrune.polling-jitter",
          "streamrune.retry-initial-delay",
          "streamrune.outbox.retry-initial-delay",
          "streamrune.sse.polling-interval",
          ListenNotifySetting.MIN_INTERVAL_PROPERTY,
          StartupSettings.BACKGROUND_STOP_TIMEOUT);

  /** The whole numbers among the keys the contract sets. */
  private static final Set<String> INTEGER_KEYS =
      Set.of("streamrune.stripe-count", "streamrune.dead-letter.max-retries");

  /** A duration in the short form: a whole number and its unit. */
  private static final Pattern SHORT_DURATION = Pattern.compile("(-?\\d+)(ms|s|m|h|d)");

  private final List<Object> beans;
  private final String failure;
  private final List<String> logLines = new CopyOnWriteArrayList<>();
  private final Map<String, String> properties;
  private final Set<Rule> broken;
  private final DataSource dataSource;
  private HttpServer server;
  private Thread runner;
  private VirtualThreadCommandBus commandBus;
  private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
  private EventStore eventStore;
  private ReferenceBackendStores stores;
  // The append signal the integration hands its subscriptions and its relay.
  private AppendSignal signal = AppendSignal.NOOP;
  private MultiProjectionRunner projectionRunner;

  /** What an application that breaks the one-runner rule hands out: a runner beside the running. */
  private Supplier<MultiProjectionRunner> unstartedCopy;

  private ScheduledProjectionRunner scheduledRunner;
  private SseEventFeed sseEventFeed;
  private OutboxPoller outboxPoller;
  private final List<SagaCompensationRetrySweeper<?>> compensationRetrySweepers = new ArrayList<>();

  /** What each database holds, for the next application started on it. */
  private static final Map<DataSource, Map<String, Object>> DATABASES =
      Collections.synchronizedMap(new WeakHashMap<>());

  @SuppressWarnings("unchecked")
  private static <T> T kept(DataSource database, String what, Supplier<T> empty) {
    return (T)
        DATABASES
            .computeIfAbsent(database, _ -> new ConcurrentHashMap<>())
            .computeIfAbsent(what, _ -> empty.get());
  }

  private ReferenceApplication(
      DataSource dataSource,
      Map<String, String> properties,
      Set<Class<?>> extraBeans,
      Set<Rule> broken) {
    this.dataSource = dataSource;
    this.properties = properties;
    this.broken = broken.isEmpty() ? EnumSet.noneOf(Rule.class) : EnumSet.copyOf(broken);
    this.beans =
        extraBeans.stream()
            .filter(beanClass -> !ContractBeans.injected(beanClass))
            .filter(beanClass -> beanClass != ContractBeans.NoEventTypeRegistry.class)
            .map(ContractBeans::create)
            .collect(Collectors.toCollection(ArrayList::new));
    if (dataSource == null && !extraBeans.contains(ContractBeans.NoEventTypeRegistry.class)) {
      // The registry the application's in-memory store reads with, declared beside that store.
      beans.add(TYPES);
    }
    String refusal = null;
    try {
      validate();
      tracing = tracing();
      if (keeps(Rule.TRACING_FAILURES_COUNTED)) {
        // The one guard of the tracing, bound to the application's metrics.
        List<org.streamrune.core.StreamRuneMetrics> metrics =
            beansOf(org.streamrune.core.StreamRuneMetrics.class);
        tracing =
            org.streamrune.runtime.GuardedTracing.of(
                tracing,
                metrics.isEmpty()
                    ? org.streamrune.core.StreamRuneMetrics.NOOP
                    : metrics.getFirst());
      }
      if (beansOf(StreamRuneTracing.class).isEmpty()) {
        beans.add(tracing);
      }
      openBackend();
      eventStore = eventStore();
      if (beansOf(EventStore.class).isEmpty()) {
        beans.add(eventStore);
      }
      openQueryBus(extraBeans);
      buildDeadLetterRetry();
      // An application that breaks the rule builds its bus when the first command needs it, which
      // the start never reaches: whatever its builder refuses is refused after the start.
      // A command bus the application builds itself takes the place of the integration's.
      if (commandBus == null
          && keeps(Rule.COMMAND_BUS_BUILT_AT_START)
          && beansOf(VirtualThreadCommandBus.class).isEmpty()) {
        commandBus = commandBusBuilder().build();
      }
      if (commandBus != null) {
        beans.add(commandBus);
      }
      validateCommandNames();
      validateCommandConstraints();
      createBusDependentBeans(extraBeans);
      buildBackgroundLoops();
      startTracedRunners();
      startRunner();
      startServer();
      logStartupLine();
    } catch (RuntimeException e) {
      refusal = e.getMessage();
    }
    this.failure = refusal;
  }

  /**
   * Command validation as an integration without a Bean Validation provider runs it: a registered
   * command that declares constraints refuses the start while validation is enabled; without one,
   * the start goes on and logs the INFO line that validation has nothing to check.
   */
  private void validateCommandConstraints() {
    boolean enabled =
        !"false".equalsIgnoreCase(properties.get("streamrune.validation-enabled"))
            || !keeps(Rule.VALIDATION_SWITCH_READ);
    if (!enabled || commandBus == null) {
      return;
    }
    List<Class<?>> constrained =
        CommandConstraints.constrainedCommandTypes(commandBus.registeredCommandTypes());
    if (!constrained.isEmpty() && keeps(Rule.UNCHECKED_CONSTRAINTS_REFUSED)) {
      throw new IllegalStateException(
          CommandConstraints.noProviderRefusal(
              constrained, "a Bean Validation provider", "no provider in the reference"));
    }
    if (keeps(Rule.NO_VALIDATION_WARNING_WITHOUT_CONSTRAINTS)) {
      logLines.add(
          "INFO org.streamrune.reference.CommandValidation: "
              + CommandConstraints.NOTHING_TO_VALIDATE);
    } else {
      logLines.add(
          "WARN org.streamrune.reference.CommandValidation: no Bean Validation provider, command"
              + " validation is DISABLED");
    }
  }

  static ReferenceApplication start(
      DataSource dataSource,
      Map<String, String> properties,
      Set<Class<?>> extraBeans,
      Set<Rule> broken) {
    return new ReferenceApplication(dataSource, properties, extraBeans, broken);
  }

  /**
   * Creates the constructor-injected beans, each of which takes the command bus. An enabled {@code
   * INLINE} projection among them refuses the start: the bus is built from the inline projections,
   * so the projection could be created neither before nor after it.
   */
  private void createBusDependentBeans(Set<Class<?>> extraBeans) {
    for (Class<?> beanClass : extraBeans) {
      if (!ContractBeans.injected(beanClass)) {
        continue;
      }
      ProjectionConfig config = beanClass.getAnnotation(ProjectionConfig.class);
      if (config != null
          && config.mode() == ProjectionConfig.Mode.INLINE
          && runs(config)
          && keeps(Rule.INLINE_PROJECTION_NEEDING_THE_BUS_REFUSED)) {
        throw new IllegalStateException(
            ProjectionDiscoveryMessages.dependsOnWhatRunsIt(
                config.name(), config.mode(), "CommandBus", "resolve it when it is used"));
      }
      try {
        beans.add(beanClass.getConstructor(CommandBus.class).newInstance(commandBus));
      } catch (ReflectiveOperationException e) {
        throw new IllegalArgumentException(
            beanClass.getName() + " needs a public constructor taking a CommandBus", e);
      }
    }
  }

  /**
   * The application's query bus: the plain one, or with the query cache on the caching one with its
   * invalidator, unless the application declares its own. The caching bus needs the application's
   * authorizer: an authorizer that needs the command bus leaves an inline projection that evicts no
   * order to be built in.
   */
  private void openQueryBus(Set<Class<?>> extraBeans) {
    if (!"true".equals(properties.get("streamrune.query-cache.enabled"))) {
      beans.add(new SimpleQueryBus());
      return;
    }
    List<Projection> evictingInline =
        beansOf(Projection.class).stream()
            .filter(p -> p instanceof EvictingInlineProjection)
            .toList();
    if (extraBeans.contains(BusQueryAuthorizer.class)
        && !evictingInline.isEmpty()
        && keeps(Rule.INVALIDATOR_NEEDING_THE_BUS_REFUSED)) {
      throw new IllegalStateException(
          ProjectionDiscoveryMessages.cacheInvalidatorNeedsTheCommandBus(
              EvictingInlineProjection.NAME, "resolve it when it is used"));
    }
    CachingQueryBus caching = CachingQueryBus.builder().delegate(new SimpleQueryBus()).build();
    beans.add(caching);
    if (beansOf(CacheInvalidator.class).isEmpty()) {
      CacheInvalidator nothing = _ -> {};
      beans.add(keeps(Rule.EVICTS_THE_QUERY_CACHE) ? caching.cacheInvalidator() : nothing);
    }
  }

  /**
   * The projection an integration registers: the bean, inside a {@link CacheAwareProjection} when
   * it declares {@code invalidatesQueryCache} and the application has a {@link CacheInvalidator},
   * unless the rule of its mode is broken.
   */
  private Projection registered(Projection projection, Rule rule) {
    ProjectionConfig config = projection.getClass().getAnnotation(ProjectionConfig.class);
    if (!config.invalidatesQueryCache()) {
      return projection;
    }
    List<CacheInvalidator> invalidators = beansOf(CacheInvalidator.class);
    if (invalidators.isEmpty()) {
      if (!keeps(Rule.MISSING_INVALIDATOR_STARTS)) {
        throw new IllegalStateException("no CacheInvalidator bean");
      }
      logLines.add(
          "INFO org.streamrune.reference.Projections: "
              + ProjectionDiscoveryMessages.NO_CACHE_INVALIDATOR_INFO.replace("{}", config.name()));
      return projection;
    }
    if (invalidators.size() > 1 && keeps(Rule.ONE_CACHE_INVALIDATOR)) {
      throw new IllegalStateException("Multiple CacheInvalidator beans exist");
    }
    logLines.add(
        "INFO org.streamrune.reference.Projections: "
            + ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO.replace("{}", config.name()));
    return keeps(rule) ? new CacheAwareProjection(projection, invalidators.getFirst()) : projection;
  }

  /** The application's projection beans of {@code mode}, as the integration discovers them. */
  private List<Projection> discovered(ProjectionConfig.Mode mode) {
    return beansOf(Projection.class).stream()
        .filter(
            projection -> {
              var config = projection.getClass().getAnnotation(ProjectionConfig.class);
              if (config == null || config.mode() != mode) {
                return false;
              }
              if (!keeps(Rule.DISABLED_SIZES_NOT_READ)) {
                sizes(config);
              }
              if (!keeps(Rule.DISABLED_START_NOT_READ)) {
                options(config);
              }
              return runs(config);
            })
        .toList();
  }

  private ProjectionErrorStrategy errorStrategy(ProjectionConfig config) {
    String override = properties.get("streamrune.projections." + config.name() + ".error-strategy");
    return override == null || !keeps(Rule.EVICTING_KEEPS_THE_ERROR_STRATEGY)
        ? config.errorStrategy()
        : ProjectionErrorStrategy.valueOf(override);
  }

  /**
   * The sizes the projection runs with, as the integrations resolve them. Each broken rule drops
   * what its test asserts: the sizes of a mode, the properties, the size that follows the other, or
   * a refusal.
   */
  private ProjectionBatching sizes(ProjectionConfig config) {
    boolean read =
        switch (config.mode()) {
          case CONTINUOUS -> keeps(Rule.CONTINUOUS_PROJECTIONS_SIZED);
          case SCHEDULED -> keeps(Rule.SCHEDULED_PROJECTIONS_SIZED);
          case INLINE -> false;
        };
    if (!read) {
      return ProjectionBatching.DEFAULT;
    }
    UnaryOperator<String> lookup =
        keeps(Rule.CONTINUOUS_SIZE_PROPERTIES) ? properties::get : _ -> null;
    ProjectionBatching sizes;
    try {
      sizes = ProjectionBatchingSetting.resolve(config, lookup);
    } catch (IllegalStateException refusal) {
      Rule rule =
          refusal.getMessage().contains("is above the fetch size")
              ? Rule.BATCH_ABOVE_THE_PAGE_REFUSED
              : Rule.UNREADABLE_SIZES_REFUSED;
      if (keeps(rule)) {
        throw refusal;
      }
      return ProjectionBatching.DEFAULT;
    }
    return keeps(Rule.ONE_SIZE_FOLLOWS_THE_OTHER)
        ? sizes
        : new ProjectionBatching(
            sizes.batchSize(), Math.min(sizes.fetchSize(), ProjectionBatching.DEFAULT.fetchSize()));
  }

  /**
   * The options of the projection's registration: its sizes and its start, as the integrations
   * resolve them. Each broken rule drops what its test asserts.
   */
  private ProjectionOptions options(ProjectionConfig config) {
    ProjectionOptions sized = ProjectionOptions.DEFAULT.batching(sizes(config));
    if (!keeps(Rule.DECLARED_START_APPLIED)) {
      return sized;
    }
    try {
      return ProjectionStartSetting.applyTo(
          sized, config, keeps(Rule.START_PROPERTY_WINS) ? properties::get : _ -> null);
    } catch (IllegalStateException refusal) {
      if (keeps(Rule.UNREADABLE_START_REFUSED)) {
        throw refusal;
      }
      return sized;
    }
  }

  /** The integration's startup line, with the count of the projections it runs. */
  private void logStartupLine() {
    long projections =
        beans.stream()
            .map(bean -> bean.getClass().getAnnotation(ProjectionConfig.class))
            .filter(config -> config != null && runs(config))
            .count();
    if (!keeps(Rule.CACHE_AWARE_PROJECTION_BEAN_IGNORED)) {
      projections += beansOf(CacheAwareProjection.class).size();
    }
    logLines.add(
        "INFO org.streamrune.integration.tck.ReferenceApplication: StreamRune vdev | EventStore:"
            + " present | Crypto: none | Projections: "
            + projections
            + " active");
  }

  /**
   * Whether the integration runs a projection: auto-discovery is on and the projection is not
   * disabled, and the application declares no runner or interceptor of its mode. A broken rule
   * drops its half of the condition.
   */
  private boolean runs(ProjectionConfig config) {
    boolean enabled =
        !"false".equals(properties.get("streamrune.projections.auto-discovery.enabled"))
            && !"false"
                .equals(properties.get("streamrune.projections." + config.name() + ".enabled"));
    Class<?> carrier =
        switch (config.mode()) {
          case CONTINUOUS -> MultiProjectionRunner.class;
          case SCHEDULED -> ScheduledProjectionRunner.class;
          case INLINE -> InlineProjectionInterceptor.class;
        };
    boolean replaced = beans.stream().anyMatch(carrier::isInstance);
    return (enabled || !keeps(Rule.STARTUP_LINE_COUNTS_RUNNING_PROJECTIONS))
        && (!replaced || !keeps(Rule.STARTUP_LINE_LEAVES_OUT_REPLACED_MODES));
  }

  /** The selected backend: {@code streamrune.backend}, {@code postgres} when it is not set. */
  private String backend() {
    return properties.getOrDefault(BackendSelection.PROPERTY, "postgres");
  }

  private boolean keeps(Rule rule) {
    return !broken.contains(rule);
  }

  private <T> List<T> beansOf(Class<T> type) {
    return beans.stream().filter(type::isInstance).map(type::cast).toList();
  }

  private void validate() {
    if (dataSource != null
        && "sqlite".equals(backend())
        && keeps(Rule.SINGLE_INSTANCE_REFUSES_A_LEASE)) {
      SingleActiveConsumerSetting.enabled(
          properties.get(SingleActiveConsumerSetting.PROPERTY), backend());
    }
    List<String> spelling = new ArrayList<>();
    if (keeps(Rule.MISSPELLED_NAMES)) {
      spelling.addAll(MisspelledPropertyNames.problems(DURATION_KEYS, properties::containsKey));
    }
    properties.forEach(
        (key, value) -> {
          if (keeps(Rule.BARE_NUMBERS)
              && DURATION_KEYS.contains(key)
              && ConfigurationSpelling.isBareNumber(value)) {
            spelling.add(ConfigurationSpelling.bareNumber(key, value));
          }
          if (keeps(Rule.SWITCHES) && isSwitch(key) && !ConfigurationSpelling.isSwitch(value)) {
            spelling.add(ConfigurationSpelling.notASwitch(key, value));
          }
        });
    ConfigurationSpelling.refuse(spelling);
    if (keeps(Rule.READABLE_VALUES)) {
      List<String> unreadable = new ArrayList<>();
      properties.forEach(
          (key, value) -> {
            try {
              if (DURATION_KEYS.contains(key)) {
                duration(value);
              } else if (INTEGER_KEYS.contains(key)) {
                Integer.parseInt(value);
              }
            } catch (RuntimeException _) {
              unreadable.add(key + "=" + value);
            }
          });
      if (!unreadable.isEmpty()) {
        throw new IllegalStateException("cannot read " + String.join(", ", unreadable));
      }
    }
    if (keeps(Rule.LOCK_TIMEOUT)) {
      try {
        AggregateLocker.requireValidTimeout(
            durationOf("streamrune.lock-timeout", Duration.ofSeconds(5)),
            "streamrune.lock-timeout");
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException(e.getMessage(), e);
      }
    }
    if (keeps(Rule.STOP_TIMEOUT_FLOOR)) {
      StartupSettings.requireBackgroundStopTimeout(
          durationOf(
              StartupSettings.BACKGROUND_STOP_TIMEOUT,
              StartupSettings.BACKGROUND_STOP_TIMEOUT_DEFAULT));
    }
    if (keeps(Rule.OUTBOX_RELAY)
        && Boolean.parseBoolean(properties.get("streamrune.outbox.enabled"))
        && !beansOf(OutboxStore.class).isEmpty()
        && beansOf(OutboxPublisher.class).isEmpty()) {
      throw new IllegalStateException(OutboxWiringMessages.noPublisher());
    }
    List<SubscriptionLeadership> leaderships = beansOf(SubscriptionLeadership.class);
    if (keeps(Rule.ONE_LEADERSHIP) && leaderships.size() > 1) {
      throw SubscriptionLeadershipResolution.ambiguous(
          leaderships.stream().map(l -> l.getClass().getName()).toList(), "as the default");
    }
    if (keeps(Rule.SNAPSHOT_PURGE_DECISION) && !beansOf(CryptoEngine.class).isEmpty()) {
      SnapshotPurgeSetting.parse(properties.get(SnapshotPurgeSetting.PROPERTY))
          .withoutSnapshotPurge(List.of());
    }
    if (keeps(Rule.DEAD_LETTER_RETENTION)
        && !beansOf(CommandInbox.class).isEmpty()
        && !beansOf(DeadLetterQueue.class).isEmpty()) {
      CommandDeadLetterRetentionValidator.validate(
          durationOf("streamrune.dead-letter.retention-max-age", Duration.ofDays(7)),
          Duration.ofDays(7));
    }
    @SuppressWarnings("unchecked")
    List<SagaRunner<?>> runners = (List<SagaRunner<?>>) (List<?>) beansOf(SagaRunner.class);
    SubscriptionLeadership leadership =
        leaderships.isEmpty() ? SubscriptionLeadership.NOOP : leaderships.getFirst();
    if (keeps(Rule.UNGATED_SAGA_WARNING)
        && SagaLeaseWiring.warnUngatedUnderLeadership(runners, leadership) > 0) {
      // The contract's only saga runner declares the contract's saga type.
      logLines.add(
          "WARN org.streamrune.runtime.SagaLeaseWiring: Saga type "
              + ContractBeans.CONTRACT_SAGA.value()
              + " is delivered on every replica: its SagaRunner carries no lease.");
    }
    checkSagaParallelism(runners);
    checkSagaTypes(runners, leadership);
  }

  /**
   * The integrations' saga type checks: a {@code SagaTimeoutRunner} of a type no runner drives is
   * reported, and sagas of a type no runner drives refuse the start unless {@code
   * streamrune.saga.other-service-types} lists it. An application that breaks {@link
   * Rule#TIMEOUT_RUNNERS_COMPARED} reports nothing, one that breaks {@link
   * Rule#UNCLAIMED_SAGA_TYPES_REFUSED} reads no stored saga type, one that breaks {@link
   * Rule#OTHER_SERVICE_TYPES_READ} ignores the property, one that breaks {@link
   * Rule#LEADERSHIP_READ_BY_THE_SAGA_TYPE_CHECK} asks no lease.
   */
  private void checkSagaTypes(List<SagaRunner<?>> runners, SubscriptionLeadership leadership) {
    @SuppressWarnings("unchecked")
    List<SagaTimeoutRunner<?>> timeoutRunners =
        (List<SagaTimeoutRunner<?>>) (List<?>) beansOf(SagaTimeoutRunner.class);
    if (keeps(Rule.TIMEOUT_RUNNERS_COMPARED) && !runners.isEmpty()) {
      List<org.streamrune.core.types.SagaType> unmatched =
          SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas(runners, timeoutRunners);
      if (!unmatched.isEmpty()) {
        logLines.add(
            "WARN org.streamrune.runtime.SagaTypeOwnership: The SagaTimeoutRunner beans of the saga"
                + " types "
                + unmatched
                + " match no SagaRunner of this application");
      }
    }
    if (dataSource != null && !keeps(Rule.SAGA_STORES_READ_AFTER_THE_MIGRATION)) {
      logLines.add(
          "WARN org.streamrune.runtime.SagaTypeOwnership: The saga types stored by the saga store"
              + " could not be read before the schema migration");
    }
    List<SagaStore> stores = beansOf(SagaStore.class);
    if (keeps(Rule.UNCLAIMED_SAGA_TYPES_REFUSED) && !stores.isEmpty()) {
      String listed = properties.get("streamrune.saga.other-service-types");
      try {
        SagaTypeOwnership.requireNoUnclaimedRows(
            runners,
            timeoutRunners,
            stores,
            List.of(),
            keeps(Rule.LEADERSHIP_READ_BY_THE_SAGA_TYPE_CHECK) ? leadership : null,
            listed == null || !keeps(Rule.OTHER_SERVICE_TYPES_READ)
                ? List.of()
                : List.of(listed.split(",")));
      } catch (IllegalStateException unreadable) {
        if (keeps(Rule.UNREADABLE_SAGA_STORE_REFUSED)
            || !unreadable.getMessage().contains("cannot be read")) {
          throw unreadable;
        }
      }
    }
  }

  /**
   * The integrations' late saga parallelism check: the settings reach the runners, a
   * per-subscription value that names no bound subscription refuses the start, and each runner logs
   * its line. An application that breaks {@link Rule#GLOBAL_SAGA_PARALLELISM} hands the runners no
   * settings, one that breaks {@link Rule#BUILDER_SAGA_PARALLELISM} hands a set global value to
   * every bound subscription as its own, over the builder, one that breaks {@link
   * Rule#SUBSCRIPTION_SAGA_PARALLELISM} drops the per-subscription values, one that breaks {@link
   * Rule#KNOWN_SAGA_SUBSCRIPTIONS} does not refuse an unknown name.
   */
  private void checkSagaParallelism(List<SagaRunner<?>> runners) {
    Map<String, String> bySubscription = new LinkedHashMap<>();
    properties.forEach(
        (key, value) -> {
          if (key.startsWith(SagaParallelismSetting.SUBSCRIPTIONS_PREFIX)
              && key.endsWith(SagaParallelismSetting.SUBSCRIPTION_SUFFIX)) {
            bySubscription.put(
                key.substring(
                    SagaParallelismSetting.SUBSCRIPTIONS_PREFIX.length(),
                    key.length() - SagaParallelismSetting.SUBSCRIPTION_SUFFIX.length()),
                value);
          }
        });
    SagaParallelismSetting.Parsed parsed =
        SagaParallelismSetting.parse(
            properties.get(SagaParallelismSetting.PROPERTY), bySubscription);
    Map<String, Integer> applied =
        new LinkedHashMap<>(
            keeps(Rule.SUBSCRIPTION_SAGA_PARALLELISM) ? parsed.bySubscription() : Map.of());
    if (!keeps(Rule.BUILDER_SAGA_PARALLELISM)
        && properties.containsKey(SagaParallelismSetting.PROPERTY)) {
      for (SagaRunner<?> runner : runners) {
        runner
            .boundSubscriptionNames()
            .forEach(name -> applied.putIfAbsent(name.value(), parsed.global()));
      }
    }
    SagaParallelismSettings settings = new SagaParallelismSettings(parsed.global(), applied);
    if (keeps(Rule.GLOBAL_SAGA_PARALLELISM)) {
      SagaParallelismDefault.apply(runners, settings);
    }
    if (keeps(Rule.KNOWN_SAGA_SUBSCRIPTIONS)) {
      SagaParallelismDefault.requireKnownSubscriptions(
          runners, new SagaParallelismSettings(parsed.global(), parsed.bySubscription()));
    }
    for (String line : SagaParallelismDefault.startupLines(runners, 1)) {
      logLines.add("INFO org.streamrune.reference.SagaParallelismStartupCheck: " + line);
    }
  }

  /**
   * The duration {@code key} is set to, or {@code fallback} when it is not set. An application that
   * breaks {@link Rule#ZERO_WITH_ITS_UNIT} binds the fallback in the place of a zero.
   */
  private Duration durationOf(String key, Duration fallback) {
    String value = properties.get(key);
    if (value == null) {
      return fallback;
    }
    Duration duration = duration(value);
    return duration.isZero() && !keeps(Rule.ZERO_WITH_ITS_UNIT) ? fallback : duration;
  }

  /**
   * Whether {@code key} is a switch: a {@code streamrune.*} key ending in {@code enabled}, except
   * the ones read through {@code RelaxedBoolean}.
   */
  private static boolean isSwitch(String key) {
    return key.endsWith("enabled")
        && !key.equals("streamrune.subscription.single-active-consumer.enabled")
        && !key.startsWith("streamrune.projections.");
  }

  /**
   * A duration in the short form ({@code 0s}, {@code 500ms}, {@code 7d}) or ISO-8601; a number
   * without a unit is milliseconds, as Spring reads it.
   */
  private static Duration duration(String value) {
    if (ConfigurationSpelling.isBareNumber(value)) {
      return Duration.ofMillis(Long.parseLong(value.strip()));
    }
    Matcher matcher = SHORT_DURATION.matcher(value);
    if (!matcher.matches()) {
      return Duration.parse(value);
    }
    long amount = Long.parseLong(matcher.group(1));
    return switch (matcher.group(2)) {
      case "ms" -> Duration.ofMillis(amount);
      case "s" -> Duration.ofSeconds(amount);
      case "m" -> Duration.ofMinutes(amount);
      case "h" -> Duration.ofHours(amount);
      default -> Duration.ofDays(amount);
    };
  }

  /**
   * The tracing an integration builds: the application's {@code StreamRuneTracing} bean, or the one
   * over its {@code OpenTelemetry} bean or else the global OpenTelemetry, under the {@code
   * streamrune.tracing.*} switches; {@code NOOP} with the master switch off or without a tracer
   * provider.
   */
  private StreamRuneTracing tracing() {
    List<StreamRuneTracing> own = beansOf(StreamRuneTracing.class);
    if (keeps(Rule.APPLICATION_TRACING_WINS) && !own.isEmpty()) {
      return own.getFirst();
    }
    TracingSettings settings = settings(keeps(Rule.AREA_SWITCHES));
    if (keeps(Rule.MASTER_SWITCH) && !settings.enabled()) {
      return StreamRuneTracing.NOOP;
    }
    if (keeps(Rule.OPENTELEMETRY_SWITCHED_OFF)
        && org.streamrune.integration.OpenTelemetrySwitches.switchedOffBy(
                org.streamrune.integration.OpenTelemetrySwitches.SDK, properties::get)
            .isPresent()) {
      return StreamRuneTracing.NOOP;
    }
    List<OpenTelemetry> beansOfOpenTelemetry = beansOf(OpenTelemetry.class);
    OpenTelemetry source =
        !beansOfOpenTelemetry.isEmpty()
            ? beansOfOpenTelemetry.getFirst()
            : keeps(Rule.GLOBAL_OPENTELEMETRY) ? GlobalOpenTelemetry.get() : OpenTelemetry.noop();
    if (keeps(Rule.NOOP_WITHOUT_OPENTELEMETRY)
        && source.getTracerProvider() == TracerProvider.noop()) {
      return StreamRuneTracing.NOOP;
    }
    return OpenTelemetryTracing.of(
        source, keeps(Rule.MASTER_SWITCH) ? settings : settings(keeps(Rule.AREA_SWITCHES), true));
  }

  /** {@code tracing} with the seam's default propagation, which carries no trace context. */
  private static StreamRuneTracing withoutPropagation(StreamRuneTracing tracing) {
    return new StreamRuneTracing() {
      @Override
      public boolean enabled(TracingArea area) {
        return tracing.enabled(area);
      }

      @Override
      public org.streamrune.core.tracing.TraceScope start(
          TracingArea area,
          String spanName,
          org.streamrune.core.tracing.SpanKind kind,
          org.streamrune.core.tracing.SpanAttributes attributes,
          org.streamrune.core.tracing.SpanLink link,
          org.streamrune.core.tracing.SpanBaggage baggage) {
        return tracing.start(area, spanName, kind, attributes, link, baggage);
      }
    };
  }

  private TracingSettings settings(boolean areas) {
    return settings(areas, !"false".equals(properties.get("streamrune.tracing.enabled")));
  }

  private TracingSettings settings(boolean areas, boolean enabled) {
    var settings = TracingSettings.builder().enabled(enabled);
    if (areas) {
      for (TracingArea area : TracingArea.values()) {
        settings.area(
            area, !"false".equals(properties.get(IntegrationWiringContract.areaKey(area))));
      }
    }
    return settings.build();
  }

  /**
   * The event store: with a database, the store an integration builds on it, traced (a serializing
   * in-memory store stands in for PostgreSQL); without one, the application's in-memory store,
   * which the integration does not build and does not trace.
   */
  private EventStore eventStore() {
    if (dataSource == null) {
      return new InMemoryEventStore(TYPES);
    }
    var store =
        kept(dataSource, "events", () -> new InMemoryEventStore(declaredEventTypes(), null));
    if (keeps(Rule.UPCASTERS_CHECKED)) {
      store.withUpcasters(beansOf(EventUpcaster.class));
    }
    if (!keeps(Rule.STORE_TRACED)) {
      return signalling(withOutbox(store));
    }
    StreamRuneTracing storeTracing =
        keeps(Rule.EVENT_STORE_SWITCH) || beansOf(OpenTelemetry.class).isEmpty()
            ? tracing
            : OpenTelemetryTracing.of(
                beansOf(OpenTelemetry.class).getFirst(), TracingSettings.allEnabled());
    return signalling(withOutbox(store.withTracing(storeTracing)));
  }

  /** {@code store} giving the stores' append signal after each append, as SQLite's does. */
  private EventStore signalling(EventStore store) {
    return new FaultInjectingEventStore(store) {
      @Override
      public AppendResult append(
          StreamId streamId, List<org.streamrune.core.EventEnvelope> events, Version expected) {
        AppendResult result = super.append(streamId, events, expected);
        stores.signal();
        return result;
      }
    };
  }

  /**
   * With a database, opens the stores of the backend, exposes them as the application's {@code
   * BackendStores} bean beside the subscription checkpoint they hold, and builds the outbox store
   * the application declares from them. An application that breaks {@link
   * Rule#BACKEND_STORES_EXPOSED} exposes another bundle than the one its stores come from.
   */
  private void openBackend() {
    if (dataSource == null) {
      return;
    }
    stores = kept(dataSource, "stores", () -> new ReferenceBackendStores(backend()));
    beans.add(keeps(Rule.BACKEND_STORES_EXPOSED) ? stores : new ReferenceBackendStores(backend()));
    beans.add(stores.offsetStore());
    // The application's own signal replaces the backend's, unless the rule is broken: then the
    // backend's is the one resolved and handed on.
    List<AppendSignal> own = beansOf(AppendSignal.class);
    if (!own.isEmpty() && keeps(Rule.APPLICATION_APPEND_SIGNAL_WINS)) {
      signal = own.getFirst();
    } else {
      signal = stores.appendSignal();
      beans.addFirst(signal);
    }
    if (keeps(Rule.APPENDS_WAKE_SUBSCRIPTIONS)) {
      @SuppressWarnings("unchecked")
      List<SagaRunner<?>> runners = (List<SagaRunner<?>>) (List<?>) beansOf(SagaRunner.class);
      SagaAppendSignal.supply(runners, signal);
    }
    if (!beansOf(BackendOutboxStore.class).isEmpty()) {
      beans.add(BackendOutboxStore.from(stores));
    }
  }

  /**
   * {@code store} writing the entries of the application's {@code OutboxEventMapper} into its
   * outbox store with each append, when the application declares both: the entries are checked
   * before the events are stored, so an append whose outbox write fails stores neither, as one
   * transaction would. An application that breaks {@link Rule#OUTBOX_IN_THE_APPEND} stores the
   * events first and writes the entries afterwards.
   */
  private EventStore withOutbox(EventStore store) {
    List<OutboxEventMapper> mappers = beansOf(OutboxEventMapper.class);
    List<OutboxStore> outboxes = beansOf(OutboxStore.class);
    if (mappers.isEmpty() || outboxes.isEmpty()) {
      return store;
    }
    OutboxEventMapper mapper = mappers.getFirst();
    OutboxStore outbox = outboxes.getFirst();
    boolean atomic = keeps(Rule.OUTBOX_IN_THE_APPEND);
    return new FaultInjectingEventStore(store) {
      @Override
      public AppendResult append(
          StreamId streamId, List<org.streamrune.core.EventEnvelope> events, Version expected) {
        List<OutboxEntry> entries =
            events.stream().flatMap(event -> mapper.toOutbox(event).stream()).toList();
        if (atomic) {
          for (OutboxEntry entry : entries) {
            if (outbox.orderingMode() == OutboxOrderingMode.STRICT_PER_AGGREGATE
                && entry.streamId() == null) {
              throw new OutboxOrderingViolationException(entry.id(), entry.payloadType());
            }
          }
        }
        AppendResult result = super.append(streamId, events, expected);
        entries.forEach(outbox::save);
        return result;
      }
    };
  }

  /**
   * The builder of the application's command bus, as an integration starts it: on the event store,
   * naming events through the application's event types, with the opt-out of the JVM check that
   * {@value GraalJitGuard#ALLOW_PROPERTY} configures, unless the rule is broken, the application's
   * command registrations and interceptors, the inline projections decorated, and the tracing,
   * which adds the command interceptor unless the application declared one.
   */
  private VirtualThreadCommandBus.Builder commandBusBuilder() {
    var bus =
        VirtualThreadCommandBus.builder()
            .eventStore(eventStore)
            .eventTypeRegistry(busEventTypes())
            .tracing(keeps(Rule.ASYNC_CONTINUES_TRACE) ? tracing : withoutPropagation(tracing));
    for (AggregateLocker locker : beansOf(AggregateLocker.class)) {
      // The application's locker replaces the default; the integration traces a framework one.
      bus.locker(
          keeps(Rule.APPLICATION_LOCKER_TRACED) && locker instanceof LocalStripedLocker local
              ? local.traced(tracing)
              : locker);
    }
    if (keeps(Rule.JVM_CHECK_OPT_OUT_REACHES_THE_BUS)) {
      bus.allowGraalJit(Boolean.parseBoolean(properties.get(GraalJitGuard.ALLOW_PROPERTY)));
    }
    List<CommandInterceptor> interceptors = new ArrayList<>(beansOf(CommandInterceptor.class));
    if (!keeps(Rule.ONE_COMMAND_INTERCEPTOR) && !interceptors.isEmpty()) {
      interceptors.addFirst(new TracingCommandInterceptor(tracing));
    }
    for (Projection inline : discovered(ProjectionConfig.Mode.INLINE)) {
      ProjectionName name =
          ProjectionName.of(inline.getClass().getAnnotation(ProjectionConfig.class).name());
      if (keeps(Rule.INLINE_START_REFUSED)) {
        ProjectionStartSetting.requireNoneInline(
            inline.getClass().getAnnotation(ProjectionConfig.class), properties::get);
      }
      if (keeps(Rule.INLINE_SIZES_WARNED)) {
        ProjectionBatchingSetting.warnOfInlineSizes(
            inline.getClass().getAnnotation(ProjectionConfig.class),
            properties::get,
            line -> logLines.add("WARN org.streamrune.reference.Projections: " + line));
      }
      Projection registered = registered(inline, Rule.INLINE_PROJECTIONS_EVICT);
      interceptors.add(
          InlineProjectionInterceptor.builder()
              .register(name, TracingProjectionDecorator.traced(name, registered, tracing))
              .build());
    }
    bus.interceptors(interceptors);
    for (DeciderRegistration<?, ?, ?> registration : beansOf(DeciderRegistration.class)) {
      register(bus, registration);
    }
    // The application's command names, or its explicit command registry: one of either.
    List<CommandNames> names = beansOf(CommandNames.class);
    List<CommandTypeRegistry> registries = beansOf(CommandTypeRegistry.class);
    if (keeps(Rule.ONE_COMMAND_NAMES)) {
      CommandNamesWiring.requireOneOfEach(names, List.of());
    }
    if (keeps(Rule.ONE_COMMAND_TYPE_REGISTRY)) {
      CommandNamesWiring.requireOneOfEach(List.of(), registries);
    }
    if (keeps(Rule.ONE_SOURCE_OF_COMMAND_NAMES)) {
      CommandNamesWiring.requireNotBoth(names, registries);
    }
    if (!names.isEmpty() && keeps(Rule.COMMAND_NAMES_APPLIED)) {
      bus.commandNames(names.getFirst());
    }
    if (!registries.isEmpty() && keeps(Rule.COMMAND_TYPE_REGISTRY_APPLIED)) {
      bus.commandTypeRegistry(registries.getFirst());
    }
    return bus;
  }

  /**
   * The integration's start-up check of the command names over every command bus of the
   * application, its own or the application's, unless a rule is broken.
   */
  private void validateCommandNames() {
    List<CommandNamesWiring.Bus> buses =
        beansOf(VirtualThreadCommandBus.class).stream()
            .map(
                bus ->
                    new CommandNamesWiring.Bus(
                        bus.commandNames(), bus.commandTypeRegistry(), bus.commandTypes()))
            .toList();
    List<CommandNames> names = beansOf(CommandNames.class);
    List<CommandTypeRegistry> registries = beansOf(CommandTypeRegistry.class);
    if (keeps(Rule.ONE_COMMAND_NAMES)) {
      CommandNamesWiring.requireOneOfEach(names, List.of());
    }
    if (keeps(Rule.ONE_COMMAND_TYPE_REGISTRY)) {
      CommandNamesWiring.requireOneOfEach(List.of(), registries);
    }
    if (keeps(Rule.ONE_SOURCE_OF_COMMAND_NAMES)) {
      CommandNamesWiring.requireNotBoth(names, registries);
    }
    if (keeps(Rule.IGNORED_COMMAND_NAMES_REFUSED)) {
      CommandNamesWiring.requireEveryBusBuiltWith(
          keeps(Rule.EVERY_BUS_BUILT_WITH_THE_NAMES) || buses.isEmpty()
              ? buses
              : buses.subList(0, 1),
          names,
          registries);
    }
    if (keeps(Rule.BUSES_NAME_ALIKE)) {
      CommandNamesWiring.requireAlike(buses);
    }
    if (keeps(Rule.BUSES_SHARE_NO_NAME)) {
      CommandNamesWiring.requireOneClassPerName(buses);
    }
  }

  /**
   * The application's {@code EventTypeRegistry} bean, which the event store the integration builds
   * reads with; an empty registry when the application declares none.
   */
  private EventTypeRegistry declaredEventTypes() {
    List<EventTypeRegistry> declared = beansOf(EventTypeRegistry.class);
    return declared.isEmpty() ? SimpleEventTypeRegistry.builder().build() : declared.getFirst();
  }

  /**
   * The registry the command bus names events through: the application's, or an empty one when it
   * registers no decider. An application that registers a decider and declares no registry is
   * refused, unless the rule is broken.
   */
  private EventTypeRegistry busEventTypes() {
    int deciders = beansOf(DeciderRegistration.class).size();
    if (keeps(Rule.EVENT_TYPE_REGISTRY_DECLARED)
        && deciders > 0
        && beansOf(EventTypeRegistry.class).isEmpty()) {
      throw new IllegalStateException(EventTypeRegistryWiringMessages.noRegistry(deciders));
    }
    return declaredEventTypes();
  }

  private static <
          C extends org.streamrune.core.Command,
          S extends org.streamrune.core.AggregateState,
          E extends org.streamrune.core.DomainEvent>
      void register(
          VirtualThreadCommandBus.Builder bus, DeciderRegistration<C, S, E> registration) {
    bus.register(
        registration.aggregateType(),
        registration.commandType(),
        registration.idExtractor(),
        registration.decider());
  }

  /**
   * Without a database, the projection runner over the application's stores and the outbox relay
   * with the outbox enabled, both traced, as an integration builds them.
   */
  private void startTracedRunners() {
    List<Projection> continuous = discovered(ProjectionConfig.Mode.CONTINUOUS);
    List<Projection> scheduled = discovered(ProjectionConfig.Mode.SCHEDULED);
    OffsetStore offsets = new InMemoryOffsetStore();
    if (dataSource == null) {
      beans.add(offsets);
    }
    if (dataSource == null && !scheduled.isEmpty()) {
      var runner =
          ScheduledProjectionRunner.builder()
              .eventStore(eventStore)
              .offsetStore(offsets)
              .tracing(tracing)
              .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce());
      for (Projection projection : scheduled) {
        ProjectionConfig config = projection.getClass().getAnnotation(ProjectionConfig.class);
        runner.register(
            ProjectionName.of(config.name()),
            registered(projection, Rule.SCHEDULED_PROJECTIONS_EVICT),
            config.cron(),
            errorStrategy(config),
            config.deliveryMode(),
            null,
            options(config));
      }
      scheduledRunner = runner.build();
      scheduledRunner.start();
    }
    if (dataSource == null && !continuous.isEmpty()) {
      var runner =
          MultiProjectionRunner.builder()
              .eventStore(eventStore)
              .offsetStore(offsets)
              .subscriptionConfig(
                  new SubscriptionConfig(true, Duration.ofMillis(50), Duration.ofMillis(10)))
              .tracing(tracing)
              .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce());
      beansOf(StreamRuneMetrics.class).forEach(runner::metrics);
      for (Projection projection : continuous) {
        ProjectionConfig config = projection.getClass().getAnnotation(ProjectionConfig.class);
        runner.register(
            ProjectionName.of(config.name()),
            registered(projection, Rule.CONTINUOUS_PROJECTIONS_EVICT),
            errorStrategy(config),
            config.deliveryMode(),
            null,
            options(config));
      }
      projectionRunner = runner.build();
      unstartedCopy = runner::build;
      projectionRunner.start();
    }
    AppendSignal appendSignal =
        stores != null && keeps(Rule.APPENDS_WAKE_SUBSCRIPTIONS) ? signal : AppendSignal.NOOP;
    if (dataSource != null && Boolean.parseBoolean(properties.get("streamrune.sse.enabled"))) {
      SseEventPublisher publisher = new SseEventPublisher();
      beans.add(publisher);
      sseEventFeed =
          new SseEventFeed(
              eventStore,
              publisher,
              duration(properties.getOrDefault("streamrune.sse.polling-interval", "1s")),
              appendSignal);
      sseEventFeed.start();
    }
    if (dataSource != null && !beansOf(EffectRecordingProjection.class).isEmpty()) {
      startEffects(continuous, scheduled);
    }
    if (dataSource != null && !beansOf(DefaultAliasProjection.class).isEmpty()) {
      // The alias names the default store: its checkpoints hold the position, unless the rule is
      // broken and the projection checkpoints in the subscription checkpoint.
      ReadModelStore defaultStore = stores.defaultReadModelStore();
      projectionRunner =
          MultiProjectionRunner.builder()
              .eventStore(eventStore)
              .offsetStore(
                  keeps(Rule.DEFAULT_ALIAS_ROUTED)
                      ? defaultStore.checkpoints()
                      : stores.offsetStore())
              .subscriptionConfig(
                  new SubscriptionConfig(
                      true,
                      duration(properties.getOrDefault("streamrune.polling-interval", "50ms")),
                      Duration.ofMillis(10)))
              .appendSignal(appendSignal)
              .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
              .register(
                  ProjectionName.of(DefaultAliasProjection.NAME),
                  beansOf(DefaultAliasProjection.class).getFirst(),
                  ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
              .build();
      projectionRunner.start();
    }
    if (Boolean.parseBoolean(properties.get("streamrune.outbox.enabled"))
        && !beansOf(OutboxStore.class).isEmpty()
        && !beansOf(OutboxPublisher.class).isEmpty()) {
      outboxPoller =
          OutboxPoller.builder()
              .outboxStore(beansOf(OutboxStore.class).getFirst())
              .publisher(beansOf(OutboxPublisher.class).getFirst())
              .pollInterval(
                  duration(properties.getOrDefault("streamrune.outbox.flush-interval", "50ms")))
              .appendSignal(
                  stores != null && keeps(Rule.APPENDS_WAKE_THE_RELAY) ? signal : AppendSignal.NOOP)
              .tracing(tracing)
              .stopTimeout(stopTimeout())
              .build();
      outboxPoller.start();
    }
  }

  /**
   * The runners of the external-effect projections, each on the default read-model store. Both are
   * asked for unstated starts before the first of them starts, unless the rule is broken.
   */
  private void startEffects(List<Projection> continuous, List<Projection> scheduled) {
    var store = stores.defaultReadModelStore().checkpointTarget();
    var multi =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(
                new SubscriptionConfig(true, Duration.ofMillis(50), Duration.ofMillis(10)));
    for (Projection projection : continuous) {
      ProjectionConfig config = projection.getClass().getAnnotation(ProjectionConfig.class);
      multi.register(
          ProjectionName.of(config.name()),
          projection,
          errorStrategy(config),
          config.deliveryMode(),
          store,
          options(config));
    }
    var cron = ScheduledProjectionRunner.builder().eventStore(eventStore);
    for (Projection projection : scheduled) {
      ProjectionConfig config = projection.getClass().getAnnotation(ProjectionConfig.class);
      cron.register(
          ProjectionName.of(config.name()),
          projection,
          config.cron(),
          errorStrategy(config),
          config.deliveryMode(),
          store,
          options(config));
    }
    if (!continuous.isEmpty()) {
      projectionRunner = multi.build();
    }
    if (!scheduled.isEmpty()) {
      scheduledRunner = cron.build();
    }
    if (projectionRunner != null && keeps(Rule.HISTORY_WITHOUT_A_START_REFUSED)) {
      projectionRunner.requireStatedStarts();
    }
    if (scheduledRunner != null && keeps(Rule.HISTORY_WITHOUT_A_START_REFUSED)) {
      scheduledRunner.requireStatedStarts();
    }
    if (projectionRunner != null) {
      projectionRunner.start();
    }
    if (scheduledRunner != null) {
      scheduledRunner.start();
    }
  }

  /** One compensation-retry sweeper per declared saga runner, not started. */
  List<SagaCompensationRetrySweeper<?>> compensationRetrySweepers() {
    return compensationRetrySweepers;
  }

  private <S extends SagaState> SagaCompensationRetrySweeper<S> sweeperOf(SagaRunner<S> runner) {
    return SagaCompensationRetrySweeper.<S>builder()
        .sagaRunner(runner)
        .sagaStore(new InMemorySagaStore())
        .stopTimeout(stopTimeout())
        .build();
  }

  /** The stop timeout of the background loops; the default when the rule is broken. */
  private Duration stopTimeout() {
    Duration configured =
        durationOf(
            StartupSettings.BACKGROUND_STOP_TIMEOUT,
            StartupSettings.BACKGROUND_STOP_TIMEOUT_DEFAULT);
    return keeps(Rule.STOP_TIMEOUT_REACHES_THE_LOOPS) && configured.isPositive()
        ? configured
        : StartupSettings.BACKGROUND_STOP_TIMEOUT_DEFAULT;
  }

  /**
   * On a database, with a saga timeout runner declared: the dead-letter retry and the retention
   * sweepers over in-memory stores, none of them started, and the configured stop timeout for the
   * declared timeout runner.
   */
  private void buildBackgroundLoops() {
    @SuppressWarnings("unchecked")
    List<SagaTimeoutRunner<?>> timeoutRunners =
        (List<SagaTimeoutRunner<?>>) (List<?>) beansOf(SagaTimeoutRunner.class);
    if (stores == null || timeoutRunners.isEmpty()) {
      return;
    }
    Duration stop = stopTimeout();
    BackgroundStopTimeout.applyDefault(timeoutRunners, stop);
    for (SagaRunner<?> runner : beansOf(SagaRunner.class)) {
      compensationRetrySweepers.add(sweeperOf(runner));
    }
    Duration age = Duration.ofDays(7);
    Duration interval = Duration.ofHours(1);
    Clock clock = Clock.systemUTC();
    var metrics = org.streamrune.core.StreamRuneMetrics.NOOP;
    if (commandBus != null) {
      beans.add(
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(new InMemoryDeadLetterQueue())
              .commandBus(commandBus)
              .objectMapper(DeadLetterRetryRunner.createObjectMapper(null))
              .stopTimeout(stop)
              .build());
    }
    beans.add(
        new InboxRetentionSweeper(new InMemoryCommandInbox(), age, interval, clock, metrics, stop));
    beans.add(
        new DeadLetterRetentionSweeper(
            new InMemoryDeadLetterQueue(), age, interval, clock, metrics, stop));
    beans.add(
        new SagaDeadLetterRetentionSweeper(
            new InMemorySagaDeadLetterStore(new InMemorySagaStore()),
            age,
            interval,
            clock,
            metrics,
            stop));
    if (!beansOf(OutboxStore.class).isEmpty()) {
      beans.add(
          new OutboxRetentionSweeper(
              beansOf(OutboxStore.class).getFirst(), age, age, interval, clock, metrics, stop));
    }
  }

  /**
   * With a command inbox and a dead-letter queue, builds the command bus and the retry runner from
   * the same keys, as an integration does, and keeps what the runner logs when it is built: the bus
   * answers a keyed re-send by the runner's {@code maxRetries} and inbox window, unless the rule is
   * broken.
   */
  private void buildDeadLetterRetry() {
    List<CommandInbox> inboxes = beansOf(CommandInbox.class);
    List<DeadLetterQueue> queues = beansOf(DeadLetterQueue.class);
    if (inboxes.isEmpty() || queues.isEmpty()) {
      return;
    }
    var policy =
        new DeadLetterRetryPolicy(
            Integer.parseInt(properties.getOrDefault("streamrune.dead-letter.max-retries", "5")),
            Duration.parse(
                properties.getOrDefault("streamrune.dead-letter.retry-interval", "PT60S")),
            2.0,
            false,
            DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY);
    Duration window =
        Duration.parse(properties.getOrDefault("streamrune.inbox.retention-max-age", "PT168H"));
    var bus =
        commandBusBuilder()
            .commandInbox(inboxes.getFirst())
            .deadLetterQueue(queues.getFirst())
            .objectMapper(DeadLetterRetryRunner.createObjectMapper(null));
    if (keeps(Rule.BUS_ANSWERS_BY_RUNNER_RULES)) {
      bus.deadLetterRetryPolicy(policy).inboxRetentionMaxAge(window);
    }
    commandBus = bus.build();
    var logger =
        (ch.qos.logback.classic.Logger)
            org.slf4j.LoggerFactory.getLogger(DeadLetterRetryRunner.class);
    var appender =
        new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
    appender.start();
    logger.addAppender(appender);
    try {
      beans.add(
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(queues.getFirst())
              .commandBus(commandBus)
              // An application that breaks the rule reads the queue with the default names.
              .commandTypeRegistry(
                  keeps(Rule.RUNNER_READS_THE_BUS_NAMES)
                      ? null
                      : DerivedCommandTypes.from(
                          beansOf(DeciderRegistration.class).stream()
                              .<DeciderRegistration<?, ?, ?>>map(r -> r)
                              .toList(),
                          CommandNames.builder().build()))
              .objectMapper(DeadLetterRetryRunner.createObjectMapper(null))
              .policy(policy)
              .inboxRetentionMaxAge(window)
              .build());
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
    for (var event : appender.list) {
      if (event.getLevel().isGreaterOrEqual(ch.qos.logback.classic.Level.WARN)) {
        logLines.add(
            event.getLevel() + " " + event.getLoggerName() + ": " + event.getFormattedMessage());
      }
    }
  }

  /** With a database and a projection, polls the database the way a projection runner does. */
  private void startRunner() {
    if (dataSource == null || beansOf(ContractProjection.class).isEmpty()) {
      return;
    }
    runner =
        Thread.ofVirtual()
            .name("reference-projection-runner")
            .start(
                () -> {
                  while (!Thread.currentThread().isInterrupted()) {
                    try (var _ = dataSource.getConnection()) {
                      Thread.sleep(5);
                    } catch (InterruptedException _) {
                      return;
                    } catch (Exception _) {
                      // a closed DataSource: the poll fails and the next one is tried
                    }
                  }
                });
  }

  private void startServer() {
    boolean sse = Boolean.parseBoolean(properties.get("streamrune.sse.enabled"));
    boolean route = !beansOf(DispatchingRoute.class).isEmpty();
    if (!sse && !route) {
      return;
    }
    boolean trusted =
        keeps(Rule.FAIL_CLOSED_IDENTITY)
            ? Boolean.parseBoolean(
                properties.get(RequestIdentityPolicy.TRUST_USER_ID_HEADER_PROPERTY))
            : true;
    RequestIdentityPolicy policy = RequestIdentityPolicy.of(null, trusted);
    SseAuthorizer authorizer =
        beansOf(SseAuthorizer.class).stream().findFirst().orElse(SseAuthorizer.DENY_ALL);
    try {
      server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    server.createContext(
        "/api/sse/",
        exchange -> {
          String[] path = exchange.getRequestURI().getPath().split("/");
          var caller =
              new StreamRuneContext.RequestContext(
                  null,
                  policy.resolve(
                      exchange.getRequestHeaders().get(RequestIdentityPolicy.USER_ID_HEADER),
                      (header, principal) -> {}),
                  CorrelationId.of("reference-request"),
                  Instant.now(),
                  Map.of(),
                  null);
          StreamId stream = StreamId.of(AggregateType.of(path[3]), AggregateId.of(path[4]));
          if (authorizer.isAuthorized(caller, stream)) {
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write(": keepalive\n\n".getBytes(StandardCharsets.UTF_8));
          } else {
            exchange.sendResponseHeaders(403, -1);
          }
          exchange.close();
        });
    server.createContext(
        DispatchingRoute.PATH + "/",
        exchange -> {
          String id =
              exchange.getRequestURI().getPath().substring(DispatchingRoute.PATH.length() + 1);
          UserId caller =
              policy.resolve(
                  exchange.getRequestHeaders().get(RequestIdentityPolicy.USER_ID_HEADER),
                  (header, principal) -> {});
          try {
            for (CommandAuthorizationPolicy denying : beansOf(CommandAuthorizationPolicy.class)) {
              denying.authorize(caller, new ContractCommand(id));
            }
          } catch (AuthorizationException denial) {
            answer(exchange, denial);
            return;
          }
          // The command's audit row, as the integration's audit interceptor writes it: it names
          // the caller the request edge identified, unless the rule is broken.
          beansOf(RecordingAuditStore.class)
              .getFirst()
              .save(
                  new AuditEntry(
                      CommandId.of("reference-" + id),
                      ContractCommand.class.getSimpleName(),
                      AggregateType.of(ContractCommandRegistration.TYPE),
                      AggregateId.of(id),
                      keeps(Rule.ROUTE_CALLER_AUDITED) ? caller : null,
                      Instant.now(),
                      AuditOutcome.SUCCESS,
                      null,
                      1,
                      CorrelationId.of("reference-request")));
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    server.start();
  }

  /**
   * Answers a denial: the application's handler of the exception or of its supertype, else the
   * integration's fixed answer, else, switched off, the framework's {@code 500}.
   */
  private void answer(HttpExchange exchange, AuthorizationException denial) throws IOException {
    int status = AuthorizationExceptionMapping.STATUS;
    String body = AuthorizationExceptionMapping.BODY;
    if (keeps(Rule.APPLICATION_DENIAL_HANDLER_WINS)
        && !beansOf(ApplicationAuthorizationHandler.class).isEmpty()) {
      status = ApplicationAuthorizationHandler.STATUS;
    } else if (keeps(Rule.APPLICATION_SUPERTYPE_HANDLER_WINS)
        && !beansOf(ApplicationDomainExceptionHandler.class).isEmpty()) {
      status = ApplicationDomainExceptionHandler.STATUS;
    } else if (keeps(Rule.DENIAL_MAPPING_SWITCH)
        && !AuthorizationExceptionMapping.enabled(
            properties.get(AuthorizationExceptionMapping.PROPERTY))) {
      status = 500;
      body = "Internal Server Error";
    } else if (!keeps(Rule.DENIAL_ANSWERS_403)) {
      body = denial.getMessage();
    }
    exchange.getResponseHeaders().add("Content-Type", AuthorizationExceptionMapping.CONTENT_TYPE);
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(status, bytes.length);
    exchange.getResponseBody().write(bytes);
    exchange.close();
  }

  @Override
  public boolean started() {
    return failure == null;
  }

  @Override
  public String startupFailureMessage() {
    return failure;
  }

  @Override
  public <T> T bean(Class<T> type) {
    // The integration's own runner is no bean of the application's: it would count as replacing it.
    if (type == MultiProjectionRunner.class && projectionRunner != null) {
      return type.cast(
          keeps(Rule.ONE_RUNNER_OF_EACH_KIND) ? projectionRunner : unstartedCopy.get());
    }
    if (type == ScheduledProjectionRunner.class && scheduledRunner != null) {
      return type.cast(scheduledRunner);
    }
    if (type == OutboxPoller.class && outboxPoller != null) {
      return type.cast(outboxPoller);
    }
    return beansOf(type).getFirst();
  }

  @Override
  public HttpResponse http(String method, String path, Map<String, String> headers, String body) {
    return ContractHttp.send(server.getAddress().getPort(), method, path, headers, body);
  }

  @Override
  public Map<String, Object> health() {
    Map<String, Object> details = new LinkedHashMap<>();
    if (keeps(Rule.HEALTH_READS_THE_HEAD)) {
      details.put("eventStore.lastGlobalOffset", eventStore.lastGlobalOffset().value());
    } else {
      // An application that reads the head with one backend's SQL: on another it reports an error.
      details.put("eventStore.error", "not implemented by this database's driver");
    }
    if (keeps(Rule.HEALTH_DETAILS)
        && beansOf(ContractProjection.class).stream()
            .anyMatch(p -> runs(p.getClass().getAnnotation(ProjectionConfig.class)))) {
      // The runner's role under its lease: on by default with a database of a backend that takes
      // one, where the only replica leads; SQLite takes none.
      boolean leased =
          dataSource != null
              && !"sqlite".equals(backend())
              && !"false"
                  .equals(properties.get("streamrune.subscription.single-active-consumer.enabled"));
      details.put(
          "subscription." + ContractProjection.NAME,
          Map.of("status", "UP", "role", leased ? "LEADING" : "UNGATED"));
    }
    if (keeps(Rule.SAGA_TYPES_WATCHED)
        && !"false".equals(properties.get("streamrune.saga.enabled"))) {
      // The watch over the stored saga types, registered once the startup check has passed.
      details.put("relay.saga-types", Map.of("status", "UP"));
    }
    if (keeps(Rule.HEALTH_DETAILS)) {
      for (ContractScheduledProjection scheduled : beansOf(ContractScheduledProjection.class)) {
        if (runs(scheduled.getClass().getAnnotation(ProjectionConfig.class))) {
          details.put(
              "subscription." + ContractScheduledProjection.NAME,
              Map.of("status", "UP", "role", "UNGATED"));
        }
      }
    }
    Map<String, Object> health = new LinkedHashMap<>();
    health.put("status", "UP");
    health.put("details", details);
    return health;
  }

  @Override
  public List<String> startupLogLines() {
    return new ArrayList<>(logLines);
  }

  /** The bound defaults: the configuration reference's, one of them changed when it is broken. */
  Map<String, String> configurationDefaults() {
    Map<String, String> defaults = new LinkedHashMap<>();
    IntegrationWiringContract.configurationReference()
        .forEach(
            (key, value) -> {
              if (!key.contains("<")) {
                defaults.put(key, value);
              }
            });
    if (!keeps(Rule.DOCUMENTED_DEFAULTS)) {
      defaults.put("streamrune.snapshot-every-n-events", "50");
      defaults.remove("streamrune.lock-timeout");
    }
    return defaults;
  }

  @Override
  public void close() {
    if (server != null) {
      server.stop(0);
    }
    if (outboxPoller != null) {
      outboxPoller.close();
    }
    if (projectionRunner != null) {
      projectionRunner.close();
    }
    if (scheduledRunner != null) {
      scheduledRunner.close();
    }
    if (sseEventFeed != null) {
      sseEventFeed.close();
    }
    if (commandBus != null) {
      commandBus.close();
    }
    if (keeps(Rule.RUNNERS_STOP_FIRST)) {
      stopRunner();
      closeDataSource();
    } else {
      closeDataSource();
      stopRunnerLater();
    }
  }

  private void stopRunner() {
    if (runner != null) {
      runner.interrupt();
      try {
        runner.join();
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void stopRunnerLater() {
    if (runner != null) {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  Thread.sleep(200);
                } catch (InterruptedException _) {
                  Thread.currentThread().interrupt();
                }
                stopRunner();
              });
    }
  }

  private void closeDataSource() {
    if (dataSource instanceof AutoCloseable closeable) {
      try {
        closeable.close();
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }
  }
}
