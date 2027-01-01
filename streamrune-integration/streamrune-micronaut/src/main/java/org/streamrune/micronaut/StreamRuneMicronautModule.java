package org.streamrune.micronaut;

import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Secondary;
import io.micronaut.core.annotation.Nullable;
import jakarta.inject.Singleton;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;
import org.streamrune.core.CommandAuthorizationPolicy;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.Internal;
import org.streamrune.core.QueryBus;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.UserRoleResolver;
import org.streamrune.core.audit.AuditStore;
import org.streamrune.core.audit.ComplianceReportQuery;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendOptionException;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.EventStoreOptions;
import org.streamrune.core.backend.StreamRuneBackend;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.gdpr.SubjectDataCollector;
import org.streamrune.core.gdpr.SubjectDataPurger;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.integration.AuthenticatedUserResolver;
import org.streamrune.integration.BackendSelection;
import org.streamrune.integration.EventTypeRegistryWiringMessages;
import org.streamrune.integration.MicrometerStreamRuneMetrics;
import org.streamrune.integration.RequestIdentityPolicy;
import org.streamrune.postgres.PostgresBackend;
import org.streamrune.postgres.PostgresCommandInbox;
import org.streamrune.runtime.AnnotationAuthorizationInterceptor;
import org.streamrune.runtime.AuditCommandInterceptor;
import org.streamrune.runtime.AuditingQueryBus;
import org.streamrune.runtime.AuthorizationCommandInterceptor;
import org.streamrune.runtime.BeanValidationInterceptor;
import org.streamrune.runtime.CacheInvalidator;
import org.streamrune.runtime.CachingQueryBus;
import org.streamrune.runtime.CircuitBreakerCommandInterceptor;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.InboxRetentionSweeper;
import org.streamrune.runtime.LocalStripedLocker;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.SimpleQueryBus;
import org.streamrune.runtime.SseEventFeed;
import org.streamrune.runtime.SseEventPublisher;
import org.streamrune.runtime.TracingSettings;
import org.streamrune.runtime.UnboundRequestContextQueryBus;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.runtime.gdpr.ExportSubjectDataService;
import org.streamrune.runtime.gdpr.ForgetSubjectService;

/**
 * Micronaut factory for StreamRune components. Registers StreamRune components as beans in the
 * Micronaut context.
 *
 * <p>Framework defaults are guarded with {@code @Requires(missingBeans = ...)} so that any bean of
 * the same type defined by the application replaces the default — the standard Micronaut pattern
 * for library-provided defaults. This is load-bearing for every bean that <em>does work</em> — the
 * background runners and sweepers, and the leadership coordinator — because {@code @Secondary}
 * alone only demotes a definition in ambiguous single-injection-point selection; it never removes
 * it, and {@link StreamRuneLifecycle} injects each runner BY NAME, so without {@code missingBeans}
 * a user's runner and the framework's would both be created and started (two pollers on the same
 * table, two sweepers under different retention windows). Passive component defaults (stores,
 * query/audit adapters, health contributors, the SSE publisher) rely on {@code @Secondary}
 * precedence alone: they perform no background work, so the demoted framework bean is inert and
 * every consumer resolves the application's. Every store comes from the one {@link BackendStores}
 * bundle of the backend {@code streamrune.backend} names ({@link #streamRuneBackendStores}); the
 * two stores the framework prunes are pruned only when it built them or the application declared
 * them with their Postgres types — see {@link #inboxRetentionSweeper} and {@link
 * #sagaDeadLetterRetentionSweeper}. {@link StreamRuneMicronautProperties} is bound directly by
 * Micronaut as a {@code @ConfigurationProperties} bean and is intentionally not produced here.
 */
@Factory
public class StreamRuneMicronautModule {

  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(StreamRuneMicronautModule.class);

  private java.time.Duration backgroundStopTimeout =
      org.streamrune.integration.StartupSettings.BACKGROUND_STOP_TIMEOUT_DEFAULT;

  /**
   * How long a stop waits for the work in flight of a background loop. Injected here because the
   * signatures of the factory methods that need it are public API.
   */
  @jakarta.inject.Inject
  void backgroundStopTimeout(
      @io.micronaut.context.annotation.Property(
              name = org.streamrune.integration.StartupSettings.BACKGROUND_STOP_TIMEOUT,
              defaultValue = "30s")
          java.time.Duration stopTimeout) {
    this.backgroundStopTimeout = stopTimeout;
  }

  /** The configured stop timeout, refused by its property's name when it is below 1 ms. */
  private java.time.Duration backgroundStopTimeout() {
    return org.streamrune.integration.StartupSettings.requireBackgroundStopTimeout(
        backgroundStopTimeout);
  }

  /** The property that sets the subscription health lag threshold. */
  static final String SUBSCRIPTION_HEALTH_LAG_THRESHOLD_PROPERTY =
      "streamrune.subscription.health.lag-threshold";

  // Framework bean names for the background runners. StreamRuneLifecycle injects each BY
  // NAME so it starts/stops only the framework-assembled runner — a user-supplied runner bean
  // (which outranks the @Secondary framework bean) is never started twice (OutboxPoller.start()
  // deliberately throws on a second start). Extends the named-bean ownership already applied
  // to the two projection runners in ProjectionFactory.
  static final String FRAMEWORK_OUTBOX_POLLER = "streamRuneOutboxPoller";
  static final String FRAMEWORK_DEAD_LETTER_RETRY_RUNNER = "streamRuneDeadLetterRetryRunner";
  static final String FRAMEWORK_OUTBOX_RETENTION_SWEEPER = "streamRuneOutboxRetentionSweeper";
  static final String FRAMEWORK_INBOX_RETENTION_SWEEPER = "streamRuneInboxRetentionSweeper";
  static final String FRAMEWORK_SAGA_DEAD_LETTER_RETENTION_SWEEPER =
      "streamRuneSagaDeadLetterRetentionSweeper";
  static final String FRAMEWORK_DEAD_LETTER_RETENTION_SWEEPER =
      "streamRuneDeadLetterRetentionSweeper";

  /**
   * The framework's Server-Sent Events feed. {@link SseEventFeedLifecycle} injects it by this name,
   * so a feed the application declares is never started by the framework.
   */
  static final String FRAMEWORK_SSE_EVENT_FEED = "streamRuneSseEventFeed";

  /**
   * The bean name ({@code @Named}) of the default read-model store, {@value}: a framework name, so
   * an application store {@code @Named("postgres")} never collides with it.
   */
  static final String DEFAULT_READ_MODEL_STORE_BEAN =
      org.streamrune.integration.ProjectionStoreRouting.DEFAULT_STORE_BEAN;

  /**
   * The bean name of the event store's subscription checkpoint, {@value}: the {@link
   * org.streamrune.core.projection.CheckpointTarget} the framework's projection runners route an
   * {@code AT_LEAST_ONCE_IDEMPOTENT} registration to when the registration matches no read-model
   * store. Define a {@code CheckpointTarget} under that name to replace it.
   */
  static final String SUBSCRIPTION_CHECKPOINT = "streamRuneSubscriptionCheckpoint";

  private final io.micronaut.context.BeanContext beanContext;

  /**
   * Creates a {@link StreamRuneMicronautModule} without a container: of several beans of a type it
   * takes one of, none is chosen.
   */
  public StreamRuneMicronautModule() {
    this(null);
  }

  /**
   * Creates a {@link StreamRuneMicronautModule}.
   *
   * @param beanContext the container, which chooses the {@code @Primary} one of several beans
   */
  @jakarta.inject.Inject
  StreamRuneMicronautModule(io.micronaut.context.BeanContext beanContext) {
    this.beanContext = beanContext;
  }

  /**
   * The storage backend {@code streamrune.backend} names ({@code postgres} by default), resolved
   * through {@link BackendSelection}: every store this factory builds comes from it. It needs no
   * {@code DataSource}; an unknown name fails when the bean is created, naming the property.
   *
   * @param properties the StreamRune configuration properties
   * @return the selected backend
   */
  @Singleton
  public StreamRuneBackend streamRuneBackend(StreamRuneMicronautProperties properties) {
    return BackendSelection.resolve(
        BackendSelection.parse(properties.backend()), PostgresBackend::new);
  }

  /** Where the SQLite pool check tells the application to raise the pool's maximum. */
  static final String SQLITE_POOL_SIZE_SETTING =
      "datasources.default.maximum-pool-size for the default datasource";

  /**
   * The stores of the selected backend on the application's {@code DataSource}: one bundle per
   * context, which every store bean below takes its store from, closed with the context ({@code
   * preDestroy}). Opening it builds no store; each store is built when first asked for. On Postgres
   * opening touches no database; on SQLite it verifies the DataSource, checks the connection setup
   * and takes the file's instance guard, through {@link
   * org.streamrune.integration.BackendStartup#open}. Before the stores open, on SQLite, a pool
   * whose maximum size is below two is refused, naming {@value #SQLITE_POOL_SIZE_SETTING} ({@link
   * org.streamrune.integration.BackendStartup#requireSqlitePoolSize}); the maximum is read from a
   * HikariCP pool, and any other {@code DataSource} starts with one INFO line.
   *
   * <p>The {@link CryptoEngine} bean (if there is one) is the engine the event store, the saga
   * store and the default read-model store encrypt {@code @Encrypted} fields with. Micronaut
   * injects all beans of the interface type as a {@link List}: an empty list means no crypto, a
   * single engine is wired, and so is the one of several that is {@code @Primary}. Several without
   * one are refused, since skipping encryption would persist {@code @Encrypted} fields as PLAINTEXT
   * — matching the Spring integration ({@code ObjectProvider.getIfAvailable}) and the Quarkus
   * integration ({@code Instance.isAmbiguous()}). The schema switches are {@code
   * streamrune.event-store.schema.auto-initialize} for the event store and {@link
   * StreamRuneMicronautProperties#readModelAutoInitialize()} for the default read-model store; both
   * schemas are validated.
   *
   * @param backend the selected backend
   * @param dataSource the JDBC data source
   * @param properties the StreamRune configuration properties
   * @param cryptoEngines all registered {@link CryptoEngine} beans (empty if none; of several, the
   *     one marked {@code @Primary})
   * @param metrics optional metrics collector; {@code StreamRuneMetrics.NOOP} when absent
   * @param tracing the tracing the stores start their spans through
   * @return the backend's stores
   * @throws IllegalStateException if several CryptoEngine beans exist and none is {@code @Primary}
   */
  @Singleton
  @Requires(beans = DataSource.class)
  @Bean(preDestroy = "close")
  public BackendStores streamRuneBackendStores(
      StreamRuneBackend backend,
      DataSource dataSource,
      StreamRuneMicronautProperties properties,
      List<CryptoEngine> cryptoEngines,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      StreamRuneTracing tracing) {
    // Checked before the database is touched.
    CryptoEngine cryptoEngine =
        PrimaryBean.cryptoEngine(
            cryptoEngines,
            beanContext,
            ", so StreamRune can wire it into the event store, the saga store and the default"
                + " read-model store");
    // On SQLite a pool below two connections is refused before the store bundle opens.
    org.streamrune.integration.BackendStartup.requireSqlitePoolSize(
        backend.name(),
        dataSource,
        org.streamrune.postgres.ConnectionPools::maximumSize,
        SQLITE_POOL_SIZE_SETTING);
    // Verified first unless it is the Postgres backend, which opens nothing (BackendStartup); on
    // SQLite, open() takes the instance guard, so another process holding the file fails here. The
    // bundle must report the backend's name: the default read-model store is named after
    // backend.name() (readModelStores) and after stores.backendName() (postgresReadModelStore).
    return org.streamrune.integration.BackendStartup.open(
        backend,
        new BackendContext(
            dataSource,
            cryptoEngine,
            java.time.Clock.systemUTC(),
            metricsOrNoop(metrics),
            tracing,
            properties.autoInitializeSchema(),
            properties.readModelAutoInitialize(),
            true));
  }

  /**
   * Creates the backend's EventStoreFactory when a DataSource is available and the application does
   * not define its own {@link EventStoreFactory}: {@link BackendStores#eventStoreFactory}, which
   * touches no database until {@link EventStoreFactory#create()}.
   *
   * <p>Passes all {@link org.streamrune.core.upcasting.EventUpcaster} beans so stored events are
   * upcast on read, and all {@link org.streamrune.core.SnapshotMigration} beans so stored snapshots
   * are upgraded on read (Micronaut injects an empty {@link List} when none are registered). When
   * both an {@link org.streamrune.core.outbox.OutboxEventMapper} and an {@link
   * org.streamrune.core.outbox.OutboxStore} bean are present, outbox entries are written
   * transactionally with each event append; if exactly one is present a warning is logged.
   *
   * <p>The outbox store, the {@link CommandInbox} and the {@link
   * org.streamrune.core.audit.EventAuditStore} arrive through their interfaces, the types every
   * other consumer in this module uses: Micronaut exposes a factory bean only under its declared
   * return type and that type's supertypes. The inbox is the bean the command bus takes, so the bus
   * and the event store share one inbox. The event store writes the outbox entry, claims the
   * idempotency key and records the audit row in the append's own transaction, so a store of
   * another backend than the event store's is refused when this bean is created.
   *
   * @param stores the backend's stores
   * @param typeRegistry the application's event type registry, the one the command bus names events
   *     through; {@code null} when the application declares none: the store then reads with an
   *     empty registry, and the command bus refuses the start if a decider is registered
   * @param properties the StreamRune configuration properties
   * @param upcasters all registered event upcasters (empty list when none)
   * @param snapshotMigrations all registered snapshot migrations (empty list when none)
   * @param eventAuditStore optional audit store for event-level auditing
   * @param outboxEventMapper optional outbox event mapper for transactional outbox emit
   * @param outboxStore optional outbox store for transactional outbox emit
   * @param commandInbox optional command inbox, the one the command bus takes
   * @return the backend's event store factory
   * @param environment the environment the statement-timeout and max-concurrent-appends properties
   *     are read from as configured (both exist on PostgreSQL only: on SQLite a value set there is
   *     ignored with one WARN each); {@code null} reads nothing. {@code
   *     streamrune.event-store.max-concurrent-appends} caps the appends in flight on one event
   *     store of this instance (default 4, minimum 1; the connection pool should have at least that
   *     value plus one connections). {@code streamrune.event-store.append-mode} ({@code
   *     single-flight}, the default, or {@code group-commit}) is read from {@code properties};
   *     group commit is PostgreSQL only
   * @throws IllegalArgumentException when the outbox store (paired with a mapper), the command
   *     inbox or the event audit store is not the backend's own type
   * @throws IllegalStateException when {@code streamrune.event-store.statement-timeout}, {@code
   *     streamrune.event-store.max-concurrent-appends} or {@code
   *     streamrune.event-store.append-mode} is refused
   */
  @Singleton
  @Requires(beans = DataSource.class)
  @Requires(missingBeans = EventStoreFactory.class)
  // The factory builds the store on the DataSource as given and owns nothing that needs closing,
  // so the bean declares no preDestroy.
  public EventStoreFactory postgresEventStoreFactory(
      BackendStores stores,
      @jakarta.annotation.Nullable EventTypeRegistry typeRegistry,
      StreamRuneMicronautProperties properties,
      List<org.streamrune.core.upcasting.EventUpcaster> upcasters,
      List<org.streamrune.core.SnapshotMigration> snapshotMigrations,
      @jakarta.annotation.Nullable org.streamrune.core.audit.EventAuditStore eventAuditStore,
      @jakarta.annotation.Nullable org.streamrune.core.outbox.OutboxEventMapper outboxEventMapper,
      @jakarta.annotation.Nullable org.streamrune.core.outbox.OutboxStore outboxStore,
      @jakarta.annotation.Nullable CommandInbox commandInbox,
      @jakarta.annotation.Nullable io.micronaut.context.env.Environment environment) {
    // SQLite has no statement timeout: a value the application set is ignored there, with a WARN.
    org.streamrune.integration.BackendStartup.statementTimeoutIgnored(
        stores.backendName(),
        environment == null
            ? null
            : environment
                .getProperty(
                    org.streamrune.integration.BackendStartup.STATEMENT_TIMEOUT_PROPERTY,
                    String.class)
                .orElse(null));
    // SQLite writes one at a time and has no limit of appends in flight: a set value is ignored.
    org.streamrune.integration.BackendStartup.maxConcurrentAppendsIgnored(
        stores.backendName(),
        environment == null
            ? null
            : environment
                .getProperty(
                    org.streamrune.integration.BackendStartup.MAX_CONCURRENT_APPENDS_PROPERTY,
                    String.class)
                .orElse(null));
    boolean outboxPaired = outboxEventMapper != null && outboxStore != null;
    if (!outboxPaired && (outboxEventMapper != null || outboxStore != null)) {
      LOG.warn(
          "Transactional outbox emission is DISABLED: found {} but not the other. "
              + "Define BOTH an OutboxEventMapper and an OutboxStore bean to enable it.",
          outboxEventMapper != null ? "an OutboxEventMapper" : "an OutboxStore");
    }
    var appendMode =
        org.streamrune.integration.BackendStartup.appendMode(properties.eventStoreAppendMode());
    var options =
        new EventStoreOptions(
            typeRegistry != null ? typeRegistry : SimpleEventTypeRegistry.builder().build(),
            upcasters,
            // Collect all SnapshotMigration beans (mirrors the EventUpcaster List injection) so a
            // user's standard SnapshotMigration bean is threaded into the store's snapshot-upgrade
            // pipeline. Micronaut injects an empty list when none are registered.
            snapshotMigrations,
            outboxPaired ? outboxStore : null,
            outboxPaired ? outboxEventMapper : null,
            commandInbox,
            eventAuditStore,
            // The store borrows from the application DataSource as given and bounds its own
            // statements per transaction or per statement; the bound and the limit of appends in
            // flight are the two knobs it needs from configuration. A statement timeout of null
            // keeps the factory's default; the limit is bound with its default of 4.
            properties.eventStoreStatementTimeout(),
            // Group commit has no limit of appends in flight: one the application did not set is
            // not handed on.
            org.streamrune.integration.BackendStartup.maxConcurrentAppendsFor(
                appendMode,
                properties.eventStoreMaxConcurrentAppends(),
                environment == null
                    ? null
                    : environment
                        .getProperty(
                            org.streamrune.integration.BackendStartup
                                .MAX_CONCURRENT_APPENDS_PROPERTY,
                            String.class)
                        .orElse(null)),
            appendMode);
    try {
      return stores.eventStoreFactory(options);
    } catch (BackendOptionException e) {
      if ("statementTimeout".equals(e.option())) {
        throw new IllegalStateException(
            "streamrune.event-store.statement-timeout: "
                + LogSanitizer.sanitizeFreeText(e.getMessage()),
            e);
      }
      if ("maxConcurrentAppends".equals(e.option())) {
        throw new IllegalStateException(
            "streamrune.event-store.max-concurrent-appends: "
                + LogSanitizer.sanitizeFreeText(e.getMessage()),
            e);
      }
      if ("appendMode".equals(e.option())) {
        throw new IllegalStateException(
            "streamrune.event-store.append-mode: " + LogSanitizer.sanitizeFreeText(e.getMessage()),
            e);
      }
      throw e;
    }
  }

  /**
   * Creates an EventStore from the factory when the application does not define its own {@link
   * EventStore}.
   *
   * @param factory the event store factory
   * @return a new {@link EventStore}
   */
  @Singleton
  @Requires(beans = EventStoreFactory.class)
  @Requires(missingBeans = EventStore.class)
  public EventStore eventStore(EventStoreFactory factory) {
    return factory.create();
  }

  /**
   * Creates a default LocalStripedLocker with configured stripe count, tracing its acquisitions
   * through the {@link StreamRuneTracing} bean.
   *
   * @param properties the StreamRune configuration properties
   * @param tracing the tracing the locker starts {@code lock/acquire} through
   * @param metrics optional metrics collector, in which a failure of the tracing counts
   * @return a new {@link LocalStripedLocker}
   */
  @Singleton
  @Requires(missingBeans = org.streamrune.core.AggregateLocker.class)
  public org.streamrune.core.AggregateLocker aggregateLocker(
      StreamRuneMicronautProperties properties,
      StreamRuneTracing tracing,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics) {
    return new LocalStripedLocker(properties.stripeCount())
        .traced(org.streamrune.runtime.GuardedTracing.of(tracing, metrics));
  }

  /**
   * The tracing every component this factory builds starts its spans through, under the switches of
   * {@code streamrune.tracing.*}. With {@code opentelemetry-api} on the classpath it traces through
   * the application's {@code OpenTelemetry} bean, or, without one, through the global OpenTelemetry
   * ({@code GlobalOpenTelemetry.get()}), which the OpenTelemetry Java agent registers before the
   * application starts; see {@link OpenTelemetryTracingResolution}. It is {@link
   * StreamRuneTracing#NOOP} without {@code opentelemetry-api}, when the master switch is off, and
   * when that OpenTelemetry has no tracer provider of its own (nothing registered), so an
   * application without OpenTelemetry pays nothing. It is {@code NOOP} too when the environment
   * holds one of the {@link org.streamrune.integration.OpenTelemetrySwitches#MICRONAUT switches}
   * that turn OpenTelemetry tracing off ({@code otel.sdk.disabled=true}). An application {@code
   * StreamRuneTracing} bean replaces it.
   *
   * @param beanContext the context the {@code OpenTelemetry} bean is looked up in
   * @param properties the StreamRune configuration properties
   * @param environment the environment the OpenTelemetry switches are read from
   * @param metrics optional metrics collector, in which a failure of the tracing counts
   * @return the tracing
   */
  @Singleton
  @Requires(missingBeans = StreamRuneTracing.class)
  public StreamRuneTracing streamRuneTracing(
      io.micronaut.context.BeanContext beanContext,
      StreamRuneMicronautProperties properties,
      io.micronaut.context.env.Environment environment,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics) {
    TracingSettings settings = tracingSettings(properties);
    if (!settings.enabled() || !openTelemetryOnTheClasspath()) {
      return StreamRuneTracing.NOOP;
    }
    var switchedOff =
        org.streamrune.integration.OpenTelemetrySwitches.switchedOffBy(
            org.streamrune.integration.OpenTelemetrySwitches.MICRONAUT,
            key -> environment.getProperty(key, String.class).orElse(null));
    if (switchedOff.isPresent()) {
      LOG.info(
          "StreamRune starts no span: OpenTelemetry tracing is switched off ({})",
          switchedOff.get());
      return StreamRuneTracing.NOOP;
    }
    // The resolution names OpenTelemetry types, so its class is loaded only when they are present.
    // Made counting: a failure of the tracing counts in the metrics bean wherever the bean is
    // handed to, the application's own components included.
    return org.streamrune.runtime.GuardedTracing.of(
        OpenTelemetryTracingResolution.of(beanContext, settings), metrics);
  }

  /** Whether {@code opentelemetry-api} is on this module's classpath. */
  static boolean openTelemetryOnTheClasspath() {
    try {
      Class.forName(
          "io.opentelemetry.api.OpenTelemetry",
          false,
          StreamRuneMicronautModule.class.getClassLoader());
      return true;
    } catch (ClassNotFoundException | LinkageError _) {
      return false;
    }
  }

  /** {@code streamrune.tracing.*} as the {@link TracingSettings} the tracing takes. */
  static TracingSettings tracingSettings(StreamRuneMicronautProperties properties) {
    return TracingSettings.builder()
        .enabled(properties.tracingEnabled())
        .area(TracingArea.COMMAND, properties.tracingCommandEnabled())
        .area(TracingArea.SUBSCRIPTION, properties.tracingSubscriptionEnabled())
        .area(TracingArea.PROJECTION, properties.tracingProjectionEnabled())
        .area(TracingArea.EVENT_STORE, properties.tracingEventStoreEnabled())
        .area(TracingArea.LOCK, properties.tracingLockEnabled())
        .area(TracingArea.OUTBOX, properties.tracingOutboxEnabled())
        .area(TracingArea.SAGA, properties.tracingSagaEnabled())
        .build();
  }

  /**
   * The locker the command bus takes, tracing through {@code tracing} when it is one of the
   * framework's lockers: {@link LocalStripedLocker} and {@link
   * org.streamrune.postgres.PgAdvisoryLocker} return a locker on the same locks that starts {@code
   * lock/acquire}. Any other locker is returned as it is.
   */
  static org.streamrune.core.AggregateLocker traced(
      org.streamrune.core.AggregateLocker locker, StreamRuneTracing tracing) {
    // Asked through the guard, like every other use of the tracing: one that throws here traces
    // no lock and fails no startup.
    if (!org.streamrune.runtime.GuardedTracing.of(tracing).enabled(TracingArea.LOCK)) {
      return locker;
    }
    if (locker instanceof LocalStripedLocker local) {
      return local.traced(tracing);
    }
    if (locker instanceof org.streamrune.postgres.PgAdvisoryLocker advisory) {
      return advisory.traced(tracing);
    }
    return locker;
  }

  /**
   * Creates a default {@link SimpleQueryBus} for query dispatching on the read side. The {@link
   * org.streamrune.core.StreamRuneMetrics} bean (e.g. the auto-configured {@link
   * MicrometerStreamRuneMetrics}) is wired in when present so {@code queries.dispatched} and {@code
   * queries.duration} are recorded. Metrics are attached to this innermost bus only — the
   * decorating {@link AuditingQueryBus} in {@link #queryBus} is left without metrics so
   * dispatched/duration are counted exactly once. Cache hits short-circuit before reaching this bus
   * and are tracked separately via the {@link CachingQueryBus} cache meters.
   *
   * <p>Exposed as {@code SimpleQueryBus} ONLY ({@code @Bean(typed = ...)}): it is a building block
   * of {@link #queryBus}, and if it also carried the {@link QueryBus} bean type it would satisfy
   * that method's {@code @Requires(missingBeans = QueryBus.class)} and make the composite
   * self-suppress. {@code @Secondary} is not enough for that — the requirement inspects bean
   * <em>definitions</em>, not resolution order. This is Micronaut's equivalent of Spring's
   * {@code @ConditionalOnMissingBean(value = QueryBus.class, ignored = {SimpleQueryBus.class,
   * ...})} ignore list.
   *
   * @param metrics the optional metrics collector
   * @return a new {@link SimpleQueryBus}
   */
  @Singleton
  @Secondary
  @Bean(typed = SimpleQueryBus.class)
  public SimpleQueryBus simpleQueryBus(
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics) {
    return new SimpleQueryBus(metricsOrNoop(metrics));
  }

  /**
   * Creates a {@link CachingQueryBus} that decorates {@link SimpleQueryBus} with per-query-type
   * caching when {@code streamrune.query-cache.enabled=true}. Marked {@code @Secondary} — it is a
   * building block of {@link #queryBus}, not the bus applications should receive for plain {@link
   * QueryBus} injection points. The {@link org.streamrune.core.StreamRuneMetrics} bean is wired in
   * when present so {@code queries.cache.hits} and {@code queries.cache.misses} are recorded; the
   * caching bus does not record dispatched/duration, so this does not double-count with {@link
   * #simpleQueryBus}.
   *
   * <p>Exposed as {@code CachingQueryBus} ONLY, for the same reason as {@link #simpleQueryBus}.
   *
   * <p>An application-supplied {@link org.streamrune.core.QueryAuthorizer} bean, if present, is
   * wired in too — consulted on every dispatch of a {@code @Cacheable} query, hit or miss, before
   * the cache is touched. Absent, no authorization check runs here and behavior is unchanged; see
   * {@link org.streamrune.core.QueryAuthorizer}'s javadoc for why one is usually needed once
   * caching is enabled for a query whose results depend on the caller.
   *
   * @param delegate the underlying {@link SimpleQueryBus}
   * @param metrics the optional metrics collector
   * @param authorizer the optional query authorizer
   * @return a new {@link CachingQueryBus}
   */
  @Singleton
  @Secondary
  @Bean(typed = CachingQueryBus.class)
  @Requires(property = "streamrune.query-cache.enabled", value = "true")
  @Requires(missingBeans = CachingQueryBus.class)
  public CachingQueryBus cachingQueryBus(
      SimpleQueryBus delegate,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable org.streamrune.core.QueryAuthorizer authorizer) {
    var builder = CachingQueryBus.builder().delegate(delegate);
    if (metrics != null) {
      builder.metrics(metrics);
    }
    if (authorizer != null) {
      builder.authorizer(authorizer);
    }
    return builder.build();
  }

  /**
   * Creates a {@link CacheInvalidator} backed by the auto-configured {@link CachingQueryBus}.
   *
   * @param bus the caching query bus
   * @return a new {@link CacheInvalidator}
   */
  @Singleton
  @Secondary
  @Requires(beans = CachingQueryBus.class)
  public CacheInvalidator cacheInvalidator(CachingQueryBus bus) {
    return bus.cacheInvalidator();
  }

  /**
   * Creates the {@link QueryBus} composing the full chain: SimpleQueryBus → CachingQueryBus (if
   * enabled) → AuditingQueryBus (if AuditStore available), inside an {@link
   * UnboundRequestContextQueryBus} over {@link StreamRuneContextHelper#get()}. The building blocks
   * ({@link #simpleQueryBus}, {@link #cachingQueryBus}) do not carry the {@link QueryBus} bean
   * type, so this composed bus is the only framework candidate for plain {@code QueryBus} injection
   * points.
   *
   * <p><b>The request's caller on every route thread.</b> A query dispatched where {@link
   * org.streamrune.core.StreamRuneContext#CURRENT} is not bound — a route Micronaut runs on a Netty
   * event loop because its body arrived after the request head, or a controller annotated with
   * {@code @ExecuteOn} — runs under the context {@link StreamRuneContextFilter} stored on the
   * request, so the audit row and the handler see the caller, as they do on the filter's own
   * thread. A query with no request current is dispatched without a context.
   *
   * <p><b>It backs off entirely for any application-defined {@code QueryBus}.</b> Without
   * {@code @Requires(missingBeans = QueryBus.class)} this method won every injection point even
   * when the application supplied its own bus: Micronaut's {@code
   * DefaultBeanContext.lastChanceResolve} ends in {@code filterExactMatch}, which keeps only
   * definitions whose bean type is <em>exactly</em> the requested type — so a user
   * {@code @Singleton class TenantFilteringQueryBus implements QueryBus} (bean type {@code
   * TenantFilteringQueryBus}) was silently discarded and every query was served by the framework's
   * unfiltered chain. On an authorization/tenant-filtering decorator — the documented reason to
   * replace this bean — that is a silent read-side data leak. Spring suppresses the framework
   * composite with {@code @ConditionalOnMissingBean(QueryBus.class)} and Quarkus with
   * {@code @DefaultBean}; this is the Micronaut equivalent.
   *
   * <p>Matching Quarkus's {@code @DefaultBean} semantics, an application bean whose type is one of
   * the framework's own building blocks ({@code SimpleQueryBus}/{@code CachingQueryBus}) also
   * suppresses this composite — such an application receives its own bus <em>unwrapped</em>, i.e.
   * without the {@link AuditingQueryBus} decoration. Spring's {@code ignored = {...}} list keeps
   * the wrapper in that one case; Micronaut's {@code missingBeans} has no ignore list. Wrap
   * explicitly if you replace a building block and still want query auditing.
   *
   * @param simpleBus the base query bus
   * @param cachingBus the optional caching layer
   * @param auditStore the optional audit store
   * @return the fully composed query bus, inside the {@link UnboundRequestContextQueryBus}
   */
  @Singleton
  @Requires(missingBeans = QueryBus.class)
  public QueryBus queryBus(
      SimpleQueryBus simpleBus,
      @jakarta.annotation.Nullable CachingQueryBus cachingBus,
      @jakarta.annotation.Nullable AuditStore auditStore) {
    QueryBus bus = cachingBus != null ? cachingBus : simpleBus;
    QueryBus audited = auditStore != null ? new AuditingQueryBus(bus, auditStore) : bus;
    return new UnboundRequestContextQueryBus(audited, StreamRuneContextHelper::get);
  }

  /**
   * Creates the {@link SseEventPublisher} the Server-Sent Events endpoint subscribes its clients
   * to. When the endpoint is enabled, {@link SseEventFeedLifecycle} publishes the stored events to
   * it.
   *
   * <p>{@code @Bean(preDestroy = "close")} is required — Micronaut does not auto-close a
   * {@code @Factory}-produced {@link AutoCloseable} singleton without it (see this class's other
   * factory methods and {@code FactoryBeanDisposalTest}). Without it, every still-registered SSE
   * subscription's dedicated virtual-thread delivery worker and its bounded queue of up to 256
   * decrypted {@code EventEnvelope}s outlive context teardown (dev-mode live reload, a
   * {@code @MicronautTest} suite standing up several contexts, or {@code
   * ApplicationContext.stop()}), accumulating one such fleet per cycle.
   *
   * @return a new {@link SseEventPublisher}
   */
  @Singleton
  @Secondary
  @Bean(preDestroy = "close")
  public SseEventPublisher sseEventPublisher() {
    return new SseEventPublisher();
  }

  /**
   * Creates the feed of the Server-Sent Events endpoint when {@code streamrune.sse.enabled=true}: a
   * polling subscription that starts at the head of the global stream and publishes every event
   * stored from then on to the subscribers of the event's own stream, every {@code
   * streamrune.sse.polling-interval}. Live, best-effort and at-most-once — see {@link
   * SseEventFeed}. Started and stopped by {@link SseEventFeedLifecycle}.
   *
   * <p>The feed is registered with the {@link
   * org.streamrune.runtime.BackgroundRelayHealthContributor} as {@code sse-event-feed}, so the
   * health indicator reports {@code DOWN} once its polling thread has died. A {@code
   * streamrune.sse.polling-interval} below one millisecond fails the start-up here.
   *
   * <p>An application that declares its own {@link SseEventFeed} bean replaces this one and starts
   * and stops its feed itself: {@link SseEventFeedLifecycle} takes the framework's bean by name.
   *
   * @param eventStore the store whose global stream the feed reads
   * @param publisher the fan-out the SSE controller subscribes its clients to
   * @param properties supplies {@code streamrune.sse.polling-interval}
   * @param relayHealth the health contributor the feed is registered with, when present
   * @param appendSignal the signal that wakes the feed after an append (SQLite's file signal,
   *     PostgreSQL's NOTIFY), when present
   * @return a stopped {@link SseEventFeed}
   * @throws IllegalArgumentException if the polling interval is below one millisecond
   */
  @Singleton
  @Secondary
  @Requires(property = "streamrune.sse.enabled", value = "true")
  // Back off entirely when the application defines its own feed.
  @Requires(missingBeans = SseEventFeed.class)
  @Bean(preDestroy = "close")
  @jakarta.inject.Named(FRAMEWORK_SSE_EVENT_FEED)
  public SseEventFeed sseEventFeed(
      EventStore eventStore,
      SseEventPublisher publisher,
      StreamRuneMicronautProperties properties,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth,
      @jakarta.annotation.Nullable org.streamrune.core.subscription.AppendSignal appendSignal) {
    Duration pollingInterval = properties.ssePollingInterval();
    SseEventFeed feed =
        new SseEventFeed(
            eventStore,
            publisher,
            pollingInterval != null ? pollingInterval : SseEventFeed.DEFAULT_POLLING_INTERVAL,
            appendSignal != null
                ? appendSignal
                : org.streamrune.core.subscription.AppendSignal.NOOP);
    if (relayHealth != null) {
      relayHealth.registerSseEventFeed(feed);
    }
    return feed;
  }

  /**
   * Creates a {@link BeanValidationInterceptor}. Prefers a container-provided {@link
   * jakarta.validation.Validator} bean (Micronaut Validation registers one); when absent, builds
   * the default JSR-380 validator so validation never silently no-ops. The validator is wrapped in
   * {@link IntrospectionSafeValidator} because Micronaut's compile-time validator throws for
   * commands that are not {@code @Introspected}; {@link CommandValidationStartupCheck} refuses the
   * start when such a command declares constraints.
   *
   * @param validator the JSR-380 validator, or {@code null} when no bean is available
   * @return a new {@link BeanValidationInterceptor}
   */
  @Singleton
  @Secondary
  // Back off entirely when the user defines their own BeanValidationInterceptor. @Secondary
  // only demotes single-candidate resolution; the command bus injects List<CommandInterceptor>, and
  // collection injection includes @Secondary beans, so without missingBeans a user override would
  // JOIN the framework default in the chain (both run) instead of replacing it.
  @Requires(missingBeans = BeanValidationInterceptor.class)
  @Requires(property = "streamrune.validation-enabled", value = "true", defaultValue = "true")
  public BeanValidationInterceptor beanValidationInterceptor(
      @jakarta.annotation.Nullable jakarta.validation.Validator validator) {
    if (validator == null) {
      validator = jakarta.validation.Validation.buildDefaultValidatorFactory().getValidator();
    }
    return new IntrospectingBeanValidationInterceptor(new IntrospectionSafeValidator(validator));
  }

  /**
   * Creates a {@link MicrometerStreamRuneMetrics} when a {@link
   * io.micrometer.core.instrument.MeterRegistry} is available. Meter names start with the {@code
   * streamrune.metrics.prefix} property (default {@code streamrune}).
   *
   * @param meterRegistry the Micrometer registry
   * @param properties the StreamRune configuration properties
   * @return a new {@link MicrometerStreamRuneMetrics}
   */
  @Singleton
  @Secondary
  @Requires(beans = io.micrometer.core.instrument.MeterRegistry.class)
  @Requires(property = "streamrune.metrics.enabled", value = "true", defaultValue = "true")
  public MicrometerStreamRuneMetrics micrometerStreamRuneMetrics(
      io.micrometer.core.instrument.MeterRegistry meterRegistry,
      StreamRuneMicronautProperties properties) {
    return MicrometerStreamRuneMetrics.builder()
        .registry(meterRegistry)
        .prefix(properties.metricsPrefix())
        .build();
  }

  /**
   * Creates a circuit breaker interceptor with configured failure threshold and cooldown.
   *
   * @param properties the StreamRune configuration properties
   * @return a new {@link CircuitBreakerCommandInterceptor}
   */
  @Singleton
  @Secondary
  // Back off when the user defines their own CircuitBreakerCommandInterceptor (e.g. with a
  // different threshold). Without missingBeans, collection injection keeps the framework breaker in
  // the chain alongside the user's — commands keep tripping at the framework threshold, a silent
  // wrong answer.
  @Requires(missingBeans = CircuitBreakerCommandInterceptor.class)
  public CircuitBreakerCommandInterceptor circuitBreakerCommandInterceptor(
      StreamRuneMicronautProperties properties) {
    return new CircuitBreakerCommandInterceptor(
        properties.circuitBreakerFailureThreshold(), properties.circuitBreakerCooldown());
  }

  /**
   * Creates a default VirtualThreadCommandBus when the application does not define its own. The bus
   * names every event it appends through the application's {@link EventTypeRegistry} bean, the
   * registry the event store reads with. An application that declares a {@link DeciderRegistration}
   * bean declares that registry too; an application without deciders that declares none gets an
   * empty one.
   *
   * <p><b>Command names:</b> the bus names every command through the registry it derives from the
   * {@link DeciderRegistration} beans, applying the application's {@link
   * org.streamrune.core.CommandNames} bean when it declares one; or through the application's
   * {@link org.streamrune.core.CommandTypeRegistry} bean, which names every command itself. One of
   * either, never both; {@link StreamRuneCommandNamesValidator} refuses a bean that a bus the
   * application defines itself was not built with.
   *
   * <p><b>Fail-fast on {@code @Encrypted} command fields:</b> command types are validated at wiring
   * time via {@code CryptoConfigValidator}; if a registered command carries an {@code @Encrypted}
   * field but no {@link CryptoEngine} bean is configured, startup fails instead of silently
   * dead-lettering that PII as plaintext. Micronaut injects all {@link CryptoEngine} beans as a
   * {@link List}; an empty list means no engine, and several are resolved or refused as in {@link
   * #postgresEventStoreFactory}/{@link #sagaStore}/{@link #deadLetterRetryRunner}.
   *
   * <p><b>Dead-letter queue &amp; metrics (parity with Spring):</b> when an optional {@link
   * org.streamrune.core.DeadLetterQueue} bean is present it is wired into the bus so commands that
   * exhaust retries on an infrastructure failure are published to it (mirroring {@code
   * StreamRuneAutoConfiguration}); the DLQ publish mapper is ALWAYS the crypto-aware default (via
   * {@link org.streamrune.runtime.DeadLetterRetryRunner#createObjectMapper(CryptoEngine)}), never
   * an application ObjectMapper bean, so {@code @Encrypted} command fields are dead-lettered as
   * ciphertext. When an optional {@link org.streamrune.core.StreamRuneMetrics} bean is present it
   * is wired in too, so command-bus meters
   * (dispatched/succeeded/failed/duration/retries/DLQ-published) are recorded instead of NOOPed.
   * Both default to today's behavior (no DLQ / NOOP metrics) when absent.
   *
   * <p><b>The request's caller on every route thread.</b> The bus is built with {@link
   * StreamRuneContextHelper#get()} as its {@link
   * VirtualThreadCommandBus.Builder#unboundRequestContext unbound-request-context source}. {@link
   * StreamRuneContextFilter} binds {@link org.streamrune.core.StreamRuneContext#CURRENT} on its own
   * thread only; a route Micronaut runs elsewhere — on a Netty event loop because its body arrived
   * after the request head (the default {@code streamed} server type), or on the executor of a
   * controller annotated {@code @ExecuteOn} — dispatches with {@code CURRENT} unbound, and the bus
   * then binds the context the filter stored on the request. The command is authorized, audited and
   * recorded as the request's caller on every thread. A dispatch with {@code CURRENT} bound (the
   * filter's thread, a saga, a replay) keeps its binding, and a dispatch with no request current (a
   * background thread) runs without a context.
   *
   * <p><b>Snapshot policy:</b> the default is {@code
   * SnapshotPolicy.everyNEvents(streamrune.snapshot-every-n-events)} at snapshot schema version 1.
   * An application {@link SnapshotPolicy} bean replaces it wholesale — that is the ONLY way to bump
   * the snapshot schema version or to switch snapshots off. Without such a bean the version stays
   * at 1, so a registered {@code SnapshotMigration} bean is applied only to a stored snapshot whose
   * version is not 1 and from which the registered migrations reach 1 (a stored snapshot at version
   * 1 is used as it is, and one that no chain brings to 1 is discarded and replayed from events).
   * It is deliberately a bean rather than a property — the version must track the application's
   * state-class schema, so it belongs next to that code and is released with it.
   *
   * @param eventStore the event store
   * @param eventTypeRegistry the application's event type registry, {@code null} when it declares
   *     none
   * @param locker the aggregate locker
   * @param properties the StreamRune configuration properties
   * @param snapshotPolicy optional application-supplied snapshot policy; when absent the default
   *     {@code everyNEvents(properties.snapshotEveryNEvents())} at schema version 1 is used
   * @param interceptors the list of command interceptors
   * @param registrations the list of decider registrations
   * @param cryptoEngines all registered {@link CryptoEngine} beans (empty if none; of several, the
   *     one marked {@code @Primary})
   * @param commandInbox optional command inbox
   * @param deadLetterQueue optional dead-letter queue; when present, failed commands are published
   *     to it through a crypto-aware mapper
   * @param metrics optional metrics collector; when present, command-bus meters are recorded
   * @param allowGraalJit the value of {@value org.streamrune.runtime.GraalJitGuard#ALLOW_PROPERTY}:
   *     {@code true} builds the bus on a JVM {@code GraalJitGuard} refuses
   * @param tracing the tracing it starts its spans through
   * @param commandNames the application's {@link org.streamrune.core.CommandNames} beans, at most
   *     one
   * @param commandTypeRegistries the application's {@link org.streamrune.core.CommandTypeRegistry}
   *     beans, at most one, and none beside a {@code CommandNames} bean
   * @return a new {@link VirtualThreadCommandBus}
   * @throws IllegalStateException if a {@link DeciderRegistration} bean exists and no {@link
   *     EventTypeRegistry} bean does, with the message of {@code
   *     EventTypeRegistryWiringMessages.noRegistry}, or exists and the EventTypeRegistry bean
   *     answers {@code eventTypeOf} with {@code UnsupportedOperationException}; if two {@code
   *     CommandNames} beans, two {@code CommandTypeRegistry} beans, or one of each exist (the
   *     messages of {@code CommandNamesWiring}), or the bus refuses the names; if multiple
   *     CryptoEngine beans exist, if a registered command type has an {@code @Encrypted} field with
   *     no CryptoEngine configured, or if {@link org.streamrune.runtime.GraalJitGuard} refuses the
   *     JVM
   */
  @Singleton
  @Requires(beans = EventStore.class)
  @Requires(missingBeans = VirtualThreadCommandBus.class)
  @Bean(preDestroy = "close")
  public VirtualThreadCommandBus virtualThreadCommandBus(
      EventStore eventStore,
      @jakarta.annotation.Nullable EventTypeRegistry eventTypeRegistry,
      org.streamrune.core.AggregateLocker locker,
      StreamRuneMicronautProperties properties,
      @jakarta.annotation.Nullable SnapshotPolicy snapshotPolicy,
      List<CommandInterceptor> interceptors,
      List<DeciderRegistration<?, ?, ?>> registrations,
      List<CryptoEngine> cryptoEngines,
      @jakarta.annotation.Nullable CommandInbox commandInbox,
      @jakarta.annotation.Nullable org.streamrune.core.DeadLetterQueue deadLetterQueue,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @Property(name = org.streamrune.runtime.GraalJitGuard.ALLOW_PROPERTY, defaultValue = "false")
          boolean allowGraalJit,
      StreamRuneTracing tracing,
      List<org.streamrune.core.CommandNames> commandNames,
      List<org.streamrune.core.CommandTypeRegistry> commandTypeRegistries) {

    // The application's command names, or its explicit command registry: one of either, never
    // both. Refused here as well as by the validator, because the bus is built before it runs.
    org.streamrune.integration.CommandNamesWiring.requireOneOfEach(
        commandNames, commandTypeRegistries);
    org.streamrune.integration.CommandNamesWiring.requireNotBoth(
        commandNames, commandTypeRegistries);

    // The application's registry names every event its deciders return; an application with a
    // decider and no registry could name none, so its start is refused.
    EventTypeRegistry eventTypes = eventTypeRegistry;
    if (eventTypes == null) {
      if (!registrations.isEmpty()) {
        throw new IllegalStateException(
            EventTypeRegistryWiringMessages.noRegistry(registrations.size()));
      }
      eventTypes = SimpleEventTypeRegistry.builder().build();
    }

    // Fail fast when a registered command type carries an @Encrypted field but no
    // CryptoEngine is configured — otherwise that PII would be dead-lettered as PLAINTEXT.
    CryptoEngine cryptoEngine = PrimaryBean.cryptoEngine(cryptoEngines, beanContext, "");
    java.util.List<Class<?>> commandTypes =
        registrations.stream()
            .map(org.streamrune.runtime.DeciderRegistration::commandType)
            .collect(java.util.stream.Collectors.toList());
    org.streamrune.crypto.CryptoConfigValidator.validate(commandTypes, cryptoEngine);

    var retryPolicy =
        new RetryPolicy(
            properties.retryMaxAttempts(),
            properties.retryInitialDelay(),
            properties.retryBackoffMultiplier());

    // Micronaut injects the interceptor List in an unspecified order. Sort it into the
    // canonical, security-relevant chain (audit outside authorization so denials are audited,
    // validation after authorization, breaker innermost) so Micronaut matches Spring's @Order
    // chain.
    List<CommandInterceptor> orderedInterceptors =
        org.streamrune.runtime.CommandInterceptorOrdering.sorted(interceptors);

    // The tracing meets the metrics bean here: its guard counts its failures there, and it is
    // this guard the locker and the bus are handed.
    StreamRuneTracing boundTracing = org.streamrune.runtime.GuardedTracing.of(tracing, metrics);
    var builder =
        VirtualThreadCommandBus.builder()
            .eventStore(eventStore)
            .eventTypeRegistry(eventTypes)
            .locker(traced(locker, boundTracing))
            // Adds the command interceptor in its slot, unless the chain holds the application's.
            .tracing(boundTracing)
            .retryPolicy(retryPolicy)
            .snapshotPolicy(
                snapshotPolicy != null
                    ? snapshotPolicy
                    : SnapshotPolicy.everyNEvents(properties.snapshotEveryNEvents()))
            .lockTimeout(properties.lockTimeout())
            .stripeCount(properties.stripeCount())
            .maxInFlightAsyncCommands(properties.maxInFlightAsyncCommands())
            .interceptors(orderedInterceptors)
            .unboundRequestContext(StreamRuneContextHelper::get)
            .allowGraalJit(allowGraalJit);

    // Wire the optional StreamRuneMetrics bean so command-bus meters are recorded (NOOP if absent),
    // mirroring Spring (StreamRuneAutoConfiguration) and the query bus on this framework.
    if (metrics != null) {
      builder.metrics(metrics);
    }

    // Wire the optional DeadLetterQueue bean so commands that exhaust retries are dead-lettered,
    // mirroring Spring. The DLQ publish mapper is ALWAYS the crypto-aware default — never an
    // application ObjectMapper bean — so @Encrypted command fields are persisted as ciphertext.
    if (deadLetterQueue != null) {
      // The retry runner's policy and inbox window tell a keyed command that fails again under its
      // key whether the entry stored for it is still replayed on the schedule.
      builder
          .deadLetterQueue(deadLetterQueue)
          .objectMapper(
              org.streamrune.runtime.DeadLetterRetryRunner.createObjectMapper(
                  cryptoEngine, metricsOrNoop(metrics)))
          .deadLetterRetryPolicy(deadLetterRetryPolicy(properties))
          .inboxRetentionMaxAge(properties.inboxRetentionMaxAge());
    }

    if (commandInbox != null) {
      builder.commandInbox(commandInbox);
    }

    for (DeciderRegistration<?, ?, ?> reg : registrations) {
      registerDecider(builder, reg);
    }
    commandNames.forEach(builder::commandNames);
    commandTypeRegistries.forEach(builder::commandTypeRegistry);

    return builder.build();
  }

  /**
   * The policy the dead-letter retry runner replays under, built from {@code
   * streamrune.dead-letter.*}: the runner and the command bus take the same one, so the bus answers
   * a keyed command that fails again under its key by the rules the runner replays by.
   */
  static org.streamrune.core.DeadLetterRetryPolicy deadLetterRetryPolicy(
      StreamRuneMicronautProperties properties) {
    return new org.streamrune.core.DeadLetterRetryPolicy(
        properties.deadLetterMaxRetries(),
        properties.deadLetterRetryInterval(),
        2.0,
        false,
        org.streamrune.integration.DeadLetterUnkeyedReplaySetting.parse(
            properties.deadLetterUnkeyedReplay()));
  }

  /** Captures the registration's type parameters once so the builder call type-checks. */
  private static <
          C extends org.streamrune.core.Command,
          S extends org.streamrune.core.AggregateState,
          E extends org.streamrune.core.DomainEvent>
      void registerDecider(
          VirtualThreadCommandBus.Builder builder, DeciderRegistration<C, S, E> reg) {
    builder.register(reg.aggregateType(), reg.commandType(), reg.idExtractor(), reg.decider());
  }

  /**
   * Creates a {@link org.streamrune.runtime.SubscriptionHealthContributor} when EventStore and
   * OffsetStore are available. The {@link org.streamrune.core.StreamRuneMetrics} bean (e.g. the
   * auto-configured {@link MicrometerStreamRuneMetrics}) is wired in when present so each health
   * sample emits the {@code streamrune.subscriptions.lag} gauge; falls back to {@link
   * org.streamrune.core.StreamRuneMetrics#NOOP} when absent (behavior unchanged).
   *
   * @param eventStore the event store
   * @param offsetStore the offset store
   * @param metrics optional metrics collector
   * @param lagThreshold {@code streamrune.subscription.health.lag-threshold}: the lag, in events,
   *     at or above which a running subscription reads {@code DEGRADED} (lag never reads {@code
   *     DOWN}); at least 1, default 1000
   * @return a new {@link org.streamrune.runtime.SubscriptionHealthContributor}
   */
  @Singleton
  @Secondary
  @Requires(beans = {EventStore.class, org.streamrune.core.projection.OffsetStore.class})
  public org.streamrune.runtime.SubscriptionHealthContributor subscriptionHealthContributor(
      EventStore eventStore,
      org.streamrune.core.projection.OffsetStore offsetStore,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @Property(name = SUBSCRIPTION_HEALTH_LAG_THRESHOLD_PROPERTY, defaultValue = "1000")
          long lagThreshold) {
    org.streamrune.integration.StartupSettings.requireLagThreshold(lagThreshold);
    return new org.streamrune.runtime.SubscriptionHealthContributor(
        eventStore,
        offsetStore,
        lagThreshold,
        metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP);
  }

  /**
   * Creates an {@link AuthorizationCommandInterceptor} when the application registers a {@link
   * CommandAuthorizationPolicy} bean.
   *
   * @param policy the command authorization policy
   * @return a new {@link AuthorizationCommandInterceptor}
   */
  @Singleton
  @Secondary
  // Back off when the user defines their own AuthorizationCommandInterceptor (collection
  // injection would otherwise run both — a duplicated / conflicting authorization pass).
  @Requires(missingBeans = AuthorizationCommandInterceptor.class)
  @Requires(beans = CommandAuthorizationPolicy.class)
  public AuthorizationCommandInterceptor authorizationCommandInterceptor(
      CommandAuthorizationPolicy policy) {
    return new AuthorizationCommandInterceptor(policy);
  }

  /**
   * Creates a {@link MicronautSecurityUserRoleResolver} when Micronaut Security is on the classpath
   * and its {@link io.micronaut.security.utils.SecurityService} bean is available. The service
   * resolves the {@code Authentication} of the current request on every call — an {@code
   * Authentication} itself is per-request state and must never be captured in a singleton.
   *
   * @param securityService the Micronaut Security service for the current authentication
   * @return a new {@link MicronautSecurityUserRoleResolver}
   */
  @Singleton
  @Requires(classes = io.micronaut.security.utils.SecurityService.class)
  @Requires(beans = io.micronaut.security.utils.SecurityService.class)
  @Requires(missingBeans = UserRoleResolver.class)
  public MicronautSecurityUserRoleResolver micronautSecurityUserRoleResolver(
      io.micronaut.security.utils.SecurityService securityService) {
    return new MicronautSecurityUserRoleResolver(securityService);
  }

  /**
   * Creates an {@link AuthenticatedUserResolver} backed by Micronaut Security's {@link
   * io.micronaut.security.utils.SecurityService} when it is on the classpath and enabled, so the
   * {@link #requestIdentityPolicy request identity policy} takes the authorization identity from
   * the authenticated principal rather than the client-supplied {@code X-User-Id} header.
   *
   * @param securityService the Micronaut Security service for the current authentication
   * @return a new {@link MicronautAuthenticatedUserResolver}
   */
  @Singleton
  @Requires(classes = io.micronaut.security.utils.SecurityService.class)
  @Requires(beans = io.micronaut.security.utils.SecurityService.class)
  @Requires(missingBeans = AuthenticatedUserResolver.class)
  public MicronautAuthenticatedUserResolver micronautAuthenticatedUserResolver(
      io.micronaut.security.utils.SecurityService securityService) {
    return new MicronautAuthenticatedUserResolver(securityService);
  }

  /**
   * The one rule by which every request-facing component ({@link StreamRuneContextFilter}, {@link
   * SseController}) derives a request's identity, so they can never disagree — the same {@link
   * RequestIdentityPolicy} the Spring and Quarkus integrations use. {@code
   * streamrune.security.trust-user-id-header=true} selects the trusted-gateway mode (the {@code
   * X-User-Id} header is the identity); otherwise an {@link AuthenticatedUserResolver} (Micronaut
   * Security's {@link MicronautAuthenticatedUserResolver}, or an application bean) selects the
   * authenticated principal, and without one every request is anonymous and the header is ignored.
   * Fail-closed: the header is never an identity unless the flag says so. Micronaut Security's
   * beans exist only while {@code micronaut.security.enabled} is not {@code false}, so a disabled
   * security module counts as absent.
   *
   * @param authenticatedUserResolver the authenticated-principal resolver, or {@code null} when
   *     none is available
   * @param trustUserIdHeader the value of {@code streamrune.security.trust-user-id-header}
   * @return the application's request identity policy
   */
  @Singleton
  @Requires(missingBeans = RequestIdentityPolicy.class)
  public RequestIdentityPolicy requestIdentityPolicy(
      @Nullable AuthenticatedUserResolver authenticatedUserResolver,
      @Property(name = RequestIdentityPolicy.TRUST_USER_ID_HEADER_PROPERTY, defaultValue = "false")
          boolean trustUserIdHeader) {
    return RequestIdentityPolicy.of(authenticatedUserResolver, trustUserIdHeader);
  }

  /**
   * Fail-closed {@link org.streamrune.integration.SseAuthorizer} used when SSE is enabled ({@code
   * streamrune.sse.enabled=true}) but the application provides no authorizer of its own. Denies
   * every stream, so enabling SSE never exposes an aggregate's events without an explicit access
   * decision. Applications override it by defining their own {@code SseAuthorizer} bean.
   *
   * @return a deny-all authorizer
   */
  @Singleton
  @Secondary
  @Requires(property = "streamrune.sse.enabled", value = "true")
  @Requires(missingBeans = org.streamrune.integration.SseAuthorizer.class)
  public org.streamrune.integration.SseAuthorizer sseDenyAllAuthorizer() {
    return org.streamrune.integration.SseAuthorizer.DENY_ALL;
  }

  /**
   * Creates an {@link AnnotationAuthorizationInterceptor} when a {@link UserRoleResolver} bean is
   * available.
   *
   * <p>The resolver is used as-is — it is deliberately <em>not</em> wrapped in {@link
   * org.streamrune.runtime.CachingUserRoleResolver}. Caching by {@link
   * org.streamrune.core.types.UserId} is unsound for resolvers that derive authorities from ambient
   * per-request state (e.g. {@link MicronautSecurityUserRoleResolver} reading the request {@code
   * SecurityService}): a cache hit would bypass the resolver's principal-match check and serve one
   * principal's authorities to a different caller presenting the same user ID. Applications whose
   * resolver is a pure function of the user ID (e.g. a database lookup) can opt in explicitly by
   * defining a {@code CachingUserRoleResolver} bean wrapping their resolver.
   *
   * @param resolver the user role resolver
   * @return a new {@link AnnotationAuthorizationInterceptor}
   */
  @Singleton
  @Secondary
  // Back off when the user defines their own AnnotationAuthorizationInterceptor (collection
  // injection would otherwise run both — a duplicated @RequireRole authorization pass).
  @Requires(missingBeans = AnnotationAuthorizationInterceptor.class)
  @Requires(beans = UserRoleResolver.class)
  public AnnotationAuthorizationInterceptor annotationAuthorizationInterceptor(
      UserRoleResolver resolver) {
    return new AnnotationAuthorizationInterceptor(resolver);
  }

  /**
   * The backend's {@link org.streamrune.core.audit.EventAuditStore} when event audit is enabled.
   *
   * @param stores the backend's stores
   * @return the backend's event audit store
   */
  @Singleton
  @Secondary
  @Requires(property = "streamrune.event-audit-enabled", value = "true")
  @Requires(beans = DataSource.class)
  public org.streamrune.core.audit.EventAuditStore postgresEventAuditStore(BackendStores stores) {
    return stores.eventAuditStore();
  }

  /**
   * The backend's {@link org.streamrune.core.audit.EventAuditQuery} when event audit is enabled.
   *
   * @param stores the backend's stores
   * @return the backend's event audit query
   */
  @Singleton
  @Secondary
  @Requires(property = "streamrune.event-audit-enabled", value = "true")
  @Requires(beans = DataSource.class)
  public org.streamrune.core.audit.EventAuditQuery postgresEventAuditQuery(BackendStores stores) {
    return stores.eventAuditQuery();
  }

  /**
   * The backend's {@link org.streamrune.core.projection.ProjectionDeadLetterStore} when projection
   * DLQ is enabled.
   *
   * @param stores the backend's stores
   * @return the backend's projection dead-letter store
   */
  @Singleton
  @Secondary
  @Requires(property = "streamrune.projection-dlq-enabled", value = "true")
  @Requires(beans = DataSource.class)
  // Back off entirely when the user supplies their own ProjectionDeadLetterStore, so
  // the user's bean cleanly REPLACES the default. @Secondary only de-prioritizes single-bean
  // injection; it does NOT filter the List<ProjectionDeadLetterStore> collection injection that
  // ProjectionFactory uses, so without this guard a user store + the default both register and
  // resolveSingleDlq hard-fails boot with "Multiple ProjectionDeadLetterStore". Parity with
  // Spring's
  // @ConditionalOnMissingBean and Quarkus's @DefaultBean.
  @Requires(missingBeans = org.streamrune.core.projection.ProjectionDeadLetterStore.class)
  public org.streamrune.core.projection.ProjectionDeadLetterStore postgresProjectionDeadLetterStore(
      BackendStores stores) {
    return stores.projectionDeadLetterStore();
  }

  /**
   * The backend's {@link SagaStore} as the default saga store.
   *
   * <p>Its ObjectMapper wires the {@link CryptoEngine} bean (if there is one) through {@code
   * CryptoShreddingModule}, the same engine {@link #postgresEventStoreFactory} wires into the event
   * store ({@link #streamRuneBackendStores} resolves it) — so {@code @Encrypted} saga-state fields
   * are persisted as ciphertext instead of plaintext PII, and fall within GDPR forget scope.
   *
   * @param stores the backend's stores
   * @return the backend's saga store
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  @Requires(property = "streamrune.saga.enabled", value = "true", defaultValue = "true")
  public SagaStore sagaStore(BackendStores stores) {
    return stores.sagaStore();
  }

  /**
   * The backend's {@link SagaDeadLetterStore} as the default saga dead-letter store. Applications
   * that supply their own {@link SagaDeadLetterStore} bean take precedence over this default via
   * Micronaut's {@code @Secondary} ordering.
   *
   * <p>Declared with the {@link SagaDeadLetterStore} interface: Micronaut derives a factory bean's
   * types from the method's declared return type, so no gate or injection point may ask for a
   * backend's concrete store type to find this bean. {@link #sagaDeadLetterRetentionSweeper} takes
   * this store from {@link BackendStores} instead, and asks for a {@link
   * org.streamrune.postgres.PostgresSagaDeadLetterStore} only to find one the application declares.
   *
   * @param stores the backend's stores
   * @return the backend's saga dead-letter store
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  @Requires(property = "streamrune.saga.enabled", value = "true", defaultValue = "true")
  public SagaDeadLetterStore sagaDeadLetterStore(BackendStores stores) {
    return stores.sagaDeadLetterStore();
  }

  /**
   * The backend's {@link CommandInbox} as the default command inbox when a DataSource is available.
   * Applications that supply their own {@link CommandInbox} bean will suppress this default via
   * Micronaut's {@code @Secondary} precedence.
   *
   * <p>The command bus and {@link #postgresEventStoreFactory} both take the {@code CommandInbox}
   * interface, so they resolve the same bean: an application inbox reaches both. Because the event
   * store claims the idempotency key in the SAME transaction as the append, it must be the event
   * store's own backend's inbox; any other is refused when the event store factory is created, so a
   * custom inbox of another type also requires a custom {@code EventStoreFactory}/{@code
   * EventStore} whose {@code appendWithKey} claims the key atomically. {@link
   * #inboxRetentionSweeper} takes this inbox from {@link BackendStores}, never by type.
   *
   * @param stores the backend's stores
   * @return the backend's command inbox
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  public CommandInbox commandInbox(BackendStores stores) {
    return stores.commandInbox();
  }

  /**
   * The backend's {@link AuditStore} as the default audit store.
   *
   * @param stores the backend's stores
   * @return the backend's audit store
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  public AuditStore auditStore(BackendStores stores) {
    return stores.auditStore();
  }

  /**
   * The backend's {@link ComplianceReportQuery} when DataSource is available.
   *
   * @param stores the backend's stores
   * @return the backend's compliance report query
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  public ComplianceReportQuery complianceReportQuery(BackendStores stores) {
    return stores.complianceReportQuery();
  }

  /**
   * The backend's {@link org.streamrune.core.audit.CommandAuditQuery} when DataSource is available.
   *
   * @param stores the backend's stores
   * @return the backend's command audit query
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  public org.streamrune.core.audit.CommandAuditQuery commandAuditQuery(BackendStores stores) {
    return stores.commandAuditQuery();
  }

  /**
   * The backend's {@link org.streamrune.core.projection.OffsetStore} as the default offset store
   * when a DataSource is present and the application does not define its own. Brings Micronaut to
   * parity with Quarkus, which defaults the same way — without this a Micronaut application must
   * hand-define an {@code OffsetStore} for projections to run.
   *
   * @param stores the backend's stores
   * @return the backend's offset store
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  @Requires(missingBeans = org.streamrune.core.projection.OffsetStore.class)
  public org.streamrune.core.projection.OffsetStore offsetStore(BackendStores stores) {
    return stores.offsetStore();
  }

  /**
   * Creates the default read-model store, named after the backend ({@link
   * BackendStores#backendName()}, {@code postgres} by default), on the application's {@code
   * DataSource}: the backend's {@link BackendStores#defaultReadModelStore()} — on PostgreSQL a
   * {@link org.streamrune.postgres.PostgresReadModelStore} whose read models live in {@code
   * <name>_view} tables and whose checkpoints live beside them in {@code readmodel_checkpoint}, so
   * a routed {@code TRANSACTIONAL_LOCAL} / {@code EXTERNAL_EFFECT} registration's read-model writes
   * and its checkpoint commit in one transaction, under the checkpoint row's lock that runs the
   * epoch fence, the overlap guard and the monotonic guard. {@link ProjectionFactory} routes to it
   * every registration that names it, writes to its repository, or (transactional, with no write
   * target of its own) has no other transactional store to go to.
   *
   * <p>Creating the store checks the server version, applies the read-model migration series
   * ({@code db/readmodel-migration}) when {@code streamrune.read-model.schema.auto-initialize} —
   * unset, {@code streamrune.event-store.schema.auto-initialize} — is on, and validates the
   * read-model schema. That happens when the stores are first selected — {@link #readModelStores}
   * creates the store it keeps, as Spring and Quarkus do — or earlier if a part of the bean is used
   * first ({@link DeferredReadModelStore}), never when the bean is created: Micronaut has no lazy
   * singleton, and a context started with {@code eagerInitSingletons(true)} creates every
   * singleton, so a replaced default store never touches its database (the bundle, which this bean
   * takes, opens nothing either). In an application with projections the stores are selected while
   * the context starts, on the starting thread — {@link StreamRuneLifecycle} resolves the
   * framework's runners on the startup event, and the runners' routes select the stores (as does a
   * {@code BaseProjection} that injects the {@link #projectionRepository ProjectionRepository}, and
   * the {@link ProjectionIndexDeclarer} when index beans exist).
   *
   * <p>Its repository's ObjectMapper wires the {@link CryptoEngine} bean (if there is one) through
   * {@code CryptoShreddingModule}, the same engine as the saga store's ({@link
   * #streamRuneBackendStores}) — so {@code @Encrypted} read-model fields are ciphertext at rest and
   * within GDPR forget scope.
   *
   * <p>Replaced only by name: an application {@link org.streamrune.core.projection.ReadModelStore}
   * bean whose {@code name()} is the backend's name takes its place, and the store behind this bean
   * is then never created; a store of any other name is added beside it ({@link #readModelStores}).
   * {@code @Secondary} only keeps an unqualified {@code ReadModelStore} injection point of the
   * application resolving to the application's store.
   *
   * @param stores the backend's stores
   * @return the default read-model store, created on first use
   */
  @Singleton
  @Secondary
  @jakarta.inject.Named(DEFAULT_READ_MODEL_STORE_BEAN)
  @Requires(beans = DataSource.class)
  public org.streamrune.core.projection.ReadModelStore postgresReadModelStore(
      BackendStores stores) {
    // Creating the bean touches nothing: a context with eagerInitSingletons creates every
    // singleton, and a replaced default store must never reach its database.
    return new DeferredReadModelStore(stores.backendName(), stores::defaultReadModelStore);
  }

  /**
   * Creates the application's read-model stores in one bean: every {@link
   * org.streamrune.core.projection.ReadModelStore} bean the application defines — compiled, or
   * registered as a runtime singleton before the context starts — and the default store ({@link
   * #postgresReadModelStore}) unless one of them is named after the backend ({@link
   * StreamRuneBackend#name()}, {@code postgres} by default; {@link
   * org.streamrune.integration.ProjectionStoreRouting#selectStores}). Selected and validated once,
   * when first asked for: creating this bean creates no store, and it takes the backend, not its
   * stores, so it opens nothing.
   *
   * <p>Replacing the default store is by name, which no bean condition can see: a store's name is
   * known only once the store exists. The application's stores are collected with {@link
   * io.micronaut.context.BeanContext#getBeansOfType} — the codebase's established multi-bean
   * collection pattern — under a qualifier that leaves out the default store by its bean name,
   * {@value #DEFAULT_READ_MODEL_STORE_BEAN}, without creating it; the default store is resolved by
   * that name only when no application store took its name, so a replaced default store never
   * touches its database. A kept default store is created right there and selected as the Postgres
   * store itself, not its {@link DeferredReadModelStore} bean: selecting the stores migrates and
   * validates it whatever the projections use, as in Spring and Quarkus, and routing messages and
   * health name the store's own class.
   *
   * @param beanContext the context the read-model stores are collected from
   * @param backend the selected backend, whose name the default store has
   * @return the stores
   * @hidden
   */
  @Singleton
  @Internal
  public org.streamrune.integration.ReadModelStores readModelStores(
      io.micronaut.context.BeanContext beanContext, StreamRuneBackend backend) {
    io.micronaut.context.Qualifier<org.streamrune.core.projection.ReadModelStore> defaultStore =
        io.micronaut.inject.qualifiers.Qualifiers.byName(DEFAULT_READ_MODEL_STORE_BEAN);
    io.micronaut.context.Qualifier<org.streamrune.core.projection.ReadModelStore>
        applicationStores =
            new io.micronaut.context.Qualifier<>() {
              @Override
              public <
                      B extends
                          io.micronaut.inject.BeanType<
                                  org.streamrune.core.projection.ReadModelStore>>
                  java.util.stream.Stream<B> reduce(
                      Class<org.streamrune.core.projection.ReadModelStore> beanType,
                      java.util.stream.Stream<B> candidates) {
                return candidates.filter(
                    candidate ->
                        defaultStore
                            .reduce(beanType, java.util.stream.Stream.of(candidate))
                            .findAny()
                            .isEmpty());
              }
            };
    return new org.streamrune.integration.ReadModelStores(
        backend.name(),
        () ->
            beanContext
                .findBean(org.streamrune.core.projection.ReadModelStore.class, defaultStore)
                .map(StreamRuneMicronautModule::created),
        () ->
            List.copyOf(
                beanContext.getBeansOfType(
                    org.streamrune.core.projection.ReadModelStore.class, applicationStores)));
  }

  /** The store behind a {@link DeferredReadModelStore}, created now; any other store as it is. */
  private static org.streamrune.core.projection.ReadModelStore created(
      org.streamrune.core.projection.ReadModelStore store) {
    return store instanceof DeferredReadModelStore deferred ? deferred.store() : store;
  }

  /**
   * Creates the repository of the store named after the backend ({@code postgres} by default) — the
   * default store's, or the application store's that replaced it — as the injectable {@link
   * org.streamrune.core.projection.ProjectionRepository}, so query handlers and {@code
   * BaseProjection} constructors that take a {@code ProjectionRepository} read and write it; other
   * stores' repositories are reached through their {@code ReadModelStore} beans. It backs off when
   * the application defines a {@code ProjectionRepository} bean.
   *
   * <p>Finding the store named after the backend creates the application's store beans (a store's
   * name is known only once it exists) and the default store only when none of them replaced it.
   *
   * @param stores the read-model stores
   * @return the repository of the store named after the backend
   * @throws IllegalStateException when the stores are invalid, or none is named after the backend
   * @hidden
   */
  @Singleton
  @Secondary
  @Requires(beans = org.streamrune.core.projection.ReadModelStore.class)
  @Requires(missingBeans = org.streamrune.core.projection.ProjectionRepository.class)
  @Internal
  public org.streamrune.core.projection.ProjectionRepository projectionRepository(
      org.streamrune.integration.ReadModelStores stores) {
    return stores.defaultRepository();
  }

  /**
   * Creates the event store's subscription checkpoint, {@value #SUBSCRIPTION_CHECKPOINT}: the pair
   * {@link ProjectionFactory}'s runners read and commit an {@code AT_LEAST_ONCE_IDEMPOTENT}
   * registration through when the registration matches no read-model store — the {@link
   * org.streamrune.core.projection.OffsetStore} bean's {@link
   * org.streamrune.core.projection.OffsetStore#subscriptionCheckpoint()}.
   *
   * <ul>
   *   <li>A {@link org.streamrune.postgres.PostgresOffsetStore} (the default one, or one the
   *       application defines on any {@code DataSource}) pairs itself with a {@link
   *       org.streamrune.postgres.PostgresSubscriptionCheckpointProcessor} on the {@code
   *       DataSource} it reads — it fences the checkpoint under its row lock and hands the
   *       projection no repository, so the projection writes where it writes (at least once).
   *   <li>Any other offset store keeps the default: itself and {@link
   *       org.streamrune.core.projection.AtomicBatchProcessor#nonAtomicAtLeastOnce()}, which saves
   *       each checkpoint into it. It does not fence, so routing refuses an at-least-once
   *       registration onto it under real leadership.
   * </ul>
   *
   * <p>No {@code DataSource} is looked up here: both halves of the pair come from the offset store,
   * so the processor commits where the offset store reads. {@code @Secondary}: a {@code
   * CheckpointTarget} the application defines under the same name wins the named injection point.
   *
   * @param offsetStore the offset store
   * @return the subscription checkpoint pair
   */
  @Singleton
  @Secondary
  @jakarta.inject.Named(SUBSCRIPTION_CHECKPOINT)
  @Requires(beans = org.streamrune.core.projection.OffsetStore.class)
  public org.streamrune.core.projection.CheckpointTarget subscriptionCheckpoint(
      org.streamrune.core.projection.OffsetStore offsetStore) {
    // A PostgresOffsetStore overrides it with the fencing processor built on the DataSource it
    // reads; any other offset store keeps the nonatomic default.
    return offsetStore.subscriptionCheckpoint();
  }

  /**
   * Creates an {@link AuditCommandInterceptor} when an {@link AuditStore} bean is present.
   *
   * @param auditStore the audit store
   * @return a new {@link AuditCommandInterceptor}
   */
  @Singleton
  @Secondary
  // Back off when the user defines their own AuditCommandInterceptor (e.g. redirecting audit
  // writes to a custom store). Without missingBeans, collection injection would run both — every
  // command audited TWICE, polluting the compliance trail with duplicate rows.
  @Requires(missingBeans = AuditCommandInterceptor.class)
  @Requires(beans = AuditStore.class)
  public AuditCommandInterceptor auditCommandInterceptor(AuditStore auditStore) {
    return new AuditCommandInterceptor(auditStore);
  }

  /**
   * Creates a {@link ForgetSubjectService} when a {@link CryptoEngine} bean is available.
   *
   * <p>All registered {@link SubjectDataPurger} beans are injected as a {@link List} and wired in,
   * mirroring how {@link #exportSubjectDataService} collects its {@link SubjectDataCollector} beans
   * (Micronaut injects an empty list when none are registered). Without this the auto-configured
   * forget would crypto-shred the key but never purge read-model projections, leaving derived PII
   * behind after a GDPR Article-17 erasure.
   *
   * @param cryptoEngine the crypto engine
   * @param auditStore optional audit store
   * @param purgers all registered read-model purgers (empty list when none)
   * @param metrics optional metrics collector; a failed purge increments {@code
   *     streamrune.gdpr.purge_failed}
   * @param queryCache the {@link CachingQueryBus}, present when {@code
   *     streamrune.query-cache.enabled=true}; every forget evicts it once its purgers have run, so
   *     a cached answer holding the subject's data is not served after the erasure
   * @param properties the StreamRune configuration: {@code streamrune.gdpr.snapshot-purge} says
   *     whether one of {@code purgers} must be a {@link org.streamrune.core.gdpr.SnapshotPurger} —
   *     for {@code PostgresEventStore}, a {@code PostgresSnapshotStorePurger} the application
   *     declares, since only its domain knows which streams' snapshots hold a subject's data
   *     ({@code required}, the default) or the application has never stored a snapshot ({@code
   *     none}). Otherwise this method throws; {@link StreamRuneConfigValidator} resolves the bean
   *     on the startup event, so that is a startup failure
   * @return a new {@link ForgetSubjectService}
   */
  @Singleton
  @Secondary
  @Requires(beans = CryptoEngine.class)
  public ForgetSubjectService forgetSubjectService(
      CryptoEngine cryptoEngine,
      @jakarta.annotation.Nullable AuditStore auditStore,
      List<SubjectDataPurger> purgers,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable CachingQueryBus queryCache,
      StreamRuneMicronautProperties properties) {
    var b = ForgetSubjectService.builder().cryptoEngine(cryptoEngine).purgers(purgers);
    if (org.streamrune.integration.SnapshotPurgeSetting.parse(properties.gdprSnapshotPurge())
        .withoutSnapshotPurge(purgers)) {
      b.withoutSnapshotPurge();
    }
    if (auditStore != null) {
      b.auditStore(auditStore);
    }
    b.metrics(metricsOrNoop(metrics));
    // A forget evicts the query cache after its last purger, so no cached answer taken before the
    // erasure is served after it.
    b.queryCache(queryCache);
    return b.build();
  }

  /**
   * Creates an {@link ExportSubjectDataService} when at least one {@link SubjectDataCollector} bean
   * is available.
   *
   * @param collectors all registered subject data collectors
   * @param auditStore optional audit store
   * @return a new {@link ExportSubjectDataService}
   */
  @Singleton
  @Secondary
  @Requires(beans = SubjectDataCollector.class)
  public ExportSubjectDataService exportSubjectDataService(
      List<SubjectDataCollector> collectors, @jakarta.annotation.Nullable AuditStore auditStore) {
    var b = ExportSubjectDataService.builder().collectors(collectors);
    if (auditStore != null) {
      b.auditStore(auditStore);
    }
    return b.build();
  }

  /**
   * Creates a {@link DeadLetterRetryRunner} when dead letter retry is enabled and both {@link
   * org.streamrune.core.DeadLetterQueue} and {@link org.streamrune.core.CommandBus} are available.
   * {@code streamrune.dead-letter.enabled} governs only this automatic retry: the command bus keeps
   * dead-lettering into the queue and {@link #deadLetterRetentionSweeper} keeps pruning it.
   *
   * <p>Dead-letter payloads are serialized/deserialized with a DEDICATED mapper built via {@link
   * org.streamrune.runtime.DeadLetterRetryRunner#createObjectMapper(CryptoEngine)} — wired with the
   * {@link CryptoEngine} bean (if there is one), the same way {@link #sagaStore} wires {@code
   * PostgresSagaStore}'s mapper — so {@code @Encrypted} command fields round-trip as ciphertext
   * instead of plaintext PII. This mapper is deliberately NOT the application's shared {@code
   * com.fasterxml.jackson.databind.ObjectMapper} bean (Micronaut's own Jackson auto-configuration):
   * registering {@code CryptoShreddingModule} on that shared instance would silently make
   * crypto-shredding apply to unrelated app-wide JSON handling (e.g. REST responses) for any record
   * that happens to reuse a command type with an {@code @Encrypted} field.
   *
   * <p><b>Command-type registry:</b> the runner resolves a stored DLQ entry's command type through
   * the registry the command bus names every command with. It reads it from a {@code
   * VirtualThreadCommandBus}; for a bus it cannot read it from, it is given the application's
   * {@code CommandTypeRegistry} bean, else the registry of the one {@code VirtualThreadCommandBus}
   * bean, and the start is refused when there is neither or several buses ({@link
   * #replayRegistry}).
   *
   * <p>A runner under a lease needs a command bus that deduplicates. A decorator that hides whether
   * the bus it wraps does is refused, with a message that names its class ({@link
   * org.streamrune.integration.ReplayBus}).
   *
   * @param deadLetterQueue the dead letter queue
   * @param commandBus the command bus
   * @param cryptoEngines all registered {@link CryptoEngine} beans (empty if none; of several, the
   *     one marked {@code @Primary})
   * @param commandBuses the {@link VirtualThreadCommandBus} beans
   * @param commandTypeRegistries the application's {@link org.streamrune.core.CommandTypeRegistry}
   *     beans
   * @param leadership the single-active-consumer leadership, or {@code null} when there is none
   * @param metrics the optional metrics collector
   * @param relayHealth the relay health contributor the runner registers with, or {@code null}
   * @param properties the StreamRune configuration properties
   * @return a new {@link DeadLetterRetryRunner}
   * @throws IllegalStateException if several CryptoEngine beans exist and none is {@code @Primary}
   *     — silently skipping encryption would persist {@code @Encrypted} DLQ payloads as PLAINTEXT
   */
  @Singleton
  @Secondary
  @Requires(
      beans = {org.streamrune.core.DeadLetterQueue.class, org.streamrune.core.CommandBus.class})
  @Requires(property = "streamrune.dead-letter.enabled", value = "true", defaultValue = "true")
  // Back off entirely when the application defines its own runner.
  @Requires(missingBeans = DeadLetterRetryRunner.class)
  @Bean(preDestroy = "close")
  @jakarta.inject.Named(FRAMEWORK_DEAD_LETTER_RETRY_RUNNER)
  public DeadLetterRetryRunner deadLetterRetryRunner(
      org.streamrune.core.DeadLetterQueue deadLetterQueue,
      org.streamrune.core.CommandBus commandBus,
      List<CryptoEngine> cryptoEngines,
      List<VirtualThreadCommandBus> commandBuses,
      List<org.streamrune.core.CommandTypeRegistry> commandTypeRegistries,
      @jakarta.annotation.Nullable
          org.streamrune.core.subscription.SubscriptionLeadership leadership,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth,
      StreamRuneMicronautProperties properties) {
    CryptoEngine cryptoEngine = PrimaryBean.cryptoEngine(cryptoEngines, beanContext, "");
    if (leadership != null
        && leadership != org.streamrune.core.subscription.SubscriptionLeadership.NOOP
        && org.streamrune.integration.ReplayBus.hidesDeduplication(commandBus, commandBuses)) {
      throw new IllegalStateException(
          org.streamrune.integration.ReplayBus.refused(commandBus.getClass()));
    }
    var builder =
        DeadLetterRetryRunner.builder()
            .stopTimeout(backgroundStopTimeout())
            .deadLetterQueue(deadLetterQueue)
            .commandBus(commandBus)
            .objectMapper(
                org.streamrune.runtime.DeadLetterRetryRunner.createObjectMapper(
                    cryptoEngine, metricsOrNoop(metrics)))
            .policy(deadLetterRetryPolicy(properties))
            // The window the inbox retention sweeper prunes with: a keyed entry older than it is
            // refused (STALE_REPLAY_BLOCKED) instead of replayed past its dedup row.
            .inboxRetentionMaxAge(properties.inboxRetentionMaxAge())
            .pollInterval(properties.deadLetterRetryInterval())
            // Metrics bean (MicrometerStreamRuneMetrics when present) so retry-exhaustion emits
            // streamrune.dlq.exhausted + a terminal ERROR log under the default policy; NOOP when
            // absent (behavior unchanged).
            .metrics(metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP);

    org.streamrune.core.CommandTypeRegistry commandTypes =
        replayRegistry(commandBus, commandBuses, commandTypeRegistries);
    if (commandTypes != null) {
      builder.commandTypeRegistry(commandTypes);
    }

    // Thread the single-active-consumer leadership bean (LeaseBasedLeadership when a
    // DataSource is present and the knob is on) into the DLQ retry runner so only the leader
    // replica polls/retries; NOOP (always leader) when absent. Without it, two replicas' staggered
    // polls both re-execute the same DLQ command (duplicate domain events) with no CommandInbox to
    // de-dup.
    builder.leadership(
        leadership != null
            ? leadership
            : org.streamrune.core.subscription.SubscriptionLeadership.NOOP);

    DeadLetterRetryRunner runner = builder.build();
    // Register for relay liveness health so /health degrades if this runner's thread
    // dies.
    if (relayHealth != null) {
      relayHealth.registerDlqRetryRunner(runner);
    }
    return runner;
  }

  /**
   * The registry the dead-letter retry runner reads stored command names with: {@code null} when
   * the command bus it replays on is a {@link VirtualThreadCommandBus}, which the runner reads
   * itself; otherwise (an application's decorator) the one {@code
   * CommandNamesWiring.replayRegistry} chooses from the {@code CommandTypeRegistry} bean and the
   * {@code VirtualThreadCommandBus} beans, refusing the start when it cannot choose one.
   */
  static org.streamrune.core.CommandTypeRegistry replayRegistry(
      org.streamrune.core.CommandBus commandBus,
      List<VirtualThreadCommandBus> commandBuses,
      List<org.streamrune.core.CommandTypeRegistry> commandTypeRegistries) {
    if (commandBus instanceof VirtualThreadCommandBus) {
      return null;
    }
    return org.streamrune.integration.CommandNamesWiring.replayRegistry(
        commandBus.getClass(),
        commandBuses.stream().map(VirtualThreadCommandBus::commandTypes).toList(),
        commandTypeRegistries);
  }

  /**
   * Aggregates outbox-relay and DLQ-retry-runner liveness for the health endpoint. The runners
   * register themselves into it when created, so {@code /health} reports DOWN when a started
   * relay's poll thread has died instead of silently reporting UP.
   *
   * @return a new {@link org.streamrune.runtime.BackgroundRelayHealthContributor}
   */
  @Singleton
  @Secondary
  public org.streamrune.runtime.BackgroundRelayHealthContributor
      backgroundRelayHealthContributor() {
    return new org.streamrune.runtime.BackgroundRelayHealthContributor();
  }

  /**
   * Creates an {@link OutboxPoller} when outbox is enabled and both {@link
   * org.streamrune.core.outbox.OutboxStore} and {@link org.streamrune.core.outbox.OutboxPublisher}
   * are present. Opt-in: requires {@code streamrune.outbox.enabled=true}.
   *
   * <p>The {@link org.streamrune.core.StreamRuneMetrics} bean is wired in when present so {@code
   * streamrune.outbox.delivery_failed} fires on a terminal FAILED entry (the documented alert
   * metric) and {@code streamrune.outbox.pending} tracks the backlog; falls back to {@link
   * org.streamrune.core.StreamRuneMetrics#NOOP} when no metrics bean exists (behavior unchanged).
   *
   * @param store the outbox store
   * @param publisher the outbox publisher
   * @param properties the StreamRune configuration properties
   * @param metrics the optional metrics collector
   * @param relayHealth the relay health contributor that reports the component, or {@code null}
   *     when there is none
   * @param tracing the tracing it starts its spans through
   * @param appendSignal the signal that wakes the relay after an append (SQLite's file signal,
   *     PostgreSQL's NOTIFY), when present
   * @return a new {@link OutboxPoller}
   */
  @Singleton
  @Secondary
  @Requires(
      beans = {
        org.streamrune.core.outbox.OutboxStore.class,
        org.streamrune.core.outbox.OutboxPublisher.class
      })
  @Requires(property = "streamrune.outbox.enabled", value = "true")
  // Back off entirely when the application defines its own poller.
  @Requires(missingBeans = OutboxPoller.class)
  @Bean(preDestroy = "close")
  @jakarta.inject.Named(FRAMEWORK_OUTBOX_POLLER)
  public OutboxPoller outboxPoller(
      org.streamrune.core.outbox.OutboxStore store,
      org.streamrune.core.outbox.OutboxPublisher publisher,
      StreamRuneMicronautProperties properties,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth,
      StreamRuneTracing tracing,
      @jakarta.annotation.Nullable org.streamrune.core.subscription.AppendSignal appendSignal) {
    OutboxPoller poller =
        OutboxPoller.builder()
            .stopTimeout(backgroundStopTimeout())
            .outboxStore(store)
            .publisher(publisher)
            .batchSize(properties.outboxBatchSize())
            .pollInterval(properties.outboxFlushInterval())
            // Expose the retry ladder; transport failures are non-counting regardless.
            .retryPolicy(
                new org.streamrune.core.RetryPolicy(
                    properties.outboxRetryMaxAttempts(),
                    properties.outboxRetryInitialDelay(),
                    properties.outboxRetryBackoffMultiplier()))
            .metrics(metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP)
            .tracing(tracing)
            // The append signal (SQLite's file signal, PostgreSQL's NOTIFY) wakes an idle relay.
            .appendSignal(
                appendSignal != null
                    ? appendSignal
                    : org.streamrune.core.subscription.AppendSignal.NOOP)
            .build();
    // Register for relay liveness health so /health degrades if the relay thread dies.
    if (relayHealth != null) {
      relayHealth.registerOutboxPoller(poller);
    }
    return poller;
  }

  /**
   * Creates an {@link org.streamrune.runtime.OutboxRetentionSweeper} with two independent windows:
   * it prunes {@code DELIVERED} outbox entries older than {@code
   * streamrune.outbox.retention-max-age} (default 7 days) and operator-skipped {@code SKIPPED}
   * entries older than {@code streamrune.outbox.skipped-retention-max-age} (default 30 days — the
   * audit of the skip decision). Zero or negative disables either window. {@code FAILED} entries
   * are never pruned: an operator resolves them through {@link
   * org.streamrune.runtime.OutboxFailedReplayer}. Opt-in: requires {@code
   * streamrune.outbox.enabled=true} and an {@link org.streamrune.core.outbox.OutboxStore} bean
   * (injected by the interface, as the poller and the event store take it, so a store declared as
   * {@code OutboxStore} is pruned too). Started and stopped by {@link StreamRuneLifecycle}. The
   * {@link org.streamrune.core.StreamRuneMetrics} bean is wired in when present so {@code
   * streamrune.outbox.swept_rows} and {@code streamrune.outbox.skipped_swept} are recorded; falls
   * back to {@link org.streamrune.core.StreamRuneMetrics#NOOP} when no metrics bean exists.
   *
   * @param outboxStore the outbox store to prune
   * @param properties the StreamRune configuration properties
   * @param metrics the optional metrics collector
   * @param relayHealth the relay health contributor that reports the component, or {@code null}
   *     when there is none
   * @return a new {@link org.streamrune.runtime.OutboxRetentionSweeper}
   */
  @Singleton
  @Secondary
  @Requires(beans = org.streamrune.core.outbox.OutboxStore.class)
  @Requires(property = "streamrune.outbox.enabled", value = "true")
  // Back off entirely when the application defines its own sweeper —
  // otherwise the framework's 7d default keeps DELETING rows the user's window meant to keep.
  @Requires(missingBeans = org.streamrune.runtime.OutboxRetentionSweeper.class)
  @Bean(preDestroy = "close")
  @jakarta.inject.Named(FRAMEWORK_OUTBOX_RETENTION_SWEEPER)
  public org.streamrune.runtime.OutboxRetentionSweeper outboxRetentionSweeper(
      org.streamrune.core.outbox.OutboxStore outboxStore,
      StreamRuneMicronautProperties properties,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth) {
    return registerRetentionSweeperHealth(
        relayHealth,
        new org.streamrune.runtime.OutboxRetentionSweeper(
            outboxStore,
            properties.outboxRetentionMaxAge(),
            properties.outboxSkippedRetentionMaxAge(),
            java.time.Duration.ofHours(1),
            java.time.Clock.systemUTC(),
            metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP,
            backgroundStopTimeout()));
  }

  /**
   * Creates an {@link org.streamrune.runtime.OutboxFailedReplayer} beside the outbox poller for
   * operator-driven recovery of terminal {@code FAILED} outbox entries: {@code replay(id)} resets
   * one entry to {@code PENDING} in its original position (same {@code seq}), {@code
   * replayFailed(int)} does so oldest-first in bulk, {@code skip(id, by, reason)} moves one entry
   * to the audited {@code SKIPPED} state (releasing its aggregate on a strict channel), and {@code
   * skipFailed(max, by, reason)} is the bulk mirror of {@code replayFailed}. Opt-in: requires
   * {@code streamrune.outbox.enabled=true} and an {@link org.streamrune.core.outbox.OutboxStore}
   * bean. It is <em>not</em> a runner (no lifecycle); the application invokes it from an admin
   * endpoint. The {@link org.streamrune.core.StreamRuneMetrics} bean is wired in when present so
   * {@code streamrune.outbox.replayed} and {@code streamrune.outbox.skipped} are recorded; falls
   * back to {@link org.streamrune.core.StreamRuneMetrics#NOOP} when no metrics bean exists.
   *
   * @param store the outbox store
   * @param metrics the optional metrics collector
   * @return a new {@link org.streamrune.runtime.OutboxFailedReplayer}
   */
  @Singleton
  @Secondary
  @Requires(beans = org.streamrune.core.outbox.OutboxStore.class)
  @Requires(property = "streamrune.outbox.enabled", value = "true")
  public org.streamrune.runtime.OutboxFailedReplayer outboxFailedReplayer(
      org.streamrune.core.outbox.OutboxStore store,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics) {
    return new org.streamrune.runtime.OutboxFailedReplayer(
        store, metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP);
  }

  /**
   * The signal that wakes the polling subscriptions of the projections, the sagas, the outbox relay
   * and the SSE feed after a committed append. On PostgreSQL it is a {@link
   * org.streamrune.postgres.PostgresAppendSignal}: one {@code LISTEN} connection, from a pool of
   * one opened from the {@code DataSource}'s settings, whose {@code NOTIFY} wake-ups reach every
   * one of them, registered with the relay health as {@code event-notify-listen}, started with the
   * runners and closed with the context ({@link AppendSignalLifecycle}); with {@code
   * streamrune.subscription.listen-notify.enabled=false} it is {@link
   * org.streamrune.core.subscription.AppendSignal#NOOP} and they read on their polling interval
   * alone. On SQLite it is the backend's ({@link BackendStores#appendSignal}), the signal of the
   * database file. Inject it into a {@code PollingEventSubscription} the application builds itself.
   * An application bean replaces it: one that is {@code NOOP} leaves the subscriptions to their
   * polling interval.
   *
   * @param stores the backend's stores
   * @param dataSource the application's data source
   * @param environment where {@code streamrune.subscription.listen-notify.enabled} is read
   * @param minInterval {@code streamrune.subscription.listen-notify.min-interval}, the shortest
   *     time a woken loop leaves after a read
   * @param metrics the metrics the listener counts its reconnects in, if any
   * @param relayHealth the relay health the listener is reported in, if any
   * @param lifecycle starts the signal with the runners and closes it with the context
   * @return the signal
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  @Requires(missingBeans = org.streamrune.core.subscription.AppendSignal.class)
  public org.streamrune.core.subscription.AppendSignal appendSignal(
      BackendStores stores,
      DataSource dataSource,
      io.micronaut.context.env.Environment environment,
      @io.micronaut.context.annotation.Property(
              name = org.streamrune.integration.ListenNotifySetting.MIN_INTERVAL_PROPERTY,
              defaultValue = "250ms")
          java.time.Duration minInterval,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth,
      AppendSignalLifecycle lifecycle) {
    if (!org.streamrune.integration.ListenNotifySetting.appliesTo(stores.backendName())) {
      return stores.appendSignal();
    }
    if (!org.streamrune.integration.ListenNotifySetting.enabled(
        environment
            .getProperty(org.streamrune.integration.ListenNotifySetting.PROPERTY, String.class)
            .orElse(null))) {
      if (relayHealth != null) {
        relayHealth.registerPushListener(org.streamrune.runtime.PushListenerAware.DISABLED);
      }
      return org.streamrune.core.subscription.AppendSignal.NOOP;
    }
    var signal =
        org.streamrune.postgres.PostgresAppendSignal.builder()
            .dataSource(dataSource)
            .minWakeInterval(minInterval)
            .metrics(metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP)
            .build();
    lifecycle.manage(signal);
    if (relayHealth != null) {
      relayHealth.registerPushListener(signal);
    }
    return signal;
  }

  /**
   * The backend's per-instance leadership ({@link BackendStores#leadership}; on PostgreSQL a {@link
   * org.streamrune.postgres.LeaseBasedLeadership}) — a DB-clocked, persisted lease with a monotonic
   * fencing {@code epoch} — so that, with more than one replica of the same projection/subscription
   * running, at most one replica is the active consumer and the others sit in standby. Leadership
   * is a single atomic upsert over {@code subscription_leases} decided by the database clock (no
   * session state, no dedicated connection held across calls), so it is correct under any
   * connection pooling; the leader's monotonic epoch fences a superseded leader out at the
   * projection commit. Requires a {@link DataSource} and {@code
   * streamrune.subscription.single-active-consumer.enabled} reading as on (default on) — through
   * {@code SingleActiveConsumerEnabled}, the reading the saga forward fence's {@code auto} follows
   * too. The lease TTL is {@code streamrune.subscription.single-active-consumer.lease-ttl} (default
   * 15s), how soon a standby can take it over; the renew heartbeat runs at {@code ttl/3}. When
   * absent or disabled the projection runners fall back to {@link
   * org.streamrune.core.subscription.SubscriptionLeadership#NOOP} (always leader — single-instance
   * behavior unchanged). {@link StreamRuneShutdown} closes it on {@code ShutdownEvent}, after the
   * runners and while the {@code DataSource} is still open, also with the runner lifecycle disabled
   * ({@code streamrune.runner-lifecycle-enabled=false}); the {@code @Bean(preDestroy = "close")} is
   * the fallback that stops the renew heartbeat when that event did not reach it. The bundle hands
   * out one leadership per TTL and closes it too when it is closed; closing it more than once is
   * harmless.
   *
   * @param stores the backend's stores
   * @param properties the StreamRune configuration (supplies the lease TTL)
   * @return the backend's leadership for the lease TTL
   */
  @Singleton
  @Secondary
  @Requires(beans = DataSource.class)
  @Requires(condition = StreamRuneMicronautModule.SingleActiveConsumerEnabled.class)
  // Back off entirely when the application supplies its
  // own leadership coordinator. Unlike the inert @Secondary component defaults,
  // LeaseBasedLeadership STARTS a renew-heartbeat thread in its constructor, so leaving the
  // definition registered means a stray heartbeat (and a second lease holder id) the moment
  // anything resolves it by type.
  @Requires(missingBeans = org.streamrune.core.subscription.SubscriptionLeadership.class)
  @Bean(preDestroy = "close")
  public org.streamrune.core.subscription.SubscriptionLeadership subscriptionLeadership(
      BackendStores stores, StreamRuneMicronautProperties properties) {
    Duration leaseTtl = properties.subscriptionLeaseTtl();
    // An explicit null keeps the documented 15s default; the backend refuses a null TTL.
    return stores.leadership(leaseTtl != null ? leaseTtl : Duration.ofSeconds(15));
  }

  /**
   * Matches when {@code streamrune.subscription.single-active-consumer.enabled} reads as on through
   * {@link org.streamrune.integration.SingleActiveConsumerSetting#enabled}, the parser {@link
   * SagaEventPathRetentionConfigurer} reads it through for the forward fence's {@code auto}.
   * {@code @Requires(notEquals = "false")} kept the leadership bean for {@code off}, {@code no} or
   * {@code 0} while the fence read them as off. An unknown spelling throws, so the context does not
   * start. Unset, the property follows {@code streamrune.backend}: on for {@code postgres}, off for
   * {@code sqlite}, where an explicit on fails the start (SQLite is single-instance). Public only
   * because Micronaut instantiates it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class SingleActiveConsumerEnabled
      implements io.micronaut.context.condition.Condition {
    @Override
    public boolean matches(io.micronaut.context.condition.ConditionContext context) {
      if (!(context.getBeanContext()
          instanceof io.micronaut.context.ApplicationContext application)) {
        return org.streamrune.integration.SingleActiveConsumerSetting.enabled(null, "postgres");
      }
      String value =
          application
              .getProperty(
                  org.streamrune.integration.SingleActiveConsumerSetting.PROPERTY, String.class)
              .orElse(null);
      String backend =
          org.streamrune.integration.BackendSelection.parse(
              application
                  .getProperty(org.streamrune.integration.BackendSelection.PROPERTY, String.class)
                  .orElse(null));
      return org.streamrune.integration.SingleActiveConsumerSetting.enabled(value, backend);
    }
  }

  /**
   * Creates an {@link InboxRetentionSweeper} that prunes command-inbox rows older than {@code
   * streamrune.inbox.retention-max-age} (default 7 days). Only created for a store the framework
   * built — the backend's {@link BackendStores#commandInbox()}, present with a DataSource — or one
   * the application declares as a {@link PostgresCommandInbox}, which then is the one it prunes
   * ({@link FrameworkOrPostgresCommandInbox}); an application inbox of any other type is never
   * pruned, whatever its bean name. The retention window exceeds typical broker redelivery and
   * subscription replay horizons so a pruned key cannot re-admit a duplicate. Started and stopped
   * by {@link StreamRuneLifecycle}. The {@link org.streamrune.core.StreamRuneMetrics} bean is wired
   * in when present so {@code streamrune.inbox.swept_rows} is recorded; falls back to {@link
   * org.streamrune.core.StreamRuneMetrics#NOOP} when no metrics bean exists.
   *
   * @param applicationInbox the application's {@link PostgresCommandInbox} bean, or {@code null}
   * @param stores the backend's stores, or {@code null} without a DataSource
   * @param properties the StreamRune configuration properties
   * @param metrics the optional metrics collector
   * @param relayHealth the relay health contributor that reports the component, or {@code null}
   *     when there is none
   * @return a new {@link InboxRetentionSweeper}
   */
  @Singleton
  @Secondary
  @Requires(condition = FrameworkOrPostgresCommandInbox.class)
  // Back off entirely when the application defines its own sweeper.
  @Requires(missingBeans = InboxRetentionSweeper.class)
  @Bean(preDestroy = "close")
  @jakarta.inject.Named(FRAMEWORK_INBOX_RETENTION_SWEEPER)
  public InboxRetentionSweeper inboxRetentionSweeper(
      @jakarta.annotation.Nullable PostgresCommandInbox applicationInbox,
      @jakarta.annotation.Nullable BackendStores stores,
      StreamRuneMicronautProperties properties,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth) {
    return registerRetentionSweeperHealth(
        relayHealth,
        new InboxRetentionSweeper(
            applicationInbox != null ? applicationInbox : stores.commandInbox(),
            properties.inboxRetentionMaxAge(),
            java.time.Duration.ofHours(1),
            java.time.Clock.systemUTC(),
            metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP,
            backgroundStopTimeout()));
  }

  /**
   * Creates a {@link org.streamrune.runtime.SagaDeadLetterRetentionSweeper} that prunes quarantined
   * saga dead-letter entries older than {@code streamrune.saga.dead-letter-retention-max-age}
   * (default 7 days, and must not exceed {@code streamrune.inbox.retention-max-age} — see {@link
   * org.streamrune.integration.SagaRetentionValidator}). Only created when sagas are enabled, for a
   * store the framework built — the backend's {@link BackendStores#sagaDeadLetterStore()}, present
   * with a DataSource — or one the application declares as a {@link
   * org.streamrune.postgres.PostgresSagaDeadLetterStore}, which then is the one it prunes ({@link
   * FrameworkOrPostgresSagaDeadLetterStore}); an application store of any other type is never
   * pruned, whatever its bean name. Started and stopped by {@link StreamRuneLifecycle}. The {@link
   * org.streamrune.core.StreamRuneMetrics} bean is wired in when present so {@code
   * streamrune.saga.dead_letters_swept} is recorded; falls back to {@link
   * org.streamrune.core.StreamRuneMetrics#NOOP} when no metrics bean exists.
   *
   * @param applicationStore the application's {@link
   *     org.streamrune.postgres.PostgresSagaDeadLetterStore} bean, or {@code null}
   * @param stores the backend's stores, or {@code null} without a DataSource
   * @param properties the StreamRune configuration properties
   * @param metrics the optional metrics collector
   * @param relayHealth the relay health contributor that reports the component, or {@code null}
   *     when there is none
   * @return a new {@link org.streamrune.runtime.SagaDeadLetterRetentionSweeper}
   */
  @Singleton
  @Secondary
  @Requires(condition = FrameworkOrPostgresSagaDeadLetterStore.class)
  @Requires(property = "streamrune.saga.enabled", value = "true", defaultValue = "true")
  // Back off entirely when the application defines its own sweeper.
  @Requires(missingBeans = org.streamrune.runtime.SagaDeadLetterRetentionSweeper.class)
  @Bean(preDestroy = "close")
  @jakarta.inject.Named(FRAMEWORK_SAGA_DEAD_LETTER_RETENTION_SWEEPER)
  public org.streamrune.runtime.SagaDeadLetterRetentionSweeper sagaDeadLetterRetentionSweeper(
      @jakarta.annotation.Nullable
          org.streamrune.postgres.PostgresSagaDeadLetterStore applicationStore,
      @jakarta.annotation.Nullable BackendStores stores,
      StreamRuneMicronautProperties properties,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth) {
    return registerRetentionSweeperHealth(
        relayHealth,
        new org.streamrune.runtime.SagaDeadLetterRetentionSweeper(
            applicationStore != null ? applicationStore : stores.sagaDeadLetterStore(),
            properties.sagaDeadLetterRetentionMaxAge(),
            java.time.Duration.ofHours(1),
            java.time.Clock.systemUTC(),
            metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP,
            backgroundStopTimeout()));
  }

  /**
   * Matches when the framework built a command inbox — a {@link BackendStores} bean exists, which
   * {@link #commandInbox} takes its store from — or the application declares a {@link
   * PostgresCommandInbox} bean: exactly the cases {@code @Requires(beans =
   * PostgresCommandInbox.class)} matched while the framework's inbox bean carried that type. A bean
   * condition on the {@code CommandInbox} interface would also match an application store of
   * another type, which the framework must never prune. Public only because Micronaut instantiates
   * it for {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class FrameworkOrPostgresCommandInbox
      implements io.micronaut.context.condition.Condition {
    @Override
    public boolean matches(io.micronaut.context.condition.ConditionContext context) {
      io.micronaut.context.BeanContext beans = context.getBeanContext();
      return beans.containsBean(BackendStores.class)
          || beans.containsBean(PostgresCommandInbox.class);
    }
  }

  /**
   * Matches when the framework built a saga dead-letter store — a {@link BackendStores} bean
   * exists, which {@link #sagaDeadLetterStore} takes its store from — or the application declares a
   * {@link org.streamrune.postgres.PostgresSagaDeadLetterStore} bean: exactly the cases
   * {@code @Requires(beans = PostgresSagaDeadLetterStore.class)} matched while the framework's
   * store bean carried that type. Public only because Micronaut instantiates it for
   * {@code @Requires(condition = ...)}.
   *
   * @hidden
   */
  @Internal
  public static final class FrameworkOrPostgresSagaDeadLetterStore
      implements io.micronaut.context.condition.Condition {
    @Override
    public boolean matches(io.micronaut.context.condition.ConditionContext context) {
      io.micronaut.context.BeanContext beans = context.getBeanContext();
      return beans.containsBean(BackendStores.class)
          || beans.containsBean(org.streamrune.postgres.PostgresSagaDeadLetterStore.class);
    }
  }

  /**
   * Creates a {@link org.streamrune.runtime.DeadLetterRetentionSweeper} that prunes command
   * dead-letter-queue entries older than {@code streamrune.dead-letter.retention-max-age} (default
   * 7 days). A DLQ entry holds the full command payload (encrypted where {@code @Encrypted} fields
   * apply per) — this bounds how long that payload remains queryable, a GDPR storage-limitation
   * concern. Only created when a {@link org.streamrune.core.DeadLetterQueue} bean is present,
   * mirroring how {@link #deadLetterRetryRunner} is gated on the generic interface rather than a
   * Postgres-specific type — an implementation that does not support retention pruning throws
   * {@code UnsupportedOperationException} from {@code deleteOlderThan}, so the sweeper fails loudly
   * (not silently) on its first cycle.
   *
   * <p>Created for every {@link org.streamrune.core.DeadLetterQueue} bean — the framework registers
   * none itself, so that is always one the application supplied — because the command bus
   * dead-letters into whichever queue bean exists. Unlike {@link #deadLetterRetryRunner} it is
   * therefore <em>not</em> gated on {@code streamrune.dead-letter.enabled}, which switches only the
   * automatic retry: an operator who turns replays off and relies on the admin retry would
   * otherwise keep every exhausted command's payload for ever. A zero or negative {@code
   * retention-max-age} is the switch that turns pruning off (the sweeper then logs that at start).
   * Started and stopped by {@link StreamRuneLifecycle}.
   *
   * @param deadLetterQueue the command dead-letter queue to prune
   * @param properties the StreamRune configuration properties
   * @param metrics the optional metrics collector
   * @param relayHealth the relay health contributor that reports the component, or {@code null}
   *     when there is none
   * @return a new {@link org.streamrune.runtime.DeadLetterRetentionSweeper}
   */
  @Singleton
  @Secondary
  @Requires(beans = org.streamrune.core.DeadLetterQueue.class)
  // Back off entirely when the application defines its own sweeper.
  @Requires(missingBeans = org.streamrune.runtime.DeadLetterRetentionSweeper.class)
  @Bean(preDestroy = "close")
  @jakarta.inject.Named(FRAMEWORK_DEAD_LETTER_RETENTION_SWEEPER)
  public org.streamrune.runtime.DeadLetterRetentionSweeper deadLetterRetentionSweeper(
      org.streamrune.core.DeadLetterQueue deadLetterQueue,
      StreamRuneMicronautProperties properties,
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics,
      @jakarta.annotation.Nullable
          org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth) {
    return registerRetentionSweeperHealth(
        relayHealth,
        new org.streamrune.runtime.DeadLetterRetentionSweeper(
            deadLetterQueue,
            properties.deadLetterRetentionMaxAge(),
            java.time.Duration.ofHours(1),
            java.time.Clock.systemUTC(),
            metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP,
            backgroundStopTimeout()));
  }

  /**
   * Registers a freshly created retention sweeper with the relay-health contributor (when one is
   * present) so {@code /health} reports DOWN if its sweep thread dies, exactly like the outbox
   * poller and the DLQ retry runner. Returns the sweeper for chaining.
   */
  private static <S extends org.streamrune.runtime.RetentionSweeper>
      S registerRetentionSweeperHealth(
          @jakarta.annotation.Nullable
              org.streamrune.runtime.BackgroundRelayHealthContributor relayHealth,
          S sweeper) {
    if (relayHealth != null) {
      relayHealth.registerRetentionSweeper(sweeper);
    }
    return sweeper;
  }

  /** The application's metrics bean, or {@code StreamRuneMetrics.NOOP} when it has none. */
  static org.streamrune.core.StreamRuneMetrics metricsOrNoop(
      @jakarta.annotation.Nullable org.streamrune.core.StreamRuneMetrics metrics) {
    return metrics != null ? metrics : org.streamrune.core.StreamRuneMetrics.NOOP;
  }
}
