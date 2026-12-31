package org.streamrune.quarkus;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithConverter;
import io.smallrye.config.WithDefault;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Configuration properties for StreamRune in Quarkus applications.
 *
 * <p>Maps to the {@code streamrune.} configuration prefix using SmallRye {@code @ConfigMapping}.
 * Property names are the kebab-case form of the accessor names, e.g. {@code
 * streamrune.snapshot-every-n-events} or {@code streamrune.retry-max-attempts}. The
 * saga/outbox/dead-letter/metrics/query-cache groups nest, e.g. {@code streamrune.outbox.enabled} —
 * the same keys as the Spring and Micronaut integrations, so configuration is portable across
 * runtimes.
 *
 * <p>Quarkus registers {@code @ConfigMapping} interfaces found in indexed archives — this library
 * ships both a {@code META-INF/beans.xml} marker and a Jandex index, so the mapping is picked up by
 * any application that depends on this module; no extension build step is required.
 */
@ConfigMapping(prefix = "streamrune")
public interface StreamRuneQuarkusProperties {

  /**
   * The storage backend every store is built on: {@code postgres} (the default) or {@code sqlite}
   * ({@code streamrune.backend}). Any other value, or {@code sqlite} without the module {@code
   * org.streamrune:streamrune-sqlite} on the classpath, fails the start.
   */
  @WithDefault("postgres")
  String backend();

  /** Snapshot is taken every N events per aggregate. */
  @WithDefault("100")
  int snapshotEveryNEvents();

  /** Maximum number of command retry attempts on concurrency conflicts. */
  @WithDefault("3")
  int retryMaxAttempts();

  /** Delay before the first command retry. */
  @WithDefault("PT0.05S")
  @WithConverter(StrictDurationConverter.class)
  Duration retryInitialDelay();

  /** Multiplier applied to the retry delay after each failed attempt. */
  @WithDefault("2.0")
  double retryBackoffMultiplier();

  /**
   * Catch-up polling interval for the event subscriptions of auto-discovered CONTINUOUS
   * projections.
   */
  @WithDefault("PT5S")
  @WithConverter(StrictDurationConverter.class)
  Duration pollingInterval();

  /** Random jitter added to the polling interval. */
  @WithDefault("PT1S")
  @WithConverter(StrictDurationConverter.class)
  Duration pollingJitter();

  /** Maximum time to wait for an aggregate lock. */
  @WithDefault("PT5S")
  @WithConverter(StrictDurationConverter.class)
  Duration lockTimeout();

  /** Number of stripes in the local aggregate locker. */
  @WithDefault("1024")
  int stripeCount();

  /**
   * Admission-control budget for {@code executeAsync} — commands admitted and not yet complete
   * beyond this many are refused immediately with {@code CommandBusOverloadedException}; the
   * synchronous {@code execute} path is unaffected.
   */
  @WithDefault("10000")
  int maxInFlightAsyncCommands();

  /** Consecutive failures before the circuit breaker opens. */
  @WithDefault("5")
  int circuitBreakerFailureThreshold();

  /** How long the circuit breaker stays open before allowing a probe. */
  @WithDefault("PT30S")
  @WithConverter(StrictDurationConverter.class)
  Duration circuitBreakerCooldown();

  /** Whether per-event audit logging to the event audit store is enabled. */
  @WithDefault("false")
  @WithConverter(StrictBooleanConverter.class)
  boolean eventAuditEnabled();

  /** Whether the projection dead-letter store is enabled. */
  @WithDefault("false")
  @WithConverter(StrictBooleanConverter.class)
  boolean projectionDlqEnabled();

  /**
   * Query cache configuration, {@code streamrune.query-cache.*}. Note that {@code
   * streamrune.query-cache.enabled} is read at build time ({@code @IfBuildProperty}) to decide
   * whether the {@code CachingQueryBus} bean exists.
   */
  QueryCacheConfig queryCache();

  /** Event-store configuration, {@code streamrune.event-store.*}. */
  EventStoreConfig eventStore();

  /** Configuration of the default read-model store, {@code streamrune.read-model.*}. */
  ReadModelConfig readModel();

  /** Saga configuration, {@code streamrune.saga.*}. */
  SagaConfig saga();

  /** Outbox configuration, {@code streamrune.outbox.*}. */
  OutboxConfig outbox();

  /** Command-inbox configuration, {@code streamrune.inbox.*}. */
  InboxConfig inbox();

  /** Dead-letter retry configuration, {@code streamrune.dead-letter.*}. */
  DeadLetterConfig deadLetter();

  /**
   * Subscription (single-active-consumer leadership) configuration, {@code
   * streamrune.subscription.*}.
   */
  SubscriptionConfig subscription();

  /** Configuration of all background loops, {@code streamrune.background.*}. */
  BackgroundConfig background();

  /** HTTP configuration, {@code streamrune.web.*}. */
  WebConfig web();

  /**
   * Every key under {@code streamrune.projections.}, as written after that prefix, to its text:
   * {@code streamrune.projections.orders.enabled=false} is the entry {@code orders.enabled} with
   * {@code false}. Declared so that the configuration accepts the keys the projection discovery
   * reads by name — {@code streamrune.projections.auto-discovery.enabled}, {@code
   * streamrune.projections.<name>.enabled}, {@code .error-strategy}, {@code .batch-size}, {@code
   * .fetch-size} and {@code .start-at} — from a file or a system property: SmallRye refuses a key
   * under {@code streamrune} that no member of this mapping declares. The discovery reads the
   * values by those names from the configuration, not from this map; {@link
   * ProjectionKeysValidator} refuses the start for another key here from a file or a system
   * property, unless unknown keys are allowed ({@code
   * quarkus.config.mapping.validate-unknown=false}).
   */
  Map<String, Optional<String>> projections();

  /** GDPR configuration of the produced {@code ForgetSubjectService}, {@code streamrune.gdpr.*}. */
  GdprConfig gdpr();

  /** GDPR section, {@code streamrune.gdpr.*}. */
  interface GdprConfig {

    /**
     * Whether the produced {@code ForgetSubjectService} must run a {@code SnapshotPurger} bean:
     * {@code required} (default) — declare one, for {@code PostgresEventStore} a {@code
     * PostgresSnapshotStorePurger}, or startup fails; {@code none} — the application has never
     * stored a snapshot, and the service is built with {@code withoutSnapshotPurge()}. Read through
     * {@link org.streamrune.integration.SnapshotPurgeSetting}; an unknown value fails startup
     * ({@link StreamRuneConfigValidator}), naming the property.
     */
    @WithDefault("required")
    String snapshotPurge();
  }

  /** Metrics configuration, {@code streamrune.metrics.*}. */
  MetricsConfig metrics();

  /** Whether the Bean Validation command interceptor is enabled. */
  @WithDefault("true")
  @WithConverter(StrictBooleanConverter.class)
  boolean validationEnabled();

  /** Whether the startup banner/log line is emitted. */
  @WithDefault("true")
  @WithConverter(StrictBooleanConverter.class)
  boolean startupLog();

  /** Event-metadata configuration, {@code streamrune.metadata.*} (baggage allowlisting). */
  MetadataConfig metadata();

  /** Security configuration, {@code streamrune.security.*} (authorization-identity source). */
  SecurityConfig security();

  /** JVM configuration, {@code streamrune.jvm.*}. */
  JvmConfig jvm();

  /** Server-Sent Events configuration, {@code streamrune.sse.*}. */
  SseConfig sse();

  /**
   * Tracing configuration, {@code streamrune.tracing.*}: the switches of the spans StreamRune
   * starts. Runtime configuration: a deployment switches an area without a rebuild.
   */
  TracingConfig tracing();

  /**
   * Tracing section, {@code streamrune.tracing.*}. The switches take effect when the application
   * has OpenTelemetry (an {@code OpenTelemetry} bean, or a registered global OpenTelemetry such as
   * the Java agent's); without it nothing is traced and the switches do nothing.
   */
  interface TracingConfig {

    /** The master switch: {@code false} starts no StreamRune span at all. */
    @WithDefault("true")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /** The {@code command/…} spans, {@code streamrune.tracing.command.*}. */
    AreaConfig command();

    /** The {@code subscription/…/deliver} spans, {@code streamrune.tracing.subscription.*}. */
    AreaConfig subscription();

    /** The {@code projection/…/process} spans, {@code streamrune.tracing.projection.*}. */
    AreaConfig projection();

    /**
     * The {@code eventstore/…} spans, snapshots included, {@code streamrune.tracing.event-store.*}.
     */
    AreaConfig eventStore();

    /** The {@code lock/acquire} spans, {@code streamrune.tracing.lock.*}. */
    AreaConfig lock();

    /**
     * The {@code outbox/relay} and {@code outbox/publish} spans, {@code
     * streamrune.tracing.outbox.*}.
     */
    AreaConfig outbox();

    /** The {@code saga/…} spans, {@code streamrune.tracing.saga.*}. */
    AreaConfig saga();

    /** The switch of one area. */
    interface AreaConfig {

      /** Whether the spans of the area are started. */
      @WithDefault("true")
      @WithConverter(StrictBooleanConverter.class)
      boolean enabled();
    }
  }

  /** Event-store section, {@code streamrune.event-store.*}. */
  interface EventStoreConfig {

    /** Event-store schema management configuration, {@code streamrune.event-store.schema.*}. */
    SchemaConfig schema();

    /**
     * The bound on every statement the event store runs, {@code
     * streamrune.event-store.statement-timeout}. A statement past it is cancelled and the operation
     * fails. Applied per transaction or per statement, never on the pooled connection's session.
     * {@code PT0S} sets no bound of the store's own, so the session's {@code statement_timeout}
     * applies; a negative value or a positive one below one millisecond fails the boot.
     */
    @WithDefault("PT30S")
    @WithConverter(StrictDurationConverter.class)
    Duration statementTimeout();

    /**
     * How many appends may be in flight at once on one event store of this instance, {@code
     * streamrune.event-store.max-concurrent-appends}. Default 4, minimum 1; further appends wait
     * for a free slot. The connection pool should have at least this value plus one connections.
     * PostgreSQL only: SQLite ignores it, with one WARN at startup when the property is set. A
     * value below 1 fails the boot.
     */
    @WithDefault("4")
    int maxConcurrentAppends();

    /**
     * How the event store sends its appends to the database, {@code
     * streamrune.event-store.append-mode}: {@code single-flight} (default) or {@code group-commit},
     * in any case. Group commit is PostgreSQL only and fails the boot on SQLite; any other value
     * fails the boot.
     */
    @WithDefault("single-flight")
    String appendMode();

    /** Schema management section, {@code streamrune.event-store.schema.*}. */
    interface SchemaConfig {

      /**
       * Whether the event store auto-creates / migrates its schema on startup using the bundled
       * Flyway migrations.
       */
      @WithDefault("true")
      @WithConverter(StrictBooleanConverter.class)
      boolean autoInitialize();
    }
  }

  /**
   * Read-model section, {@code streamrune.read-model.*}: the default read-model store, {@code
   * postgres}, the {@code PostgresReadModelStore} the integration produces on the application's
   * {@code DataSource}.
   */
  interface ReadModelConfig {

    /** Read-model schema management, {@code streamrune.read-model.schema.*}. */
    SchemaConfig schema();

    /** Schema management section, {@code streamrune.read-model.schema.*}. */
    interface SchemaConfig {

      /**
       * Whether the default read-model store applies the read-model migration series ({@code
       * db/readmodel-migration}) at startup, {@code streamrune.read-model.schema.auto-initialize}.
       * Unset, it follows {@code streamrune.event-store.schema.auto-initialize}. The schema is
       * validated either way.
       */
      @WithConverter(StrictBooleanConverter.class)
      Optional<Boolean> autoInitialize();
    }
  }

  /** Section of all background loops, {@code streamrune.background.*}. */
  interface BackgroundConfig {

    /**
     * How long a stop waits for the work in flight of each background loop before it gives up with
     * a WARN: the outbox relay, the dead-letter retry, the saga timeouts, the compensation retry
     * and the retention sweepers. At least 1 ms; less, zero and a negative value included, fails
     * the start. Default 30s.
     */
    @WithDefault("30s")
    @WithConverter(StrictDurationConverter.class)
    java.time.Duration stopTimeout();
  }

  /** Saga section, {@code streamrune.saga.*}. */
  interface SagaConfig {

    /** Whether the PostgreSQL saga store bean is produced. */
    @WithDefault("true")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * How long to keep quarantined saga dead-letter entries before the {@link
     * org.streamrune.runtime.SagaDeadLetterRetentionSweeper} deletes them. Zero or negative
     * disables retention pruning. Use ISO-8601 duration syntax, e.g. {@code PT168H} (7 days).
     *
     * <p>Defaults to the inbox retention window (7d) and MUST NOT exceed {@code
     * streamrune.inbox.retention-max-age}: a mid-compensation dead-letter is replayable throughout
     * this window and its replay re-derives the original command-inbox dedup keys, so if it
     * outlives those keys a replay re-executes an already-succeeded compensation (double refund).
     * The saga lifecycle fails fast on a config that violates this.
     */
    @WithDefault("PT168H")
    @WithConverter(StrictDurationConverter.class)
    Duration deadLetterRetentionMaxAge();

    /**
     * Whether the auto-wired {@link org.streamrune.runtime.SagaCompensationRetrySweeper} (one per
     * {@code SagaRunner} bean) re-drives stuck {@code COMPENSATING} sagas — the durable recovery
     * path for a saga with no timeout runner. {@code false} keeps the sweeper running in
     * sampling-only mode so {@code streamrune.saga.compensating} / {@code faulted_rows} stay live.
     */
    @WithDefault("true")
    @WithConverter(StrictBooleanConverter.class)
    boolean compensationRetryEnabled();

    /**
     * How often the compensation-retry sweeper re-drives, and the age below which a just-claimed
     * compensation episode is not yet re-driven (so it does not race the event path). ISO-8601,
     * e.g. {@code PT60S}.
     */
    @WithDefault("PT60S")
    @WithConverter(StrictDurationConverter.class)
    Duration compensationRetryInterval();

    /**
     * How long a saga may stay {@code COMPENSATING} before the sweeper terminalizes it {@code
     * FAULTED} (poison bound). ISO-8601, e.g. {@code PT1H}.
     */
    @WithDefault("PT1H")
    @WithConverter(StrictDurationConverter.class)
    Duration compensationRetryGiveUpAfter();

    /**
     * The forward fence of the {@code SagaRunner} beans whose builder named none: {@code auto}
     * follows {@code streamrune.subscription.single-active-consumer.enabled}, {@code on} fences,
     * {@code off} does not. Bound as text so that an unquoted YAML {@code on}/{@code off} (read as
     * a boolean) means the same as the quoted word.
     */
    @WithDefault("auto")
    String forwardFence();

    /**
     * How many saga steps of one page a {@code SagaRunner} runs at once, from 1 to 64, for every
     * runner whose builder named none and whose subscription has no value of its own. Bound as text
     * so that an unreadable value fails startup naming the property.
     */
    @WithDefault("4")
    String parallelism();

    /**
     * The saga types another service, or another release during a rollout, drives over the same
     * database: the startup check that refuses sagas and saga dead letters of a saga type no {@code
     * SagaRunner} bean drives leaves them alone. None by default.
     */
    Optional<List<String>> otherServiceTypes();

    /**
     * Every key under {@code streamrune.saga.subscriptions.}, as written after that prefix, to its
     * text: {@code streamrune.saga.subscriptions.order-saga.parallelism=16} is the entry {@code
     * order-saga.parallelism} with {@code 16}. Declared so that the configuration accepts the
     * per-subscription key {@code streamrune.saga.subscriptions.<name>.parallelism}: SmallRye
     * refuses a key under {@code streamrune} that no member of this mapping declares. The
     * integration reads the per-subscription values from the configuration's property names, where
     * a key that is not {@code <name>.parallelism} fails startup naming it, and an environment
     * variable names a subscription in its own spelling.
     */
    Map<String, Optional<String>> subscriptions();
  }

  /** Outbox section, {@code streamrune.outbox.*}. */
  interface OutboxConfig {

    /** Whether the outbox poller is enabled (requires an OutboxStore and OutboxPublisher bean). */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * Number of outbox entries the relay claims per batch; one poll claims batch after batch while
     * a backlog drains.
     */
    @WithDefault("100")
    int batchSize();

    /** Interval between two polls of the outbox relay. */
    @WithDefault("PT5S")
    @WithConverter(StrictDurationConverter.class)
    Duration flushInterval();

    /**
     * How long to keep delivered outbox entries before the {@link
     * org.streamrune.runtime.OutboxRetentionSweeper} deletes them. Zero or negative disables
     * retention pruning. Use ISO-8601 duration syntax, e.g. {@code PT168H} (7 days).
     */
    @WithDefault("PT168H")
    @WithConverter(StrictDurationConverter.class)
    Duration retentionMaxAge();

    /**
     * How long to keep {@code SKIPPED} outbox entries — the audit of an operator's decision that an
     * entry will never be delivered — before the {@link
     * org.streamrune.runtime.OutboxRetentionSweeper} deletes them. Zero or negative disables the
     * SKIPPED sweep. {@code FAILED} entries are never pruned. Use ISO-8601 duration syntax, e.g.
     * {@code PT720H} (30 days).
     */
    @WithDefault("PT720H")
    @WithConverter(StrictDurationConverter.class)
    Duration skippedRetentionMaxAge();

    /**
     * Delivery attempts a per-entry rejection may accrue before the entry is marked terminal {@code
     * FAILED}. Broker-wide transport failures are non-counting and never terminal-fail regardless
     * of this. Default 10.
     */
    @WithDefault("10")
    int retryMaxAttempts();

    /**
     * Initial retry backoff; grows by {@link #retryBackoffMultiplier} per attempt, capped at 60s.
     * Default 1s.
     */
    @WithDefault("PT1S")
    @WithConverter(StrictDurationConverter.class)
    Duration retryInitialDelay();

    /** Exponential backoff multiplier applied to {@link #retryInitialDelay} each attempt. */
    @WithDefault("2.0")
    double retryBackoffMultiplier();
  }

  /** Command-inbox section, {@code streamrune.inbox.*}. */
  interface InboxConfig {

    /**
     * How long to keep processed command-inbox rows before the {@link
     * org.streamrune.runtime.InboxRetentionSweeper} deletes them. Zero or negative disables
     * retention pruning. Must exceed the maximum at-least-once redelivery horizon so a pruned key
     * cannot re-admit a duplicate. Use ISO-8601 duration syntax, e.g. {@code PT168H} (7 days).
     */
    @WithDefault("PT168H")
    @WithConverter(StrictDurationConverter.class)
    Duration retentionMaxAge();
  }

  /** Dead-letter retry section, {@code streamrune.dead-letter.*}. */
  interface DeadLetterConfig {

    /**
     * Whether the automatic dead-letter retry runner is enabled (requires a DeadLetterQueue bean).
     * This switches only the automatic replays: the command bus keeps dead-lettering into the queue
     * bean, entries can still be retried on demand, and the retention sweeper keeps pruning (see
     * {@link #retentionMaxAge()}).
     */
    @WithDefault("true")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /** Maximum dead-letter retry attempts per command. */
    @WithDefault("5")
    int maxRetries();

    /** Interval between dead-letter retry polls. */
    @WithDefault("PT60S")
    @WithConverter(StrictDurationConverter.class)
    Duration retryInterval();

    /**
     * How long to keep command dead-letter-queue entries (which hold command payloads, encrypted
     * where {@code @Encrypted} fields apply) before the {@link
     * org.streamrune.runtime.DeadLetterRetentionSweeper} deletes them. Zero or negative disables
     * retention pruning. Independent of {@link #enabled()}. Must not exceed {@code
     * streamrune.inbox.retention-max-age} whenever a command inbox is configured: an entry that
     * outlives its key's inbox row would execute its command again on a retry (startup fails
     * otherwise). Use ISO-8601 duration syntax, e.g. {@code PT168H} (7 days).
     */
    @WithDefault("PT168H")
    @WithConverter(StrictDurationConverter.class)
    Duration retentionMaxAge();

    /**
     * Whether the automatic retry replays entries of commands that ran without an idempotency key:
     * {@code operator-only} (the default) leaves them in the queue for an operator to retry or
     * discard; {@code automatic} replays them like keyed entries — a second execution whenever the
     * caller already retried the command successfully. Read through {@link
     * org.streamrune.integration.DeadLetterUnkeyedReplaySetting}; any other value fails startup.
     */
    @WithDefault("operator-only")
    String unkeyedReplay();
  }

  /** Metrics section, {@code streamrune.metrics.*}. */
  interface MetricsConfig {

    /** Whether Micrometer metrics are enabled (requires a MeterRegistry bean). */
    @WithDefault("true")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /** Prefix for all StreamRune metric names. */
    @WithDefault("streamrune")
    String prefix();
  }

  /** Subscription section, {@code streamrune.subscription.*}. */
  interface SubscriptionConfig {

    /** Single-active-consumer section, {@code streamrune.subscription.single-active-consumer.*}. */
    SingleActiveConsumerConfig singleActiveConsumer();

    /** Subscription health section, {@code streamrune.subscription.health.*}. */
    HealthConfig health();

    /** Push delivery section, {@code streamrune.subscription.listen-notify.*}. */
    ListenNotifyConfig listenNotify();

    /** Push delivery section, {@code streamrune.subscription.listen-notify.*}. */
    interface ListenNotifyConfig {

      /**
       * Whether, on PostgreSQL, the produced {@code AppendSignal} listens for the event store's
       * {@code NOTIFY} on one connection and wakes the projection runners, the saga subscriptions,
       * the outbox relay and the SSE feed with it; {@code false} leaves them to their polling
       * interval. Text, read only through {@link
       * org.streamrune.integration.ListenNotifySetting#enabled}: {@code true} or {@code false}, and
       * any other spelling fails startup naming the property. Default true.
       */
      @WithDefault("true")
      String enabled();

      /**
       * The shortest time a woken loop leaves between the end of a read and the next read a {@code
       * NOTIFY} brings forward: every notification wakes every waiting loop, so this bounds the
       * reads the wake-ups cost, at the price of up to that much latency. A notification within the
       * interval is not lost: the loop reads at its end. Zero (or negative) leaves 10 ms. Default
       * 250ms.
       */
      @WithDefault("250ms")
      @WithConverter(StrictDurationConverter.class)
      Duration minInterval();
    }

    /** Subscription health section, {@code streamrune.subscription.health.*}. */
    interface HealthConfig {

      /**
       * The lag, in events between the head of the event stream and a subscription's checkpoint, at
       * or above which a running subscription is reported {@code DEGRADED} in the health data. Lag
       * never turns the readiness check {@code DOWN}: only a stopped or terminally halted
       * subscription does. At least 1. Default 1000.
       */
      @WithDefault("1000")
      long lagThreshold();
    }

    /** Single-active-consumer section, {@code streamrune.subscription.single-active-consumer.*}. */
    interface SingleActiveConsumerConfig {

      /**
       * Whether a {@code LeaseBasedLeadership} bean is produced (when a {@code DataSource} is
       * present) so at most one replica of each projection/subscription is the active consumer.
       * When {@code false} or no {@code DataSource} is present, runners receive {@code
       * SubscriptionLeadership.NOOP} (always leader — single-instance behavior). Text, read only
       * through {@link org.streamrune.integration.SingleActiveConsumerSetting#enabled} — by the
       * leadership producer and the saga forward fence's {@code auto} alike, with the spellings
       * Spring and Micronaut accept. An unknown spelling fails startup ({@link
       * StreamRuneConfigValidator}), naming the property. Unset, it follows {@code
       * streamrune.backend}: on for {@code postgres}, off for {@code sqlite} (single-instance),
       * where an explicit on fails startup.
       */
      java.util.Optional<String> enabled();

      /**
       * How long a granted lease stays live before another replica may take it over. It bounds when
       * a standby becomes the leader: at most {@code leaseTtl} after a leader stops renewing. A
       * leader that vanished inside a batch can hold the projection's checkpoint row longer. The
       * renew heartbeat runs at {@code leaseTtl/3}. Default 15s.
       */
      @WithDefault("PT15S")
      @WithConverter(StrictDurationConverter.class)
      Duration leaseTtl();
    }
  }

  /** Query cache section, {@code streamrune.query-cache.*}. */
  interface QueryCacheConfig {

    /**
     * Whether query caching is enabled. Read at build time: when {@code true} the {@code
     * CachingQueryBus} and {@code CacheInvalidator} beans are produced and the primary {@code
     * QueryBus} routes through the cache.
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();
  }

  /** Security section, {@code streamrune.security.*}. */
  interface SecurityConfig {

    /**
     * The explicit trusted-gateway mode ({@code RequestIdentityPolicy}). When {@code true}, the
     * request filter and the SSE endpoint take the authorization identity ({@code
     * RequestContext.userId}) from the {@code X-User-Id} header — even when Quarkus Security is
     * present. Enable it only when a gateway in front of the service authenticates every caller,
     * overwrites {@code X-User-Id} with the authenticated id and strips any client-supplied value,
     * and the service is reachable only through that gateway; otherwise any client can act as any
     * user. Defaults to {@code false}: the identity is the authenticated {@code SecurityIdentity}
     * when an {@code AuthenticatedUserResolver} is available (Quarkus Security present), and
     * without one every request is anonymous and the header is ignored. In that anonymous mode a
     * configured {@code CommandAuthorizationPolicy} or annotation authorization ({@code
     * UserRoleResolver}) refuses startup (Quarkus REST applications).
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean trustUserIdHeader();
  }

  /** HTTP section, {@code streamrune.web.*}. */
  interface WebConfig {

    /**
     * The answer to an unhandled denial, {@code streamrune.web.authorization-exception-mapping.*}.
     */
    AuthorizationExceptionMappingConfig authorizationExceptionMapping();

    /**
     * The answer to an unhandled denial, {@code streamrune.web.authorization-exception-mapping.*}.
     */
    interface AuthorizationExceptionMappingConfig {

      /**
       * Whether an {@code AuthorizationException} that no exception mapper of the application
       * matches is answered with {@code 403} and the text {@code Forbidden} (Quarkus REST
       * applications). {@code false} leaves it to Quarkus, which answers {@code 500}. Read when a
       * request ends with a denial. Text, parsed by {@link
       * org.streamrune.integration.AuthorizationExceptionMapping#enabled}: {@code true} or {@code
       * false}, and any other spelling fails startup naming the property.
       */
      @WithDefault("true")
      String enabled();
    }
  }

  /** JVM section, {@code streamrune.jvm.*}. */
  interface JvmConfig {

    /**
     * {@code true} starts the application on a JVM the startup check refuses — one that runs the
     * Graal JIT, which is not reliable with StreamRune on JDK 25 (run GraalVM with {@code
     * -XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler} instead), or a GraalVM runtime whose
     * options the check cannot read — with one {@code ERROR} line, at the application's own risk.
     * Defaults to {@code false}: such a JVM refuses to start ({@code GraalJitGuard}).
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean allowGraalJit();
  }

  /** Server-Sent Events section, {@code streamrune.sse.*}. */
  interface SseConfig {

    /**
     * Whether the {@code GET /api/sse/{aggregateType}/{aggregateId}} Server-Sent Events endpoint is
     * exposed. Disabled by default: it streams an aggregate's decrypted domain events by the stream
     * named in the path, so it must be enabled deliberately and guarded by an {@link
     * org.streamrune.integration.SseAuthorizer} bean (the framework installs a fail-closed deny-all
     * authorizer if none is provided). Read at build time ({@code @IfBuildProperty}) to decide
     * whether the SSE resource and the feed that publishes the stored events to it are registered,
     * and again at runtime: an endpoint switched off at runtime answers {@code 404} and its feed
     * does not start.
     */
    @WithDefault("false")
    @WithConverter(StrictBooleanConverter.class)
    boolean enabled();

    /**
     * How long an SSE stream may stay open before the server completes it. Finite by default so a
     * silently-dead client (half-open TCP — a mobile/NAT drop with no FIN/RST) on an idle stream is
     * reaped: the stream completes, the {@code SseEventPublisher} subscription, its delivery
     * worker, and the socket FD are released, and the client auto-reconnects. An unbounded stream
     * would let dead subscriptions accumulate across reconnect churn until FD exhaustion. Zero or
     * negative disables the timeout, leaving the keepalive as the sole reaper — disabling both
     * knobs re-opens the dead-client leak. Matches {@code streamrune.sse.timeout} on Spring and
     * Micronaut: the same key, the same default, and the same meaning of a non-positive value on
     * the three.
     */
    @WithDefault("PT5M")
    @WithConverter(StrictDurationConverter.class)
    Duration timeout();

    /**
     * How often a keepalive comment frame is written to every SSE subscriber. Detection requires a
     * write: an idle stream writes nothing on its own, so a half-open peer is invisible. The
     * comment frame ({@code : keepalive}) is ignored by SSE clients but forces a socket write,
     * which fails for a dead peer and evicts the subscription well before the {@link #timeout()}
     * backstop. Zero or negative disables the keepalive. Matches {@code
     * streamrune.sse.keep-alive-interval} on Spring and Micronaut.
     */
    @WithDefault("PT30S")
    @WithConverter(StrictDurationConverter.class)
    Duration keepAliveInterval();

    /**
     * How often the endpoint's feed reads the global stream for new events: the usual delay between
     * a commit and its frame. The feed starts at the head of the global stream when the application
     * starts and delivers live, best-effort and at-most-once (see {@code
     * org.streamrune.runtime.SseEventFeed}). At least one millisecond; a smaller value fails the
     * start-up. Matches {@code streamrune.sse.polling-interval} on Spring and Micronaut.
     */
    @WithDefault("PT1S")
    @WithConverter(StrictDurationConverter.class)
    Duration pollingInterval();
  }

  /** Event-metadata section, {@code streamrune.metadata.*}. */
  interface MetadataConfig {

    /**
     * The OpenTelemetry baggage keys (the framework allows none by default) permitted to flow from
     * client-supplied, unauthenticated {@code baggage:} header entries into {@code
     * RequestContext}/{@code EventMetadata} baggage, and from there into the immutable, plaintext
     * {@code event_stream.metadata} column. Every other baggage key is dropped at the request
     * filter. Listing {@code role} has no effect: that key is the {@code X-User-Role} header in the
     * trusted-gateway mode, and nothing else. Comma-separated, e.g. {@code
     * streamrune.metadata.baggage-allowlist=tenant,region}. {@code Optional} (no
     * {@code @WithDefault}) rather than defaulting to an empty string: SmallRye's collection
     * converter treats an empty-string default for a {@code List} property as invalid, not as an
     * empty list.
     */
    Optional<List<String>> baggageAllowlist();
  }
}
