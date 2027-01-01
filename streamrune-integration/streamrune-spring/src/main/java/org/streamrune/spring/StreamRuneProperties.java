package org.streamrune.spring;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration properties for StreamRune framework under the {@code streamrune} prefix.
 *
 * <p>Bound via constructor binding: each record has exactly one (canonical) constructor and
 * declares its defaults with {@link DefaultValue}. Do not add extra constructors — Spring Boot
 * cannot deduce a bind constructor for a record with multiple constructors and would silently fall
 * back to JavaBean binding, which ignores every configured value.
 *
 * @param snapshotEveryNEvents number of events between automatic snapshots
 * @param retryMaxAttempts maximum number of attempts of a command on a concurrency conflict, the
 *     first one included. 1 means no retry
 * @param retryInitialDelay delay before the first retry
 * @param retryBackoffMultiplier multiplier applied to delay between successive retries
 * @param pollingInterval catch-up polling interval of the auto-configured projection subscriptions
 * @param pollingJitter random jitter added to the polling interval
 * @param lockTimeout lock acquisition timeout
 * @param stripeCount number of stripes for striped locker
 * @param maxInFlightAsyncCommands admission-control budget for {@code executeAsync} — commands
 *     admitted and not yet complete beyond this many are refused immediately with {@code
 *     CommandBusOverloadedException}; the synchronous {@code execute} path is unaffected
 * @param circuitBreakerFailureThreshold number of consecutive failures before circuit opens
 * @param circuitBreakerCooldown how long to wait in OPEN state before probing
 * @param eventAuditEnabled whether event audit trail is enabled
 * @param projectionDlqEnabled whether projection dead letter queue is enabled
 * @param queryCache query-result cache configuration
 * @param saga saga configuration
 * @param outbox outbox configuration
 * @param inbox command-inbox configuration
 * @param deadLetter dead letter retry configuration
 * @param subscription subscription configuration (single-active-consumer leadership, health)
 * @param metrics metrics configuration
 * @param validationEnabled whether command validation interceptor is enabled
 * @param startupLog whether to log StreamRune banner at startup
 * @param eventStore event-store configuration
 * @param readModel configuration of the default read-model store
 * @param metadata event-metadata configuration (baggage allowlisting)
 * @param security security configuration (authorization-identity source)
 * @param sse Server-Sent Events endpoint configuration
 * @param gdpr GDPR configuration of the auto-configured {@code ForgetSubjectService}
 * @param jvm JVM configuration (the startup check of the JIT)
 * @param tracing tracing configuration: the master switch and the switch of each area
 * @param backend the storage backend, {@code streamrune.backend}: {@code postgres} (the default) or
 *     {@code sqlite}, read through {@link org.streamrune.integration.BackendSelection#parse}; any
 *     other value fails the start
 */
@ConfigurationProperties(prefix = "streamrune")
public record StreamRuneProperties(
    @DefaultValue("100") int snapshotEveryNEvents,
    @DefaultValue("3") int retryMaxAttempts,
    @DefaultValue("50ms") Duration retryInitialDelay,
    @DefaultValue("2.0") double retryBackoffMultiplier,
    @DefaultValue("5s") Duration pollingInterval,
    @DefaultValue("1s") Duration pollingJitter,
    @DefaultValue("5s") Duration lockTimeout,
    @DefaultValue("1024") int stripeCount,
    @DefaultValue("10000") int maxInFlightAsyncCommands,
    @DefaultValue("5") int circuitBreakerFailureThreshold,
    @DefaultValue("30s") Duration circuitBreakerCooldown,
    @DefaultValue("false") boolean eventAuditEnabled,
    @DefaultValue("false") boolean projectionDlqEnabled,
    @DefaultValue QueryCache queryCache,
    @DefaultValue Saga saga,
    @DefaultValue Outbox outbox,
    @DefaultValue Inbox inbox,
    @DefaultValue DeadLetter deadLetter,
    @DefaultValue Subscription subscription,
    @DefaultValue Metrics metrics,
    @DefaultValue("true") boolean validationEnabled,
    @DefaultValue("true") boolean startupLog,
    @DefaultValue EventStore eventStore,
    @DefaultValue ReadModel readModel,
    @DefaultValue Metadata metadata,
    @DefaultValue Security security,
    @DefaultValue Sse sse,
    @DefaultValue Gdpr gdpr,
    @DefaultValue Jvm jvm,
    @DefaultValue Tracing tracing,
    @DefaultValue("postgres") String backend) {

  /**
   * Settings of the query-result cache.
   *
   * @param enabled whether {@link org.streamrune.runtime.CachingQueryBus} is auto-configured
   */
  public record QueryCache(@DefaultValue("false") boolean enabled) {}

  /**
   * Settings of the saga runtime.
   *
   * @param enabled whether saga auto-configuration is enabled
   * @param deadLetterRetentionMaxAge how long to keep quarantined saga dead-letter entries before
   *     the retention sweeper prunes them; zero or negative disables pruning. Defaults to the inbox
   *     retention window (7d) and MUST NOT exceed {@code streamrune.inbox.retention-max-age}: a
   *     dead-letter that faulted mid-compensation is replayable throughout this window, and its
   *     replay re-derives the original command-inbox dedup keys, so if it outlives those keys a
   *     replay re-executes an already-succeeded compensation (double refund). The saga auto-config
   *     fails fast on a config that violates this (see {@code SagaRetentionValidator})
   * @param compensationRetryEnabled whether the auto-wired compensation-retry sweeper (one per
   *     {@code SagaRunner} bean) re-drives stuck {@code COMPENSATING} sagas (default on) — the
   *     durable recovery path for a saga with no timeout runner. {@code false} keeps the sweeper
   *     running in sampling-only mode so {@code streamrune.saga.compensating} / {@code
   *     faulted_rows} stay live
   * @param compensationRetryInterval how often the sweeper re-drives, and the age below which a
   *     just-claimed compensation episode is not yet re-driven (so it does not race the event path)
   * @param compensationRetryGiveUpAfter how long a saga may stay {@code COMPENSATING} before the
   *     sweeper terminalizes it {@code FAULTED} (poison bound)
   * @param forwardFence the forward fence of the {@code SagaRunner} beans whose builder named none:
   *     {@code auto} (default) follows {@code streamrune.subscription.single-active-consumer
   *     .enabled}, {@code on} fences, {@code off} does not. Bound as text so that an unquoted YAML
   *     {@code on}/{@code off} (read as a boolean) means the same as the quoted word
   * @param parallelism how many saga steps a runner runs at once, from 1 to 64, for the {@code
   *     SagaRunner} beans whose builder named none (default 4). {@code
   *     streamrune.saga.subscriptions.<name>.parallelism} sets it for one subscription and wins
   *     over the builder. Bound as text so that an unreadable value is refused with the property's
   *     name
   * @param otherServiceTypes the saga types another service (or another release during a rollout)
   *     drives over the same database: the startup check that refuses sagas and saga dead letters
   *     of a saga type no {@code SagaRunner} bean drives leaves them alone. None by default
   */
  public record Saga(
      @DefaultValue("true") boolean enabled,
      @DefaultValue("7d") Duration deadLetterRetentionMaxAge,
      @DefaultValue("true") boolean compensationRetryEnabled,
      @DefaultValue("60s") Duration compensationRetryInterval,
      @DefaultValue("1h") Duration compensationRetryGiveUpAfter,
      @DefaultValue("auto") String forwardFence,
      @DefaultValue("4") String parallelism,
      @DefaultValue List<String> otherServiceTypes) {

    /** Copies the saga types, or uses none when the list is null. */
    public Saga {
      otherServiceTypes = otherServiceTypes == null ? List.of() : List.copyOf(otherServiceTypes);
    }
  }

  /**
   * Settings of the transactional outbox relay.
   *
   * @param enabled whether outbox polling is enabled (opt-in)
   * @param batchSize entries the relay claims per batch; one poll claims batch after batch while a
   *     backlog drains
   * @param flushInterval interval between two polls of the relay
   * @param retentionMaxAge how long to keep delivered outbox entries before the retention sweeper
   *     prunes them; zero or negative disables pruning
   * @param skippedRetentionMaxAge how long to keep SKIPPED outbox entries — the audit of an
   *     operator's decision that an entry will never be delivered — before the retention sweeper
   *     prunes them; zero or negative disables the SKIPPED sweep. FAILED entries are never pruned
   *     (an operator resolves them with OutboxFailedReplayer.replay or .skip). Keep this at least
   *     as long as your audit requires; default 30d.
   * @param retryMaxAttempts delivery attempts a per-entry rejection may accrue before the entry is
   *     marked terminal {@code FAILED}. Broker-wide transport failures are non-counting and never
   *     terminal-fail regardless of this. Default 10.
   * @param retryInitialDelay initial retry backoff; grows by {@link #retryBackoffMultiplier} per
   *     attempt, capped at 60s. Default 1s.
   * @param retryBackoffMultiplier exponential backoff multiplier applied to {@link
   *     #retryInitialDelay} each attempt. Default 2.0.
   */
  public record Outbox(
      @DefaultValue("false") boolean enabled,
      @DefaultValue("100") int batchSize,
      @DefaultValue("5s") Duration flushInterval,
      @DefaultValue("7d") Duration retentionMaxAge,
      @DefaultValue("30d") Duration skippedRetentionMaxAge,
      @DefaultValue("10") int retryMaxAttempts,
      @DefaultValue("1s") Duration retryInitialDelay,
      @DefaultValue("2.0") double retryBackoffMultiplier) {}

  /**
   * Settings of the event subscriptions.
   *
   * @param singleActiveConsumer single-active-consumer (subscription leadership) configuration
   * @param health subscription health configuration
   */
  public record Subscription(
      @DefaultValue SingleActiveConsumer singleActiveConsumer, @DefaultValue Health health) {

    /**
     * Health reporting of the subscriptions.
     *
     * @param lagThreshold the lag, in events between the head of the event stream and a
     *     subscription's checkpoint, at or above which a running subscription is reported {@code
     *     DEGRADED} in the health details. Lag never turns the health check {@code DOWN}: only a
     *     stopped or terminally halted subscription does. At least 1. Default 1000.
     */
    public record Health(@DefaultValue("1000") long lagThreshold) {}

    /**
     * Leadership of the subscriptions, with at most one active consumer per name.
     *
     * @param enabled whether a {@code LeaseBasedLeadership} bean is auto-configured (when a {@code
     *     DataSource} is present) so at most one replica of each projection/subscription is the
     *     active consumer. When {@code false} or no {@code DataSource} is present, runners receive
     *     {@code SubscriptionLeadership.NOOP} (always leader — single-instance behavior). Bound as
     *     text and read only through {@link
     *     org.streamrune.integration.SingleActiveConsumerSetting#enabled}, by the bean's condition
     *     and by the saga forward fence's {@code auto} alike; an unknown spelling fails binding,
     *     and so startup, with a message naming the property. {@code null} when unset: the default
     *     follows {@code streamrune.backend}, {@code true} on {@code postgres} and {@code false} on
     *     {@code sqlite} (single-instance), where an explicit {@code true} fails startup
     * @param leaseTtl how long a granted lease stays live before another replica may take it over.
     *     It bounds when a standby becomes the leader: when a leader stops renewing (crash, pause,
     *     graceful close) a standby wins the name at most {@code leaseTtl} later. A leader that
     *     vanished inside a batch can hold the projection's checkpoint row longer. The renew
     *     heartbeat runs at {@code leaseTtl/3}. Default 15s.
     */
    public record SingleActiveConsumer(String enabled, @DefaultValue("15s") Duration leaseTtl) {

      /** Refuses an unknown spelling of the enabled setting. */
      public SingleActiveConsumer {
        org.streamrune.integration.SingleActiveConsumerSetting.requireBoolean(enabled);
      }
    }
  }

  /**
   * Settings of the command inbox.
   *
   * @param retentionMaxAge how long to keep processed command-inbox rows before the retention
   *     sweeper prunes them; zero or negative disables pruning. Must exceed the maximum
   *     at-least-once redelivery horizon so a pruned key cannot re-admit a duplicate.
   */
  public record Inbox(@DefaultValue("7d") Duration retentionMaxAge) {}

  /**
   * Settings of the command dead letters, their automatic retry and their retention.
   *
   * @param enabled whether the automatic dead letter retry runner is enabled. This switches only
   *     the automatic replays: the command bus keeps dead-lettering into any {@code
   *     DeadLetterQueue} bean, entries can still be retried on demand, and the retention sweeper
   *     keeps pruning
   * @param maxRetries max retry attempts before permanent failure
   * @param retryInterval interval between retry attempts
   * @param retentionMaxAge how long to keep command dead-letter-queue entries (which hold command
   *     payloads, encrypted where {@code @Encrypted} fields apply) before the retention sweeper
   *     prunes them; zero or negative disables pruning. Independent of {@code enabled}. Must not
   *     exceed {@code streamrune.inbox.retention-max-age} whenever a command inbox is configured:
   *     an entry that outlives its key's inbox row would execute its command again on a retry
   *     (startup fails otherwise)
   * @param unkeyedReplay whether the automatic retry replays entries of commands that ran without
   *     an idempotency key: {@code operator-only} (the default) leaves them to an operator, {@code
   *     automatic} replays them — a second execution when the caller already retried successfully.
   *     Read through {@link org.streamrune.integration.DeadLetterUnkeyedReplaySetting}
   */
  public record DeadLetter(
      @DefaultValue("true") boolean enabled,
      @DefaultValue("5") int maxRetries,
      @DefaultValue("1m") Duration retryInterval,
      @DefaultValue("7d") Duration retentionMaxAge,
      @DefaultValue("operator-only") String unkeyedReplay) {

    /** Checks the unkeyed-replay setting. */
    public DeadLetter {
      org.streamrune.integration.DeadLetterUnkeyedReplaySetting.parse(unkeyedReplay);
    }

    /**
     * {@link #unkeyedReplay()} as the policy choice the retry runner is built with.
     *
     * @return the policy the retry runner is built with
     */
    public org.streamrune.core.DeadLetterRetryPolicy.UnkeyedReplay unkeyedReplayPolicy() {
      return org.streamrune.integration.DeadLetterUnkeyedReplaySetting.parse(unkeyedReplay);
    }
  }

  /**
   * Settings of the Micrometer metrics.
   *
   * @param enabled whether Micrometer metrics publishing is enabled
   * @param prefix metric name prefix
   */
  public record Metrics(
      @DefaultValue("true") boolean enabled, @DefaultValue("streamrune") String prefix) {}

  /**
   * Settings of the event store.
   *
   * @param schema event-store schema management configuration
   * @param statementTimeout the bound on every statement the event store runs (default {@code
   *     30s}); a statement past it is cancelled and the operation fails. {@code 0s} sets no bound
   *     of the store's own, so the session's {@code statement_timeout} applies. Applied per
   *     transaction or per statement, never on the pooled connection's session. A negative value or
   *     a positive one below {@code 1ms} fails the boot.
   * @param maxConcurrentAppends how many appends may be in flight at once on one event store of
   *     this instance (default {@code 4}, minimum {@code 1}); further appends wait for a free slot.
   *     The connection pool should have at least this value plus one connections. PostgreSQL only:
   *     SQLite ignores it, with one WARN at startup when the property is set. A value below 1 fails
   *     the boot.
   * @param appendMode how the event store sends its appends to the database: {@code single-flight}
   *     (default) or {@code group-commit}, in any case. Group commit is PostgreSQL only and fails
   *     the boot on SQLite; any other value fails the boot.
   */
  public record EventStore(
      @DefaultValue Schema schema,
      @DefaultValue("30s") Duration statementTimeout,
      @DefaultValue("4") int maxConcurrentAppends,
      @DefaultValue("single-flight") String appendMode) {}

  /**
   * Schema management of the event store.
   *
   * @param autoInitialize whether the event store auto-creates / migrates its schema on startup
   *     (Flyway)
   */
  public record Schema(@DefaultValue("true") boolean autoInitialize) {}

  /**
   * The default read-model store, named after the backend ({@code postgres} by default): the
   * backend's read-model store the integration registers on the application's {@code DataSource}.
   *
   * @param schema its schema management configuration
   */
  public record ReadModel(@DefaultValue ReadModelSchema schema) {

    /**
     * Whether the default read-model store applies the read-model migration series ({@code
     * db/readmodel-migration}) at startup: {@code streamrune.read-model.schema.auto-initialize}
     * when it is set, otherwise {@code streamrune.event-store.schema.auto-initialize}.
     *
     * @param eventStore the event-store configuration whose switch is the default
     * @return whether the read-model series is applied
     */
    public boolean autoInitialize(EventStore eventStore) {
      return schema.autoInitialize() != null
          ? schema.autoInitialize()
          : eventStore.schema().autoInitialize();
    }
  }

  /**
   * Schema management of the default read-model store.
   *
   * @param autoInitialize whether the default read-model store creates / migrates its schema on
   *     startup (Flyway); unset, it follows {@code streamrune.event-store.schema.auto-initialize}
   */
  public record ReadModelSchema(Boolean autoInitialize) {}

  /**
   * Settings of the event metadata.
   *
   * @param baggageAllowlist the OpenTelemetry baggage keys (the framework allows none by default)
   *     permitted to flow from client-supplied, unauthenticated {@code baggage:} header entries
   *     into {@code RequestContext}/{@code EventMetadata} baggage, and from there into the
   *     immutable, plaintext {@code event_stream.metadata} column. Every other baggage key is
   *     dropped at the request filter. Listing {@code role} has no effect: that key is the {@code
   *     X-User-Role} header in the trusted-gateway mode, and nothing else.
   */
  public record Metadata(@DefaultValue List<String> baggageAllowlist) {

    /** Copies the allowlist, or uses none when it is null. */
    public Metadata {
      baggageAllowlist = baggageAllowlist == null ? List.of() : List.copyOf(baggageAllowlist);
    }
  }

  /**
   * Security settings of the request identity.
   *
   * @param trustUserIdHeader the explicit trusted-gateway mode. When {@code true}, the request
   *     filter and the SSE endpoint take the authorization identity ({@code RequestContext.userId})
   *     from the {@code X-User-Id} header — even when Spring Security is present. Enable it only
   *     when a gateway in front of the service authenticates every caller, overwrites {@code
   *     X-User-Id} with the authenticated id and strips any client-supplied value, and the service
   *     is reachable only through that gateway; otherwise any client can act as any user. Defaults
   *     to {@code false}: the identity is the authenticated principal when an {@code
   *     AuthenticatedUserResolver} is available (Spring Security on the classpath), and without one
   *     every request is anonymous and the header is ignored. In that anonymous mode a configured
   *     {@code CommandAuthorizationPolicy} or annotation authorization ({@code UserRoleResolver})
   *     refuses startup.
   */
  public record Security(@DefaultValue("false") boolean trustUserIdHeader) {}

  /**
   * Settings of the JVM startup check.
   *
   * @param allowGraalJit {@code true} starts the application on a JVM the startup check refuses —
   *     one that runs the Graal JIT, which is not reliable with StreamRune on JDK 25 (run GraalVM
   *     with {@code -XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler} instead), or a GraalVM
   *     runtime whose options the check cannot read — with one {@code ERROR} line, at the
   *     application's own risk. Defaults to {@code false}: such a JVM refuses to start ({@code
   *     GraalJitGuard}).
   */
  public record Jvm(@DefaultValue("false") boolean allowGraalJit) {}

  /**
   * Settings of the Server-Sent Events endpoint.
   *
   * @param enabled whether the auto-registered {@code GET /api/sse/{aggregateType}/{aggregateId}}
   *     Server-Sent Events endpoint is exposed. Disabled by default: the endpoint streams an
   *     aggregate's decrypted domain events by the stream named in the path, so it must be enabled
   *     deliberately and guarded by an {@link org.streamrune.integration.SseAuthorizer} bean (the
   *     framework installs a fail-closed deny-all authorizer if none is provided). Enabling it also
   *     starts the feed that publishes the stored events to the endpoint.
   * @param timeout the SSE emitter timeout. Finite by default so a silently-dead client (half-open
   *     TCP, e.g. mobile/NAT drop with no FIN/RST) on an idle stream is reaped — {@code onTimeout}
   *     fires, the subscription/worker/socket are released, and the client reconnects. An unbounded
   *     timeout would let dead subscriptions accumulate until FD exhaustion. Zero or negative
   *     disables the timeout, leaving the keepalive as the sole reaper — the same contract as
   *     {@code streamrune.sse.timeout} on Quarkus and Micronaut. Disabling both knobs re-opens the
   *     dead-client FD leak.
   * @param keepAliveInterval how often a keepalive comment frame is written to every subscriber,
   *     turning a dead connection into a failed send that promptly evicts it — detection well
   *     before the {@code timeout} backstop. {@link Duration#ZERO} (or negative) disables the
   *     keepalive, leaving the timeout as the sole reaper.
   * @param pollingInterval how often the endpoint's feed reads the global stream for new events:
   *     the usual delay between a commit and its frame. The feed starts at the head of the global
   *     stream when the application starts and delivers live, best-effort and at-most-once (see
   *     {@link org.streamrune.runtime.SseEventFeed}). At least one millisecond; a smaller value
   *     fails the start-up.
   */
  public record Sse(
      @DefaultValue("false") boolean enabled,
      @DefaultValue("5m") Duration timeout,
      @DefaultValue("30s") Duration keepAliveInterval,
      @DefaultValue("1s") Duration pollingInterval) {}

  /**
   * Settings of the GDPR forget service.
   *
   * @param snapshotPurge whether the auto-configured {@code ForgetSubjectService} must run a {@code
   *     SnapshotPurger} bean: {@code required} (default) — declare one, for {@code
   *     PostgresEventStore} a {@code PostgresSnapshotStorePurger}, or the application does not
   *     start; {@code none} — the application has never stored a snapshot, and the service is built
   *     with {@code withoutSnapshotPurge()}. Read through {@link
   *     org.streamrune.integration.SnapshotPurgeSetting}; an unknown value fails binding, and so
   *     startup, with a message naming the property
   */
  public record Gdpr(@DefaultValue("required") String snapshotPurge) {

    /** Refuses an unknown snapshot purge setting. */
    public Gdpr {
      org.streamrune.integration.SnapshotPurgeSetting.parse(snapshotPurge);
    }
  }

  /**
   * The switches of the spans StreamRune starts. They take effect when the application has
   * OpenTelemetry (an {@code OpenTelemetry} bean, or a registered global OpenTelemetry such as the
   * Java agent's); without it nothing is traced and the switches do nothing.
   *
   * @param enabled the master switch: {@code false} starts no StreamRune span at all
   * @param command the {@code command/…} spans
   * @param subscription the {@code subscription/…/deliver} spans
   * @param projection the {@code projection/…/process} spans
   * @param eventStore the {@code eventstore/…} spans, snapshots included
   * @param lock the {@code lock/acquire} spans
   * @param outbox the {@code outbox/relay} and {@code outbox/publish} spans
   * @param saga the {@code saga/…} spans
   */
  public record Tracing(
      @DefaultValue("true") boolean enabled,
      @DefaultValue Area command,
      @DefaultValue Area subscription,
      @DefaultValue Area projection,
      @DefaultValue Area eventStore,
      @DefaultValue Area lock,
      @DefaultValue Area outbox,
      @DefaultValue Area saga) {

    /**
     * The switch of one tracing area.
     *
     * @param enabled whether the spans of the area are started
     */
    public record Area(@DefaultValue("true") boolean enabled) {}

    /**
     * These switches as the {@link org.streamrune.runtime.TracingSettings} the tracing takes.
     *
     * @return the tracing settings built from these switches
     */
    public org.streamrune.runtime.TracingSettings settings() {
      return org.streamrune.runtime.TracingSettings.builder()
          .enabled(enabled)
          .area(org.streamrune.core.tracing.TracingArea.COMMAND, command.enabled())
          .area(org.streamrune.core.tracing.TracingArea.SUBSCRIPTION, subscription.enabled())
          .area(org.streamrune.core.tracing.TracingArea.PROJECTION, projection.enabled())
          .area(org.streamrune.core.tracing.TracingArea.EVENT_STORE, eventStore.enabled())
          .area(org.streamrune.core.tracing.TracingArea.LOCK, lock.enabled())
          .area(org.streamrune.core.tracing.TracingArea.OUTBOX, outbox.enabled())
          .area(org.streamrune.core.tracing.TracingArea.SAGA, saga.enabled())
          .build();
    }
  }
}
