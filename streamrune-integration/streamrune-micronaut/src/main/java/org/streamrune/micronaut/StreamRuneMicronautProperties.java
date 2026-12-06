package org.streamrune.micronaut;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.core.bind.annotation.Bindable;
import java.time.Duration;
import java.util.List;

/**
 * Configuration properties for StreamRune in Micronaut applications.
 *
 * <p>Maps to {@code streamrune.} configuration prefix. This record is the single source of truth
 * for StreamRune configuration — Micronaut binds it directly from configuration via the canonical
 * constructor, with {@link Bindable#defaultValue() defaults} applied for any key that is not set.
 *
 * <p>Do not register a second bean of this type (e.g., from a {@code @Factory}); that would cause a
 * {@code NonUniqueBeanException} for every property-dependent bean.
 */
@ConfigurationProperties("streamrune")
public record StreamRuneMicronautProperties(
    // Explicit name: Micronaut would hyphenate the single-letter hump to "snapshot-every-nevents",
    // while the documented key (and the Spring/Quarkus integrations) use "snapshot-every-n-events".
    @Bindable(defaultValue = "100")
        @io.micronaut.context.annotation.Property(name = "streamrune.snapshot-every-n-events")
        int snapshotEveryNEvents,
    @Bindable(defaultValue = "3") int retryMaxAttempts,
    @Bindable(defaultValue = "50ms") Duration retryInitialDelay,
    @Bindable(defaultValue = "2.0") double retryBackoffMultiplier,
    @Bindable(defaultValue = "5s") Duration pollingInterval,
    @Bindable(defaultValue = "1s") Duration pollingJitter,
    @Bindable(defaultValue = "5s") Duration lockTimeout,
    @Bindable(defaultValue = "1024") int stripeCount,
    // Admission-control budget for executeAsync — commands admitted and
    // not yet complete beyond this many are refused immediately with CommandBusOverloadedException;
    // the synchronous execute path is unaffected.
    @Bindable(defaultValue = "10000") int maxInFlightAsyncCommands,
    @Bindable(defaultValue = "5") int circuitBreakerFailureThreshold,
    @Bindable(defaultValue = "30s") Duration circuitBreakerCooldown,
    @Bindable(defaultValue = "false") boolean eventAuditEnabled,
    @Bindable(defaultValue = "false") boolean projectionDlqEnabled,
    // Explicit names below: the saga/outbox/dead-letter/metrics groups use the nested key scheme
    // (streamrune.saga.enabled, ...) shared with the Spring integration, so configuration is
    // portable across runtimes. Without @Property, Micronaut would derive the flattened
    // "streamrune.saga-enabled" form from the component name.
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.saga.enabled")
        boolean sagaEnabled,
    // saga.dead-letter-retention-max-age: matches Spring's
    // streamrune.saga.dead-letter-retention-max-age. Defaults to the inbox retention window (7d)
    // and must not exceed streamrune.inbox.retention-max-age — a mid-compensation dead-letter that
    // outlives its inbox dedup keys re-executes an already-succeeded compensation on replay (double
    // refund); the saga lifecycle fails fast on a violating config.
    @Bindable(defaultValue = "7d")
        @io.micronaut.context.annotation.Property(
            name = "streamrune.saga.dead-letter-retention-max-age")
        Duration sagaDeadLetterRetentionMaxAge,
    @Bindable(defaultValue = "false")
        @io.micronaut.context.annotation.Property(name = "streamrune.outbox.enabled")
        boolean outboxEnabled,
    @Bindable(defaultValue = "100")
        @io.micronaut.context.annotation.Property(name = "streamrune.outbox.batch-size")
        int outboxBatchSize,
    @Bindable(defaultValue = "5s")
        @io.micronaut.context.annotation.Property(name = "streamrune.outbox.flush-interval")
        Duration outboxFlushInterval,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.dead-letter.enabled")
        boolean deadLetterEnabled,
    @Bindable(defaultValue = "5")
        @io.micronaut.context.annotation.Property(name = "streamrune.dead-letter.max-retries")
        int deadLetterMaxRetries,
    @Bindable(defaultValue = "1m")
        @io.micronaut.context.annotation.Property(name = "streamrune.dead-letter.retry-interval")
        Duration deadLetterRetryInterval,
    // dead-letter.retention-max-age: matches Spring's streamrune.dead-letter.retention-max-age.
    // Must not exceed streamrune.inbox.retention-max-age when a command inbox is declared (the
    // config validator refuses the boot): a keyed entry that outlives its key's inbox row would
    // execute its command again on a retry.
    @Bindable(defaultValue = "7d")
        @io.micronaut.context.annotation.Property(name = "streamrune.dead-letter.retention-max-age")
        Duration deadLetterRetentionMaxAge,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.metrics.enabled")
        boolean metricsEnabled,
    @Bindable(defaultValue = "streamrune")
        @io.micronaut.context.annotation.Property(name = "streamrune.metrics.prefix")
        String metricsPrefix,
    @Bindable(defaultValue = "true") boolean validationEnabled,
    @Bindable(defaultValue = "true") boolean startupLog,
    // event-store.schema.auto-initialize: matches Spring's
    // streamrune.event-store.schema.auto-initialize
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(
            name = "streamrune.event-store.schema.auto-initialize")
        boolean autoInitializeSchema,
    // outbox.retention-max-age: matches Spring's streamrune.outbox.retention-max-age
    @Bindable(defaultValue = "7d")
        @io.micronaut.context.annotation.Property(name = "streamrune.outbox.retention-max-age")
        Duration outboxRetentionMaxAge,
    // inbox.retention-max-age: matches Spring's streamrune.inbox.retention-max-age
    @Bindable(defaultValue = "7d")
        @io.micronaut.context.annotation.Property(name = "streamrune.inbox.retention-max-age")
        Duration inboxRetentionMaxAge,
    // metadata.baggage-allowlist: matches Spring's streamrune.metadata.baggage-allowlist.
    // The OTel baggage keys permitted into RequestContext/EventMetadata baggage; the framework
    // allows none by default (`role` is the trusted-gateway X-User-Role header and nothing else,
    // so listing it has no effect) — see BaggageAllowlist. @Nullable
    // (rather than @Bindable(defaultValue = "")) so an unset property binds to null instead of a
    // single-element list containing ""; the compact constructor below normalizes null to
    // List.of().
    @io.micronaut.core.annotation.Nullable
        @io.micronaut.context.annotation.Property(name = "streamrune.metadata.baggage-allowlist")
        List<String> metadataBaggageAllowlist,
    // outbox.skipped-retention-max-age: matches Spring's
    // streamrune.outbox.skipped-retention-max-age. How long to keep SKIPPED outbox entries (the
    // audit of an operator's skip) before the OutboxRetentionSweeper prunes them; zero or negative
    // disables the SKIPPED sweep. FAILED entries are never pruned. Same position and
    // default as the FAILED window it replaces, so the positional withDefaults() stays aligned.
    @Bindable(defaultValue = "30d")
        @io.micronaut.context.annotation.Property(
            name = "streamrune.outbox.skipped-retention-max-age")
        Duration outboxSkippedRetentionMaxAge,
    // subscription.single-active-consumer.enabled: matches Spring's
    // streamrune.subscription.single-active-consumer.enabled. Whether a
    // LeaseBasedLeadership bean is produced (when a DataSource is present) so at most one
    // replica of each projection/subscription is the active consumer. When false or no DataSource
    // is present, runners receive SubscriptionLeadership.NOOP (always leader). Bound as text and
    // read only through SingleActiveConsumerSetting.enabled — by the leadership bean's condition
    // and the saga forward fence's auto alike — so a spelling cannot mean one thing to one and the
    // opposite to the other; an unknown spelling fails binding, naming the property.
    // Unset (null), it follows streamrune.backend: on for postgres, off for sqlite, where an
    // explicit on fails the start (SQLite is single-instance).
    @jakarta.annotation.Nullable
        @io.micronaut.context.annotation.Property(
            name = "streamrune.subscription.single-active-consumer.enabled")
        String subscriptionSingleActiveConsumerEnabled,
    // Outbox retry knobs — appended at the end so the positional withDefaults() stays
    // aligned. Delivery attempts a per-entry rejection may accrue before terminal FAILED; transport
    // failures are non-counting regardless (see OutboxPoller.recordFailure).
    @Bindable(defaultValue = "10")
        @io.micronaut.context.annotation.Property(name = "streamrune.outbox.retry-max-attempts")
        int outboxRetryMaxAttempts,
    // Initial retry backoff; grows by the multiplier per attempt, capped at 60s.
    @Bindable(defaultValue = "1s")
        @io.micronaut.context.annotation.Property(name = "streamrune.outbox.retry-initial-delay")
        Duration outboxRetryInitialDelay,
    @Bindable(defaultValue = "2.0")
        @io.micronaut.context.annotation.Property(
            name = "streamrune.outbox.retry-backoff-multiplier")
        double outboxRetryBackoffMultiplier,
    // subscription.single-active-consumer.lease-ttl: matches Spring/Quarkus. How long a granted
    // lease stays live before another replica may take it over — the failover bound; the
    // LeaseBasedLeadership renew heartbeat runs at leaseTtl/3. Not @Nullable: Micronaut binds a
    // @Nullable component to null when the key is absent and ignores its default, so these
    // durations carry their defaults only as plain components. The factory still defends against
    // an explicit null (defaults to PT15S). Appended at the end so the positional withDefaults()
    // stays aligned.
    @Bindable(defaultValue = "15s")
        @io.micronaut.context.annotation.Property(
            name = "streamrune.subscription.single-active-consumer.lease-ttl")
        Duration subscriptionLeaseTtl,
    // sse.timeout / sse.keep-alive-interval: the dead-client reaping knobs, with
    // the same keys and defaults as Spring and Quarkus. Detecting a half-open peer requires a
    // WRITE, so an idle stream needs the periodic keepalive comment frame; the finite timeout is
    // the backstop that completes the stream (SSE clients auto-reconnect). Zero or negative
    // disables either one — the same contract on all three frameworks.
    // Disabling both knobs re-opens the dead-client FD leak, which is why neither is @Nullable (see
    // subscriptionLeaseTtl). Appended at the end so the positional withDefaults() stays aligned.
    @Bindable(defaultValue = "5m")
        @io.micronaut.context.annotation.Property(name = "streamrune.sse.timeout")
        Duration sseTimeout,
    @Bindable(defaultValue = "30s")
        @io.micronaut.context.annotation.Property(name = "streamrune.sse.keep-alive-interval")
        Duration sseKeepAliveInterval,
    // event-store.statement-timeout: matches Spring/Quarkus. The bound on every statement the
    // event store runs, applied per transaction or per statement and never on the pooled
    // connection's session; 0s sets no bound of the store's own. A negative value or a positive one
    // below 1ms fails the boot. Bound with its "30s" default (not @Nullable, see
    // subscriptionLeaseTtl); the factory method keeps the factory's default for an explicit null.
    // Appended at the end so the positional withDefaults() stays aligned.
    @Bindable(defaultValue = "30s")
        @io.micronaut.context.annotation.Property(name = "streamrune.event-store.statement-timeout")
        Duration eventStoreStatementTimeout,
    // sse.polling-interval: matches Spring/Quarkus. How often the SSE endpoint's feed reads the
    // global stream for new events — the usual delay between a commit and its frame. Bound with
    // its "1s" default (not @Nullable, see subscriptionLeaseTtl); the feed's factory method keeps
    // the default for an explicit null, and a value below one millisecond fails the boot. Appended
    // at the end so the positional withDefaults() stays aligned.
    @Bindable(defaultValue = "1s")
        @io.micronaut.context.annotation.Property(name = "streamrune.sse.polling-interval")
        Duration ssePollingInterval,
    // saga.forward-fence: matches Spring/Quarkus. The forward fence of the SagaRunner beans whose
    // builder named none: auto follows subscription.single-active-consumer.enabled, on fences, off
    // does not. Bound as text so that an unquoted YAML on/off (read as a boolean) means the same as
    // the quoted word. Appended at the end so the positional withDefaults() stays aligned.
    @Bindable(defaultValue = "auto")
        @io.micronaut.context.annotation.Property(name = "streamrune.saga.forward-fence")
        String sagaForwardFence,
    // gdpr.snapshot-purge: matches Spring/Quarkus. Whether the framework's ForgetSubjectService
    // must run a SnapshotPurger bean: required (default) — declare one, for PostgresEventStore a
    // PostgresSnapshotStorePurger, or startup fails; none — the application has never stored a
    // snapshot. Read through SnapshotPurgeSetting; an unknown value fails binding, naming the
    // property. Appended at the end so the positional withDefaults() stays aligned.
    @Bindable(defaultValue = "required")
        @io.micronaut.context.annotation.Property(name = "streamrune.gdpr.snapshot-purge")
        String gdprSnapshotPurge,
    // dead-letter.unkeyed-replay: matches Spring/Quarkus. Whether the automatic dead-letter retry
    // replays entries of commands that ran without an idempotency key: operator-only (default)
    // leaves them to an operator, automatic replays them — a second execution whenever the caller
    // already retried successfully. Read through DeadLetterUnkeyedReplaySetting; an unknown value
    // fails binding, naming the property. Appended at the end so the positional withDefaults()
    // stays aligned.
    @Bindable(defaultValue = "operator-only")
        @io.micronaut.context.annotation.Property(name = "streamrune.dead-letter.unkeyed-replay")
        String deadLetterUnkeyedReplay,
    // tracing.*: matches Spring/Quarkus. The master switch and the switch of each area of the
    // spans StreamRune starts; they take effect when the application has OpenTelemetry (an
    // OpenTelemetry bean, or a registered global OpenTelemetry such as the Java agent's). Read
    // through StreamRuneMicronautModule.tracingSettings. Appended at the end so the positional
    // withDefaults() stays aligned.
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.enabled")
        boolean tracingEnabled,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.command.enabled")
        boolean tracingCommandEnabled,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.subscription.enabled")
        boolean tracingSubscriptionEnabled,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.projection.enabled")
        boolean tracingProjectionEnabled,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.event-store.enabled")
        boolean tracingEventStoreEnabled,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.lock.enabled")
        boolean tracingLockEnabled,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.outbox.enabled")
        boolean tracingOutboxEnabled,
    @Bindable(defaultValue = "true")
        @io.micronaut.context.annotation.Property(name = "streamrune.tracing.saga.enabled")
        boolean tracingSagaEnabled,
    // read-model.schema.auto-initialize: matches Spring/Quarkus. Whether the default read-model
    // store (the PostgresReadModelStore named postgres) applies the read-model migration series at
    // startup. @Nullable with no default: unset binds null and follows
    // event-store.schema.auto-initialize (see readModelAutoInitialize()). Appended at the end so
    // the positional withDefaults() stays aligned.
    @io.micronaut.core.annotation.Nullable
        @io.micronaut.context.annotation.Property(
            name = "streamrune.read-model.schema.auto-initialize")
        Boolean readModelAutoInitializeSchema,
    // saga.parallelism: matches Spring/Quarkus. How many saga steps a SagaRunner runs at once, for
    // the runners whose builder named none. Bound as text so that the integration's own reading
    // names the property and the value when it is not a whole number from 1 to 64.
    // streamrune.saga.subscriptions.<name>.parallelism is read by name, see
    // SagaParallelismProperties. Appended at the end so the positional withDefaults() stays
    // aligned.
    @Bindable(defaultValue = "4")
        @io.micronaut.context.annotation.Property(name = "streamrune.saga.parallelism")
        String sagaParallelism,
    // backend: matches Spring/Quarkus. The storage backend every store is built on, read through
    // BackendSelection.parse: postgres (default) or sqlite (needs streamrune-sqlite on the
    // classpath); any other value fails the start. Appended at the end so the positional
    // withDefaults() stays aligned.
    @Bindable(defaultValue = "postgres")
        @io.micronaut.context.annotation.Property(name = "streamrune.backend")
        String backend,
    // event-store.max-concurrent-appends: matches Spring/Quarkus. How many appends may be in
    // flight at once on one event store of this instance; minimum 1, so a value below 1 fails the
    // start naming the property (PostgreSQL's rule, reported through the backend). Bound with its
    // "4" default (not @Nullable, see subscriptionLeaseTtl). The connection pool should have
    // at least this value plus one connections; SQLite ignores it. Appended at the end so the
    // positional withDefaults() stays aligned.
    @Bindable(defaultValue = "4")
        @io.micronaut.context.annotation.Property(
            name = "streamrune.event-store.max-concurrent-appends")
        int eventStoreMaxConcurrentAppends,
    // event-store.append-mode: matches Spring/Quarkus. single-flight (default) or group-commit, in
    // any case; read through BackendStartup.appendMode when the event store factory is built, so
    // any other value fails the start naming the property. Group commit is PostgreSQL only.
    // Appended at the end so the positional withDefaults() stays aligned.
    @Bindable(defaultValue = "single-flight")
        @io.micronaut.context.annotation.Property(name = "streamrune.event-store.append-mode")
        String eventStoreAppendMode) {

  public StreamRuneMicronautProperties {
    org.streamrune.integration.SingleActiveConsumerSetting.requireBoolean(
        subscriptionSingleActiveConsumerEnabled);
    org.streamrune.integration.SnapshotPurgeSetting.parse(gdprSnapshotPurge);
    org.streamrune.integration.DeadLetterUnkeyedReplaySetting.parse(deadLetterUnkeyedReplay);
    metadataBaggageAllowlist =
        metadataBaggageAllowlist == null ? List.of() : List.copyOf(metadataBaggageAllowlist);
  }

  /**
   * Creates properties with all defaults — convenience for tests and manual wiring. A static
   * factory rather than a no-arg constructor: Micronaut must only see the canonical constructor,
   * otherwise configuration binding silently falls back to defaults.
   *
   * @return properties with all defaults
   */
  public static StreamRuneMicronautProperties withDefaults() {
    return new StreamRuneMicronautProperties(
        100,
        3,
        Duration.ofMillis(50),
        2.0,
        Duration.ofSeconds(5),
        Duration.ofSeconds(1),
        Duration.ofSeconds(5),
        1024,
        10_000,
        5,
        Duration.ofSeconds(30),
        false,
        false,
        true,
        // sagaDeadLetterRetentionMaxAge: defaults to the inbox window (7d), must not exceed it.
        Duration.ofDays(7),
        false,
        100,
        Duration.ofSeconds(5),
        true,
        5,
        Duration.ofMinutes(1),
        // dead-letter.retention-max-age: the inbox window, which it must not exceed
        Duration.ofDays(7),
        true,
        "streamrune",
        true,
        true,
        true,
        Duration.ofDays(7),
        Duration.ofDays(7),
        List.of(),
        // outbox.skipped-retention-max-age (the SKIPPED audit window; FAILED is never pruned)
        Duration.ofDays(30),
        "true",
        // Outbox retry knobs: maxAttempts, initialDelay, backoffMultiplier.
        10,
        Duration.ofSeconds(1),
        2.0,
        // subscription.single-active-consumer.lease-ttl
        Duration.ofSeconds(15),
        // sse.timeout / sse.keep-alive-interval
        Duration.ofMinutes(5),
        Duration.ofSeconds(30),
        // event-store.statement-timeout
        Duration.ofSeconds(30),
        // sse.polling-interval
        Duration.ofSeconds(1),
        // saga.forward-fence
        "auto",
        // gdpr.snapshot-purge
        "required",
        // dead-letter.unkeyed-replay
        "operator-only",
        // tracing.enabled and tracing.<area>.enabled: command, subscription, projection,
        // event-store, lock, outbox, saga
        true,
        true,
        true,
        true,
        true,
        true,
        true,
        true,
        // read-model.schema.auto-initialize: unset, follows event-store.schema.auto-initialize
        null,
        // saga.parallelism
        "4",
        // backend
        "postgres",
        // event-store.max-concurrent-appends
        4,
        // event-store.append-mode
        "single-flight");
  }

  /**
   * Whether the default read-model store applies the read-model migration series ({@code
   * db/readmodel-migration}) at startup: {@code streamrune.read-model.schema.auto-initialize} when
   * set, otherwise {@code streamrune.event-store.schema.auto-initialize}. The read-model schema is
   * validated either way.
   *
   * @return whether the default read-model store migrates its schema
   */
  public boolean readModelAutoInitialize() {
    return readModelAutoInitializeSchema != null
        ? readModelAutoInitializeSchema
        : autoInitializeSchema;
  }
}
