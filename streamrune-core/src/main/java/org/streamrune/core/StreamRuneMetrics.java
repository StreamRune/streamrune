package org.streamrune.core;

import java.time.Duration;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/**
 * Metrics collector for the StreamRune framework. Implementations record counters and timers for
 * commands, events, and projections. Metric and tag names are centralized in {@link
 * org.streamrune.core.metrics.MetricNames}.
 *
 * <p>Tagged overloads (e.g. {@link #recordCommandSucceeded(String)}) carry a bounded dimension such
 * as the command's name in the command bus's {@link CommandTypeRegistry}. Their defaults delegate
 * to the untagged variant, so an implementation that overrides only the untagged methods still
 * records every sample; implementations that want per-type breakdowns override the tagged variants.
 * Tag values must be bounded — never pass unbounded values such as aggregate ids.
 *
 * <p>The default no-op implementation does nothing. Use {@code
 * org.streamrune.integration.MicrometerStreamRuneMetrics} for Micrometer-based metrics.
 */
public interface StreamRuneMetrics {

  StreamRuneMetrics NOOP = new StreamRuneMetrics() {};

  /** Records a command dispatch. */
  default void recordCommandDispatched() {}

  /**
   * Records a command dispatch for the given command type.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordCommandDispatched(String commandType) {
    recordCommandDispatched();
  }

  /** Records a successful command execution. */
  default void recordCommandSucceeded() {}

  /**
   * Records a successful command execution for the given command type.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordCommandSucceeded(String commandType) {
    recordCommandSucceeded();
  }

  /** Records a failed command execution. */
  default void recordCommandFailed() {}

  /**
   * Records a failed command execution for the given command type.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordCommandFailed(String commandType) {
    recordCommandFailed();
  }

  /**
   * Records command execution duration.
   *
   * @param durationNanos duration in nanoseconds
   */
  default void recordCommandDuration(long durationNanos) {}

  /**
   * Records command execution duration for the given command type.
   *
   * @param commandType the command's name in the command bus's command type registry
   * @param durationNanos duration in nanoseconds
   */
  default void recordCommandDuration(String commandType, long durationNanos) {
    recordCommandDuration(durationNanos);
  }

  /**
   * Records a command retry attempt (optimistic-lock conflict or lock acquisition failure).
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordCommandRetried(String commandType) {}

  /**
   * Records a command short-circuited by an interceptor (e.g. authorization denial, open circuit
   * breaker). The command was not executed.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordCommandShortCircuited(String commandType) {}

  /**
   * Records an async command submission refused admission because the bus's in-flight async budget
   * was exhausted — see {@link org.streamrune.core.metrics.MetricNames#COMMANDS_ASYNC_REJECTED}.
   * Refused before anything was attempted; the synchronous {@code execute} path never calls this.
   */
  default void recordCommandAsyncRejected() {}

  /**
   * Registers a live {@code streamrune.commands.in_flight} gauge whose value is computed by {@code
   * inFlightSupplier} on every metrics scrape — mirrors {@link
   * #registerSubscriptionLagGauge(SubscriptionName, java.util.function.LongSupplier)}'s rationale:
   * a live supplier recomputes on every scrape instead of only when something happens to push a
   * value, so the metrics endpoint always reads the current in-flight count. Called once per {@link
   * AsyncCommandBus} instance at construction. The default is a no-op, so a metrics implementation
   * that does not want the gauge need not override it.
   *
   * @param inFlightSupplier supplies the current in-flight command count (never negative) on demand
   */
  default void registerInFlightCommandsGauge(java.util.function.LongSupplier inFlightSupplier) {}

  /**
   * Records a command published to the dead-letter queue after retries were exhausted.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordDeadLetterPublished(String commandType) {}

  /**
   * Records a command that exhausted every DLQ retry and was permanently dropped/abandoned — a lost
   * business operation whose domain events were never produced. Emitted once when a dead-letter
   * entry crosses {@code maxRetries}, regardless of the discard-on-exhaustion policy. This is the
   * terminal, alert-worthy signal for the command path (the analog of {@link
   * #recordOutboxDeliveryFailed()} for the outbox). See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_EXHAUSTED}.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordDeadLetterExhausted(String commandType) {}

  /**
   * Records a dead-letter replay the retry runner refused because the entry's command ran under an
   * idempotency key and the entry is older than the command-inbox retention window: the inbox may
   * already have pruned the row that would deduplicate the replay against the caller's own retry,
   * so a replay could execute the command a second time. Nothing was executed and the entry is
   * unchanged. Emitted on every refusal of an operator retry without {@code force}; the scheduled
   * retry never reads such an entry and counts it in {@code streamrune.dlq.awaiting_operator}
   * instead. See {@link org.streamrune.core.metrics.MetricNames#DLQ_STALE_REPLAY_BLOCKED}.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordDeadLetterStaleReplayBlocked(String commandType) {}

  /**
   * Records a dead-letter replay that failed because this replica is behind the stored schema (an
   * {@link EventSchemaAheadException} in the cause chain): the command's aggregate holds an event a
   * newer release stored at a {@code schema_version} this replica's upcaster chain does not reach.
   * The retry runner counted no attempt and left the entry unchanged. Emitted for every such
   * replay, on the schedule and on an operator's retry. See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_READER_BEHIND}.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordDeadLetterReaderBehind(String commandType) {}

  /**
   * Records a dead-letter replay the retry runner could not resolve: no command class this release
   * registers answers to the entry's stored command type (a rename without a pin or an alias, a
   * rollback to a release that does not know a newer command, a removed command). The runner
   * counted no attempt and executed nothing. Emitted for every such replay, on the schedule and on
   * an operator's retry. See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_UNKNOWN_COMMAND_TYPE}.
   *
   * @param commandType the stored command type, as the entry holds it
   */
  default void recordDeadLetterUnknownCommandType(String commandType) {}

  /**
   * Records a dead-letter replay that ended for a cause outside the command, so the retry runner
   * counted no attempt. Emitted for every such replay, on the schedule and on an operator's retry,
   * except one the runner's own stop cut short. See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_NOT_COUNTED}.
   *
   * @param commandType the stored command type, as the entry holds it
   * @param reason a bounded code for the cause: {@code circuit_open}, {@code vetoed}, {@code
   *     outage} or {@code payload}
   */
  default void recordDeadLetterNotCounted(String commandType, String reason) {}

  /**
   * Records time spent waiting to acquire an aggregate lock.
   *
   * @param durationNanos wait duration in nanoseconds
   */
  default void recordLockWait(long durationNanos) {}

  /** Records an event appended to the store. */
  default void recordEventAppended() {}

  /**
   * Records an event appended to the store for the given event type.
   *
   * @param eventType the event's type name: the name the {@link EventTypeRegistry} gives its class
   *     ({@link EventTypeRegistry#eventTypeOf})
   */
  default void recordEventAppended(String eventType) {
    recordEventAppended();
  }

  /**
   * Records one event folded into aggregate state during reconstruction — the events after the
   * snapshot, or the whole stream when no snapshot exists. Emitted per event by the command bus's
   * {@code reconstructState}, so {@code events.replayed / commands.dispatched} is the average
   * replay depth an operator uses to judge whether a snapshot interval is doing its job. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_REPLAYED}.
   */
  default void recordEventReplayed() {}

  /**
   * Records the duration of one event-store append that carried events, its waits included — what a
   * p99 append-latency alert is written against. Emitted by the command bus around {@code
   * EventStore.append}/{@code appendWithKey}, on both the success and the failure path (a slow
   * failing append is exactly the degradation such an alert must catch). A keyed ZERO-event append
   * writes only the inbox claim and is not sampled. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_DURATION}.
   *
   * @param durationNanos duration in nanoseconds
   */
  default void recordEventAppendDuration(long durationNanos) {}

  /**
   * Records how long an append waited for a permit of its event store before it borrowed a
   * connection, also when it gave up. Emitted by an event store that bounds its concurrent appends;
   * an append that is sent again waits, and is recorded, each time. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_APPEND_PERMIT_WAIT}.
   *
   * @param wait the time waited
   */
  default void recordAppendPermitWait(Duration wait) {}

  /**
   * Records that an append was refused because another transaction held a lock it needs. It is sent
   * again after a pause, unless it gives up in the pause. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_APPEND_RETRIES}.
   *
   * @param reason the lock: {@code "key"} (the idempotency key's) or {@code "fence"} (the saga's)
   */
  default void recordAppendRetry(String reason) {}

  /**
   * Records a batch of appends that an event store in group-commit mode committed in one flight. It
   * is recorded once the appends of the batch have their outcomes; a batch that the server refused
   * is not recorded until the flight that commits it. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_APPEND_BATCH_SIZE}.
   *
   * @param appends how many appends the flight sent; an append that follows another append of the
   *     batch is not sent, and not counted
   */
  default void recordAppendBatch(int appends) {}

  /**
   * Records an append that a batch of an event store in group-commit mode left for the next batch
   * because its stream or its idempotency key is already in the batch. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_APPEND_BATCH_DEFERRED}.
   */
  default void recordAppendBatchDeferred() {}

  /**
   * Records a batch of an event store in group-commit mode that another writer overtook, and that
   * is decided again on the database's current state and sent again. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_APPEND_BATCH_REDECIDED}.
   */
  default void recordAppendBatchRedecided() {}

  /**
   * Records a batch of an event store in group-commit mode that the server refused, or that another
   * writer overtook twice in a row, and that is sent again in two halves. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_APPEND_BATCH_SPLIT}.
   */
  default void recordAppendBatchSplit() {}

  /**
   * Records appends of an event store in group-commit mode whose outcome is unknown: their batch
   * lost its connection around the commit, so it may be stored. They are not sent again. See {@link
   * org.streamrune.core.metrics.MetricNames#EVENTS_APPEND_OUTCOME_UNKNOWN}.
   *
   * @param appends how many appends got the unknown outcome
   */
  default void recordAppendOutcomeUnknown(int appends) {}

  /**
   * Records a snapshot written to the event store. Emitted by the command bus once {@code
   * SnapshotPolicy.EveryNEvents} fires and the store accepted the write — the series to watch when
   * verifying that snapshotting is actually happening. See {@link
   * org.streamrune.core.metrics.MetricNames#SNAPSHOTS_CREATED}.
   */
  default void recordSnapshotCreated() {}

  /**
   * Records a stored snapshot that was successfully used to rehydrate an aggregate (the load
   * returned a non-null snapshot state). Together with {@link #recordSnapshotCreated()} this is the
   * pair the production guide points operators at; a created-but-never-loaded snapshot means the
   * expected snapshot version and the stored one disagree. See {@link
   * org.streamrune.core.metrics.MetricNames#SNAPSHOTS_LOADED}.
   */
  default void recordSnapshotLoaded() {}

  /**
   * Records a snapshot save the event store refused because the stream's snapshot was purged by a
   * GDPR forget after the command loaded it (see {@code EventStore#saveSnapshot(StreamId, Version,
   * AggregateState, int, long)}). Emitted by the command bus. See {@link
   * org.streamrune.core.metrics.MetricNames#SNAPSHOTS_REFUSED}.
   */
  default void recordSnapshotRefused() {}

  /**
   * Records a stored snapshot that was DISCARDED on load, so the aggregate was rebuilt by replaying
   * its events (the source of truth) from the beginning instead of permanently failing to load. Two
   * causes, told apart by {@code reason}: {@code "deserialize_failure"} — the payload could not be
   * deserialized (a plain Jackson/IO failure, typically an aggregate-state field renamed or removed
   * without bumping the snapshot version) — and {@code "migration_failure"} — a registered {@code
   * SnapshotMigration} step threw. This is expected to be rare and near-zero; a nonzero rate flags
   * a snapshot-schema evolution mistake worth fixing (a missed {@code snapshotVersion} bump, or a
   * broken migration step). A crypto fail-closed decrypt failure is NOT counted here — it still
   * propagates. See {@link org.streamrune.core.metrics.MetricNames#SNAPSHOTS_DISCARDED}.
   *
   * @param reason a bounded, low-cardinality reason tag ({@code "deserialize_failure"} or {@code
   *     "migration_failure"})
   */
  default void recordSnapshotDiscarded(String reason) {}

  /**
   * Records a decrypt that fell back to the {@code [REDACTED]} tombstone because the subject's key
   * was absent (a legitimate crypto-shred OR a systemic key-store failure). Emitted once per
   * redacted field on the event-replay/projection decrypt path. A spike in this counter is the
   * alert-worthy signal that a key store is unavailable/empty — otherwise a systemic redaction is
   * silent and indistinguishable from lawful GDPR erasure. See {@link
   * org.streamrune.core.metrics.MetricNames#CRYPTO_SUBJECT_REDACTED}.
   */
  default void recordSubjectRedacted() {}

  /**
   * Records a detected <b>systemic</b> key-store failure: many distinct subjects redacted to {@code
   * [REDACTED]} with no successful decrypt in between — a wiped/misconfigured key store rather than
   * lawful per-subject erasure. Emitted once per outage episode. This is the crisp, page-worthy
   * "key store unavailable" alarm, distinct from the steady {@link #recordSubjectRedacted()}
   * trickle of legitimate forgets. See {@link
   * org.streamrune.core.metrics.MetricNames#CRYPTO_KEYSTORE_SYSTEMIC_FAILURE}.
   */
  default void recordSystemicKeyStoreFailure() {}

  /**
   * Records an encryption a crypto engine discarded because its result did not decrypt to the
   * plaintext with an independent cipher; the engine throws the transient {@code
   * CryptoOperationException} and the caller retries. See {@link
   * org.streamrune.core.metrics.MetricNames#CRYPTO_ENCRYPT_SELF_CHECK_FAILED}.
   */
  default void recordEncryptSelfCheckFailed() {}

  /**
   * Records a decryption a crypto engine retried once with a fresh cipher after its authentication
   * tag did not match. See {@link org.streamrune.core.metrics.MetricNames#CRYPTO_DECRYPT_RETRIED}.
   *
   * @param outcome {@code "RECOVERED"} when the retry read the value, {@code "FAILED"} when it
   *     failed too
   */
  default void recordDecryptRetried(String outcome) {}

  /**
   * Records a GDPR right-to-erasure read-model purge that FAILED after the subject's key was
   * already crypto-shredded (a lock timeout, a renamed table, a revoked grant). The key deletion
   * has committed, so the forget cannot be rolled back — but the failed purge leaves unencrypted
   * derived PII behind in that read model, an Article-17 gap that needs remediation. This is the
   * terminal, alert-worthy signal for the erasure path: any nonzero value means a data subject was
   * told "erased" while plaintext PII may still be queryable. See {@link
   * org.streamrune.core.metrics.MetricNames#GDPR_PURGE_FAILED}.
   *
   * @param purgerName the failing purger's bounded, low-cardinality name
   */
  default void recordGdprPurgeFailed(String purgerName) {}

  /** Records a projection event processed. */
  default void recordProjectionProcessed() {}

  /**
   * Records a projection event processed for the given projection.
   *
   * @param projectionName the projection's registered name
   */
  default void recordProjectionProcessed(ProjectionName projectionName) {
    recordProjectionProcessed();
  }

  /** Records a projection failure. */
  default void recordProjectionFailed() {}

  /**
   * Records a projection failure for the given projection.
   *
   * @param projectionName the projection's registered name
   */
  default void recordProjectionFailed(ProjectionName projectionName) {
    recordProjectionFailed();
  }

  /** Records a projection batch dead-lettered by the DLQ error strategy. */
  default void recordProjectionDeadLettered() {}

  /**
   * Records a projection batch dead-lettered by the DLQ error strategy for the given projection —
   * the failed range is permanently skipped past in the read model. See {@link
   * org.streamrune.core.metrics.MetricNames#PROJECTIONS_DEAD_LETTERED}.
   *
   * @param projectionName the projection's registered name
   */
  default void recordProjectionDeadLettered(ProjectionName projectionName) {
    recordProjectionDeadLettered();
  }

  /**
   * Records a projection batch given up under the SKIP error strategy, after the checkpoint moved
   * past it: the batch is missing from the read model and recorded nowhere. See {@link
   * org.streamrune.core.metrics.MetricNames#PROJECTIONS_SKIPPED}.
   *
   * @param projectionName the projection's registered name
   */
  default void recordProjectionSkipped(ProjectionName projectionName) {}

  /**
   * Records projection processing duration.
   *
   * @param durationNanos duration in nanoseconds
   */
  default void recordProjectionDuration(long durationNanos) {}

  /**
   * Records projection processing duration for the given projection.
   *
   * @param projectionName the projection's registered name
   * @param durationNanos duration in nanoseconds
   */
  default void recordProjectionDuration(ProjectionName projectionName, long durationNanos) {
    recordProjectionDuration(durationNanos);
  }

  /**
   * Records the current projection dead-letter backlog — the total number of un-replayed
   * dead-letter entries across all projections. Reported as the latest sampled value (the
   * projection runners sample it once per cycle), so implementations should expose it as a gauge
   * rather than a counter. The projection analog of {@link #recordDlqBacklog(long)} and {@link
   * #recordSagaFaultedBacklog(long)}. See {@link
   * org.streamrune.core.metrics.MetricNames#PROJECTIONS_DEAD_LETTER_BACKLOG} for why this is the
   * alertable signal that a read model carries permanent holes awaiting an operator replay.
   *
   * @param count the number of dead-letter entries across all projections (never negative)
   */
  default void recordProjectionDeadLetterBacklog(long count) {}

  /**
   * Records the delivery mode a projection registration declared, once at start (INLINE included).
   * Implementations expose it as a gauge of value {@code 1} tagged with the projection name and the
   * mode. See {@link org.streamrune.core.metrics.MetricNames#PROJECTIONS_DELIVERY_MODE}.
   *
   * @param projectionName the projection's registered name
   * @param mode the declared delivery mode
   */
  default void recordProjectionDeliveryMode(
      ProjectionName projectionName, ProjectionDeliveryMode mode) {}

  /** Records a subscription event received. */
  default void recordSubscriptionEventReceived() {}

  /**
   * Records a subscription event received for the given subscription.
   *
   * @param subscriptionName the subscription's registered name
   */
  default void recordSubscriptionEventReceived(SubscriptionName subscriptionName) {
    recordSubscriptionEventReceived();
  }

  /**
   * Records subscription event delivery latency.
   *
   * @param durationNanos latency in nanoseconds
   */
  default void recordSubscriptionDeliveryLatency(long durationNanos) {}

  /**
   * Records subscription event delivery latency for the given subscription.
   *
   * @param subscriptionName the subscription's registered name
   * @param durationNanos latency in nanoseconds
   */
  default void recordSubscriptionDeliveryLatency(
      SubscriptionName subscriptionName, long durationNanos) {
    recordSubscriptionDeliveryLatency(durationNanos);
  }

  /**
   * Records the current processing lag of a subscription — the number of events between the global
   * stream head and the subscription's last committed offset. Reported as the latest sampled value,
   * so implementations should expose it as a gauge rather than a counter.
   *
   * <p><b>Prefer {@link #registerSubscriptionLagGauge(SubscriptionName,
   * java.util.function.LongSupplier)}.</b> This push variant only refreshes the gauge when a caller
   * happens to sample lag (a health-endpoint scrape, say), so a metrics scraper polling between
   * samples sees a stale value. A live supplier gauge recomputes on every scrape and is the primary
   * path.
   *
   * @param subscriptionName the subscription's registered name
   * @param lag the number of unprocessed events (never negative)
   */
  default void recordSubscriptionLag(SubscriptionName subscriptionName, long lag) {}

  /**
   * Registers a live {@code streamrune.subscriptions.lag} gauge for {@code subscriptionName} whose
   * value is computed by {@code lagSupplier} on every metrics scrape — decoupling the lag meter
   * from health-endpoint scrapes so a Prometheus scrape of the metrics endpoint always reads
   * current lag. Registered once per name when the subscription is registered with the health
   * contributor; a second call for the same name is a no-op. The default is a no-op, so a metrics
   * implementation that only wants the push variant need not override it.
   *
   * @param subscriptionName the subscription's registered name
   * @param lagSupplier supplies the current lag (never negative) on demand
   */
  default void registerSubscriptionLagGauge(
      SubscriptionName subscriptionName, java.util.function.LongSupplier lagSupplier) {}

  /**
   * Records one failure of the tracing: a {@code StreamRuneTracing}, or a scope it returned, threw,
   * and the guard in front of it caught that, so the traced work went on without the span. See
   * {@link org.streamrune.core.metrics.MetricNames#TRACING_FAILURES}.
   *
   * @param operation the operation of the tracing seam that threw, one of a fixed set: {@code
   *     enabled}, {@code start}, {@code startChild}, {@code propagating}, {@code setAttribute},
   *     {@code recordSuccess}, {@code recordError}, {@code link}, {@code close}
   */
  default void recordTracingFailure(String operation) {}

  /**
   * Records a LISTEN/NOTIFY listener reconnect. Incremented each time the push-notification
   * connection is lost and the listener re-establishes (or attempts to). See {@link
   * org.streamrune.core.metrics.MetricNames#SUBSCRIPTIONS_LISTENER_RECONNECTS}.
   *
   * @param channel the notification channel the listener reconnects on
   */
  default void recordListenerReconnect(String channel) {}

  /**
   * Records a query dispatched on the query bus.
   *
   * @param queryType simple class name of the query
   */
  default void recordQueryDispatched(String queryType) {}

  /**
   * Records query handling duration.
   *
   * @param queryType simple class name of the query
   * @param durationNanos duration in nanoseconds
   */
  default void recordQueryDuration(String queryType, long durationNanos) {}

  /**
   * Records a query result served from the query cache.
   *
   * @param queryType simple class name of the query
   */
  default void recordQueryCacheHit(String queryType) {}

  /**
   * Records a query cache miss (result was computed by the handler).
   *
   * @param queryType simple class name of the query
   */
  default void recordQueryCacheMiss(String queryType) {}

  /**
   * Records one saga dead-letter entry written by the saga runner (a poison quarantine or a hold).
   * See {@link org.streamrune.core.metrics.MetricNames#SAGA_QUARANTINED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaQuarantined(String sagaType) {}

  /**
   * Records a saga's transition into {@code FAULTED}, from any path: step execution, the runner's
   * poison handler, the compensation-retry sweeper giving up, or the timeout runner. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_FAULTED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaFaulted(String sagaType) {}

  /**
   * Records a correlated event that was delivered to an already-{@code FAULTED} saga and therefore
   * NOT processed. The event is written to the saga dead-letter store so the operator's existing
   * replay workflow can re-deliver it; without that record a live delivery to a FAULTED saga is
   * lost forever, because the batch completes and the subscription checkpoint advances past it.
   *
   * <p>A strict subset of {@link #recordSagaQuarantined(String)} — the entry genuinely is a
   * quarantine, so both fire — as is {@link #recordSagaEventHeld(String, String)}, which is what
   * makes {@code quarantined - skipped_while_faulted - event_held} the count of genuine poison
   * quarantines (a NEW defect, or a forward command quarantined for a type name or a registration;
   * apart from event-path {@code SagaStaleCompensationEpisodeException} refusals — see {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_SKIPPED_WHILE_FAULTED}) while this series measures
   * the blast radius of a fault that is already known. Called once per event recorded: a redelivery
   * of an event already recorded keeps its entry and is not counted. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_SKIPPED_WHILE_FAULTED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaSkippedWhileFaulted(String sagaType) {}

  /**
   * Records a correlated event that was delivered to a KNOWN saga that cannot consume it yet and
   * was HELD — recorded in the saga dead-letter store instead of processed. {@code reason} is one
   * of {@code GENESIS_PENDING} (the start event's dispatch loop has not committed), {@code
   * BACKLOG_PENDING} (the saga owns older quarantined entries; consuming a newer live event first
   * would reorder its history) or {@code BEFORE_START} (no row, but the saga owns a dead-letter
   * record — its start could not even produce an initial state). A strict subset of {@link
   * #recordSagaQuarantined(String)} and a blast-radius signal, not a new-defect signal; {@code
   * SagaDeadLetterReplayer.replayAll} feeds held events in order once the blocker is gone. Called
   * once per event recorded: a redelivery of an event already recorded, or of one the saga has
   * applied, is not counted. See {@link org.streamrune.core.metrics.MetricNames#SAGA_EVENT_HELD}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param reason the hold reason name
   */
  default void recordSagaEventHeld(String sagaType, String reason) {}

  /**
   * Records a correlated event that was dropped because its saga has no state and no dead-letter
   * record: the saga never started, as far as this subscription has delivered. Called on every
   * delivery of the event. See {@link org.streamrune.core.metrics.MetricNames#SAGA_EVENT_DROPPED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaEventDropped(String sagaType) {}

  /**
   * Records a dead-letter entry {@code SagaDeadLetterReplayer} DEFERRED without feeding it (its
   * saga row is absent or its genesis has not been applied yet — a drain feeds it after the start
   * entry lands). Deferrals are not replay attempts, so they are counted here and never under
   * {@link #recordSagaReplayed}. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_REPLAY_DEFERRED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaReplayDeferred(String sagaType) {}

  /**
   * Records a saga compensation attempt. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_COMPENSATION}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param outcome the compensation outcome enum name
   */
  default void recordSagaCompensation(String sagaType, String outcome) {}

  /**
   * Records a compensation episode re-driven out of band by the {@code
   * SagaCompensationRetrySweeper} — the automatic, durable recovery path for a {@code COMPENSATING}
   * saga with no timeout runner and no redelivered event to re-drive it. Emitted once per sweeper
   * re-drive that was attempted — a re-drive whose every compensation command was refused admission
   * is not counted; the resulting compensation outcome is still recorded via {@link
   * #recordSagaCompensation(String, String)}. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_COMPENSATION_RETRIES}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaCompensationRetry(String sagaType) {}

  /**
   * Records an optimistic-concurrency (CAS) conflict while persisting saga state. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_CAS_CONFLICTS}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaCasConflict(String sagaType) {}

  /**
   * Records a compensation episode opened underneath a forward saga step that executed at least one
   * command: a command of that step is stored either before the saga's compensation or after it,
   * and one stored after it is undone by nothing. One call per such step. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_COMPENSATION_UNDER_FORWARD_STEP}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaCompensationUnderForwardStep(String sagaType) {}

  /**
   * Records a forward saga command the event store refused at its commit, because the saga left its
   * forward phase while the step was in flight: a compensation episode opened, or the saga ended.
   * The command stored nothing. One call per refused command. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_FORWARD_COMMANDS_FENCED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaForwardCommandFenced(String sagaType) {}

  /**
   * Records a saga step run again in place because its write of the saga row lost the
   * compare-and-swap to another writer (a twin delivery, a deadline claim, another process). One
   * call per re-run; the conflict itself is counted by {@link #recordSagaCasConflict}. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_DELIVERY_RETRIED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaDeliveryRetried(String sagaType) {}

  /**
   * Reports the saga steps running now across a saga type's pages and the steps of those pages that
   * have not started. See {@link org.streamrune.core.metrics.MetricNames#SAGA_STEPS_IN_FLIGHT} and
   * {@link org.streamrune.core.metrics.MetricNames#SAGA_PAGE_PENDING}.
   *
   * <p>Called at every step start and end by a runner with a parallelism above 1, from the threads
   * that run the steps, while the runner holds its gauge lock: an implementation must be cheap and
   * thread-safe. The values count across the runner's pages: a runner whose listener several
   * subscriptions deliver can have several pages in flight, and each call reports their sum. After
   * each page the runner calls it once more, on the delivering thread, with the page's own share
   * removed (so {@code 0} and {@code 0} when it was the only page), also after a page that stopped
   * with steps not started.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()}
   * @param inFlight steps that have started and not yet finished
   * @param pending steps of the page that have not started
   */
  default void recordSagaStepsInFlight(String sagaType, int inFlight, int pending) {}

  /**
   * Records the effective parallelism of a page whose steps ran on more than one thread: the sum of
   * its step times divided by its wall time. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_PAGE_EFFECTIVE_PARALLELISM}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()}
   * @param effectiveParallelism the sum of the page's step times divided by its wall time
   */
  default void recordSagaPageEffectiveParallelism(String sagaType, double effectiveParallelism) {}

  /**
   * Records a page of saga steps that ended with a failure. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_PAGE_FAILED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()}
   * @param stop why the page stopped: one of {@link
   *     org.streamrune.core.metrics.MetricNames#STOP_CONNECTION}, {@link
   *     org.streamrune.core.metrics.MetricNames#STOP_THIRD_FAILURE} or {@link
   *     org.streamrune.core.metrics.MetricNames#STOP_NONE}
   */
  default void recordSagaPageFailed(String sagaType, String stop) {}

  /**
   * Records the current {@code COMPENSATING} backlog for a saga type — sagas whose compensation has
   * not yet completed. Reported as the latest sampled value (the {@code
   * SagaCompensationRetrySweeper} samples it each cycle), so implementations should expose it as a
   * gauge rather than a counter. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_COMPENSATING}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param count the number of {@code COMPENSATING} sagas of this type (never negative)
   */
  default void recordSagaCompensatingBacklog(String sagaType, long count) {}

  /**
   * Records the current timed-out backlog for a saga type — the sagas picked up in the most recent
   * {@code SagaTimeoutRunner} poll, forward timeouts plus {@code COMPENSATING} re-picks (bounded by
   * its batch size). Reported as the latest sampled value, so implementations should expose it as a
   * gauge rather than a counter. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_TIMED_OUT}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param count the number of sagas picked up this cycle (never negative)
   */
  default void recordSagaTimedOutBacklog(String sagaType, long count) {}

  /**
   * Records a timeout claim the {@code SagaTimeoutRunner} did not make because a step of the saga
   * was in flight in its process: one call for each saga past its deadline that a poll passes over.
   * See {@link org.streamrune.core.metrics.MetricNames#SAGA_TIMEOUT_CLAIMS_DEFERRED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaTimeoutClaimDeferred(String sagaType) {}

  /**
   * Records the current <b>stranded-saga backlog</b> — the dead-letter entries the retention guard
   * protects (the population is listed on {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_FAULTED_BACKLOG}). Reported as the latest sampled
   * value (the {@code SagaDeadLetterRetentionSweeper} samples it each cycle), so implementations
   * should expose it as a gauge rather than a counter. Fleet-wide, not per saga type: the sweeper
   * prunes the dead-letter table as a whole. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_FAULTED_BACKLOG} for why this is the alertable
   * signal that a business process is halted awaiting an operator replay.
   *
   * @param count the number of dead-letter entries the retention guard protects (never negative)
   */
  default void recordSagaFaultedBacklog(long count) {}

  /**
   * Records the current number of saga rows in {@code FAULTED} for a saga type. Reported as the
   * latest sampled value (the {@code SagaCompensationRetrySweeper} samples it each cycle), so
   * implementations should expose it as a gauge rather than a counter.
   *
   * <p>Distinct from {@link #recordSagaFaultedBacklog(long)}, which counts DEAD-LETTER ENTRIES (the
   * ones the retention guard protects) and therefore cannot see the framework's automatic stale-key
   * / give-up / compensate-poison quarantines — those write {@code FAULTED} with no entry. See
   * {@link org.streamrune.core.metrics.MetricNames#SAGA_FAULTED_ROWS}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param count the number of {@code FAULTED} sagas of this type (never negative)
   */
  default void recordSagaFaultedRows(String sagaType, long count) {}

  /**
   * Records the outcome of one saga dead-letter replay attempt ({@code SagaDeadLetterReplayer}). A
   * deferral is not an attempt and is recorded through {@link #recordSagaReplayDeferred} instead.
   * See {@link org.streamrune.core.metrics.MetricNames#SAGA_REPLAYED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param outcome the replay outcome enum name
   */
  default void recordSagaReplayed(String sagaType, String outcome) {}

  /**
   * Records a stale compensation episode an operator FORCED to resume: the saga executor skipped
   * its key-age guard because the replay feed or the resume carried the operator's at-least-once
   * acknowledgement ({@code SagaDeadLetterReplayer.replay(..., true)} / {@code replayAll(sagaId,
   * true)} / {@code resumeFaulted(sagaId, true)}), so compensations whose inbox dedup keys were
   * already pruned may re-execute. Emitted once per forced resume that actually overrode the guard
   * — a forced feed or resume over a fresh episode is not counted. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_FORCED_STALE_RESUME}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   */
  default void recordSagaForcedStaleResume(String sagaType) {}

  /**
   * Records the outcome of one operator {@code SagaDeadLetterReplayer.resumeFaulted} call — the
   * resume of a compensation episode the compensation-retry sweeper or the timeout runner gave up
   * on ({@code FAULTED} with {@code pre_fault_status = COMPENSATING} and no dead-letter entry). A
   * refusal is recorded too. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_RESUME_FAULTED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param outcome the resume outcome enum name
   */
  default void recordSagaResumeFaulted(String sagaType, String outcome) {}

  /**
   * Records the outcome of one operator {@code SagaDeadLetterReplayer.compensateFaulted} call — the
   * compensation of a saga a forward step faulted once it has no dead-letter entry left to drain
   * (its poison entry was discarded). A refusal is recorded too. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_COMPENSATE_FAULTED}.
   *
   * @param sagaType the saga type, {@link org.streamrune.core.types.SagaType#value()} — the name
   *     the saga declares ({@code sagaType()})
   * @param outcome the compensate outcome enum name
   */
  default void recordSagaCompensateFaulted(String sagaType, String outcome) {}

  /**
   * Records a command recognized as a replay via the inbox and not re-executed. See {@link
   * org.streamrune.core.metrics.MetricNames#INBOX_REPLAY_HITS}.
   *
   * @param commandType the command's name in the command bus's command type registry
   */
  default void recordInboxReplayHit(String commandType) {}

  /**
   * Records inbox rows swept by the housekeeping job. See {@link
   * org.streamrune.core.metrics.MetricNames#INBOX_SWEPT_ROWS}.
   *
   * @param rows number of rows swept
   */
  default void recordInboxSwept(long rows) {}

  /**
   * Records saga dead-letter rows swept by the housekeeping job. See {@link
   * org.streamrune.core.metrics.MetricNames#SAGA_DEAD_LETTERS_SWEPT}.
   *
   * @param rows number of rows swept
   */
  default void recordSagaDeadLetterSwept(long rows) {}

  /**
   * Records outbox rows swept by the housekeeping job. See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_SWEPT_ROWS}.
   *
   * @param rows number of rows swept
   */
  default void recordOutboxSwept(long rows) {}

  /**
   * Records an outbox entry that reached terminal {@code FAILED} after exhausting retries. See
   * {@link org.streamrune.core.metrics.MetricNames#OUTBOX_DELIVERY_FAILED}.
   */
  default void recordOutboxDeliveryFailed() {}

  /**
   * Records the current outbox backlog — the number of {@code PENDING} entries awaiting delivery to
   * the broker. Reported as the latest sampled value (the {@code OutboxPoller} samples it each poll
   * cycle), so implementations should expose it as a gauge rather than a counter. See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_PENDING}.
   *
   * @param pending the number of PENDING outbox entries (never negative)
   */
  default void recordOutboxBacklog(long pending) {}

  /**
   * Records the current number of {@code IN_PROGRESS} outbox entries — claimed by a relay but not
   * yet resolved. Reported as the latest sampled value (the {@code OutboxPoller} samples it each
   * poll cycle alongside the {@code PENDING} backlog), so implementations should expose it as a
   * gauge rather than a counter.
   *
   * <p>This is the only backlog signal for a sustained post-hand-off delivery outage: an {@code
   * IN_FLIGHT} failure holds the claim rather than releasing the entry back to {@code PENDING}, so
   * the backlog parks here while {@link org.streamrune.core.metrics.MetricNames#OUTBOX_PENDING}
   * reads ~0. See {@link org.streamrune.core.metrics.MetricNames#OUTBOX_IN_FLIGHT}.
   *
   * @param inFlight the number of IN_PROGRESS outbox entries (never negative)
   */
  default void recordOutboxInFlight(long inFlight) {}

  /**
   * Records an {@code OutboxPublisher} contract violation caught at delivery time: {@code
   * classifyFailure} returned {@code IN_FLIGHT} while the publisher's {@code inFlightHorizon()}
   * still reports the {@code ZERO} default — so the {@code OutboxPoller.build()} lease guard never
   * validated the claim lease against the transport's real in-flight window. The poller fails safe
   * (the claim is held for the full lease), but any nonzero rate means the publisher must override
   * {@code inFlightHorizon()} with an honest bound. Emitted once per held entry, alongside a
   * one-time ERROR log per relay. See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_IN_FLIGHT_HORIZON_VIOLATION}.
   */
  default void recordOutboxInFlightHorizonViolation() {}

  /**
   * Records {@code FAILED} outbox entries reset to {@code PENDING} by the operator replayer. See
   * {@link org.streamrune.core.metrics.MetricNames#OUTBOX_REPLAYED}.
   *
   * @param rows number of entries reset
   */
  default void recordOutboxReplayed(long rows) {}

  /**
   * Records the number of distinct non-null aggregates with an unresolved {@code FAILED} outbox
   * entry (gauge semantics, latest sample wins). See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_BLOCKED_AGGREGATES}.
   */
  default void recordOutboxBlockedAggregates(long failedAggregates) {}

  /**
   * Records the age in seconds of the oldest unresolved {@code FAILED} outbox entry, {@code 0} when
   * none (gauge semantics). See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_BLOCKAGE_AGE_SECONDS}.
   */
  default void recordOutboxBlockageAge(long seconds) {}

  /**
   * Records one operator skip of a {@code FAILED} outbox entry. See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_SKIPPED}.
   */
  default void recordOutboxSkipped() {}

  /**
   * Records {@code SKIPPED} outbox rows swept by the retention job. See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_SKIPPED_SWEPT}.
   */
  default void recordOutboxSkippedSwept(long rows) {}

  /**
   * Records command dead-letter-queue rows swept by the housekeeping job. See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_SWEPT_ROWS}.
   *
   * @param rows number of rows swept
   */
  default void recordDeadLetterSwept(long rows) {}

  /**
   * Records the current command dead-letter-queue depth — entries queued for retry/inspection and
   * not yet discarded. Reported as the latest sampled value (the {@code DeadLetterRetryRunner}
   * samples it each poll cycle), so implementations should expose it as a gauge rather than a
   * counter. The command-path analog of {@link #recordOutboxBacklog(long)}. See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_PENDING}.
   *
   * @param pending the number of queued dead-letter entries (never negative)
   */
  default void recordDlqBacklog(long pending) {}

  /**
   * Records the number of command dead-letter entries the retry runner will never replay on its
   * schedule and that are not exhausted — unkeyed entries under {@code UnkeyedReplay.OPERATOR_ONLY}
   * and keyed entries older than the command-inbox retention window. Reported as the latest sampled
   * value (the {@code DeadLetterRetryRunner} samples it each poll cycle). Each of them waits for an
   * operator; alert on a value above zero. See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_AWAITING_OPERATOR}.
   *
   * @param awaiting the number of entries awaiting an operator
   */
  default void recordDlqAwaitingOperator(long awaiting) {}

  /**
   * Records the outbox relay's current count of poll cycles that failed in a row — rising while the
   * relay is degraded (in backoff-retry), {@code 0} once a cycle completes or stores the outcome of
   * a batch. Called at the start of each poll cycle and whenever the count changes (at once when a
   * cycle fails, and when a stored batch clears it), so a stalled-but-alive relay is visible on the
   * metrics endpoint, not only in the logs. See {@link
   * org.streamrune.core.metrics.MetricNames#OUTBOX_RELAY_DEGRADED}.
   *
   * @param consecutiveFailures consecutive poll-cycle failures (never negative)
   */
  default void recordOutboxRelayDegradation(long consecutiveFailures) {}

  /**
   * Records the command DLQ retry runner's current consecutive poll-cycle failure count — {@code 0}
   * when healthy, rising while the runner is degraded (in backoff-retry). Reported as a gauge
   * sampled each poll cycle. See {@link
   * org.streamrune.core.metrics.MetricNames#DLQ_RETRY_DEGRADED}.
   *
   * @param consecutiveFailures consecutive poll-cycle failures (never negative)
   */
  default void recordDlqRetryDegradation(long consecutiveFailures) {}
}
