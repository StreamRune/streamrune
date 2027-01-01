package org.streamrune.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandBusClosedException;
import org.streamrune.core.CommandBusOverloadedException;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DatabaseOutage;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.EventSchemaAheadException;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.StreamRuneContext.RequestContext;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.crypto.CryptoConfigValidator;
import org.streamrune.crypto.CryptoShreddingModule;
import org.streamrune.runtime.jdbc.StoreObjectMappers;

/**
 * Virtual-thread-based poller that retries dead letter queue entries by re-dispatching them through
 * a {@link CommandBus}. Entries that succeed are discarded; entries that fail have their DLQ
 * attempt count incremented.
 *
 * <p>Each entry is retried on its own schedule derived from the {@link DeadLetterRetryPolicy}: the
 * first retry is due {@code delayForAttempt(1)} after the entry was published, each subsequent
 * retry {@code delayForAttempt(dlqAttempts + 1)} after the previous attempt. Entries whose backoff
 * window has not elapsed are skipped by the poll cycle, so a recovering downstream is not hammered
 * by every entry on every poll in lockstep.
 *
 * <p><b>Replay context.</b> The DLQ entry persists the originating request context (correlation,
 * user, trace), and the runner rebinds it on {@link org.streamrune.core.StreamRuneContext#CURRENT}
 * around {@link CommandBus#execute} so the replay runs as the original request: events keep their
 * original correlation, and interceptors that read the current user — e.g. fail-closed
 * authorization — re-evaluate the replay as the original user, so {@code @RequireRole} commands
 * that originally passed pass again instead of burning their retries. Entries for commands that ran
 * with no context bound carry a null correlation id and replay unbound. Both hold whichever path
 * triggers the replay: the scheduled poll runs on the runner's own thread, and the on-demand {@link
 * #retry(CommandId)} runs the replay on a fresh virtual thread and waits for it, so the context of
 * the caller — an operator's admin request — never becomes the replay's identity.
 *
 * <p><b>Idempotent replay.</b> The entry's claim (a {@code FOR UPDATE SKIP LOCKED}-style read) is
 * released before the command executes, so two poller instances — or two poll cycles on the same
 * instance — can both pick up the same entry and both attempt to execute it. Each replay is
 * therefore executed under an {@link org.streamrune.core.types.IdempotencyKey}: the ORIGINAL
 * caller-supplied key persisted on the entry when the command ran via {@code execute(command,
 * key)}, or — for commands that ran unkeyed — a deterministic key derived from the entry's command
 * id ({@code "dlq-replay:" + commandId}, shortened only when it would be longer than a key may be).
 * Preferring the original key is essential: it is the single dedup identity that reconciles a
 * cross-instance duplicate replay AND the client's own at-least-once redelivery of the same command
 * against the same {@link org.streamrune.core.CommandInbox} row, so a keyed command that failed on
 * transient infra and was dead-lettered still produces its events exactly once (replaying under a
 * synthetic key instead would let the client's redelivery miss the inbox and re-execute the
 * handler). In both cases a duplicate replay short-circuits at the {@link
 * org.streamrune.core.CommandInbox} instead of re-running the handler — but only when the bus
 * actually supports it. The runner checks {@link CommandBus#supportsIdempotentExecution()} up
 * front: {@code true} means an inbox is configured and the replay runs keyed; {@code false} means
 * it runs the unkeyed {@link CommandBus#execute(Command)}, logging a one-time WARN — replays still
 * work, just without cross-instance de-duplication. The capability is checked before the call
 * rather than inferred from a caught exception: exception-type detection is fragile
 * (implementations that lack an inbox may throw different exception types) and, worse, could
 * mistake an unrelated failure from inside a keyed execution — e.g. a decider that itself throws
 * {@link UnsupportedOperationException} — for "keyed execution is unsupported," triggering a
 * spurious unkeyed double-execute of the command.
 *
 * <p><b>Unkeyed entries are left to an operator by default.</b> The deterministic {@code
 * dlq-replay:} key only collapses duplicate replays of the same entry into one; it means nothing to
 * the caller. A caller that saw its unkeyed command fail and retried it successfully has already
 * produced the command's effect, and an automatic replay of the entry executes it a second time —
 * for a relative command (an "adjust stock by +50") the delta is applied twice, with nothing logged
 * as an error. The scheduled retry therefore replays an entry automatically only when the replay
 * can be deduplicated against the caller: the entry carries the caller's idempotency key and the
 * bus has a command inbox. Every other entry is replayed on the schedule only under {@link
 * DeadLetterRetryPolicy.UnkeyedReplay#AUTOMATIC}; under the default {@link
 * DeadLetterRetryPolicy.UnkeyedReplay#OPERATOR_ONLY} it waits for an operator's forced {@link
 * #retry(CommandId, boolean)} or discard — an on-demand {@link #retry(CommandId)} without {@code
 * force} refuses it ({@link RetryOutcome#NOT_DEDUPLICATED}), because the operator, too, cannot see
 * from the entry whether the caller already retried. The store filters such entries out of the
 * scheduled read ({@link DeadLetterQueue#readRetryable(int, int, boolean, Instant)}), so a backlog
 * of them never starves the keyed entries behind it, and the {@code
 * streamrune.dlq.awaiting_operator} gauge counts them ({@link
 * DeadLetterQueue#countAwaitingOperator}).
 *
 * <p><b>Stale keyed entries are refused.</b> A keyed replay is deduplicated only while the command
 * inbox still holds the key's row, and the inbox retention sweeper deletes rows older than its
 * window. When the runner knows that window ({@link Builder#inboxRetentionMaxAge(Duration)}), it
 * refuses to replay a keyed entry whose command was first received longer ago than the window — on
 * the scheduled path the store leaves it out of the read (the same cutoff, {@code now - window}),
 * so it takes no slot of the over-fetched page or of the batch and a backlog of such entries cannot
 * hide fresh keyed ones; one a store returns anyway is skipped like a not-due entry, with one
 * summary WARN per cycle; it is counted in {@code streamrune.dlq.awaiting_operator}. {@link
 * #retry(CommandId)} refuses it with {@link RetryOutcome#STALE_REPLAY_BLOCKED}, a WARN and {@code
 * streamrune.dlq.stale_replay_blocked}. Either way the entry is left unchanged. The age is measured
 * from {@link DeadLetterQueue.DeadLetterEntry#firstAttemptAt()}, the earliest instant at which the
 * dead-lettered attempt, or a retry the caller made after it, could have written that row. An
 * operator who has checked that the command's effect is absent passes {@code force} ({@link
 * #retry(CommandId, boolean)}); an operator who finds it present discards the entry.
 *
 * <p><b>What counts as an attempt.</b> A replay counts when the command itself failed. It does not
 * count when the cause lies outside the command: an open circuit breaker, an interceptor's veto, a
 * store or key store that is not available for a reason that passes on its own, a payload with a
 * field or type this release does not know ({@link RetryOutcome#NOT_COUNTED}), and the cases {@link
 * RetryOutcome#READER_BEHIND}, {@link RetryOutcome#UNKNOWN_COMMAND_TYPE}, {@link
 * RetryOutcome#NOT_ROUTED} and {@link RetryOutcome#ADMISSION_REFUSED} name. An outage therefore
 * exhausts no entry. Each such replay except a refused admission writes its time to the entry,
 * which moves it behind the entries that wait and makes it due again after its backoff, so it holds
 * none of them back for good. Such an entry is replayed until its cause is over, a replay counts,
 * an operator discards it, a keyed one is older than the inbox window (below), or the dead-letter
 * retention deletes it. With both windows disabled only the first three end it. {@code
 * streamrune.dlq.not_counted} counts its replays by cause.
 *
 * <p><b>A cycle drains while batches come back full.</b> After a batch that replayed {@code
 * batchSize} entries, or whose page came back full with an entry queued after it, and in which at
 * least one replay succeeded, the runner reads the next batch at once instead of waiting {@code
 * pollInterval}. A partial batch ends the cycle, and so does a batch in which every replay failed,
 * a stop or an interrupt, a lost lease, and the drain budget of 10 poll intervals plus the batch in
 * progress, measured on {@link System#nanoTime()}; the first cycle that reaches the budget and
 * every tenth one after it log an INFO line. An entry replayed earlier in a cycle is not replayed
 * again in it, however short its backoff. Within a batch the entries are replayed one after the
 * other. The gauges are sampled once per cycle, at its start, so while a backlog drains they can be
 * about 11 poll intervals old.
 *
 * <p>A failure of the whole poll cycle (e.g. the dead letter queue being temporarily unreachable)
 * is logged and retried with capped exponential backoff — it never silently kills the retry thread.
 * {@link #isRunning()} reflects the actual liveness of the polling thread.
 *
 * <p><b>Single-active-consumer.</b> When a {@link SubscriptionLeadership} is configured (via {@link
 * Builder#leadership}), only the instance holding leadership for the fixed consumer name {@code
 * "dead-letter-retry"} polls and retries: {@link #pollCycle()} calls {@link
 * SubscriptionLeadership#tryAcquire} first and returns without reading a single entry when it is
 * not the leader. This closes the multi-replica double-execute hole that the {@link
 * org.streamrune.core.CommandInbox}-keyed replay only covers when an inbox is present: {@code FOR
 * UPDATE SKIP LOCKED} protects only the read transaction, and the runner executes <em>after</em>
 * that transaction commits, so without an inbox two replicas' staggered polls would both re-execute
 * the same entry and emit duplicate domain events. The leadership gate makes exactly one replica
 * poll. The default is {@link SubscriptionLeadership#NOOP} (always leader), so single-instance
 * behavior is byte-identical to a runner with no leadership at all. When its poll thread ends,
 * whether by {@link #close()} or on its own, the runner {@linkplain SubscriptionLeadership#resign
 * resigns} its name so a standby replica can take over immediately (NOOP resign is a no-op). Until
 * then it keeps the lease, also when a {@link #close()} has given up on a command that does not
 * return: no other replica replays an entry beside that command. The on-demand {@link
 * #retry(CommandId)} admin path is NOT gated — an operator "Retry" click is an explicit override
 * and must work on any replica.
 *
 * <p><b>GDPR: forgotten-subject entries.</b> When the configured {@link ObjectMapper} carries
 * {@link CryptoShreddingModule} (see {@link #createObjectMapper(CryptoEngine)}), deserializing an
 * entry whose {@code @Encrypted} field belongs to a subject who was forgotten (crypto-shredded)
 * after the entry was queued does not throw — it silently substitutes {@link
 * CryptoShreddingModule#REDACTED} for that field. Replaying such a command would execute business
 * logic against the literal string {@code "[REDACTED]"} instead of the real (now-erased) PII,
 * silently corrupting domain state. {@link #processEntry} therefore checks the deserialized command
 * for the marker before executing it — see {@link #isRedacted(Command)} — and, when detected,
 * treats the entry as a failed attempt (WARN-logged) without ever calling {@link
 * CommandBus#execute}. The check walks the whole value graph: record components, collection, map,
 * optional and array elements, and the instance fields of a plain class (a command that is not a
 * record, or a plain class on the way to a nested record), inherited fields included. A record
 * component or field the check cannot read (its module does not open the package to this one, or a
 * record accessor throws) fails closed the same way when it is, or can lead to, an
 * {@code @Encrypted} field: the check cannot rule out the marker there.
 *
 * <p>Use the {@link #builder()} to configure and create instances.
 */
public final class DeadLetterRetryRunner implements AutoCloseable {

  private static final String REPLAY_KEY_PREFIX = "dlq-replay:";

  /** The longest {@link IdempotencyKey}, in UTF-16 units. */
  private static final int LONGEST_KEY = 512;

  private static final String METRICS_REQUIRED = "metrics is required";

  private static final Logger LOG = LoggerFactory.getLogger(DeadLetterRetryRunner.class);
  private static final int DEFAULT_BATCH_SIZE = 10;
  private static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);

  /**
   * How long {@link #close()} waits for the poll thread to end. The interrupted thread exits
   * promptly in practice; this only caps a pathologically stuck poll.
   */
  private volatile Duration stopTimeout;

  /**
   * How many times {@code batchSize} the poll over-fetches retry-eligible rows so a page of
   * not-yet-due entries at the head cannot starve due entries behind them. The store returns rows
   * least-recently-active first (most-likely-due first), so due entries concentrate at the front of
   * this window and the poll still processes at most {@code batchSize} of them per batch.
   */
  private static final int RETRYABLE_OVERFETCH_FACTOR = 10;

  /**
   * The single-active-consumer name this runner coordinates on. There is exactly one dead-letter
   * retry consumer per deployment, so the name is a fixed constant rather than configurable.
   */
  static final SubscriptionName CONSUMER_NAME = SubscriptionName.of("dead-letter-retry");

  /** What one replay of a dead-letter entry did. */
  public enum RetryOutcome {
    /**
     * The command was re-dispatched and the bus accepted it — it executed, or the command inbox
     * recognised its key as already processed — and the entry was discarded (a failed discard is
     * logged; the entry then stays for a later replay, which the inbox deduplicates when the replay
     * ran keyed).
     */
    REPLAYED,
    /**
     * The replay failed or could not be attempted (the command failed again, it targets another
     * stream than the entry, its payload cannot be read or was not recorded, or it carries
     * crypto-shredded data). The entry's attempt count was bumped; under {@code
     * discardAfterMaxRetries} an entry that crossed {@code maxRetries} was discarded.
     */
    FAILED,
    /**
     * The command bus refused admission (it is shutting down, or its async budget is exhausted).
     * Nothing was attempted and the entry is unchanged.
     */
    ADMISSION_REFUSED,
    /**
     * The replay failed because this replica is behind the stored schema: the command's aggregate
     * holds an event stored at a {@code schema_version} its upcaster chain does not reach ({@link
     * org.streamrune.core.EventSchemaAheadException} in the cause chain), which is what a replica
     * still on the previous release meets during a rolling deployment of an event-schema change.
     * The store refused the load before anything was appended, and the command succeeds on a
     * replica that reads that version, so the failure is not counted: the entry's attempt count is
     * not bumped, so the rollout window can neither exhaust it nor, under {@code
     * discardAfterMaxRetries}, discard it. Only its last attempt time becomes the replay's: the
     * entry moves behind the entries queued after it in the least-recently-active order and is
     * replayed again once the backoff of its next attempt has passed, until a replica that reads
     * the event holds the runner's lease. On the schedule such a replay takes no slot of the poll's
     * batch, so the entries behind it in the page the poll read are replayed in the same poll, and
     * a run of such entries longer than a page delays the entries after it by one poll per page.
     * Every such replay is counted in {@code streamrune.dlq.reader_behind}, and a poll states its
     * own in one line: at WARN when the poll reached the end of a full page with its batch not full
     * while an entry is queued after that page, which the poll did not reach; at INFO otherwise.
     */
    READER_BEHIND,
    /**
     * No command class this release registers answers to the entry's stored command type ({@link
     * CommandTypeRegistry#resolveCommandType}): the command class was renamed without keeping its
     * stored name as a pin or an alias, a replica of an older release replays an entry a newer one
     * stored, or the command was removed. Nothing was executed, and the failure is not the
     * command's, so it is not counted: the entry keeps its attempt count, and only its last attempt
     * time becomes the replay's, as for {@link #READER_BEHIND}; it is replayed again after its
     * backoff and succeeds once a release answers to the name. On the schedule such a replay takes
     * no slot of the poll's batch. Every such replay is counted in {@code
     * streamrune.dlq.unknown_command_type}, tagged by the stored name, and a poll names its unknown
     * names in one {@code WARN} line.
     */
    UNKNOWN_COMMAND_TYPE,
    /**
     * The command bus the runner replays on does not route the entry's command: the entry's stored
     * name resolves, and no decider of the bus answers to the class — read from the bus's deciders
     * before the dispatch on a {@code VirtualThreadCommandBus} or a {@code StreamRune}, and from
     * the dispatch's {@link org.streamrune.core.NoDeciderException} or {@link
     * org.streamrune.core.UnregisteredCommandClassException} for that class over any other bus.
     * Three causes give it: an entry another command bus of the application dead-lettered (a bus of
     * another command root, named by a {@code CommandTypeRegistry} the buses share); a command
     * whose decider this release does not register (an explicit registry that still names a removed
     * command, or one whose decider a later release adds); and, over a decorator bus, a registry
     * given to the runner that names classes the bus behind it does not. Nothing was looked up or
     * executed, and the failure is not the command's, so it is not counted, as for {@link
     * #UNKNOWN_COMMAND_TYPE}: the entry keeps its attempt count, only its last attempt time becomes
     * the replay's, it is never exhausted, nor discarded under {@code discardAfterMaxRetries}, and
     * on the schedule such a replay takes no slot of the poll's batch. A poll names such command
     * types in one {@code WARN} line. An entry of another bus is replayed by a runner on the bus
     * that routes it.
     */
    NOT_ROUTED,
    /**
     * The entry's command ran under an idempotency key and was first received longer ago than the
     * command-inbox retention window, so the inbox might not hold the row that deduplicates the
     * replay against the caller's own retry. An entry can reach that age while its replay waits,
     * for an interceptor or the stream's lock: the bus looks at the age again when the inbox has no
     * row under the key. Nothing was executed and the entry is unchanged. Reconcile: discard the
     * entry when the command's effect is present, otherwise retry it with {@code force}.
     */
    STALE_REPLAY_BLOCKED,
    /**
     * An on-demand retry without {@code force}, under {@code UnkeyedReplay.OPERATOR_ONLY}, of an
     * entry whose replay cannot be deduplicated against a retry its caller may already have made:
     * the command ran without an idempotency key, or the bus has no command inbox — an entry the
     * schedule leaves to an operator. If that retry succeeded, a replay is a second execution.
     * Nothing was executed and the entry is unchanged. Check whether the command's effect is
     * present: discard the entry if it is, retry it with {@code force} if it is not.
     */
    NOT_DEDUPLICATED,
    /** No entry matched the command id. */
    NOT_FOUND,
    /**
     * The replay ended for a cause outside the command, so no attempt is counted:
     *
     * <ul>
     *   <li>the circuit breaker is open;
     *   <li>an interceptor vetoed the command;
     *   <li>the store or the key store was not available: an {@link java.sql.SQLException} that
     *       reports a failure which passes on its own (a lost connection, a rollback or deadlock, a
     *       lack of resources, a lock not granted, a cancelled statement, a timeout), or a {@link
     *       org.streamrune.core.crypto.CryptoOperationException} that is no verdict on the stored
     *       value. A statement the database refuses is counted;
     *   <li>the stored payload has a field or type id this release does not know: a newer release
     *       stored it, or this release dropped it. A field the command class itself writes and does
     *       not read back is counted;
     *   <li>the runner was stopped while the replay ran.
     * </ul>
     *
     * <p>The entry keeps its attempt count. Its last attempt time becomes the replay's, so it moves
     * behind the entries that wait and is replayed again after the backoff of its next attempt; a
     * replay cut short by a stop leaves the entry unchanged and is not measured. On the schedule
     * only a replay that met an outage takes a slot of the poll's batch, because it can last as
     * long as a timeout. Every replay but a stopped one is counted in {@code
     * streamrune.dlq.not_counted} by its cause, and a poll names the causes in one {@code WARN}
     * line.
     */
    NOT_COUNTED
  }

  private final DeadLetterQueue deadLetterQueue;
  private final CommandBus commandBus;
  private final ObjectMapper objectMapper;
  private final DeadLetterRetryPolicy policy;
  private final int batchSize;
  private final CommandTypeRegistry commandTypes;
  private final Clock clock;
  private final SubscriptionLeadership leadership;
  private final StreamRuneMetrics metrics;
  private final Duration inboxRetentionMaxAge;

  /** Whether the window was given, by the runner's builder or the bus; "never pruned" is one. */
  private final boolean inboxWindowKnown;

  private final BackgroundLoop loop;

  /**
   * How many poll intervals one poll cycle may keep draining full batches before it yields to the
   * schedule. Checked between batches, never inside one, and measured on {@link System#nanoTime()}
   * whatever clock the builder was given.
   */
  static final int DRAIN_BUDGET_POLL_INTERVALS = 10;

  /**
   * How often, in consecutive cycles that reach their drain budget, the runner logs it at INFO: on
   * the first such cycle and on every tenth after it; DEBUG otherwise.
   */
  private static final int BUDGET_YIELD_LOG_EVERY = 10;

  /** {@link #DRAIN_BUDGET_POLL_INTERVALS} poll intervals in nanoseconds, saturated. */
  private final long drainBudgetNanos;

  /** The monotonic time the drain budget is measured on: System::nanoTime, or a test's ticker. */
  private final LongSupplier drainTicker;

  /** Consecutive cycles that ended on the drain budget; reset by one that ended otherwise. */
  private final AtomicInteger budgetYieldStreak = new AtomicInteger();

  private final AtomicBoolean keyedReplayUnsupportedWarned = new AtomicBoolean(false);
  private final AtomicBoolean nothingAutomaticWarned = new AtomicBoolean(false);

  // Set false the first time countPending() throws UnsupportedOperationException (a store that does
  // not support counting), so the depth gauge degrades gracefully without retrying every cycle.
  private volatile boolean backlogSamplingSupported = true;
  private volatile boolean awaitingSamplingSupported = true;

  /**
   * A cutoff after every {@code firstAttemptAt} a store can hold: passed to {@link
   * DeadLetterQueue#countAwaitingOperator} to count every keyed entry. Within PostgreSQL's {@code
   * timestamptz} range, unlike {@link Instant#MAX}.
   */
  private static final Instant EVERY_KEYED_ENTRY = Instant.parse("9999-12-31T23:59:59Z");

  private DeadLetterRetryRunner(
      DeadLetterQueue deadLetterQueue,
      CommandBus commandBus,
      ObjectMapper objectMapper,
      DeadLetterRetryPolicy policy,
      Duration pollInterval,
      int batchSize,
      CommandTypeRegistry commandTypes,
      Clock clock,
      SubscriptionLeadership leadership,
      StreamRuneMetrics metrics,
      Duration inboxRetentionMaxAge,
      Duration stopTimeout,
      LongSupplier drainTicker) {
    this.stopTimeout = stopTimeout;
    this.deadLetterQueue = deadLetterQueue;
    this.drainTicker = drainTicker;
    this.drainBudgetNanos = drainBudgetNanos(pollInterval);
    this.commandBus = commandBus;
    this.objectMapper = objectMapper;
    this.policy = policy;
    this.batchSize = batchSize;
    this.commandTypes = commandTypes;
    this.clock = clock;
    this.leadership = Objects.requireNonNull(leadership, "leadership is required");
    this.metrics =
        GuardedMetrics.of(
            Objects.requireNonNull(metrics, METRICS_REQUIRED), "DeadLetterRetryRunner");
    this.inboxWindowKnown = inboxRetentionMaxAge != null;
    // Zero or negative is the inbox retention sweeper's "pruning disabled": no key ever goes stale,
    // so the guard has nothing to protect and is inert — the same normalization as
    // SagaDeadLetterReplayer. Comparing ages against a zero-width window would refuse every keyed
    // replay and teach operators to force routinely.
    this.inboxRetentionMaxAge =
        inboxRetentionMaxAge == null
                || inboxRetentionMaxAge.isZero()
                || inboxRetentionMaxAge.isNegative()
            ? null
            : inboxRetentionMaxAge;
    Duration maxBackoff =
        pollInterval.compareTo(MAX_FAILURE_BACKOFF) > 0 ? pollInterval : MAX_FAILURE_BACKOFF;
    this.loop =
        new BackgroundLoop(
            "DeadLetterRetryRunner",
            "streamrune-dlq-retry",
            "DeadLetterRetryRunner poll thread did not stop",
            this::stopTimeout,
            goesOn ->
                new ResilientPollLoop(
                    "dead-letter-retry", goesOn, () -> pollInterval, pollInterval, maxBackoff),
            new Retrying());
    warnWhenTheBusAnswersByOtherRules();
  }

  /** What the poll thread does: the start-up check, then poll cycles under the lease. */
  private final class Retrying implements BackgroundLoop.Work {

    // Here and not in start(): start() does no storage I/O on the caller's thread.
    @Override
    public void begins() {
      reportUnansweredStoredNames();
    }

    @Override
    public void round(BackgroundLoop.Run run) {
      pollCycle();
    }

    // The leadership renews a held lease for as long as it lives: kept by a dead thread, no other
    // replica would replay dead letters while this one replays none.
    @Override
    public void ended() {
      try {
        leadership.resign(CONSUMER_NAME);
      } catch (RuntimeException resignFailure) {
        LOG.warn(
            "DeadLetterRetryRunner could not resign leadership when its poll thread ended; the lease"
                + " expires at its TTL and another instance replays dead letters from then on",
            resignFailure);
      }
    }

    @Override
    public void closedUnstarted() {
      try {
        leadership.resign(CONSUMER_NAME);
      } catch (RuntimeException resignFailure) {
        LOG.warn(
            "DeadLetterRetryRunner could not resign leadership on close; the lease will expire"
                + " naturally at its TTL",
            resignFailure);
      }
    }
  }

  /**
   * Logs one WARN when the command bus is a {@link VirtualThreadCommandBus} that answers a keyed
   * command failing again under its key by another {@code maxRetries} or another inbox window than
   * this runner replays by. The bus tells such a re-send whether the entry stored for the key is
   * still replayed on the schedule, by its own copy of the two rules ({@code
   * VirtualThreadCommandBus.Builder.deadLetterRetryPolicy}, {@code inboxRetentionMaxAge}): when
   * they differ, a caller can be told to wait for a replay this runner does not make, or to stop
   * for an entry it still replays — the answer's shape, never the command's outcome. A bus without
   * a command inbox runs no keyed command and is not compared. Both windows are compared as
   * normalized, zero or negative being none.
   */
  private void warnWhenTheBusAnswersByOtherRules() {
    if (!(commandBus instanceof VirtualThreadCommandBus bus)
        || !bus.supportsIdempotentExecution()) {
      return;
    }
    int busRetries = bus.deadLetterRetryPolicy().maxRetries();
    Duration busWindow = bus.inboxRetentionMaxAge();
    if (busRetries == policy.maxRetries() && Objects.equals(busWindow, inboxRetentionMaxAge)) {
      return;
    }
    LOG.warn(
        "DeadLetterRetryRunner replays by maxRetries={} and {}, while its command bus answers a"
            + " keyed command that fails again under its key by maxRetries={} and {}: such a"
            + " re-send can be told that its entry is queued for replay while this runner keeps it"
            + " for an operator, or the reverse. Build the bus with"
            + " VirtualThreadCommandBus.Builder.deadLetterRetryPolicy(...) and"
            + " inboxRetentionMaxAge(...) set to this runner's policy and inbox window.",
        policy.maxRetries(),
        describeWindow(inboxRetentionMaxAge),
        busRetries,
        describeWindow(busWindow));
  }

  private static String describeWindow(Duration window) {
    return window == null ? "no inbox window" : "an inbox window of " + window;
  }

  /**
   * Starts the polling loop on a virtual thread. Not idempotent — call exactly once per {@link
   * #close()}. Logs one {@code WARN} when the bus has a command inbox and the runner does not know
   * its retention window ({@link Builder#inboxRetentionMaxAge(Duration)}).
   *
   * <p>After a close() from inside a replayed command, the new thread begins its first cycle once
   * the old one has ended and has given the lease back. A start() that meets a close() from another
   * thread which waits for that command waits for that close() first.
   *
   * @throws IllegalStateException if already started, also while a close() waits for the poll
   *     thread, or if called on the poll thread while another thread closes the runner
   */
  public void start() {
    loop.refuseIfStarted();
    if (!inboxWindowKnown && commandBus.supportsIdempotentExecution()) {
      LOG.warn(
          "DeadLetterRetryRunner does not know the retention window of its bus's command inbox: a"
              + " keyed entry can be replayed after the inbox pruned its key, and a command the"
              + " caller has sent again by then runs twice. Set"
              + " DeadLetterRetryRunner.Builder.inboxRetentionMaxAge(...) to the retentionMaxAge of"
              + " the InboxRetentionSweeper, or to Duration.ZERO when nothing prunes the inbox.");
    }
    loop.start();
  }

  /**
   * Reads the distinct command types the queue holds once ({@link
   * DeadLetterQueue#storedCommandTypes()}) and names, at {@code ERROR}, those no command class this
   * runner's registry knows answers to: their entries cannot be replayed until a release registers
   * the name again, as the class's name or an alias. A queue that does not support the read is
   * skipped with an {@code INFO} line, and any other failure of the check with a {@code WARN},
   * unless a stop or another interrupt of the thread cut it short: the check is advisory and never
   * stops the runner. It runs as the first step of the poll thread.
   */
  void reportUnansweredStoredNames() {
    try {
      reportUnansweredStoredNamesUnguarded();
    } catch (RuntimeException checkFailure) {
      if (stopRequested()) {
        return;
      }
      LOG.warn(
          "The start-up check of the command types stored in the dead letter queue failed: {}",
          LogSanitizer.sanitizeFreeText(String.valueOf(checkFailure.getMessage())));
    }
  }

  private void reportUnansweredStoredNamesUnguarded() {
    Set<String> stored;
    try {
      stored = deadLetterQueue.storedCommandTypes();
    } catch (UnsupportedOperationException _) {
      LOG.info(
          "DeadLetterQueue {} does not list its stored command types; the start-up check of the"
              + " names no registered command answers to is skipped",
          deadLetterQueue.getClass().getName());
      return;
    } catch (RuntimeException readFailure) {
      if (stopRequested()) {
        return;
      }
      LOG.warn(
          "Could not read the command types stored in the dead letter queue for the start-up"
              + " check: {}",
          LogSanitizer.sanitizeFreeText(readFailure.getMessage()));
      return;
    }
    var unanswered =
        stored.stream()
            .filter(name -> commandTypes.resolveCommandType(name).isEmpty())
            .sorted()
            .map(LogSanitizer::sanitizeForLog)
            .toList();
    if (!unanswered.isEmpty()) {
      LOG.error(
          "The dead letter queue holds entries under {} command type{} that no registered command"
              + " answers to: {}. Their replays execute nothing and count no attempt until a"
              + " release answers to the name. If this replica runs an older release than the one"
              + " that stored them (a rolling deployment, a rollback), they replay once a replica"
              + " of that release holds the runner's lease. If a command class was renamed in the"
              + " release that stored nothing under its new name, pin the stored name with"
              + " CommandNames.name(\"<stored name>\", <class>); once a release has stored the new"
              + " name, keep it and add the stored one with CommandNames.alias(\"<stored name>\","
              + " <class>). If another command bus of the application routes the command, a"
              + " DeadLetterRetryRunner on that bus replays them. Only if the command was removed,"
              + " discard its entries (streamrune.dlq.unknown_command_type counts the replays)",
          unanswered.size(),
          unanswered.size() == 1 ? "" : "s",
          unanswered);
    }
  }

  /**
   * Stops the poll thread and waits for it to end; start() may be called again afterwards. The
   * interrupt reaches a replayed command and a read of the queue, while a write that records a
   * replay's outcome is finished first. A command that swallows the interrupt does not hide the
   * stop: no further entry is replayed.
   *
   * <p>The wait ends after the {@linkplain Builder#stopTimeout(Duration) stop timeout} (30 seconds
   * by default), or by an interrupt of the closing thread. Both log a WARN: the replayed command
   * may still be running, and the runner stays started, alive and not restartable until a later
   * close() finds the thread ended. The timeout counts from the first close(); a later one
   * interrupts the thread again and waits for what is left of it, but for one second at least.
   *
   * <p>The poll thread gives the lease back as its last step. After a close() that gave up it
   * therefore keeps the lease until the command has returned, or until the {@link
   * SubscriptionLeadership} itself is closed.
   *
   * <p>Called from inside a replayed command, it asks for the stop and returns at once. The runner
   * then reads as stopped, and a close() from another thread waits for that command to return. A
   * replay on demand ({@link #retry(CommandId)}) is neither interrupted nor waited for.
   */
  @Override
  public void close() {
    loop.close();
  }

  /** Asks for the stop that {@link #close()} asks for, and returns at once; a close() follows. */
  void askToStop() {
    loop.askToStop();
  }

  /** How long a close waits for the work in flight. */
  Duration stopTimeout() {
    return stopTimeout;
  }

  /** Lowers the bound on the wait of {@link #close()}; for the tests of this package. */
  void closeJoinTimeoutMs(long millis) {
    this.stopTimeout = Duration.ofMillis(millis);
  }

  /**
   * Returns whether the polling thread is alive, also after a {@link #close()} that gave up waiting
   * for it.
   *
   * @return {@code true} if the polling thread is alive
   */
  public boolean isRunning() {
    return loop.isAlive();
  }

  /**
   * Returns whether {@link #start()} has been called and no {@link #close()} has seen the polling
   * thread end since (the runner is expected to be running). A close() from inside a replayed
   * command ends this at once. Combined with {@link #isRunning()} this distinguishes a runner that
   * was never started (or was cleanly closed) from one whose poll thread <em>died</em> — {@code
   * isStarted() && !isRunning()} is the dead-relay signal the health check reports DOWN.
   *
   * @return {@code true} from {@link #start()} until {@link #close()}, also when the polling thread
   *     has died
   */
  public boolean isStarted() {
    return loop.isStarted();
  }

  /** What the health check reads of the loop, at one moment. */
  BackgroundLoop.State loopState() {
    return loop.state();
  }

  /**
   * The retry policy this runner was built with.
   *
   * @return the retry policy of this runner
   */
  public DeadLetterRetryPolicy policy() {
    return policy;
  }

  /**
   * The registry this runner resolves a stored command type through: the registry of the command
   * bus it replays on when that bus is a {@link VirtualThreadCommandBus} or a {@link StreamRune},
   * otherwise the one given to {@link Builder#commandTypeRegistry}.
   *
   * @return the registry; never {@code null}
   */
  public CommandTypeRegistry commandTypes() {
    return commandTypes;
  }

  /**
   * The command-inbox retention window the stale-key refusal measures against, or {@code null} when
   * the runner refuses nothing (none was set, or zero or negative — an inbox that is never pruned).
   *
   * @return the command-inbox retention window, or {@code null} when the runner refuses nothing
   */
  public Duration inboxRetentionMaxAge() {
    return inboxRetentionMaxAge;
  }

  /**
   * Package-private for testing — the single-active-consumer coordinator this runner gates its poll
   * on. Defaults to {@link SubscriptionLeadership#NOOP} (always leader) when none is configured.
   */
  SubscriptionLeadership leadership() {
    return leadership;
  }

  /**
   * Number of consecutive poll-cycle failures; {@code 0} when the last cycle succeeded. A non-zero
   * value means the runner is degraded — still running, retrying with backoff.
   *
   * @return the number of poll cycles that failed in a row
   */
  public int consecutiveFailures() {
    return loop.pollLoop().consecutiveFailures();
  }

  /**
   * Runs one write that records a replay's outcome with the interrupt of a stop held back: on a
   * virtual thread the interrupt fails the write, and an entry whose command committed would stay
   * in the queue.
   */
  private void recording(Runnable write) {
    loop.runOfTheCaller().held(write);
  }

  private void updateAttempts(DeadLetterQueue.DeadLetterEntry entry, int attempts) {
    recording(() -> deadLetterQueue.updateAttempts(entry.commandId(), attempts, clock.instant()));
  }

  private void discard(DeadLetterQueue.DeadLetterEntry entry) {
    recording(() -> deadLetterQueue.discard(entry.commandId()));
  }

  /**
   * Retries a single dead-letter entry on demand — e.g. an operator clicking "Retry" in an admin UI
   * — bypassing the per-entry backoff window that the scheduled poll honours. The command is
   * re-dispatched through the bus under {@code DLQ_REPLAY} and the entry's original request
   * context, then discarded on success or have its attempt count bumped on failure, exactly like
   * {@link #pollCycle()}. This is a genuine re-execution, not a discard.
   *
   * <p>Without {@code force} this call refuses exactly the entries the schedule leaves to an
   * operator, leaving them unchanged: under {@link
   * DeadLetterRetryPolicy.UnkeyedReplay#OPERATOR_ONLY}, one whose replay cannot be deduplicated
   * against a retry its caller may already have made — it ran without an idempotency key, or the
   * bus has no command inbox ({@link RetryOutcome#NOT_DEDUPLICATED}) — and, under either policy, a
   * keyed entry older than the inbox retention window ({@link RetryOutcome#STALE_REPLAY_BLOCKED}).
   * Under {@code AUTOMATIC} an unkeyed entry is replayed like on the schedule: the application has
   * accepted that hazard. {@link #retry(CommandId, boolean)} with {@code force} replays either
   * refused kind; the forced replay's WARN names the user bound to the calling thread ({@code
   * unknown} when none). An admin UI asks the operator to confirm that the command's effect is
   * absent before it forces, and the endpoint audits the force.
   *
   * <p><b>The replay never runs as the caller.</b> It executes on a fresh virtual thread, which
   * this method waits for, so it sees exactly what a scheduled replay sees on the poll thread: the
   * context recorded on the entry, or no context at all when the entry recorded none. Nothing the
   * calling thread has bound reaches it — not the operator's {@link StreamRuneContext#CURRENT}
   * request context (user, correlation, trace, baggage, captured authority), not a saga-dispatch
   * marker, not an inheritable thread-local such as a security context propagated to child threads
   * — so the replayed events and audit row never name the operator as the actor of a command they
   * did not issue. An interrupt of the caller does not abandon the replay: the method still waits
   * for its outcome and returns with the interrupt status set.
   *
   * @param commandId the command id of the entry to retry
   * @return what the replay did; {@link RetryOutcome#NOT_FOUND} when no entry matched the id
   * @throws RuntimeException the failure to record the replay's outcome on the entry (a dead letter
   *     store error), rethrown on the calling thread
   */
  public RetryOutcome retry(CommandId commandId) {
    return retry(commandId, false);
  }

  /**
   * {@link #retry(CommandId)}, optionally lifting its two refusals ({@link
   * RetryOutcome#NOT_DEDUPLICATED}, {@link RetryOutcome#STALE_REPLAY_BLOCKED}).
   *
   * <p>{@code force} is the operator's acknowledgement that the inbox cannot deduplicate the
   * replay: the command runs again even if the caller's own retry already produced its effect. Pass
   * it only after checking that the effect is absent; when it is present, discard the entry
   * instead. A forced replay of such an entry is logged at WARN. {@code force} changes nothing
   * else.
   *
   * @param commandId the command id of the entry to retry
   * @param force whether to replay an entry the inbox cannot deduplicate — unkeyed, on a bus
   *     without an inbox, or keyed and older than the inbox retention window
   * @return what the replay did; {@link RetryOutcome#NOT_FOUND} when no entry matched the id
   * @throws RuntimeException the failure to record the replay's outcome on the entry (a dead letter
   *     store error), rethrown on the calling thread
   */
  public RetryOutcome retry(CommandId commandId, boolean force) {
    Optional<DeadLetterQueue.DeadLetterEntry> entry = deadLetterQueue.find(commandId);
    if (entry.isEmpty()) {
      return RetryOutcome.NOT_FOUND;
    }
    // Who forced it, read on the caller's thread for the forced-replay WARN only: the replay itself
    // runs without the caller's context (see the class javadoc), so this never becomes the actor.
    StreamRuneContext.RequestContext caller = StreamRuneContext.capture();
    String forcedBy =
        caller != null && caller.userId() != null ? caller.userId().value() : "unknown";
    return processEntryOffTheCallersThread(entry.get(), force, forcedBy);
  }

  /**
   * Runs {@link #processEntry} on a fresh virtual thread and waits for it. {@link ScopedValue}
   * bindings never cross into a new thread, and the thread is built without inheriting inheritable
   * thread-locals; it keeps the caller's context class loader so application classes resolve as
   * they do for the caller. The wait ignores interrupts, because returning early would report
   * nothing about a replay that is still running; the interrupt status is restored afterwards. A
   * failure escaping {@code processEntry} (the dead letter store refusing the attempt update or the
   * discard) is rethrown here, as it was when the replay ran on the caller's thread.
   *
   * <p>No durable state is added: the entry is the only record, and {@code processEntry} writes it
   * exactly as on the poll path. A crash at any point — before the thread starts, during the
   * command, between the command's commit and the discard — leaves the entry in place, and the
   * rerun replays it under the same idempotency key, which the command inbox collapses into a no-op
   * when the first run had committed.
   */
  private RetryOutcome processEntryOffTheCallersThread(
      DeadLetterQueue.DeadLetterEntry entry, boolean force, String forcedBy) {
    Throwable[] failure = new Throwable[1];
    RetryOutcome[] outcome = new RetryOutcome[1];
    Thread replay =
        Thread.ofVirtual()
            .name("streamrune-dlq-retry-on-demand")
            .inheritInheritableThreadLocals(false)
            .unstarted(
                () -> {
                  try {
                    outcome[0] = processEntry(entry, force, true, forcedBy, null);
                  } catch (RuntimeException | Error e) {
                    failure[0] = e;
                  }
                });
    replay.setContextClassLoader(Thread.currentThread().getContextClassLoader());
    replay.start();
    boolean interrupted = false;
    while (true) {
      try {
        replay.join();
        break;
      } catch (InterruptedException _) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    if (failure[0] instanceof RuntimeException e) {
      throw e;
    }
    if (failure[0] instanceof Error e) {
      throw e;
    }
    return outcome[0];
  }

  /**
   * Runs one poll cycle synchronously: the gauges, the leadership gate, then batch after batch of
   * retryable entries while each comes back full and replayed at least one entry ({@link
   * #processBatch}). Package-private for testing; production code uses {@link #start()}.
   */
  void pollCycle() {
    // Sample observability signals every cycle, on EVERY replica and BEFORE the
    // leadership gate — the DLQ depth is a global read-only count and the degradation gauge is this
    // replica's own liveness, so both must update regardless of who leads.
    sampleObservability();
    // Single-active-consumer gate: only the leader for this name polls and retries. A non-leader
    // returns before reading a single entry — no readRetryable side effects, no execute — so two
    // replicas' staggered polls can never both re-execute the same DLQ command (which, without a
    // CommandInbox, would emit duplicate domain events). With SubscriptionLeadership.NOOP (the
    // single-instance default) tryAcquire always returns a lease, so this is a no-op guard. Its
    // writes are command-inbox idempotent, so no fencing epoch is threaded — the lease gate alone
    // suffices.
    if (leadership.tryAcquire(CONSUMER_NAME).isEmpty()) {
      return;
    }
    // readRetryable filters only by attempts (dlq_attempts < maxRetries) and is
    // batch-bounded, while due-ness (per-entry exponential backoff) is evaluated here in Java. If
    // we read exactly `batchSize` rows, a page full of not-yet-due entries at the head — e.g. the
    // most-attempted, longest-backoff entries under a backlog — would fill the page and starve
    // genuinely-due entries behind them, poll after poll. Over-fetch a wider window (the store
    // orders it least-recently-active first, i.e. most-likely-due first) and process up to
    // `batchSize` entries that are actually DUE, skipping the not-due ones instead of letting them
    // consume the batch budget. This bounds the read while keeping the per-batch retry throughput
    // at batchSize.
    //
    // Only entries whose replay can be deduplicated against the caller's own retry are replayed on
    // the schedule unless the policy says otherwise: a keyed entry on a bus with an inbox. Without
    // an inbox no entry qualifies (a keyed entry would replay unkeyed), so under OPERATOR_ONLY the
    // poll reads nothing at all; with one, the store returns keyed entries only.
    boolean includeUnkeyed =
        policy.unkeyedReplay() == DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC;
    if (!includeUnkeyed && !commandBus.supportsIdempotentExecution()) {
      if (nothingAutomaticWarned.compareAndSet(false, true)) {
        LOG.warn(
            "DeadLetterRetryRunner replays nothing automatically: its CommandBus has no command"
                + " inbox, so no replay can be deduplicated against a retry by the command's"
                + " caller, and the policy leaves such entries to an operator (unkeyedReplay ="
                + " OPERATOR_ONLY). Retry or discard entries by hand, or wire a CommandBus with a"
                + " CommandInbox. This warning is logged once.");
      }
      return;
    }
    long cycleStart = drainTicker.getAsLong();
    Set<CommandId> seen = new HashSet<>();
    int batches = 1;
    boolean budgetReached = false;
    try {
      while (processBatch(includeUnkeyed, seen)) {
        // Between batches: a stop, an interrupt or a lost lease ends the cycle (a local check, not
        // a new acquisition), and so does the drain budget.
        if (stopRequested() || leadership.current(CONSUMER_NAME).isEmpty()) {
          return;
        }
        if (drainTicker.getAsLong() - cycleStart >= drainBudgetNanos) {
          budgetReached = true;
          reportDrainBudgetReached(batches);
          return;
        }
        batches++;
      }
    } finally {
      if (!budgetReached) {
        budgetYieldStreak.set(0);
      }
    }
  }

  /**
   * Reads one page of retryable entries and replays up to {@code batchSize} due ones. Each batch
   * reads the clock again.
   *
   * @param seen the entries replayed earlier in the cycle, skipped here; this batch adds its own
   * @return whether the cycle may read the next batch at once: the batch was full — it replayed
   *     {@code batchSize} entries, or its page came back full with an entry queued after it — and
   *     at least one of its replays succeeded
   */
  private boolean processBatch(boolean includeUnkeyed, Set<CommandId> seen) {
    int fetchLimit = overfetchLimit(batchSize);
    Instant now = clock.instant();
    // The store leaves keyed entries past the inbox window out of the page too (the same boundary
    // as isStaleKeyedReplay and the awaiting-operator gauge): never touched, they would keep the
    // head of the least-recently-active order and, a page's worth of them, hide every fresh keyed
    // entry behind them. The in-loop check below still skips any a store returns anyway.
    Instant keyedCutoff = staleKeyedCutoff(now);
    // One row beyond the page, read only to learn whether an entry is queued after it; the poll
    // never replays that row (the next poll reads it in its own page). Saturating, like the page.
    int readLimit = fetchLimit == Integer.MAX_VALUE ? fetchLimit : fetchLimit + 1;
    var read =
        deadLetterQueue.readRetryable(policy.maxRetries(), readLimit, includeUnkeyed, keyedCutoff);
    boolean queuedAfterThePage = read.size() > fetchLimit;
    var entries = queuedAfterThePage ? read.subList(0, fetchLimit) : read;
    var readerBehind = new ReaderBehindTally();
    BatchTally tally = replayDueEntries(entries, includeUnkeyed, now, seen, readerBehind);
    reportReaderBehind(readerBehind, tally, queuedAfterThePage, fetchLimit);
    reportUnknownCommandTypes(readerBehind);
    reportNotRoutedCommandTypes(readerBehind);
    reportNotCounted(readerBehind);
    reportStaleSkipped(tally.staleSkipped);
    boolean full = (tally.stoppedEarly && tally.processed >= batchSize) || queuedAfterThePage;
    return full && tally.replayed > 0;
  }

  /** What one batch's walk of its page did, for the batch's summary lines and its verdict. */
  private static final class BatchTally {
    /** The entries that took a slot of the batch. */
    private int processed;

    /** The replays that succeeded. */
    private int replayed;

    /** The keyed entries skipped as past the inbox window. */
    private int staleSkipped;

    /**
     * Whether the walk stopped before the end of the page: the batch is full, leadership moved, or
     * the runner is stopping.
     */
    private boolean stoppedEarly;
  }

  /**
   * Replays the due entries of a page, in order, until the batch is full or leadership moves.
   *
   * @param seen the entries replayed earlier in the cycle, skipped here; this batch adds its own
   */
  private BatchTally replayDueEntries(
      List<DeadLetterQueue.DeadLetterEntry> entries,
      boolean includeUnkeyed,
      Instant now,
      Set<CommandId> seen,
      ReaderBehindTally readerBehind) {
    var tally = new BatchTally();
    for (var entry : entries) {
      if (tally.processed >= batchSize || stopRequested() || lostLeadershipMidBatch()) {
        tally.stoppedEarly = true;
        break;
      }
      if (!isReplayableInThisBatch(entry, includeUnkeyed, now, seen, tally)) {
        continue;
      }
      RetryOutcome outcome = processEntry(entry, false, false, null, readerBehind);
      if (outcome == RetryOutcome.REPLAYED) {
        tally.replayed++;
      }
      if (outcome == RetryOutcome.READER_BEHIND
          || outcome == RetryOutcome.UNKNOWN_COMMAND_TYPE
          || outcome == RetryOutcome.NOT_ROUTED
          || (outcome == RetryOutcome.NOT_COUNTED && !readerBehind.lastMetAnOutage())) {
        // A replay that answers READER_BEHIND takes no slot of the batch: nothing was attempted
        // against the command, and counted, a batch's worth of such entries at the head of the
        // page would hold back the entries behind them in it. The page is over-fetched, so the
        // poll reaches those entries in the same cycle; the entry itself moves behind the entries
        // queued after the page (processEntry records the replay's time). An admission refusal
        // keeps its slot: the bus is closing or saturated, and the next entry would meet the same
        // refusal. A veto, an open circuit and a payload of a newer release cost no more than
        // that. An outage keeps its slot: each such replay can last a connection timeout, and a
        // batch bounds how many of them one poll waits for. Summarized once below, with what the
        // replica lacks.
        continue;
      }
      tally.processed++;
    }
    return tally;
  }

  /**
   * Whether this replica stopped being the leader since the batch began, logged at {@code WARN}.
   *
   * <p>The cycle's gate checks leadership ONCE per batch and discards the acquired lease. A batch
   * that outlives this replica's lease TTL (e.g. paused by GC between the acquire and here) must
   * not keep processing entries oblivious to a fresh leader having already taken over — re-check
   * before EACH entry (SubscriptionLeadership#current is a local check, not a re-acquisition round
   * trip per its contract) and stop the moment this replica is not the leader, leaving the rest of
   * the batch for whoever is.
   */
  private boolean lostLeadershipMidBatch() {
    if (leadership.current(CONSUMER_NAME).isEmpty()) {
      LOG.warn(
          "Lost leadership for '{}' mid-batch; stopping before processing the remaining entries"
              + " this cycle",
          CONSUMER_NAME);
      return true;
    }
    return false;
  }

  /**
   * Whether the schedule replays {@code entry} in this batch; a stale keyed entry it skips is
   * counted on {@code tally}, and an entry it replays is added to {@code seen}.
   */
  private boolean isReplayableInThisBatch(
      DeadLetterQueue.DeadLetterEntry entry,
      boolean includeUnkeyed,
      Instant now,
      Set<CommandId> seen,
      BatchTally tally) {
    if (!includeUnkeyed && !isDeduplicatedAgainstCaller(entry)) {
      // The store was asked for keyed entries only; one that returns others anyway must not have
      // them replayed on the schedule. Skipped without a write, so it stays for an operator.
      return false;
    }
    if (isStaleKeyedReplay(entry, now)) {
      // Past the inbox window: never replayed on the schedule, however long it waits. Skipped
      // like a not-due entry — no write, no batch slot — so fresh keyed entries behind it are
      // replayed; it is counted in streamrune.dlq.awaiting_operator and summarized once by
      // reportStaleSkipped.
      tally.staleSkipped++;
      return false;
    }
    if (!isDue(entry, now)) {
      return false;
    }
    // Replayed earlier in this cycle and due again at once (a zero or near-zero backoff): not
    // twice in one cycle, so the drain never walks an entry up its retry ladder back to back.
    return seen.add(entry.commandId());
  }

  /** Summarizes, once per batch, the replays that answered that this replica is behind. */
  private void reportReaderBehind(
      ReaderBehindTally readerBehind,
      BatchTally tally,
      boolean queuedAfterThePage,
      int fetchLimit) {
    int behind = readerBehind.replays();
    if (behind <= 0) {
      return;
    }
    // The poll reached the end of a full page with its batch not full while an entry is queued
    // after the page: that entry may be due and was not reached. The entries behind the stored
    // schema have moved behind it, so a later poll reaches it; until then it waits, which an
    // operator sees. A full page with nothing after it held nothing back.
    boolean pageExhausted =
        !tally.stoppedEarly && queuedAfterThePage && tally.processed < batchSize;
    LOG.atLevel(pageExhausted ? Level.WARN : Level.INFO)
        .log(
            "{} DLQ entr{} of this cycle's page {} not replayed: this replica is behind the"
                + " stored schema of {} aggregate{} (a newer release stored an event at a schema"
                + " version this replica's upcaster chain does not reach: {}), command type{} {}."
                + " No attempt is counted; each is replayed again after its backoff, and the"
                + " replay succeeds on a replica that reads the stored version"
                + " (streamrune.dlq.reader_behind counts them; DEBUG names each).{}",
            behind,
            behind == 1 ? "y" : "ies",
            behind == 1 ? "was" : "were",
            behind == 1 ? "its" : "their",
            behind == 1 ? "" : "s",
            readerBehind.schemas(),
            readerBehind.commandTypeCount() == 1 ? "" : "s",
            readerBehind.commandTypes(),
            pageExhausted
                ? " The poll reached the end of its full page of "
                    + fetchLimit
                    + " entries with "
                    + tally.processed
                    + " of its batch of "
                    + batchSize
                    + " replayed, and at least one entry queued after the page was not reached"
                    + " this poll; the entries behind the stored schema move behind the entries"
                    + " queued after them, so a later poll reaches those."
                : "");
  }

  /** Names, once per batch, the stored command types no registered command answered to. */
  private void reportUnknownCommandTypes(ReaderBehindTally tally) {
    int unknown = tally.unknownReplays();
    if (unknown <= 0) {
      return;
    }
    LOG.warn(
        "{} DLQ entr{} of this cycle's page {} not replayed: no registered command answers to"
            + " the stored command type{} {}. No attempt is counted; each is replayed again after"
            + " its backoff. A replica of an older release than the one that stored them replays"
            + " them once a replica of that release holds the lease; a renamed command answers to"
            + " its stored name through a pin (CommandNames.name) in the release that renames it,"
            + " or an alias (CommandNames.alias) once a release has stored the new name"
            + " (streamrune.dlq.unknown_command_type counts them).",
        unknown,
        unknown == 1 ? "y" : "ies",
        unknown == 1 ? "was" : "were",
        tally.unknownCommandTypeCount() == 1 ? "" : "s",
        tally.unknownCommandTypes());
  }

  /** Names, once per batch, the command types the bus of this runner does not route. */
  private void reportNotRoutedCommandTypes(ReaderBehindTally tally) {
    int notRouted = tally.notRoutedReplays();
    if (notRouted <= 0) {
      return;
    }
    LOG.warn(
        "{} DLQ entr{} of this cycle's page {} not replayed: the command bus of this runner does"
            + " not route the command type{} {}. No attempt is counted; each is replayed again after"
            + " its backoff. An entry another command bus of the application dead-lettered is"
            + " replayed by a DeadLetterRetryRunner on that bus; a command whose decider this release"
            + " does not register replays once a release registers it; over a decorator bus, the"
            + " registry given to the runner names a class the bus behind it does not.",
        notRouted,
        notRouted == 1 ? "y" : "ies",
        notRouted == 1 ? "was" : "were",
        tally.notRoutedCommandTypeCount() == 1 ? "" : "s",
        tally.notRoutedCommandTypes());
  }

  /** Names, once per batch, why replays ended without counting an attempt. */
  private void reportNotCounted(ReaderBehindTally tally) {
    int notCounted = tally.notCountedReplays();
    if (notCounted <= 0) {
      return;
    }
    LOG.warn(
        "{} DLQ replay{} of this cycle's page ended for a cause outside the command: {}. Command"
            + " type{} {}. No attempt is counted; each entry is replayed again after its backoff"
            + " until the cause is over (streamrune.dlq.not_counted counts the replays). Last cause:"
            + " {}",
        notCounted,
        notCounted == 1 ? "" : "s",
        tally.notCountedCauses(),
        tally.notCountedCommandTypeCount() == 1 ? "" : "s",
        tally.notCountedCommandTypes(),
        tally.lastNotCountedDetail());
  }

  /** Summarizes, once per batch, the keyed entries skipped as past the inbox window. */
  private void reportStaleSkipped(int staleSkipped) {
    if (staleSkipped > 0) {
      LOG.warn(
          "{} keyed DLQ entr{} of this cycle's page {} first received longer ago than the"
              + " command-inbox retention window ({}): the inbox might not deduplicate a replay,"
              + " so the schedule does not replay {}. Each awaits an operator — discard it if its"
              + " effect is present, otherwise retry it with force (streamrune.dlq.awaiting_operator"
              + " counts them).",
          staleSkipped,
          staleSkipped == 1 ? "y" : "ies",
          staleSkipped == 1 ? "was" : "were",
          inboxRetentionMaxAge,
          staleSkipped == 1 ? "it" : "them");
    }
  }

  /**
   * Whether a {@link #close()} has asked the poll thread to stop, when that is the calling thread,
   * or the calling thread is interrupted.
   */
  private boolean stopRequested() {
    return loop.runOfTheCaller().stopRequested();
  }

  /**
   * Logs a cycle that drained full batches until its budget: at INFO on the first of a streak of
   * such cycles and on every {@value #BUDGET_YIELD_LOG_EVERY}th, so a runner that cannot keep up is
   * visible in the logs as well as in {@code streamrune.dlq.pending}.
   */
  private void reportDrainBudgetReached(int batches) {
    int streak = budgetYieldStreak.incrementAndGet();
    if (streak == 1 || streak % BUDGET_YIELD_LOG_EVERY == 0) {
      LOG.info(
          "DeadLetterRetryRunner is draining a backlog at its full rate: {} consecutive poll"
              + " cycle(s) reached the drain budget of {} poll intervals ({} full batches this"
              + " cycle); the gauges are sampled once per cycle",
          streak,
          DRAIN_BUDGET_POLL_INTERVALS,
          batches);
    } else {
      LOG.debug(
          "DeadLetterRetryRunner drained {} full batches and reached its drain budget ({}"
              + " consecutive cycles); yielding to the schedule",
          batches,
          streak);
    }
  }

  /**
   * {@link #DRAIN_BUDGET_POLL_INTERVALS} times {@code pollInterval} in nanoseconds, or {@link
   * Long#MAX_VALUE} when the product does not fit.
   */
  private static long drainBudgetNanos(Duration pollInterval) {
    try {
      return pollInterval.multipliedBy(DRAIN_BUDGET_POLL_INTERVALS).toNanos();
    } catch (ArithmeticException _) {
      return Long.MAX_VALUE;
    }
  }

  /**
   * Reports the command DLQ depth gauge ({@code streamrune.dlq.pending}) and this runner's
   * degradation gauge ({@code streamrune.dlq.retry.consecutive_failures}) each poll cycle — the
   * command-path analog of {@code OutboxPoller.sampleBacklog}. Skipped entirely when no metrics are
   * wired, and the depth sample is disabled after the first {@link UnsupportedOperationException}
   * from a store that does not support {@link DeadLetterQueue#countPending()}. A transient count
   * failure is logged and swallowed so it never kills the retry cycle; the degradation gauge (from
   * the resilient poll loop) still reflects it.
   */
  private void sampleObservability() {
    if (metrics == StreamRuneMetrics.NOOP) {
      return;
    }
    // The metrics are guarded: a throwing backend must not abort the cycle.
    metrics.recordDlqRetryDegradation(consecutiveFailures());
    sampleAwaitingOperator();
    if (!backlogSamplingSupported) {
      return;
    }
    try {
      metrics.recordDlqBacklog(deadLetterQueue.countPending());
    } catch (UnsupportedOperationException _) {
      backlogSamplingSupported = false;
      LOG.debug(
          "DeadLetterQueue {} does not support countPending(); command DLQ depth gauge disabled",
          deadLetterQueue.getClass().getSimpleName());
    } catch (RuntimeException e) {
      // A transient count failure must not abort the retry cycle — the gauge simply holds its last
      // value this cycle; the degradation gauge above still surfaces sustained trouble.
      LOG.warn(
          "Failed to sample command DLQ depth this cycle: {}",
          LogSanitizer.sanitizeFreeText(e.getMessage()));
    }
  }

  /**
   * Reports {@code streamrune.dlq.awaiting_operator}: the entries the schedule will never replay
   * and that are not exhausted. Which entries those are follows the same rules as {@link
   * #pollCycle()}: under {@code OPERATOR_ONLY} every unkeyed entry — and, on a bus without a
   * command inbox, every keyed one too — and, with an inbox window, every keyed entry first
   * received before {@code now - window} ({@link #isStaleKeyedReplay}). Degrades like the depth
   * gauge: a store without {@link DeadLetterQueue#countAwaitingOperator} disables the sample after
   * its first {@link UnsupportedOperationException}, and a transient failure is logged and
   * swallowed.
   */
  private void sampleAwaitingOperator() {
    if (!awaitingSamplingSupported) {
      return;
    }
    boolean operatorOnly =
        policy.unkeyedReplay() == DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY;
    boolean inbox = commandBus.supportsIdempotentExecution();
    Instant keyedBefore;
    if (!inbox) {
      // Without an inbox no replay is deduplicated: under OPERATOR_ONLY every keyed entry waits
      // too; under AUTOMATIC every entry is replayed and none waits.
      keyedBefore = operatorOnly ? EVERY_KEYED_ENTRY : null;
    } else {
      keyedBefore = staleKeyedCutoff(clock.instant());
    }
    if (!operatorOnly && keyedBefore == null) {
      metrics.recordDlqAwaitingOperator(0);
      return;
    }
    try {
      long awaiting =
          deadLetterQueue.countAwaitingOperator(policy.maxRetries(), operatorOnly, keyedBefore);
      metrics.recordDlqAwaitingOperator(awaiting);
    } catch (UnsupportedOperationException _) {
      awaitingSamplingSupported = false;
      LOG.debug(
          "DeadLetterQueue {} does not support countAwaitingOperator(); the"
              + " streamrune.dlq.awaiting_operator gauge is disabled",
          deadLetterQueue.getClass().getSimpleName());
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to sample the command DLQ entries awaiting an operator this cycle: {}",
          LogSanitizer.sanitizeFreeText(e.getMessage()));
    }
  }

  /**
   * The number of retry-eligible rows to over-fetch so a page of not-yet-due entries at the head
   * cannot hide due entries behind them. {@code batchSize * RETRYABLE_OVERFETCH_ FACTOR},
   * saturating at {@link Integer#MAX_VALUE} rather than overflowing.
   */
  private static int overfetchLimit(int batchSize) {
    long limit = (long) batchSize * RETRYABLE_OVERFETCH_FACTOR;
    return (int) Math.min(limit, Integer.MAX_VALUE);
  }

  /**
   * Returns whether the entry's per-entry backoff window has elapsed. The first retry is due {@code
   * delayForAttempt(1)} after the entry was published; each subsequent retry is due {@code
   * delayForAttempt(dlqAttempts + 1)} after the previous attempt. The policy's delay carries
   * jitter, so entries that failed together drift apart instead of retrying in lockstep.
   */
  private boolean isDue(DeadLetterQueue.DeadLetterEntry entry, Instant now) {
    Instant lastActivity =
        entry.lastAttemptAt() != null ? entry.lastAttemptAt() : entry.publishedAt();
    Duration backoff = policy.delayForAttempt(entry.dlqAttempts() + 1);
    return !now.isBefore(lastActivity.plus(backoff));
  }

  /**
   * The key of a replay whose command ran without one: {@code dlq-replay:<commandId>}. A command id
   * is bounded in code points and a key in UTF-16 units, so an id of more than 250 supplementary
   * characters does not fit. Its key is {@code dlq-replay:<SHA-256 of the id>:<start of the id>}.
   * That is no other id's plain key: it has at least 293 characters, where a plain one has at most
   * 266.
   */
  static IdempotencyKey replayKey(CommandId commandId) {
    String id = commandId.value();
    if (REPLAY_KEY_PREFIX.length() + id.length() <= LONGEST_KEY) {
      return new IdempotencyKey(REPLAY_KEY_PREFIX + id);
    }
    String start = REPLAY_KEY_PREFIX + sha256(id) + ":";
    int end = LONGEST_KEY - start.length();
    if (Character.isHighSurrogate(id.charAt(end - 1))) {
      end--;
    }
    return new IdempotencyKey(start + id.substring(0, end));
  }

  private static String sha256(String text) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("every Java platform has SHA-256", e);
    }
  }

  /**
   * Replays one entry and reports what happened.
   *
   * @param force whether to lift the two on-demand refusals (operator path only; the schedule never
   *     forces)
   * @param onDemand whether an operator's {@link #retry} triggered the replay, for the log lines
   * @param readerBehind where a scheduled replay that answers {@link RetryOutcome#READER_BEHIND}
   *     records what the replica lacks, for the poll's summary line; {@code null} on demand
   */
  private RetryOutcome processEntry(
      DeadLetterQueue.DeadLetterEntry entry,
      boolean force,
      boolean onDemand,
      String forcedBy,
      ReaderBehindTally readerBehind) {
    // A stored name no registered command answers to executes nothing, so it is answered first:
    // after the refusals, a forced replay would announce a run that does not happen.
    Optional<Class<?>> commandClass = commandTypes.resolveCommandType(entry.commandType());
    if (commandClass.isEmpty()) {
      return unknownCommandTypeOutcome(entry, onDemand, readerBehind);
    }
    // A command the bus names and does not route executes nothing either: answered before the
    // dispatch, so the bus counts no failed command and no duration for it on every backoff cycle.
    if (!routedByTheBus(commandClass.get())) {
      return notRoutedOutcome(entry, onDemand, readerBehind);
    }
    // Then: a stale keyed entry must not reach the bus, and the refusal leaves the entry exactly as
    // it was (no attempt bump — the entry has not failed, it cannot be replayed safely), so a crash
    // at any point here converges trivially: the rerun refuses again.
    RetryOutcome refused = refusalOf(entry, force, onDemand, forcedBy);
    if (refused != null) {
      return refused;
    }
    Command command;
    try {
      command = readCommand(entry, commandClass.get());
    } catch (Exception e) {
      NotCounted outside = isOutage(e) ? NotCounted.OUTAGE : unknownInThisRelease(e);
      if (outside != null) {
        return notCountedOutcome(entry, outside, e.getMessage(), onDemand, readerBehind);
      }
      recordFailedAttempt(entry, e);
      return RetryOutcome.FAILED;
    }
    if (!isReplayable(entry, command)) {
      return RetryOutcome.FAILED;
    }
    CommandBus.CommandResult result;
    try {
      result = replay(entry, command, force);
    } catch (Exception e) {
      if (ReplayOutlivedItsKeyException.isCauseOf(e)) {
        // The entry went stale while its replay waited. The bus executed nothing, so this is the
        // refusal from above, a little later: no attempt is counted and the entry stays as it was.
        return staleReplayRefusal(entry, false, null);
      }
      if (notRoutedHere(e, command.getClass())) {
        return notRoutedOutcome(entry, onDemand, readerBehind);
      }
      return outcomeOfAFailedReplay(entry, e, onDemand, readerBehind);
    }
    // executeCounted RETURNS (never throws) a VETOED CommandResult when a
    // user CommandInterceptor's before() returns false (maintenance mode / tenant-suspended /
    // kill-switch / rate-limit — a supported feature). A veto is a REJECTION: the command never ran
    // and produced no events. Discarding the entry here (discardAfterSuccess) would silently drop a
    // legitimate business operation and log "DLQ retry succeeded". Counting it would exhaust the
    // entry for a gate that says nothing about the command, so the entry is kept uncounted. A
    // NONE (the command actually executed) or IDEMPOTENT_REPLAY (a success whose events were
    // already persisted by the original keyed execution) result is a genuine success and still
    // falls through to discardAfterSuccess.
    if (result != null && result.vetoed()) {
      return notCountedOutcome(
          entry,
          NotCounted.VETOED,
          "vetoed by interceptor '" + result.shortCircuitedBy() + "'",
          onDemand,
          readerBehind);
    }
    discardAfterSuccess(entry);
    return RetryOutcome.REPLAYED;
  }

  /**
   * The refusal of a replay that needs a force it was not given, or {@code null} when the replay
   * proceeds; a forced replay that would have been refused is logged. A refusal writes nothing.
   */
  private RetryOutcome refusalOf(
      DeadLetterQueue.DeadLetterEntry entry, boolean force, boolean onDemand, String forcedBy) {
    if (isStaleKeyedReplay(entry, clock.instant())) {
      return staleReplayRefusal(entry, force, forcedBy);
    }
    if (onDemand && leftToAnOperator(entry)) {
      // Nothing pairs this replay with a retry its caller may already have made: no idempotency
      // key, or no command inbox to look it up in — and the policy keeps such entries off the
      // schedule for that reason. The operator cannot see from here whether that retry happened
      // either, so the replay waits for an explicit force, exactly like a stale key. Under
      // AUTOMATIC the application has accepted that hazard and the schedule replays the entry
      // anyway, so an operator's retry of it is not refused. The refusal writes nothing (a rerun
      // refuses again).
      return notDeduplicatedRefusal(entry, force, forcedBy);
    }
    return null;
  }

  /**
   * The refusal of a stale keyed entry's replay without force, or {@code null} for a forced one,
   * which is logged.
   */
  private RetryOutcome staleReplayRefusal(
      DeadLetterQueue.DeadLetterEntry entry, boolean force, String forcedBy) {
    if (!force) {
      LOG.warn(
          "Refusing to replay DLQ entry {} ({}): its command ran under an idempotency key and"
              + " was first received at {}, longer ago than the command-inbox retention window"
              + " ({}). The inbox may already have pruned the row that deduplicates this replay"
              + " against the caller's own retry, so replaying could execute the command a second"
              + " time. Check whether its effect is present: if it is, discard the entry; if it"
              + " is not, retry it with force.",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType(),
          entry.firstAttemptAt(),
          inboxRetentionMaxAge);
      metrics.recordDeadLetterStaleReplayBlocked(entry.commandType());
      return RetryOutcome.STALE_REPLAY_BLOCKED;
    }
    LOG.warn(
        "Forced replay of DLQ entry {} ({}) by {}, first received at {}, older than the"
            + " command-inbox retention window ({}): the inbox might not deduplicate it, so"
            + " the command runs again even if its caller's own retry already produced its"
            + " effect.",
        LogSanitizer.sanitizeForLog(entry.commandId().value()),
        entry.commandType(),
        LogSanitizer.sanitizeForLog(forcedBy),
        entry.firstAttemptAt(),
        inboxRetentionMaxAge);
    return null;
  }

  /**
   * The refusal of an on-demand replay nothing deduplicates against its caller's retry, without
   * force, or {@code null} for a forced one, which is logged.
   */
  private RetryOutcome notDeduplicatedRefusal(
      DeadLetterQueue.DeadLetterEntry entry, boolean force, String forcedBy) {
    if (!force) {
      String why =
          commandBus.supportsIdempotentExecution()
              ? "the command ran without an idempotency key"
              : "the command bus has no command inbox";
      LOG.warn(
          "Refusing to replay DLQ entry {} ({}) on demand without force: {}, so a replay cannot be"
              + " deduplicated against a retry its caller may already have made — if that retry"
              + " succeeded, the replay executes the command a second time. Check whether its"
              + " effect is present: if it is, discard the entry; if it is not, retry it with"
              + " force.",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType(),
          why);
      return RetryOutcome.NOT_DEDUPLICATED;
    }
    LOG.warn(
        "Forced replay of DLQ entry {} ({}) by {} that cannot be deduplicated against its"
            + " caller's own retry: the command runs again even if that retry already produced"
            + " its effect.",
        LogSanitizer.sanitizeForLog(entry.commandId().value()),
        entry.commandType(),
        LogSanitizer.sanitizeForLog(forcedBy));
    return null;
  }

  /** The command {@code entry} holds as {@code commandClass}; {@code null} for a JSON null. */
  private Command readCommand(DeadLetterQueue.DeadLetterEntry entry, Class<?> commandClass)
      throws JsonProcessingException {
    return (Command) objectMapper.readValue(entry.commandPayload(), commandClass);
  }

  /**
   * Whether {@code command} can be handed to the bus: its payload was recorded, and it carries no
   * crypto-shredded field and can be checked for one. Otherwise that failed attempt is recorded.
   */
  private boolean isReplayable(DeadLetterQueue.DeadLetterEntry entry, Command command) {
    if (command == null) {
      // The bus records a command it could not serialize, or whose JSON no queue can store, as
      // metadata only (a JSON null payload); its error message says which. There is nothing to
      // replay; age the entry like any other unreplayable one so it cannot hold a slot of the
      // oldest-first batch forever.
      LOG.warn(
          "DLQ entry {} ({}) was recorded metadata only — no payload was recorded when it was"
              + " dead-lettered; its error message says why — and cannot be replayed",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType());
      recordFailedAttempt(
          entry, new IllegalStateException("No payload recorded (metadata-only entry)"));
      return false;
    }
    return !carriesRedactedPii(entry, command);
  }

  /**
   * Whether {@code command} carries a crypto-shredded field, or cannot be checked for one; either
   * way that failed attempt is recorded and the command must not reach the bus.
   */
  private boolean carriesRedactedPii(DeadLetterQueue.DeadLetterEntry entry, Command command) {
    boolean redacted;
    try {
      redacted = isRedacted(command);
    } catch (UnverifiableRedactionException e) {
      // A record component or field that is, or can lead to, an @Encrypted
      // field could not be read, so the scan cannot rule out a crypto-shredded "[REDACTED]" value.
      // Treating that as "not redacted" is the GDPR fail-open this check exists to prevent, so the
      // command must not reach the bus. Still a failed attempt: the entry ages toward exhaustion
      // per policy like any other entry that cannot be replayed. No new write: this is the existing
      // failed-attempt path. Convergence does not rest on the scan being deterministic (a user
      // record accessor need not be): on every run, the command is dispatched only if the scan
      // completes without finding the marker, and a crash before updateAttempts leaves the row
      // unchanged for a rerun that applies the same rule.
      LOG.warn(
          "DLQ entry {} ({}) cannot be checked for crypto-shredded PII — {}. Not replaying it.",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType(),
          LogSanitizer.sanitizeFreeText(e.getMessage()));
      recordFailedAttempt(entry, e);
      return true;
    }
    if (redacted) {
      // The subject was forgotten (crypto-shredded) while this entry sat in the DLQ:
      // CryptoShreddingModule decrypted the @Encrypted field to CryptoShreddingModule.REDACTED
      // instead of throwing (replay of past data must keep working). Executing the command now
      // would run business logic against the literal string "[REDACTED]" in place of the erased
      // PII, silently corrupting domain state — so it must never reach the command bus. Still a
      // failed attempt (ages toward discard-per-policy like any other permanently unresolvable
      // entry), never a silent, forever-retried ghost.
      LOG.warn(
          "DLQ entry {} ({}) carries an @Encrypted field redacted by crypto-shredding — the"
              + " subject was forgotten while this command was queued for retry. Discarding the"
              + " replay attempt instead of executing a command with redacted PII.",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType());
      recordFailedAttempt(
          entry,
          new IllegalStateException(
              "Command carries a crypto-shredded (forgotten-subject) field and cannot be"
                  + " faithfully replayed: "
                  + entry.commandType()));
      return true;
    }
    return false;
  }

  /** Replays {@code command} on the bus under the entry's key and request context. */
  private CommandBus.CommandResult replay(
      DeadLetterQueue.DeadLetterEntry entry, Command command, boolean force) {
    // Holds the replay's CommandResult so processEntry can inspect the outcome (VETOED vs
    // NONE/IDEMPOTENT_REPLAY) after the scoped-value carrier.run() returns.
    CommandBus.CommandResult[] replayResult = new CommandBus.CommandResult[1];
    // Replay under the ORIGINAL client key when the entry carries one (a command that ran via
    // execute(command, IdempotencyKey)). The original key is the single
    // dedup identity that reconciles BOTH a cross-instance duplicate DLQ replay AND the client's
    // own at-least-once redelivery of the same command — both short-circuit at the same
    // CommandInbox row, so the events are produced exactly once. Replaying under a synthetic key
    // instead would let the client's redelivery (under the original key) miss the inbox and
    // re-execute the handler, duplicating the committed domain events.
    //
    // Fall back to a deterministic key derived from the commandId only when the command ran
    // unkeyed (no original key persisted): the FOR UPDATE SKIP LOCKED claim on a DLQ entry is
    // released before execute() runs, so two instances (or two poll cycles) can both pick up the
    // same entry; presenting this key still lets the CommandInbox collapse a cross-instance
    // duplicate replay into a no-op hit instead of a second real execution.
    IdempotencyKey key =
        entry.idempotencyKey() != null
            ? entry.idempotencyKey()
            // Derived from the STORED command id, so built through the decode door (the
            // canonical constructor), not the ingress factory that refuses control characters.
            : replayKey(entry.commandId());
    // DLQ_REPLAY tells the bus this execution IS a DLQ retry — a failure must not be
    // re-published as a fresh DLQ entry (retry storm); attempts are tracked on this entry.
    ScopedValue.Carrier carrier =
        ScopedValue.where(VirtualThreadCommandBus.DLQ_REPLAY, Boolean.TRUE);
    // The replayed command, its entry's stream and the replay's key. The bus tells by them the
    // replayed command from every command it dispatches while it runs: only the replayed one is
    // exempt from a second dead-letter entry and may run under the dlq-replay system principal,
    // and only it is refused when it targets another stream than the entry (a name reused for
    // another class, or pinned on the wrong one, cannot replay one aggregate's command against
    // another).
    carrier =
        carrier.where(
            VirtualThreadCommandBus.DLQ_REPLAY_ENTRY,
            new VirtualThreadCommandBus.ReplayedEntry(
                command,
                entry.streamId(),
                key,
                false,
                // Asked by the bus when the inbox has no row under the key. The check before the
                // dispatch is over by then, and the inbox may have pruned the row since.
                () -> !force && isStaleKeyedReplay(entry, clock.instant())));
    // Rebind the original request context persisted on the entry. Without it the replay runs
    // anonymous: events lose correlation and fail-closed authorization rejects @RequireRole
    // commands that originally passed. A context is bound only when the entry carries a
    // correlation id (RequestContext requires one); an entry for a command that ran without a
    // bound context replays unbound. That holds for retry() too: it runs this method on a fresh
    // thread, so the caller's own binding is never there to inherit.
    RequestContext replayContext = replayContextFrom(entry);
    if (replayContext != null) {
      carrier = carrier.where(StreamRuneContext.CURRENT, replayContext);
    }
    // Capture the replay's CommandResult so a VETO (a rejection — handled in processEntry) is not
    // misread as a
    // successful retry. run() cannot return a value out of the scoped-value scope, so a
    // one-element holder carries it out.
    carrier.run(() -> replayResult[0] = executeReplay(command, key));
    return replayResult[0];
  }

  /** Why a replay that ended without an answer of the command counts no attempt. */
  private enum NotCounted {
    CIRCUIT_OPEN("circuit_open", "the circuit breaker is open"),
    VETOED("vetoed", "vetoed by an interceptor"),
    OUTAGE("outage", "the store or the key store is not available"),
    UNKNOWN_PAYLOAD("payload", "the payload has a field or type this release does not know");

    /** The {@code reason} tag of {@code streamrune.dlq.not_counted}. */
    private final String reason;

    private final String description;

    NotCounted(String reason, String description) {
      this.reason = reason;
      this.description = description;
    }
  }

  /** How deep a failure's cause chain is read for the evidence that counts no attempt. */
  private static final int MAX_EVIDENCE_DEPTH = 50;

  /**
   * Whether {@code failure} proves that the store or the key store was not available for a reason
   * that passes on its own: an {@link SQLException} {@link #passesOnItsOwn} accepts, or a {@link
   * CryptoOperationException} that is no verdict on the value and has no {@link SQLException} below
   * it. An uncounted replay has no bound of its own, so what fails the same way on every replay — a
   * syntax error, a missing table, a limit of the program, a trigger's refusal — is counted. A
   * permanent rejection, and what a projection reads as poison ({@link
   * ProjectionErrorClassifier#DEFAULT}), is counted whatever caused it.
   */
  private static boolean isOutage(Throwable failure) {
    if (CommandFailureClassification.isPermanentRejection(failure)
        || ProjectionErrorClassifier.DEFAULT.classify(failure) != ProjectionErrorClass.TRANSIENT) {
      return false;
    }
    boolean keyStore = false;
    boolean database = false;
    Throwable c = failure;
    for (int depth = 0; c != null && depth < MAX_EVIDENCE_DEPTH; depth++, c = c.getCause()) {
      if (c instanceof SQLException sql) {
        if (passesOnItsOwn(sql)) {
          return true;
        }
        database = true;
      }
      keyStore |= c instanceof CryptoOperationException && !(c instanceof CryptoMappingException);
    }
    return keyStore && !database;
  }

  /** {@code transaction_rollback}: a deadlock, a serialization failure. */
  private static final String ROLLBACK_CLASS = "40";

  /**
   * {@code lock_not_available} (the rest of its class 55 is about the state of an object), {@code
   * query_canceled}, {@code out_of_memory} and {@code configuration_limit_exceeded}.
   */
  private static final Set<String> PASSING_STATES = Set.of("55P03", "57014", "53200", "53400");

  /** The primary result codes {@code SQLITE_BUSY} and {@code SQLITE_LOCKED}. */
  private static final Set<Integer> SQLITE_LOCKS = Set.of(5, 6);

  /**
   * Whether the database, the driver or the connection pool reports a failure that passes on its
   * own: an outage ({@link DatabaseOutage}), or a lock, a timeout or a memory limit that this one
   * statement met. A projection counts the latter, because its batch holds up everything behind it
   * and may cause them itself; an entry waits behind the others and leaves the queue with its
   * retention. A failure without an SQLSTATE is SQLite's, whose extended result code has the
   * primary one in its low byte, or a pool's: a pool that has no typed exception for its timeout
   * says so in the message only.
   */
  private static boolean passesOnItsOwn(SQLException e) {
    if (DatabaseOutage.isOutage(e) || e instanceof SQLTransientException) {
      return true; // SQLTimeoutException among them
    }
    String state = e.getSQLState();
    if (state != null && !state.isBlank()) {
      return state.startsWith(ROLLBACK_CLASS) || PASSING_STATES.contains(state);
    }
    if (e.getErrorCode() != 0) {
      return SQLITE_LOCKS.contains(e.getErrorCode() & 0xff);
    }
    return e.getMessage() != null && e.getMessage().toLowerCase(Locale.ROOT).contains("timeout");
  }

  /**
   * {@link NotCounted#UNKNOWN_PAYLOAD} when the stored payload has a field, or a type id, this
   * release does not know: a newer release stored it, during a rolling deployment or before a
   * rollback, or this release dropped it. {@code null} for any other failure to read it, and for a
   * field the class that refuses it writes itself (a derived accessor): no release reads that one.
   *
   * <p>Two such fields are not recognised, and their entry counts no attempt: one written by a
   * {@code @JsonAnyGetter} without an any-setter, which has no name to look up, and one of a class
   * read through a builder, where the builder refuses the field and writes none.
   */
  private NotCounted unknownInThisRelease(Throwable failure) {
    Throwable c = failure;
    for (int depth = 0; c != null && depth < MAX_EVIDENCE_DEPTH; depth++, c = c.getCause()) {
      if (c instanceof UnrecognizedPropertyException unknown) {
        return writesItself(unknown) ? null : NotCounted.UNKNOWN_PAYLOAD;
      }
      if (c instanceof InvalidTypeIdException) {
        return NotCounted.UNKNOWN_PAYLOAD;
      }
    }
    return null;
  }

  /**
   * Whether the class that refuses the field is one this release serializes with that field. A
   * class the mapper cannot describe answers {@code true}: the attempt is counted, and the poll
   * goes on to the next entry.
   */
  private boolean writesItself(UnrecognizedPropertyException unknown) {
    try {
      return objectMapper
          .getSerializationConfig()
          .introspect(objectMapper.constructType(unknown.getReferringClass()))
          .findProperties()
          .stream()
          .anyMatch(
              property ->
                  property.getName().equals(unknown.getPropertyName())
                      && property.couldSerialize());
    } catch (RuntimeException undescribed) {
      LOG.debug("Jackson could not describe the class that refuses a stored field", undescribed);
      return true;
    }
  }

  /** Records a replay that ended for a cause outside the command, without counting an attempt. */
  private RetryOutcome notCountedOutcome(
      DeadLetterQueue.DeadLetterEntry entry,
      NotCounted cause,
      String detail,
      boolean onDemand,
      ReaderBehindTally tally) {
    String sanitized = LogSanitizer.sanitizeFreeText(String.valueOf(detail));
    metrics.recordDeadLetterNotCounted(entry.commandType(), cause.reason);
    if (tally != null) {
      tally.addNotCounted(cause, entry.commandType(), sanitized);
    }
    LOG.atLevel(onDemand ? Level.WARN : Level.DEBUG)
        .log(
            "Not counting the DLQ replay of {} ({}) as a failed attempt: {}. The entry keeps its"
                + " attempt count and is replayed again after its backoff. Cause: {}",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            LogSanitizer.sanitizeForLog(entry.commandType()),
            cause.description,
            sanitized);
    // One single-row write, the last step, as for a replica behind the stored schema: a crash
    // before it leaves the entry as it was, met again on the next poll; a crash after it leaves
    // the entry behind the others, met again after its backoff. Under an outage of the queue's own
    // database the write fails too, and the failure ends the cycle, which the poll loop retries
    // with backoff and reports as a failed cycle.
    updateAttempts(entry, entry.dlqAttempts());
    return RetryOutcome.NOT_COUNTED;
  }

  /** What a replay that threw {@code e} comes to: refused, not counted, or failed. */
  private RetryOutcome outcomeOfAFailedReplay(
      DeadLetterQueue.DeadLetterEntry entry,
      Exception e,
      boolean onDemand,
      ReaderBehindTally readerBehind) {
    if (hasAdmissionRefusalCause(e)) {
      // A CommandBusClosedException OR a
      // CommandBusOverloadedException means the replay was REFUSED ADMISSION — nothing was
      // attempted, nothing was decided, no infrastructure was touched (a pure "later"
      // signal; both causes are the identical shape). Counting it as a failed
      // attempt would let shutdown/overload windows age entries toward the terminal transition —
      // under discardAfterMaxRetries a bouncing or saturated node could permanently DROP a
      // command via refusals alone. Skip the count AND the terminal transition; the entry stays
      // untouched for the next run (this node restarted or drained, or another node's runner).
      LOG.info(
          "Skipping DLQ replay of {} ({}) — the command bus refused admission (shutting down, or"
              + " its in-flight async budget is exhausted); the entry stays untouched for the"
              + " next run.",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType());
      return RetryOutcome.ADMISSION_REFUSED;
    }
    if (CommandFailureClassification.isReaderBehindStoredSchema(e)) {
      return readerBehindOutcome(entry, e, onDemand, readerBehind);
    }
    if (!onDemand && stopRequested()) {
      // The stop interrupts the replay, and what the command throws then says nothing about it.
      // Nothing is written: the next run replays the entry under the same key, and the inbox
      // answers it when this replay committed.
      LOG.info(
          "The DLQ replay of {} ({}) ended while the runner was stopping; the entry stays untouched"
              + " for the next run: {}",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType(),
          LogSanitizer.sanitizeFreeText(String.valueOf(e.getMessage())));
      return RetryOutcome.NOT_COUNTED;
    }
    if (SagaCommandDispatch.isRefusedAdmission(e)) {
      // Closed and overloaded are answered above; what is left is an open circuit.
      return notCountedOutcome(
          entry, NotCounted.CIRCUIT_OPEN, e.getMessage(), onDemand, readerBehind);
    }
    if (isOutage(e)) {
      return notCountedOutcome(entry, NotCounted.OUTAGE, e.getMessage(), onDemand, readerBehind);
    }
    recordFailedAttempt(entry, e);
    return RetryOutcome.FAILED;
  }

  /**
   * Whether the runner's bus routes {@code commandClass}, when the runner can read the bus's
   * deciders (a {@code VirtualThreadCommandBus}, or a {@code StreamRune} over one); {@code true}
   * over any other bus, whose dispatch then answers ({@link #notRoutedHere}).
   */
  private boolean routedByTheBus(Class<?> commandClass) {
    CommandBus bus = commandBus instanceof StreamRune facade ? facade.commandBus() : commandBus;
    return !(bus instanceof VirtualThreadCommandBus routing) || routing.routes(commandClass);
  }

  /** How deep the cause chain of a failed replay is read for the bus's routing refusal. */
  private static final int MAX_ROUTING_CAUSE_DEPTH = 16;

  /**
   * Whether a replay failed because the bus does not route the replayed command: a {@link
   * org.streamrune.core.NoDeciderException} or an {@link
   * org.streamrune.core.UnregisteredCommandClassException} for its class. One for another class is
   * a command the replayed one dispatched, whose failure is the replayed command's.
   */
  private static boolean notRoutedHere(Throwable failure, Class<?> commandClass) {
    Throwable cause = failure;
    for (int depth = 0; cause != null && depth < MAX_ROUTING_CAUSE_DEPTH; depth++) {
      if (cause instanceof org.streamrune.core.NoDeciderException noDecider) {
        return noDecider.commandType() == commandClass;
      }
      if (cause instanceof org.streamrune.core.UnregisteredCommandClassException unregistered) {
        return unregistered.type() == commandClass;
      }
      cause = cause.getCause();
    }
    return false;
  }

  /**
   * Records a replay the runner's bus does not route, without counting it as a failed attempt:
   * {@link RetryOutcome#NOT_ROUTED}.
   */
  private RetryOutcome notRoutedOutcome(
      DeadLetterQueue.DeadLetterEntry entry, boolean onDemand, ReaderBehindTally tally) {
    // The entry belongs to another bus of the application: counting it here would exhaust it, and
    // under discardAfterMaxRetries drop it, while its own bus would replay it. Nothing was looked
    // up or written (the bus refuses before the inbox lookup), so the crash points are those of an
    // unknown name: a crash before the write below leaves the entry as it was, met again on the
    // next poll; a crash after it leaves it behind its backoff.
    if (tally != null) {
      tally.addNotRouted(entry.commandType());
    }
    LOG.atLevel(onDemand ? Level.INFO : Level.DEBUG)
        .log(
            "Not counting the DLQ replay of {} as a failed attempt: the command bus of this runner"
                + " does not route its command type {}. Nothing was executed; the entry keeps its"
                + " attempt count and is replayed again after its backoff.",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            LogSanitizer.sanitizeForLog(entry.commandType()));
    updateAttempts(entry, entry.dlqAttempts());
    return RetryOutcome.NOT_ROUTED;
  }

  /**
   * Records a replay whose stored command type no registered command answers to, without counting
   * it as a failed attempt and without executing anything.
   */
  private RetryOutcome unknownCommandTypeOutcome(
      DeadLetterQueue.DeadLetterEntry entry, boolean onDemand, ReaderBehindTally tally) {
    // The failure is not the command's: a pin or an alias is missing after a rename, a replica of
    // an older release holds the lease during a rolling deployment, or the release was rolled back.
    // Counting it would exhaust the entry — and, under discardAfterMaxRetries, drop the command —
    // for a failure a deployment fixes. No attempt is counted, as for a replica behind the stored
    // schema. Counted for every such replay; logged per entry at INFO for an operator's retry and
    // at DEBUG on the schedule, which names the unknown types in one WARN line per batch.
    metrics.recordDeadLetterUnknownCommandType(entry.commandType());
    if (tally != null) {
      tally.addUnknown(entry.commandType());
    }
    LOG.atLevel(onDemand ? Level.INFO : Level.DEBUG)
        .log(
            "Not counting the DLQ replay of {} as a failed attempt: no registered command answers"
                + " to its stored command type {}. Nothing was executed; the entry keeps its"
                + " attempt count and is replayed again after its backoff.",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            LogSanitizer.sanitizeForLog(entry.commandType()));
    // The replay's time, with the attempt count as it was: the entry leaves the head of the
    // least-recently-active order to the entries queued after it, and neither exhaustion nor
    // discardAfterMaxRetries is reachable through it. One single-row write, the last step: a crash
    // before it leaves the entry as it was, met again on the next poll; a crash after it leaves it
    // behind, met again after its backoff. Nothing was dispatched either way.
    updateAttempts(entry, entry.dlqAttempts());
    return RetryOutcome.UNKNOWN_COMMAND_TYPE;
  }

  /**
   * Records a replay that failed because this replica is behind the stored schema, without counting
   * it as a failed attempt.
   */
  private RetryOutcome readerBehindOutcome(
      DeadLetterQueue.DeadLetterEntry entry,
      Exception e,
      boolean onDemand,
      ReaderBehindTally readerBehind) {
    // This replica is behind the stored schema: the command's aggregate holds an event a newer
    // release stored at a schema_version this replica's upcaster chain does not reach. The
    // store refused the load before anything was appended, so nothing was attempted against
    // the command, and the same replay succeeds on a replica that reads that version. During a
    // rolling deployment the lease can stay on a replica of the previous release for the whole
    // window, so counting it would exhaust the entry — and, under discardAfterMaxRetries, drop
    // the command — for a failure that is not the command's. No attempt is counted.
    // Counted for every such replay; logged per entry at INFO for an operator's retry, and at
    // DEBUG on the schedule, which meets the same entries on every poll of the rollout and
    // states them in one line per batch (processBatch).
    EventSchemaAheadException behind = schemaAheadCause(e);
    metrics.recordDeadLetterReaderBehind(entry.commandType());
    if (readerBehind != null) {
      readerBehind.add(entry.commandType(), behind);
    }
    LOG.atLevel(onDemand ? Level.INFO : Level.DEBUG)
        .log(
            "Not counting the DLQ replay of {} ({}) as a failed attempt: this replica reads {}"
                + " only up to schema version {}, and the command's aggregate holds an event"
                + " stored at version {} by a newer release. The entry keeps its attempt"
                + " count and is replayed again after its backoff; a replay on a replica that"
                + " reads that version succeeds.",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            entry.commandType(),
            LogSanitizer.sanitizeForLog(behind.eventType().value()),
            behind.readerVersion(),
            behind.storedVersion());
    // The replay's time, with the attempt count as it was: the entry leaves the head of the
    // least-recently-active order to the entries queued after it, and is due again after
    // delayForAttempt(dlqAttempts + 1) — a page of such entries otherwise stays at the head
    // and holds every later entry back for the whole rollout, replayed in full on every poll.
    // The count is unchanged, so neither exhaustion nor discardAfterMaxRetries is reachable.
    // One single-row write, the last step: a crash before it leaves the entry as it was, at the
    // head, replayed again on the next poll; a crash after it leaves it behind, replayed after
    // its backoff. A failure of the write propagates like that of a counted attempt's.
    updateAttempts(entry, entry.dlqAttempts());
    return RetryOutcome.READER_BEHIND;
  }

  /**
   * Whether the policy leaves {@code entry} to an operator because nothing deduplicates its replay
   * against a retry by its caller: it is not {@linkplain #isDeduplicatedAgainstCaller deduplicated}
   * and the policy is {@code OPERATOR_ONLY}. The schedule never replays such an entry, and an
   * on-demand retry refuses it without {@code force}; under {@code AUTOMATIC} neither holds.
   */
  private boolean leftToAnOperator(DeadLetterQueue.DeadLetterEntry entry) {
    return policy.unkeyedReplay() == DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY
        && !isDeduplicatedAgainstCaller(entry);
  }

  /**
   * Whether a replay of {@code entry} is deduplicated against its caller's own retry: the entry
   * carries the caller's idempotency key and the bus has a command inbox, so the replay and the
   * retry meet at the same inbox row.
   */
  private boolean isDeduplicatedAgainstCaller(DeadLetterQueue.DeadLetterEntry entry) {
    return entry.idempotencyKey() != null && commandBus.supportsIdempotentExecution();
  }

  /**
   * The {@code firstAttemptAt} before which a keyed entry is stale, or {@code null} when no keyed
   * entry can be: the inbox window is unknown, or the bus has no inbox (then no replay is
   * deduplicated at all, so the guard does not apply). A keyed entry is stale exactly when its
   * {@code firstAttemptAt} is strictly before the cutoff.
   */
  private Instant staleKeyedCutoff(Instant now) {
    return inboxRetentionMaxAge != null && commandBus.supportsIdempotentExecution()
        ? now.minus(inboxRetentionMaxAge)
        : null;
  }

  /**
   * Whether {@code entry} would replay under its caller's key after the inbox may have pruned that
   * key's row: the inbox retention window is known, and the entry's command was first received
   * longer ago than the window. The inbox sweeper deletes a row whose {@code processed_at} is
   * strictly before {@code now - window}; any row the dead-lettered attempt or a later retry by the
   * caller wrote has {@code processed_at >= firstAttemptAt}, so while {@code firstAttemptAt +
   * window} has not passed, that row is still there.
   */
  private boolean isStaleKeyedReplay(DeadLetterQueue.DeadLetterEntry entry, Instant now) {
    return inboxRetentionMaxAge != null
        && isDeduplicatedAgainstCaller(entry)
        && entry.firstAttemptAt().plus(inboxRetentionMaxAge).isBefore(now);
  }

  /**
   * Returns whether any {@code @Encrypted} record component reachable from {@code command} holds
   * {@link CryptoShreddingModule#REDACTED} — the tombstone {@link CryptoShreddingModule}
   * substitutes for a field whose subject's key has been deleted (GDPR forget), instead of
   * throwing. The command may be a record or a plain class: {@link #containsRedactedValue} walks
   * either.
   *
   * <p>This is the simplest robust generic signal available at this layer: {@link
   * CryptoShreddingModule} deliberately never throws on a forgotten-subject decrypt (event/command
   * replay must keep working), so no exception distinguishes "redacted" from "decrypted fine" — the
   * marker value itself is the only signal. Scanning the deserialized command's own
   * {@code @Encrypted} fields (rather than re-serializing and inspecting the JSON) avoids a second
   * round trip through the crypto engine — re-encrypting the marker string would itself throw for a
   * terminally-erased subject on every production {@code CryptoEngine} implementation, which would
   * make re-serialization unusable as a detection mechanism. A command type with no
   * {@code @Encrypted} components (or built with a crypto-blind mapper) can never match, so this is
   * a no-op for the common case.
   *
   * @throws UnverifiableRedactionException when a record component or field that is, or can lead
   *     to, an {@code @Encrypted} field cannot be read; the caller must then not dispatch the
   *     command
   */
  private static boolean isRedacted(Command command) throws UnverifiableRedactionException {
    return containsRedactedValue(
        command, java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>()));
  }

  /**
   * Walks one value of the deserialized command's VALUE graph: a record through its components
   * ({@link #containsRedactedRecord}), a collection / map / map entry / optional / atomic reference
   * / array through its elements, and any other application object through its instance fields
   * ({@link #containsRedactedFields}). {@link CryptoShreddingModule} redacts {@code @Encrypted}
   * fields at ANY depth — its per-bean deserializer modifier fires on every record Jackson builds,
   * a record held in a plain class's field included — exactly as {@code CryptoConfigValidator.scan}
   * mirrors on the TYPE graph. Stopping at the first value that is not a record (a command that is
   * a plain class, or a plain class between the command and a nested record) would miss a {@code
   * [REDACTED]} field and replay a command with erased PII in place. The identity {@code visited}
   * set guards against cyclic and shared references, which a plain class can form through a Jackson
   * back-reference.
   *
   * <p>{@code @Encrypted} targets record components only, so a plain class never holds the marker
   * itself; it can only lead to a record that does. A JDK/platform value, an enum constant and a
   * primitive array hold no record Jackson built from the payload, so the walk stops there and
   * never reads JDK internals.
   */
  private static boolean containsRedactedValue(Object value, java.util.Set<Object> visited)
      throws UnverifiableRedactionException {
    if (value == null) {
      return false;
    }
    if (value.getClass().isRecord()) {
      return containsRedactedRecord(value, visited);
    }
    if (value instanceof java.util.Collection<?> collection) {
      return anyContainsRedacted(collection, visited);
    }
    if (value instanceof java.util.Map<?, ?> map) {
      return anyContainsRedacted(map.values(), visited);
    }
    if (value instanceof java.util.Optional<?> optional) {
      return optional.isPresent() && containsRedactedValue(optional.get(), visited);
    }
    if (value instanceof java.util.concurrent.atomic.AtomicReference<?> reference) {
      // Jackson builds an AtomicReference's content with the bean deserializer, so a record
      // inside one is redacted like any other; the platform-type leaf rule below would skip it.
      return containsRedactedValue(reference.get(), visited);
    }
    if (value instanceof java.util.Map.Entry<?, ?> entry) {
      // The same for a Map.Entry's value (an AbstractMap.SimpleEntry at run time). Its key, like a
      // map's, comes from a key deserializer, never the bean deserializer, so it is never redacted.
      return containsRedactedValue(entry.getValue(), visited);
    }
    if (value instanceof Object[] array) {
      return anyContainsRedacted(java.util.Arrays.asList(array), visited);
    }
    if (value instanceof Enum<?> || isPlatformType(value.getClass())) {
      return false;
    }
    return containsRedactedFields(value, visited);
  }

  private static boolean anyContainsRedacted(Iterable<?> values, java.util.Set<Object> visited)
      throws UnverifiableRedactionException {
    for (Object element : values) {
      if (containsRedactedValue(element, visited)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Checks a record's own {@code @Encrypted} components for the marker and walks every other
   * component.
   *
   * <p><b>A component that cannot be read.</b> Jackson builds a command record that is not public,
   * or whose package is not exported to this module, by overriding access, so reading its
   * components back needs the same override: {@link #readComponent} grants it first. A component
   * can still be unreadable — its module does not open the package to this one, or its accessor
   * throws. Such a component goes to {@link #failClosedIfItCanHoldPii}.
   */
  private static boolean containsRedactedRecord(Object obj, java.util.Set<Object> visited)
      throws UnverifiableRedactionException {
    if (!visited.add(obj)) {
      return false;
    }
    for (var component : obj.getClass().getRecordComponents()) {
      boolean encrypted =
          component.getAnnotation(org.streamrune.core.crypto.Encrypted.class) != null;
      Object value;
      try {
        value = readComponent(obj, component);
      } catch (ReflectiveOperationException | RuntimeException e) {
        failClosedIfItCanHoldPii(
            obj.getClass(),
            "component",
            component.getName(),
            component.getGenericType(),
            encrypted,
            e);
        continue;
      }
      if (encrypted) {
        if (CryptoShreddingModule.REDACTED.equals(value)) {
          return true;
        }
      } else if (containsRedactedValue(value, visited)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Reads one record component, granting this module access to the accessor first when it lacks it.
   * {@code trySetAccessible} succeeds wherever the record's module opens its package to this one,
   * which is always the case on the class path; where it does not, {@code invoke} throws {@link
   * IllegalAccessException} and the caller decides whether that is fatal to the scan.
   */
  private static Object readComponent(Object owner, RecordComponent component)
      throws ReflectiveOperationException {
    Method accessor = component.getAccessor();
    if (!accessor.canAccess(owner)) {
      accessor.trySetAccessible();
    }
    return accessor.invoke(owner);
  }

  /**
   * Walks every instance field of a plain (non-record) object, the fields it inherits included:
   * Jackson fills a private field declared on a superclass through its setter just as it fills the
   * class's own, so the walk climbs the superclass chain until it reaches a JDK/platform class.
   * Static and synthetic fields are not part of the value. A field is read directly rather than
   * through a getter, so no application code runs during the scan.
   *
   * <p><b>A field that cannot be read.</b> Access is granted first, as for a record component; a
   * field stays unreadable only where its module does not open the package to this one. Such a
   * field goes to {@link #failClosedIfItCanHoldPii}, judged by its declared type.
   */
  private static boolean containsRedactedFields(Object obj, java.util.Set<Object> visited)
      throws UnverifiableRedactionException {
    if (!visited.add(obj)) {
      return false;
    }
    for (Class<?> type = obj.getClass();
        type != null && !isPlatformType(type);
        type = type.getSuperclass()) {
      for (Field field : type.getDeclaredFields()) {
        if (Modifier.isStatic(field.getModifiers()) || field.isSynthetic()) {
          continue;
        }
        Object value;
        try {
          value = readField(obj, field);
        } catch (ReflectiveOperationException | RuntimeException e) {
          failClosedIfItCanHoldPii(
              type, "field", field.getName(), field.getGenericType(), false, e);
          continue;
        }
        if (containsRedactedValue(value, visited)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Reads one instance field, granting this module access first when it lacks it. As with {@link
   * #readComponent}, {@code trySetAccessible} succeeds wherever the declaring module opens the
   * package to this one; where it does not, {@code get} throws {@link IllegalAccessException}.
   */
  private static Object readField(Object owner, Field field) throws IllegalAccessException {
    if (!field.canAccess(owner)) {
      field.trySetAccessible();
    }
    return field.get(owner);
  }

  /**
   * The fail-closed rule for a record component or field the scan could not read: an
   * {@code @Encrypted} component, or a member whose declared type reaches an {@code @Encrypted}
   * field ({@code CryptoConfigValidator.referencesEncrypted}), may hold {@code [REDACTED]}, so the
   * scan fails closed with {@link UnverifiableRedactionException} rather than guessing "not
   * redacted". Any other unreadable member can never hold the marker and the scan skips it; normal
   * execution surfaces whatever made it unreadable. A reachability walk that itself fails (a
   * malformed {@code @Encrypted} declaration on the way) cannot show the member is free of PII, so
   * it counts as reaching one.
   */
  private static void failClosedIfItCanHoldPii(
      Class<?> owner,
      String kind,
      String name,
      Type declaredType,
      boolean encrypted,
      Exception cause)
      throws UnverifiableRedactionException {
    if (encrypted || mayLeadToEncrypted(declaredType)) {
      throw new UnverifiableRedactionException(owner, kind, name, encrypted, cause);
    }
  }

  private static boolean mayLeadToEncrypted(Type declaredType) {
    try {
      return CryptoConfigValidator.referencesEncrypted(declaredType);
    } catch (RuntimeException _) {
      return true;
    }
  }

  /**
   * Whether {@code type} is a JDK/platform class (loaded by the bootstrap loader, or in a {@code
   * java.}, {@code javax.}, {@code jakarta.}, {@code jdk.}, {@code sun.} or {@code com.sun.}
   * package) — the same boundary {@code CryptoConfigValidator.referencesEncrypted} stops at. Such a
   * class never declares a field holding a record Jackson built from the payload, other than the
   * containers {@link #containsRedactedValue} opens itself.
   */
  private static boolean isPlatformType(Class<?> type) {
    if (type.getClassLoader() == null) {
      return true;
    }
    String name = type.getPackageName();
    return name.startsWith("java.")
        || name.startsWith("javax.")
        || name.startsWith("jakarta.")
        || name.startsWith("jdk.")
        || name.startsWith("sun.")
        || name.startsWith("com.sun.");
  }

  /**
   * The redaction scan could not read a record component or field that is, or can lead to, an
   * {@code @Encrypted} field, so it cannot rule out a crypto-shredded value. {@link #processEntry}
   * answers it by not dispatching the command and recording a failed attempt. The message names the
   * declaring type, the member and the failure's type; it never carries a value.
   */
  private static final class UnverifiableRedactionException extends Exception {

    UnverifiableRedactionException(
        Class<?> owner, String kind, String name, boolean encrypted, Throwable cause) {
      super(
          "cannot read "
              + (encrypted ? "@Encrypted " : "")
              + kind
              + " "
              + owner.getName()
              + "."
              + name
              + (encrypted ? "" : ", whose type can hold an @Encrypted field,")
              + " to check it for crypto-shredded PII ("
              + failureName(cause)
              + ")",
          cause);
    }

    /** The accessor's own exception when it threw, else the reflective failure itself. */
    private static String failureName(Throwable cause) {
      Throwable reason =
          cause instanceof InvocationTargetException ite && ite.getCause() != null
              ? ite.getCause()
              : cause;
      return reason.getClass().getSimpleName();
    }
  }

  /**
   * Executes a replay via the keyed overload when the bus reports {@link
   * CommandBus#supportsIdempotentExecution()}, so a cross-instance duplicate replay short-circuits
   * at the command inbox instead of re-running the handler. Otherwise executes the unkeyed {@link
   * CommandBus#execute(Command)} directly — no keyed call is attempted first, so a bus without an
   * inbox never throws and never has a chance to be double-executed. The unkeyed path is logged at
   * WARN exactly once per runner instance to avoid log spam on every subsequent replay.
   *
   * @return the bus's {@link CommandBus.CommandResult}. The caller MUST inspect {@link
   *     CommandBus.CommandResult#vetoed()}: a VETOED result is a rejection (the command never ran),
   *     NOT a successful retry, so it must keep the entry — see the veto handling in {@link
   *     #processEntry}.
   */
  private CommandBus.CommandResult executeReplay(Command command, IdempotencyKey key) {
    if (commandBus.supportsIdempotentExecution()) {
      return commandBus.execute(command, key);
    } else {
      if (keyedReplayUnsupportedWarned.compareAndSet(false, true)) {
        LOG.warn(
            "CommandBus does not support idempotency keys; DLQ replay runs WITHOUT cross-instance"
                + " de-duplication. This warning is logged once.");
      }
      return commandBus.execute(command);
    }
  }

  /**
   * Builds the request context to rebind for a replay from the context fields persisted on the
   * entry, or returns {@code null} when no correlation id was persisted (a {@link RequestContext}
   * requires one). The context's timestamp reuses the entry's {@code firstAttemptAt} — the
   * request-creation instant analog — so the replay carries the original request's clock, not the
   * replay's; the bus stamps event timestamps from its own clock regardless.
   *
   * <p><b>This is a RECONSTRUCTION, not an ingress.</b> Every value here was read back out of
   * {@code dead_letter_queue}; none of it was read off a socket. It therefore uses the plain {@link
   * RequestContext} constructor and NOT {@code RequestContext.fromRequest}, whose {@code
   * IdConstraints} bound belongs only where an unauthenticated header first enters the system.
   * Applying that bound here would reject persisted ids that never crossed that door (a command
   * that ran under a context built with the plain constructor), and because the failure is
   * deterministic it would burn the entry's entire retry ladder and permanently discard an
   * already-authorized business command — the loss class the authorization interceptor's
   * off-request rule exists to prevent, through a different door. The ids are rebound VERBATIM:
   * truncating or scrubbing one would make the replay carry a different correlation id from the
   * events the original attempt already produced.
   *
   * <p><b>A reserved correlation id.</b> No entry {@code VirtualThreadCommandBus} publishes holds a
   * correlation id with the reserved {@code streamrune:} prefix: the bus accepts one only beside
   * the saga origin it belongs to, which is a bound dispatch cause, and a command dispatched with a
   * dispatch cause bound is not dead-lettered. An entry written by other means that holds one is
   * rebound here like any other, with no saga origin — a replay binds no cause — and the command
   * bus refuses the replayed command for it (a {@code ReservedCorrelationIdException}), so that
   * entry fails every attempt of its ladder.
   */
  private static RequestContext replayContextFrom(DeadLetterQueue.DeadLetterEntry entry) {
    if (entry.correlationId() == null) {
      return null;
    }
    // The five-argument constructor leaves
    // RequestContext.authority() null, and that is deliberate — the DLQ persists identity
    // (user/correlation/trace) but NEVER a resolved role set. Persisting one would let a role
    // grant outlive the process that resolved it, be replayed from a database row hours after the
    // user's roles changed, and be forged by anything that can write the table. A replay whose
    // resolver cannot answer off-request is instead completed under the RECORDED DLQ-replay system
    // principal by AnnotationAuthorizationInterceptor; a resolver that IS a pure function of the
    // user id is still consulted here and can still deny a revoked user.
    return new RequestContext(
        entry.traceId(), entry.userId(), entry.correlationId(), entry.firstAttemptAt(), null);
  }

  /**
   * True when {@code t} or any exception in its (bounded) cause chain is a {@link
   * CommandBusClosedException} (the bus's admission refusal during shutdown) or a {@link
   * CommandBusOverloadedException} (the bus's {@code executeAsync} in-flight admission budget
   * exhausted) — the same ADMISSION-refusal shape for two different causes. The chain is walked
   * because the refusal may surface wrapped by a dispatch adapter; bounded so a
   * self-referential/cyclic chain terminates, matching the family's other cause walks.
   */
  private static boolean hasAdmissionRefusalCause(Throwable t) {
    Throwable c = t;
    for (int depth = 0; c != null && depth < 50; depth++, c = c.getCause()) {
      if (c instanceof CommandBusClosedException || c instanceof CommandBusOverloadedException) {
        return true;
      }
    }
    return false;
  }

  /**
   * The {@link EventSchemaAheadException} in {@code t}'s (bounded) cause chain. Called only once
   * {@link CommandFailureClassification#isReaderBehindStoredSchema} has found one, for the event
   * type and the two versions the log line names.
   */
  private static EventSchemaAheadException schemaAheadCause(Throwable t) {
    Throwable c = t;
    for (int depth = 0; c != null && depth < 50; depth++, c = c.getCause()) {
      if (c instanceof EventSchemaAheadException behind) {
        return behind;
      }
    }
    throw new IllegalStateException("no EventSchemaAheadException in the cause chain", t);
  }

  private void recordFailedAttempt(DeadLetterQueue.DeadLetterEntry entry, Exception e) {
    int newAttempts = entry.dlqAttempts() + 1;
    updateAttempts(entry, newAttempts);
    if (newAttempts >= policy.maxRetries()) {
      if (entry.dlqAttempts() >= policy.maxRetries()) {
        // An operator retry of an entry that had already exhausted its retries (retained under
        // the default policy): the loss was signalled when the entry crossed maxRetries, so a
        // failed click is not another lost command and must not page as one.
        if (policy.discardAfterMaxRetries()) {
          discard(entry);
        }
        LOG.warn(
            "Operator retry of DLQ entry {} ({}) failed (attempt {}); the entry had already"
                + " exhausted its {} retries and is {}. Last error: {}",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            entry.commandType(),
            newAttempts,
            policy.maxRetries(),
            policy.discardAfterMaxRetries() ? "now discarded" : "kept for inspection",
            LogSanitizer.sanitizeFreeText(e.getMessage()));
        return;
      }
      // Retry-exhaustion — TERMINAL. The command has failed every DLQ retry and is permanently
      // dropped/abandoned: a lost business operation whose domain events were never produced. Emit
      // the alert-worthy metric and an ERROR log REGARDLESS of the discard policy — under the
      // default discardAfterMaxRetries=false the entry is otherwise silently aged out
      // (readRetryable filters dlq_attempts < maxRetries) with no metric, no health signal, and no
      // terminal log, so a permanently-lost command was invisible to every dashboard. Mirrors the
      // outbox terminal FAILED path (recordOutboxDeliveryFailed + ERROR). readRetryable's filter
      // means this attempt is the last poll to touch the entry, so the counter fires exactly once
      // as it crosses maxRetries.
      // Tagged with the stored command type, the name VirtualThreadCommandBus records
      // streamrune.dlq.published with, so the two join per command.
      // The metrics are guarded: this runs AFTER updateAttempts has crossed maxRetries, and
      // readRetryable never re-reads the entry, so a throwing backend must not skip the discard
      // and the terminal ERROR below (the only remaining signal of the loss).
      metrics.recordDeadLetterExhausted(entry.commandType());
      if (policy.discardAfterMaxRetries()) {
        discard(entry);
        LOG.error(
            "DLQ entry {} ({}) exhausted all {} retries and was DISCARDED — the command is"
                + " permanently dropped; its domain events were never produced. Last error: {}",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            entry.commandType(),
            policy.maxRetries(),
            LogSanitizer.sanitizeFreeText(e.getMessage()));
      } else {
        LOG.error(
            "DLQ entry {} ({}) exhausted all {} retries — the command is permanently abandoned"
                + " (retained for inspection, not retried); its domain events were never"
                + " produced. Last error: {}",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            entry.commandType(),
            policy.maxRetries(),
            LogSanitizer.sanitizeFreeText(e.getMessage()));
      }
    } else {
      LOG.warn(
          "DLQ retry failed for {} (attempt {}/{}): {}",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          newAttempts,
          policy.maxRetries(),
          LogSanitizer.sanitizeFreeText(e.getMessage()));
    }
  }

  /**
   * Discards a successfully re-executed entry. A failed discard is NOT a failed command attempt —
   * the command already ran. The entry stays queued, so a later poll re-executes the command
   * (at-least-once); the attempt counter is still bumped (best effort) so a persistently failing
   * discard cannot re-execute it forever.
   */
  private void discardAfterSuccess(DeadLetterQueue.DeadLetterEntry entry) {
    try {
      discard(entry);
      LOG.info(
          "DLQ retry succeeded for {} ({})",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType());
    } catch (Exception discardFailure) {
      LOG.error(
          "DLQ retry succeeded for {} ({}) but discarding the entry failed — the command may be"
              + " executed again on a later poll",
          LogSanitizer.sanitizeForLog(entry.commandId().value()),
          entry.commandType(),
          discardFailure);
      try {
        updateAttempts(entry, entry.dlqAttempts() + 1);
      } catch (Exception updateFailure) {
        LOG.error(
            "Could not record the failed discard for {} — the entry stays on its previous retry"
                + " schedule",
            LogSanitizer.sanitizeForLog(entry.commandId().value()),
            updateFailure);
      }
    }
  }

  /**
   * The replays of one poll that answered {@link RetryOutcome#READER_BEHIND} or {@link
   * RetryOutcome#UNKNOWN_COMMAND_TYPE}, for the poll's summary lines. For the first: how many, the
   * distinct schemas the replica lacks — an event type, the version it is stored at and the version
   * this replica reads up to — and the distinct command types refused, in the order the poll met
   * them. The line names {@value #NAMED} of each at most and counts the rest, so it does not grow
   * with the page.
   */
  private static final class ReaderBehindTally {

    /** How many schemas, and how many command types, the line names. */
    static final int NAMED = 5;

    private int replays;
    private final Set<String> schemas = new LinkedHashSet<>();
    private final Set<String> commandTypes = new LinkedHashSet<>();
    private int unknownReplays;
    private final Set<String> unknownCommandTypes = new LinkedHashSet<>();

    private int notCountedReplays;
    private NotCounted lastNotCounted;
    private String lastNotCountedDetail;
    private final Map<NotCounted, Integer> notCountedCauses = new EnumMap<>(NotCounted.class);
    private final Set<String> notCountedCommandTypes = new LinkedHashSet<>();

    void addNotCounted(NotCounted cause, String commandType, String detail) {
      notCountedReplays++;
      lastNotCounted = cause;
      lastNotCountedDetail = detail;
      notCountedCauses.merge(cause, 1, Integer::sum);
      notCountedCommandTypes.add(LogSanitizer.sanitizeForLog(commandType));
    }

    int notCountedReplays() {
      return notCountedReplays;
    }

    /** Whether the replay added last met an outage. */
    boolean lastMetAnOutage() {
      return lastNotCounted == NotCounted.OUTAGE;
    }

    String lastNotCountedDetail() {
      return lastNotCountedDetail;
    }

    /** Each cause with how many replays it ended. */
    String notCountedCauses() {
      return notCountedCauses.entrySet().stream()
          .map(cause -> cause.getKey().description + " (" + cause.getValue() + ")")
          .collect(Collectors.joining(", "));
    }

    String notCountedCommandTypes() {
      return named(notCountedCommandTypes, ", ");
    }

    int notCountedCommandTypeCount() {
      return notCountedCommandTypes.size();
    }

    private int notRoutedReplays;
    private final Set<String> notRoutedCommandTypes = new LinkedHashSet<>();

    void addNotRouted(String commandType) {
      notRoutedReplays++;
      notRoutedCommandTypes.add(LogSanitizer.sanitizeForLog(commandType));
    }

    int notRoutedReplays() {
      return notRoutedReplays;
    }

    String notRoutedCommandTypes() {
      return named(notRoutedCommandTypes, ", ");
    }

    int notRoutedCommandTypeCount() {
      return notRoutedCommandTypes.size();
    }

    void addUnknown(String commandType) {
      unknownReplays++;
      unknownCommandTypes.add(LogSanitizer.sanitizeForLog(commandType));
    }

    int unknownReplays() {
      return unknownReplays;
    }

    String unknownCommandTypes() {
      return named(unknownCommandTypes, ", ");
    }

    int unknownCommandTypeCount() {
      return unknownCommandTypes.size();
    }

    void add(String commandType, EventSchemaAheadException behind) {
      replays++;
      schemas.add(
          LogSanitizer.sanitizeForLog(behind.eventType().value())
              + " stored at schema version "
              + behind.storedVersion()
              + ", read up to "
              + behind.readerVersion());
      commandTypes.add(LogSanitizer.sanitizeForLog(commandType));
    }

    int replays() {
      return replays;
    }

    String schemas() {
      return named(schemas, "; ");
    }

    String commandTypes() {
      return named(commandTypes, ", ");
    }

    int commandTypeCount() {
      return commandTypes.size();
    }

    /**
     * The first {@value #NAMED} values joined by {@code separator}, then how many more there are.
     */
    private static String named(Set<String> values, String separator) {
      List<String> shown = values.stream().limit(NAMED).toList();
      String joined = String.join(separator, shown);
      int more = values.size() - shown.size();
      return more > 0 ? joined + separator + "and " + more + " more" : joined;
    }
  }

  /**
   * Returns a new builder for the runner.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Builds the {@link ObjectMapper} that both the command bus's dead-letter publish path (see
   * {@code VirtualThreadCommandBus.Builder#objectMapper}) and this runner's replay/deserialize path
   * must share, so DLQ payloads round-trip: {@link
   * com.fasterxml.jackson.datatype.jsr310.JavaTimeModule} always registered, plus {@link
   * CryptoShreddingModule} when {@code cryptoEngine} is non-null so {@code @Encrypted} command
   * fields are persisted as ciphertext instead of plaintext PII, and fall within GDPR forget scope.
   * Mirrors {@code PostgresSagaStore.createObjectMapper} and {@code PostgresEventStoreFactory}'s
   * equivalent event-store wiring.
   *
   * <p>Intended for framework auto-configs (Spring/Quarkus/Micronaut) wiring up the default
   * dead-letter pipeline, and for tests exercising the crypto-aware path.
   *
   * @param cryptoEngine the crypto engine to wire in, or {@code null} to build a crypto-blind
   *     mapper (DLQ payloads are then persisted with {@code @Encrypted} fields as PLAINTEXT)
   * @return a new {@link ObjectMapper}, independent from any other mapper instance
   */
  public static ObjectMapper createObjectMapper(CryptoEngine cryptoEngine) {
    return createObjectMapper(cryptoEngine, StreamRuneMetrics.NOOP);
  }

  /**
   * Same as {@link #createObjectMapper(CryptoEngine)} but threads a {@link StreamRuneMetrics}
   * collector into {@link CryptoShreddingModule} so the crypto-redaction signals ({@code
   * streamrune.crypto.subject_redacted} / systemic-failure) fire when an {@code @Encrypted} DLQ
   * command field decrypts to {@code [REDACTED]} because a key is gone. Without this the DLQ
   * replay/deserialize path builds the mapper with NOOP metrics and the alerting is silent.
   *
   * @param cryptoEngine the crypto engine to wire in, or {@code null} for a crypto-blind mapper
   * @param metrics the crypto-redaction metrics collector; {@link StreamRuneMetrics#NOOP} for none,
   *     not {@code null}
   * @return a new {@link ObjectMapper}, independent from any other mapper instance
   */
  public static ObjectMapper createObjectMapper(
      CryptoEngine cryptoEngine, StreamRuneMetrics metrics) {
    return StoreObjectMappers.eventsAndSagas(cryptoEngine, metrics);
  }

  /** Collects the settings of the runner. */
  public static final class Builder {

    private DeadLetterQueue deadLetterQueue;
    private CommandBus commandBus;
    private ObjectMapper objectMapper;
    private DeadLetterRetryPolicy policy = DeadLetterRetryPolicy.DEFAULT;
    private Duration pollInterval = Duration.ofMinutes(1);
    private int batchSize = DEFAULT_BATCH_SIZE;
    private CommandTypeRegistry commandTypeRegistry;
    private Clock clock = Clock.systemUTC();
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private Duration inboxRetentionMaxAge;
    private Duration stopTimeout = StopTimeouts.DEFAULT;
    private LongSupplier drainTicker = System::nanoTime;

    /** Creates an empty builder. */
    public Builder() {}

    /**
     * Sets the dead-letter queue that the runner replays from.
     *
     * @param deadLetterQueue the dead-letter queue
     * @return this builder
     */
    public Builder deadLetterQueue(DeadLetterQueue deadLetterQueue) {
      this.deadLetterQueue = deadLetterQueue;
      return this;
    }

    /**
     * Sets the command bus that replays the commands.
     *
     * @param commandBus the command bus
     * @return this builder
     */
    public Builder commandBus(CommandBus commandBus) {
      this.commandBus = commandBus;
      return this;
    }

    /**
     * Sets the object mapper that rebuilds a command from its JSON.
     *
     * @param objectMapper the object mapper
     * @return this builder
     */
    public Builder objectMapper(ObjectMapper objectMapper) {
      this.objectMapper = objectMapper;
      return this;
    }

    /**
     * Sets the retry policy.
     *
     * @param policy the retry policy
     * @return this builder
     */
    public Builder policy(DeadLetterRetryPolicy policy) {
      this.policy = policy;
      return this;
    }

    /**
     * Sets the interval between two polls.
     *
     * @param pollInterval the interval between two polls
     * @return this builder
     */
    public Builder pollInterval(Duration pollInterval) {
      this.pollInterval = pollInterval;
      return this;
    }

    /**
     * Sets the number of entries per batch.
     *
     * @param batchSize the number of entries per batch
     * @return this builder
     */
    public Builder batchSize(int batchSize) {
      this.batchSize = batchSize;
      return this;
    }

    /**
     * Sets the registry that resolves an entry's stored command type to the class its payload is
     * read as, for a runner whose {@link CommandBus} does not expose its registry: a decorator, a
     * container's client proxy. A runner that replays on a {@link VirtualThreadCommandBus} or a
     * {@link StreamRune} always reads with that bus's registry ({@link
     * VirtualThreadCommandBus#commandTypes()}) and needs none; given one beside such a bus, {@link
     * #build()} only checks it against the bus's and reads with the bus's.
     *
     * <p>The check compares canonical names in both directions: every class of the bus's registry
     * resolves under its canonical name to itself in the given registry, and every class of the
     * given registry resolves under its canonical name to itself in the bus's. A {@link
     * CommandTypeRegistry} does not list its aliases, so they are not compared; since the bus's
     * registry is the one read, the given registry's aliases are never used.
     *
     * @param commandTypeRegistry the registry; {@code null} clears it
     * @return this builder
     */
    public Builder commandTypeRegistry(CommandTypeRegistry commandTypeRegistry) {
      this.commandTypeRegistry = commandTypeRegistry;
      return this;
    }

    /**
     * Sets the clock the runner reads "now" from for due-window evaluation and the timestamps it
     * stamps on retry attempts. Defaults to {@link Clock#systemUTC()}; inject a fixed or stepping
     * clock to test backoff boundaries deterministically.
     *
     * @param clock the clock that the runner reads the current time from
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = clock;
      return this;
    }

    /**
     * Overrides the monotonic time the drain budget is measured on; for tests. Production uses
     * {@link System#nanoTime()}.
     */
    Builder drainTicker(LongSupplier drainTicker) {
      this.drainTicker = Objects.requireNonNull(drainTicker, "drainTicker is required");
      return this;
    }

    /**
     * Sets the single-active-consumer leadership coordinator. Optional; defaults to {@link
     * SubscriptionLeadership#NOOP} (always leader), which makes multi-instance and single-instance
     * behavior identical. When a real leadership is injected, only the leader for the fixed
     * dead-letter-retry consumer name polls and retries; non-leaders skip the poll entirely. The
     * on-demand {@link DeadLetterRetryRunner#retry(CommandId)} admin path is never gated.
     *
     * @param leadership the single-active-consumer leadership coordinator
     * @return this builder
     */
    public Builder leadership(SubscriptionLeadership leadership) {
      this.leadership = Objects.requireNonNull(leadership, "leadership is required");
      return this;
    }

    /**
     * Sets the metrics collector. Optional; defaults to {@link StreamRuneMetrics#NOOP}. When wired
     * (e.g. by the framework auto-configs), the runner emits {@code streamrune.dlq.exhausted}
     * (tagged by command type) plus an ERROR log each time a dead-letter entry exhausts every retry
     * and is permanently dropped/abandoned — the terminal signal for a permanently-lost command.
     *
     * @param metrics the metrics collector
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, METRICS_REQUIRED);
      return this;
    }

    /**
     * Sets the command-inbox retention window — the {@code retentionMaxAge} of the {@link
     * InboxRetentionSweeper} that prunes the bus's inbox ({@code
     * streamrune.inbox.retention-max-age} in the integrations, which pass it here). With it, the
     * runner refuses to replay a keyed entry whose command was first received longer ago than the
     * window ({@link RetryOutcome#STALE_REPLAY_BLOCKED}). Zero or negative means the inbox is never
     * pruned, so no key goes stale and nothing is refused.
     *
     * <p>Not set, or {@code null}, the runner takes the window its bus was given ({@link
     * VirtualThreadCommandBus.Builder#inboxRetentionMaxAge(Duration)}). When the bus has none
     * either, the runner cannot know the window and refuses no entry. A replay that counts no
     * attempt ({@link RetryOutcome#NOT_COUNTED}) can then go on after the inbox pruned the key, and
     * a command its caller has sent again runs a second time. {@link DeadLetterRetryRunner#start()}
     * logs one {@code WARN} for a bus with an inbox in that case. Set the window, or {@link
     * Duration#ZERO} when nothing prunes the inbox.
     *
     * @param inboxRetentionMaxAge the command-inbox retention window
     * @return this builder
     */
    public Builder inboxRetentionMaxAge(Duration inboxRetentionMaxAge) {
      this.inboxRetentionMaxAge = inboxRetentionMaxAge;
      return this;
    }

    /**
     * How long {@link DeadLetterRetryRunner#close()} waits for the replay in flight before it gives
     * up with a WARN. It counts from the first close(); a later one waits for what is left of it,
     * but for one second at least, or for a shorter timeout as a whole. Defaults to 30 seconds.
     * {@link #build()} refuses {@code null} and less than one millisecond.
     *
     * @param timeout the longest wait of a close
     * @return this builder
     */
    public Builder stopTimeout(Duration timeout) {
      this.stopTimeout = timeout;
      return this;
    }

    /**
     * The registry the runner reads stored command types with: the bus's when it can read one (a
     * given registry is then only compared with it), otherwise the one given.
     */
    private CommandTypeRegistry resolveCommandTypes() {
      CommandTypeRegistry busTypes =
          switch (commandBus) {
            case VirtualThreadCommandBus bus -> bus.commandTypes();
            case StreamRune facade -> facade.commandTypes();
            default -> null;
          };
      if (busTypes == null) {
        if (commandTypeRegistry == null) {
          throw new IllegalArgumentException(
              "commandTypeRegistry is required: the command bus "
                  + commandBus.getClass().getName()
                  + " is not a VirtualThreadCommandBus or a StreamRune, so the runner cannot read"
                  + " the registry it names commands with. Pass the CommandTypeRegistry the bus"
                  + " was built with (VirtualThreadCommandBus#commandTypes())");
        }
        return commandTypeRegistry;
      }
      if (commandTypeRegistry == null || commandTypeRegistry == busTypes) {
        return busTypes;
      }
      requireSameCanonicalNames(busTypes, commandTypeRegistry, "its command bus", "the given");
      requireSameCanonicalNames(commandTypeRegistry, busTypes, "the given registry", "the bus's");
      // Only the bus's registry resolves the bus's entries: the given one was an argument to check.
      return busTypes;
    }

    /**
     * Refuses when a canonical name of {@code from} resolves, in {@code to}, to another class or to
     * none.
     */
    private static void requireSameCanonicalNames(
        CommandTypeRegistry from, CommandTypeRegistry to, String fromLabel, String toLabel) {
      for (Class<?> type : from.registeredTypes()) {
        String name = from.commandTypeOf(type);
        Optional<Class<?>> resolved = to.resolveCommandType(name);
        if (resolved.isEmpty() || resolved.get() != type) {
          throw new IllegalArgumentException(
              ("The command type registry given to the dead-letter runner disagrees with the"
                      + " registry of its command bus: %s names %s '%s', and %s registry resolves"
                      + " that name to %s. The runner reads with the bus's registry; build it"
                      + " without commandTypeRegistry(...), or pass the registry the bus was built"
                      + " with")
                  .formatted(
                      fromLabel,
                      type.getName(),
                      LogSanitizer.sanitizeForLog(name),
                      toLabel,
                      resolved.map(Class::getName).orElse("no class")));
        }
      }
    }

    /**
     * Builds the runner.
     *
     * @return the runner
     */
    public DeadLetterRetryRunner build() {
      if (deadLetterQueue == null) {
        throw new IllegalArgumentException("deadLetterQueue is required");
      }
      if (policy == null) {
        throw new IllegalArgumentException("policy is required");
      }
      if (commandBus == null) {
        throw new IllegalArgumentException("commandBus is required");
      }
      // Mirrors ProjectionFencingPolicy.requireFencingCapable — real (multi-replica)
      // leadership paired with a bus that cannot dedup a keyed replay turns the leadership gate
      // into theatre. The gate makes exactly one replica POLL, but that is not the same as exactly
      // one replica EXECUTING a given entry: a stale leader (resumed after a GC/VM pause, past its
      // lease TTL, still working through a batch it already fetched) racing a fresh one has
      // nothing to stop it re-executing the same entry, because executeReplay's fallback — the
      // unkeyed CommandBus#execute(Command) — is exactly the path taken when
      // supportsIdempotentExecution() is false: no inbox, no cross-instance dedup, no protection
      // at all. That is a configuration error, not a degraded mode, so it is rejected here, before
      // any traffic — the inbox-less bus remains a fully supported shape for a single instance
      // (SubscriptionLeadership.NOOP), just not paired with real leadership.
      if (leadership != SubscriptionLeadership.NOOP && !commandBus.supportsIdempotentExecution()) {
        throw new IllegalArgumentException(
            "DeadLetterRetryRunner was configured with single-active-consumer leadership ("
                + leadership.getClass().getName()
                + ") but its CommandBus does not support idempotent execution"
                + " (supportsIdempotentExecution() == false, i.e. no CommandInbox is configured)."
                + " The leadership gate only makes ONE replica POLL per cycle — it does not fence a"
                + " stale leader (one that resumed after a GC/VM pause, past its lease TTL) out of"
                + " a batch it already fetched, and without an inbox-backed idempotency key a stale"
                + " leader's replay and a fresh leader's replay of the same entry both execute,"
                + " emitting duplicate domain events. Wire a CommandBus with CommandInbox support"
                + " (all three integrations auto-configure one whenever a DataSource is present),"
                + " or — if exactly one instance runs this runner — leave leadership unconfigured"
                + " so it defaults to SubscriptionLeadership.NOOP (unfenced, single-instance).");
      }
      if (objectMapper == null) {
        throw new IllegalArgumentException("objectMapper is required");
      }
      if (pollInterval == null || pollInterval.isNegative() || pollInterval.isZero()) {
        throw new IllegalArgumentException(
            "pollInterval must be non-null and positive (Duration.ZERO causes a tight spin loop)");
      }
      if (clock == null) {
        throw new IllegalArgumentException("clock is required");
      }
      if (batchSize < 1) {
        throw new IllegalArgumentException(
            "batchSize must be at least 1 (0 would retry nothing, forever), was " + batchSize);
      }
      StopTimeouts.require(stopTimeout);
      CommandTypeRegistry commandTypes = resolveCommandTypes();
      return new DeadLetterRetryRunner(
          deadLetterQueue,
          commandBus,
          objectMapper,
          policy,
          pollInterval,
          batchSize,
          commandTypes,
          clock,
          leadership,
          metrics,
          inboxRetentionMaxAge != null ? inboxRetentionMaxAge : windowOfTheBus(),
          stopTimeout,
          drainTicker);
    }

    /** The inbox window the runner's bus was given, or {@code null} when it names none. */
    private Duration windowOfTheBus() {
      CommandBus bus = commandBus instanceof StreamRune facade ? facade.commandBus() : commandBus;
      if (!(bus instanceof VirtualThreadCommandBus known) || !known.statesInboxRetention()) {
        return null;
      }
      Duration window = known.inboxRetentionMaxAge();
      return window == null ? Duration.ZERO : window;
    }
  }
}
