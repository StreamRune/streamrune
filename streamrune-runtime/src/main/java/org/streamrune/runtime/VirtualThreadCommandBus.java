package org.streamrune.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Modifier;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateHistory;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.AggregateState;
import org.streamrune.core.AsyncCommandBus;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandBus.CommandResult;
import org.streamrune.core.CommandBusClosedException;
import org.streamrune.core.CommandBusOverloadedException;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.CommandInterceptor.CommandContext;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.Decider;
import org.streamrune.core.DeciderRegistrations;
import org.streamrune.core.DerivedCommandNaming;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.Internal;
import org.streamrune.core.LockException;
import org.streamrune.core.NoDeciderException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.ScopedValueReads;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.UnregisteredCommandClassException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.TraceId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.EventAppendSupport;
import org.streamrune.runtime.jdbc.StorableJson;

/**
 * Command bus implementation that processes each command on a virtual thread with locking, retry on
 * optimistic lock conflicts, and optional snapshotting.
 *
 * <p>The bus names every event it appends through its {@link Builder#eventTypeRegistry
 * EventTypeRegistry}: an event is stored under {@link EventTypeRegistry#eventTypeOf} of its class.
 * An event whose class the registry has no name for fails the command with {@link
 * org.streamrune.core.UnregisteredEventClassException} before the event store is called, so nothing
 * of the command is written.
 *
 * <p>The bus names every command once, when it is dispatched, through its {@link #commandTypes()
 * CommandTypeRegistry}: before the inbox lookup, the interceptors and the decider. That one name is
 * what the command inbox records for a keyed command, what a dead-letter entry stores, what {@link
 * CommandContext#commandType()} carries to the interceptors (the audit row, the {@code
 * command/<name>} span, the {@code command.type} metric tag) and what the async command's thread is
 * named after. Without a registry of the application's ({@link Builder#commandTypeRegistry}) the
 * bus derives one from its decider registrations ({@link DerivedCommandTypes}), with the {@link
 * Builder#commandNames CommandNames} the application gives. A command whose class has no name is
 * refused with {@link UnregisteredCommandClassException} before anything about it is written.
 */
public final class VirtualThreadCommandBus implements CommandBus, AsyncCommandBus, AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(VirtualThreadCommandBus.class);

  private static final Duration DEFAULT_LOCK_TIMEOUT = Duration.ofSeconds(5);

  /**
   * Marker for command executions that replay an existing dead-letter-queue entry. DLQ retry
   * infrastructure (e.g. {@link DeadLetterRetryRunner}) binds this to {@code true} around {@code
   * execute(...)}, beside {@link #DLQ_REPLAY_ENTRY}: the replayed command's failure is NOT
   * published to the DLQ again — the retry infrastructure already tracks attempts on the original
   * entry, and republishing would create a new entry on every retry cycle (unbounded entry
   * multiplication) — and an authorization interceptor whose resolver needs a request may complete
   * it under the {@code dlq-replay} system principal.
   *
   * <p>The marker belongs to the replayed command alone. A dispatch that is the replay ({@link
   * ReplayedEntry#isOf}) while the entry is not claimed claims it for its run, and the claim ends
   * when that dispatch returns: a decorator's second dispatch of the replayed command (a retry) is
   * the replay again. Every command dispatched while a claiming dispatch runs (from an interceptor,
   * an inline projection, a listener on the same thread, an asynchronous dispatch), whatever it
   * equals and whatever key it carries, binds the marker to {@code false} for its own run. Such a
   * command is a dispatch like any other: its failure is dead-lettered, and it is authorized as the
   * user the replay binds, with no system principal. A marker bound without an entry marks no
   * replay.
   *
   * <p>Bound by the runtime only; application code does not bind it.
   *
   * @hidden
   */
  @Internal public static final ScopedValue<Boolean> DLQ_REPLAY = ScopedValue.newInstance();

  /**
   * The command a dead-letter replay re-dispatches, the stream of its entry and the key it replays
   * under, bound beside {@link #DLQ_REPLAY} by {@link DeadLetterRetryRunner}. It tells the replayed
   * command from the commands dispatched while it runs ({@link ReplayedEntry#isOf}). The bus
   * refuses the replayed command when its registration and id extractor give another stream than
   * the entry's, before the inbox lookup and the interceptors: the entry's stream is its second
   * discriminator, as the stream of an inbox row is, and a command name reused for another class
   * over time, or a name pinned on the wrong class, targets another stream whenever the two classes
   * target different aggregate types or ids. A command dispatched while the replayed one runs (from
   * an interceptor, an inline projection, a listener on the same thread) finds the entry claimed
   * and is not compared: it targets its own stream by design.
   *
   * <p>Bound by the runtime only; application code does not bind it.
   *
   * @hidden
   */
  @Internal
  public static final ScopedValue<ReplayedEntry> DLQ_REPLAY_ENTRY = ScopedValue.newInstance();

  /**
   * The command a dead-letter replay re-dispatches, as the runner deserialized it, the stream its
   * entry was stored for, and the key the replay runs under.
   *
   * @param command the replayed command instance; once claimed, the instance the bus runs
   * @param streamId the entry's stream, or {@code null} when the entry has none
   * @param key the key the replay runs under: the entry's own, or {@code dlq-replay:<commandId>}
   * @param claimed whether a dispatch has claimed the entry: the replayed command is running, and a
   *     dispatch that finds the entry claimed is a command dispatched while it runs
   * @param outlivedItsKey whether, at the time it is asked, the inbox may have pruned the row that
   *     answers this replay; the bus asks after a lookup that found none
   * @hidden
   */
  @Internal
  public record ReplayedEntry(
      Command command,
      StreamId streamId,
      IdempotencyKey key,
      boolean claimed,
      BooleanSupplier outlivedItsKey) {
    /**
     * Checks the arguments.
     *
     * @throws NullPointerException if {@code command} or {@code key} is {@code null}
     */
    public ReplayedEntry {
      Objects.requireNonNull(command, "command is required");
      Objects.requireNonNull(key, "key is required");
      Objects.requireNonNull(outlivedItsKey, "outlivedItsKey is required");
    }

    /**
     * An entry whose key the inbox keeps.
     *
     * @param command the replayed command instance
     * @param streamId the entry's stream, or {@code null} when the entry has none
     * @param key the key the replay runs under
     * @param claimed whether a dispatch has claimed the entry
     */
    public ReplayedEntry(Command command, StreamId streamId, IdempotencyKey key, boolean claimed) {
      this(command, streamId, key, claimed, () -> false);
    }

    /**
     * An entry not yet claimed by a dispatch, whose key the inbox keeps.
     *
     * @param command the replayed command instance
     * @param streamId the entry's stream, or {@code null} when the entry has none
     * @param key the key the replay runs under
     */
    public ReplayedEntry(Command command, StreamId streamId, IdempotencyKey key) {
      this(command, streamId, key, false);
    }

    /** This entry, claimed by the dispatch of {@code replayedCommand}. */
    ReplayedEntry claimedBy(Command replayedCommand) {
      return new ReplayedEntry(replayedCommand, streamId, key, true, outlivedItsKey);
    }

    /**
     * Whether a dispatch of {@code candidate} under {@code candidateKey}, met while the entry is
     * not yet claimed, is the replay of this entry: the instance the runner handed the bus, an
     * equal command of the same class (a decorator between the runner and the bus that copies it),
     * or a command of the same class presented under the replay's key (one that rebuilds it). A
     * dispatch that is claims the entry for its run; whatever is dispatched while it runs is not
     * compared.
     *
     * @param candidate the command being dispatched
     * @param candidateKey the key it is dispatched under, or {@code null}
     * @return whether it is the replayed command
     */
    public boolean isOf(Command candidate, IdempotencyKey candidateKey) {
      if (candidate == command) {
        return true;
      }
      // An equal copy, or a copy rebuilt under the replay's key: of the replayed command's class.
      return candidate.getClass() == command.getClass()
          && (command.equals(candidate) || (candidateKey != null && key.equals(candidateKey)));
    }
  }

  /**
   * Default {@link Builder#dlqEligible(Predicate)}: excludes permanent rejections — {@link
   * DomainException} (including {@code ValidationException}/{@code AuthorizationException}), {@link
   * IllegalArgumentException}, and a {@link SubjectForgottenException} anywhere in the cause chain
   * — from the dead letter queue. A business rejection is a correct, final answer from the domain,
   * and replaying it from the DLQ would blindly re-append a command the domain already, correctly
   * rejected. A command targeting a crypto-shredded (GDPR-erased) subject is permanent for a second
   * reason too: dead-lettering it would persist the subject's identifier (potentially PII) in
   * {@code dead_letter_queue.error_message}, so the erasure flow itself would re-materialize the
   * data it erased.
   *
   * <p>This is {@link CommandFailureClassification#DLQ_ELIGIBLE} — derived from the same {@code
   * isPermanentRejection} definition {@link
   * CircuitBreakerCommandInterceptor#INFRASTRUCTURE_FAILURES} derives from, not a second copy that
   * claims to mirror it (the two copies had already drifted on exactly the forgotten-subject
   * clause). The two predicates are not IDENTICAL, by design — a deterministic per-aggregate
   * stored-data failure ({@link CommandFailureClassification#isDeterministicPerAggregate}) IS
   * dead-lettered here (the entry, marked by its {@code errorType}, is the durable operator signal)
   * while it is excluded from the breaker's threshold, and so is a reader behind the stored schema
   * ({@link CommandFailureClassification#isReaderBehindStoredSchema}), whose replay succeeds on an
   * upgraded replica. See the {@link CommandFailureClassification} matrix.
   */
  public static final Predicate<Throwable> DEFAULT_DLQ_ELIGIBLE =
      CommandFailureClassification.DLQ_ELIGIBLE;

  /**
   * Payload persisted for a dead-letter entry whose command could not be serialized (e.g. the
   * crypto module's fail-fast {@code CryptoOperationException}), or serialized to JSON a store
   * cannot hold or the queue's reader cannot read back (a U+0000 in a text field, a number {@code
   * jsonb} refuses: {@link StorableJson}). The literal JSON {@code null} is a valid JSON value, so
   * it survives {@code PostgresDeadLetterQueue}'s {@code ?::jsonb} cast (no silent drop) and
   * carries no {@code @Encrypted} PII, which a {@code command.toString()} fallback would re-emit.
   * The command type and error metadata are still recorded on the entry.
   */
  private static final String METADATA_ONLY_PAYLOAD = "null";

  /**
   * Per thread, the streams whose lock this thread holds via {@link #acquireLockTimed}. {@code
   * postCommitAfterPhase} runs inside the stream lock's try-with-resources, so a nested same-thread
   * dispatch from inside {@code after()} (e.g. an INLINE process-manager projection dispatching a
   * follow-up command) against the SAME stream must re-enter rather than re-acquire. {@link
   * LocalStripedLocker}'s {@link java.util.concurrent.locks.ReentrantLock} would re-enter for free,
   * but {@code PgAdvisoryLocker} checks out a NEW pool connection and takes a session-scoped
   * advisory lock on every {@link AggregateLocker#acquireLock} call, so the identical pattern
   * self-blocks there until {@code lock_timeout} instead. Tracking reentrancy here —
   * locker-agnostic, {@code PgAdvisoryLocker} itself is unchanged — makes every locker reentrant on
   * the same thread for the same stream uniformly. Two aggregate types sharing an id value are two
   * streams: a nested dispatch into the other type takes its own lock.
   */
  private final ThreadLocal<Set<StreamId>> heldStreamLocks = ThreadLocal.withInitial(HashSet::new);

  /** No-op lock handle returned by {@link #acquireLockTimed} for a reentrant acquisition. */
  private static final AutoCloseable NOOP_LOCK = () -> {};

  private final EventStore eventStore;
  private final EventTypeRegistry eventTypeRegistry;

  /** The registry every command is named through: the one given, or the derived one. */
  private final CommandTypeRegistry commandTypes;

  /** What the builder was given, for the integrations' start-up validator; either may be null. */
  private final CommandNames givenCommandNames;

  private final CommandTypeRegistry givenCommandTypeRegistry;
  private final AggregateLocker locker;
  private final RetryPolicy retryPolicy;
  private final SnapshotPolicy snapshotPolicy;
  private final Duration lockTimeout;
  private final Map<
          Class<?>, DeciderRegistration<?, ? extends AggregateState, ? extends DomainEvent>>
      registry;
  private final ObjectMapper objectMapper;

  /**
   * The rules of a stored value over {@link #objectMapper}, which the command payload of a
   * dead-letter entry meets; {@code null} without a mapper (and so without a dead-letter queue).
   */
  private final StorableJson storablePayloads;

  private final DeadLetterQueue deadLetterQueue;
  private final StreamRuneMetrics metrics;
  private final List<CommandInterceptor> interceptors;

  /**
   * The command classes a dispatch found to need no enforcement this bus lacks. A class that needs
   * it is not added: its next dispatch is refused again. Bounded by the classes the bus names.
   */
  private final Set<Class<?>> authorizationChecked = ConcurrentHashMap.newKeySet();

  /**
   * The interceptor whose {@code command/{CommandType}} span the events of a command link to, the
   * first traced {@link TracingCommandInterceptor} of the chain, whether {@link Builder#tracing}
   * added it or the application registered it; {@code null} when the chain holds none. {@link
   * #buildMetadata} reads the span of the executing command from it.
   */
  private final TracingCommandInterceptor commandSpans;

  /**
   * The tracing whose {@link StreamRuneTracing#propagating(Runnable)} carries the caller's trace
   * context to an {@code executeAsync} command: the tracing of {@link #commandSpans} when the chain
   * holds one, else the tracing the bus was built with, so the store's and the locker's spans of
   * the command join the caller's trace too.
   */
  private final StreamRuneTracing asyncTracing;

  private final UnaryOperator<Runnable> asyncTaskWrapper;
  private final Supplier<StreamRuneContext.RequestContext> unboundRequestContext;

  /** Whether this bus was built with the opt-out of {@code GraalJitGuard}. */
  private final boolean allowGraalJit;

  private final Clock clock;
  private final CommandInbox commandInbox;
  private final Predicate<Throwable> dlqEligible;
  private final DeadLetterRetryPolicy deadLetterRetryPolicy;
  private final Duration inboxRetentionMaxAge;
  private final boolean statesInboxRetention;
  // Cleared the first time the queue answers findByIdempotencyKey with
  // UnsupportedOperationException: such a queue stores an entry for every failed send, and the bus
  // does not ask again.
  private volatile boolean deadLetterLookupSupported = true;

  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final AtomicInteger inFlightCommands = new AtomicInteger(0);
  // Admission control for executeAsync ONLY — the synchronous execute
  // path is bounded by the caller's own threads and is deliberately not gated by this. A fair
  // Semaphore (FIFO on contention) so a submission burst is rejected in arrival order rather than
  // an arbitrary one once the budget is exhausted.
  private final Semaphore asyncAdmission;
  private final int maxInFlightAsyncCommands;

  private VirtualThreadCommandBus(
      Builder builder, List<CommandInterceptor> interceptors, boolean allowGraalJit) {
    this.allowGraalJit = allowGraalJit;
    this.eventStore = builder.eventStore;
    this.eventTypeRegistry = builder.eventTypeRegistry;
    this.commandTypes = builder.resolvedCommandTypes;
    this.givenCommandNames = builder.commandNames;
    this.givenCommandTypeRegistry = builder.commandTypeRegistry;
    this.locker = builder.locker;
    this.retryPolicy = builder.retryPolicy;
    this.snapshotPolicy = builder.snapshotPolicy;
    this.lockTimeout = builder.lockTimeout;
    // Insertion order is load-bearing: findRegistration() scans linearly and the first
    // registered assignable type must win deterministically. Map.copyOf would discard it.
    this.registry = Collections.unmodifiableMap(new LinkedHashMap<>(builder.registry));
    this.objectMapper = builder.objectMapper;
    this.storablePayloads =
        builder.objectMapper == null ? null : new StorableJson(builder.objectMapper);
    this.deadLetterQueue = builder.deadLetterQueue;
    this.metrics =
        GuardedMetrics.of(
            Objects.requireNonNull(builder.metrics, "metrics is required"),
            "VirtualThreadCommandBus");
    this.interceptors = List.copyOf(interceptors);
    this.commandSpans = commandSpansOf(this.interceptors);
    this.asyncTracing = commandSpans != null ? commandSpans.tracing() : builder.tracing;
    this.asyncTaskWrapper = builder.asyncTaskWrapper;
    this.unboundRequestContext = builder.unboundRequestContext;
    this.clock = builder.clock != null ? builder.clock : Clock.systemUTC();
    this.commandInbox = builder.commandInbox;
    this.dlqEligible = builder.dlqEligible != null ? builder.dlqEligible : DEFAULT_DLQ_ELIGIBLE;
    this.deadLetterRetryPolicy =
        builder.deadLetterRetryPolicy != null
            ? builder.deadLetterRetryPolicy
            : DeadLetterRetryPolicy.DEFAULT;
    // Zero or negative is the inbox sweeper's "pruning disabled", which DeadLetterRetryRunner
    // normalizes the same way: no entry is ever too old.
    this.statesInboxRetention = builder.inboxRetentionMaxAge != null;
    this.inboxRetentionMaxAge =
        builder.inboxRetentionMaxAge == null
                || builder.inboxRetentionMaxAge.isZero()
                || builder.inboxRetentionMaxAge.isNegative()
            ? null
            : builder.inboxRetentionMaxAge;
    this.asyncAdmission = new Semaphore(builder.maxInFlightAsyncCommands, true);
    this.maxInFlightAsyncCommands = builder.maxInFlightAsyncCommands;
    // A live gauge so the metrics endpoint always reads the CURRENT in-flight count on every
    // scrape, independent of whether anything happens to push a value in between (mirrors
    // registerSubscriptionLagGauge's rationale). inFlightCommands already counts both the
    // synchronous and async paths together — the same counter close() drains against.
    this.metrics.registerInFlightCommandsGauge(inFlightCommands::get);
  }

  /**
   * Creates a new builder for configuring the command bus.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  @Override
  public <C extends Command> CommandResult execute(C command) {
    // Count first, then check the closed flag. The reverse order is a check-then-act race: a
    // thread could pass the check, get preempted before incrementing, and run the command after
    // close() observed zero in-flight commands and returned.
    inFlightCommands.incrementAndGet();
    if (closed.get()) {
      inFlightCommands.decrementAndGet();
      throw new CommandBusClosedException("Command bus is closed, cannot accept new commands");
    }
    try {
      return executeCountedInTheCallersContext(command, null, null);
    } finally {
      inFlightCommands.decrementAndGet();
    }
  }

  /**
   * The dead-letter retry policy this bus answers a keyed re-send by ({@link
   * Builder#deadLetterRetryPolicy}), for {@link DeadLetterRetryRunner} to compare with its own.
   */
  DeadLetterRetryPolicy deadLetterRetryPolicy() {
    return deadLetterRetryPolicy;
  }

  /**
   * The command-inbox retention window this bus answers a keyed re-send by ({@link
   * Builder#inboxRetentionMaxAge}), or {@code null} when it has none, for {@link
   * DeadLetterRetryRunner} to compare with its own.
   */
  Duration inboxRetentionMaxAge() {
    return inboxRetentionMaxAge;
  }

  /**
   * Whether the builder was given an inbox window; zero or negative, an inbox that is never pruned,
   * is one.
   */
  boolean statesInboxRetention() {
    return statesInboxRetention;
  }

  /**
   * Reports whether a {@link CommandInbox} was configured on this bus. When {@code false}, {@link
   * #execute(Command, IdempotencyKey)} throws {@link IllegalStateException} rather than executing —
   * callers that need to choose between keyed and unkeyed execution (e.g. {@link
   * DeadLetterRetryRunner}) must check this up front instead of catching that exception.
   */
  @Override
  public boolean supportsIdempotentExecution() {
    return commandInbox != null;
  }

  /**
   * Whether this bus was built with the opt-out of {@code GraalJitGuard} ({@link
   * Builder#allowGraalJit(boolean)}, or the system property {@value GraalJitGuard#ALLOW_PROPERTY}).
   *
   * @return {@code true} when a JVM the guard refuses would start with an {@code ERROR} line
   */
  public boolean allowsGraalJit() {
    return allowGraalJit;
  }

  /**
   * {@inheritDoc}
   *
   * <p>The event store's {@link EventStore#sagaFenceStorageIdentity()}: this bus hands every keyed
   * append the saga to fence it against ({@code fenceOrigin}) — for a command a saga handed it, the
   * handed saga when the command is a fenced forward command; for any other command, the forward
   * marker bound for its key ({@code StreamRuneContext.sagaForwardOf}) — and the event store fences
   * it.
   */
  @Override
  public Object sagaFenceStorageIdentity() {
    return eventStore.sagaFenceStorageIdentity();
  }

  @Override
  public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
    // The saga a saga dispatch handed this dispatch beside its scoped values, taken first, so a
    // command dispatched inside this one is not compared with it. Only the saga's own command takes
    // it: a keyed command a bus decorator dispatches first on this thread leaves it in place.
    SagaDispatchOffer dispatched = SagaDispatchOffer.take(command, key);
    try {
      return executeKeyed(command, key, dispatched);
    } finally {
      // The offer is claimed for the run of this dispatch alone: a command dispatched while it
      // runs finds none, and a second dispatch of the saga's command by a decorator in front of
      // the bus (a retry) is the saga's again. Saga dispatch withdraws it when its call returns.
      if (dispatched != null) {
        dispatched.giveBack();
      }
    }
  }

  private <C extends Command> CommandResult executeKeyed(
      C command, IdempotencyKey key, SagaDispatchOffer dispatched) {
    Objects.requireNonNull(key, "idempotencyKey is required");
    if (commandInbox == null) {
      throw new IllegalStateException(
          "execute(command, key) requires a CommandInbox; none was configured on this bus");
    }
    // The inbox pre-check is NOT done here: it must run inside executeCounted(), after the
    // interceptors' before() chain, so an idempotent replay is still authorized/validated/audited
    // like any other execution. See executeCounted() for the check itself.
    inFlightCommands.incrementAndGet();
    if (closed.get()) {
      inFlightCommands.decrementAndGet();
      throw new CommandBusClosedException("Command bus is closed, cannot accept new commands");
    }
    try {
      return executeCountedInTheCallersContext(command, key, dispatched);
    } finally {
      inFlightCommands.decrementAndGet();
    }
  }

  /**
   * Runs {@link #executeCounted} on the calling thread, with {@link StreamRuneContext#CURRENT}
   * bound to the {@link Builder#unboundRequestContext(Supplier) unbound-request-context source}'s
   * answer when nothing binds it here. Every reader of the context in the dispatch — the
   * correlation id the bus chooses, the interceptors, the events' metadata — then sees that one
   * context.
   */
  private <C extends Command> CommandResult executeCountedInTheCallersContext(
      C command, IdempotencyKey key, SagaDispatchOffer dispatched) {
    StreamRuneContext.RequestContext fromSource = requestContextOfAnUnboundCaller();
    if (fromSource == null) {
      return executeCounted(command, key, dispatched);
    }
    return ScopedValue.where(StreamRuneContext.CURRENT, fromSource)
        .call(() -> executeCounted(command, key, dispatched));
  }

  /**
   * The request context of the caller on this thread: {@link StreamRuneContext#CURRENT} when it is
   * bound, otherwise the {@link Builder#unboundRequestContext(Supplier) source}'s answer. {@link
   * SagaCommandDispatch} reads the ambient context of a saga dispatch through it, so a saga replay
   * an operator runs from a request records the operator on every thread the source reaches.
   *
   * @return the context, or {@code null} when there is none
   */
  StreamRuneContext.RequestContext callerRequestContext() {
    return ScopedValueReads.isBound(StreamRuneContext.CURRENT)
        ? ScopedValueReads.valueOrNull(StreamRuneContext.CURRENT)
        : requestContextOfAnUnboundCaller();
  }

  /**
   * Refuses the dispatch in progress when the bindings it reads are not the ones the saga dispatch
   * that handed it {@code dispatched} made: the bound cause must carry that saga's origin and
   * causation id, the bound context that saga's correlation id, {@link
   * StreamRuneContext#SAGA_OWNED} must be bound to {@code TRUE}, and a fenced forward command's
   * forward marker must name that saga for {@code key}. The refusal is logged once at {@code WARN},
   * with what the dispatch read bound ({@link BoundCorrelationId#bindingsRead()}), before anything
   * of the command is looked up.
   *
   * @throws SagaBindingsMismatchException if they differ
   */
  static void refuseUnlessTheSagaDispatchsBindings(
      SagaDispatchOffer dispatched, Class<?> commandType, IdempotencyKey key) {
    SagaOrigin origin = dispatched.origin();
    StreamRuneContext.DispatchCause cause = StreamRuneContext.cause();
    StreamRuneContext.RequestContext context = StreamRuneContext.capture();
    boolean asDispatched =
        cause != null
            && origin.equals(cause.sagaOrigin())
            && Objects.equals(dispatched.causationId(), cause.causationId())
            && context != null
            && origin.correlationId().equals(context.correlationId())
            && StreamRuneContext.isSagaDispatch()
            && (!dispatched.forwardFenced() || origin.equals(StreamRuneContext.sagaForwardOf(key)));
    if (!asDispatched) {
      SagaBindingsMismatchException refused = new SagaBindingsMismatchException();
      LOG.warn(
          "Refusing command {}: {}. Read bound {}",
          commandType.getSimpleName(),
          refused.getMessage(),
          BoundCorrelationId.bindingsRead());
      throw refused;
    }
  }

  /**
   * The request context the {@link Builder#unboundRequestContext(Supplier) source} answers for the
   * calling thread when {@link StreamRuneContext#CURRENT} is not bound on it; {@code null} when
   * {@code CURRENT} is bound (to whatever value), when no source is configured, and when the source
   * answers none.
   */
  private StreamRuneContext.RequestContext requestContextOfAnUnboundCaller() {
    if (unboundRequestContext == null || ScopedValueReads.isBound(StreamRuneContext.CURRENT)) {
      return null;
    }
    return unboundRequestContext.get();
  }

  /**
   * Executes a command that is already counted as in-flight and admitted past the closed check.
   * {@link #executeAsync} invokes this directly from its spawned thread: the async command was
   * admitted and counted at submission time, so during close() it drains to completion instead of
   * being re-checked — and spuriously rejected — when its thread starts.
   *
   * @param key nullable idempotency key; {@code null} for unkeyed (hot-path) execution
   */
  private <C extends Command> CommandResult executeCounted(
      C command, IdempotencyKey key, SagaDispatchOffer dispatched) {
    if (dispatched == null && StreamRuneContext.isSagaDispatch()) {
      // A saga's command is running on this thread, and this dispatch did not take its offer: a
      // command dispatched while it runs (from an interceptor, an inline projection, a listener, an
      // asynchronous dispatch). The saga marker belongs to the saga's own command alone, so this
      // one is a dispatch like any other — authorized as the bound user, with no saga system
      // principal. Its cause stays bound, as a continuation's does: its events carry the saga's
      // provenance.
      return ScopedValue.where(StreamRuneContext.SAGA_OWNED, Boolean.FALSE)
          .call(() -> executeCountedOfItsReplay(command, key, dispatched));
    }
    return executeCountedOfItsReplay(command, key, dispatched);
  }

  /**
   * Runs the dispatch under the replay marker that belongs to it: the first dispatch that is the
   * replay claims the entry; any other while the marker is bound — a command dispatched while the
   * replayed one runs, whatever it equals and whatever key it carries, or a dispatch that finds the
   * marker with no entry — runs with the marker {@code false}, dead-lettered and authorized like
   * any other.
   */
  private <C extends Command> CommandResult executeCountedOfItsReplay(
      C command, IdempotencyKey key, SagaDispatchOffer dispatched) {
    if (!Boolean.TRUE.equals(ScopedValueReads.valueOrNull(DLQ_REPLAY))) {
      return executeCountedAsDispatched(command, key, dispatched);
    }
    ReplayedEntry replayed = ScopedValueReads.valueOrNull(DLQ_REPLAY_ENTRY);
    if (replayed == null || replayed.claimed() || !replayed.isOf(command, key)) {
      return ScopedValue.where(DLQ_REPLAY, Boolean.FALSE)
          .call(() -> executeCountedAsDispatched(command, key, dispatched));
    }
    ReplayedEntry claimed = replayed.claimedBy(command);
    return ScopedValue.where(DLQ_REPLAY_ENTRY, claimed)
        .call(() -> executeCountedAsDispatched(command, key, dispatched));
  }

  private <C extends Command> CommandResult executeCountedAsDispatched(
      C command, IdempotencyKey key, SagaDispatchOffer dispatched) {
    if (BoundCorrelationId.inEffect() != null) {
      return executeCountedUnderItsCorrelationId(command, key, dispatched);
    }
    // Nothing names a correlation id for this dispatch: no saga origin, no request context (or one
    // without an id). The bus chooses it here, before the interceptors run, so that the audit row
    // of the command names the id its events carry. It belongs to this dispatch alone: a command
    // executed inside it with nothing bound passes here again and gets its own.
    return ScopedValue.where(BoundCorrelationId.GENERATED, IdGenerator.generateCorrelationId())
        .call(() -> executeCountedUnderItsCorrelationId(command, key, dispatched));
  }

  private <C extends Command> CommandResult executeCountedUnderItsCorrelationId(
      C command, IdempotencyKey key, SagaDispatchOffer dispatched) {
    // The metrics are guarded (GuardedMetrics), like every meter of the bus. This is the FIRST
    // statement of the command path and it sits outside the try below: a metrics backend that
    // threw here would stop the command before the decider, the interceptors or the DLQ ran.
    metrics.recordCommandDispatched();

    long start = System.nanoTime();
    // The callbacks owed to the interceptors whose before() completed; set once the chain starts.
    InterceptorCallbacks callbacks = null;
    // What this method is about to throw, for the metrics calls that run on its way out.
    Throwable propagating = null;
    try {
      // Extract the aggregate id and compose the stream id early: interceptors never observe a
      // null id or an invalid stream, and every later step — the veto result, the replay guard,
      // the lock, the load, the dead-letter request — uses this one stream id. Failures here
      // happen before any interceptor's before() ran, so no interceptor is notified. The refusal
      // of a reserved correlation id that is not the bound saga origin's is the first of them:
      // nothing of such a command is looked up, audited, retried, stored or dead-lettered.
      CommandTarget<C> target = resolveTarget(command, key, dispatched);
      DeciderRegistration<C, ?, ?> reg = target.reg();
      StreamId streamId = target.streamId();
      String commandType = target.commandType();
      CommandId commandId = IdGenerator.generateCommandId();
      Instant commandTimestamp = Instant.now();
      CommandContext beforeCtx =
          new CommandContext(
              command,
              commandType,
              commandId,
              reg.aggregateType(),
              target.aggregateId(),
              null,
              commandTimestamp);

      // Phase 1: before() in registration order. Track how many completed so callbacks are
      // only ever delivered to interceptors whose before() actually ran to completion.
      callbacks = new InterceptorCallbacks(beforeCtx);
      String shortCircuitedBy = runBefores(callbacks, beforeCtx, command, commandId, streamId);

      if (shortCircuitedBy != null) {
        return shortCircuit(commandType, streamId, shortCircuitedBy, callbacks);
      }

      // Idempotency pre-check: runs AFTER the interceptors' before() chain (so authorization,
      // validation, and audit interceptors observe a replay exactly like a fresh execution) and
      // BEFORE the aggregate is loaded and the handler runs (so a HIT never re-decides or
      // re-appends). A veto above already returned; only a HIT reachable here can short-circuit.
      // This is the fast path for a redelivery whose original has already committed; it runs
      // outside the aggregate lock, so a duplicate that OVERLAPS the original misses it — those are
      // caught by the second lookup under the lock in executeWithRetry.
      if (key != null) {
        CommandResult replayResult =
            replayIfAlreadyRecorded(command, commandType, key, streamId, callbacks);
        if (replayResult != null) {
          return replayResult;
        }
      }

      CommandResult result;
      try {
        result =
            executeWithRetry(
                new CommandDispatch<>(
                    command, commandType, commandId, streamId, commandTimestamp, key, dispatched),
                reg,
                // The after() phase, invoked from INSIDE executeWithRetry's
                // try-with-resources — i.e. while the per-stream lock is still held; see that
                // method's javadoc. notifyAfter() itself already swallows and logs every
                // interceptor's after() exception, so this can never turn a committed command into
                // a reported failure.
                callbacks);
      } catch (RuntimeException e) {
        callbacks.failed(failureItself(e, command));
        metrics.recordCommandFailed();
        throw e;
      }

      // The command succeeded and any produced events are committed. From here on nothing may
      // turn the result into a failure — a misreported failure would be replayed from the DLQ
      // and duplicate the committed events. after() was already invoked above, from INSIDE the
      // locked section (it must not run here, AFTER the aggregate lock is released: that
      // would let a second command's after() phase on the same aggregate interleave with — and
      // outrun — this one's; see executeWithRetry).
      metrics.recordCommandSucceeded();
      return result;
    } catch (Error e) {
      propagating = e;
      settleErrorLeavingTheCommand(e, callbacks);
      throw e;
    } catch (RuntimeException e) {
      propagating = e;
      throw e;
    } finally {
      recordCommandDuration(start, propagating, callbacks);
    }
  }

  /**
   * Refuses a command that declares {@code @RequireRole}/{@code @RequirePermission} on a bus
   * without the interceptor that enforces them. The build refuses every type the command type
   * registry lists. An application's own registry can name a class it does not list, and such a
   * command is met here first.
   */
  private void requireAuthorizationEnforced(Class<?> commandClass) {
    if (!authorizationChecked.contains(commandClass)) {
      AuthorizationConfigurationValidator.requireEnforcement(List.of(commandClass), interceptors);
      authorizationChecked.add(commandClass);
    }
  }

  /** The registration, name, aggregate id and stream id a command targets. */
  private record CommandTarget<C extends Command>(
      DeciderRegistration<C, ?, ?> reg,
      String commandType,
      AggregateId aggregateId,
      StreamId streamId) {}

  /**
   * Refuses a command whose bindings are not its own, then resolves its registration, aggregate id
   * and stream id. Nothing here notifies an interceptor: none has run yet. An exception is counted
   * as a failed command; an {@link Error} is counted by the caller, where every {@code Error} that
   * leaves the command is.
   */
  @SuppressWarnings("unchecked")
  private <C extends Command> CommandTarget<C> resolveTarget(
      C command, IdempotencyKey key, SagaDispatchOffer dispatched) {
    try {
      // A reserved correlation id is the framework's own: saga dispatch binds it together with
      // the saga's origin, and StreamRuneContext.continuing binds both for a saga-caused event.
      // Bound without that origin it came from something else, and executing the command would
      // store events, and an audit row, under a saga's correlation id that no saga caused.
      BoundCorrelationId.refuseForeignReserved(LOG, "command", command.getClass());
      if (dispatched != null) {
        refuseUnlessTheSagaDispatchsBindings(dispatched, command.getClass(), key);
      }
      DeciderRegistration<C, ?, ?> reg = (DeciderRegistration<C, ?, ?>) findRegistration(command);
      // The command's one name, before anything about it is looked up or written.
      String commandType = nameOf(command.getClass());
      requireAuthorizationEnforced(command.getClass());
      AggregateId aggregateId = reg.idExtractor().apply(command);
      if (aggregateId == null) {
        throw new IllegalArgumentException(
            "idExtractor returned null for command: " + command.getClass().getSimpleName());
      }
      StreamId streamId = StreamId.of(reg.aggregateType(), aggregateId);
      refuseAReplayOnAnotherStream(command, commandType, streamId);
      return new CommandTarget<>(reg, commandType, aggregateId, streamId);
    } catch (RuntimeException e) {
      metrics.recordCommandFailed();
      throw e;
    } catch (Exception undeclared) {
      // An Error is not caught here: it is counted where every Error that leaves the command is,
      // by the caller.
      //
      // A checked exception the id extractor does not declare: counted and wrapped like any
      // other failure of user code. No stream is known yet, so it is not a
      // CommandExecutionException, which names one.
      restoreInterrupt(undeclared);
      metrics.recordCommandFailed();
      throw new IllegalStateException(
          "The target of command " + command.getClass().getSimpleName() + " could not be resolved",
          undeclared);
    }
  }

  /**
   * The name of {@code commandClass} in this bus's registry. A custom registry whose {@code
   * commandTypeOf} throws {@link UnsupportedOperationException} cannot name the class: the command
   * is refused as an unnamed one.
   *
   * @throws UnregisteredCommandClassException if the registry has no name for the class
   */
  private String nameOf(Class<?> commandClass) {
    String name;
    try {
      name = commandTypes.commandTypeOf(commandClass);
    } catch (UnsupportedOperationException cannotName) {
      throw new UnregisteredCommandClassException(
          commandClass,
          "The command type registry "
              + commandTypes.getClass().getName()
              + " cannot name "
              + commandClass.getName()
              + ": CommandTypeRegistry#commandTypeOf(Class) threw UnsupportedOperationException."
              + " Implement commandTypeOf(Class) for every command class the bus routes",
          cannotName);
    }
    try {
      // The rules every stored name follows: a custom registry is held to them as the shipped
      // builders are, before the name reaches the inbox, the queue, a span or a metric tag.
      return DerivedCommandNaming.requireValidName(commandTypes, commandClass, name);
    } catch (IllegalArgumentException refused) {
      throw new UnregisteredCommandClassException(commandClass, refused.getMessage(), refused);
    }
  }

  /**
   * Refuses a dead-letter replay whose command targets another stream than the entry it replays
   * ({@link #DLQ_REPLAY_ENTRY}): only the dispatch that claimed the entry, never a command
   * dispatched while it runs. Nothing of the command is looked up or written.
   *
   * @throws IllegalStateException naming both streams
   */
  private static void refuseAReplayOnAnotherStream(
      Command command, String commandType, StreamId streamId) {
    if (!Boolean.TRUE.equals(ScopedValueReads.valueOrNull(DLQ_REPLAY))) {
      return;
    }
    ReplayedEntry replayed = ScopedValueReads.valueOrNull(DLQ_REPLAY_ENTRY);
    if (replayed == null || replayed.command() != command || replayed.streamId() == null) {
      return;
    }
    StreamId entryStream = replayed.streamId();
    if (entryStream.equals(streamId)) {
      return;
    }
    throw new IllegalStateException(
        "The dead-letter entry of command "
            + commandType
            + " was stored for stream "
            + LogSanitizer.sanitizeForLog(entryStream.value())
            + ", and its replay targets stream "
            + LogSanitizer.sanitizeForLog(streamId.value())
            + ": the stored name resolves to a class whose registration targets another stream,"
            + " so the replay is refused before anything is executed. Check which command class"
            + " the name is given to, by CommandNames or the command type registry");
  }

  /**
   * Refuses a dead-letter replay, or a saga's command, whose key the inbox may have pruned while
   * the dispatch waited, for an interceptor, the lock or another attempt: without its row a command
   * that was applied looks like one that never ran. Asked after the lookup under the lock. A row is
   * pruned only once the window is over, so a lookup that found none before that says that nothing
   * was recorded.
   */
  private static void refuseAReplayThatOutlivedItsKey(
      Command command, SagaDispatchOffer dispatched) {
    if (dispatched != null && dispatched.outlivedItsKey().getAsBoolean()) {
      throw new ReplayOutlivedItsKeyException();
    }
    if (!Boolean.TRUE.equals(ScopedValueReads.valueOrNull(DLQ_REPLAY))) {
      return;
    }
    ReplayedEntry replayed = ScopedValueReads.valueOrNull(DLQ_REPLAY_ENTRY);
    if (replayed != null
        && replayed.command() == command
        && replayed.outlivedItsKey().getAsBoolean()) {
      throw new ReplayOutlivedItsKeyException();
    }
  }

  /**
   * Runs every interceptor's {@code before()} in registration order, counting on {@code callbacks}
   * each one that completed.
   *
   * @return the name of the interceptor whose {@code before()} vetoed the command, or {@code null}
   *     when none did
   */
  private String runBefores(
      InterceptorCallbacks callbacks,
      CommandContext beforeCtx,
      Command command,
      CommandId commandId,
      StreamId streamId) {
    try {
      for (CommandInterceptor interceptor : interceptors) {
        if (!interceptor.before(beforeCtx)) {
          return interceptorName(interceptor);
        }
        callbacks.completedBefores++;
      }
      return null;
    } catch (RuntimeException e) {
      // before() threw: notify only interceptors whose before() completed, in reverse order.
      // Neither the thrower nor interceptors that never ran are notified.
      callbacks.failed(e);
      metrics.recordCommandFailed();
      throw e;
    } catch (Exception undeclared) {
      // An Error is not caught here: it is handled where every Error that leaves the command is,
      // by the caller.
      //
      // A checked exception before() does not declare (code compiled from another language, a
      // generic rethrow). It is a failure like any other: the interceptors whose before()
      // completed get their onError(), and the caller gets it wrapped, as it gets the decider's
      // — the same exception for both, as for the decider's.
      restoreInterrupt(undeclared);
      CommandExecutionException wrapped =
          new CommandExecutionException(
              command, commandId, streamId, "Failed to execute command", undeclared);
      callbacks.failed(wrapped);
      metrics.recordCommandFailed();
      throw wrapped;
    }
  }

  /**
   * Short-circuit: the command is NOT executed. Interceptors whose before() returned true receive
   * after() with a distinguishable, never-null result; onError is not invoked (nothing failed), and
   * the short-circuiting interceptor gets no callback.
   */
  private CommandResult shortCircuit(
      String commandType,
      StreamId streamId,
      String shortCircuitedBy,
      InterceptorCallbacks callbacks) {
    metrics.recordCommandShortCircuited(commandType);
    CommandResult shortCircuitResult =
        new CommandResult(
            List.of(),
            streamId,
            Version.initial(),
            List.of(),
            List.of(),
            shortCircuitedBy,
            CommandBus.ShortCircuitReason.VETOED);
    callbacks.accept(shortCircuitResult);
    return shortCircuitResult;
  }

  /**
   * The idempotency pre-check of a keyed command: the replay of the outcome recorded under {@code
   * key}, with its interceptors' after() delivered, or {@code null} when nothing is recorded.
   */
  private <C extends Command> CommandResult replayIfAlreadyRecorded(
      C command,
      String commandType,
      IdempotencyKey key,
      StreamId streamId,
      InterceptorCallbacks callbacks) {
    java.util.Optional<CommandInbox.InboxResult> prior;
    try {
      prior = commandInbox.find(key);
    } catch (RuntimeException e) {
      // The inbox pre-check is the only step between the before() chain and
      // executeWithRetry() that was NOT guarded — a find() failure (e.g. an EventStoreException
      // on a transient DB outage) must route through the SAME error path as a handler failure.
      // Otherwise every interceptor whose before() completed leaks its resource (the OTel Scope
      // is never closed, the ThreadLocal-backed audit user is never cleaned, the circuit
      // breaker never counts), no FAILURE audit row is written, and the failure metric is never
      // recorded — precisely during an infrastructure incident. Nothing executed, so
      // exactly-once semantics are unaffected.
      callbacks.failed(e);
      metrics.recordCommandFailed();
      throw e;
    }
    if (prior.isEmpty()) {
      return null;
    }
    metrics.recordInboxReplayHit(commandType);
    CommandResult replayResult;
    try {
      replayResult = buildReplayResult(command, commandType, key, streamId, prior.get());
    } catch (RuntimeException e) {
      // Key reused across commands (different type, or a different target stream): never
      // leak the stored result to the wrong caller. Treated like any other pre-commit
      // failure — onError fires, nothing was executed or committed.
      callbacks.failed(e);
      metrics.recordCommandFailed();
      throw e;
    }
    callbacks.accept(replayResult);
    metrics.recordCommandSucceeded();
    return replayResult;
  }

  /**
   * What an {@link Error} leaving a command owes before it propagates. An Error (a LinkageError
   * after a bad deployment, a StackOverflowError, an AssertionError) is not a failure the bus
   * handles, and it propagates as it is. The interceptors whose before() completed are still owed
   * their callback: each holds what its before() opened — the command's span and the trace context
   * it made current on this thread, the audit user, a circuit breaker's in-flight count — until
   * after() or onError() releases it. Once a callback phase ran, on any path, it is not run a
   * second time.
   *
   * <p>An Error after the outcome was decided is the outcome the caller sees, and the outcome stays
   * as it is: what the command committed stays committed. That is an Error of an after() callback,
   * of a lock release, of the snapshot after the append, or a {@link VirtualMachineError} of the
   * metrics (the guarded metrics throw nothing else). Such a command is neither counted failed nor
   * given onError(): its interceptors get after(), with the result the commit point reached when
   * the Error came before after() ran (outside the stream lock, which is released by then). That
   * result carries the store's final version and global offsets, but its envelopes are the ones
   * appended, not rebuilt with the store-assigned global offsets as a result that finished normally
   * is. One ERROR ({@link #logErrorAfterTheOutcome}) names the stream and the version, so an
   * operator can tell that outcome from a command that failed.
   *
   * @param callbacks the callbacks of the command, or {@code null} when the chain had not started
   */
  private void settleErrorLeavingTheCommand(Error e, InterceptorCallbacks callbacks) {
    CommandResult decided = callbacks == null ? null : callbacks.decidedOutcome();
    if (decided != null) {
      if (!callbacks.delivered) {
        // The Error came between the commit point and after(): the interceptors still hold what
        // their before() opened, and the command's result stands, so they get after().
        try {
          callbacks.accept(decided);
        } catch (Throwable callbackFailure) {
          suppressOn(e, callbackFailure);
        }
      }
      logErrorAfterTheOutcome(e, callbacks, decided);
      return;
    }
    if (callbacks != null && !callbacks.delivered) {
      try {
        callbacks.failed(e);
      } catch (Throwable callbackFailure) {
        // notifyOnError keeps an Error it was delivering primary; this is the last line of
        // defence so that the work's own Error is the one the caller sees.
        suppressOn(e, callbackFailure);
      }
    } else if (callbacks != null && !(callbacks.failure instanceof Error)) {
      // onError() ran for an exception of the work and this Error came after it — from a
      // callback, or a VirtualMachineError of the metrics. The Error propagates and carries the
      // exception.
      suppressOn(e, callbacks.failure);
    }
    // Every Error that leaves a command which did not commit counts as a failed command:
    // before the interceptor chain, inside it, in the work, or in an onError() callback of a
    // failure whose handler had not counted it yet. A VirtualMachineError of the metrics does not
    // replace the Error that is propagating: the first Error wins.
    try {
      metrics.recordCommandFailed();
    } catch (VirtualMachineError metricsError) {
      suppressOn(e, metricsError);
    }
  }

  /**
   * Records the command's duration on its way out. The guarded metrics throw nothing but a {@link
   * VirtualMachineError}, which goes on as {@link #lateFailure} decides.
   *
   * @param propagating what the command is about to throw, or {@code null}
   */
  private void recordCommandDuration(
      long start, Throwable propagating, InterceptorCallbacks callbacks) {
    try {
      metrics.recordCommandDuration(System.nanoTime() - start);
    } catch (VirtualMachineError metricsError) {
      if (propagating == null) {
        // The command returned its result: the Error leaves a command whose outcome stands.
        CommandResult decided = callbacks == null ? null : callbacks.decidedOutcome();
        if (decided != null) {
          logErrorAfterTheOutcome(metricsError, callbacks, decided);
        }
        throw metricsError;
      }
      lateFailure(propagating, metricsError);
    }
  }

  /**
   * Logs the one ERROR of an {@link Error} that leaves a command whose outcome stands, worded for
   * that outcome: events committed by this execution (a caller that retries without an idempotency
   * key appends them again), a result without events, an outcome answered from the command inbox,
   * or a veto that committed nothing.
   */
  private static void logErrorAfterTheOutcome(
      Error e, InterceptorCallbacks callbacks, CommandResult decided) {
    String commandType = callbacks.beforeCtx.commandType();
    String stream = LogSanitizer.sanitizeForLog(decided.streamId().value());
    switch (decided.reason()) {
      case VETOED ->
          LOG.error(
              "Command {} on stream {} was vetoed by {}, then an Error left it: the caller gets"
                  + " the Error; nothing was committed.",
              commandType,
              stream,
              LogSanitizer.sanitizeForLog(decided.shortCircuitedBy()),
              e);
      case IDEMPOTENT_REPLAY ->
          LOG.error(
              "Command {} on stream {} was answered from the command inbox at version {}, then an"
                  + " Error left it: the caller gets the Error; this execution appended nothing,"
                  + " and a retry with the same idempotency key is answered the same way.",
              commandType,
              stream,
              decided.finalVersion().value(),
              e);
      default -> {
        if (decided.events().isEmpty()) {
          LOG.error(
              "Command {} on stream {} completed at version {} without appending events, then an"
                  + " Error left it: the caller gets the Error.",
              commandType,
              stream,
              decided.finalVersion().value(),
              e);
        } else {
          LOG.error(
              "Command {} on stream {} committed {} event(s) at version {}, then an Error left"
                  + " it: the caller gets the Error, and the events stay committed. A caller that"
                  + " retries it without an idempotency key appends them again.",
              commandType,
              stream,
              decided.events().size(),
              decided.finalVersion().value(),
              e);
        }
      }
    }
  }

  /**
   * What an {@link Error} raised while {@code inFlight} is already propagating does: an Error is
   * never demoted. Under an exception it goes on itself, with {@code inFlight} suppressed on it;
   * under an Error the first one stays primary and carries {@code late}. One throwable thrown from
   * both places (the JVM throws one preallocated {@link OutOfMemoryError} again) stays itself.
   *
   * @param inFlight what is propagating
   * @param late the Error raised on the way out
   * @throws Error {@code late}, when {@code inFlight} is not an Error
   */
  private static void lateFailure(Throwable inFlight, Error late) {
    if (inFlight instanceof Error) {
      suppressOn(inFlight, late);
      return;
    }
    suppressOn(late, inFlight);
    throw late;
  }

  /** Suppresses {@code other} on {@code primary}, once, and never a throwable on itself. */
  private static void suppressOn(Throwable primary, Throwable other) {
    if (other == null || other == primary) {
      return;
    }
    for (Throwable already : primary.getSuppressed()) {
      if (already == other) {
        return;
      }
    }
    primary.addSuppressed(other);
  }

  /**
   * The failure a dispatch of {@code command} ended in, as its interceptors' {@code onError} and an
   * {@link #executeAsync} future see it: the cause of the {@link CommandDeadLetteredException} the
   * bus throws in its place once the command's dead-letter entry is stored, otherwise {@code
   * failure} itself. The signal is the synchronous caller's: an interceptor classifies the failure
   * (the circuit breaker counts infrastructure failures by their type), and an asynchronous command
   * runs without an idempotency key, so its entry waits for an operator whatever its future says.
   */
  private static Throwable failureItself(Throwable failure, Command command) {
    return failure instanceof CommandDeadLetteredException deadLettered
            && deadLettered.command() == command
        ? deadLettered.getCause()
        : failure;
  }

  /**
   * Builds the result for an idempotency-key HIT: the command already ran under {@code key} and its
   * outcome is recorded in {@code stored}. Verifies FIRST that the row was recorded by this very
   * command — a command type this command's class answers to ({@link
   * CommandTypeRegistry#answersTo}: its canonical name or an alias) AND the same target stream —
   * and refuses any other row with an {@link IdempotencyKeyConflictException} stamped with what the
   * recorded name is to this bus's registry ({@link #conflict}); the stored result is never leaked
   * to the wrong caller.
   *
   * <p>This pre-check is NOT the only path that turns a recorded row into a caller-visible result.
   * Two concurrent executions of the same key both MISS it (neither inbox row is committed yet);
   * the loser is then answered by the lookup under the aggregate lock, by the lookup after a
   * decider rejection ({@link #recordedOutcomeAfterRejection}), or — when both reached the append —
   * by {@link org.streamrune.core.EventStore#appendWithKey}'s claim-loser branch, which compares
   * the two discriminators exactly ({@link CommandInbox.InboxResult#requireBoundTo}); the bus
   * re-examines that branch's conflict ({@link #appendWithKeyAnswered}). Every path applies the
   * same two discriminators, so the outcome does not depend on timing. The stream check is part of
   * that: without it this path would replay another aggregate's {@code streamId}, {@code
   * finalVersion} and offsets whenever one key was presented on two streams.
   *
   * @throws IdempotencyKeyConflictException if {@code key} was recorded for a command type this
   *     command's class does not answer to, or a different stream
   */
  private <C extends Command> CommandResult buildReplayResult(
      C command,
      String commandType,
      IdempotencyKey key,
      StreamId streamId,
      CommandInbox.InboxResult stored) {
    if (!isRecordedFor(command, streamId, stored.commandType(), stored.streamId())) {
      throw conflict(
          new IdempotencyKeyConflictException(
              key, stored.commandType(), stored.streamId(), commandType, streamId));
    }
    return new CommandResult(
        List.of(),
        stored.streamId(),
        stored.finalVersion(),
        stored.globalOffsets(),
        List.of(),
        key.value(),
        CommandBus.ShortCircuitReason.IDEMPOTENT_REPLAY);
  }

  /**
   * Whether a row recorded under {@code recordedType} on {@code recordedStream} is the command's.
   */
  private boolean isRecordedFor(
      Command command, StreamId streamId, String recordedType, StreamId recordedStream) {
    return streamId.equals(recordedStream)
        && commandTypes.answersTo(command.getClass(), recordedType);
  }

  /**
   * {@code conflict} stamped with what its recorded command type is to this bus's registry: {@link
   * IdempotencyKeyConflictException.RecordedName#KNOWN} when it resolves to a registered command
   * class (another class, or this class on another stream), {@link
   * IdempotencyKeyConflictException.RecordedName#UNKNOWN} when no registered class answers to it —
   * the command class was renamed without keeping its stored name, which a saga quarantines instead
   * of compensating.
   */
  private IdempotencyKeyConflictException conflict(IdempotencyKeyConflictException conflict) {
    boolean known = commandTypes.resolveCommandType(conflict.recordedCommandType()).isPresent();
    return conflict.withRecordedName(
        known
            ? IdempotencyKeyConflictException.RecordedName.KNOWN
            : IdempotencyKeyConflictException.RecordedName.UNKNOWN);
  }

  /**
   * Turns a recorded inbox row into the caller-visible replay for a duplicate detected AFTER the
   * pre-execution lookup — under the aggregate lock, or after the decider rejected the duplicate.
   * Same binding guard and the same replay-hit metric as the pre-execution HIT in {@link
   * #executeCounted}, so the three lookups are indistinguishable to the caller and to a dashboard.
   */
  private <C extends Command> CommandResult replayResult(
      C command,
      String commandType,
      IdempotencyKey key,
      StreamId streamId,
      CommandInbox.InboxResult recorded) {
    CommandResult replay = buildReplayResult(command, commandType, key, streamId, recorded);
    metrics.recordInboxReplayHit(commandType);
    return replay;
  }

  /**
   * Consults the inbox after a keyed command's {@code guard()}/{@code decide()} threw. Returns the
   * recorded outcome when the key is recorded, or {@code null} when it is not — the rejection then
   * stands as the business answer it is.
   *
   * <p>A lookup that itself fails, or a recorded row bound to a different command or stream,
   * propagates THAT failure with the rejection attached as a suppressed exception — never the
   * rejection alone. The caller cannot know whether the rejection contradicts a recorded success,
   * so the honest answer is "outcome unknown": an infrastructure failure a saga classifies as
   * retry-later and redelivers, where the redelivery either finds the key or earns the rejection
   * again. Propagating the rejection instead would compensate a succeeded step exactly when the
   * database is already struggling. That failure is never retried by the bus and never
   * dead-lettered, whatever {@code dlqEligible} says: a replay could only repeat the recorded
   * outcome or re-run the rejected decision.
   */
  private <C extends Command> CommandResult recordedOutcomeAfterRejection(
      C command,
      String commandType,
      IdempotencyKey key,
      StreamId streamId,
      RuntimeException rejection) {
    // A decider that was interrupted rejects with the flag set; the lookup decides whether the
    // caller gets that rejection.
    try (var _ = HeldInterrupt.hold()) {
      java.util.Optional<CommandInbox.InboxResult> recorded = commandInbox.find(key);
      if (recorded.isEmpty()) {
        return null;
      }
      return replayResult(command, commandType, key, streamId, recorded.get());
    } catch (RuntimeException lookupFailure) {
      lookupFailure.addSuppressed(rejection);
      throw lookupFailure;
    }
  }

  /** Returns a stable display name for an interceptor, even for anonymous classes. */
  private static String interceptorName(CommandInterceptor interceptor) {
    String simpleName = interceptor.getClass().getSimpleName();
    return simpleName.isEmpty() ? interceptor.getClass().getName() : simpleName;
  }

  /** Returns a copy of the context with the result populated for after() callbacks. */
  private static CommandContext withResult(CommandContext ctx, CommandResult result) {
    return new CommandContext(
        ctx.command(),
        ctx.commandType(),
        ctx.commandId(),
        ctx.aggregateType(),
        ctx.aggregateId(),
        result,
        ctx.timestamp());
  }

  /**
   * Invokes after() in reverse registration order on the first {@code count} interceptors. The
   * command outcome is already decided when after() runs, so exceptions are logged and swallowed: a
   * throwing callback must neither change the outcome nor starve sibling interceptors. A pending
   * interrupt is held back during each callback, the application's included ({@link
   * HeldInterrupt}): the audit row and an inline projection's write belong to a command that has
   * its outcome. A callback that waits without a bound is not woken by an interrupt that was
   * pending when it started; one that arrives during the callback reaches it.
   */
  private void notifyAfter(CommandContext ctx, int count) {
    Error error = null;
    for (int i = count - 1; i >= 0; i--) {
      CommandInterceptor interceptor = interceptors.get(i);
      try (var _ = HeldInterrupt.hold()) {
        interceptor.after(ctx);
      } catch (Error e) {
        error = firstError(error, e);
      } catch (Exception e) {
        // An exception, declared or not: a checked one let out undeclared is logged like any
        // other, and the remaining interceptors still get their after().
        restoreInterrupt(e);
        LOG.error(
            "after() of interceptor {} failed for command {}; command result is unaffected",
            interceptorName(interceptor),
            LogSanitizer.sanitizeForLog(ctx.commandId().value()),
            e);
      }
    }
    if (error != null) {
      throw error;
    }
  }

  /**
   * The {@link Error} a callback phase throws once every interceptor had its callback: the first
   * one, with the later ones suppressed on it. An {@code Error} from one interceptor's callback
   * propagates, but only after the interceptors before it in the chain had theirs.
   */
  private static Error firstError(Error first, Error next) {
    if (first == null) {
      return next;
    }
    if (first != next) {
      first.addSuppressed(next);
    }
    return first;
  }

  /**
   * The callbacks owed to the interceptors of one command execution: {@code after()} or {@code
   * onError()} for each interceptor whose {@code before()} completed. It is the after phase the bus
   * hands to {@link #executeWithRetry}, and it records that a phase ran, so that an {@link Error}
   * leaving the execution delivers {@code onError()} exactly when no callback was delivered yet.
   */
  private final class InterceptorCallbacks implements Consumer<CommandResult> {
    private final CommandContext beforeCtx;

    /** How many interceptors' {@code before()} completed, in registration order. */
    private int completedBefores;

    /** Whether {@code after()} or {@code onError()} was started for this execution. */
    private boolean delivered;

    /** Whether it was {@code after()}: the command's outcome was decided as a success. */
    private boolean afterDelivered;

    /** The result {@code after()} was delivered with, or {@code null}. */
    private CommandResult result;

    /**
     * The outcome the command reached at its commit point, or {@code null} before it: set as soon
     * as the result stands, before anything after the commit can throw.
     */
    private CommandResult committed;

    // The append a command committed, recorded at its commit point without building a result:
    // the result is built from these only when an Error leaves the command before after().
    private StreamId appendedStream;
    private List<? extends DomainEvent> appendedEvents;
    private List<EventEnvelope> appendedEnvelopes;
    private EventStore.AppendResult appendResult;

    /** The failure {@code onError()} was delivered for, or {@code null}. */
    private Throwable failure;

    InterceptorCallbacks(CommandContext beforeCtx) {
      this.beforeCtx = beforeCtx;
    }

    /** Delivers {@code after()} with {@code result}, in reverse registration order. */
    @Override
    public void accept(CommandResult result) {
      delivered = true;
      afterDelivered = true;
      this.result = result;
      notifyAfter(withResult(beforeCtx, result), completedBefores);
    }

    /** Records that the command reached its commit point with {@code outcome}. */
    void committed(CommandResult outcome) {
      committed = outcome;
    }

    /**
     * Records that the command's append committed, before {@link #finishCommitted} runs. Nothing is
     * allocated here: {@link #decidedOutcome} builds the result only if it is asked for.
     */
    void appended(
        StreamId streamId,
        List<? extends DomainEvent> newEvents,
        List<EventEnvelope> envelopes,
        EventStore.AppendResult appendResult) {
      this.appendedStream = streamId;
      this.appendedEvents = newEvents;
      this.appendedEnvelopes = envelopes;
      this.appendResult = appendResult;
    }

    /**
     * The outcome the command's result stands on: the one {@code after()} was delivered with, or
     * the one its commit point reached when no callback was delivered yet; {@code null} when the
     * command did not reach an outcome or {@code onError()} was delivered.
     */
    CommandResult decidedOutcome() {
      if (afterDelivered) {
        return result;
      }
      if (delivered) {
        return null;
      }
      if (committed == null && appendResult != null) {
        committed =
            committedBeforeFinishing(
                appendedStream, appendedEvents, appendedEnvelopes, appendResult);
      }
      return committed;
    }

    /** Delivers {@code onError()} with {@code failure}, in reverse registration order. */
    void failed(Throwable failure) {
      delivered = true;
      this.failure = failure;
      notifyOnError(beforeCtx, failure, completedBefores);
    }
  }

  /**
   * Invokes onError() in reverse registration order on the first {@code count} interceptors (those
   * whose before() completed). Exceptions are logged and swallowed so a throwing callback neither
   * suppresses the original failure nor starves sibling interceptors; a checked exception a
   * callback lets out without declaring it is an exception like any other. An {@link Error} a
   * callback throws never drops the failure being delivered: when that failure is an {@code Error}
   * itself it stays the primary one and the callback's is suppressed on it; when it is an
   * exception, the callback's {@code Error} is thrown after the loop with the failure suppressed on
   * it. A pending interrupt is held back during each callback, as in {@link #notifyAfter}.
   */
  private void notifyOnError(CommandContext ctx, Throwable error, int count) {
    Error callbackError = null;
    for (int i = count - 1; i >= 0; i--) {
      CommandInterceptor interceptor = interceptors.get(i);
      try (var _ = HeldInterrupt.hold()) {
        interceptor.onError(ctx, error);
      } catch (Error e) {
        // A callback that rethrows the very failure it was given adds nothing to collect.
        if (e != error) {
          callbackError = firstError(callbackError, e);
        }
      } catch (Exception e) {
        // An exception, declared or not: logged, and the remaining interceptors still get
        // their onError().
        restoreInterrupt(e);
        LOG.error(
            "onError() of interceptor {} failed for command {}; original failure still propagates",
            interceptorName(interceptor),
            LogSanitizer.sanitizeForLog(ctx.commandId().value()),
            e);
      }
    }
    if (callbackError == null) {
      return;
    }
    if (error instanceof Error) {
      // The work's own Error stays the one that propagates: the caller rethrows it, with what
      // the callbacks threw suppressed on it.
      suppressOn(error, callbackError);
      return;
    }
    // The work failed with an exception and a callback with an Error: the Error propagates, as an
    // Error of any interceptor callback does, and carries the work's failure.
    suppressOn(callbackError, error);
    throw callbackError;
  }

  /** Sets the interrupt status again when {@code thrown} is the exception that cleared it. */
  private static void restoreInterrupt(Throwable thrown) {
    if (thrown instanceof InterruptedException) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Executes the command on a new virtual thread — one thread per call. The threads themselves are
   * cheap, and the resources a running command competes for are already bounded (the aggregate
   * locker's stripes, the event store's connection pool, the commit-ordered global append path a
   * transactional store serializes on) — a submission burst that gets admitted queues on those
   * instead of exhausting anything. <b>Admission itself is bounded</b>: {@link
   * Builder#maxInFlightAsyncCommands(int)} caps how many async commands may be admitted and not yet
   * complete at once; once that budget is exhausted, a further call returns a future failed with
   * {@link CommandBusOverloadedException} immediately — nothing is attempted, and the caller's own
   * thread is never blocked waiting for a slot. This bounds the memory held by pending futures and
   * in-flight command state that an unbounded submission rate would otherwise grow without limit.
   * The synchronous {@link #execute} path is unaffected: it is bounded by the caller's own threads,
   * not by this budget.
   *
   * <p>A command's slot is freed <b>before</b> its future completes, normally or exceptionally, so
   * a caller that resubmits from a stage chained on the future, or as soon as {@code get()}/{@code
   * join()} returns, is never refused on account of its own previous command. A future the caller
   * cancels does not free the slot: cancelling does not stop the command, which keeps its slot
   * until it finishes. If the {@link Builder#asyncTaskWrapper(UnaryOperator) asyncTaskWrapper}'s
   * runnable throws before running the command, the future fails with that throwable.
   *
   * <p>A failure while the command is handed to its thread — in the {@link
   * Builder#asyncTaskWrapper(UnaryOperator) asyncTaskWrapper} itself, in the tracing's {@link
   * StreamRuneTracing#propagating(Runnable)}, or in starting the thread — releases the command's
   * slot and takes it out of the count {@link #close()} waits for, and the command is not run. A
   * {@link RuntimeException} there gives a future failed with it; an {@link Error} (a {@link
   * VirtualMachineError} the guarded tracing lets through, an {@code Error} of the wrapper) is
   * thrown from this method itself.
   *
   * <p>Caller context that does not cross {@code Thread.start()} is captured at submission: {@link
   * StreamRuneContext#CURRENT}, {@code DLQ_REPLAY}, {@code DLQ_REPLAY_ENTRY}, {@link
   * StreamRuneContext#SAGA_OWNED} and {@link StreamRuneContext#CAUSE} are re-bound on the new
   * thread, where the dispatch is decided again: a command dispatched asynchronously while a
   * replayed or a saga's command runs is neither, the trace context is carried by the {@link
   * Builder#tracing tracing}'s {@link StreamRuneTracing#propagating(Runnable)}, so the command's
   * span is a child of the caller's, and the configured {@link
   * Builder#asyncTaskWrapper(UnaryOperator) asyncTaskWrapper} can capture other thread-bound state.
   * When {@code CURRENT} is not bound at submission, the {@link
   * Builder#unboundRequestContext(Supplier) unbound-request-context source} is asked on the
   * submitting thread, and the command runs under its answer.
   */
  @Override
  public <C extends Command> CompletableFuture<CommandResult> executeAsync(C command) {
    // Admission control BEFORE anything else touches inFlightCommands or the closed flag. A
    // command that never acquires a permit was never admitted, so it must not affect the count
    // close() drains against. tryAcquire() never blocks — an over-budget submission is rejected
    // immediately ("fails fast"), never queued waiting for a slot.
    if (!asyncAdmission.tryAcquire()) {
      metrics.recordCommandAsyncRejected();
      return CompletableFuture.failedFuture(
          new CommandBusOverloadedException(
              "Command bus in-flight async budget of "
                  + maxInFlightAsyncCommands
                  + " commands is exhausted; refusing "
                  + command.getClass().getSimpleName()
                  + " — nothing was attempted. Retry later, or size"
                  + " Builder.maxInFlightAsyncCommands to a measured capacity profile."));
    }
    // Count the command as in-flight at submission, before spawning the thread: close() then
    // waits for it even when the thread has not started executing yet. Admission is decided here
    // exactly once — the spawned thread runs executeCounted() without re-checking the closed
    // flag, so a command accepted before close() drains to completion instead of failing
    // mid-shutdown.
    var slot = new AdmissionSlot(asyncAdmission);
    inFlightCommands.incrementAndGet();
    if (closed.get()) {
      refuseAtSubmission(slot);
      return CompletableFuture.failedFuture(
          new CommandBusClosedException("Command bus is closed, cannot accept new commands"));
    }
    var future = new CompletableFuture<CommandResult>();
    try {
      startCommandThread(command, prepareAsyncTask(command, future, slot), future, slot);
    } catch (RuntimeException e) {
      refuseAtSubmission(slot);
      return CompletableFuture.failedFuture(e);
    } catch (Throwable t) {
      // An Error (a VirtualMachineError the tracing lets through, one the asyncTaskWrapper
      // throws, or a thread that cannot be started) goes to the caller, but the command it
      // refused must not hold its slot or keep close() waiting for it.
      refuseAtSubmission(slot);
      throw t;
    }
    return future;
  }

  /**
   * Gives back what a command that never reached its thread held: its slot and its place in the
   * in-flight count. Only called when no command thread was started, so the thread's own release
   * and decrement never run for it.
   */
  private void refuseAtSubmission(AdmissionSlot slot) {
    inFlightCommands.decrementAndGet();
    slot.release();
  }

  /**
   * The name an async command's thread carries: the command's name in the registry, or its simple
   * class name when the registry has none (the dispatch on the thread then refuses the command).
   */
  private String threadNameOf(Class<?> commandClass) {
    try {
      return commandTypes.commandTypeOf(commandClass);
    } catch (RuntimeException _) {
      return commandClass.getSimpleName();
    }
  }

  /**
   * Starts the virtual thread that runs {@code task}, the command's prepared runnable. Once the
   * thread is started it alone frees the slot and the in-flight count; when {@code start} throws,
   * the thread never runs and the caller gives them back.
   */
  private <C extends Command> void startCommandThread(
      C command, Runnable task, CompletableFuture<CommandResult> future, AdmissionSlot slot) {
    Thread.ofVirtual()
        .name("streamrune-cmd-" + threadNameOf(command.getClass()))
        .start(
            () -> {
              try {
                task.run();
              } catch (Throwable t) {
                // Only the asyncTaskWrapper's own code can throw here — the command's outcome,
                // failures included, is caught inside the task. A wrapper that failed before
                // running the command must not leave the caller waiting forever: fail the future
                // with the wrapper's throwable, freeing the slot first as on every other path. A
                // wrapper that failed after the command keeps the command's outcome.
                slot.release();
                if (!future.completeExceptionally(t)) {
                  LOG.warn(
                      "asyncTaskWrapper failed after command {} completed; the command's"
                          + " outcome is unaffected",
                      command.getClass().getSimpleName(),
                      t);
                }
              } finally {
                // A no-op whenever the task ran the command, which freed the slot before
                // completing the future; this covers a wrapper that never ran it.
                slot.release();
                // Last, after the wrapper's own cleanup: close() drains against this count and
                // must not return while this thread still runs code.
                inFlightCommands.decrementAndGet();
              }
            });
  }

  /**
   * One admitted async command's hold on the {@code executeAsync} budget. {@link #release()} frees
   * the slot at most once, however many of the command's exit paths reach it, so the budget can
   * neither leak a slot nor gain one.
   */
  private static final class AdmissionSlot {
    private final Semaphore budget;
    private final AtomicBoolean held = new AtomicBoolean(true);

    AdmissionSlot(Semaphore budget) {
      this.budget = budget;
    }

    void release() {
      if (held.compareAndSet(true, false)) {
        budget.release();
      }
    }
  }

  /**
   * Builds the runnable that {@link #executeAsync} runs on its new virtual thread. Runs on the
   * submitting thread so caller context can be captured before it is lost: ScopedValues ({@link
   * StreamRuneContext#CURRENT}, {@code DLQ_REPLAY}, {@code DLQ_REPLAY_ENTRY}, {@link
   * StreamRuneContext#SAGA_OWNED}, {@link StreamRuneContext#CAUSE}) don't inherit across {@code
   * Thread.start()} and are re-bound via a carrier, the configured {@link
   * Builder#asyncTaskWrapper(java.util.function.UnaryOperator) asyncTaskWrapper} is applied around
   * them so it can capture other thread-bound caller state, and the tracing's {@link
   * StreamRuneTracing#propagating(Runnable)} wraps the result: the wrapper runs under the caller's
   * trace context, so a span it opens nests under the caller's span, and a context it makes current
   * itself (a fresh root) is the one the command runs under.
   */
  private <C extends Command> Runnable prepareAsyncTask(
      C command, CompletableFuture<CommandResult> future, AdmissionSlot slot) {
    var capturedCtx =
        ScopedValueReads.isBound(StreamRuneContext.CURRENT)
            ? ScopedValueReads.valueOrNull(StreamRuneContext.CURRENT)
            : requestContextOfAnUnboundCaller();
    var capturedDlqReplay = ScopedValueReads.valueOrNull(DLQ_REPLAY);
    var capturedReplayedEntry = ScopedValueReads.valueOrNull(DLQ_REPLAY_ENTRY);
    var capturedSagaOwned = ScopedValueReads.valueOrNull(StreamRuneContext.SAGA_OWNED);
    var capturedCause = ScopedValueReads.valueOrNull(StreamRuneContext.CAUSE);
    // The slot is freed BEFORE the future completes, on success and failure alike: a stage chained
    // on the future runs inside complete() on this very thread, and a caller blocked in get() or
    // join() may resubmit the instant it wakes — either must find its own command's slot free, or
    // a strictly sequential caller is refused with CommandBusOverloadedException by a command that
    // has already finished.
    Runnable completeFuture =
        () -> {
          CommandResult result;
          try {
            result = executeCounted(command, null, null);
          } catch (Throwable e) {
            slot.release();
            future.completeExceptionally(failureItself(e, command));
            return;
          }
          slot.release();
          future.complete(result);
        };
    ScopedValue.Carrier carrier = null;
    if (capturedCtx != null) {
      carrier = ScopedValue.where(StreamRuneContext.CURRENT, capturedCtx);
    }
    if (capturedDlqReplay != null) {
      carrier =
          carrier == null
              ? ScopedValue.where(DLQ_REPLAY, capturedDlqReplay)
              : carrier.where(DLQ_REPLAY, capturedDlqReplay);
    }
    // The replayed entry crosses with the marker, so that a command dispatched asynchronously
    // while a replay runs is told from the replayed command, and is not taken for it.
    if (capturedReplayedEntry != null) {
      carrier =
          carrier == null
              ? ScopedValue.where(DLQ_REPLAY_ENTRY, capturedReplayedEntry)
              : carrier.where(DLQ_REPLAY_ENTRY, capturedReplayedEntry);
    }
    if (capturedSagaOwned != null) {
      carrier =
          carrier == null
              ? ScopedValue.where(StreamRuneContext.SAGA_OWNED, capturedSagaOwned)
              : carrier.where(StreamRuneContext.SAGA_OWNED, capturedSagaOwned);
    }
    if (capturedCause != null) {
      carrier =
          carrier == null
              ? ScopedValue.where(StreamRuneContext.CAUSE, capturedCause)
              : carrier.where(StreamRuneContext.CAUSE, capturedCause);
    }
    ScopedValue.Carrier boundCarrier = carrier;
    Runnable task = boundCarrier != null ? () -> boundCarrier.run(completeFuture) : completeFuture;
    if (asyncTaskWrapper != null) {
      task = asyncTaskWrapper.apply(task);
      if (task == null) {
        throw new IllegalStateException("asyncTaskWrapper returned null");
      }
    }
    // The caller's trace context, captured here on the submitting thread and made current around
    // the wrapper: the command's span is a child of the caller's span, as a synchronous command's
    // is, unless the wrapper makes another context current.
    return asyncTracing.propagating(task);
  }

  /**
   * One dispatch of a command as {@link #executeWithRetry} runs it: the command, the ids and
   * timestamp it was given, its idempotency key, and the saga dispatch that handed it over.
   *
   * @param commandType the command's name in the bus's registry
   * @param key the idempotency key, or {@code null} for an unkeyed command
   * @param dispatched the saga a saga dispatch handed this dispatch, compared with the bindings at
   *     its start, or {@code null}: the events then carry its provenance ({@link EventProvenance})
   *     and a fenced forward command is fenced against it ({@link #fenceOrigin})
   */
  private record CommandDispatch<C extends Command>(
      C command,
      String commandType,
      CommandId commandId,
      StreamId streamId,
      Instant commandTimestamp,
      IdempotencyKey key,
      SagaDispatchOffer dispatched) {}

  /**
   * Executes the command with retry on optimistic-lock/lock-acquisition conflicts, holding the
   * per-stream lock for the entire critical section — the keyed inbox lookup, load, decide, append
   * and, for an attempt that reaches a return statement here, {@code postCommitAfterPhase} too.
   *
   * <p><b>A keyed duplicate is answered from the inbox, whenever it arrives.</b> The pre-execution
   * lookup in {@link #executeCounted} runs outside the lock and catches a redelivery whose original
   * has already committed. A duplicate that overlaps its original misses it, so every attempt here
   * looks the key up again as its first step under the lock — a duplicate serialized behind the
   * winner's lock ({@code PgAdvisoryLocker} across replicas, or two threads in one process) returns
   * {@code IDEMPOTENT_REPLAY} without loading state or running the decider. When the lock does not
   * serialize the two (a per-process locker on two replicas), the duplicate may still load the
   * winner's committed state and be rejected by the decider; a keyed rejection therefore consults
   * the inbox before it propagates ({@link #recordedOutcomeAfterRejection}). The remaining overlap
   * — both dispatches reach the append — is settled by {@code appendWithKey}'s claim-loser branch.
   * Without the two lookups here, a saga treated the lock-serialized loser's rejection as a
   * permanent failure and compensated a forward step that had succeeded.
   *
   * <p>The lock is a try-with-resources scoped to this method. Released as soon as this method
   * returned, it would leave the command bus's {@code after()} phase — including {@link
   * InlineProjectionInterceptor} — to run afterward, unlocked. Two commands committed against the
   * same aggregate could then apply their inline projections out of commit order: the second
   * commits and projects while the first is still mid-projection, and the first then overwrites the
   * read model with its now-stale value. {@code postCommitAfterPhase} is invoked here, still inside
   * the lock's try-with-resources, so a second command targeting the same aggregate cannot even
   * start its own critical section until the first's after() phase — including its inline
   * projection — has finished and released the lock.
   *
   * <p><b>Reentrant on every locker, via the bus:</b> a nested same-thread dispatch from inside
   * {@code postCommitAfterPhase} (e.g. an inline projection that dispatches a follow-up command
   * against the same stream) re-enters instead of deadlocking or self-blocking — {@link
   * #acquireLockTimed} tracks, per thread, which streams this thread already holds and returns a
   * no-op handle for a re-entry, never calling the configured {@link AggregateLocker} a second time
   * for the same stream on the same thread. This is deliberately NOT a property of any one locker:
   * {@link LocalStripedLocker}'s {@link java.util.concurrent.locks.ReentrantLock} happens to
   * re-enter for free, but {@code PgAdvisoryLocker} — the documented multi-instance production
   * locker — checks out a NEW pool connection and takes a session-scoped advisory lock on every
   * {@code acquireLock} call, so without this tracking the identical nested-dispatch pattern would
   * self-block on it until {@link Builder#lockTimeout(Duration) lock timeout} per retry attempt
   * instead of re-entering (see its javadoc for the resulting lock-pool sizing consequence). A
   * different thread — or a nested dispatch against a DIFFERENT stream, including another aggregate
   * type with the same id value — still contends for a real, independent acquisition, bounded by
   * the same lock timeout, so a stuck after() callback still fails through the existing {@link
   * LockException}/retry path rather than hanging indefinitely.
   *
   * @param dispatch the command, its ids and timestamp, idempotency key and saga dispatch
   * @param reg the registration whose decider handles the command
   * @param postCommitAfterPhase invoked, still under the stream lock, with the {@link
   *     CommandResult} of every attempt that reaches a return statement inside the locked section
   *     (a committed append, a keyed zero-event no-op, a keyed duplicate answered from the inbox,
   *     or an inbox-already-applied race loser) — never for a retried (transient-failure) attempt
   *     or a permanent failure, neither of which produces a result.
   */
  private <C extends Command, S extends AggregateState, E extends DomainEvent>
      CommandResult executeWithRetry(
          CommandDispatch<C> dispatch,
          DeciderRegistration<C, S, E> reg,
          InterceptorCallbacks postCommitAfterPhase) {
    C command = dispatch.command();
    CommandId commandId = dispatch.commandId();
    StreamId streamId = dispatch.streamId();
    Instant commandTimestamp = dispatch.commandTimestamp();
    IdempotencyKey key = dispatch.key();
    SagaDispatchOffer dispatched = dispatch.dispatched();
    Decider<C, S, E> decider = reg.decider();
    String commandType = dispatch.commandType();

    for (int attempt = 1; attempt <= retryPolicy.maxAttempts(); attempt++) {
      boolean committed = false;
      CommandResult committedResult = null;
      // The failure of the inbox lookup that would tell whether a keyed rejection contradicts a
      // recorded outcome; see the catch block below.
      RuntimeException outcomeUnknownFailure = null;
      long lockWaitStart = System.nanoTime();
      try (var _ = acquireLockTimed(streamId, lockWaitStart)) {
        if (key != null) {
          // Second inbox lookup, now under the aggregate lock and repeated on every attempt. The
          // pre-execution lookup in executeCounted() runs BEFORE the lock, so two dispatches of the
          // same key that overlap both miss it: the winner commits under the lock, and the loser,
          // serialized behind it, would otherwise load the winner's state and hand it to the
          // decider — which rejects a command it has already applied ("order already confirmed").
          // That rejection is indistinguishable from a genuine business rejection downstream: a
          // saga classifies it as permanent and compensates a step that succeeded. Looking the key
          // up here answers the loser with the recorded outcome before any state is loaded.
          java.util.Optional<CommandInbox.InboxResult> recorded = commandInbox.find(key);
          if (recorded.isPresent()) {
            // The binding guard runs first: a key recorded for another command or stream since the
            // pre-execution lookup is refused through the ordinary failure path, because nothing
            // was committed.
            committedResult = replayResult(command, commandType, key, streamId, recorded.get());
            committed = true;
            postCommitAfterPhase.committed(committedResult);
            postCommitAfterPhase.accept(committedResult);
            return committedResult;
          }
          refuseAReplayThatOutlivedItsKey(command, dispatched);
        }
        // Under SnapshotPolicy.never() there is no version to match, and — critically —
        // no stored snapshot may be consulted at all (EventStore.IGNORE_SNAPSHOT), never a
        // "0 = skip the check, use anything" sentinel: a snapshot left over from before the policy
        // switched to never() must not silently keep rehydrating a state whose schema may have
        // moved on since.
        int expectedSnapshotVersion =
            snapshotPolicy instanceof SnapshotPolicy.EveryNEvents e
                ? e.snapshotVersion()
                : EventStore.IGNORE_SNAPSHOT;
        AggregateHistory history = eventStore.load(streamId, expectedSnapshotVersion);
        S state = reconstructState(decider, history);
        List<E> newEvents;
        try {
          decider.guard(command, state);
          newEvents = decider.decide(command, state);
        } catch (RuntimeException rejection) {
          if (key == null) {
            throw rejection;
          }
          // Defence in depth for a keyed command: the lookup above only helps when the lock
          // serializes the two dispatches. A per-process locker on two replicas serializes
          // nothing, so the duplicate can pass that lookup, load the winner's committed state and
          // be rejected by the decider here. A recorded key means the rejection is an artefact of
          // the duplicate and the caller gets the recorded outcome; an unrecorded key means it is
          // the business answer and propagates unchanged.
          CommandResult recordedOutcome;
          try {
            recordedOutcome =
                recordedOutcomeAfterRejection(command, commandType, key, streamId, rejection);
          } catch (RuntimeException lookupFailure) {
            outcomeUnknownFailure = lookupFailure;
            throw lookupFailure;
          }
          if (recordedOutcome == null) {
            throw rejection;
          }
          committed = true;
          committedResult = recordedOutcome;
          postCommitAfterPhase.committed(committedResult);
          postCommitAfterPhase.accept(committedResult);
          return committedResult;
        }

        if (newEvents.isEmpty()) {
          if (key == null) {
            // Nothing to persist, but the command has its result: from here on it is a success
            // exactly like a committed append — a lock release that throws below must not deliver
            // onError() on top of the after() phase, dead-letter the no-op, or report a failure.
            committed = true;
            committedResult = new CommandResult(List.of(), streamId, history.version(), List.of());
            postCommitAfterPhase.committed(committedResult);
            postCommitAfterPhase.accept(committedResult);
            return committedResult;
          }
          // Keyed zero-event: record the key atomically so re-runs short-circuit via inbox.
          var keyed =
              appendWithKeyAnswered(
                  command, streamId, List.of(), history.version(), key, commandType, dispatched);
          committed = true;
          committedResult =
              new CommandResult(
                  List.of(),
                  streamId,
                  keyed.finalVersion(),
                  keyed.globalOffsets(),
                  List.of(),
                  keyed.alreadyApplied() ? key.value() : null,
                  keyed.alreadyApplied()
                      ? CommandBus.ShortCircuitReason.IDEMPOTENT_REPLAY
                      : CommandBus.ShortCircuitReason.NONE);
          postCommitAfterPhase.committed(committedResult);
          postCommitAfterPhase.accept(committedResult);
          return committedResult;
        }

        List<EventEnvelope> envelopes =
            buildEnvelopes(streamId, newEvents, history.version(), commandId, dispatched);

        if (key == null) {
          var appendResult = appendTimed(streamId, envelopes, history.version());

          // COMMIT POINT: the events are durably appended. Nothing below may fail the command —
          // a reported failure would be replayed from the DLQ and duplicate the committed events.
          committed = true;
          postCommitAfterPhase.appended(streamId, newEvents, envelopes, appendResult);
          committedResult =
              finishCommitted(
                  streamId, decider, state, newEvents, history, envelopes, appendResult);
          postCommitAfterPhase.accept(committedResult);
          return committedResult;
        } else {
          var keyed =
              appendWithKeyAnswered(
                  command, streamId, envelopes, history.version(), key, commandType, dispatched);
          committed = true;
          if (keyed.alreadyApplied()) {
            // Concurrent winner recorded it first — return an already-applied result, no
            // projections re-run.
            committedResult =
                new CommandResult(
                    List.of(),
                    streamId,
                    keyed.finalVersion(),
                    keyed.globalOffsets(),
                    List.of(),
                    key.value(),
                    CommandBus.ShortCircuitReason.IDEMPOTENT_REPLAY);
            postCommitAfterPhase.committed(committedResult);
            metrics.recordInboxReplayHit(commandType);
            postCommitAfterPhase.accept(committedResult);
            return committedResult;
          }
          var appendResult =
              new EventStore.AppendResult(keyed.globalOffsets(), keyed.finalVersion());
          postCommitAfterPhase.appended(streamId, newEvents, envelopes, appendResult);
          committedResult =
              finishCommitted(
                  streamId, decider, state, newEvents, history, envelopes, appendResult);
          postCommitAfterPhase.accept(committedResult);
          return committedResult;
        }
      } catch (Exception e) {
        if (committed) {
          // E.g. lock release failing after the append committed. The events are persisted,
          // so the command is a success; never report failure or publish to the DLQ here.
          LOG.error(
              "Failure after events were committed for command {} on stream {} — "
                  + "reporting success to avoid a duplicate-producing DLQ replay",
              LogSanitizer.sanitizeForLog(commandId.value()),
              LogSanitizer.sanitizeForLog(streamId.value()),
              e);
          if (committedResult != null) {
            return committedResult;
          }
          // Defensive: every path assigns committedResult before anything that can throw, so this
          // is unreachable in practice.
          if (e instanceof RuntimeException re) {
            throw re;
          }
          throw new CommandExecutionException(
              command, commandId, streamId, "Failed to execute command", e);
        }
        if (outcomeUnknownFailure != null) {
          // The domain rejected the command and the inbox could not say whether the key was
          // already recorded. The failure propagates so a saga redelivers, but it is neither
          // retried here nor dead-lettered: a replay could only repeat the recorded outcome (an
          // inbox no-op) or re-run a decision the domain rejected, and a re-run after the state
          // has moved on could execute a command whose caller was told it was rejected.
          if (outcomeUnknownFailure instanceof IdempotencyKeyConflictException) {
            LOG.info(
                "Not dead-lettering command {} ({}): the decider rejected it, and its idempotency"
                    + " key is recorded for another command or stream; the caller gets the key"
                    + " conflict with the rejection attached",
                LogSanitizer.sanitizeForLog(commandId.value()),
                command.getClass().getSimpleName());
            throw outcomeUnknownFailure;
          }
          LOG.info(
              "Not dead-lettering command {} ({}): the decider rejected it and the inbox lookup"
                  + " for its idempotency key failed ({}), so the outcome is unknown; the caller"
                  + " gets the lookup failure with the rejection attached",
              LogSanitizer.sanitizeForLog(commandId.value()),
              command.getClass().getSimpleName(),
              outcomeUnknownFailure.getClass().getSimpleName());
          throw outcomeUnknownFailure;
        }
        // LockAcquisitionException (LocalStripedLocker) is a subtype of LockException
        // (PgAdvisoryLocker), so the single LockException check covers both lockers.
        boolean transientFailure =
            e instanceof OptimisticLockException || e instanceof LockException;
        if (transientFailure && attempt < retryPolicy.maxAttempts()) {
          LOG.debug(
              "Transient {} on attempt {}/{} for command {} on stream {} — retrying",
              e.getClass().getSimpleName(),
              attempt,
              retryPolicy.maxAttempts(),
              LogSanitizer.sanitizeForLog(commandId.value()),
              LogSanitizer.sanitizeForLog(streamId.value()));
          metrics.recordCommandRetried(commandType);
          if (sleepForRetryBackoff(retryPolicy.delayForAttempt(attempt))) {
            continue;
          }
          // Interrupted mid-backoff (typically shutdown): abandon the retries, but record the
          // command in the DLQ first — like any other abandoned failure it must not be lost.
          RuntimeException interrupted =
              new CommandExecutionException(
                  command,
                  commandId,
                  streamId,
                  "Interrupted during retry backoff after attempt " + attempt,
                  e);
          DeadLetterRecord interruptedEntry =
              maybePublishToDeadLetterQueue(
                  command, commandType, commandId, streamId, e, attempt, commandTimestamp, key);
          if (interruptedEntry != null) {
            throw new CommandDeadLetteredException(
                command,
                interruptedEntry.entryId(),
                streamId,
                key,
                interruptedEntry.outcome(),
                interrupted);
          }
          throw interrupted;
        }
        // Permanent failure or retries exhausted — publish to DLQ before propagating, unless the
        // failure is a business rejection (see dlqEligible).
        RuntimeException failure =
            e instanceof RuntimeException re
                ? re
                : new CommandExecutionException(
                    command, commandId, streamId, "Failed to execute command", e);
        DeadLetterRecord entry =
            maybePublishToDeadLetterQueue(
                command, commandType, commandId, streamId, e, attempt, commandTimestamp, key);
        if (entry != null) {
          // The entry is stored, so the command's outcome is pending, not final: a replay of the
          // entry, under the command's own key when it has one, can still apply it. The caller is
          // told so, with the entry's id and its outcome, instead of a failure it would take for
          // the last word and answer by sending the operation again, under a new key that no inbox
          // row pairs with the replay. The failure is the cause; interceptors and an executeAsync
          // future see it alone.
          throw new CommandDeadLetteredException(
              command, entry.entryId(), streamId, key, entry.outcome(), failure);
        }
        throw failure;
      }
    }
    // This should never be reached but compiler needs it
    throw new IllegalStateException("Retry policy exhausted without result");
  }

  /**
   * Appends through the event store and records {@code streamrune.events.duration} — the store
   * round trip an operator's append-latency alert is written against. Timing here rather than
   * inside one store implementation keeps the timer live for every {@link EventStore}.
   *
   * <p>The sample is taken in a {@code finally} so a slow FAILING append (lock timeout, statement
   * timeout, conflict) is visible in the latency series too — the degradation an alert must catch
   * is exactly the one that also starts failing. Recording never alters control flow: a throwing
   * collector is logged and swallowed.
   */
  private EventStore.AppendResult appendTimed(
      StreamId streamId, List<EventEnvelope> envelopes, Version expectedVersion) {
    long startNanos = System.nanoTime();
    try {
      return eventStore.append(streamId, envelopes, expectedVersion);
    } finally {
      recordAppendDuration(envelopes, startNanos);
    }
  }

  /**
   * Keyed sibling of {@link #appendTimed}. A keyed ZERO-event append writes only the inbox claim —
   * no event is appended — so it contributes no sample to {@code streamrune.events.duration}; see
   * {@link #recordAppendDuration}.
   */
  private EventStore.IdempotentAppendResult appendWithKeyTimed(
      StreamId streamId,
      List<EventEnvelope> envelopes,
      Version expectedVersion,
      IdempotencyKey key,
      String commandType,
      SagaDispatchOffer dispatched) {
    long startNanos = System.nanoTime();
    try {
      return eventStore.appendWithKey(
          streamId, envelopes, expectedVersion, key, commandType, fenceOrigin(dispatched, key));
    } finally {
      recordAppendDuration(envelopes, startNanos);
    }
  }

  /**
   * {@link #appendWithKeyTimed}, re-examining the conflict of the store's claim-loser branch. The
   * store compares the recorded command type exactly; when the row it lost the claim to is this
   * command's under another name (an alias: two replicas whose registries name the class
   * differently during a rename sent it at the same moment) on the same stream, the command is
   * answered from the inbox row as the lookup under the lock answers it — one read, no write. Any
   * other conflict is rethrown stamped ({@link #conflict}).
   */
  private <C extends Command> EventStore.IdempotentAppendResult appendWithKeyAnswered(
      C command,
      StreamId streamId,
      List<EventEnvelope> envelopes,
      Version expectedVersion,
      IdempotencyKey key,
      String commandType,
      SagaDispatchOffer dispatched) {
    try {
      return appendWithKeyTimed(streamId, envelopes, expectedVersion, key, commandType, dispatched);
    } catch (IdempotencyKeyConflictException lostClaim) {
      if (!isRecordedFor(
          command, streamId, lostClaim.recordedCommandType(), lostClaim.recordedStreamId())) {
        throw conflict(lostClaim);
      }
      CommandInbox.InboxResult recorded =
          // A claimed key whose row is gone (pruned a moment after the claim) is answered as the
          // stores answer it: a retriable failure, under which a repeated append claims the key
          // anew; never as a conflict, which a saga would compensate.
          commandInbox.find(key).orElseThrow(() -> EventAppendSupport.inboxConflictWithoutRow(key));
      if (!isRecordedFor(command, streamId, recorded.commandType(), recorded.streamId())) {
        throw conflict(lostClaim);
      }
      return new EventStore.IdempotentAppendResult(
          recorded.globalOffsets(), recorded.finalVersion(), true);
    }
  }

  /**
   * The failure of a command whose decider returned an event of a class the registry would not
   * name: {@link EventTypeRegistry#eventTypeOf} threw {@link UnsupportedOperationException}. The
   * registry cannot name that class, so the command fails as one whose event has no name, with an
   * {@link UnregisteredEventClassException} whose cause is the registry's exception: nothing was
   * written, the command is dead-lettered and not counted by the circuit breaker, and a saga
   * quarantines the step that met it.
   *
   * @param registry the registry that refused
   * @param eventClass the class it would not name
   * @param cannotName its exception
   */
  static UnregisteredEventClassException unnamedEvent(
      EventTypeRegistry registry, Class<?> eventClass, UnsupportedOperationException cannotName) {
    return new UnregisteredEventClassException(
        eventClass,
        "The event type registry "
            + registry.getClass().getName()
            + " cannot name "
            + eventClass.getName()
            + ": EventTypeRegistry#eventTypeOf(Class) threw UnsupportedOperationException."
            + " Implement eventTypeOf(Class) for every event class the registry resolves",
        cannotName);
  }

  /**
   * Records one {@code streamrune.events.duration} sample for an append that actually carried
   * events. An empty append (the keyed zero-event inbox claim) appends nothing, so counting it
   * would dilute the append-latency distribution with a different operation.
   */
  private void recordAppendDuration(List<EventEnvelope> envelopes, long startNanos) {
    if (envelopes.isEmpty()) {
      return;
    }
    metrics.recordEventAppendDuration(System.nanoTime() - startNanos);
  }

  /**
   * Acquires the stream's lock and records the time spent waiting. The wait is recorded whether
   * acquisition succeeds or fails (a failed acquisition still consumed wait time up to the
   * timeout), so the lock-wait timer reflects real contention.
   *
   * <p>Reentrant on the SAME thread for the SAME stream, regardless of which {@link
   * AggregateLocker} is configured — see {@link #heldStreamLocks}. When {@code streamId} is already
   * held by this thread, this returns a no-op handle instead of calling the real locker again;
   * otherwise it acquires normally and registers the stream for the duration of the returned
   * handle. A different stream — including another aggregate type with the same id value — is
   * unaffected and still acquires its own lock through the real locker.
   */
  private AutoCloseable acquireLockTimed(StreamId streamId, long startNanos) {
    Set<StreamId> held = heldStreamLocks.get();
    if (held.contains(streamId)) {
      recordLockWait(startNanos);
      return NOOP_LOCK;
    }
    AutoCloseable real;
    try {
      real = locker.acquireLock(streamId, lockTimeout);
    } catch (Throwable notAcquired) {
      try {
        recordLockWait(startNanos);
      } catch (VirtualMachineError metricsError) {
        lateFailure(notAcquired, metricsError);
      }
      throw notAcquired;
    }
    // The lock is held and the caller's try-with-resources does not own it yet: whatever is thrown
    // from here to the return — a VirtualMachineError of the metrics, an OutOfMemoryError of the
    // handle's allocation — releases it first. A lock dropped here would stay held for good.
    try {
      recordLockWait(startNanos);
      held.add(streamId);
      return new HeldStreamLock(real, held, streamId, Thread.currentThread());
    } catch (Throwable afterAcquisition) {
      try {
        real.close();
      } catch (Throwable releaseFailure) {
        if (releaseFailure != afterAcquisition) {
          afterAcquisition.addSuppressed(releaseFailure);
        }
      }
      // The stream was not in the set on entry, so whatever add() got to do is undone.
      held.remove(streamId);
      if (held.isEmpty()) {
        heldStreamLocks.remove();
      }
      throw afterAcquisition;
    }
  }

  private void recordLockWait(long startNanos) {
    metrics.recordLockWait(System.nanoTime() - startNanos);
  }

  /** A stream lock this thread holds through the real locker; closing it releases the lock. */
  private final class HeldStreamLock implements AutoCloseable {
    private final AutoCloseable real;
    private final Set<StreamId> held;
    private final StreamId streamId;
    private final Thread owner;

    HeldStreamLock(AutoCloseable real, Set<StreamId> held, StreamId streamId, Thread owner) {
      this.real = real;
      this.held = held;
      this.streamId = streamId;
      this.owner = owner;
    }

    @Override
    public void close() throws Exception {
      try (var _ = HeldInterrupt.hold()) {
        real.close();
      } finally {
        held.remove(streamId);
        // Drop the thread's (now empty) set so a pooled thread keeps nothing between commands;
        // only on the owning thread, whose set this is.
        if (held.isEmpty() && Thread.currentThread() == owner) {
          heldStreamLocks.remove();
        }
      }
    }
  }

  /**
   * The result of an append that committed, as it is known before {@link #finishCommitted} runs:
   * the store's version and offsets, the envelopes as they were appended. An {@link Error} thrown
   * by {@code finishCommitted} still leaves a command that committed, and this is the result its
   * interceptors' {@code after()} and the ERROR line get. Built only on that Error's path.
   */
  private static CommandResult committedBeforeFinishing(
      StreamId streamId,
      List<? extends DomainEvent> newEvents,
      List<EventEnvelope> envelopes,
      EventStore.AppendResult appendResult) {
    return new CommandResult(
        newEvents,
        streamId,
        appendResult.finalVersion(),
        appendResult.globalOffsets(),
        List.copyOf(envelopes));
  }

  /**
   * Completes a committed command: records append metrics, rebuilds envelopes with the
   * store-assigned global offsets, and saves a snapshot if due. Called after {@code
   * eventStore.append()} committed, so every failure in here is logged and swallowed — the events
   * are durable and the command must report success.
   */
  private <C extends Command, S extends AggregateState, E extends DomainEvent>
      CommandResult finishCommitted(
          StreamId streamId,
          Decider<C, S, E> decider,
          S stateBeforeDecide,
          List<E> newEvents,
          AggregateHistory history,
          List<EventEnvelope> envelopes,
          EventStore.AppendResult appendResult) {
    for (int i = 0; i < appendResult.globalOffsets().size(); i++) {
      metrics.recordEventAppended();
    }

    List<EventEnvelope> finalEnvelopes = envelopes;
    if (appendResult.globalOffsets().size() != newEvents.size()) {
      LOG.error(
          "Global offset count mismatch after commit on stream {}: expected {} but got {} — "
              + "events are committed; result envelopes keep their placeholder offsets",
          LogSanitizer.sanitizeForLog(streamId.value()),
          newEvents.size(),
          appendResult.globalOffsets().size());
    } else {
      List<EventEnvelope> rebuilt = new ArrayList<>(newEvents.size());
      for (int i = 0; i < newEvents.size(); i++) {
        var original = envelopes.get(i);
        rebuilt.add(
            new EventEnvelope(
                appendResult.globalOffsets().get(i),
                original.streamId(),
                original.version(),
                original.eventType(),
                original.event(),
                original.metadata()));
      }
      finalEnvelopes = rebuilt;
    }

    try (var _ = HeldInterrupt.hold()) {
      maybeSnapshot(streamId, decider, stateBeforeDecide, newEvents, history, finalEnvelopes);
    } catch (RuntimeException e) {
      LOG.error(
          "Snapshot save failed after commit on stream {} — events are committed; "
              + "a later command will retry snapshotting",
          LogSanitizer.sanitizeForLog(streamId.value()),
          e);
    }

    return new CommandResult(
        newEvents,
        streamId,
        appendResult.finalVersion(),
        appendResult.globalOffsets(),
        List.copyOf(finalEnvelopes));
  }

  /**
   * Gates {@link #publishToDeadLetterQueue} on {@link #dlqEligible}: a business rejection (e.g. a
   * {@link DomainException} thrown by {@code decider.guard}/{@code decide}) is a correct, final
   * answer from the domain, not a transient or infrastructural fault — dead-lettering it would let
   * DLQ retry infrastructure blindly replay the command later and re-run a decision the domain
   * already, correctly rejected. Ineligible failures are neither published nor counted as
   * dead-lettered; they are logged and propagate unchanged.
   *
   * @return the dead-letter entry that holds the command ({@link #publishToDeadLetterQueue}), or
   *     {@code null} when none does
   */
  private DeadLetterRecord maybePublishToDeadLetterQueue(
      Command command,
      String commandType,
      CommandId commandId,
      StreamId streamId,
      Exception exception,
      int attempts,
      Instant timestamp,
      IdempotencyKey key) {
    if (!dlqEligible.test(exception)) {
      LOG.info(
          "Not dead-lettering command {} ({}): {} is a business rejection, not an "
              + "infrastructure failure — replaying it would re-run a decision the domain "
              + "already, correctly rejected",
          LogSanitizer.sanitizeForLog(commandId.value()),
          commandType,
          exception.getClass().getSimpleName());
      return null;
    }
    // The command can fail because its thread is interrupted, and the entry must be stored all the
    // same: the caller is told of it by the entry's id.
    try (var _ = HeldInterrupt.hold()) {
      return publishToDeadLetterQueue(
          command, commandType, commandId, streamId, exception, attempts, timestamp, key);
    }
  }

  /**
   * Records the failed command in the dead letter queue, unless another channel owns its recovery,
   * there is no queue, or the queue holds an entry of the command under its key already.
   *
   * <p><b>One entry per keyed command.</b> Before it stores an entry for a keyed command, the bus
   * asks the queue for the entries under the key ({@link DeadLetterQueue#findByIdempotencyKey}).
   * One of the same command — its type and its stream, the two things the command inbox matches a
   * key's row against — means a send under the key was dead-lettered already and this one failed
   * again: nothing is stored, and the caller is answered with that entry and its outcome ({@link
   * #outcomeOf}). A client that re-sends under its key during an outage therefore leaves one entry,
   * not one per re-send. The lookup is a read before the insert and adds no crash point: a crash
   * before the insert leaves what a failed send leaves without it. A lookup that fails costs the
   * command nothing: the bus stores the entry as without it.
   *
   * <p><b>Two sends at the same moment.</b> Two replicas whose sends under one key fail together
   * both find nothing before they insert. The queue keeps one entry per command under a key ({@link
   * DeadLetterQueue#publish}), so one of the two inserts stores nothing; after a keyed publish the
   * bus reads the entries under the key again, and when the one that holds the command is not its
   * own it answers its caller with that entry, exactly as a re-send after the first is answered.
   * The read after the insert is a read too and adds no crash point: a crash between the insert and
   * the read leaves the row the insert stored, or none when it lost to the other send.
   *
   * <p><b>An interrupt during the insert.</b> One that is pending before the insert is held back.
   * One that arrives while the insert runs is not, and on a virtual thread it fails the socket
   * call: the caller gets the original failure, with the failed publish suppressed in it. In
   * auto-commit the row is stored when the statement reached the database; in manual commit, when
   * the commit did. No row is what a crash before the insert leaves, a stored row what a crash
   * after it leaves: a keyed entry is replayed under its key, which the inbox answers when the
   * caller's own retry ran first, and an unkeyed one waits for an operator. A re-send under the key
   * finds the stored entry or stores one.
   *
   * @return the entry that holds the command — the one this call stored, or the one the queue held
   *     under the key already — or {@code null} when none does: no queue is configured, the
   *     execution replays an entry ({@code DLQ_REPLAY}), a saga dispatched the command, a dispatch
   *     cause is bound, or the publish failed (its exception is attached to {@code exception} as
   *     suppressed)
   */
  private DeadLetterRecord publishToDeadLetterQueue(
      Command command,
      String commandType,
      CommandId commandId,
      StreamId streamId,
      Exception exception,
      int attempts,
      Instant timestamp,
      IdempotencyKey key) {
    if (deadLetterQueue == null) {
      return null;
    }
    if (Boolean.TRUE.equals(ScopedValueReads.valueOrNull(DLQ_REPLAY))) {
      // This execution replays an existing DLQ entry; the retry infrastructure tracks attempts
      // on the original entry. Publishing again would add a new entry on every retry cycle.
      LOG.debug(
          "Skipping DLQ publish for command {} ({}) — execution replays an existing DLQ entry",
          LogSanitizer.sanitizeForLog(commandId.value()),
          commandType);
      return null;
    }
    if (StreamRuneContext.isSagaDispatch()) {
      // The saga subsystem, not this queue, owns the recovery of a command a saga issued. Every
      // outcome is covered by one of its own durable channels: compensate (claim-first, terminal),
      // propagate for redelivery (the subscription checkpoint stays, and the command is dispatched
      // again under the same deterministic forward key), the saga's own timeout() into
      // SagaTimeoutRunner compensation, or the compensation resume paths bounded by
      // SagaCompensationRetrySweeper's give-up -> FAULTED. A dead-letter entry would be a second,
      // uncoordinated retry channel for the same command, whose replay would dispatch a command the
      // saga may already have compensated or superseded.
      LOG.debug(
          "Skipping DLQ publish for command {} ({}) — saga-owned; the saga subsystem owns its"
              + " recovery (compensation, redelivery, timeout, or the compensation resume paths)",
          LogSanitizer.sanitizeForLog(commandId.value()),
          commandType);
      return null;
    }
    if (StreamRuneContext.cause() != null) {
      // A dispatch cause is bound by saga dispatch (the block above) and by
      // StreamRuneContext.continuing, a listener's reaction to a stored event, which is not a saga
      // dispatch and so reaches this block. Whoever bound the cause retries the command: the
      // listener lets the failure propagate and its subscription delivers the causing event again.
      // A dead-letter row has no place for the causing event or for a saga origin, and its replay
      // runs under the idempotency key of that redelivery: whichever reached the inbox first would
      // decide whether the stored event names its cause and its saga, one row would be written per
      // failed delivery, and without a key every row's replay would execute the command once more.
      // A cause bound to null is no cause (InMemoryEventSubscription binds it so around a listener
      // it calls on a dispatching thread): such a command is dead-lettered like any other.
      LOG.debug(
          "Skipping DLQ publish for command {} ({}) — a dispatch cause is bound; its caller"
              + " retries it",
          LogSanitizer.sanitizeForLog(commandId.value()),
          commandType);
      return null;
    }
    if (key != null) {
      DeadLetterRecord stored = entryStoredUnder(key, command, commandId, streamId);
      if (stored != null) {
        return stored;
      }
    }
    String commandPayload;
    // Why the entry holds no payload, recorded on the entry; null when it holds one.
    String noPayload = null;
    try {
      commandPayload = objectMapper.writeValueAsString(command);
    } catch (JsonProcessingException | RuntimeException e) {
      // A serialization fault — INCLUDING the crypto module's deliberate fail-fast
      // CryptoOperationException (thrown on a Vault/KMS outage or a null @Encrypted subjectId) —
      // must NEVER fall back to command.toString(): that re-emits raw @Encrypted PII, which either
      // leaks plaintext on a text store or, on PostgresDeadLetterQueue, fails the ?::jsonb cast so
      // the entry is silently DROPPED. Instead persist a metadata-only entry: a valid JSON-null
      // payload (survives the jsonb cast, is retained) plus the command type + error metadata the
      // request already carries, so an operator still sees that a command failed and why — without
      // leaking the payload. Mirrors the saga poison quarantine's metadata-only philosophy.
      commandPayload = METADATA_ONLY_PAYLOAD;
      noPayload = "the command could not be serialized (" + e.getClass().getName() + ")";
      LOG.warn(
          "Serializing command {} ({}) for the dead letter queue failed ({}); recording a "
              + "metadata-only entry with a JSON-null payload to avoid leaking @Encrypted PII and "
              + "to survive the JSONB payload constraint — never command.toString()",
          LogSanitizer.sanitizeForLog(commandId.value()),
          commandType,
          e.getClass().getName(),
          e);
    }
    String refusal = storablePayloads.refusal(commandPayload);
    if (refusal != null) {
      // A payload the queue's store cannot hold (a U+0000 in a text field, a number jsonb refuses)
      // would fail the entry's insert, and the entry, the command's only recovery channel, would
      // not exist. The same metadata-only entry is recorded instead, on every backend alike.
      commandPayload = METADATA_ONLY_PAYLOAD;
      noPayload = "the command's JSON cannot be stored: " + refusal;
      LOG.warn(
          "The payload of command {} ({}) cannot be stored in the dead letter queue: {}; recording"
              + " a metadata-only entry with a JSON-null payload",
          LogSanitizer.sanitizeForLog(commandId.value()),
          commandType,
          refusal);
    }
    // Capture the bound request context so a replay can rebind the original correlation/user/trace.
    // Without it the replay runs anonymous: events lose correlation and fail-closed authorization
    // rejects @RequireRole commands that originally passed, burning their retries. When no context
    // is bound (e.g. a background command) all three are null and the replay runs unbound.
    CorrelationId correlationId = null;
    UserId userId = null;
    TraceId traceId = null;
    // capture(): a context bound to null is no context.
    StreamRuneContext.RequestContext ctx = StreamRuneContext.capture();
    if (ctx != null) {
      correlationId = ctx.correlationId();
      userId = ctx.userId();
      traceId = ctx.traceId();
    }
    // An interrupt can arrive after the caller's hold began, for example during the lookup. The
    // insert and the read after it start without it.
    try (var _ = HeldInterrupt.hold()) {
      deadLetterQueue.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              commandPayload,
              // The command's name in the bus's registry, as the inbox records it: the replay
              // resolves it, canonical or alias, back to the class through the same registry, and
              // binds the replay to the entry's stream.
              commandType,
              commandId,
              streamId,
              exception.getClass().getName(),
              // dead_letter_queue.error_message is a persisted-text sink; a NUL in the raw
              // message would fail this INSERT and the entry — the command's only recovery channel
              // — would never exist.
              LogSanitizer.sanitizeFreeText(storedErrorMessage(exception, noPayload)),
              attempts,
              timestamp,
              correlationId,
              userId,
              traceId,
              // Persist the caller's original IdempotencyKey (null for unkeyed commands) so the
              // retry runner replays under it instead of a synthetic dlq-replay:<commandId> key.
              // Otherwise a keyed effectively-once command that failed on transient infra would be
              // replayed under a different key, and the client's own at-least-once redelivery under
              // the original key would NOT dedup against it at the inbox — running the handler
              // twice and duplicating the committed domain events (the double-execution defect).
              key));
      if (key != null) {
        DeadLetterRecord other = entryStoredInsteadOf(key, command, commandId, streamId);
        if (other != null) {
          return other;
        }
      }
      metrics.recordDeadLetterPublished(commandType);
      // A fresh entry: no replay has been attempted, and its command was first received now. An
      // entry without a payload has nothing a replay could apply: it waits for an operator.
      return new DeadLetterRecord(
          commandId,
          key != null && noPayload == null
              ? CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY
              : CommandDeadLetteredException.PendingOutcome.AWAITING_OPERATOR);
    } catch (RuntimeException e) {
      // The original command failure still propagates to the caller; attach the DLQ failure as
      // suppressed so it is visible on the propagated exception, not only in this log line.
      if (e != exception) {
        exception.addSuppressed(e);
      }
      LOG.error(
          "Failed to publish command {} ({}) to the dead letter queue; "
              + "the original command failure still propagates",
          LogSanitizer.sanitizeForLog(commandId.value()),
          commandType,
          e);
      return null;
    }
  }

  /**
   * The error text a dead-letter entry stores: the failure's message, led, for an entry without a
   * payload, by why it has none, so an operator reads it on the entry. Sanitized by the caller.
   */
  private static String storedErrorMessage(Throwable exception, String noPayload) {
    String message = exception.getMessage();
    if (noPayload == null) {
      return message;
    }
    return "[no payload recorded: " + noPayload + "]" + (message == null ? "" : " " + message);
  }

  /** The dead-letter entry that holds a failed command, and what happens to it. */
  private record DeadLetterRecord(
      CommandId entryId, CommandDeadLetteredException.PendingOutcome outcome) {}

  /**
   * The entry the queue holds of {@code command} under {@code key} — same command type, same stream
   * — or {@code null} when it holds none, the queue does not look entries up by key, or the lookup
   * failed.
   */
  private DeadLetterRecord entryStoredUnder(
      IdempotencyKey key, Command command, CommandId commandId, StreamId streamId) {
    if (!deadLetterLookupSupported) {
      return null;
    }
    List<DeadLetterQueue.DeadLetterEntry> underKey;
    try {
      underKey = deadLetterQueue.findByIdempotencyKey(key);
    } catch (UnsupportedOperationException _) {
      deadLetterLookupSupported = false;
      LOG.debug(
          "DeadLetterQueue {} does not support findByIdempotencyKey(); a keyed command that fails"
              + " again under the same key stores another entry",
          deadLetterQueue.getClass().getSimpleName());
      return null;
    } catch (RuntimeException lookupFailure) {
      LOG.warn(
          "Could not look up the dead-letter entries under the key of command {} ({}): {}. Storing"
              + " an entry for this failure",
          LogSanitizer.sanitizeForLog(commandId.value()),
          command.getClass().getSimpleName(),
          LogSanitizer.sanitizeFreeText(lookupFailure.getMessage()));
      return null;
    }
    DeadLetterQueue.DeadLetterEntry match = entryOf(underKey, command, streamId);
    if (match == null) {
      return null;
    }
    CommandDeadLetteredException.PendingOutcome outcome = outcomeOf(match);
    LOG.info(
        "Not storing a second dead-letter entry for command {} ({}): entry {} holds it under its"
            + " idempotency key and is {}",
        LogSanitizer.sanitizeForLog(commandId.value()),
        command.getClass().getSimpleName(),
        LogSanitizer.sanitizeForLog(match.commandId().value()),
        outcome == CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY
            ? "queued for replay"
            : "awaiting an operator");
    return new DeadLetterRecord(match.commandId(), outcome);
  }

  /**
   * Of the entries under a key, the one that holds {@code command} — a command type its class
   * answers to (its canonical name or an alias), same stream — or {@code null} when none does. Of
   * several (a queue that does not keep one entry per command under a key) one the retry schedule
   * still replays is chosen, since the command is then queued for replay.
   */
  private DeadLetterQueue.DeadLetterEntry entryOf(
      List<DeadLetterQueue.DeadLetterEntry> underKey, Command command, StreamId streamId) {
    DeadLetterQueue.DeadLetterEntry match = null;
    for (DeadLetterQueue.DeadLetterEntry entry : underKey) {
      if (!isRecordedFor(command, streamId, entry.commandType(), entry.streamId())) {
        continue;
      }
      if (outcomeOf(entry) == CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY) {
        return entry;
      }
      if (match == null) {
        match = entry;
      }
    }
    return match;
  }

  /**
   * After a keyed publish: the entry that holds {@code command} under {@code key} when it is not
   * the one this publish asked to store ({@code commandId}) — another send of the command stored
   * its entry at the same moment, and the queue, which keeps one entry per command under a key,
   * stored nothing for this one — or {@code null} when this publish's entry is the one, the queue
   * does not look entries up by key, or the read failed (the publish then counts as stored, as it
   * does without the read).
   */
  private DeadLetterRecord entryStoredInsteadOf(
      IdempotencyKey key, Command command, CommandId commandId, StreamId streamId) {
    if (!deadLetterLookupSupported) {
      return null;
    }
    List<DeadLetterQueue.DeadLetterEntry> underKey;
    try {
      underKey = deadLetterQueue.findByIdempotencyKey(key);
    } catch (RuntimeException readFailure) {
      LOG.warn(
          "Could not read back the dead-letter entries under the key of command {} ({}) after"
              + " storing its entry: {}",
          LogSanitizer.sanitizeForLog(commandId.value()),
          command.getClass().getSimpleName(),
          LogSanitizer.sanitizeFreeText(readFailure.getMessage()));
      return null;
    }
    for (DeadLetterQueue.DeadLetterEntry entry : underKey) {
      if (entry.commandId().equals(commandId)
          && isRecordedFor(command, streamId, entry.commandType(), entry.streamId())) {
        return null;
      }
    }
    DeadLetterQueue.DeadLetterEntry match = entryOf(underKey, command, streamId);
    if (match == null) {
      return null;
    }
    CommandDeadLetteredException.PendingOutcome outcome = outcomeOf(match);
    LOG.info(
        "Not storing a second dead-letter entry for command {} ({}): another send under its"
            + " idempotency key stored entry {} at the same moment, which is {}",
        LogSanitizer.sanitizeForLog(commandId.value()),
        command.getClass().getSimpleName(),
        LogSanitizer.sanitizeForLog(match.commandId().value()),
        outcome == CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY
            ? "queued for replay"
            : "awaiting an operator");
    return new DeadLetterRecord(match.commandId(), outcome);
  }

  /**
   * What happens to a keyed entry under the retry runner's rules, as far as this bus knows them
   * ({@link Builder#deadLetterRetryPolicy}, {@link Builder#inboxRetentionMaxAge}): the schedule
   * replays it until its replays have exhausted the policy's {@code maxRetries} attempts, and
   * refuses it once its command was first received longer ago than the inbox window. Either way an
   * operator decides about it.
   */
  private CommandDeadLetteredException.PendingOutcome outcomeOf(
      DeadLetterQueue.DeadLetterEntry entry) {
    if (METADATA_ONLY_PAYLOAD.equals(entry.commandPayload())) {
      return CommandDeadLetteredException.PendingOutcome.AWAITING_OPERATOR;
    }
    boolean exhausted = entry.dlqAttempts() >= deadLetterRetryPolicy.maxRetries();
    boolean stale =
        inboxRetentionMaxAge != null
            && entry.firstAttemptAt().plus(inboxRetentionMaxAge).isBefore(clock.instant());
    return exhausted || stale
        ? CommandDeadLetteredException.PendingOutcome.AWAITING_OPERATOR
        : CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY;
  }

  @SuppressWarnings("unchecked")
  /**
   * Folds the loaded history into aggregate state and emits the reconstruction metrics: {@code
   * streamrune.snapshots.loaded} once when the store actually returned a snapshot to rehydrate
   * from, and {@code streamrune.events.replayed} once per event folded through {@link
   * Decider#evolve} (the events after the snapshot, or the whole stream when no snapshot exists).
   * Emitting here rather than inside one event-store implementation keeps the series live for EVERY
   * {@link EventStore} — Postgres, in-memory and third-party alike — which is exactly what the
   * operator contract in {@code docs/guide/production.md} promises; {@code snapshots.discarded}
   * stays in the store because only the store can observe a discard.
   *
   * <p>The metrics are guarded: this runs on the PRE-commit path, and a throwing metrics collector
   * must never fail (and thus dead-letter/retry) an otherwise valid command.
   */
  private <C extends Command, S extends AggregateState, E extends DomainEvent> S reconstructState(
      Decider<C, S, E> decider, AggregateHistory history) {
    S state;
    if (history.snapshotState() != null) {
      state = (S) history.snapshotState();
    } else {
      state = decider.initialState();
    }
    for (EventEnvelope envelope : history.events()) {
      state = decider.evolve(state, (E) envelope.event());
    }
    if (history.snapshotState() != null) {
      metrics.recordSnapshotLoaded();
    }
    for (int i = 0; i < history.events().size(); i++) {
      metrics.recordEventReplayed();
    }
    return state;
  }

  private <E extends DomainEvent> List<EventEnvelope> buildEnvelopes(
      StreamId streamId,
      List<E> events,
      Version currentVersion,
      CommandId commandId,
      SagaDispatchOffer dispatched) {
    EventProvenance provenance =
        EventProvenance.of(
            dispatched,
            dispatched == null ? StreamRuneContext.cause() : null,
            this::getCorrelationId);
    List<EventEnvelope> envelopes = new ArrayList<>(events.size());
    Version version = currentVersion;
    for (E event : events) {
      version = version.next();
      // Every event is named before the first append call: an event the registry cannot name
      // fails the command with nothing written, no event, no inbox claim, no outbox or audit row.
      EventType eventType;
      try {
        eventType = eventTypeRegistry.eventTypeOf(event.getClass());
      } catch (UnsupportedOperationException cannotName) {
        throw unnamedEvent(eventTypeRegistry, event.getClass(), cannotName);
      }
      EventMetadata metadata = buildMetadata(provenance, commandId);
      envelopes.add(
          new EventEnvelope(GlobalOffset.initial(), streamId, version, eventType, event, metadata));
    }
    return envelopes;
  }

  /**
   * The correlation id of the events the command in progress produces: the one the dispatch records
   * ({@link BoundCorrelationId#ofTheCommandInProgress()}) — the bound saga origin's, derived and
   * not copied from the bound request context, so an event that carries an origin always carries
   * that origin's correlation id; otherwise the bound context's; otherwise the one {@link
   * #executeCounted} generated for this dispatch before its interceptors ran. A reserved one that
   * is not the origin's has been refused by then ({@link
   * BoundCorrelationId#refuseForeignReserved}).
   */
  private CorrelationId getCorrelationId() {
    return BoundCorrelationId.ofTheCommandInProgress();
  }

  /**
   * Where the events of a dispatch take their saga origin, causation id and correlation id from.
   *
   * <p>A saga dispatch hands the bus its saga beside the scoped values it binds ({@link
   * SagaDispatchOffer}), and the bus compares the two at the start of the dispatch ({@link
   * #refuseUnlessTheSagaDispatchsBindings}). The events of that command then carry the handed
   * saga's origin, causation id and correlation id, not values read again later. Any other dispatch
   * takes the origin and the causation id from the bound {@link StreamRuneContext#CAUSE} and from
   * nowhere else — no component of the request context and no baggage entry reaches {@link
   * EventMetadata#sagaOrigin()} or {@link EventMetadata#causationId()}; with no cause bound the
   * event carries neither and is a causation root — and the correlation id the dispatch records
   * ({@link #getCorrelationId()}).
   *
   * @param origin the saga origin of the events, or {@code null}
   * @param causationId the causation id of the events, or {@code null}
   * @param correlationId the correlation id of the events
   */
  record EventProvenance(SagaOrigin origin, CausationId causationId, CorrelationId correlationId) {

    /**
     * The provenance of the events of a dispatch.
     *
     * @param dispatched the saga a saga dispatch handed the dispatch, or {@code null}
     * @param cause the bound cause, read only when {@code dispatched} is {@code null}; {@code null}
     *     when none is bound
     * @param recorded the correlation id the dispatch records, asked for only when {@code
     *     dispatched} is {@code null}
     * @return the provenance
     */
    static EventProvenance of(
        SagaDispatchOffer dispatched,
        StreamRuneContext.DispatchCause cause,
        Supplier<CorrelationId> recorded) {
      if (dispatched != null) {
        return new EventProvenance(
            dispatched.origin(), dispatched.causationId(), dispatched.origin().correlationId());
      }
      return new EventProvenance(
          cause == null ? null : cause.sagaOrigin(),
          cause == null ? null : cause.causationId(),
          recorded.get());
    }
  }

  /**
   * The saga to fence a keyed append against. For a dispatch a saga handed its saga to, the handed
   * saga when its command is a fenced forward command, and none otherwise. For any other dispatch,
   * the forward marker bound for {@code key} ({@code StreamRuneContext.sagaForwardOf}), so a keyed
   * command nested inside a saga's forward command is not fenced.
   */
  static SagaOrigin fenceOrigin(SagaDispatchOffer dispatched, IdempotencyKey key) {
    if (dispatched != null) {
      return dispatched.forwardFenced() ? dispatched.origin() : null;
    }
    return StreamRuneContext.sagaForwardOf(key);
  }

  /**
   * Builds the metadata for one produced event. The timestamp is stamped from the bus {@link
   * #clock} at the moment of envelope construction (append time) — never the {@link
   * StreamRuneContext.RequestContext#timestamp() request-creation instant}. Reusing the
   * request-creation instant gave every event of a request — and every event of a replayed or
   * re-dispatched request bound to the same context — the same stale timestamp, undermining audit
   * ordering. Each call reads the clock afresh, so events of one command, and successive commands
   * under one bound context, receive distinct, monotonically-sensible timestamps. The caller's
   * trace id and the user identity are taken from the bound context; the span context from this
   * command's own {@code command/{CommandType}} span, which the {@link TracingCommandInterceptor}
   * of the chain started on this thread; the saga origin, the causation id and the correlation id
   * from {@code provenance}. The command's own id is recorded separately in {@link
   * EventMetadata#commandId()}.
   */
  private EventMetadata buildMetadata(EventProvenance provenance, CommandId commandId) {
    EventId eventId = IdGenerator.generateEventId();
    Instant now = clock.instant();
    // The span of this command, from the interceptor that started it, never from a header, the
    // request context or baggage: the bound context's traceId below is caller-supplied correlation
    // data. Its trace id is the request's, which a traceparent header chooses.
    SpanLink spanContext = commandSpans == null ? SpanLink.NONE : commandSpans.currentLink();

    // capture(): a context bound to null is no context.
    StreamRuneContext.RequestContext ctx = StreamRuneContext.capture();
    if (ctx != null) {
      return new EventMetadata(
          eventId,
          commandId,
          ctx.traceId(),
          provenance.correlationId(),
          provenance.causationId(),
          ctx.userId(),
          now,
          ctx.baggage(),
          provenance.origin(),
          spanContext);
    }
    return new EventMetadata(
        eventId,
        commandId,
        null,
        provenance.correlationId(),
        provenance.causationId(),
        null,
        now,
        null,
        provenance.origin(),
        spanContext);
  }

  /**
   * The first traced {@link TracingCommandInterceptor} of {@code chain} (its command area on), or
   * {@code null}.
   */
  private static TracingCommandInterceptor commandSpansOf(List<CommandInterceptor> chain) {
    for (CommandInterceptor interceptor : chain) {
      if (interceptor instanceof TracingCommandInterceptor commandSpans && commandSpans.traced()) {
        return commandSpans;
      }
    }
    return null;
  }

  @SuppressWarnings("unchecked")
  private <C extends Command, S extends AggregateState, E extends DomainEvent> void maybeSnapshot(
      StreamId streamId,
      Decider<C, S, E> decider,
      S stateBeforeDecide,
      List<E> newEvents,
      AggregateHistory history,
      List<EventEnvelope> envelopes) {
    if (!(snapshotPolicy instanceof SnapshotPolicy.EveryNEvents policy)) {
      return;
    }
    // Events since the last snapshot:
    // - history.events() = events loaded after the last snapshot (all events if none exists)
    // - newEvents = events just appended (not yet in history)
    // For a brand-new aggregate or a command immediately following a snapshot, history.events()
    // is empty (version == lastSnapshotVersion) and the just-appended events alone may already
    // reach the threshold — they must count too.
    long eventsSinceSnapshot = (long) history.events().size() + newEvents.size();
    if (eventsSinceSnapshot >= policy.n()) {
      S finalState = stateBeforeDecide;
      for (E event : newEvents) {
        finalState = decider.evolve(finalState, event);
      }
      Version newVersion = envelopes.getLast().version();
      // The purge generation the load saw: a forget that purged this stream's snapshot after the
      // load makes the store refuse the save, because finalState was built from data read before
      // the forget (see EventStore#saveSnapshot(StreamId, Version, AggregateState, int, long)).
      boolean stored =
          eventStore.saveSnapshot(
              streamId,
              newVersion,
              finalState,
              policy.snapshotVersion(),
              history.snapshotPurgeGeneration());
      // The ONLY production snapshot writer — emit streamrune.snapshots
      // .created here, after the store accepted the write, so the series an operator is told to
      // watch when enabling SnapshotPolicy.EveryNEvents actually moves. A refused save stored
      // nothing and is not counted.
      if (stored) {
        metrics.recordSnapshotCreated();
      } else {
        metrics.recordSnapshotRefused();
      }
    }
  }

  /**
   * Whether a decider of this bus answers to {@code commandClass}, by the rule the dispatch routes
   * with ({@link #findRegistration}): its exact class, or a registered type it is an instance of.
   * Package-private: the dead-letter runner reads it to answer an entry this bus does not route
   * before dispatching it.
   */
  boolean routes(Class<?> commandClass) {
    if (registry.containsKey(commandClass)) {
      return true;
    }
    for (Class<?> registered : registry.keySet()) {
      if (registered.isAssignableFrom(commandClass)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Resolves the registration for a command deterministically: a registration for the command's
   * exact concrete class always wins; otherwise the registry is scanned in registration order and
   * the first registered type the command is an instance of wins. The registry preserves builder
   * insertion order, so overlapping registrations (e.g. a sealed command interface plus one of its
   * subtypes) never route nondeterministically between JVM runs.
   */
  private DeciderRegistration<?, ? extends AggregateState, ? extends DomainEvent> findRegistration(
      Command command) {
    var exact = registry.get(command.getClass());
    if (exact != null) {
      return exact;
    }
    for (var entry : registry.entrySet()) {
      if (entry.getKey().isInstance(command)) {
        return entry.getValue();
      }
    }
    throw new NoDeciderException(command.getClass(), registry.keySet().stream().toList());
  }

  /**
   * Sleeps for the retry backoff. Returns {@code false} with the interrupt flag restored when
   * interrupted (typically process shutdown) instead of throwing: the caller must still record the
   * abandoned command in the dead letter queue before propagating, and an exception thrown from
   * here would bypass that publish entirely.
   */
  private static boolean sleepForRetryBackoff(Duration duration) {
    try {
      Thread.sleep(duration);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);

  /**
   * Closes the command bus: new commands are rejected, and the call blocks until all in-flight
   * commands — including async commands accepted by {@link #executeAsync} whose threads have not
   * started yet — have completed, bounded by a 30-second timeout. Idempotent per the {@link
   * AutoCloseable} convention: a repeated call does not throw; it waits for any remaining in-flight
   * commands and returns.
   *
   * @throws IllegalStateException if in-flight commands do not complete within the timeout
   */
  @Override
  public void close() {
    closed.set(true);
    // Wait for in-flight commands to complete with bounded timeout
    long deadline = System.nanoTime() + CLOSE_TIMEOUT.toNanos();
    while (inFlightCommands.get() > 0) {
      if (System.nanoTime() > deadline) {
        throw new IllegalStateException(
            "Timed out waiting for "
                + inFlightCommands.get()
                + " in-flight commands to complete during close()");
      }
      try {
        Thread.sleep(Duration.ofMillis(10));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted while waiting for in-flight commands", e);
      }
    }
  }

  /**
   * Returns true if the command bus has been closed.
   *
   * @return {@code true} if the command bus has been closed
   */
  public boolean isClosed() {
    return closed.get();
  }

  /**
   * Returns the interceptor chain this bus runs, in {@code before()} order: the interceptors handed
   * to {@link Builder#interceptors}, in the order they were added, with the command span's {@link
   * TracingCommandInterceptor} in its slot when {@link Builder#tracing} added it. Startup
   * validators read it to check the chain a bus actually runs, which for a bus built by hand need
   * not match the interceptor beans of the container.
   *
   * @return the chain, unmodifiable
   */
  public List<CommandInterceptor> interceptors() {
    return interceptors;
  }

  /**
   * Returns the command types registered with this bus through {@link Builder#register}, in
   * registration order.
   *
   * @return the registered command types, unmodifiable
   */
  public Set<Class<?>> registeredCommandTypes() {
    return registry.keySet();
  }

  /** The registry this bus names its events through. */
  EventTypeRegistry eventTypeRegistry() {
    return eventTypeRegistry;
  }

  /**
   * Returns the registry this bus names every command through: the one given to {@link
   * Builder#commandTypeRegistry}, or the one it derived from its decider registrations and the
   * {@link Builder#commandNames CommandNames} ({@link DerivedCommandTypes}).
   *
   * @return the registry in use; never {@code null}
   */
  public CommandTypeRegistry commandTypes() {
    return commandTypes;
  }

  /**
   * Returns the {@link CommandNames} the builder was given ({@link Builder#commandNames}), for a
   * start-up check that every such bean reached the bus.
   *
   * @return the command names given, or empty when none was
   */
  public java.util.Optional<CommandNames> commandNames() {
    return java.util.Optional.ofNullable(givenCommandNames);
  }

  /**
   * Returns the registry the builder was given ({@link Builder#commandTypeRegistry}), for a
   * start-up check that every such bean reached the bus.
   *
   * @return the registry given, or empty when the bus derives its own
   */
  public java.util.Optional<CommandTypeRegistry> commandTypeRegistry() {
    return java.util.Optional.ofNullable(givenCommandTypeRegistry);
  }

  /** Builder for {@link VirtualThreadCommandBus}. */
  public static final class Builder {

    private static final int DEFAULT_STRIPE_COUNT = 1024;

    /**
     * Default {@code executeAsync} in-flight budget. Chosen as a large number that a well-behaved
     * caller submitting bursts should never brush against in normal operation, while still being a
     * REAL bound, where an unbounded queue would grow without limit. Not a measured capacity number
     * for any deployment (see {@code Builder#maxInFlightAsyncCommands} and the production guide's
     * capacity section) — size it to your own measured profile if 10,000 is not appropriate.
     */
    static final int DEFAULT_MAX_IN_FLIGHT_ASYNC_COMMANDS = 10_000;

    private EventStore eventStore;
    private EventTypeRegistry eventTypeRegistry;
    private CommandNames commandNames;
    private CommandTypeRegistry commandTypeRegistry;
    // Set by build(): the registry the bus names its commands through.
    private CommandTypeRegistry resolvedCommandTypes;
    private AggregateLocker locker;
    private RetryPolicy retryPolicy = RetryPolicy.DEFAULT;
    private SnapshotPolicy snapshotPolicy = SnapshotPolicy.never();
    private Duration lockTimeout = DEFAULT_LOCK_TIMEOUT;
    private int stripeCount = DEFAULT_STRIPE_COUNT;
    private int maxInFlightAsyncCommands = DEFAULT_MAX_IN_FLIGHT_ASYNC_COMMANDS;
    private ObjectMapper objectMapper;
    private DeadLetterQueue deadLetterQueue;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private final List<CommandInterceptor> interceptors = new ArrayList<>();
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private UnaryOperator<Runnable> asyncTaskWrapper;
    private Supplier<StreamRuneContext.RequestContext> unboundRequestContext;
    private Boolean allowGraalJit;
    private Clock clock;
    private CommandInbox commandInbox;
    private Predicate<Throwable> dlqEligible;
    private DeadLetterRetryPolicy deadLetterRetryPolicy;
    private Duration inboxRetentionMaxAge;
    private final Map<
            Class<?>, DeciderRegistration<?, ? extends AggregateState, ? extends DomainEvent>>
        registry = new LinkedHashMap<>();
    // The registration rule's view of what has been registered, in registration order.
    private final List<DeciderRegistrations.Registration> acceptedRegistrations = new ArrayList<>();

    Builder() {}

    /**
     * Sets the event store for persistence.
     *
     * @param eventStore the event store to persist to
     * @return this builder
     */
    public Builder eventStore(EventStore eventStore) {
      this.eventStore = eventStore;
      return this;
    }

    /**
     * Returns the configured event store, or null if not set.
     *
     * @apiNote This method is for internal use by {@link StreamRune.Builder}. It is not intended
     *     for public use.
     */
    EventStore eventStore() {
      return eventStore;
    }

    /**
     * Sets the registry the bus names every event through: an event is appended under {@link
     * EventTypeRegistry#eventTypeOf} of its class. Required. Give the bus the registry the event
     * store reads with, so that every name the bus writes is one the store resolves back to the
     * event's class:
     *
     * <pre>{@code
     * EventTypeRegistry types =
     *     SimpleEventTypeRegistry.builder().registerSealed(OrderEvent.class).build();
     * VirtualThreadCommandBus.builder()
     *     .eventStore(new PostgresEventStoreFactory(dataSource, types).create())
     *     .eventTypeRegistry(types)
     *     ...
     * }</pre>
     *
     * <p>A command whose decider returns an event of a class the registry has no name for fails
     * with {@link org.streamrune.core.UnregisteredEventClassException} before the store is called.
     * A registry that only resolves names, leaving {@link EventTypeRegistry#eventTypeOf} to its
     * default, is refused by {@link #build()} when a decider is registered.
     *
     * @param eventTypeRegistry the registry that names the events this bus appends
     * @return this builder
     */
    public Builder eventTypeRegistry(EventTypeRegistry eventTypeRegistry) {
      this.eventTypeRegistry = eventTypeRegistry;
      return this;
    }

    /**
     * Whether a decider is registered on this builder.
     *
     * @apiNote This method is for internal use by {@link StreamRune.Builder}. It is not intended
     *     for public use.
     */
    boolean hasDeciders() {
      return !registry.isEmpty();
    }

    /**
     * Sets the command names the application chooses itself, applied to the registry the bus
     * derives from its decider registrations ({@link DerivedCommandTypes}): pins, naming functions
     * of sealed roots, and aliases. Optional; without it every command is named by the default
     * rule, its simple name. Cannot be combined with {@link #commandTypeRegistry}.
     *
     * @param commandNames the command names; {@code null} clears them
     * @return this builder
     */
    public Builder commandNames(CommandNames commandNames) {
      this.commandNames = commandNames;
      return this;
    }

    /**
     * Sets the registry the bus names every command through, in place of the one it derives from
     * its decider registrations. Optional. {@link #build()} refuses a registry that does not name
     * every command the bus routes and can list — every leaf of a sealed registered root and every
     * concrete registered root — and refuses it beside {@link #commandNames}, which applies to the
     * derived registry only.
     *
     * @param commandTypeRegistry the registry; {@code null} clears it
     * @return this builder
     */
    public Builder commandTypeRegistry(CommandTypeRegistry commandTypeRegistry) {
      this.commandTypeRegistry = commandTypeRegistry;
      return this;
    }

    /**
     * Resolves the registry the bus names its commands through, and logs the names in use once at
     * {@code INFO}. {@link StreamRune.Builder} runs it before it creates the event store, so a
     * refused configuration acquires nothing; {@link #build()} runs it again.
     *
     * @throws IllegalStateException if both {@link #commandNames} and {@link #commandTypeRegistry}
     *     are set, if the given registry does not name a command the bus routes, if the derivation
     *     refuses the names, if a named command requires authorization and no {@link
     *     AnnotationAuthorizationInterceptor} is among the interceptors, or if a named command
     *     inherits two different {@code @RequireRole} or {@code @RequirePermission} from the same
     *     distance and an {@link AnnotationAuthorizationInterceptor} enforces them
     */
    CommandTypeRegistry resolveCommandTypes() {
      CommandTypeRegistry commandTypes = resolveCommandNames();
      if (AuthorizationConfigurationValidator.isEnforced(interceptors)) {
        AuthorizationConfigurationValidator.requireUnambiguous(routedTypes(commandTypes));
      } else {
        AuthorizationConfigurationValidator.requireEnforcement(
            routedTypes(commandTypes), interceptors);
      }
      return commandTypes;
    }

    /** The classes {@code commandTypes} names that a registered root of this bus routes. */
    private List<Class<?>> routedTypes(CommandTypeRegistry commandTypes) {
      List<Class<?>> routed = new ArrayList<>();
      for (Class<?> type : commandTypes.registeredTypes()) {
        if (registry.keySet().stream().anyMatch(root -> root.isAssignableFrom(type))) {
          routed.add(type);
        }
      }
      return routed;
    }

    private CommandTypeRegistry resolveCommandNames() {
      List<Class<?>> roots = List.copyOf(registry.keySet());
      if (commandTypeRegistry != null) {
        if (commandNames != null) {
          throw new IllegalStateException(
              "The command bus is given both commandNames(...) and commandTypeRegistry(...):"
                  + " CommandNames apply to the registry the bus derives from its decider"
                  + " registrations, and an explicit registry names every command itself. Give"
                  + " the names to the explicit registry (registerCommand, registerCommandAlias),"
                  + " or drop the registry and keep the CommandNames");
        }
        List<Class<?>> unnamed = DerivedCommandNaming.unnamedBy(commandTypeRegistry, roots);
        if (!unnamed.isEmpty()) {
          throw new IllegalStateException(
              DerivedCommandNaming.coverageMessage(commandTypeRegistry, unnamed));
        }
        DerivedCommandNaming.requireValidNames(commandTypeRegistry, roots);
        return commandTypeRegistry;
      }
      return DerivedCommandTypes.from(
          registry.values(), commandNames != null ? commandNames : CommandNames.builder().build());
    }

    /**
     * Sets the aggregate locker for concurrency control.
     *
     * @param locker the aggregate locker
     * @return this builder
     */
    public Builder locker(AggregateLocker locker) {
      this.locker = locker;
      return this;
    }

    /**
     * Sets the retry policy for optimistic lock conflicts.
     *
     * @param retryPolicy the retry policy for an optimistic lock conflict
     * @return this builder
     */
    public Builder retryPolicy(RetryPolicy retryPolicy) {
      this.retryPolicy = retryPolicy;
      return this;
    }

    /**
     * Sets the snapshot policy.
     *
     * @param snapshotPolicy the snapshot policy
     * @return this builder
     */
    public Builder snapshotPolicy(SnapshotPolicy snapshotPolicy) {
      this.snapshotPolicy = snapshotPolicy;
      return this;
    }

    /**
     * Sets the lock timeout for aggregate locking. Defaults to 5 seconds. See {@link
     * AggregateLocker#acquireLock} for the timeout contract every locker honours.
     *
     * @throws NullPointerException if {@code lockTimeout} is null — refused here rather than on the
     *     first command's lock acquisition
     * @param lockTimeout the time to wait for an aggregate lock
     * @return this builder
     */
    public Builder lockTimeout(Duration lockTimeout) {
      this.lockTimeout = Objects.requireNonNull(lockTimeout, "lockTimeout is required");
      return this;
    }

    /**
     * Sets the stripe count for the default striped locker. Defaults to 1024.
     *
     * @param stripeCount the number of stripes of the default striped locker
     * @return this builder
     */
    public Builder stripeCount(int stripeCount) {
      this.stripeCount = stripeCount;
      return this;
    }

    /**
     * Sets the admission-control budget for {@link #executeAsync}'s in-flight commands. Defaults to
     * {@value #DEFAULT_MAX_IN_FLIGHT_ASYNC_COMMANDS}. Once this many async commands are admitted
     * and not yet complete, a further {@code executeAsync} call returns a future failed with {@link
     * CommandBusOverloadedException} immediately — it does not block waiting for a slot, and
     * nothing is attempted for the rejected command. A command frees its slot before its future
     * completes, so a caller that awaits each result before submitting the next command needs a
     * budget of only one. The synchronous {@link #execute} path is NOT gated by this budget; it is
     * bounded by the caller's own threads instead.
     *
     * <p>This is a memory/queueing safety valve, not a measured throughput or latency SLO — the
     * default is deliberately generic (see the constant's javadoc). Size it to your own measured
     * capacity profile; see the production guide's capacity section.
     *
     * @param maxInFlightAsyncCommands must be {@literal >} 0
     * @throws IllegalArgumentException if not positive
     * @return this builder
     */
    public Builder maxInFlightAsyncCommands(int maxInFlightAsyncCommands) {
      if (maxInFlightAsyncCommands <= 0) {
        throw new IllegalArgumentException("maxInFlightAsyncCommands must be positive");
      }
      this.maxInFlightAsyncCommands = maxInFlightAsyncCommands;
      return this;
    }

    /**
     * Sets the Jackson ObjectMapper that serializes a command when the bus dead-letters it.
     * Required if deadLetterQueue is configured.
     *
     * <p>This is the one place the framework serializes a command, and {@link
     * DeadLetterRetryRunner} rebuilds the command from that JSON on replay, so a command type that
     * can be dead-lettered must round-trip through the mapper (a {@code record} does by default;
     * see {@link Command}). Nothing checks that when a command is registered. {@link
     * DeadLetterRetryRunner#createObjectMapper} builds a mapper that suits both sides.
     *
     * @param objectMapper the object mapper that serializes a dead-lettered command
     * @return this builder
     */
    public Builder objectMapper(ObjectMapper objectMapper) {
      this.objectMapper = objectMapper;
      return this;
    }

    /**
     * Sets the dead letter queue for failed commands. When a command exhausts all retry attempts,
     * it is published to the DLQ before the exception propagates.
     *
     * <p>Once the entry is stored, {@code execute} throws {@link CommandDeadLetteredException}
     * instead of the failure, which becomes its cause: the command's outcome is pending, because a
     * replay of the entry can still apply it, and the exception names the entry. A caller that sent
     * the command under an idempotency key sends it again only under the same key, or waits. The
     * failure itself propagates when no entry is stored (a failed publish, an ineligible failure,
     * one of the commands below), and reaches the interceptors' {@code onError} and an {@code
     * executeAsync} future in every case.
     *
     * <p>A keyed command that fails while the queue holds an entry of it under its key — same
     * command type, same stream ({@link DeadLetterQueue#findByIdempotencyKey}) — stores no second
     * entry: {@code execute} throws the exception for the entry that is stored, with that entry's
     * outcome ({@link CommandDeadLetteredException#pendingOutcome()}), which the bus reads from
     * {@link #deadLetterRetryPolicy} and {@link #inboxRetentionMaxAge}. A queue without the lookup
     * stores an entry for every failed send.
     *
     * <p>Three kinds of command are never published, because something else owns their retry and an
     * entry would add a second, uncoordinated one: a replay of an existing entry ({@link
     * #DLQ_REPLAY}), a command a saga dispatched ({@link StreamRuneContext#SAGA_OWNED}), and a
     * command dispatched while a {@link StreamRuneContext#CAUSE} is bound — a saga's own dispatch,
     * a command dispatched while a saga's command runs (from an interceptor, an inline projection),
     * or a listener's continuation of a stored event ({@link
     * StreamRuneContext#continuing(EventEnvelope)}), whether or not a saga caused that event. An
     * entry has no place for the causing event or for a saga origin, so its replay would store the
     * command's events without either; the listener lets a failure that a later attempt can cure
     * propagate, and its subscription delivers the causing event again. A command dispatched while
     * a saga's command runs fails to its caller: a caller that swallows the failure (an inline
     * projection's {@code after()}) loses it. A listener that wants a failed command parked in the
     * queue dispatches it outside {@code continuing}.
     *
     * @param deadLetterQueue the queue that receives the failed commands
     * @return this builder
     */
    public Builder deadLetterQueue(DeadLetterQueue deadLetterQueue) {
      this.deadLetterQueue = deadLetterQueue;
      return this;
    }

    /**
     * Overrides which failures are eligible for the dead letter queue. Defaults to {@link
     * #DEFAULT_DLQ_ELIGIBLE}, which excludes {@link DomainException} and {@link
     * IllegalArgumentException} — business rejections that the domain has already, correctly and
     * finally decided, and which must never be blindly re-appended by a later DLQ replay. A failure
     * for which this predicate returns {@code false} is neither published to the DLQ nor counted as
     * dead-lettered; it still propagates to the caller exactly as an eligible failure does. One
     * failure is never dead-lettered whatever the predicate says: an inbox lookup that failed after
     * the decider rejected a keyed command, because a replay could only repeat the recorded outcome
     * or re-run the rejected decision.
     *
     * @param dlqEligible the predicate that decides which failures are dead-lettered
     * @return this builder
     */
    public Builder dlqEligible(Predicate<Throwable> dlqEligible) {
      this.dlqEligible = dlqEligible;
      return this;
    }

    /**
     * Sets the policy of the {@link DeadLetterRetryRunner} that replays this bus's dead-letter
     * entries — the one its builder's {@code policy} takes. Defaults to {@link
     * DeadLetterRetryPolicy#DEFAULT}, the runner's default.
     *
     * <p>The bus reads it for one answer. A keyed command that fails while the queue holds an entry
     * of it under its key stores no second entry, and its caller is told that entry's outcome:
     * {@link CommandDeadLetteredException.PendingOutcome#QUEUED_FOR_REPLAY} while the entry's
     * replays have made fewer than {@code maxRetries} attempts, {@link
     * CommandDeadLetteredException.PendingOutcome#AWAITING_OPERATOR} once they have exhausted them.
     * A policy that differs from the runner's tells a caller to wait for a replay the runner does
     * not make, or to stop for an entry it still replays; a runner built over a bus with a command
     * inbox logs one WARN when its {@code maxRetries} differs from this one's.
     *
     * @param deadLetterRetryPolicy the runner's policy; {@code null} restores the default
     * @return this builder
     */
    public Builder deadLetterRetryPolicy(DeadLetterRetryPolicy deadLetterRetryPolicy) {
      this.deadLetterRetryPolicy = deadLetterRetryPolicy;
      return this;
    }

    /**
     * Sets the command-inbox retention window of the {@link DeadLetterRetryRunner} that replays
     * this bus's dead-letter entries — the one its builder's {@code inboxRetentionMaxAge} takes.
     * Not set, or zero or negative (an inbox that is never pruned), no entry is too old.
     *
     * <p>The bus reads it for the same answer as {@link #deadLetterRetryPolicy}: an entry whose
     * command was first received longer ago than the window is one the runner refuses to replay on
     * its schedule, so a keyed command that fails again under its key is answered {@link
     * CommandDeadLetteredException.PendingOutcome#AWAITING_OPERATOR}. The age is measured on {@link
     * #clock}. A runner that is given no window takes this one, zero and negative included. A
     * runner over a bus with a command inbox logs one WARN when its window differs from this one.
     *
     * @param inboxRetentionMaxAge the window; {@code null} removes it
     * @return this builder
     */
    public Builder inboxRetentionMaxAge(Duration inboxRetentionMaxAge) {
      this.inboxRetentionMaxAge = inboxRetentionMaxAge;
      return this;
    }

    /**
     * Sets the metrics collector. Optional; the default {@link StreamRuneMetrics#NOOP} records
     * nothing.
     *
     * @param metrics the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * Adds command interceptors for cross-cutting concerns (audit logging, rate limiting, etc.).
     * Interceptors are called in registration order for {@code before()}, and in reverse order for
     * {@code after()} and {@code onError()}. See {@link CommandInterceptor} for the full lifecycle
     * contract (short-circuiting, error notification, callback isolation).
     *
     * <p>Repeated calls accumulate: interceptors from every call (either overload) run in the order
     * they were added — a later call never silently replaces earlier ones.
     *
     * @param interceptors the interceptors to add
     * @return this builder
     */
    public Builder interceptors(List<CommandInterceptor> interceptors) {
      this.interceptors.addAll(interceptors);
      return this;
    }

    /**
     * Adds command interceptors. Convenience varargs overload; repeated calls accumulate — see
     * {@link #interceptors(List)}.
     *
     * @param interceptors the interceptors to add
     * @return this builder
     */
    public Builder interceptors(CommandInterceptor... interceptors) {
      this.interceptors.addAll(List.of(interceptors));
      return this;
    }

    /**
     * The tracing the bus starts the span {@code command/{CommandType}} through (default {@link
     * StreamRuneTracing#NOOP}, which traces nothing). When its {@link TracingArea#COMMAND} area is
     * on, {@link #build()} adds a {@link TracingCommandInterceptor} over it to the chain, in the
     * slot {@link CommandInterceptorOrdering#ORDER_TRACING} reserves: before the first interceptor
     * whose {@linkplain CommandInterceptorOrdering#orderOf order} comes after it, so ahead of every
     * framework interceptor. A chain that already holds an {@code TracingCommandInterceptor} the
     * application added keeps that one alone. The default {@link LocalStripedLocker} the bus builds
     * when no {@link #locker} is set traces its acquisitions through it too ({@link
     * LocalStripedLocker#traced}); a locker the application sets takes the tracing on its own.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = GuardedTracing.of(Objects.requireNonNull(tracing, "tracing is required"));
      return this;
    }

    /**
     * Sets a wrapper applied to the task that {@link #executeAsync} runs on its new virtual thread.
     * The wrapper is invoked on the submitting thread for each async command, so it can capture
     * thread-bound caller context that does not cross {@code Thread.start()}, a logging MDC for
     * example:
     *
     * <pre>{@code
     * VirtualThreadCommandBus.builder()
     *     .eventStore(eventStore)
     *     .eventTypeRegistry(eventTypes)
     *     .asyncTaskWrapper(task -> {
     *       Map<String, String> mdc = MDC.getCopyOfContextMap();
     *       return () -> { MDC.setContextMap(mdc); try { task.run(); } finally { MDC.clear(); } };
     *     })
     *     ...
     * }</pre>
     *
     * <p>The trace context needs no wrapper: the bus carries it through its {@link #tracing
     * tracing}'s {@link StreamRuneTracing#propagating(Runnable)}, around the wrapper, so the span
     * of an async command is a child of the caller's span, and so is a span the wrapper opens. A
     * wrapper that wants the command in a trace of its own makes another context current around the
     * task, a root one for example.
     *
     * <p>Not applied to synchronous {@link #execute}, which runs on the caller's thread where the
     * context is already present. The returned runnable must run the task on the thread it is run
     * on; if it throws before running the task, the command's future fails with that throwable.
     *
     * @param asyncTaskWrapper the wrapper applied to each async task
     * @return this builder
     */
    public Builder asyncTaskWrapper(UnaryOperator<Runnable> asyncTaskWrapper) {
      this.asyncTaskWrapper = asyncTaskWrapper;
      return this;
    }

    /**
     * Sets where the bus takes the caller's request context from for a command dispatched on a
     * thread where {@link StreamRuneContext#CURRENT} is not bound. Not set (the default), such a
     * command runs with no request context: no user, a correlation id the bus generates.
     *
     * <p>For a web framework that can run a request handler on a thread outside the binding its
     * request filter made, such as a Micronaut route that resumes on a Netty event loop once its
     * body has arrived, or a {@code Callable} a Spring MVC controller returns. The three
     * integrations set it to the context their request filter stored for the request the calling
     * thread serves.
     *
     * <p>The bus asks the source once per dispatch, on the dispatching thread, before anything in
     * the dispatch reads the context: on entry to {@link VirtualThreadCommandBus#execute(Command)}
     * and {@link VirtualThreadCommandBus#execute(Command, IdempotencyKey)}, and at submission in
     * {@link VirtualThreadCommandBus#executeAsync}. It binds the answer as {@code CURRENT} for the
     * whole dispatch, exactly as if the caller had bound it, so the correlation id, the
     * interceptors (authorization, audit) and the events' metadata all see the same context. The
     * source is never asked while {@code CURRENT} is bound, whatever it is bound to ({@code null}
     * included), so a binding a caller, a saga or a replay made is never replaced. A {@code null}
     * answer leaves the dispatch without a context, as without a source. An exception it throws
     * fails the dispatch before any interceptor runs.
     *
     * <p>The source must answer only with the context of the request the calling thread serves, and
     * {@code null} on any other thread: whatever it answers is the identity the command is
     * authorized and audited as.
     *
     * @param unboundRequestContext the source; {@code null} removes it
     * @return this builder
     */
    public Builder unboundRequestContext(
        Supplier<StreamRuneContext.RequestContext> unboundRequestContext) {
      this.unboundRequestContext = unboundRequestContext;
      return this;
    }

    /**
     * Whether {@link #build()} builds the bus on a JVM that {@code GraalJitGuard} refuses: one that
     * runs the Graal JIT, which is not reliable with StreamRune, or a GraalVM runtime whose options
     * the guard cannot read. {@code true} builds it with one {@code ERROR} line per JVM, at the
     * application's own risk. Not set, the system property {@value GraalJitGuard#ALLOW_PROPERTY}
     * decides ({@code false} unless it is {@code true}); the integrations set it from the
     * configuration key of the same name.
     *
     * @param allow {@code true} to build the bus on such a JVM
     * @return this builder
     */
    public Builder allowGraalJit(boolean allow) {
      this.allowGraalJit = allow;
      return this;
    }

    /**
     * Sets the {@link Clock} that stamps each produced event's {@link EventMetadata#timestamp()} at
     * append time. Defaults to {@link Clock#systemUTC()}. Inject a fixed or stepping clock in tests
     * to assert append-time stamping. The clock is read once per produced event, so events of one
     * command and successive commands under one bound request context receive distinct timestamps
     * rather than sharing the request-creation instant.
     *
     * @param clock the clock that stamps each event
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = clock;
      return this;
    }

    /**
     * Sets the {@link CommandInbox} used for idempotent command execution. Required when {@link
     * VirtualThreadCommandBus#execute(Command, IdempotencyKey)} is called; nullable — only
     * validated at call time, not at build time.
     *
     * @param commandInbox the command inbox
     * @return this builder
     */
    public Builder commandInbox(CommandInbox commandInbox) {
      this.commandInbox = commandInbox;
      return this;
    }

    /**
     * Registers a decider for a command type under an aggregate type, with the id extractor that
     * picks the aggregate. The stream a command writes to is {@code <aggregateType>:<id>}.
     *
     * <p>Dispatch is deterministic when registered types overlap (e.g. a sealed command interface
     * plus one of its subtypes): a command whose exact concrete class was registered uses that
     * registration; otherwise the first registered type (in registration order) that the command is
     * an instance of wins. Several unrelated command types may share an aggregate type — that
     * states that they are one aggregate.
     *
     * @throws IllegalArgumentException at this call, before anything is stored, if {@code
     *     aggregateType} is outside {@link AggregateType#SYNTAX}, {@code commandType} is already
     *     registered, it overlaps a registered command type under a different aggregate type,
     *     {@code decider} is already registered under a different aggregate type, or any argument
     *     is null
     * @param <C> the command type
     * @param <S> the aggregate state type
     * @param <E> the domain event type
     * @param aggregateType the aggregate type the command type is registered under
     * @param commandType the command type
     * @param idExtractor the function that reads the aggregate id from a command
     * @param decider the decider of the command type
     * @return this builder
     */
    public <C extends Command, S extends AggregateState, E extends DomainEvent> Builder register(
        AggregateType aggregateType,
        Class<C> commandType,
        Function<C, AggregateId> idExtractor,
        Decider<C, S, E> decider) {
      var registration =
          new DeciderRegistration<C, S, E>(aggregateType, commandType, idExtractor, decider);
      var rule = new DeciderRegistrations.Registration(aggregateType, commandType, decider);
      DeciderRegistrations.requireCompatible(acceptedRegistrations, rule);
      acceptedRegistrations.add(rule);
      registry.put(commandType, registration);
      return this;
    }

    /**
     * Refuses a registered command type that requires authorization while no {@link
     * AnnotationAuthorizationInterceptor} is among the interceptors — the check {@link #build()}
     * runs. {@link StreamRune.Builder} runs it before it creates the event store, so a refused
     * configuration acquires nothing.
     *
     * @throws IllegalStateException if a registered command would run unguarded
     */
    void requireAuthorizationEnforcement() {
      AuthorizationConfigurationValidator.requireEnforcement(registry.keySet(), interceptors);
    }

    /**
     * The chain the bus runs: the interceptors as added, plus the command span's interceptor in its
     * slot when {@link #tracing} traces commands and the application added none of its own.
     */
    List<CommandInterceptor> tracedInterceptors() {
      if (!tracing.enabled(TracingArea.COMMAND)) {
        return interceptors;
      }
      for (CommandInterceptor interceptor : interceptors) {
        if (interceptor instanceof TracingCommandInterceptor) {
          return interceptors;
        }
      }
      List<CommandInterceptor> chain = new ArrayList<>(interceptors.size() + 1);
      chain.addAll(interceptors);
      int slot = chain.size();
      for (int i = 0; i < chain.size(); i++) {
        if (CommandInterceptorOrdering.orderOf(chain.get(i))
            > CommandInterceptorOrdering.ORDER_TRACING) {
          slot = i;
          break;
        }
      }
      chain.add(slot, new TracingCommandInterceptor(tracing));
      return chain;
    }

    /**
     * Refuses a registry that answers {@link EventTypeRegistry#eventTypeOf} with {@link
     * UnsupportedOperationException}, as the method's default does. The bus names every event a
     * decider returns through that method, so with such a registry every command would fail after
     * its decider ran, as a failure the circuit breaker counts and the dead-letter queue records.
     * The registry is asked once to name {@link #NAMING_PROBE}, a class of the bus's own that is no
     * event of the application and has no simple name, and the answer is discarded; any answer but
     * {@code UnsupportedOperationException} — a name, {@link
     * org.streamrune.core.UnregisteredEventClassException} or another exception — passes. The
     * facade runs it before it creates an event store.
     *
     * @throws IllegalStateException if the registry answers with {@code
     *     UnsupportedOperationException}
     */
    static void requireRegistryNamesEvents(EventTypeRegistry eventTypeRegistry) {
      try {
        eventTypeRegistry.eventTypeOf(NAMING_PROBE);
      } catch (UnsupportedOperationException e) {
        throw new IllegalStateException(
            "The event type registry "
                + eventTypeRegistry.getClass().getName()
                + " cannot name the events a decider returns: asked to name a class,"
                + " EventTypeRegistry#eventTypeOf(Class) threw UnsupportedOperationException. The"
                + " command bus names every event it appends through that method. Implement"
                + " eventTypeOf(Class) to return the canonical name of each event class the"
                + " registry resolves and to answer any other class with"
                + " UnregisteredEventClassException, and stateTypeOf(Class) for the snapshot"
                + " states, or build the registry with SimpleEventTypeRegistry.builder()",
            e);
      } catch (RuntimeException _) {
        // Any other answer means the method is implemented.
      }
    }

    /**
     * The class {@link #requireRegistryNamesEvents} asks a registry to name: anonymous, so a rule
     * that names classes by their simple name refuses it instead of naming it.
     */
    private static final Class<?> NAMING_PROBE = new DomainEvent() {}.getClass();

    /**
     * Builds the command bus. Requires {@link #eventStore} and {@link #eventTypeRegistry}; a {@link
     * #locker} left unset defaults to an in-process {@link LocalStripedLocker} with {@link
     * #stripeCount} stripes, traced through the {@link #tracing}.
     *
     * <p>A registered command type that declares {@code @RequireRole}/{@code @RequirePermission} —
     * on itself, a supertype, or a permitted subtype of a sealed registered type — must be enforced
     * by this bus: the build is refused unless an {@link AnnotationAuthorizationInterceptor} is
     * among the {@link #interceptors}. The rule is checked against what this builder was given, so
     * a bus built by hand is held to it exactly like one a framework integration assembles; see
     * {@code AuthorizationConfigurationValidator}. The interceptor counts only as a member of the
     * chain itself: wrapped in {@link CommandInterceptor#compose} or a decorator it is not seen. An
     * implementation of a registered type that is not sealed is checked when the {@link
     * CommandTypeRegistry} lists it. One that an application's own registry names without listing
     * it is refused by its dispatch, with the same {@link IllegalStateException}: no interceptor
     * and no decider runs, and nothing is stored. With the interceptor in the chain, the build
     * refuses a command that inherits two different annotations of one kind from the same distance,
     * because nothing says which of them applies.
     *
     * <p>It first runs {@code GraalJitGuard} on the running JVM, and {@code JdkUpdateCheck}, which
     * logs a {@code WARN} line on a JDK 25 before {@code 25.0.3}.
     *
     * @throws IllegalStateException if the JVM is one {@code GraalJitGuard} refuses and {@link
     *     #allowGraalJit(boolean)} does not allow it, if no event store or no event type registry
     *     was set, if a decider is registered and the registry answers {@link
     *     EventTypeRegistry#eventTypeOf} with {@link UnsupportedOperationException}, or if a
     *     registered command type requires authorization and no {@link
     *     AnnotationAuthorizationInterceptor} is among the interceptors — the annotations would be
     *     ignored and the command would run unguarded — or if one is and a command inherits two
     *     different annotations of one kind from the same distance
     * @throws IllegalArgumentException if a dead letter queue is configured without an objectMapper
     *     — without one, {@code publishToDeadLetterQueue} cannot serialize the command, and failing
     *     fast here is clearer than a later NullPointerException that would shadow the original
     *     command failure
     * @return the command bus
     */
    public VirtualThreadCommandBus build() {
      boolean graalJitAllowed =
          allowGraalJit != null ? allowGraalJit : Boolean.getBoolean(GraalJitGuard.ALLOW_PROPERTY);
      GraalJitGuard.check(graalJitAllowed);
      JdkUpdateCheck.warnIfAffected();
      if (eventStore == null) {
        throw new IllegalStateException("eventStore is required");
      }
      if (eventTypeRegistry == null) {
        throw new IllegalStateException(
            "eventTypeRegistry is required: the bus names every event it appends through it."
                + " Pass the registry the event store reads with, for example"
                + " SimpleEventTypeRegistry.builder().registerSealed(OrderEvent.class).build()");
      }
      if (!registry.isEmpty()) {
        requireRegistryNamesEvents(eventTypeRegistry);
      }
      // The tracing meets the metrics here: its guard counts in them, and it is this guard the
      // default locker and the command span's interceptor are handed. A TracingCommandInterceptor
      // the application added itself counts where the tracing it was built with counts.
      tracing = GuardedTracing.of(tracing, metrics);
      if (locker == null) {
        locker = new LocalStripedLocker(stripeCount).traced(tracing);
      }
      if (deadLetterQueue != null && objectMapper == null) {
        throw new IllegalArgumentException(
            "objectMapper is required when a dead-letter queue is configured");
      }
      requireAuthorizationEnforcement();
      resolvedCommandTypes = resolveCommandTypes();
      logCommandNames(resolvedCommandTypes, List.copyOf(registry.keySet()));
      for (var reg : registry.values()) {
        LOG.info(
            "Registered aggregate type '{}' for command root {} ({} registrations)",
            LogSanitizer.sanitizeForLog(reg.aggregateType().value()),
            reg.commandType().getSimpleName(),
            registry.size());
      }
      return new VirtualThreadCommandBus(this, tracedInterceptors(), graalJitAllowed);
    }

    /**
     * Logs once at {@code INFO} the command names the bus uses and where each came from, with the
     * types whose unnamed implementations or subclasses are refused at dispatch; and at {@code
     * WARN} every registered root that routes nothing: an interface or abstract root to which no
     * class the registry names is assignable, so every command through it is refused.
     */
    private static void logCommandNames(CommandTypeRegistry commandTypes, List<Class<?>> roots) {
      List<Class<?>> unenumerable = DerivedCommandNaming.unenumerable(roots);
      if (commandTypes instanceof DerivedCommandTypes derived) {
        LOG.info("{}", derived.describe());
      } else {
        StringBuilder line = new StringBuilder("Command names in use (explicit registry): ");
        boolean first = true;
        for (Class<?> type : commandTypes.registeredTypes()) {
          if (!first) {
            line.append(", ");
          }
          first = false;
          line.append(type.getName())
              .append(" -> ")
              .append(LogSanitizer.sanitizeForLog(commandTypes.commandTypeOf(type)));
        }
        if (first) {
          line.append("none");
        }
        if (!unenumerable.isEmpty()) {
          line.append(". Refused at dispatch unless the registry names them: ")
              .append(DerivedCommandTypes.describeUnenumerable(unenumerable));
        }
        LOG.info("{}", line);
      }
      for (Class<?> root : roots) {
        if (root.isSealed() || !(root.isInterface() || Modifier.isAbstract(root.getModifiers()))) {
          continue;
        }
        boolean routesANamedClass =
            commandTypes.registeredTypes().stream().anyMatch(root::isAssignableFrom);
        if (!routesANamedClass) {
          LOG.warn(
              "The decider registration of {} routes no command: it is an interface or an abstract"
                  + " class whose implementations the bus cannot list, and no class assignable to"
                  + " it has a command name, so every command through it is refused at dispatch."
                  + " Name its implementations with CommandNames.name (or registerCommand on an"
                  + " explicit registry), or register a sealed root",
              root.getName());
        }
      }
    }
  }
}
