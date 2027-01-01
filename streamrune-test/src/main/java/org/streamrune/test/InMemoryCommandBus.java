package org.streamrune.test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import org.streamrune.core.AggregateHistory;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.Decider;
import org.streamrune.core.DeciderRegistrations;
import org.streamrune.core.DerivedCommandNaming;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.NoDeciderException;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.EventAppendSupport;

/**
 * In-memory {@link CommandBus} implementation for unit testing.
 *
 * <p>This implementation is intentionally minimal: no locking, no retries, no interceptors, no
 * metrics. With no interceptors there is no command span, so its events carry {@link
 * org.streamrune.core.tracing.SpanLink#NONE} as their {@code spanContext}. It dispatches commands
 * via the Decider pattern, reconstructing aggregate state from the {@link EventStore} before each
 * command, running the decider's {@link Decider#guard authorization hook} exactly as {@code
 * VirtualThreadCommandBus} does (a guard skipped here made authz tests false-green), and appending
 * resulting events back to the store.
 *
 * <p>Event metadata follows the same topology as {@code VirtualThreadCommandBus}: all events of one
 * command share a single correlation id (the bound saga origin's reserved one when an origin is
 * bound, otherwise taken from {@link StreamRuneContext} when bound, generated otherwise), the saga
 * origin and the causation id come from the bound {@link StreamRuneContext#CAUSE} and from nowhere
 * else (with none bound an event carries neither), and envelope versions match what the store
 * persists. A command whose bound correlation id has the reserved {@code streamrune:} prefix and is
 * not the bound saga origin's is refused with a {@link
 * org.streamrune.core.ReservedCorrelationIdException} before its decider is looked up, as the
 * production bus refuses it ({@link StreamRuneContext#requireNoForeignReservedCorrelationId()}).
 *
 * <p>Every event is named through the bus's {@link Builder#eventTypeRegistry EventTypeRegistry}: it
 * is appended under {@link EventTypeRegistry#eventTypeOf} of its class. Without one the bus names
 * an event by its simple name ({@link TestEventTypes#simpleNames()}). An event whose class the
 * registry has no name for fails the command with {@link
 * org.streamrune.core.UnregisteredEventClassException} before the event store is called.
 *
 * <p>Every command is named as {@code VirtualThreadCommandBus} names it, through the registry it
 * derives from its registrations and the {@link Builder#commandNames CommandNames} it is given
 * ({@link #commandTypes()}): a command whose class has no name is refused with {@link
 * org.streamrune.core.UnregisteredCommandClassException} before its state is loaded. The one place
 * this bus records that name is the command inbox, for a keyed command.
 *
 * <p><b>Keyed commands.</b> {@link #execute(Command, IdempotencyKey)} needs a command inbox, as on
 * {@code VirtualThreadCommandBus}: give the bus the inbox its event store writes, {@link
 * Builder#commandInbox commandInbox(inbox)} here and {@link InMemoryEventStore#withCommandInbox
 * withCommandInbox(inbox)} on the store. A key that is recorded for the same command and stream is
 * answered with the recorded outcome ({@link CommandResult#idempotentReplay()}) without running the
 * decider; one recorded for another command or stream is refused with an {@link
 * IdempotencyKeyConflictException}. A command that produces no event records its key too, and one
 * that fails records nothing. Without an inbox the call throws {@link
 * UnsupportedOperationException} and {@link #supportsIdempotentExecution()} is {@code false}.
 *
 * <p>This bus has no dead letter queue, so a failed command propagates to its caller and nothing
 * else happens — for a command dispatched while a {@link StreamRuneContext#CAUSE} is bound (a
 * saga's dispatch, a continuation) exactly what {@code VirtualThreadCommandBus} does, which
 * publishes such a command to no dead letter queue.
 *
 * <p><strong>Note: This class is not thread-safe.</strong> Do not share a single instance across
 * threads. Use a separate {@link InMemoryCommandBus} per test thread.
 */
public final class InMemoryCommandBus implements CommandBus, AutoCloseable {

  /**
   * Binds a command type to its decider, its aggregate type and its aggregate ID extractor.
   *
   * @param aggregateType the aggregate type this registration's streams belong to
   * @param commandType the command class
   * @param idExtractor extracts the aggregate ID from a command instance
   * @param decider the decider that handles commands of this type
   * @param <C> command type
   * @param <S> state type
   * @param <E> event type
   */
  public record DeciderRegistration<
      C extends Command, S extends AggregateState, E extends DomainEvent>(
      AggregateType aggregateType,
      Class<C> commandType,
      Function<C, AggregateId> idExtractor,
      Decider<C, S, E> decider) {

    /**
     * Rejects a registration with a missing component.
     *
     * @throws IllegalArgumentException if any component is {@code null}
     */
    public DeciderRegistration {
      if (aggregateType == null) {
        throw new IllegalArgumentException("aggregateType is required");
      }
      if (commandType == null) {
        throw new IllegalArgumentException("commandType is required");
      }
      if (idExtractor == null) {
        throw new IllegalArgumentException("idExtractor is required");
      }
      if (decider == null) {
        throw new IllegalArgumentException("decider is required");
      }
    }
  }

  private final EventStore eventStore;
  private final EventTypeRegistry eventTypeRegistry;
  private final Map<Class<?>, Decider<?, ?, ?>> deciders = new HashMap<>();
  private final Map<Class<?>, Function<?, AggregateId>> idExtractors = new HashMap<>();
  private final Map<Class<?>, AggregateType> aggregateTypes = new HashMap<>();
  private final List<DeciderRegistrations.Registration> accepted = new ArrayList<>();
  // Registration order, the order the derivation walks the roots in.
  private final List<Class<?>> registeredTypes = new ArrayList<>();
  private final CommandNames commandNames;
  private final CommandInbox commandInbox;
  private CommandTypeRegistry commandTypes;
  private boolean closed;

  private InMemoryCommandBus(
      EventStore eventStore,
      EventTypeRegistry eventTypeRegistry,
      CommandNames commandNames,
      CommandInbox commandInbox) {
    this.eventStore = eventStore;
    this.commandInbox = commandInbox;
    this.eventTypeRegistry = eventTypeRegistry;
    this.commandNames = commandNames;
    this.commandTypes = derive(List.of(), CommandNames.builder().build());
  }

  private static CommandTypeRegistry derive(List<Class<?>> roots, CommandNames names) {
    return DerivedCommandNaming.derive(roots, names).registry();
  }

  /**
   * Returns the registry this bus names every command through, derived from its registrations and
   * its {@link Builder#commandNames CommandNames} as {@code VirtualThreadCommandBus} derives it.
   *
   * @return the registry in use
   */
  public CommandTypeRegistry commandTypes() {
    return commandTypes;
  }

  /**
   * Creates a new builder for {@link InMemoryCommandBus}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Registers a decider for the given registration, under the same rule every command bus applies:
   * a command type routes to exactly one decider, overlapping command roots declare one aggregate
   * type, and one decider instance belongs to one aggregate type.
   *
   * @param registration the decider registration
   * @param <C> command type
   * @param <S> state type
   * @param <E> event type
   * @return this bus for chaining
   * @throws IllegalArgumentException if the registration breaks the rule
   * @throws IllegalStateException if the command names derived with the registration refuse it
   */
  public <C extends Command, S extends AggregateState, E extends DomainEvent>
      InMemoryCommandBus register(DeciderRegistration<C, S, E> registration) {
    var rule = ruleOf(registration);
    DeciderRegistrations.requireCompatible(accepted, rule);
    var roots = new ArrayList<>(registeredTypes);
    roots.add(registration.commandType());
    commandTypes = derive(roots, commandNames);
    add(registration, rule);
    return this;
  }

  private void add(
      DeciderRegistration<?, ?, ?> registration, DeciderRegistrations.Registration rule) {
    accepted.add(rule);
    registeredTypes.add(registration.commandType());
    deciders.put(registration.commandType(), registration.decider());
    idExtractors.put(registration.commandType(), registration.idExtractor());
    aggregateTypes.put(registration.commandType(), registration.aggregateType());
  }

  private static DeciderRegistrations.Registration ruleOf(DeciderRegistration<?, ?, ?> r) {
    return new DeciderRegistrations.Registration(r.aggregateType(), r.commandType(), r.decider());
  }

  /** Whether the bus was built with a {@link Builder#commandInbox command inbox}. */
  @Override
  public boolean supportsIdempotentExecution() {
    return commandInbox != null;
  }

  /**
   * {@inheritDoc}
   *
   * <p>The event store's {@link EventStore#sagaFenceStorageIdentity()}: a keyed append of this bus
   * is fenced against the saga whose forward command it is, as the production bus fences it.
   */
  @Override
  public Object sagaFenceStorageIdentity() {
    return eventStore.sagaFenceStorageIdentity();
  }

  @Override
  public <C extends Command> CommandResult execute(C command) {
    return dispatch(command, null);
  }

  /**
   * {@inheritDoc}
   *
   * <p>This bus has no interceptors, so a replay runs the check of the bound correlation id and
   * nothing else.
   *
   * @throws UnsupportedOperationException if the bus has no {@link Builder#commandInbox command
   *     inbox}, or its event store has none
   * @throws IdempotencyKeyConflictException if {@code key} is recorded for another command or
   *     another stream
   */
  @Override
  public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
    if (commandInbox == null) {
      throw new UnsupportedOperationException(
          "This InMemoryCommandBus has no command inbox, so it cannot execute a command under an"
              + " idempotency key: give one InMemoryCommandInbox to its builder with"
              + " commandInbox(inbox) and to its event store with withCommandInbox(inbox)");
    }
    return dispatch(command, Objects.requireNonNull(key, "idempotencyKey is required"));
  }

  /**
   * @param key the idempotency key, or {@code null} for an unkeyed command
   */
  @SuppressWarnings("unchecked")
  private <C extends Command> CommandResult dispatch(C command, IdempotencyKey key) {
    if (closed) {
      throw new IllegalStateException("CommandBus has been closed");
    }
    // Before the decider lookup, as VirtualThreadCommandBus refuses it: a test that copies a
    // saga-caused event's correlation id into a context of its own fails here as it would in
    // production.
    StreamRuneContext.requireNoForeignReservedCorrelationId();

    Class<?> commandType = command.getClass();
    Decider<C, ?, DomainEvent> decider = (Decider<C, ?, DomainEvent>) deciders.get(commandType);
    if (decider == null) {
      throw new NoDeciderException(commandType, new ArrayList<>(deciders.keySet()));
    }
    // Named before anything is loaded, as the production bus names it at dispatch.
    String commandName = commandTypes.commandTypeOf(commandType);

    Function<C, AggregateId> idExtractor = (Function<C, AggregateId>) idExtractors.get(commandType);

    AggregateId aggregateId = idExtractor.apply(command);
    if (aggregateId == null) {
      throw new IllegalArgumentException(
          "idExtractor returned null for command: " + command.getClass().getSimpleName());
    }
    StreamId streamId = StreamId.of(aggregateTypes.get(commandType), aggregateId);

    if (key != null) {
      Optional<CommandInbox.InboxResult> recorded = commandInbox.find(key);
      if (recorded.isPresent()) {
        return replay(command, commandName, key, streamId, recorded.get());
      }
    }

    // Reconstruct current state from event store
    AggregateHistory history = eventStore.load(streamId);
    AggregateState state = history.snapshotState();

    @SuppressWarnings("unchecked")
    Decider<C, AggregateState, DomainEvent> anyDecider =
        (Decider<C, AggregateState, DomainEvent>) decider;

    if (state == null) {
      state = anyDecider.initialState();
    }

    // Evolve state through existing events
    for (EventEnvelope envelope : history.events()) {
      state = evolve(state, envelope.event(), anyDecider);
    }

    // The authorization hook runs exactly where the production bus runs it — after
    // the state is reconstructed and BEFORE decide. A test-support bus that skipped it would let
    // a user's authz test (a guard that must reject a foreign owner) pass false-green against it
    // and fail only in production. A throwing guard propagates
    // as-is, exactly like VirtualThreadCommandBus: nothing is decided, nothing is appended.
    List<? extends DomainEvent> events;
    try {
      anyDecider.guard(command, state);
      events = anyDecider.decide(command, state);
    } catch (RuntimeException rejection) {
      Optional<CommandResult> applied =
          key == null
              ? Optional.empty()
              : outcomeOfAnotherBus(command, commandName, key, streamId, rejection);
      return applied.orElseThrow(() -> rejection);
    }

    if (events.isEmpty() && key == null) {
      return new CommandResult(List.of(), streamId, history.version(), List.of());
    }

    // Wrap events as envelopes. Versions are expectedVersion+1..+n and the correlation id is
    // shared by all events of this command, mirroring VirtualThreadCommandBus and what the
    // store persists. Every event is named before the append, so an event the registry has no
    // name for writes nothing.
    CommandId commandId = IdGenerator.generateCommandId();
    CorrelationId correlationId = correlationId();
    List<EventEnvelope> envelopes = new ArrayList<>();
    long version = history.version().value();
    for (DomainEvent event : events) {
      version++;
      envelopes.add(
          new EventEnvelope(
              GlobalOffset.initial(),
              streamId,
              new Version(version),
              eventTypeOf(event.getClass()),
              event,
              buildMetadata(commandId, correlationId)));
    }

    // Append to store. A keyed command without events records its key alone.
    EventStore.AppendResult appendResult;
    if (key == null) {
      appendResult = eventStore.append(streamId, envelopes, history.version());
    } else {
      EventStore.IdempotentAppendResult keyed;
      try {
        keyed =
            eventStore.appendWithKey(
                streamId,
                envelopes,
                history.version(),
                key,
                commandName,
                StreamRuneContext.sagaForwardOf(key));
      } catch (IdempotencyKeyConflictException lostClaim) {
        return outcomeAfterLostClaim(command, commandName, key, streamId, lostClaim);
      }
      if (keyed.alreadyApplied()) {
        return replayed(key, streamId, keyed.finalVersion(), keyed.globalOffsets());
      }
      appendResult = new EventStore.AppendResult(keyed.globalOffsets(), keyed.finalVersion());
    }

    // Rebuild envelopes with store-assigned global offsets for InlineProjectionInterceptor
    List<EventEnvelope> finalEnvelopes = new java.util.ArrayList<>(envelopes.size());
    for (int i = 0; i < envelopes.size(); i++) {
      var original = envelopes.get(i);
      finalEnvelopes.add(
          new EventEnvelope(
              appendResult.globalOffsets().get(i),
              original.streamId(),
              original.version(),
              original.eventType(),
              original.event(),
              original.metadata()));
    }

    return new CommandResult(
        events,
        streamId,
        appendResult.finalVersion(),
        appendResult.globalOffsets(),
        List.copyOf(finalEnvelopes));
  }

  /**
   * The recorded outcome of {@code key}, when the row is this command's: its class answers to the
   * recorded name (its name or an alias) and the stream is the same.
   *
   * @throws IdempotencyKeyConflictException if the row is another command's or another stream's
   */
  private CommandResult replay(
      Command command,
      String commandName,
      IdempotencyKey key,
      StreamId streamId,
      CommandInbox.InboxResult recorded) {
    if (!isRecordedFor(command, streamId, recorded.commandType(), recorded.streamId())) {
      throw stamped(
          new IdempotencyKeyConflictException(
              key, recorded.commandType(), recorded.streamId(), commandName, streamId));
    }
    return replayed(key, streamId, recorded.finalVersion(), recorded.globalOffsets());
  }

  private static CommandResult replayed(
      IdempotencyKey key, StreamId streamId, Version finalVersion, List<GlobalOffset> offsets) {
    return new CommandResult(
        List.of(),
        streamId,
        finalVersion,
        offsets,
        List.of(),
        key.value(),
        ShortCircuitReason.IDEMPOTENT_REPLAY);
  }

  /**
   * The outcome a second bus over the same store recorded under {@code key} after this dispatch
   * looked the key up, or empty when the key is not recorded: the decider's rejection then stands.
   * A lookup that fails, or a row that is another command's, propagates with the rejection
   * attached, as on the production bus.
   */
  private Optional<CommandResult> outcomeOfAnotherBus(
      Command command,
      String commandName,
      IdempotencyKey key,
      StreamId streamId,
      RuntimeException rejection) {
    try {
      return commandInbox
          .find(key)
          .map(recorded -> replay(command, commandName, key, streamId, recorded));
    } catch (RuntimeException lookupFailure) {
      lookupFailure.addSuppressed(rejection);
      throw lookupFailure;
    }
  }

  /**
   * The outcome of an append the store refused because the key is recorded. The store compares the
   * command name exactly, so a row recorded under an alias of this command is answered here.
   */
  private CommandResult outcomeAfterLostClaim(
      Command command,
      String commandName,
      IdempotencyKey key,
      StreamId streamId,
      IdempotencyKeyConflictException lostClaim) {
    if (!isRecordedFor(
        command, streamId, lostClaim.recordedCommandType(), lostClaim.recordedStreamId())) {
      throw stamped(lostClaim);
    }
    CommandInbox.InboxResult recorded =
        commandInbox.find(key).orElseThrow(() -> EventAppendSupport.inboxConflictWithoutRow(key));
    return replay(command, commandName, key, streamId, recorded);
  }

  private boolean isRecordedFor(
      Command command, StreamId streamId, String recordedType, StreamId recordedStream) {
    return streamId.equals(recordedStream)
        && commandTypes.answersTo(command.getClass(), recordedType);
  }

  /** The conflict, saying whether the recorded name is one of this bus's commands. */
  private IdempotencyKeyConflictException stamped(IdempotencyKeyConflictException conflict) {
    return conflict.withRecordedName(
        commandTypes.resolveCommandType(conflict.recordedCommandType()).isPresent()
            ? IdempotencyKeyConflictException.RecordedName.KNOWN
            : IdempotencyKeyConflictException.RecordedName.UNKNOWN);
  }

  @SuppressWarnings("unchecked")
  private <C extends Command, S extends AggregateState, E extends DomainEvent>
      AggregateState evolve(AggregateState state, DomainEvent event, Decider<C, S, E> decider) {
    return decider.evolve((S) state, (E) event);
  }

  /**
   * The correlation id of the events the command in progress produces, as {@code
   * VirtualThreadCommandBus} chooses it: the bound saga origin's ({@link
   * SagaOrigin#correlationId()}) when one is bound, otherwise the bound context's, otherwise a
   * generated one.
   */
  private static CorrelationId correlationId() {
    StreamRuneContext.DispatchCause cause = StreamRuneContext.cause();
    if (cause != null && cause.sagaOrigin() != null) {
      return cause.sagaOrigin().correlationId();
    }
    // capture(): a context bound to null is no context.
    StreamRuneContext.RequestContext context = StreamRuneContext.capture();
    if (context != null) {
      return context.correlationId();
    }
    return IdGenerator.generateCorrelationId();
  }

  /**
   * The metadata this bus writes for an event of a command executed under what is bound on the
   * calling thread right now: {@link #buildMetadata} with {@link #correlationId()}. {@link
   * SagaEnvelopes} builds a continuation's reply with it, so that a hand-built envelope and a
   * stored one cannot drift apart.
   */
  static EventMetadata metadataUnderTheBoundDispatch(CommandId commandId) {
    return buildMetadata(commandId, correlationId());
  }

  /**
   * The name of an event of {@code eventClass}, as {@code VirtualThreadCommandBus} names it: a
   * registry that throws {@link UnsupportedOperationException} for the class fails the command with
   * an {@link UnregisteredEventClassException} whose cause is the registry's exception, before
   * anything is written.
   */
  private EventType eventTypeOf(Class<?> eventClass) {
    try {
      return eventTypeRegistry.eventTypeOf(eventClass);
    } catch (UnsupportedOperationException cannotName) {
      throw new UnregisteredEventClassException(
          eventClass,
          "The event type registry "
              + eventTypeRegistry.getClass().getName()
              + " cannot name "
              + eventClass.getName()
              + ": EventTypeRegistry#eventTypeOf(Class) threw UnsupportedOperationException."
              + " Implement eventTypeOf(Class) for every event class the registry resolves",
          cannotName);
    }
  }

  /**
   * Builds event metadata with the same topology as {@code VirtualThreadCommandBus}: one
   * correlation id per command (from {@link StreamRuneContext} when bound); the saga origin and the
   * causation id from the bound {@link StreamRuneContext#CAUSE} and from nowhere else (with no
   * cause bound the event is a causation root) — never the command's own id, which lives in {@link
   * EventMetadata#commandId()}.
   */
  private static EventMetadata buildMetadata(CommandId commandId, CorrelationId correlationId) {
    EventId eventId = IdGenerator.generateEventId();
    StreamRuneContext.DispatchCause cause = StreamRuneContext.cause();
    SagaOrigin origin = cause == null ? null : cause.sagaOrigin();
    CausationId causation = cause == null ? null : cause.causationId();
    StreamRuneContext.RequestContext ctx = StreamRuneContext.capture();
    if (ctx != null) {
      return new EventMetadata(
          eventId,
          commandId,
          ctx.traceId(),
          correlationId,
          causation,
          ctx.userId(),
          ctx.timestamp(),
          ctx.baggage(),
          origin);
    }
    return new EventMetadata(
        eventId, commandId, null, correlationId, causation, null, Instant.now(), null, origin);
  }

  @Override
  public void close() {
    closed = true;
  }

  /** Builder for {@link InMemoryCommandBus}. */
  public static final class Builder {

    private EventStore eventStore;
    private EventTypeRegistry eventTypeRegistry;
    private CommandNames commandNames;
    private CommandInbox commandInbox;
    private final List<DeciderRegistration<?, ?, ?>> registrations = new ArrayList<>();
    private final List<DeciderRegistrations.Registration> accepted = new ArrayList<>();

    private Builder() {}

    /**
     * Sets the event store. Required.
     *
     * @param eventStore the event store the bus appends to
     * @return this builder
     */
    public Builder eventStore(EventStore eventStore) {
      this.eventStore = eventStore;
      return this;
    }

    /**
     * Sets the registry the bus names every event through: an event is appended under {@link
     * EventTypeRegistry#eventTypeOf} of its class. Optional; without it the bus names every event
     * by its simple name ({@link TestEventTypes#simpleNames()}). Give the bus the registry the
     * event store reads with when that registry names a class otherwise than by its simple name.
     *
     * @param eventTypeRegistry the registry that names the events this bus appends
     * @return this builder
     */
    public Builder eventTypeRegistry(EventTypeRegistry eventTypeRegistry) {
      this.eventTypeRegistry = eventTypeRegistry;
      return this;
    }

    /**
     * Sets the command names the application chooses itself, applied as {@code
     * VirtualThreadCommandBus.Builder#commandNames} applies them. Optional; without it every
     * command is named by its simple name.
     *
     * @param commandNames the command names; {@code null} clears them
     * @return this builder
     */
    public Builder commandNames(CommandNames commandNames) {
      this.commandNames = commandNames;
      return this;
    }

    /**
     * Sets the command inbox that makes {@link InMemoryCommandBus#execute(Command, IdempotencyKey)}
     * usable, as {@code VirtualThreadCommandBus.Builder#commandInbox} does. Pass the inbox the
     * event store records its keyed appends in ({@link InMemoryEventStore#withCommandInbox}).
     * Optional; without it a keyed command is refused with {@link UnsupportedOperationException}.
     *
     * <p>With a different inbox in the event store a repeated key runs the decider again: nothing
     * is appended twice, but a decider that rejects the command by then throws its exception where
     * the recorded outcome belongs.
     *
     * @param commandInbox the inbox; {@code null} for none
     * @return this builder
     */
    public Builder commandInbox(CommandInbox commandInbox) {
      this.commandInbox = commandInbox;
      return this;
    }

    /**
     * Registers a decider. The registration rule runs here, at the offending call, exactly as on
     * the production bus: a command type routes to exactly one decider, overlapping command roots
     * declare one aggregate type, and one decider instance belongs to one aggregate type.
     *
     * @param registration the decider registration
     * @param <C> command type
     * @param <S> state type
     * @param <E> event type
     * @return this builder
     * @throws IllegalArgumentException if the registration breaks the rule
     */
    public <C extends Command, S extends AggregateState, E extends DomainEvent> Builder register(
        DeciderRegistration<C, S, E> registration) {
      var rule = ruleOf(registration);
      DeciderRegistrations.requireCompatible(accepted, rule);
      accepted.add(rule);
      registrations.add(registration);
      return this;
    }

    /**
     * Builds the {@link InMemoryCommandBus}.
     *
     * @throws IllegalStateException if the command names derived from the registrations and the
     *     {@link #commandNames} refuse them (see {@code DerivedCommandTypes})
     * @return the bus
     * @throws IllegalArgumentException if no event store is set
     */
    @SuppressWarnings("unchecked")
    public InMemoryCommandBus build() {
      if (eventStore == null) {
        throw new IllegalArgumentException("eventStore is required");
      }
      CommandNames names = commandNames != null ? commandNames : CommandNames.builder().build();
      InMemoryCommandBus bus =
          new InMemoryCommandBus(
              eventStore,
              eventTypeRegistry == null ? TestEventTypes.simpleNames() : eventTypeRegistry,
              names,
              commandInbox);
      for (DeciderRegistration<?, ?, ?> reg : registrations) {
        bus.add(reg, ruleOf(reg));
      }
      bus.commandTypes = derive(List.copyOf(bus.registeredTypes), names);
      return bus;
    }
  }
}
