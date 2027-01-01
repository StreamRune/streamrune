package org.streamrune.core;

import org.streamrune.core.types.EventType;

/**
 * Registry of the names events and snapshot states are stored under, in both directions: it names a
 * class ({@link #eventTypeOf}, {@link #stateTypeOf}) and resolves a name to its class ({@link
 * #resolveEventType}, {@link #resolveStateType}). The read path resolves every stored name; an
 * event store also resolves the name of every event it appends, and of every snapshot state it
 * saves, to check that it reads back as the class it was written for, so a resolution must be cheap
 * and free of side effects: a custom registry keeps it so. Populate via {@link
 * SimpleEventTypeRegistry.Builder} and pass to {@code PostgresEventStoreFactory}.
 *
 * <p>A class has one <b>canonical</b> name: the name it is written under, and a name the registry
 * resolves back to that class. A registry may also resolve <b>aliases</b>, former names of a class
 * that rows already stored under them still carry; an alias is read and never written, so {@link
 * #eventTypeOf} never returns one. Renaming an event is therefore a registry change: the new name
 * becomes canonical and the old one an alias.
 */
public interface EventTypeRegistry {

  /**
   * Resolves the Java class for the given event type.
   *
   * @param eventType the event type to resolve
   * @return the class registered under the event type
   * @throws UnknownEventTypeException if no class is registered under {@code eventType}
   */
  Class<?> resolveEventType(EventType eventType);

  /**
   * Resolves the Java class for the given state type name.
   *
   * @param stateType the state type name to resolve
   * @return the class registered under the state type name
   * @throws UnknownEventTypeException if no class is registered under {@code stateType}
   */
  Class<?> resolveStateType(String stateType);

  /**
   * Returns the canonical name of {@code eventClass}: the name an event of exactly that class is
   * stored under. A subclass of a registered class is not named by its superclass's registration.
   *
   * <p>The default throws {@link UnsupportedOperationException}: a registry that only resolves
   * names cannot be asked to name a class. A registry used on the write path overrides it (see
   * {@link SimpleEventTypeRegistry}) and answers a class it has no name for with {@link
   * UnregisteredEventClassException#forEvent}.
   *
   * <p>The command bus calls it for every event a decider returns, before anything is written. A
   * class it has no name for fails the command with {@link UnregisteredEventClassException}, and so
   * does an {@link UnsupportedOperationException} this method throws for a class, which the bus
   * raises as that exception with the registry's as its cause. A request's command is then
   * dead-lettered; a saga's forward command quarantines its saga instead of compensating it: the
   * saga is {@code FAULTED}, its triggering event a saga dead-letter entry, and a replay of the
   * entry after the class is registered completes the step.
   *
   * <p>A command bus built with a decider asks its registry once, when it is built, to name a class
   * of the bus's own that is no event of the application, and does not use the answer; it refuses a
   * registry that answers with {@link UnsupportedOperationException}.
   *
   * @param eventClass the class of the event to store
   * @return the canonical event type name of {@code eventClass}
   * @throws UnregisteredEventClassException if the registry has no canonical name for {@code
   *     eventClass}
   * @throws UnsupportedOperationException if not overridden
   */
  default EventType eventTypeOf(Class<?> eventClass) {
    throw new UnsupportedOperationException(notOverridden("eventTypeOf(Class)"));
  }

  /**
   * Returns the canonical name of {@code stateClass}: the name a snapshot state of exactly that
   * class is stored under.
   *
   * <p>The default throws {@link UnsupportedOperationException}, as {@link #eventTypeOf} does. A
   * registry used on the write path answers a class it has no name for with {@link
   * UnregisteredEventClassException#forState}.
   *
   * @param stateClass the class of the snapshot state to store
   * @return the canonical state type name of {@code stateClass}
   * @throws UnregisteredEventClassException if the registry has no canonical name for {@code
   *     stateClass}
   * @throws UnsupportedOperationException if not overridden
   */
  default String stateTypeOf(Class<?> stateClass) {
    throw new UnsupportedOperationException(notOverridden("stateTypeOf(Class)"));
  }

  private String notOverridden(String method) {
    return getClass().getName()
        + " does not implement "
        + method
        + " of EventTypeRegistry, so it cannot name a class for storage. Override "
        + method
        + " to return the canonical name of each class this registry resolves (see"
        + " SimpleEventTypeRegistry).";
  }

  /**
   * Returns every event and state class registered here, for startup-time validation (e.g. checking
   * that types with {@code @Encrypted} fields have a {@link
   * org.streamrune.core.crypto.CryptoEngine} configured). Each class appears once, however many
   * names resolve to it.
   *
   * <p>Default implementation throws {@link UnsupportedOperationException} rather than returning an
   * empty collection: a silent empty default would let the {@code @Encrypted} plaintext-PII startup
   * guard (run when an event store is built without a {@code CryptoEngine}) skip validation for any
   * registry that did not override it, exactly the "fail open on a privacy control" this
   * framework's SPI policy forbids (see {@code DeadLetterQueue}'s default-method policy: an
   * optional capability's default fails loudly, never silently). Implementations that back a real
   * registry (see {@link SimpleEventTypeRegistry}) must override this to expose their registered
   * classes. A registry with genuinely nothing to enumerate may explicitly override it to return
   * {@code List.of()} — that is a visible, deliberate choice, unlike inheriting a silent default.
   *
   * @return an unmodifiable collection of registered event and state classes; never {@code null}
   * @throws UnsupportedOperationException if not overridden
   */
  default java.util.Collection<Class<?>> registeredTypes() {
    throw new UnsupportedOperationException(
        "registeredTypes() is not implemented by this EventTypeRegistry, so the @Encrypted"
            + " plaintext-PII startup guard (run when an event store is built without a"
            + " CryptoEngine) cannot scan your registered event/state types and"
            + " would otherwise silently skip validation. Override registeredTypes() to return"
            + " every event and state class this registry can resolve (see"
            + " SimpleEventTypeRegistry), or — if this registry genuinely has no types to"
            + " enumerate — override it to explicitly return List.of().");
  }
}
