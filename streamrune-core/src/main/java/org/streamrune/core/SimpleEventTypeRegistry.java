package org.streamrune.core;

import java.lang.reflect.Modifier;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.IdConstraints;

/**
 * Default builder-based implementation of {@link EventTypeRegistry}. Immutable after construction.
 *
 * <p>Usage:
 *
 * <pre>{@code
 * var registry = SimpleEventTypeRegistry.builder()
 *     .registerEvent("OrderCreated", OrderCreated.class)
 *     .registerEventAlias("OrderPlaced", OrderCreated.class)
 *     .registerSealed(PaymentEvent.class, leaf -> "payment." + leaf.getSimpleName())
 *     .registerState("OrderState", OrderState.class)
 *     .build();
 * }</pre>
 *
 * <p>Each event and state class has exactly one canonical name, the name {@link #eventTypeOf} and
 * {@link #stateTypeOf} return. An event class may also have aliases: names {@link
 * #resolveEventType} reads as the class and that are never written. Naming is by exact class: a
 * subclass of a registered class has no name until it is registered itself.
 */
public final class SimpleEventTypeRegistry implements EventTypeRegistry {

  private final Map<EventType, Class<?>> eventClassesByName;
  private final Map<Class<?>, EventType> eventNamesByClass;
  private final Map<String, Class<?>> stateClassesByName;
  private final Map<Class<?>, String> stateNamesByClass;

  private SimpleEventTypeRegistry(Builder builder) {
    this.eventClassesByName = Map.copyOf(builder.eventClassesByName);
    this.eventNamesByClass = Collections.unmodifiableMap(new LinkedHashMap<>(builder.eventNames));
    this.stateClassesByName = Map.copyOf(builder.stateClassesByName);
    this.stateNamesByClass = Collections.unmodifiableMap(new LinkedHashMap<>(builder.stateNames));
  }

  /**
   * Creates a new builder for constructing a {@link SimpleEventTypeRegistry}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  @Override
  public Class<?> resolveEventType(EventType eventType) {
    var clazz = eventClassesByName.get(eventType);
    if (clazz == null) {
      throw new UnknownEventTypeException(
          "event type",
          eventType.value(),
          eventClassesByName.keySet().stream().map(EventType::value).toList());
    }
    return clazz;
  }

  @Override
  public Class<?> resolveStateType(String stateType) {
    var clazz = stateClassesByName.get(stateType);
    if (clazz == null) {
      throw new UnknownEventTypeException("state type", stateType, stateClassesByName.keySet());
    }
    return clazz;
  }

  /**
   * {@inheritDoc}
   *
   * @throws UnregisteredEventClassException if {@code eventClass} is not registered with a
   *     canonical name
   */
  @Override
  public EventType eventTypeOf(Class<?> eventClass) {
    var name = eventNamesByClass.get(eventClass);
    if (name == null) {
      throw UnregisteredEventClassException.forEvent(eventClass);
    }
    return name;
  }

  /**
   * {@inheritDoc}
   *
   * @throws UnregisteredEventClassException if {@code stateClass} is not registered
   */
  @Override
  public String stateTypeOf(Class<?> stateClass) {
    var name = stateNamesByClass.get(stateClass);
    if (name == null) {
      throw UnregisteredEventClassException.forState(stateClass);
    }
    return name;
  }

  @Override
  public Collection<Class<?>> registeredTypes() {
    // LinkedHashSet: registration order, and a class registered as both an event and a state
    // appears once. Aliases add no class: every alias points at a class with a canonical name.
    var all = new LinkedHashSet<Class<?>>(eventNamesByClass.keySet());
    all.addAll(stateNamesByClass.keySet());
    return Collections.unmodifiableCollection(all);
  }

  /**
   * Builder for {@link SimpleEventTypeRegistry}.
   *
   * <p>Every name is checked at the registering call: an event name is an {@link EventType}
   * (non-blank, at most {@value EventType#MAX_LENGTH} characters counted in code points), a state
   * name is non-blank and passes {@link EventStore#requireStateType}, and neither contains a
   * control character. A name is registered once, whether canonical or alias, and a class has one
   * canonical name; either conflict is an {@link IllegalStateException} naming both parties.
   */
  public static final class Builder {

    private final Map<EventType, Class<?>> eventClassesByName = new LinkedHashMap<>();
    private final Map<Class<?>, EventType> eventNames = new LinkedHashMap<>();
    private final Map<EventType, Class<?>> aliases = new LinkedHashMap<>();
    private final Map<String, Class<?>> stateClassesByName = new LinkedHashMap<>();
    private final Map<Class<?>, String> stateNames = new LinkedHashMap<>();

    private Builder() {}

    /**
     * Registers an event class under its simple name ({@link Class#getSimpleName()}) as its
     * canonical name. Two classes with the same simple name collide here; register one of them
     * under an explicit name with {@link #registerEvent(String, Class)}.
     *
     * @param type the event class
     * @return this builder
     * @throws IllegalArgumentException if {@code type} has no simple name (an anonymous class)
     * @throws IllegalStateException if the simple name is already registered, or {@code type}
     *     already has a canonical name
     */
    public Builder registerEvent(Class<?> type) {
      return registerEvent(simpleName(type, "event"), type);
    }

    /**
     * Registers {@code name} as the canonical name of the event class {@code type}: events of that
     * class are stored under it, and stored rows carrying it are read as that class.
     *
     * @param name the canonical name
     * @param type the event class
     * @return this builder
     * @throws IllegalArgumentException if {@code name} is blank, longer than {@value
     *     EventType#MAX_LENGTH} characters, or contains a control character
     * @throws IllegalStateException if {@code name} is already registered, or {@code type} already
     *     has a canonical name
     */
    public Builder registerEvent(String name, Class<?> type) {
      return registerEvent(new EventType(name), type);
    }

    /**
     * Registers {@code eventType} as the canonical name of the event class {@code type}, as {@link
     * #registerEvent(String, Class)} does.
     *
     * @param eventType the canonical name
     * @param type the event class
     * @return this builder
     * @throws IllegalArgumentException if the name contains a control character
     * @throws IllegalStateException if the name is already registered, or {@code type} already has
     *     a canonical name
     */
    public Builder registerEvent(EventType eventType, Class<?> type) {
      Objects.requireNonNull(eventType, "eventType is required");
      Objects.requireNonNull(type, "type is required");
      eventName(eventType);
      requireEventNameFree(eventType, type);
      requireNoCanonicalName(type, eventType);
      eventClassesByName.put(eventType, type);
      eventNames.put(type, eventType);
      return this;
    }

    /**
     * Registers {@code formerName} as an alias of the event class {@code type}: stored rows that
     * carry it are read as {@code type}, and it is never written. {@code type} needs a canonical
     * name by the time {@link #build()} runs. An alias lets a class be renamed without rewriting
     * the rows stored under its former name.
     *
     * <p>An {@link org.streamrune.core.upcasting.EventUpcaster} belongs to a stored name: if the
     * class has one under its canonical name, register one with the same steps and the same current
     * version under {@code formerName} too.
     *
     * @param formerName the former name, which is read but never written
     * @param type the event class
     * @return this builder
     * @throws IllegalArgumentException if {@code formerName} is blank, longer than {@value
     *     EventType#MAX_LENGTH} characters, or contains a control character
     * @throws IllegalStateException if {@code formerName} is already registered
     */
    public Builder registerEventAlias(String formerName, Class<?> type) {
      var alias = eventName(new EventType(formerName));
      Objects.requireNonNull(type, "type is required");
      requireEventNameFree(alias, type);
      eventClassesByName.put(alias, type);
      aliases.put(alias, type);
      return this;
    }

    /**
     * Registers every leaf of the sealed hierarchy under {@code sealedRoot} under its simple name
     * ({@link Class#getSimpleName()}), as {@link #registerEvent(Class)} does for each. A leaf is a
     * permitted subclass that is not sealed itself; the walk descends through every sealed level,
     * and a sealed type is not registered itself. A permitted subclass added to the hierarchy is
     * registered by the same call.
     *
     * <p>Two hierarchies whose leaves share simple names (two nested {@code Created} records)
     * collide; give each a naming function with {@link #registerSealed(Class, Function)}.
     *
     * @param sealedRoot a sealed class or interface
     * @return this builder
     * @throws IllegalArgumentException if {@code sealedRoot} is not sealed, or a leaf is an
     *     interface or an abstract class, whose implementations cannot be listed
     * @throws IllegalStateException if a leaf's name is already registered, or a leaf already has a
     *     canonical name; or if a sealed type of the hierarchy reports no permitted subclasses (a
     *     GraalVM native image that did not register it for reflection)
     */
    public Builder registerSealed(Class<?> sealedRoot) {
      return registerSealed(sealedRoot, Class::getSimpleName);
    }

    /**
     * Registers every leaf of the sealed hierarchy under {@code sealedRoot} under the canonical
     * name {@code naming} gives it, as {@link #registerSealed(Class)} does. Every leaf is named and
     * every name checked, against the rules, the names already registered and the other leaves,
     * before the first leaf is registered: a refused call leaves the builder as it was.
     *
     * @param sealedRoot a sealed class or interface
     * @param naming the canonical name of each leaf, for example {@code leaf -> "order." +
     *     leaf.getSimpleName()}
     * @return this builder
     * @throws IllegalArgumentException if {@code sealedRoot} is not sealed, a leaf is an interface
     *     or an abstract class, or {@code naming} returns for a leaf {@code null} or a name that
     *     breaks the rules of {@link #registerEvent(String, Class)}: blank, too long or with a
     *     control character (the message names the leaf)
     * @throws IllegalStateException as {@link #registerSealed(Class)} describes, also when {@code
     *     naming} gives two leaves the same name
     */
    public Builder registerSealed(Class<?> sealedRoot, Function<Class<?>, String> naming) {
      Objects.requireNonNull(sealedRoot, "sealedRoot is required");
      Objects.requireNonNull(naming, "naming is required");
      if (!sealedRoot.isSealed()) {
        throw new IllegalArgumentException(
            sealedRoot.getName()
                + " is not sealed: register its event classes with registerEvent, or pass the"
                + " sealed type they implement");
      }
      var leaves = new LinkedHashMap<Class<?>, EventType>();
      collectLeaves(sealedRoot, naming, leaves);
      var named = new HashMap<EventType, Class<?>>();
      leaves.forEach(
          (leaf, name) -> {
            requireEventNameFree(name, leaf);
            requireNoCanonicalName(leaf, name);
            var other = named.putIfAbsent(name, leaf);
            if (other != null) {
              throw duplicateEventName(name, other, leaf);
            }
          });
      leaves.forEach((leaf, name) -> registerEvent(name, leaf));
      return this;
    }

    private static void collectLeaves(
        Class<?> type, Function<Class<?>, String> naming, Map<Class<?>, EventType> leaves) {
      for (Class<?> permitted :
          SealedHierarchy.permittedSubclasses(type, "event type registration")) {
        if (permitted.isSealed()) {
          collectLeaves(permitted, naming, leaves);
        } else {
          leaves.computeIfAbsent(permitted, leaf -> leafName(leaf, naming));
        }
      }
    }

    private static EventType leafName(Class<?> leaf, Function<Class<?>, String> naming) {
      if (leaf.isInterface() || Modifier.isAbstract(leaf.getModifiers())) {
        throw new IllegalArgumentException(
            leaf.getName()
                + " is a non-sealed interface or abstract class in a sealed event hierarchy: its"
                + " implementations cannot be listed. Seal it, or register its event classes with"
                + " registerEvent");
      }
      try {
        return eventName(new EventType(naming.apply(leaf)));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            "The naming function gave no name "
                + leaf.getName()
                + " can be stored under: "
                + e.getMessage(),
            e);
      }
    }

    /**
     * Registers a state class under its simple name ({@link Class#getSimpleName()}) as its
     * canonical name.
     *
     * @param type the state class
     * @return this builder
     * @throws IllegalArgumentException if {@code type} has no simple name (an anonymous class)
     * @throws IllegalStateException if the simple name is already registered, or {@code type}
     *     already has a canonical name
     */
    public Builder registerState(Class<?> type) {
      return registerState(simpleName(type, "state"), type);
    }

    /**
     * Registers {@code name} as the canonical name of the snapshot state class {@code type}:
     * snapshots of that class are stored under it, and stored snapshots carrying it are read as
     * that class.
     *
     * @param name the canonical name of the state type
     * @param type the state class
     * @return this builder
     * @throws IllegalArgumentException if {@code name} is blank, longer than {@value
     *     EventStore#MAX_STATE_TYPE_LENGTH} characters ({@link EventStore#requireStateType}): a
     *     snapshot could not be stored under it, or contains a control character
     * @throws IllegalStateException if the state type name is already registered, or {@code type}
     *     already has a canonical name
     */
    public Builder registerState(String name, Class<?> type) {
      EventStore.requireStateType(name);
      if (name.isBlank()) {
        throw new IllegalArgumentException("state type name must not be blank");
      }
      IdConstraints.requireNoControlCharacters(name, "state type name");
      IdConstraints.requirePairedSurrogates(name, "state type name");
      Objects.requireNonNull(type, "type is required");
      var registered = stateClassesByName.get(name);
      if (registered != null) {
        throw new IllegalStateException(
            ("Duplicate state type: '%s' is already registered for %s and cannot be registered"
                    + " for %s")
                .formatted(name, registered.getName(), type.getName()));
      }
      var canonical = stateNames.get(type);
      if (canonical != null) {
        throw new IllegalStateException(
            ("State class %s already has the canonical name '%s' and cannot also be registered"
                    + " as '%s': a class has one canonical name")
                .formatted(type.getName(), canonical, name));
      }
      stateClassesByName.put(name, type);
      stateNames.put(type, name);
      return this;
    }

    /**
     * Builds an immutable {@link SimpleEventTypeRegistry}.
     *
     * @return the immutable registry
     * @throws IllegalStateException if an alias points at a class that has no canonical name
     */
    public SimpleEventTypeRegistry build() {
      aliases.forEach(
          (alias, type) -> {
            if (!eventNames.containsKey(type)) {
              throw new IllegalStateException(
                  ("Event alias '%s' points at %s, which has no canonical name: register the"
                          + " class with registerEvent as well")
                      .formatted(alias.value(), type.getName()));
            }
          });
      return new SimpleEventTypeRegistry(this);
    }

    private void requireEventNameFree(EventType name, Class<?> type) {
      var registered = eventClassesByName.get(name);
      if (registered != null) {
        throw duplicateEventName(name, registered, type);
      }
    }

    private void requireNoCanonicalName(Class<?> type, EventType name) {
      var canonical = eventNames.get(type);
      if (canonical != null) {
        throw new IllegalStateException(
            ("Event class %s already has the canonical name '%s' and cannot also be registered"
                    + " as '%s': a class has one canonical name; register a former name with"
                    + " registerEventAlias")
                .formatted(type.getName(), canonical.value(), name.value()));
      }
    }

    private static IllegalStateException duplicateEventName(
        EventType name, Class<?> registered, Class<?> type) {
      return new IllegalStateException(
          ("Duplicate event type: '%s' is already registered for %s and cannot be registered"
                  + " for %s")
              .formatted(name.value(), registered.getName(), type.getName()));
    }

    /** The rule every event name, canonical or alias, follows beyond {@link EventType}'s own. */
    private static EventType eventName(EventType name) {
      IdConstraints.requireNoControlCharacters(name.value(), "event type name");
      return name;
    }

    private static String simpleName(Class<?> type, String kind) {
      Objects.requireNonNull(type, "type is required");
      var name = type.getSimpleName();
      if (name.isBlank()) {
        throw new IllegalArgumentException(
            ("%s has no simple name to register as its %s type name: register it with an"
                    + " explicit name")
                .formatted(type.getName(), kind));
      }
      return name;
    }
  }
}
