package org.streamrune.test;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.types.EventType;

/**
 * Event type names for tests that do not declare a registry: every class is named by its simple
 * name ({@link Class#getSimpleName()}), the rule {@code SimpleEventTypeRegistry.Builder}'s {@code
 * registerEvent(Class)} and {@code registerState(Class)} apply.
 *
 * <p>{@link #simpleNames()} is a registry for a command bus. It names any class on demand and
 * resolves only the names it has handed out, so it lists only the classes named so far. Do not hand
 * it to an event store: a store checks the {@code @Encrypted} types of its registry over {@link
 * EventTypeRegistry#registeredTypes()} when it is built, before this registry has named anything,
 * so an {@code @Encrypted} event class would escape that check. Give a store a {@code
 * SimpleEventTypeRegistry} that registers every event and state class.
 */
public final class TestEventTypes {

  private TestEventTypes() {}

  /**
   * Returns a new registry, independent of every other, that names any event or state class by its
   * simple name and remembers the pair. It resolves a name it has handed out to that class, and
   * refuses any other with {@link UnknownEventTypeException}. {@link
   * EventTypeRegistry#registeredTypes()} lists the classes named so far, in the order they were
   * first named. Safe for concurrent use.
   *
   * <p>{@link EventTypeRegistry#eventTypeOf} and {@link EventTypeRegistry#stateTypeOf} throw {@link
   * IllegalStateException} naming both classes when a simple name it has handed out belongs to
   * another class, and {@link IllegalArgumentException} for a class without a simple name (an
   * anonymous class).
   *
   * @return a registry for a command bus; see the class javadoc for why not for a store
   */
  public static EventTypeRegistry simpleNames() {
    return new SimpleNames();
  }

  /**
   * Returns the simple name of {@code type} as an event type, with no registry.
   *
   * @param type the event class
   * @return {@code type.getSimpleName()} as an {@link EventType}
   * @throws IllegalArgumentException if {@code type} has no simple name (an anonymous class)
   */
  public static EventType simpleName(Class<?> type) {
    return new EventType(requireSimpleName(type));
  }

  private static String requireSimpleName(Class<?> type) {
    Objects.requireNonNull(type, "type is required");
    String name = type.getSimpleName();
    if (name.isBlank()) {
      throw new IllegalArgumentException(type.getName() + " has no simple name to be named by");
    }
    return name;
  }

  private static final class SimpleNames implements EventTypeRegistry {

    private final Map<String, Class<?>> events = new ConcurrentHashMap<>();
    private final Map<String, Class<?>> states = new ConcurrentHashMap<>();
    // Every class named so far, in the order it was first named.
    private final Set<Class<?>> named = new CopyOnWriteArraySet<>();

    @Override
    public EventType eventTypeOf(Class<?> eventClass) {
      return new EventType(remember(events, eventClass));
    }

    @Override
    public String stateTypeOf(Class<?> stateClass) {
      return remember(states, stateClass);
    }

    @Override
    public Class<?> resolveEventType(EventType eventType) {
      return resolve(events, "event type", eventType.value());
    }

    @Override
    public Class<?> resolveStateType(String stateType) {
      return resolve(states, "state type", stateType);
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return List.copyOf(named);
    }

    private String remember(Map<String, Class<?>> names, Class<?> type) {
      String name = requireSimpleName(type);
      Class<?> held = names.putIfAbsent(name, type);
      if (held == null) {
        named.add(type);
      } else if (held != type) {
        throw new IllegalStateException(
            "The simple name '%s' of %s is already the name of %s: register both in a"
                    .formatted(name, type.getName(), held.getName())
                + " SimpleEventTypeRegistry under names of their own");
      }
      return name;
    }

    private static Class<?> resolve(Map<String, Class<?>> named, String kind, String name) {
      Class<?> type = named.get(name);
      if (type == null) {
        throw new UnknownEventTypeException(kind, name, named.keySet());
      }
      return type;
    }
  }
}
