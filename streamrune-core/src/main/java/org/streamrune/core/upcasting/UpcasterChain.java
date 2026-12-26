package org.streamrune.core.upcasting;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.Internal;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.LogSanitizer;

/**
 * Chains upcasters to transform events through multiple schema versions in one pass.
 *
 * <p>For example, if an event is stored as V1 and the current version is V3, the chain will apply
 * transformations V1 to V2 then V2 to V3 sequentially. If no upcaster is registered for a given
 * event type, the data is returned unchanged.
 *
 * <p>A store without upcasters holds {@link #empty()}: every event type is at version 1 and nothing
 * is upcast.
 *
 * @hidden
 */
@Internal
public final class UpcasterChain {

  private static final UpcasterChain EMPTY = new UpcasterChain(List.of());

  private final Map<EventType, Registered> upcasters;

  /** An upcaster with the version it reported when the chain was built. */
  private record Registered(EventUpcaster upcaster, int currentVersion) {}

  /**
   * Creates a chain from the given list of upcasters. Each one's {@link
   * EventUpcaster#currentVersion()} is read once, here.
   *
   * @param upcasters the upcasters to register, empty for none; each event type must have at most
   *     one upcaster
   * @throws IllegalStateException if duplicate event types are detected, or an upcaster reports a
   *     current version below 1
   * @throws NullPointerException if {@code upcasters} is {@code null}
   */
  public UpcasterChain(List<EventUpcaster> upcasters) {
    Objects.requireNonNull(upcasters, "upcasters is required");
    Map<EventType, Registered> byType = new HashMap<>();
    for (EventUpcaster upcaster : upcasters) {
      EventType eventType = upcaster.eventType();
      int currentVersion = upcaster.currentVersion();
      if (currentVersion < 1) {
        throw new IllegalStateException(
            "The upcaster for event type "
                + shown(eventType)
                + " reports currentVersion() "
                + currentVersion
                + ": schema versions start at 1. Return 1 for an upcaster without a step; its first"
                + " step is the one from version 1");
      }
      if (byType.putIfAbsent(eventType, new Registered(upcaster, currentVersion)) != null) {
        throw new IllegalStateException("Duplicate upcaster for event type: " + shown(eventType));
      }
    }
    this.upcasters = Map.copyOf(byType);
  }

  /**
   * The chain with no upcasters: every event type is at version 1 and nothing is upcast.
   *
   * @return the empty chain
   */
  public static UpcasterChain empty() {
    return EMPTY;
  }

  /**
   * Whether this chain has no upcasters, so every event type is at version 1.
   *
   * @return {@code true} for a chain without upcasters
   */
  public boolean isEmpty() {
    return upcasters.isEmpty();
  }

  /**
   * Refuses an upcaster for an event type {@code typeRegistry} does not resolve: no stored row the
   * store can read carries that name, so the upcaster never runs. An alias is a name the registry
   * resolves.
   *
   * @param typeRegistry the registry of the store that holds this chain
   * @throws IllegalStateException if an upcaster's event type is unknown to the registry
   */
  public void requireRegistered(EventTypeRegistry typeRegistry) {
    for (EventType eventType : upcasters.keySet()) {
      try {
        typeRegistry.resolveEventType(eventType);
      } catch (UnknownEventTypeException e) {
        throw new IllegalStateException(
            "An upcaster is registered for event type "
                + shown(eventType)
                + ", which the event type registry does not know, so it would never run. Correct the"
                + " upcaster's eventType(), or register the event type (a former name with"
                + " registerEventAlias)",
            e);
      }
    }
  }

  private static String shown(EventType eventType) {
    return LogSanitizer.sanitizeForLog(eventType.value());
  }

  /**
   * Returns the current schema version for the given event type.
   *
   * @param eventType the event type
   * @return the current version from the registered upcaster, or 1 if no upcaster is registered
   */
  public int currentVersion(EventType eventType) {
    var registered = upcasters.get(eventType);
    return registered != null ? registered.currentVersion() : 1;
  }

  /**
   * Upcasts event data from {@code fromVersion} to the current version.
   *
   * <p>When a transformation runs, every step of the registered upcaster receives a mutable map
   * (per the {@link EventUpcaster#upcast} contract): the first one a copy of {@code data}, so
   * callers may pass immutable maps and the caller's map is never modified, and each later one a
   * copy of the map the step before it returned, unless that step returned the map it was given.
   *
   * @param eventType the event type
   * @param data the event payload
   * @param fromVersion the version of the stored event (schema versions start at 1)
   * @return the transformed data, or the original data if no upcaster is registered or the data is
   *     already at the current version
   * @throws IllegalArgumentException if {@code data} is null or {@code fromVersion} is below 1
   * @throws IllegalStateException if a step returns {@code null}
   */
  public Map<String, Object> upcast(
      EventType eventType, Map<String, Object> data, int fromVersion) {
    if (data == null) {
      throw new IllegalArgumentException("data must not be null");
    }
    if (fromVersion < 1) {
      throw new IllegalArgumentException("fromVersion must be >= 1, was: " + fromVersion);
    }
    var registered = upcasters.get(eventType);
    if (registered == null || fromVersion >= registered.currentVersion()) {
      return data;
    }
    Map<String, Object> mutable = new LinkedHashMap<>(data);
    for (int v = fromVersion; v < registered.currentVersion(); v++) {
      Map<String, Object> returned = registered.upcaster().upcast(mutable, v);
      if (returned == null) {
        throw new IllegalStateException(
            "The upcaster for event type "
                + shown(eventType)
                + " returned null from its step from version "
                + v
                + " to "
                + (v + 1));
      }
      if (returned != mutable) {
        mutable = new LinkedHashMap<>(returned);
      }
    }
    return mutable;
  }
}
