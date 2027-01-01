package org.streamrune.core.upcasting;

import java.util.Map;
import org.streamrune.core.types.EventType;

/**
 * Transforms events from older schema versions to the current version.
 *
 * <p>Exactly one upcaster owns ALL version steps for its event type: the event store's upcaster
 * chain rejects a second upcaster for the same type, and dispatches each single-version step (e.g.,
 * V1 to V2, then V2 to V3) to the same upcaster — typically a {@code switch} on {@code
 * fromVersion}. Migration steps for one event type cannot be split across multiple upcaster
 * classes.
 *
 * <p>Event types without a registered upcaster are treated as schema version 1 (see {@link
 * UpcasterChain#currentVersion}); their data passes through unchanged.
 *
 * <p>An upcaster belongs to a stored name, not to an event class. An event class whose rows carry
 * several names (its canonical name and the aliases of {@link
 * org.streamrune.core.SimpleEventTypeRegistry.Builder#registerEventAlias}) needs an upcaster with
 * the same steps and the same {@link #currentVersion()} for each of them.
 */
public interface EventUpcaster {

  /**
   * The event type this upcaster handles: a name the store's {@link
   * org.streamrune.core.EventTypeRegistry} resolves, canonical or an alias. Building a store with
   * an upcaster for any other name fails with an {@link IllegalStateException}.
   *
   * @return the event type this upcaster handles
   */
  EventType eventType();

  /**
   * The current (latest) schema version this upcaster produces: 1 or more, as schema versions start
   * at 1. The store reads it once, when it is built, and refuses a value below 1 with an {@link
   * IllegalStateException}.
   *
   * @return the current schema version this upcaster produces
   */
  int currentVersion();

  /**
   * Transforms event data from {@code fromVersion} to {@code fromVersion + 1}.
   *
   * <p>The upcaster chain always passes a mutable map: implementations may mutate {@code eventData}
   * in place and return it, or return a new map, mutable or not. A step that returns {@code null}
   * fails the read.
   *
   * <p><b>The values are those of the stored JSON:</b>
   *
   * <ul>
   *   <li>A number is an {@link Integer}, a {@link Long} or a {@link java.math.BigInteger} when it
   *       is written without a fraction and an exponent, and a {@link java.math.BigDecimal}
   *       otherwise, with every digit and trailing zero of the stored number; never a {@link
   *       Double}. The database can return a number in another notation than it was written in
   *       ({@code 1E+3} as {@code 1000}), so read one as {@code (Number) value} and convert it, for
   *       example with {@code doubleValue()} or {@code new BigDecimal(value.toString())}, instead
   *       of casting to one class. A decimal can have a very large exponent: do not expand one
   *       ({@code toPlainString()}, {@code toBigInteger()}) without a check of its {@code scale()}.
   *   <li>A date or time is what the event class writes. The framework's mapper writes an {@link
   *       java.time.Instant} as seconds with nine decimals, a number, and a {@link
   *       java.time.LocalDate}, {@link java.time.LocalTime}, {@link java.time.LocalDateTime} or
   *       {@link java.time.YearMonth} as an array of whole numbers ({@code [2026, 1, 2]}).
   *   <li>A {@code byte[]} is its Base64 text.
   *   <li>An object is a {@code Map<String, Object>} and an array a {@code List<Object>}, both
   *       mutable as they are read from the stored JSON.
   *   <li>An {@link org.streamrune.core.crypto.Encrypted @Encrypted} component is its stored
   *       ciphertext, as it is decrypted after the last step, when the map is bound to the event
   *       class. A step can rename the component or drop it; it cannot read, split or convert its
   *       value.
   * </ul>
   *
   * <p>A step may put any value the event class binds from. The map binds to the class as the
   * stored JSON does: a {@code BigDecimal} component receives every digit, and a component without
   * a type of its own ({@code Object}, {@code Map<String, Object>}, a JSON tree) a {@code Double},
   * as it does without an upcaster. Two values differ: a {@code double} or {@code float} of {@code
   * -0.0} reads as {@code 0.0}, since a {@code BigDecimal} has no negative zero, and a number that
   * binds to a {@code String} component can have another notation ({@code 1e3} reads as {@code
   * "1E+3"}).
   *
   * <p>Put a whole number a step computes as an {@code Integer}, a {@code Long} or a {@code
   * BigInteger}, for example with {@code value.longValueExact()}. A {@code BigDecimal} with decimal
   * places, {@code 5.00} included, binds as a decimal, to a {@code long} component through a {@code
   * double}.
   *
   * <p>A step can receive data that already has the shape it produces. The stored schema version is
   * the {@link #currentVersion()} in effect for the writing store when the event was appended
   * ({@code 1} for a type with no upcaster), not a property of the payload: an event appended
   * before this upcaster was registered is stamped {@code 1} even if its class already had the new
   * field. A step must therefore keep a value the data already carries — for a new field with a
   * default, {@code putIfAbsent} rather than {@code put}, which would replace the real value on
   * every read.
   *
   * @param eventData the event payload as a mutable map
   * @param fromVersion the version of the incoming data
   * @return transformed event data for the next version
   */
  Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion);
}
