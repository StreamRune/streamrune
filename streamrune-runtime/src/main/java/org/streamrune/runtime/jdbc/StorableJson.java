package org.streamrune.runtime.jdbc;

import com.fasterxml.jackson.core.Base64Variant;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonStreamContext;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.SerializableString;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.TreeNode;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.core.io.SegmentedStringWriter;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.core.util.BufferRecycler;
import com.fasterxml.jackson.core.util.JsonGeneratorDelegate;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import org.streamrune.core.AggregateState;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.Internal;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.crypto.PlaintextCheck;

/**
 * The rules every value an event store writes from an append or a snapshot save must meet, on every
 * backend alike, and the serialization that checks them. A value that breaks one is refused with
 * {@link UnstorableValueException} before anything is written. The rules are what one backend
 * cannot store or the store's mapper cannot read back:
 *
 * <ul>
 *   <li><b>PostgreSQL's {@code jsonb}.</b> No string or property name holds U+0000. No number has a
 *       written exponent beyond &plusmn;{@value #NUMERIC_EXPONENT} (even a zero), more than {@value
 *       #NUMERIC_INTEGER_DIGITS} digits before the decimal point or more than {@value
 *       #NUMERIC_FRACTION_DIGITS} after it. The document is JSON: no {@code NaN} or infinity
 *       written as a bare token, nothing a raw write makes invalid. No half of a surrogate pair is
 *       written as an escape ({@link #escapeRefusal}); one written as a character is stored as
 *       {@code ?} by every backend and is not refused.
 *   <li><b>The read back.</b> What the store's {@link ObjectMapper} reads ({@link
 *       StreamReadConstraints} of its factory): a number's digits as either backend returns them
 *       (PostgreSQL in plain notation: {@code 1E+999} reads back as a thousand digits, SQLite as
 *       written) within {@code maxNumberLength}, a string within {@code maxStringLength}, a {@code
 *       byte[]} as the Base64 text it is stored as within the same limit, since an upcaster reads
 *       it as a string, a property name within {@code maxNameLength}, and the nesting within {@code
 *       maxNestingDepth}.
 * </ul>
 *
 * <p>The SQLite read-model store refuses the same {@code jsonb} values ({@link
 * #exponentBeyondNumeric}, {@link #overflowsNumeric(BigDecimal)}), so an event the store accepts
 * can be copied into a read model whole.
 *
 * <p><b>One serialization, checked as it is written.</b> The checks run inside the serialization,
 * on the values the serializers hand to the generator, so a value is not parsed again. An event of
 * an append ({@link #checkEvents}) and a snapshot state ({@link #snapshotJson}) are first written
 * with the plaintext of every {@code @Encrypted} field, and the most characters its stored
 * ciphertext takes, checked and left out ({@link PlaintextCheck}), all of an append's events before
 * any is encrypted: encrypting a field can create the subject's key, a write of its own. A value
 * without such a field is written once, and that text is what the store stores; one with such a
 * field is written again, encrypting, and checked again. Only text a serializer wrote raw
 * ({@code @JsonRawValue}, {@code writeRaw}) is parsed, once, after the write. A saga's state is
 * written once ({@link #sagaStateJson}). The text of an outbox entry and of a dead-lettered
 * command, which arrives already serialized, is parsed ({@link #requireStorable(List)}, {@link
 * #refusal}, {@link #jsonbRefusal}).
 *
 * @hidden
 */
@Internal
public final class StorableJson {

  /** The most digits PostgreSQL's {@code numeric} stores before the decimal point. */
  public static final int NUMERIC_INTEGER_DIGITS = 131_072;

  /** The most digits PostgreSQL's {@code numeric} stores after the decimal point. */
  public static final int NUMERIC_FRACTION_DIGITS = 16_383;

  /**
   * The largest exponent magnitude PostgreSQL's {@code numeric} input accepts, whatever the digits:
   * {@code 0E+1073741824} is refused, {@code 0E+1073741823} stored as {@code 0}.
   */
  public static final long NUMERIC_EXPONENT = 1_073_741_823L;

  private static final String NUL = "holds U+0000, which PostgreSQL's jsonb cannot store";

  private static final String ESCAPED_HALF =
      "holds half of a surrogate pair written as an escape, which PostgreSQL's jsonb cannot store";

  private static final String EXPONENT =
      "has an exponent beyond ±" + NUMERIC_EXPONENT + ", which PostgreSQL's numeric refuses";

  private static final String DIGITS =
      "has more digits than PostgreSQL's numeric stores ("
          + NUMERIC_INTEGER_DIGITS
          + " before the decimal point, "
          + NUMERIC_FRACTION_DIGITS
          + " after)";

  private static final String NOT_A_NUMBER = "is not a JSON number";

  private static final String NOT_JSON = "the text is not a JSON document";

  private static final String NOT_FINITE =
      "is NaN or infinite, written as a bare token, which is not JSON";

  /** The longest JSON Pointer a message shows. */
  private static final int MAX_SHOWN_POINTER = 200;

  /** Parses text already written: no limit of its own, the rules apply theirs. */
  private static final JsonFactory UNBOUNDED =
      JsonFactory.builder()
          .streamReadConstraints(
              StreamReadConstraints.builder()
                  .maxStringLength(Integer.MAX_VALUE)
                  .maxNumberLength(Integer.MAX_VALUE)
                  .maxNameLength(Integer.MAX_VALUE)
                  .maxNestingDepth(Integer.MAX_VALUE)
                  .build())
          .build();

  private final ObjectMapper mapper;
  private final ObjectWriter writer;
  private final StreamReadConstraints reads;

  /**
   * The rules of a store that serializes and reads with {@code mapper}.
   *
   * @param mapper the store's mapper
   */
  public StorableJson(ObjectMapper mapper) {
    this.mapper = Objects.requireNonNull(mapper, "mapper is required");
    this.writer = mapper.writer();
    this.reads = mapper.getFactory().streamReadConstraints();
  }

  /**
   * An event of an append whose payload and metadata passed the rules.
   *
   * @param envelope the event
   * @param position the event's place in the append, from {@code 1}
   * @param count the number of events of the append
   * @param payloadJson the payload as stored, or {@code null} when it has an {@code @Encrypted}
   *     field and is written again, encrypting ({@link #payloadJson})
   * @param metadataJson the metadata as stored
   */
  public record CheckedEvent(
      EventEnvelope envelope, int position, int count, String payloadJson, String metadataJson) {

    /** What a refusal of the event's {@code part} names, without any of its data. */
    String subject(String part) {
      return "The " + part + " of event " + position + " of " + count;
    }

    /** The event without its JSON. */
    @Override
    public String toString() {
      return "CheckedEvent[eventType="
          + LogSanitizer.sanitizeForLog(envelope.eventType().value())
          + ", encrypted="
          + (payloadJson == null)
          + "]";
    }
  }

  // ── Events and snapshots ──────────────────────────────────────────────────────────────────────

  /**
   * Writes every event of an append, in order, with the plaintext of its {@code @Encrypted} fields
   * checked and left out: the payload, then the metadata, then the rules on each. So a failure to
   * serialize the metadata wins over a refusal of the payload, and a refused event stops the check
   * before a later one is written. Encrypts nothing.
   *
   * @param shownStream the stream, already sanitized for a message
   * @param events the events of the append
   * @return the events, each with the text the store stores where it has no encrypted field
   * @throws UnstorableValueException if a payload or a metadata breaks a rule
   * @throws JsonProcessingException if a payload or a metadata cannot be serialized
   */
  public List<CheckedEvent> checkEvents(String shownStream, List<EventEnvelope> events)
      throws JsonProcessingException {
    List<CheckedEvent> checked = new ArrayList<>(events.size());
    for (int i = 0; i < events.size(); i++) {
      EventEnvelope envelope = events.get(i);
      CheckedEvent position = new CheckedEvent(envelope, i + 1, events.size(), null, null);
      Written payload = write(envelope.event(), true);
      // EventMetadata, a framework record, has no @Encrypted field: the plain writer.
      Written metadata = write(envelope.metadata(), false);
      payload.require(position.subject("payload"), shownStream);
      metadata.require(position.subject("metadata"), shownStream);
      checked.add(
          new CheckedEvent(
              envelope, i + 1, events.size(), payload.storedJson(), metadata.storedJson()));
    }
    return checked;
  }

  /**
   * The payload of {@code event} as stored: the checked text, or, for a payload with an
   * {@code @Encrypted} field, the payload written again, encrypting, and checked again.
   *
   * @param event the checked event
   * @param shownStream the stream, already sanitized for a message
   * @return the payload's JSON
   * @throws UnstorableValueException if the encrypting write breaks a rule the check did not see (a
   *     serializer that writes something else the second time)
   * @throws JsonProcessingException if the payload cannot be serialized
   */
  public String payloadJson(CheckedEvent event, String shownStream) throws JsonProcessingException {
    return event.payloadJson() != null
        ? event.payloadJson()
        : encrypted(event.envelope().event(), event.subject("payload"), shownStream);
  }

  /**
   * The metadata of {@code event} as stored; see {@link #payloadJson}.
   *
   * @param event the checked event
   * @param shownStream the stream, already sanitized for a message
   * @return the metadata's JSON
   * @throws JsonProcessingException if the metadata cannot be serialized
   */
  public String metadataJson(CheckedEvent event, String shownStream)
      throws JsonProcessingException {
    return event.metadataJson() != null
        ? event.metadataJson()
        : encrypted(event.envelope().metadata(), event.subject("metadata"), shownStream);
  }

  /**
   * A snapshot state as stored: checked with the plaintext of its {@code @Encrypted} fields left
   * out, then, if it has such a field, written again, encrypting.
   *
   * @param state the state
   * @param shownStream the stream, already sanitized for a message
   * @return the state's JSON
   * @throws UnstorableValueException if the state breaks a rule
   * @throws JsonProcessingException if the state cannot be serialized
   */
  public String snapshotJson(AggregateState state, String shownStream)
      throws JsonProcessingException {
    Written checked = write(state, true);
    checked.require("The snapshot state", shownStream);
    return checked.storedJson() != null
        ? checked.storedJson()
        : encrypted(state, "The snapshot state", shownStream);
  }

  /**
   * A saga's state as stored: written once, encrypting, and checked as it is written. The plaintext
   * of an {@code @Encrypted} field is not checked, as the ciphertext is what a store holds.
   *
   * @param state the state
   * @return the state's JSON
   * @throws JsonProcessingException if the state breaks a rule or cannot be serialized: to the saga
   *     runner both are a mapping failure, which no retry changes
   */
  public String sagaStateJson(SagaState state) throws JsonProcessingException {
    Written written = write(state, false);
    if (written.refusal() != null) {
      throw new JsonMappingException(null, written.refusal());
    }
    return written.json();
  }

  private String encrypted(Object value, String what, String shownStream)
      throws JsonProcessingException {
    Written written = write(value, false);
    written.require(what, shownStream);
    return written.json();
  }

  // ── Text written elsewhere ────────────────────────────────────────────────────────────────────

  /**
   * Why {@code json}, text already serialized with this mapper (a dead-lettered command), breaks a
   * rule, or {@code null} when it meets them all.
   *
   * @param json the text
   * @return the refusal, without the value, or {@code null}
   */
  public String refusal(String json) {
    return textRefusal(json, reads);
  }

  /**
   * Why {@code json}, text no mapper is known to read back (a payload handed to a dead-letter
   * queue), breaks a {@code jsonb} rule, or {@code null} when it meets them all.
   *
   * @param json the text
   * @return the refusal, without the value, or {@code null}
   */
  public static String jsonbRefusal(String json) {
    return textRefusal(json, null);
  }

  /**
   * Whether {@code text} is one JSON document, storable or not: a test double that takes any text
   * asks it before it asks for the rules.
   *
   * @param text the text
   * @return whether it parses as one document
   */
  public static boolean isJson(String text) {
    try (JsonParser parser = UNBOUNDED.createParser(text)) {
      int documents = 0;
      while (parser.nextToken() != null) {
        if (parser.getParsingContext().inRoot()) {
          documents++; // a scalar at the root, or the end of an object or an array there
        }
      }
      return documents == 1;
    } catch (IOException _) {
      return false;
    }
  }

  /**
   * Why PostgreSQL's {@code jsonb} refuses the surrogate escapes of {@code json}, or {@code null}
   * when each is half of an escaped pair. A mapper that escapes non-ASCII text and a serializer
   * that writes raw text can write such an escape. A text column would keep it, and it reads back
   * as a string no id type accepts.
   *
   * <p>The rule is one of the text: parsed, the escape and the character are the same string. Text
   * without a {@code \\u} costs one search.
   *
   * @param json a JSON document
   * @return the refusal with the place of the string, without its value, or {@code null}
   */
  public static String escapeRefusal(String json) {
    if (json.indexOf("\\u") < 0 || !holdsEscapedHalf(json)) {
      return null;
    }
    try (JsonParser parser = UNBOUNDED.createParser(json)) {
      for (JsonToken token = parser.nextToken(); token != null; token = parser.nextToken()) {
        if ((token == JsonToken.FIELD_NAME || token == JsonToken.VALUE_STRING)
            && holdsHalf(parser.getText())) {
          boolean name = token == JsonToken.FIELD_NAME;
          return at(
                  name ? "property name" : "string",
                  place(parser.getParsingContext(), depth -> false, false, !name))
              + " "
              + ESCAPED_HALF;
        }
      }
    } catch (IOException _) {
      return NOT_JSON;
    }
    return "the text " + ESCAPED_HALF;
  }

  /** Whether a surrogate escape of {@code json} is not half of an escaped pair. */
  private static boolean holdsEscapedHalf(String json) {
    int i = json.indexOf('\\');
    while (i >= 0) {
      int unit = escapedUnit(json, i);
      if (unit < 0) {
        // Another escape: its second character, a backslash too, starts none.
        i = json.indexOf('\\', i + 2);
      } else if (!Character.isSurrogate((char) unit)) {
        i = json.indexOf('\\', i + 6);
      } else if (Character.isHighSurrogate((char) unit)
          && Character.isLowSurrogate((char) Math.max(0, escapedUnit(json, i + 6)))) {
        i = json.indexOf('\\', i + 12);
      } else {
        return true;
      }
    }
    return false;
  }

  /** The UTF-16 unit of the unicode escape that starts at {@code at}, or -1 if none does. */
  private static int escapedUnit(String json, int at) {
    if (at + 6 > json.length() || json.charAt(at) != '\\' || json.charAt(at + 1) != 'u') {
      return -1;
    }
    int unit = 0;
    for (int i = at + 2; i < at + 6; i++) {
      int digit = Character.digit(json.charAt(i), 16);
      if (digit < 0) {
        return -1;
      }
      unit = unit << 4 | digit;
    }
    return unit;
  }

  private static boolean holdsHalf(String text) {
    return text.codePoints()
        .anyMatch(c -> c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE);
  }

  /**
   * Refuses outbox entries a backend cannot store: a payload that is not JSON or breaks a {@code
   * jsonb} rule, and a payload type holding U+0000. The relay sends the payload as text and does
   * not parse it, so no limit of a mapper applies.
   *
   * @param entries the entries of an append
   * @throws UnstorableValueException naming the first refused entry
   */
  public static void requireStorable(List<OutboxEntry> entries) {
    for (OutboxEntry entry : entries) {
      String reason =
          entry.payloadType().indexOf('\0') >= 0
              ? "its payload type " + NUL
              : textRefusal(entry.payload(), null);
      if (reason != null) {
        throw new UnstorableValueException(
            "Outbox entry "
                + LogSanitizer.sanitizeForLog(entry.id().value())
                + " cannot be stored: "
                + reason
                + ". Nothing was stored");
      }
    }
  }

  // ── The jsonb number rules ────────────────────────────────────────────────────────────────────

  /**
   * Whether the JSON number {@code number} has a written exponent PostgreSQL's {@code numeric}
   * refuses: one whose magnitude exceeds {@value #NUMERIC_EXPONENT}, whatever the digits. Reads the
   * text only, so an exponent beyond Java's {@code int} range throws nothing.
   *
   * @param number a JSON number
   * @return whether {@code numeric} refuses its exponent
   */
  public static boolean exponentBeyondNumeric(String number) {
    int marker = Math.max(number.indexOf('e'), number.indexOf('E'));
    if (marker < 0) {
      return false;
    }
    int start = marker + 1;
    if (number.charAt(start) == '+' || number.charAt(start) == '-') {
      start++;
    }
    while (start < number.length() - 1 && number.charAt(start) == '0') {
      start++;
    }
    String digits = number.substring(start);
    return digits.length() > 10 || Long.parseLong(digits) > NUMERIC_EXPONENT;
  }

  /**
   * Whether {@code value} has more digits than PostgreSQL's {@code numeric} stores: more than
   * {@value #NUMERIC_FRACTION_DIGITS} after the decimal point (also for a zero), or, when it is not
   * zero, more than {@value #NUMERIC_INTEGER_DIGITS} before it.
   *
   * @param value the number
   * @return whether {@code numeric} overflows
   */
  public static boolean overflowsNumeric(BigDecimal value) {
    return value.scale() > NUMERIC_FRACTION_DIGITS
        || (value.signum() != 0
            && (long) value.precision() - value.scale() > NUMERIC_INTEGER_DIGITS);
  }

  /**
   * Whether {@code value} has more than {@value #NUMERIC_INTEGER_DIGITS} digits.
   *
   * @param value the number
   * @return whether {@code numeric} overflows
   */
  public static boolean overflowsNumeric(BigInteger value) {
    return digits(value) > NUMERIC_INTEGER_DIGITS;
  }

  /** The decimal digits of {@code value}, without its sign. */
  private static long digits(BigInteger value) {
    // bitLength * log10(2) bounds the digits from below and above within one: compute the exact
    // count only near a limit.
    long estimate = (long) (value.bitLength() * 0.30102999566398120) + 1;
    if (estimate < 900) {
      return estimate;
    }
    return value.abs().toString().length();
  }

  /**
   * Why {@code value}, written as a JSON number, breaks a rule, or {@code null}. {@code
   * writtenPlain} is whether the generator writes it in plain notation ({@code
   * WRITE_BIGDECIMAL_AS_PLAIN}); otherwise it writes {@link BigDecimal#toString()}, which has an
   * exponent for a negative scale or a small value. {@code reads} is {@code null} when no mapper
   * reads the value back.
   */
  static String decimalRefusal(
      BigDecimal value, boolean writtenPlain, StreamReadConstraints reads) {
    int scale = value.scale();
    int precision = value.precision();
    long adjusted = (long) precision - 1 - scale;
    boolean exponent = !writtenPlain && (scale < 0 || adjusted < -6);
    if (exponent && Math.abs(adjusted) > NUMERIC_EXPONENT) {
      return EXPONENT;
    }
    if (overflowsNumeric(value)) {
      return DIGITS;
    }
    if (reads == null) {
      return null;
    }
    long plain = plainDigits(value);
    long written = exponent ? precision + decimalDigits(Math.abs(adjusted)) : plain;
    return readBackRefusal(Math.max(plain, written), reads);
  }

  /**
   * The digits of {@code value} in plain notation, as PostgreSQL prints a {@code numeric}: at least
   * one before the decimal point, and as many after it as its scale.
   */
  private static long plainDigits(BigDecimal value) {
    long integerDigits =
        value.signum() == 0 ? 1 : Math.max(1, (long) value.precision() - value.scale());
    return integerDigits + Math.max(0, value.scale());
  }

  private static int decimalDigits(long value) {
    return Long.toString(value).length();
  }

  private static String readBackRefusal(long digits, StreamReadConstraints reads) {
    if (digits > reads.getMaxNumberLength()) {
      return "has "
          + digits
          + " digits as it is read back, more than the "
          + reads.getMaxNumberLength()
          + " the store's ObjectMapper reads (StreamReadConstraints.maxNumberLength)";
    }
    return null;
  }

  /**
   * Why the JSON number text {@code number} breaks a rule, or {@code null}; {@code reads} is {@code
   * null} when no mapper reads it back.
   */
  static String numberTextRefusal(String number, StreamReadConstraints reads) {
    if (!isJsonNumber(number)) {
      return NOT_A_NUMBER;
    }
    if (exponentBeyondNumeric(number)) {
      return EXPONENT;
    }
    BigDecimal value;
    try {
      value = new BigDecimal(number);
    } catch (NumberFormatException _) {
      // A scale beyond int: far beyond numeric's digits.
      return DIGITS;
    }
    if (overflowsNumeric(value)) {
      return DIGITS;
    }
    if (reads == null) {
      return null;
    }
    long written = 0;
    for (int i = 0; i < number.length(); i++) {
      char c = number.charAt(i);
      if (c >= '0' && c <= '9') {
        written++;
      }
    }
    return readBackRefusal(Math.max(plainDigits(value), written), reads);
  }

  /** Whether {@code text} is a number by the JSON grammar. */
  private static boolean isJsonNumber(String text) {
    int i = 0;
    int n = text.length();
    if (i < n && text.charAt(i) == '-') {
      i++;
    }
    if (i >= n) {
      return false;
    }
    if (text.charAt(i) == '0') {
      i++;
    } else if (text.charAt(i) >= '1' && text.charAt(i) <= '9') {
      while (i < n && isDigit(text.charAt(i))) {
        i++;
      }
    } else {
      return false;
    }
    if (i < n && text.charAt(i) == '.') {
      int start = ++i;
      while (i < n && isDigit(text.charAt(i))) {
        i++;
      }
      if (i == start) {
        return false;
      }
    }
    if (i < n && (text.charAt(i) == 'e' || text.charAt(i) == 'E')) {
      i++;
      if (i < n && (text.charAt(i) == '+' || text.charAt(i) == '-')) {
        i++;
      }
      int start = i;
      while (i < n && isDigit(text.charAt(i))) {
        i++;
      }
      if (i == start) {
        return false;
      }
    }
    return i == n;
  }

  private static boolean isDigit(char c) {
    return c >= '0' && c <= '9';
  }

  // ── The other rules ───────────────────────────────────────────────────────────────────────────

  private static String stringRefusal(String text, StreamReadConstraints reads) {
    if (text.indexOf('\0') >= 0) {
      return NUL;
    }
    if (reads != null && text.length() > reads.getMaxStringLength()) {
      return lengthRefusal(text.length(), reads.getMaxStringLength(), "maxStringLength");
    }
    return null;
  }

  /** The characters of {@code length} bytes as Base64 text, line feeds included. */
  static long base64Length(Base64Variant variant, int length) {
    long fullGroups = length / 3;
    int rest = length % 3;
    long characters = fullGroups * 4;
    if (rest > 0) {
      characters += variant.usesPadding() ? 4 : rest + 1;
    }
    long groupsPerLine = Math.max(1, variant.getMaxLineLength() >> 2);
    return characters + fullGroups / groupsPerLine;
  }

  private static String nameRefusal(String name, StreamReadConstraints reads) {
    if (name.indexOf('\0') >= 0) {
      return NUL;
    }
    if (reads != null && name.length() > reads.getMaxNameLength()) {
      return lengthRefusal(name.length(), reads.getMaxNameLength(), "maxNameLength");
    }
    return null;
  }

  private static String encryptedLengthRefusal(long maxStoredLength, int max) {
    return "is encrypted, and its ciphertext is stored as up to "
        + maxStoredLength
        + " characters, more than the "
        + max
        + " the store's ObjectMapper reads (StreamReadConstraints.maxStringLength)";
  }

  private static String lengthRefusal(long length, int max, String constraint) {
    return "is "
        + length
        + " characters long, more than the "
        + max
        + " the store's ObjectMapper reads (StreamReadConstraints."
        + constraint
        + ")";
  }

  private static String depthRefusal(int depth, int max) {
    return "nests "
        + depth
        + " levels deep, more than the "
        + max
        + " the store's ObjectMapper reads (StreamReadConstraints.maxNestingDepth)";
  }

  /** {@code what} at {@code place}, for a message: the place shortened. */
  private static String at(String what, String place) {
    if (place.isEmpty()) {
      return "the " + what + " at the root";
    }
    String shown =
        place.length() > MAX_SHOWN_POINTER ? place.substring(0, MAX_SHOWN_POINTER) + "..." : place;
    return "the " + what + " at " + shown;
  }

  /**
   * The place of a value in structural terms, as a JSON Pointer that carries no data of the
   * value's: an array element is named by its index, an object member by its name only where {@code
   * declared} says the name is a property its class declares (a record component, a bean property),
   * and by {@code *} where it is data (a map key, a tree's field, any name of text parsed here).
   * {@code innermost} is the context the value is written or read in; {@code nextIndex} counts the
   * element an array context has not counted yet; {@code withName} is {@code false} for a refused
   * name, which is left out.
   */
  private static String place(
      JsonStreamContext innermost, IntPredicate declared, boolean nextIndex, boolean withName) {
    List<String> segments = new ArrayList<>();
    for (JsonStreamContext context = innermost;
        context != null && !context.inRoot();
        context = context.getParent()) {
      boolean isInnermost = context == innermost;
      if (context.inArray()) {
        segments.add(
            String.valueOf(context.getCurrentIndex() + (isInnermost && nextIndex ? 1 : 0)));
      } else if (!isInnermost || withName) {
        String name = context.getCurrentName();
        segments.add(
            name != null && declared.test(context.getNestingDepth())
                ? LogSanitizer.sanitizeForLog(name).replace("~", "~0").replace("/", "~1")
                : "*");
      }
    }
    StringBuilder pointer = new StringBuilder();
    for (int i = segments.size() - 1; i >= 0; i--) {
      pointer.append('/').append(segments.get(i));
    }
    return pointer.toString();
  }

  /**
   * Why the JSON text {@code json} breaks a rule, or {@code null}: parsed once, every token
   * checked; {@code reads} is {@code null} when no mapper reads it back.
   */
  private static String textRefusal(String json, StreamReadConstraints reads) {
    try (JsonParser parser = UNBOUNDED.createParser(json)) {
      int rootValues = 0;
      for (JsonToken token = parser.nextToken(); token != null; token = parser.nextToken()) {
        JsonStreamContext context = parser.getParsingContext();
        if ((token.isScalarValue() || token.isStructStart())
            && (context.inRoot() || (token.isStructStart() && context.getParent().inRoot()))
            && ++rootValues > 1) {
          return NOT_JSON;
        }
        String reason = tokenRefusal(parser, token, reads);
        if (reason != null) {
          return reason;
        }
      }
      return rootValues == 0 ? NOT_JSON : escapeRefusal(json);
    } catch (IOException _) {
      return NOT_JSON;
    }
  }

  private static String tokenRefusal(
      JsonParser parser, JsonToken token, StreamReadConstraints reads) throws IOException {
    String reason =
        switch (token) {
          case FIELD_NAME -> nameRefusal(parser.currentName(), reads);
          case VALUE_STRING -> stringRefusal(parser.getText(), reads);
          case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> numberTextRefusal(parser.getText(), reads);
          case START_OBJECT, START_ARRAY -> {
            int depth = parser.getParsingContext().getNestingDepth();
            yield reads != null && depth > reads.getMaxNestingDepth()
                ? depthRefusal(depth, reads.getMaxNestingDepth())
                : null;
          }
          default -> null;
        };
    if (reason == null) {
      return null;
    }
    String what =
        switch (token) {
          case FIELD_NAME -> "property name";
          case VALUE_STRING -> "string";
          case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> "number";
          default -> "value";
        };
    // The place is computed for a refusal only; no name of parsed text is shown (it is data).
    JsonStreamContext context = parser.getParsingContext();
    String where =
        token.isStructStart()
            ? place(context.getParent(), depth -> false, false, true)
            : place(context, depth -> false, false, token != JsonToken.FIELD_NAME);
    return at(what, where) + " " + reason;
  }

  // ── The checked write ─────────────────────────────────────────────────────────────────────────

  /**
   * What one checked write produced: the text, the first rule it broke, and whether an
   * {@code @Encrypted} field was left out, so the text is not the one to store.
   */
  private record Written(String json, String refusal, boolean encryptedLeftOut) {

    /** The text to store, or {@code null} when the value is written again, encrypting. */
    String storedJson() {
      return encryptedLeftOut ? null : json;
    }

    void require(String what, String shownStream) {
      if (refusal != null) {
        throw new UnstorableValueException(
            what
                + " for stream '"
                + shownStream
                + "' cannot be stored: "
                + refusal
                + ". Nothing was stored");
      }
    }
  }

  /**
   * Writes {@code value} as the mapper's {@code writeValueAsString} does, through a {@link
   * Checker}; in the check pass ({@code checkPass}) with the plaintext of every {@code @Encrypted}
   * field checked and left out instead of encrypted.
   */
  private Written write(Object value, boolean checkPass) throws JsonProcessingException {
    BufferRecycler recycler = mapper.getFactory()._getBufferRecycler();
    try {
      SegmentedStringWriter out = new SegmentedStringWriter(recycler);
      Checker checker;
      try {
        checker = new Checker(mapper.getFactory().createGenerator(out), reads);
      } catch (IOException e) {
        throw JsonMappingException.fromUnexpectedIOE(e);
      }
      try {
        ObjectWriter through =
            checkPass ? writer.withAttribute(PlaintextCheck.class, checker) : writer;
        checker.nested = through;
        through.writeValue(checker, value);
        checker.close();
      } catch (IOException | RuntimeException e) {
        closeQuietly(checker);
        String refusal = checker.refusal != null ? checker.refusal : writeLimitRefusal(e);
        if (refusal != null) {
          // The value broke a rule before the write failed: the refusal is the caller's error.
          return new Written(null, refusal, false);
        }
        if (e instanceof JsonProcessingException processing) {
          throw processing;
        }
        if (e instanceof IOException io) {
          throw JsonMappingException.fromUnexpectedIOE(io);
        }
        throw (RuntimeException) e;
      }
      String json;
      try {
        json = out.getAndClear();
      } catch (IOException e) {
        throw JsonMappingException.fromUnexpectedIOE(e);
      }
      String refusal = checker.refusal;
      if (refusal == null && checker.rawWritten) {
        refusal = textRefusal(json, reads);
      } else if (refusal == null) {
        refusal = escapeRefusal(json);
      }
      return new Written(json, refusal, checker.encryptedLeftOut);
    } finally {
      recycler.releaseToPool();
    }
  }

  /** A limit of the mapper's own write constraints the value broke, as a refusal; else null. */
  private static String writeLimitRefusal(Exception e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof StreamConstraintsException limit) {
        return "the value breaks a limit of the store's ObjectMapper ("
            + limit.getOriginalMessage()
            + ")";
      }
    }
    return null;
  }

  private static void closeQuietly(JsonGenerator generator) {
    try {
      generator.close();
    } catch (IOException | RuntimeException _) {
      // The write already failed; its exception is the one reported.
    }
  }

  /**
   * The generator a checked write goes through: it applies the rules to every name and value a
   * serializer hands it, before the underlying generator writes it, and records the first rule
   * broken. A refused value is written as {@code null}, so the write runs to its end and the text
   * is thrown away. Every method of {@link JsonGeneratorDelegate} that would hand a name or a value
   * to the underlying generator unchecked is overridden here (the test of this class pins that);
   * the convenience methods of {@link JsonGenerator} call these. A value a serializer hands on
   * whole ({@link #writeObject}, {@link #writeTree}) is written through the write's own writer
   * ({@link #nested}), so it is checked as part of this write. Text a serializer writes raw is not
   * checked here: {@link #rawWritten} has the whole text parsed after the write.
   *
   * <p>A refusal names the place of the value structurally ({@link StorableJson#place}): no map
   * key, no tree field name and no refused name is shown, as they are data.
   *
   * <p>In the check pass it is also the {@link PlaintextCheck} the crypto module calls in place of
   * encrypting a field.
   */
  static final class Checker extends JsonGeneratorDelegate implements PlaintextCheck {

    private final StreamReadConstraints reads;

    /** The first rule broken, with where; {@code null} while none is. */
    String refusal;

    /** Whether an {@code @Encrypted} field was left out (the check pass). */
    boolean encryptedLeftOut;

    /** Whether a serializer wrote text raw, which only a parse can check. */
    boolean rawWritten;

    /**
     * The writer of this write, which carries the check pass's attribute: a value a serializer
     * hands to {@link #writeObject} or {@link #writeTree} is written through it, so it is checked,
     * and encrypted only when the write encrypts.
     */
    ObjectWriter nested;

    /**
     * The nesting depths whose current member name is one its class declares ({@link
     * #writeFieldName(SerializableString)}), so a message may show it; a name written as a {@code
     * String} (a map key, a tree's field) is data and is not shown.
     */
    private final BitSet declaredNames = new BitSet();

    Checker(JsonGenerator delegate, StreamReadConstraints reads) {
      super(delegate, false);
      this.reads = reads;
    }

    // ── Where ──

    /** The place of the value the generator writes next. */
    private String nextValuePlace() {
      return place(delegate.getOutputContext(), declaredNames::get, true, true);
    }

    /**
     * Records {@code reason} for the next value; {@code true} when the value is refused. The place
     * is computed only for a refusal: building a JSON Pointer costs more than all the checks.
     */
    private boolean refused(String what, String reason) {
      if (reason == null) {
        return false;
      }
      record(what, nextValuePlace(), reason);
      return true;
    }

    private void record(String what, String place, String reason) {
      if (refusal == null) {
        refusal = at(what, place) + " " + reason;
      }
    }

    // ── Names ──

    @Override
    public void writeFieldName(String name) throws IOException {
      delegate.writeFieldName(name);
      named(false, nameRefusal(name, reads));
    }

    @Override
    public void writeFieldName(SerializableString name) throws IOException {
      delegate.writeFieldName(name);
      named(true, nameRefusal(name.getValue(), reads));
    }

    /**
     * Records whether the name just written is declared and, for a refused name, the refusal at the
     * place of its object: the refused name itself is never shown.
     */
    private void named(boolean declared, String reason) {
      JsonStreamContext context = delegate.getOutputContext();
      declaredNames.set(context.getNestingDepth(), declared);
      if (reason != null) {
        record("property name", place(context, declaredNames::get, false, false), reason);
      }
    }

    // ── Containers ──

    private void requireDepth() {
      JsonStreamContext context = delegate.getOutputContext();
      int depth = context.getNestingDepth();
      if (depth > reads.getMaxNestingDepth()) {
        record(
            "value",
            place(context.getParent(), declaredNames::get, false, true),
            depthRefusal(depth, reads.getMaxNestingDepth()));
      }
    }

    @Override
    public void writeStartArray() throws IOException {
      delegate.writeStartArray();
      requireDepth();
    }

    @Override
    @SuppressWarnings("deprecation")
    public void writeStartArray(int size) throws IOException {
      delegate.writeStartArray(size);
      requireDepth();
    }

    @Override
    public void writeStartArray(Object forValue) throws IOException {
      delegate.writeStartArray(forValue);
      requireDepth();
    }

    @Override
    public void writeStartArray(Object forValue, int size) throws IOException {
      delegate.writeStartArray(forValue, size);
      requireDepth();
    }

    @Override
    public void writeStartObject() throws IOException {
      delegate.writeStartObject();
      requireDepth();
    }

    @Override
    public void writeStartObject(Object forValue) throws IOException {
      delegate.writeStartObject(forValue);
      requireDepth();
    }

    @Override
    public void writeStartObject(Object forValue, int size) throws IOException {
      delegate.writeStartObject(forValue, size);
      requireDepth();
    }

    @Override
    public void writeArray(int[] array, int offset, int length) throws IOException {
      writeStartArray(array, length);
      for (int i = offset; i < offset + length; i++) {
        writeNumber(array[i]);
      }
      writeEndArray();
    }

    @Override
    public void writeArray(long[] array, int offset, int length) throws IOException {
      writeStartArray(array, length);
      for (int i = offset; i < offset + length; i++) {
        writeNumber(array[i]);
      }
      writeEndArray();
    }

    @Override
    public void writeArray(double[] array, int offset, int length) throws IOException {
      writeStartArray(array, length);
      for (int i = offset; i < offset + length; i++) {
        writeNumber(array[i]);
      }
      writeEndArray();
    }

    @Override
    public void writeArray(String[] array, int offset, int length) throws IOException {
      writeStartArray(array, length);
      for (int i = offset; i < offset + length; i++) {
        writeString(array[i]);
      }
      writeEndArray();
    }

    // ── Strings ──

    @Override
    public void writeString(String text) throws IOException {
      if (text != null && refused("string", stringRefusal(text, reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeString(text);
    }

    @Override
    public void writeString(char[] text, int offset, int len) throws IOException {
      if (refused("string", stringRefusal(new String(text, offset, len), reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeString(text, offset, len);
    }

    @Override
    public void writeString(SerializableString text) throws IOException {
      if (refused("string", stringRefusal(text.getValue(), reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeString(text);
    }

    @Override
    public void writeString(Reader reader, int len) throws IOException {
      rawWritten = true;
      delegate.writeString(reader, len);
    }

    @Override
    public void writeRawUTF8String(byte[] text, int offset, int length) throws IOException {
      rawWritten = true;
      delegate.writeRawUTF8String(text, offset, length);
    }

    @Override
    public void writeUTF8String(byte[] text, int offset, int length) throws IOException {
      rawWritten = true;
      delegate.writeUTF8String(text, offset, length);
    }

    // ── Binary values ──

    @Override
    public void writeBinary(Base64Variant variant, byte[] data, int offset, int length)
        throws IOException {
      long characters = base64Length(variant, length);
      if (characters > reads.getMaxStringLength()
          && refused(
              "Base64 text of a binary value",
              lengthRefusal(characters, reads.getMaxStringLength(), "maxStringLength"))) {
        delegate.writeNull();
        return;
      }
      delegate.writeBinary(variant, data, offset, length);
    }

    /** The length of a stream is known once it is written: the text is checked after the write. */
    @Override
    public int writeBinary(Base64Variant variant, InputStream data, int dataLength)
        throws IOException {
      rawWritten = true;
      return delegate.writeBinary(variant, data, dataLength);
    }

    // ── Raw text ──

    @Override
    public void writeRaw(String text) throws IOException {
      rawWritten = true;
      delegate.writeRaw(text);
    }

    @Override
    public void writeRaw(String text, int offset, int len) throws IOException {
      rawWritten = true;
      delegate.writeRaw(text, offset, len);
    }

    @Override
    public void writeRaw(SerializableString raw) throws IOException {
      rawWritten = true;
      delegate.writeRaw(raw);
    }

    @Override
    public void writeRaw(char[] text, int offset, int len) throws IOException {
      rawWritten = true;
      delegate.writeRaw(text, offset, len);
    }

    @Override
    public void writeRaw(char c) throws IOException {
      rawWritten = true;
      delegate.writeRaw(c);
    }

    @Override
    public void writeRawValue(String text) throws IOException {
      rawWritten = true;
      delegate.writeRawValue(text);
    }

    @Override
    public void writeRawValue(String text, int offset, int len) throws IOException {
      rawWritten = true;
      delegate.writeRawValue(text, offset, len);
    }

    @Override
    public void writeRawValue(char[] text, int offset, int len) throws IOException {
      rawWritten = true;
      delegate.writeRawValue(text, offset, len);
    }

    @Override
    public void writeEmbeddedObject(Object object) throws IOException {
      rawWritten = true;
      delegate.writeEmbeddedObject(object);
    }

    // ── Numbers ──

    /** Whether the underlying generator writes numbers as strings. */
    @SuppressWarnings("deprecation")
    private boolean numbersAsStrings() {
      return delegate.isEnabled(JsonWriteFeature.WRITE_NUMBERS_AS_STRINGS.mappedFeature());
    }

    @Override
    public void writeNumber(BigInteger v) throws IOException {
      if (v != null && !numbersAsStrings()) {
        long digits = digits(v);
        String reason = digits > NUMERIC_INTEGER_DIGITS ? DIGITS : readBackRefusal(digits, reads);
        if (refused("number", reason)) {
          delegate.writeNull();
          return;
        }
      }
      delegate.writeNumber(v);
    }

    @Override
    @SuppressWarnings("deprecation")
    public void writeNumber(BigDecimal v) throws IOException {
      if (v != null && !numbersAsStrings()) {
        boolean plain = delegate.isEnabled(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN);
        if (refused("number", decimalRefusal(v, plain, reads))) {
          delegate.writeNull();
          return;
        }
      }
      delegate.writeNumber(v);
    }

    @Override
    public void writeNumber(double v) throws IOException {
      if (refused("number", floatingRefusal(Double.isFinite(v), () -> Double.toString(v)))) {
        delegate.writeNull();
        return;
      }
      delegate.writeNumber(v);
    }

    @Override
    public void writeNumber(float v) throws IOException {
      if (refused("number", floatingRefusal(Float.isFinite(v), () -> Float.toString(v)))) {
        delegate.writeNull();
        return;
      }
      delegate.writeNumber(v);
    }

    /**
     * A finite double fits {@code numeric} and reads back in at most 330 digits in plain notation
     * ({@code 4.9E-324}); only a mapper that reads fewer is asked about its exact digits.
     */
    @SuppressWarnings("deprecation")
    private String floatingRefusal(boolean finite, Supplier<String> text) {
      if (numbersAsStrings()) {
        return null;
      }
      if (!finite) {
        return delegate.isEnabled(JsonWriteFeature.WRITE_NAN_AS_STRINGS.mappedFeature())
            ? null
            : NOT_FINITE;
      }
      if (reads.getMaxNumberLength() >= 330) {
        return null;
      }
      return decimalRefusal(new BigDecimal(text.get()), false, reads);
    }

    @Override
    public void writeNumber(String encodedValue) throws IOException {
      if (encodedValue != null
          && !numbersAsStrings()
          && refused("number", numberTextRefusal(encodedValue, reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeNumber(encodedValue);
    }

    @Override
    public void writeNumber(char[] encodedValueBuffer, int offset, int length) throws IOException {
      if (!numbersAsStrings()
          && refused(
              "number", numberTextRefusal(new String(encodedValueBuffer, offset, length), reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeNumber(encodedValueBuffer, offset, length);
    }

    // ── Ids ──

    @Override
    public void writeObjectId(Object id) throws IOException {
      if (id instanceof String text && refused("string", stringRefusal(text, reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeObjectId(id);
    }

    @Override
    public void writeObjectRef(Object id) throws IOException {
      if (id instanceof String text && refused("string", stringRefusal(text, reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeObjectRef(id);
    }

    @Override
    public void writeTypeId(Object id) throws IOException {
      if (id instanceof String text && refused("string", stringRefusal(text, reads))) {
        delegate.writeNull();
        return;
      }
      delegate.writeTypeId(id);
    }

    // ── The check pass ──

    /**
     * Checks the plaintext of an {@code @Encrypted} field against the string rules, and the most
     * characters its stored text takes, the ciphertext as Base64, against {@code maxStringLength},
     * at the place of {@code gen} (the generator the crypto module writes to, possibly a buffer of
     * this one), and writes an empty string in its place; the write is not the one to store.
     */
    @Override
    public void encryptedValue(JsonGenerator gen, String plaintext, long maxStoredLength)
        throws IOException {
      encryptedLeftOut = true;
      String reason = stringRefusal(plaintext, reads);
      if (reason == null && reads != null && maxStoredLength > reads.getMaxStringLength()) {
        reason = encryptedLengthRefusal(maxStoredLength, reads.getMaxStringLength());
      }
      if (reason != null) {
        recordEncrypted(gen, reason);
      }
      gen.writeString("");
    }

    @Override
    public void refusedSubject(JsonGenerator gen, String reason) throws IOException {
      encryptedLeftOut = true;
      recordEncrypted(gen, "cannot be encrypted: " + reason);
      gen.writeString("");
    }

    private void recordEncrypted(JsonGenerator gen, String reason) {
      // The crypto module writes the field's declared name; inside a buffer of this generator the
      // names are not known to be declared.
      IntPredicate declared = gen == this ? declaredNames::get : depth -> false;
      record("string", place(gen.getOutputContext(), declared, false, true), reason);
    }

    // ── Values a serializer hands on whole ──

    @Override
    public void writeObject(Object pojo) throws IOException {
      if (pojo == null) {
        writeNull();
        return;
      }
      nested.writeValue(this, pojo);
    }

    @Override
    public void writePOJO(Object pojo) throws IOException {
      writeObject(pojo);
    }

    @Override
    public void writeTree(TreeNode tree) throws IOException {
      if (tree == null) {
        writeNull();
        return;
      }
      nested.writeValue(this, tree);
    }
  }
}
