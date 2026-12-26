package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.annotation.JsonRawValue;
import com.fasterxml.jackson.core.Base64Variant;
import com.fasterxml.jackson.core.Base64Variants;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamWriteConstraints;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.core.util.JsonGeneratorDelegate;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.Version;
import org.streamrune.crypto.CryptoShreddingModule;
import org.streamrune.runtime.jdbc.StorableJson.CheckedEvent;
import org.streamrune.test.InMemoryCryptoEngine;

class StorableJsonTest {

  private static final StreamId STREAM =
      StreamId.of(new AggregateType("Account"), new AggregateId("a-1"));
  private static final String SHOWN = "Account:a-1";

  /** An event with any value. */
  public record Valued(Object value) implements DomainEvent {}

  /** An event with a text. */
  public record Named(String name) implements DomainEvent {}

  /** An event with an encrypted text. */
  public record Secret(String subject, @Encrypted(subjectId = "subject") String value)
      implements DomainEvent {}

  /** A state with any value. */
  public record ValuedState(Object value) implements AggregateState {}

  /** An event whose JSON a serializer writes raw. */
  public record Raw(@JsonRawValue String json) implements DomainEvent {}

  /** An event whose number a serializer writes as text. */
  public record Encoded(@JsonSerialize(using = AsNumberText.class) String number)
      implements DomainEvent {}

  /** Writes a string through {@link JsonGenerator#writeNumber(String)}. */
  public static final class AsNumberText extends JsonSerializer<String> {
    @Override
    public void serialize(String value, JsonGenerator gen, SerializerProvider provider)
        throws IOException {
      gen.writeNumber(value);
    }
  }

  /** An event whose value a serializer writes through {@link JsonGenerator#writeObject}. */
  public record ViaWriteObject(@JsonSerialize(using = ThroughWriteObject.class) Object value)
      implements DomainEvent {}

  /** Writes a value through {@link JsonGenerator#writeObject}. */
  public static final class ThroughWriteObject extends JsonSerializer<Object> {
    @Override
    public void serialize(Object value, JsonGenerator gen, SerializerProvider provider)
        throws IOException {
      gen.writeObject(value);
    }
  }

  private static final ObjectMapper MAPPER = mapper(JsonFactory.builder().build());

  private static ObjectMapper mapper(JsonFactory factory) {
    return JsonMapper.builder(factory).addModule(new JavaTimeModule()).build();
  }

  /** A mapper whose reader takes numbers of any length. */
  private static ObjectMapper unboundedNumbers() {
    return mapper(
        JsonFactory.builder()
            .streamReadConstraints(
                StreamReadConstraints.builder().maxNumberLength(Integer.MAX_VALUE).build())
            .build());
  }

  private static EventEnvelope envelope(DomainEvent event) {
    return new EventEnvelope(
        GlobalOffset.of(1),
        STREAM,
        new Version(1),
        EventType.of(event.getClass().getSimpleName()),
        event,
        new EventMetadata(
            EventId.of("e-1"),
            CommandId.of("c-1"),
            null,
            CorrelationId.of("k-1"),
            null,
            null,
            Instant.parse("2026-12-09T10:00:00Z")));
  }

  private static String refusalOf(ObjectMapper mapper, DomainEvent event) {
    try {
      new StorableJson(mapper).checkEvents(SHOWN, List.of(envelope(event)));
      return null;
    } catch (UnstorableValueException e) {
      return e.getMessage();
    } catch (JsonProcessingException e) {
      throw new AssertionError(e);
    }
  }

  private static String refusalOf(DomainEvent event) {
    return refusalOf(MAPPER, event);
  }

  private static String payloadOf(ObjectMapper mapper, DomainEvent event) throws Exception {
    StorableJson storable = new StorableJson(mapper);
    CheckedEvent checked = storable.checkEvents(SHOWN, List.of(envelope(event))).getFirst();
    return storable.payloadJson(checked, SHOWN);
  }

  // ── U+0000 ──────────────────────────────────────────────────────────────────────────────────

  @Test
  void aNulInAStringIsRefusedAsInvalidInput_namingWhereNotWhat() {
    var refused =
        assertThrows(
            UnstorableValueException.class,
            () ->
                new StorableJson(MAPPER).checkEvents(SHOWN, List.of(envelope(new Named("x\0y")))));

    assertThat(refused)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "The payload of event 1 of 1 for stream 'Account:a-1' cannot be stored: the string at /name holds"
                + " U+0000, which PostgreSQL's jsonb cannot store. Nothing was stored")
        .hasNoCause();
  }

  @Test
  void aNulIsFoundWhereverItIs() {
    Map<String, Object> nested = new LinkedHashMap<>();
    nested.put("ok", List.of("a", "b", "c\0"));
    assertThat(refusalOf(new Valued(nested))).contains("the string at /value/*/2 holds U+0000");
    assertThat(refusalOf(new Valued(Map.of("k\0", 1))))
        .contains("the property name at /value holds U+0000");
    assertThat(refusalOf(new Valued(new String[] {"a", "\0"})))
        .contains("the string at /value/1 holds U+0000");
    assertThat(refusalOf(new Valued(new char[] {'a', '\0'})))
        .contains("the string at /value holds U+0000");
    assertThat(refusalOf(new Valued(List.of(Map.of("deep", "\0")))))
        .contains("the string at /value/0/* holds U+0000");
  }

  @Test
  void theSixCharactersOfAnEscapeAreData() throws Exception {
    assertThat(payloadOf(MAPPER, new Named("literal \\u0000 text")))
        .isEqualTo("{\"name\":\"literal \\\\u0000 text\"}");
  }

  @Test
  void aNulInTheMetadataIsRefused() {
    EventEnvelope event =
        new EventEnvelope(
            GlobalOffset.of(1),
            STREAM,
            new Version(1),
            EventType.of("Named"),
            new Named("ok"),
            new EventMetadata(
                EventId.of("e-1"),
                CommandId.of("c-1"),
                null,
                CorrelationId.of("k-1"),
                null,
                null,
                Instant.parse("2026-12-09T10:00:00Z"),
                Map.of("tenant", "a\0")));

    var refused =
        assertThrows(
            UnstorableValueException.class,
            () -> new StorableJson(MAPPER).checkEvents(SHOWN, List.of(event)));

    assertThat(refused)
        .hasMessageStartingWith(
            "The metadata of event 1 of 1 for stream 'Account:a-1' cannot be stored:")
        .hasMessageContaining("the string at /baggage/* holds U+0000")
        .hasMessageNotContaining("tenant");
  }

  @Test
  void aNulReachedThroughWriteObjectIsRefused() {
    assertThat(refusalOf(new ViaWriteObject(Map.of("k", "\0"))))
        .contains("the string at /value/* holds U+0000");
  }

  @Test
  void aSnapshotStateWithANulIsRefused() {
    var refused =
        assertThrows(
            UnstorableValueException.class,
            () -> new StorableJson(MAPPER).snapshotJson(new ValuedState("\0"), SHOWN));

    assertThat(refused)
        .hasMessage(
            "The snapshot state for stream 'Account:a-1' cannot be stored: the string at /value"
                + " holds U+0000, which PostgreSQL's jsonb cannot store. Nothing was stored");
  }

  // ── Numbers ─────────────────────────────────────────────────────────────────────────────────

  @Test
  void aNumberAsLongAsTheReaderReadsIsStored_oneDigitMoreIsRefused() throws Exception {
    // PostgreSQL returns 1E+999 in plain notation: a one and 999 zeros.
    assertThat(refusalOf(new Valued(new BigDecimal("1E+999")))).isNull();
    assertThat(refusalOf(new Valued(new BigDecimal("1E+1000"))))
        .contains(
            "the number at /value has 1001 digits as it is read back, more than the 1000 the"
                + " store's ObjectMapper reads (StreamReadConstraints.maxNumberLength)");
    // 0.000...1: one digit before the decimal point, 999 after.
    assertThat(refusalOf(new Valued(new BigDecimal("1E-999")))).isNull();
    assertThat(refusalOf(new Valued(new BigDecimal("1E-1000")))).contains("1001 digits");
    assertThat(refusalOf(new Valued(new BigInteger("9".repeat(1000))))).isNull();
    assertThat(refusalOf(new Valued(new BigInteger("9".repeat(1001))))).contains("1001 digits");
    assertThat(payloadOf(MAPPER, new Valued(new BigDecimal("1E+999"))))
        .isEqualTo("{\"value\":1E+999}");
  }

  @Test
  void anExponentNumericRefusesIsRefusedEvenForAZero() {
    assertThat(refusalOf(new Valued(new BigDecimal("0E+1073741823")))).isNull();
    assertThat(refusalOf(new Valued(new BigDecimal("0E+1073741824"))))
        .contains(
            "the number at /value has an exponent beyond ±1073741823, which PostgreSQL's numeric"
                + " refuses");
    assertThat(refusalOf(new Valued(new BigDecimal("0E-1073741824")))).contains("exponent");
    assertThat(refusalOf(new Valued(BigDecimal.ZERO.setScale(Integer.MIN_VALUE))))
        .contains("exponent");
  }

  @Test
  void theDigitsOfNumericAreItsLimits_whenTheReaderTakesAnyLength() {
    ObjectMapper unbounded = unboundedNumbers();
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("1E+131071")))).isNull();
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("1E+131072"))))
        .contains(
            "the number at /value has more digits than PostgreSQL's numeric stores (131072 before"
                + " the decimal point, 16383 after)");
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("-1E+131071")))).isNull();
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("1E-16383")))).isNull();
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("1E-16384")))).contains("digits");
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("1.50E-16382")))).contains("digits");
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("0E-16383")))).isNull();
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("0E-16384")))).contains("digits");
    assertThat(refusalOf(unbounded, new Valued(new BigDecimal("1E+200000")))).contains("digits");
    assertThat(refusalOf(unbounded, new Valued(new BigInteger("9".repeat(131072))))).isNull();
    assertThat(refusalOf(unbounded, new Valued(new BigInteger("9".repeat(131073)))))
        .contains("digits");
  }

  @Test
  void aBigDecimalWrittenPlainHasNoExponent() throws Exception {
    ObjectMapper plain =
        JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN)
            .build();

    assertThat(payloadOf(plain, new Valued(new BigDecimal("1E+3")))).isEqualTo("{\"value\":1000}");
    // Jackson itself refuses to write so wide a number in plain notation; the rule comes first.
    assertThat(refusalOf(plain, new Valued(new BigDecimal("1E+20000"))))
        .contains("20001 digits as it is read back");
  }

  @Test
  void doublesAndNonFiniteValues() throws Exception {
    assertThat(refusalOf(new Valued(Double.MIN_VALUE))).isNull();
    assertThat(refusalOf(new Valued(-Double.MAX_VALUE))).isNull();
    assertThat(refusalOf(new Valued(Float.MIN_VALUE))).isNull();
    // Jackson writes NaN as a string by default: stored and read back.
    assertThat(payloadOf(MAPPER, new Valued(Double.NaN))).isEqualTo("{\"value\":\"NaN\"}");
    ObjectMapper bare =
        JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .disable(JsonWriteFeature.WRITE_NAN_AS_STRINGS)
            .build();
    assertThat(refusalOf(bare, new Valued(Double.POSITIVE_INFINITY)))
        .contains("the number at /value is NaN or infinite, written as a bare token");
    assertThat(refusalOf(bare, new Valued(Float.NaN))).contains("NaN or infinite");
    ObjectMapper shortNumbers =
        mapper(
            JsonFactory.builder()
                .streamReadConstraints(StreamReadConstraints.builder().maxNumberLength(20).build())
                .build());
    assertThat(refusalOf(shortNumbers, new Valued(1.5e-300))).contains("digits as it is read back");
    assertThat(refusalOf(shortNumbers, new Valued(1.5e10f))).isNull();
    assertThat(refusalOf(shortNumbers, new Valued(new double[] {1.0, 1e-30})))
        .contains("the number at /value/1 has 32 digits");
  }

  @Test
  void numbersWrittenAsStringsAreStrings() throws Exception {
    ObjectMapper asStrings =
        JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .enable(JsonWriteFeature.WRITE_NUMBERS_AS_STRINGS)
            .build();

    assertThat(payloadOf(asStrings, new Valued(new BigDecimal("1E+200000"))))
        .isEqualTo("{\"value\":\"1E+200000\"}");
    assertThat(refusalOf(asStrings, new Valued(new BigInteger("9".repeat(2000))))).isNull();
    assertThat(refusalOf(asStrings, new Valued(Double.NaN))).isNull();
  }

  @Test
  void aNumberASerializerWritesAsTextFollowsTheSameRules() throws Exception {
    assertThat(payloadOf(MAPPER, new Encoded("12.50"))).isEqualTo("{\"number\":12.50}");
    assertThat(refusalOf(new Encoded("1E+1073741824"))).contains("exponent");
    assertThat(refusalOf(new Encoded("1E+5000"))).contains("5001 digits");
    assertThat(refusalOf(new Encoded("+1"))).contains("the number at /number is not a JSON number");
    assertThat(refusalOf(new Encoded("01"))).contains("not a JSON number");
    assertThat(refusalOf(new Encoded("1."))).contains("not a JSON number");
    assertThat(refusalOf(new Encoded("1e"))).contains("not a JSON number");
    assertThat(refusalOf(new Encoded("NaN"))).contains("not a JSON number");
    assertThat(refusalOf(new Encoded(""))).contains("not a JSON number");
    assertThat(refusalOf(new Encoded("-0.0e-0"))).isNull();
  }

  // ── Lengths and depth ───────────────────────────────────────────────────────────────────────

  /** A value whose serializer writes its bytes from a stream of unknown length. */
  public record Streamed(@JsonSerialize(using = FromStream.class) byte[] bytes)
      implements DomainEvent {}

  static final class FromStream extends JsonSerializer<byte[]> {
    @Override
    public void serialize(byte[] value, JsonGenerator gen, SerializerProvider serializers)
        throws IOException {
      gen.writeBinary(new ByteArrayInputStream(value), -1);
    }
  }

  @Test
  void bytesAreRefusedByTheLengthOfTheirBase64Text() throws Exception {
    ObjectMapper small =
        mapper(
            JsonFactory.builder()
                .streamReadConstraints(StreamReadConstraints.builder().maxStringLength(8).build())
                .build());

    assertThat(payloadOf(small, new Valued(new byte[6]))).isEqualTo("{\"value\":\"AAAAAAAA\"}");
    assertThat(refusalOf(small, new Valued(new byte[7])))
        .contains(
            "the Base64 text of a binary value at /value is 12 characters long, more than the 8"
                + " the store's ObjectMapper reads (StreamReadConstraints.maxStringLength)");
    assertThat(refusalOf(small, new Streamed(new byte[6]))).isNull();
    assertThat(refusalOf(small, new Streamed(new byte[7]))).contains("is 12 characters long");
    assertThat(payloadOf(MAPPER, new Valued(new byte[0]))).isEqualTo("{\"value\":\"\"}");
  }

  @Test
  void theBase64LengthIsThatOfTheTextJacksonWrites() throws Exception {
    for (Base64Variant variant :
        List.of(
            Base64Variants.MIME_NO_LINEFEEDS,
            Base64Variants.MIME,
            Base64Variants.PEM,
            Base64Variants.MODIFIED_FOR_URL)) {
      ObjectMapper mapper = JsonMapper.builder().defaultBase64Variant(variant).build();
      for (int length = 0; length < 200; length++) {
        String text = mapper.readValue(mapper.writeValueAsString(new byte[length]), String.class);
        assertThat(StorableJson.base64Length(variant, length))
            .as("%s, %d bytes", variant, length)
            .isEqualTo(text.length());
      }
    }
    assertThat(StorableJson.base64Length(Base64Variants.MIME_NO_LINEFEEDS, Integer.MAX_VALUE))
        .isGreaterThan(Integer.MAX_VALUE);
  }

  @Test
  void aStringOrANameLongerThanTheReaderReadsIsRefused() {
    ObjectMapper small =
        mapper(
            JsonFactory.builder()
                .streamReadConstraints(
                    StreamReadConstraints.builder().maxStringLength(5).maxNameLength(20).build())
                .build());

    assertThat(refusalOf(small, new Valued("12345"))).isNull();
    assertThat(refusalOf(small, new Valued("123456")))
        .contains(
            "the string at /value is 6 characters long, more than the 5 the store's ObjectMapper"
                + " reads (StreamReadConstraints.maxStringLength)");
    assertThat(refusalOf(small, new Valued(Map.of("a".repeat(20), 1)))).isNull();
    assertThat(refusalOf(small, new Valued(Map.of("b".repeat(21), 1))))
        .contains("the property name at /value is 21 characters long")
        .doesNotContain("bbb")
        .contains("maxNameLength");
  }

  @Test
  void aValueNestedDeeperThanTheReaderReadsIsRefused() {
    ObjectMapper shallow =
        mapper(
            JsonFactory.builder()
                .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(3).build())
                .build());

    assertThat(refusalOf(shallow, new Valued(List.of(List.of())))).isNull();
    assertThat(refusalOf(shallow, new Valued(List.of(List.of(List.of())))))
        .contains(
            "the value at /value/0/0 nests 4 levels deep, more than the 3 the store's ObjectMapper"
                + " reads (StreamReadConstraints.maxNestingDepth)");
  }

  @Test
  void aValueBeyondTheWritersOwnLimitIsRefusedAsInvalidInput() {
    ObjectMapper shallowWriter =
        mapper(
            JsonFactory.builder()
                .streamWriteConstraints(StreamWriteConstraints.builder().maxNestingDepth(2).build())
                .build());

    assertThat(refusalOf(shallowWriter, new Valued(List.of(List.of(List.of())))))
        .contains("the value breaks a limit of the store's ObjectMapper");
  }

  // ── Raw text ────────────────────────────────────────────────────────────────────────────────

  @Test
  void rawTextIsParsedAfterTheWrite() throws Exception {
    assertThat(payloadOf(MAPPER, new Raw("{\"a\":[1,2]}"))).isEqualTo("{\"json\":{\"a\":[1,2]}}");
    assertThat(refusalOf(new Raw("{\"a\":\"\\u0000\"}")))
        .contains("the string at /*/* holds U+0000");
    assertThat(refusalOf(new Raw("{\"a\":1E+1073741824}"))).contains("/*/* has an exponent");
    assertThat(refusalOf(new Raw("{")))
        .contains("cannot be stored: the text is not a JSON document");
    assertThat(refusalOf(new Raw("NaN"))).contains("not a JSON document");
  }

  // ── The serialization is the mapper's ───────────────────────────────────────────────────────

  @Test
  void theCheckedTextIsWhatTheMapperWrites() throws Exception {
    ObjectMapper indented = MAPPER.copy().enable(SerializationFeature.INDENT_OUTPUT);
    Valued event =
        new Valued(Map.of("amount", new BigDecimal("19.90"), "tags", List.of("a", "b"), "n", 1));

    for (ObjectMapper mapper : List.of(MAPPER, indented)) {
      StorableJson storable = new StorableJson(mapper);
      EventEnvelope envelope = envelope(event);
      CheckedEvent checked = storable.checkEvents(SHOWN, List.of(envelope)).getFirst();

      assertThat(checked.payloadJson()).isEqualTo(mapper.writeValueAsString(event));
      assertThat(checked.metadataJson()).isEqualTo(mapper.writeValueAsString(envelope.metadata()));
      assertThat(storable.payloadJson(checked, SHOWN)).isSameAs(checked.payloadJson());
      assertThat(checked.toString()).doesNotContain("19.90").contains("encrypted=false");
    }
    assertThat(new StorableJson(MAPPER).snapshotJson(new ValuedState(1), SHOWN))
        .isEqualTo("{\"value\":1}");
  }

  @Test
  void aSerializationFailureIsTheMappersOwn() {
    record Failing(Object value) implements DomainEvent {}
    assertThrows(
        JsonProcessingException.class,
        () ->
            new StorableJson(MAPPER)
                .checkEvents(SHOWN, List.of(envelope(new Failing(new Object())))));
  }

  // ── Encrypted fields ────────────────────────────────────────────────────────────────────────

  private static ObjectMapper encrypting(InMemoryCryptoEngine crypto) {
    return MAPPER.copy().registerModule(new CryptoShreddingModule(crypto));
  }

  @Test
  void anEncryptedPlaintextIsCheckedBeforeAnyKeyIsCreated() {
    var crypto = new InMemoryCryptoEngine();
    StorableJson storable = new StorableJson(encrypting(crypto));

    var refused =
        assertThrows(
            UnstorableValueException.class,
            () ->
                storable.checkEvents(
                    SHOWN,
                    List.of(
                        envelope(new Secret("subject-a", "ok")),
                        envelope(new Secret("subject-b", "x\0")))));

    assertThat(refused).hasMessageContaining("the string at /value holds U+0000");
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-a"))).isFalse();
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-b"))).isFalse();
  }

  /**
   * The stored text of an encrypted field is the Base64 of the engine's ciphertext, the plaintext
   * and 29 bytes with the in-memory engine: under a limit of 64 characters, 19 ASCII characters are
   * stored as exactly 64, and 20 would take 68 and are refused before any key is created.
   */
  @Test
  void anEncryptedFieldIsRefusedByTheLengthItsCiphertextIsStoredAs() throws Exception {
    var crypto = new InMemoryCryptoEngine();
    ObjectMapper small =
        mapper(
                JsonFactory.builder()
                    .streamReadConstraints(
                        StreamReadConstraints.builder().maxStringLength(64).build())
                    .build())
            .registerModule(new CryptoShreddingModule(crypto));
    StorableJson storable = new StorableJson(small);

    var refused =
        assertThrows(
            UnstorableValueException.class,
            () ->
                storable.checkEvents(
                    SHOWN, List.of(envelope(new Secret("subject-b", "b".repeat(20))))));

    assertThat(refused)
        .hasMessageContaining(
            "the string at /value is encrypted, and its ciphertext is stored as up to 68"
                + " characters, more than the 64 the store's ObjectMapper reads"
                + " (StreamReadConstraints.maxStringLength)")
        .hasMessageNotContaining("bbbb");
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-b"))).isFalse();

    String stored = payloadOf(small, new Secret("subject-a", "a".repeat(19)));
    assertThat(small.readTree(stored).get("value").asText()).hasSize(64);
    assertThat(small.readValue(stored, Secret.class).value()).isEqualTo("a".repeat(19));
  }

  @Test
  void anEncryptedEventIsWrittenAgainEncrypting_andItsPlaintextIsInNoText() throws Exception {
    var crypto = new InMemoryCryptoEngine();
    ObjectMapper mapper = encrypting(crypto);
    StorableJson storable = new StorableJson(mapper);

    List<CheckedEvent> checked =
        storable.checkEvents(SHOWN, List.of(envelope(new Secret("subject-a", "top-secret"))));

    assertThat(checked.getFirst().payloadJson()).isNull();
    assertThat(checked.getFirst().toString()).contains("encrypted=true");
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-a"))).isFalse();
    String stored = storable.payloadJson(checked.getFirst(), SHOWN);
    assertThat(stored)
        .doesNotContain("top-secret")
        .startsWith("{\"subject\":\"subject-a\",\"value\":\"");
    assertThat(mapper.readValue(stored, Secret.class))
        .isEqualTo(new Secret("subject-a", "top-secret"));
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-a"))).isTrue();
    String state = storable.snapshotJson(new ValuedState(new Secret("subject-b", "s")), SHOWN);
    assertThat(state).doesNotContain("\"s\"}");
  }

  /**
   * A serializer that hands an {@code @Encrypted}-carrying value on with {@code gen.writeObject}:
   * the value is written through the check's own writer, so its plaintext is checked and no key is
   * created during the check.
   */
  @Test
  void aValueHandedOnWithWriteObjectIsCheckedAndEncryptedOnlyWhenStored() throws Exception {
    var crypto = new InMemoryCryptoEngine();
    ObjectMapper mapper = encrypting(crypto);
    StorableJson storable = new StorableJson(mapper);

    var refused =
        assertThrows(
            UnstorableValueException.class,
            () ->
                storable.checkEvents(
                    SHOWN, List.of(envelope(new ViaWriteObject(new Secret("subject-a", "x\0"))))));
    assertThat(refused).hasMessageContaining("the string at /value/value holds U+0000");
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-a"))).isFalse();

    CheckedEvent checked =
        storable
            .checkEvents(
                SHOWN, List.of(envelope(new ViaWriteObject(new Secret("subject-b", "secret")))))
            .getFirst();
    assertThat(checked.payloadJson()).isNull();
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-b"))).isFalse();
    String stored = storable.payloadJson(checked, SHOWN);
    assertThat(stored).doesNotContain("secret");
    assertThat(crypto.isKeyAvailable(SubjectId.of("subject-b"))).isTrue();
  }

  /** No data of the payload reaches a message: not a map key, not a refused name. */
  @Test
  void aRefusalCarriesNoDataOfThePayload() {
    assertThat(refusalOf(new Valued(Map.of("alice@example.com", "\0"))))
        .contains("the string at /value/* holds U+0000")
        .doesNotContain("alice");
    assertThat(refusalOf(new Valued(Map.of("bob@example.com\0", 1))))
        .contains("the property name at /value holds U+0000")
        .doesNotContain("bob");
    assertThat(new StorableJson(MAPPER).refusal("{\"carol@example.com\":{\"x\":\"\\u0000\"}}"))
        .isEqualTo("the string at /*/* holds U+0000, which PostgreSQL's jsonb cannot store");
  }

  @Test
  void aNullEncryptedFieldIsNoEncryptedField() throws Exception {
    var crypto = new InMemoryCryptoEngine();
    StorableJson storable = new StorableJson(encrypting(crypto));

    CheckedEvent checked =
        storable.checkEvents(SHOWN, List.of(envelope(new Secret("subject-a", null)))).getFirst();

    assertThat(checked.payloadJson()).isEqualTo("{\"subject\":\"subject-a\",\"value\":null}");
  }

  // ── Text written elsewhere ──────────────────────────────────────────────────────────────────

  @Test
  void refusalOfText_appliesEveryRule() {
    StorableJson storable = new StorableJson(MAPPER);

    assertThat(storable.refusal("{\"a\":[1,\"b\",{\"c\":null}],\"d\":true}")).isNull();
    assertThat(storable.refusal("{\"a\":[\"x\",\"\\u0000\"]}"))
        .isEqualTo("the string at /*/1 holds U+0000, which PostgreSQL's jsonb cannot store");
    assertThat(storable.refusal("{\"\\u0000\":1}")).startsWith("the property name at the root");
    assertThat(storable.refusal("[1E+1000]")).startsWith("the number at /0 has 1001 digits");
    assertThat(storable.refusal("[0E+1073741824]")).contains("exponent");
    assertThat(storable.refusal("{} {}")).isEqualTo("the text is not a JSON document");
    assertThat(storable.refusal("1 2")).isEqualTo("the text is not a JSON document");
    assertThat(storable.refusal("")).isEqualTo("the text is not a JSON document");
    assertThat(storable.refusal("{")).isEqualTo("the text is not a JSON document");
    assertThat(storable.refusal("null")).isNull();
    assertThat(storable.refusal("\"x\"")).isNull();
    StorableJson shallow =
        new StorableJson(
            mapper(
                JsonFactory.builder()
                    .streamReadConstraints(
                        StreamReadConstraints.builder().maxNestingDepth(1).build())
                    .build()));
    assertThat(shallow.refusal("{\"a\":[]}")).startsWith("the value at /* nests 2 levels deep");
  }

  @Test
  void outboxEntries_holdJsonABackendStores_whateverAMapperReads() {
    StreamId stream = STREAM;
    StorableJson.requireStorable(
        List.of(
            OutboxEntry.pending(OutboxEntryId.of("o-1"), "{\"a\":1E+1000}", "Named", stream),
            OutboxEntry.pending(OutboxEntryId.of("o-2"), "[]", "Named", stream)));

    assertThat(
            assertThrows(
                UnstorableValueException.class,
                () ->
                    StorableJson.requireStorable(
                        List.of(
                            OutboxEntry.pending(
                                OutboxEntryId.of("o-3"), "{\"a\":\"\\u0000\"}", "Named", stream)))))
        .hasMessage(
            "Outbox entry o-3 cannot be stored: the string at /* holds U+0000, which PostgreSQL's"
                + " jsonb cannot store. Nothing was stored");
    assertThat(
            assertThrows(
                UnstorableValueException.class,
                () ->
                    StorableJson.requireStorable(
                        List.of(
                            OutboxEntry.pending(OutboxEntryId.of("o-4"), "{", "Named", stream)))))
        .hasMessageContaining("the text is not a JSON document");
    assertThat(
            assertThrows(
                UnstorableValueException.class,
                () ->
                    StorableJson.requireStorable(
                        List.of(
                            OutboxEntry.pending(OutboxEntryId.of("o-5"), "{}", "N\0", stream)))))
        .hasMessageContaining("its payload type holds U+0000");
  }

  /**
   * The rule reads the text: half of a pair written as an escape is refused, the same half written
   * as a character is not, and neither is a whole pair or an escaped backslash before a {@code u}.
   */
  @Test
  void halfASurrogatePairWrittenAsAnEscapeIsRefused() {
    String why = " holds half of a surrogate pair written as an escape";
    for (String half :
        List.of(
            "\\ud83d",
            "\\uD83Dx",
            "\\ude00",
            "\\ude00\\ud83d",
            "\\ud83d\\ud83d\\ude00",
            "\\ud83d\\ude00\\ude00",
            "\\ud83d\\n\\ude00",
            "\\\\\\ud83d")) {
      assertThat(StorableJson.escapeRefusal("{\"a\":[1,\"x" + half + "\"]}"))
          .as(half)
          .startsWith("the string at /*/1" + why);
      assertThat(StorableJson.escapeRefusal("{\"" + half + "\":1}"))
          .as(half)
          .startsWith("the property name at the root" + why);
    }
    // Parsed, the escape and the character make a whole pair, so no string is named.
    assertThat(StorableJson.escapeRefusal("[\"\\ud83d\uDE00\"]")).startsWith("the text" + why);
    for (String stored :
        List.of(
            "",
            "plain",
            "\\n\\t",
            "\\u0001",
            "\\ud7ff\\ue000",
            "\\ud83d\\ude00",
            "\\uD83D\\uDE00\\ud83d\\ude00",
            "\\\\ud83d",
            "\\u005cud83d",
            "\uD83D",
            "\\u0001\uDE00")) {
      assertThat(StorableJson.escapeRefusal("{\"" + stored + "\":\"" + stored + "\"}"))
          .as(stored)
          .isNull();
    }
    assertThat(StorableJson.escapeRefusal("\\ud83d")).isEqualTo("the text is not a JSON document");
    assertThat(StorableJson.escapeRefusal("\\ud8")).isNull();
  }

  @Test
  void jsonIsOneWholeDocumentWhateverItHolds() {
    for (String json :
        List.of("null", "1E+200000", "\"\\u0000\"", "{\"a\":[{},[]]}", " [\"\\ud83d\"] ")) {
      assertThat(StorableJson.isJson(json)).as(json).isTrue();
    }
    for (String text :
        List.of("", " ", "payload", "{", "[]]", "1 2", "{} {}", "NaN", "\"\\u0000\" and more")) {
      assertThat(StorableJson.isJson(text)).as(text).isFalse();
    }
  }

  /** The rules of {@code jsonb} alone: no limit of a mapper applies. */
  @Test
  void textNoMapperReadsBackIsHeldToJsonbsRules() {
    assertThat(StorableJson.jsonbRefusal("[1E+1500]")).isNull();
    assertThat(StorableJson.jsonbRefusal("[1E+200000]")).startsWith("the number at /0 ");
    assertThat(StorableJson.jsonbRefusal("[\"\\u0000\"]")).startsWith("the string at /0 ");
    assertThat(StorableJson.jsonbRefusal("[\"\\ud83d\"]")).contains("half of a surrogate pair");
    assertThat(StorableJson.jsonbRefusal("[")).isEqualTo("the text is not a JSON document");
  }

  /** A mapper that escapes, a serializer that writes raw, an outbox payload, a command. */
  @Test
  void everyTextIsHeldToTheRuleForEscapes() throws Exception {
    ObjectMapper escaping = mapper(JsonFactory.builder().build());
    escaping.getFactory().enable(JsonGenerator.Feature.ESCAPE_NON_ASCII);

    assertThat(refusalOf(escaping, new Named("x\uD83D"))).contains("the string at /*", "escape");
    assertThat(payloadOf(escaping, new Named("\uD83D\uDE00")))
        .isEqualToIgnoringCase("{\"name\":\"\\ud83d\\ude00\"}");
    assertThat(payloadOf(MAPPER, new Named("x\uD83D"))).isEqualTo("{\"name\":\"x\uD83D\"}");
    assertThat(refusalOf(new Raw("\"\\ude00\""))).contains("the string at /*", "escape");
    assertThat(new StorableJson(MAPPER).refusal("[\"\\ude00\"]")).startsWith("the string at /0");
    List<OutboxEntry> entries =
        List.of(OutboxEntry.pending(OutboxEntryId.of("o-6"), "[\"\\ud83d\"]", "Named", STREAM));
    assertThrows(UnstorableValueException.class, () -> StorableJson.requireStorable(entries));
  }

  // ── The shared numeric predicates ───────────────────────────────────────────────────────────

  @Test
  void theNumericPredicates() {
    assertThat(StorableJson.exponentBeyondNumeric("1")).isFalse();
    assertThat(StorableJson.exponentBeyondNumeric("1E+1073741823")).isFalse();
    assertThat(StorableJson.exponentBeyondNumeric("1e-1073741824")).isTrue();
    assertThat(StorableJson.exponentBeyondNumeric("0E+00000000001073741823")).isFalse();
    assertThat(StorableJson.exponentBeyondNumeric("0E+99999999999")).isTrue();
    assertThat(StorableJson.overflowsNumeric(new BigDecimal("1E+131071"))).isFalse();
    assertThat(StorableJson.overflowsNumeric(new BigDecimal("1E+131072"))).isTrue();
    assertThat(StorableJson.overflowsNumeric(new BigDecimal("0E+131072"))).isFalse();
    assertThat(StorableJson.overflowsNumeric(BigInteger.TEN.pow(131071))).isFalse();
    assertThat(StorableJson.overflowsNumeric(BigInteger.TEN.pow(131072).negate())).isTrue();
  }

  // ── The generator overrides every unchecked write ───────────────────────────────────────────

  /**
   * Every method of {@link JsonGeneratorDelegate} that hands a name or a value to the underlying
   * generator is overridden by the checker; a Jackson upgrade that adds one fails here.
   */
  @Test
  void theCheckerOverridesEveryDelegatedWrite() {
    Set<String> passThrough =
        Set.of(
            "writeEndArray()",
            "writeEndObject()",
            "writeFieldId(long)",
            "writeNumber(short)",
            "writeNumber(int)",
            "writeNumber(long)",
            "writeBoolean(boolean)",
            "writeNull()",
            "writeOmittedField(String)",
            // With delegateCopyMethods false these write through this generator's own methods.
            "copyCurrentEvent(JsonParser)",
            "copyCurrentStructure(JsonParser)");
    List<String> missing = new ArrayList<>();
    for (Method method : JsonGeneratorDelegate.class.getDeclaredMethods()) {
      if (!Modifier.isPublic(method.getModifiers())
          || !(method.getName().startsWith("write") || method.getName().startsWith("copy"))) {
        continue;
      }
      String signature =
          method.getName()
              + Arrays.stream(method.getParameterTypes())
                  .map(Class::getSimpleName)
                  .collect(Collectors.joining(",", "(", ")"));
      if (passThrough.contains(signature)) {
        continue;
      }
      try {
        StorableJson.Checker.class.getDeclaredMethod(method.getName(), method.getParameterTypes());
      } catch (NoSuchMethodException _) {
        missing.add(signature);
      }
    }
    assertThat(missing).isEmpty();
  }
}
