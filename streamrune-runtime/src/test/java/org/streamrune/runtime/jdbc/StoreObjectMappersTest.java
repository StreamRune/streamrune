package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.test.InMemoryCryptoEngine;

class StoreObjectMappersTest {

  /** One {@code @Encrypted} field keyed off {@code customerId}. */
  public record Customer(String customerId, @Encrypted(subjectId = "customerId") String email) {}

  /** A value with an {@link Instant}, to see how dates are written. */
  public record Stamped(Instant at) {}

  private static final Instant AT = Instant.parse("2026-11-27T10:15:30.500Z");

  /** One component of each numeric type a stored number binds to. */
  public record Numbers(BigInteger whole, Long number, Double floating, Instant at, Object any) {}

  /** A JSON tree and an untyped value. */
  public record Loose(JsonNode tree, Object value) {}

  private static final ObjectMapper EVENTS =
      StoreObjectMappers.eventsAndSagas(null, StreamRuneMetrics.NOOP);

  private static <T> T throughTheMap(ObjectMapper mapper, String json, Class<T> type)
      throws Exception {
    return StoreObjectMappers.bindPayload(
        mapper, StoreObjectMappers.payloadMap(mapper, json), type);
  }

  @Test
  void aComponentWithoutATypeOfItsOwnReceivesTheNumberTypeOfADirectRead() throws Exception {
    for (String number : List.of("10.50", "12345678901234567.890", "1E+3", "1E400", "7")) {
      String json = "{\"tree\":{\"a\":" + number + "},\"value\":" + number + "}";

      assertThat(throughTheMap(EVENTS, json, Loose.class))
          .as(number)
          .isEqualTo(EVENTS.readValue(json, Loose.class));
    }
  }

  /** A value whose deserializer reads through the codec of its parser. */
  @JsonDeserialize(using = FromTheCodec.class)
  public record Coded(BigDecimal amount) {}

  static final class FromTheCodec extends JsonDeserializer<Coded> {
    @Override
    public Coded deserialize(JsonParser parser, DeserializationContext context) throws IOException {
      var mapper = (ObjectMapper) parser.getCodec();
      return new Coded(mapper.readerFor(BigDecimal.class).readValue(parser));
    }
  }

  /** An event with such a component. */
  public record WithCoded(Coded coded) {}

  @Test
  void aDeserializerFindsTheMapperAsTheCodecOfItsParser() throws Exception {
    assertThat(throughTheMap(EVENTS, "{\"coded\":10.50}", WithCoded.class))
        .isEqualTo(new WithCoded(new Coded(new BigDecimal("10.50"))));
  }

  /** A binary component beside a number and a text. */
  public record Binary(byte[] bytes, BigDecimal amount, String text) {}

  @Test
  void bytesWhoseTextIsLongerThanTheStringLimitReadAsOnADirectRead() throws Exception {
    ObjectMapper small = StoreObjectMappers.eventsAndSagas(null, StreamRuneMetrics.NOOP);
    small
        .getFactory()
        .setStreamReadConstraints(
            StreamReadConstraints.builder().maxStringLength(8).maxNumberLength(5).build());
    byte[] bytes = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
    String json = small.writeValueAsString(new Binary(bytes, new BigDecimal("10.50"), "t"));

    assertThat(small.readValue(json, Binary.class).bytes()).isEqualTo(bytes);
    Binary read = throughTheMap(small, json, Binary.class);

    assertThat(read.bytes()).isEqualTo(bytes);
    assertThat(read.amount()).isEqualTo(new BigDecimal("10.50"));
    assertThat(small.getFactory().streamReadConstraints().getMaxStringLength()).isEqualTo(8);
    assertThrows(
        StreamConstraintsException.class,
        () -> StoreObjectMappers.payloadMap(small, "{\"amount\":123456}"));
  }

  @Test
  void bytesPastJacksonsDefaultStringLimitRead() throws Exception {
    byte[] bytes = new byte[15_000_001];
    bytes[15_000_000] = 1;
    String json = EVENTS.writeValueAsString(new Binary(bytes, BigDecimal.ONE, "t"));

    assertThat(Arrays.equals(bytes, throughTheMap(EVENTS, json, Binary.class).bytes())).isTrue();
  }

  @Test
  void aMapperThatWrapsTheRootBindsAPayload() throws Exception {
    ObjectMapper wrapping =
        StoreObjectMappers.eventsAndSagas(null, StreamRuneMetrics.NOOP)
            .enable(SerializationFeature.WRAP_ROOT_VALUE)
            .enable(DeserializationFeature.UNWRAP_ROOT_VALUE);

    assertThat(
            StoreObjectMappers.bindPayload(
                wrapping, Map.of("at", "2026-11-27T10:15:30.500Z"), Stamped.class))
        .isEqualTo(new Stamped(AT));
  }

  @Test
  void aWholeNumberOfAStepBindsWithEveryDigit() {
    for (String number :
        List.of("9007199254740993", "-9007199254740993", "9223372036854775807", "4", "1E+3")) {
      var value = new BigDecimal(number);
      assertThat(
              StoreObjectMappers.bindPayload(EVENTS, Map.of("number", value), Numbers.class)
                  .number())
          .as(number)
          .isEqualTo(value.longValueExact());
    }
    assertThat(
            StoreObjectMappers.bindPayload(
                    EVENTS, Map.of("any", new BigDecimal("9007199254740993")), Numbers.class)
                .any())
        .isEqualTo(9_007_199_254_740_993L);
    // More digits than the largest double.
    var huge = new BigDecimal("7".repeat(400));
    assertThat(StoreObjectMappers.bindPayload(EVENTS, Map.of("whole", huge), Numbers.class).whole())
        .isEqualTo(huge.toBigIntegerExact());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            StoreObjectMappers.bindPayload(
                EVENTS, Map.of("number", new BigDecimal("9223372036854775808")), Numbers.class));
  }

  /** The text of a stored {@code double} can be a whole number too: 12345678901234568. */
  @Test
  void aStoredDoubleWithoutAFractionStaysADouble() throws Exception {
    String json = EVENTS.writeValueAsString(Map.of("value", 1.2345678901234568E16));

    assertThat(throughTheMap(EVENTS, json, Loose.class).value()).isEqualTo(1.2345678901234568E16);
  }

  /**
   * Expanded, each of these numbers takes hundreds of megabytes: read, bound and written, none is.
   */
  @Test
  void aVeryLargeExponentIsNotExpanded() throws Exception {
    for (String number : List.of("1E+1073741823", "-1.5E+999999999", "1E-1073741823")) {
      Map<String, Object> payload =
          assertTimeout(
              Duration.ofSeconds(5),
              () -> StoreObjectMappers.payloadMap(EVENTS, "{\"value\":" + number + "}"));
      assertThat(payload).containsEntry("value", new BigDecimal(number));

      for (String component : List.of("whole", "number", "floating", "at", "any")) {
        long before = allocated();
        try {
          StoreObjectMappers.bindPayload(
              EVENTS, Map.of(component, payload.get("value")), Numbers.class);
        } catch (IllegalArgumentException _) {
          // The type cannot hold the number: a refusal is as good as a value here.
        }
        assertThat(allocated() - before)
            .as("bytes allocated to bind %s to %s", number, component)
            .isLessThan(16_000_000);
      }
    }
  }

  private static long allocated() {
    return ((com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean())
        .getCurrentThreadAllocatedBytes();
  }

  @Test
  void metricsAreRequired() {
    var events =
        assertThrows(
            NullPointerException.class, () -> StoreObjectMappers.eventsAndSagas(null, null));
    assertThat(events.getMessage()).isEqualTo("metrics is required");

    var readModels =
        assertThrows(NullPointerException.class, () -> StoreObjectMappers.readModels(null, null));
    assertThat(readModels.getMessage()).isEqualTo("metrics is required");
  }

  @Test
  void eventsAndSagasWritesDatesAsTimestamps() throws Exception {
    ObjectMapper mapper = StoreObjectMappers.eventsAndSagas(null, StreamRuneMetrics.NOOP);

    String json = mapper.writeValueAsString(new Stamped(AT));

    assertThat(json).isEqualTo("{\"at\":" + AT.getEpochSecond() + ".500000000}");
    assertThat(mapper.readValue(json, Stamped.class).at()).isEqualTo(AT);
  }

  @Test
  void readModelsWritesDatesAsIsoText() throws Exception {
    ObjectMapper mapper = StoreObjectMappers.readModels(null, StreamRuneMetrics.NOOP);

    String json = mapper.writeValueAsString(new Stamped(AT));

    assertThat(json).isEqualTo("{\"at\":\"2026-11-27T10:15:30.500Z\"}");
    assertThat(mapper.readValue(json, Stamped.class).at()).isEqualTo(AT);
  }

  @Test
  void registersCryptoOnlyWithAnEngine() throws Exception {
    var customer = new Customer("customer-1", "ada@example.com");
    var engine = new InMemoryCryptoEngine();

    for (ObjectMapper encrypting :
        new ObjectMapper[] {
          StoreObjectMappers.eventsAndSagas(engine, StreamRuneMetrics.NOOP),
          StoreObjectMappers.readModels(engine, StreamRuneMetrics.NOOP)
        }) {
      String json = encrypting.writeValueAsString(customer);
      assertThat(json).contains("customer-1").doesNotContain("ada@example.com");
      assertThat(encrypting.readValue(json, Customer.class)).isEqualTo(customer);
    }

    for (ObjectMapper blind :
        new ObjectMapper[] {
          StoreObjectMappers.eventsAndSagas(null, StreamRuneMetrics.NOOP),
          StoreObjectMappers.readModels(null, StreamRuneMetrics.NOOP)
        }) {
      assertThat(blind.writeValueAsString(customer)).contains("\"ada@example.com\"");
    }
  }

  @Test
  void aRedactionWhoseMetricsThrowStillReadsRedacted() throws Exception {
    var customer = new Customer("customer-2", "grace@example.com");
    StreamRuneMetrics throwing =
        new StreamRuneMetrics() {
          @Override
          public void recordSubjectRedacted() {
            throw new NoClassDefFoundError("a class of the registry is missing");
          }
        };
    java.util.List<
            java.util.function.BiFunction<
                org.streamrune.core.crypto.CryptoEngine, StreamRuneMetrics, ObjectMapper>>
        factories =
            java.util.List.of(StoreObjectMappers::eventsAndSagas, StoreObjectMappers::readModels);

    for (var factory : factories) {
      var engine = new InMemoryCryptoEngine();
      ObjectMapper mapper = factory.apply(engine, throwing);
      String json = mapper.writeValueAsString(customer);
      engine.deleteKey(org.streamrune.core.types.SubjectId.of("customer-2"));

      // The redaction on the decrypt path is counted through the guard: the read goes on.
      assertThat(mapper.readValue(json, Customer.class).email())
          .isEqualTo(org.streamrune.crypto.CryptoShreddingModule.REDACTED);
    }
  }

  @Test
  void eachCallBuildsAnIndependentMapper() {
    assertThat(StoreObjectMappers.eventsAndSagas(null, StreamRuneMetrics.NOOP))
        .isNotSameAs(StoreObjectMappers.eventsAndSagas(null, StreamRuneMetrics.NOOP));
    assertThat(StoreObjectMappers.readModels(null, StreamRuneMetrics.NOOP))
        .isNotSameAs(StoreObjectMappers.readModels(null, StreamRuneMetrics.NOOP));
  }
}
