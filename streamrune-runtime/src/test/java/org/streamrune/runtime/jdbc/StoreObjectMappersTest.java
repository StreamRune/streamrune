package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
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

  @Test
  void anUpcastPayloadKeepsItsDecimals_andADirectReadKeepsTheTypesOfTheMapper() throws Exception {
    String json = "{\"tree\":{\"a\":10.50},\"value\":12345678901234567.890}";

    Loose upcast =
        StoreObjectMappers.bindPayload(
            EVENTS, StoreObjectMappers.payloadMap(EVENTS, json), Loose.class);

    assertThat(upcast.tree().get("a").decimalValue()).isEqualTo(new BigDecimal("10.50"));
    assertThat(upcast.value()).isEqualTo(new BigDecimal("12345678901234567.890"));
    assertThat(EVENTS.readValue(json, Loose.class).value()).isInstanceOf(Double.class);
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
