package org.streamrune.runtime.jdbc;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.util.TokenBuffer;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.CryptoShreddingModule;
import org.streamrune.runtime.GuardedMetrics;

/**
 * The two Jackson mappers the stores build: one for events, snapshots and saga state, one for read
 * models. Both register the Java time module and, given a crypto engine, the {@link
 * CryptoShreddingModule} with the metrics collector, so the crypto-redaction signals fire when an
 * {@code @Encrypted} field decrypts to {@code [REDACTED]} because a key is gone. The stores' public
 * {@code createObjectMapper} methods delegate here.
 *
 * <p>Every call that builds a mapper returns a new one, independent from any other instance.
 *
 * <p>{@link #payloadMap} and {@link #bindPayload} are the two halves of a read through an upcaster,
 * the same on every store: the stored payload as a map, and the map as the event.
 *
 * @hidden
 */
@Internal
public final class StoreObjectMappers {

  private static final TypeReference<Map<String, Object>> PAYLOAD_MAP = new TypeReference<>() {};

  private StoreObjectMappers() {}

  /**
   * The stored payload {@code json} as the map an upcaster receives. A number with a fraction or an
   * exponent is a {@link java.math.BigDecimal} with the digits and the scale of its text, never a
   * {@code Double}, so no field changes its value on the way through the map. The exponent is not
   * expanded: {@code 1E+1000000} takes no more memory than {@code 1}.
   *
   * @param mapper the store's mapper
   * @param json the stored payload
   * @return the payload; {@code null} for the JSON {@code null}
   * @throws IOException if the text is not a JSON object or breaks a limit of the mapper
   */
  public static Map<String, Object> payloadMap(ObjectMapper mapper, String json)
      throws IOException {
    return mapper
        .readerFor(PAYLOAD_MAP)
        .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .readValue(json);
  }

  /**
   * Binds an upcast payload to its event class, as {@link ObjectMapper#convertValue(Object, Class)}
   * does, without a JSON text in between, and keeps the trailing zeros of a {@link
   * java.math.BigDecimal} bound to a JSON tree, which {@code convertValue} strips.
   *
   * @param mapper the store's mapper
   * @param payload the upcast payload
   * @param eventClass the class of the event
   * @param <T> the type of the event
   * @return the event
   * @throws IllegalArgumentException if the payload does not bind to the class, with Jackson's
   *     exception as its cause
   */
  public static <T> T bindPayload(
      ObjectMapper mapper, Map<String, Object> payload, Class<T> eventClass) {
    // The buffer's codec is the mapper: a deserializer of the application can ask its parser for
    // it.
    try (TokenBuffer tokens = new TokenBuffer(mapper, false)) {
      mapper.writer().without(SerializationFeature.WRAP_ROOT_VALUE).writeValue(tokens, payload);
      try (JsonParser parser = tokens.asParser()) {
        return mapper
            .readerFor(eventClass)
            .without(DeserializationFeature.UNWRAP_ROOT_VALUE)
            .without(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
            .readValue(parser);
      }
    } catch (IOException e) {
      throw new IllegalArgumentException(e.getMessage(), e);
    }
  }

  /**
   * The mapper of events, snapshots and saga state: dates are written as timestamps (Jackson's
   * default).
   *
   * @param cryptoEngine the crypto engine to wire in, or {@code null} for a crypto-blind mapper
   * @param metrics the crypto-redaction metrics collector; {@link StreamRuneMetrics#NOOP} for none,
   *     not {@code null}
   * @return a new {@link ObjectMapper}
   * @throws NullPointerException if {@code metrics} is {@code null}
   */
  public static ObjectMapper eventsAndSagas(CryptoEngine cryptoEngine, StreamRuneMetrics metrics) {
    Objects.requireNonNull(metrics, "metrics is required");
    var mapper = new ObjectMapper();
    mapper.registerModule(new JavaTimeModule());
    if (cryptoEngine != null) {
      mapper.registerModule(new CryptoShreddingModule(cryptoEngine, redactionMetrics(metrics)));
    }
    return mapper;
  }

  /**
   * The metrics the crypto-shredding module counts redactions in, guarded ({@link GuardedMetrics}):
   * a redaction happens on the decrypt path of loads, projections and sagas, which a failing
   * metrics backend must not fail.
   */
  private static StreamRuneMetrics redactionMetrics(StreamRuneMetrics metrics) {
    return GuardedMetrics.of(metrics, "CryptoShreddingModule");
  }

  /**
   * The mapper of read models: dates are written as ISO-8601 text ({@link
   * SerializationFeature#WRITE_DATES_AS_TIMESTAMPS} disabled before the crypto module is
   * registered).
   *
   * @param cryptoEngine the crypto engine to wire in, or {@code null} for a crypto-blind mapper
   * @param metrics the crypto-redaction metrics collector; {@link StreamRuneMetrics#NOOP} for none,
   *     not {@code null}
   * @return a new {@link ObjectMapper}
   * @throws NullPointerException if {@code metrics} is {@code null}
   */
  public static ObjectMapper readModels(CryptoEngine cryptoEngine, StreamRuneMetrics metrics) {
    Objects.requireNonNull(metrics, "metrics is required");
    var mapper = new ObjectMapper();
    mapper.registerModule(new JavaTimeModule());
    mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    if (cryptoEngine != null) {
      mapper.registerModule(new CryptoShreddingModule(cryptoEngine, redactionMetrics(metrics)));
    }
    return mapper;
  }
}
