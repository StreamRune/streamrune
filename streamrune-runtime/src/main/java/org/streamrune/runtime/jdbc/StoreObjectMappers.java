package org.streamrune.runtime.jdbc;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.util.TokenBuffer;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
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
   * exponent is a {@link BigDecimal} with the digits and the scale of its text, never a {@code
   * Double}, so no field changes its value on the way through the map. The exponent is not
   * expanded: {@code 1E+1000000} takes no more memory than {@code 1}.
   *
   * <p>A string is read whatever its length. The map holds a {@code byte[]} as its Base64 text, to
   * which the mapper's {@code maxStringLength} does not apply when the event class is read
   * directly; every other string was held to that limit when it was stored. The mapper's other
   * limits apply.
   *
   * @param mapper the store's mapper
   * @param json the stored payload
   * @return the payload; {@code null} for the JSON {@code null}
   * @throws IOException if the text is not a JSON object or breaks a limit of the mapper
   */
  public static Map<String, Object> payloadMap(ObjectMapper mapper, String json)
      throws IOException {
    ObjectReader reader =
        mapper.readerFor(PAYLOAD_MAP).with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    StreamReadConstraints limits = mapper.getFactory().streamReadConstraints();
    if (json.length() <= limits.getMaxStringLength()) {
      return reader.readValue(json);
    }
    JsonFactory anyStringLength = mapper.getFactory().copy();
    anyStringLength.setStreamReadConstraints(
        limits.rebuild().maxStringLength(Integer.MAX_VALUE).build());
    try (JsonParser parser = anyStringLength.createParser(json)) {
      return reader.readValue(parser);
    }
  }

  /**
   * Binds an upcast payload to its event class as a read of the same JSON text would, without the
   * text in between. A decimal of the map reaches a {@link BigDecimal}, an {@link
   * java.time.Instant} or a {@link java.time.Duration} component with every digit; a component
   * without a type of its own ({@code Object}, a JSON tree) receives the number type the mapper
   * gives it on a direct read, a {@code Double} or a {@code DoubleNode}. A whole number a step puts
   * as a {@code BigDecimal} of scale 0 binds as that whole number.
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
    try (TokenBuffer tokens = new PayloadTokens(mapper)) {
      mapper.writer().without(SerializationFeature.WRAP_ROOT_VALUE).writeValue(tokens, payload);
      try (JsonParser parser = tokens.asParser()) {
        return mapper
            .readerFor(eventClass)
            .without(DeserializationFeature.UNWRAP_ROOT_VALUE)
            .readValue(parser);
      }
    } catch (IOException e) {
      throw new IllegalArgumentException(e.getMessage(), e);
    }
  }

  /**
   * The tokens of an upcast payload. A decimal is kept as the text of the number, so that the
   * reader chooses its type, as it does for a number in a JSON text; a {@link BigDecimal} in the
   * buffer would be handed as such to a component that takes any number.
   */
  private static final class PayloadTokens extends TokenBuffer {

    /** The bits up to which a {@code double} holds every whole number. */
    private static final int DOUBLE_PRECISION = 53;

    /** The buffer's codec is the mapper: a deserializer can ask its parser for it. */
    PayloadTokens(ObjectMapper mapper) {
      super(mapper, false);
    }

    @Override
    public void writeNumber(BigDecimal value) throws IOException {
      if (value == null) {
        writeNull();
      } else if (isWholeNumberNoDoubleHolds(value)) {
        BigInteger whole = value.unscaledValue();
        if (whole.bitLength() < Long.SIZE) {
          writeNumber(whole.longValue());
        } else {
          writeNumber(whole);
        }
      } else {
        writeNumber(value.toString());
      }
    }

    /**
     * Whether {@code value} is a whole number that a step computed, such as the nanoseconds of a
     * time: a {@code long} component reads the text of a decimal through a {@code double}, which
     * would change it. A stored {@code double} is never one. Only a scale of 0 counts, so no
     * exponent is expanded.
     */
    private static boolean isWholeNumberNoDoubleHolds(BigDecimal value) {
      if (value.scale() != 0) {
        return false;
      }
      int bits = value.unscaledValue().bitLength();
      return bits > Long.SIZE - 1
          || (bits > DOUBLE_PRECISION && new BigDecimal(value.doubleValue()).compareTo(value) != 0);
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
