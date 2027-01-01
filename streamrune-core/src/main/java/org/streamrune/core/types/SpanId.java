package org.streamrune.core.types;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

/**
 * The span id of a {@link org.streamrune.core.tracing.SpanLink}: the id of the span another span
 * links to, the command span a command bus started for the events it appended. No request header
 * builds one.
 *
 * @param value the span identifier
 */
public record SpanId(@JsonValue String value) {

  /** Checks that the value is not blank. */
  @JsonCreator
  public SpanId {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("spanId is required");
    }
  }

  /**
   * Creates a span ID with the given value.
   *
   * @return the span ID with the given value
   */
  public static SpanId of(String value) {
    return new SpanId(value);
  }

  @Override
  public String toString() {
    return value;
  }
}
