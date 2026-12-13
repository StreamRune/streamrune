package org.streamrune.micronaut;

import java.util.HashMap;
import java.util.Map;

/**
 * Reads the current OpenTelemetry baggage for {@link StreamRuneContextFilter}. The filter is a bean
 * in every application, also in one without {@code opentelemetry-api} on its class path, and the
 * container may introspect its declared methods; this class holds every OpenTelemetry type of the
 * request path, so the filter names none in a method, a field or the synthetic method of a lambda.
 * The class is loaded on the first call, which throws {@link NoClassDefFoundError} when the
 * OpenTelemetry API is absent.
 */
final class OpenTelemetryBaggage {

  private OpenTelemetryBaggage() {}

  /**
   * The entries of the current baggage, key to value.
   *
   * @return the entries; empty for an empty baggage
   */
  static Map<String, String> current() {
    var baggage = io.opentelemetry.api.baggage.Baggage.current();
    if (baggage.isEmpty()) {
      return Map.of();
    }
    var result = new HashMap<String, String>();
    for (var entry : baggage.asMap().entrySet()) {
      result.put(entry.getKey(), entry.getValue().getValue());
    }
    return result;
  }
}
