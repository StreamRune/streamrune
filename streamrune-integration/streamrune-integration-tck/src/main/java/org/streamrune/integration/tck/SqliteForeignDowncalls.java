package org.streamrune.integration.tck;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.streamrune.sqlite.SqliteNativeDowncalls;

/**
 * The foreign downcalls of the SQLite backend's instance guard as a reachability-metadata document
 * registers them, read in the one-line form of {@link SqliteNativeDowncalls}.
 */
public final class SqliteForeignDowncalls {

  /**
   * The lines the metadata must hold, derived from the descriptors the guard binds with, so a
   * changed descriptor fails the parity test until the metadata follows.
   */
  public static final List<String> EXPECTED = SqliteNativeDowncalls.reachabilityMetadata();

  private static final Set<String> ALLOWED = Set.of("returnType", "parameterTypes", "options");

  private SqliteForeignDowncalls() {}

  /**
   * The downcalls of a reachability-metadata document, in the form of {@link #EXPECTED}.
   *
   * @param metadata the reachability-metadata document
   * @return the downcalls, in the form of {@link #EXPECTED}
   */
  public static List<String> of(JsonNode metadata) {
    List<String> downcalls = new ArrayList<>();
    for (JsonNode downcall : metadata.path("foreign").path("downcalls")) {
      List<String> parameters = new ArrayList<>();
      downcall.path("parameterTypes").forEach(type -> parameters.add(type.asText()));
      // Any attribute outside returnType, parameterTypes and options is kept in the line, so an
      // entry that carries one (a condition, a reason, a comment) fails the parity test: GraalVM
      // 25.0.1 refuses every other attribute on a foreign call.
      List<String> unexpected = new ArrayList<>();
      downcall
          .fieldNames()
          .forEachRemaining(
              name -> {
                if (!ALLOWED.contains(name)) {
                  unexpected.add(name + "=" + downcall.get(name));
                }
              });
      downcalls.add(
          (unexpected.isEmpty() ? "" : "unexpected " + unexpected + " ")
              + downcall.path("returnType").asText()
              + " "
              + parameters
              + " "
              + (downcall.has("options") ? downcall.get("options").toString() : "{}"));
    }
    return downcalls;
  }
}
