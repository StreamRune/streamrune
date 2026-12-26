package org.streamrune.core.projection;

import java.util.Set;

/**
 * What {@link ProjectionErrorClassifier#DEFAULT} knows by name. A constant of the interface itself
 * would be public.
 */
final class ProjectionFailureNames {

  /** The base types of Jackson 2 and 3: this module does not depend on the Jackson that throws. */
  static final Set<String> JACKSON =
      Set.of(
          "com.fasterxml.jackson.core.JsonProcessingException",
          "tools.jackson.core.JacksonException");

  /** Jackson's failures on a property, or a type id, that the class does not have. */
  static final Set<String> UNKNOWN_IN_THIS_RELEASE =
      Set.of(
          "com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException",
          "com.fasterxml.jackson.databind.exc.InvalidTypeIdException",
          "tools.jackson.databind.exc.UnrecognizedPropertyException",
          "tools.jackson.databind.exc.InvalidTypeIdException");

  /**
   * The SQLSTATE classes about the data of the statement: data exception, integrity constraint
   * violation, with check option violation, program limit exceeded.
   */
  static final Set<String> DATA_SQLSTATE_CLASSES = Set.of("22", "23", "44", "54");

  private ProjectionFailureNames() {}
}
