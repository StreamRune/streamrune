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
   * violation, with check option violation.
   */
  static final Set<String> DATA_SQLSTATE_CLASSES = Set.of("22", "23", "44");

  /**
   * The limits a statement exceeds by its own shape: too complex, too many columns, too many
   * arguments. Their general code {@code 54000} is not among them: PostgreSQL also answers it to
   * every writing statement while it refuses new transaction ids, until an operator has vacuumed.
   */
  static final Set<String> STATEMENT_LIMITS = Set.of("54001", "54011", "54023");

  /** Jackson's failure on any value that does not fit its type. */
  private static final Set<String> INVALID_FORMAT =
      Set.of(
          "com.fasterxml.jackson.databind.exc.InvalidFormatException",
          "tools.jackson.databind.exc.InvalidFormatException");

  /**
   * Whether {@code failure} is Jackson's on the name of an enum constant that the class does not
   * have. Jackson has no type for it, so its public accessors are asked for the target type and the
   * value; the module's native-image metadata names them.
   */
  static boolean isUnknownEnumConstant(Throwable failure) {
    for (Class<?> c = failure.getClass(); c != Throwable.class; c = c.getSuperclass()) {
      if (INVALID_FORMAT.contains(c.getName())) {
        try {
          Object target = c.getSuperclass().getMethod("getTargetType").invoke(failure);
          Object value = c.getMethod("getValue").invoke(failure);
          return target instanceof Class<?> type
              && type.isEnum()
              && value instanceof String name
              && !name.isBlank();
        } catch (ReflectiveOperationException _) {
          return false;
        }
      }
    }
    return false;
  }

  private ProjectionFailureNames() {}
}
