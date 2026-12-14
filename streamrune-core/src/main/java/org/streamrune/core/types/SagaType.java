package org.streamrune.core.types;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import java.util.regex.Pattern;

/**
 * The name of a saga type: what a saga declares through {@code SagaOrchestrator.sagaType()} or
 * {@code SagaDecider.sagaType()}, and what every saga store, lease, metric, health component, saga
 * idempotency key, saga correlation id and saga origin carries for it.
 *
 * <p>The name is chosen by the application and independent of the saga's classes: renaming or
 * moving the saga state class changes nothing stored. Changing the name itself is a
 * drain-and-switch (the "Changing a stored name" section of the type names guide page): the stored
 * rows, the saga dead-letter entries and the origins in event metadata keep the name they were
 * written with.
 *
 * <p><b>Syntax.</b> {@code ^[a-z][a-z0-9._-]{0,99}$}: a lowercase ASCII letter, then lowercase
 * ASCII letters, digits, {@code .}, {@code _} or {@code -}, at most {@value #MAX_LENGTH}
 * characters. The constructor applies it, so every door is checked: a saga's declaration, the
 * decode of an origin in event metadata and the decode of a stored row. The name never contains
 * {@code :}, so the saga keys and lease names that embed it parse unambiguously. Both schema
 * baselines hold the {@code saga_type} columns to the same pattern. No message echoes the refused
 * value.
 *
 * @param value the saga type name
 */
public record SagaType(@JsonValue String value) {

  /**
   * The longest saga type name, in characters: the width of the {@code saga_state.saga_type} and
   * {@code saga_dead_letters.saga_type} columns.
   */
  public static final int MAX_LENGTH = 100;

  /** The syntax of a saga type name, checked by the constructor and by both schema baselines. */
  public static final Pattern SYNTAX = Pattern.compile("^[a-z][a-z0-9._-]{0,99}$");

  /**
   * Creates a saga type.
   *
   * @throws IllegalArgumentException if {@code value} is {@code null}, longer than {@value
   *     #MAX_LENGTH} characters or outside {@link #SYNTAX}; the message does not echo the value
   */
  @JsonCreator
  public SagaType {
    if (value == null) {
      throw new IllegalArgumentException("SagaType value is required");
    }
    StoredLength.requireAtMost(value, MAX_LENGTH, "SagaType value");
    if (!SYNTAX.matcher(value).matches()) {
      throw new IllegalArgumentException(
          "SagaType value must match "
              + SYNTAX.pattern()
              + " (a lowercase ASCII letter, then lowercase ASCII letters, digits, '.', '_' or"
              + " '-', at most "
              + MAX_LENGTH
              + " characters)");
    }
  }

  /**
   * Creates a saga type; keep one constant per saga ({@code static final SagaType TYPE =
   * SagaType.of("order-fulfillment");}) and return it from {@code sagaType()}.
   *
   * @param value the saga type name
   * @return the saga type
   * @throws IllegalArgumentException as the constructor
   */
  public static SagaType of(String value) {
    return new SagaType(value);
  }

  @Override
  public String toString() {
    return value;
  }
}
