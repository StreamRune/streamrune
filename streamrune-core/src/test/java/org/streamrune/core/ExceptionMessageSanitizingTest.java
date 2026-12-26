package org.streamrune.core;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaTimeoutException;

/** A message that carries a value from outside the application has no line break of it. */
class ExceptionMessageSanitizingTest {

  private static final String FORGED = "a\nERROR forged line";

  @Test
  void optimisticLockException() {
    assertThat(new OptimisticLockException("order:" + FORGED, 1, 2))
        .hasMessageContaining("forged line")
        .message()
        .doesNotContain("\n");
  }

  @Test
  void sagaTimeoutException() {
    assertThat(new SagaTimeoutException(new SagaId(FORGED), Duration.ofSeconds(1)))
        .hasMessageContaining("forged line")
        .message()
        .doesNotContain("\n");
  }

  @Test
  void unknownEventTypeException() {
    assertThat(new UnknownEventTypeException("event type", FORGED, Set.of("OrderPlaced")))
        .hasMessageContaining("forged line")
        .message()
        .doesNotContain("\n");
  }
}
