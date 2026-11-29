package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.types.GlobalOffset;

/** The count of consecutive deterministic read-poison failures at one checkpoint. */
class ReadPoisonStreakTest {

  private static final String NAME = "orders";
  private static final GlobalOffset AT_5 = GlobalOffset.of(5);
  private static final GlobalOffset AT_6 = GlobalOffset.of(6);

  private static RuntimeException poison() {
    return new UnknownEventTypeException("event type", "GoneEvent", List.of("KnownEvent"));
  }

  private static RuntimeException transientFailure() {
    return new EventStoreException("Failed to read global stream", new SQLException("refused"));
  }

  @Test
  void theFailureThatReachesTheBoundIsTerminal() {
    var streak = new ReadPoisonStreak(3);
    RuntimeException last = poison();

    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    ProjectionReadPoisonException terminal = streak.record(NAME, AT_5, last);

    assertThat(terminal).isNotNull().hasCause(last).hasMessageContaining("'orders'");
    assertThat(terminal.getMessage()).contains("failed deterministically 3 time(s)");
    assertThat(streak.failures()).isEqualTo(3);
  }

  @Test
  void aBoundOfOneIsTerminalAtTheFirstFailure() {
    var streak = new ReadPoisonStreak(1);

    assertThat(streak.record(NAME, AT_5, poison())).isNotNull();
  }

  @Test
  void anotherCheckpointStartsANewStreakOfOne() {
    var streak = new ReadPoisonStreak(2);

    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    assertThat(streak.record(NAME, AT_6, poison())).isNull();
    assertThat(streak.failures()).isEqualTo(1);
    assertThat(streak.record(NAME, AT_6, poison())).isNotNull();
  }

  @Test
  void aTransientFailureEndsTheStreak() {
    var streak = new ReadPoisonStreak(2);

    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    assertThat(streak.record(NAME, AT_5, transientFailure())).isNull();
    assertThat(streak.failures()).isZero();
    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    assertThat(streak.failures()).isEqualTo(1);
  }

  @Test
  void resetEndsTheStreak() {
    var streak = new ReadPoisonStreak(2);

    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    streak.reset();
    assertThat(streak.failures()).isZero();
    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    assertThat(streak.record(NAME, AT_5, poison())).isNotNull();
  }

  @Test
  void aBoundOfZeroCountsNothingAndIsNeverTerminal() {
    var streak = new ReadPoisonStreak(0);

    for (int i = 0; i < 10; i++) {
      assertThat(streak.record(NAME, AT_5, poison())).isNull();
    }
    assertThat(streak.failures()).isZero();
  }

  @Test
  void aNegativeBoundDisablesItLikeZero() {
    var streak = new ReadPoisonStreak(-1);

    assertThat(streak.record(NAME, AT_5, poison())).isNull();
    assertThat(streak.failures()).isZero();
  }
}
