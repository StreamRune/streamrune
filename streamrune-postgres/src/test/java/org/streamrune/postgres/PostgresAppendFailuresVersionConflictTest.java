package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/** The version conflict an append that met a different head fails with. */
class PostgresAppendFailuresVersionConflictTest {

  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("account"), AggregateId.of("a-1"));

  @Test
  void aDifferentHeadIsAVersionConflict() {
    OptimisticLockException conflict =
        PostgresAppendFailures.versionConflict(STREAM, new Version(3), 5);

    assertThat(conflict).hasMessageContaining("expected version 3 but actual head is 5");
  }

  @Test
  void theExpectedHeadIsNoConflict() {
    assertThatThrownBy(() -> PostgresAppendFailures.versionConflict(STREAM, new Version(3), 3))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
