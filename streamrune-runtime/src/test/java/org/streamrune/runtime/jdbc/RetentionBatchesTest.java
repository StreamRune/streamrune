package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.StopSignal;

class RetentionBatchesTest {

  /** Batches that delete the given counts in turn, then nothing; counts how many ran. */
  private static final class ScriptedBatches implements RetentionBatches.Batch<RuntimeException> {
    private final ArrayDeque<Integer> counts;
    int ran;

    ScriptedBatches(Integer... counts) {
      this.counts = new ArrayDeque<>(List.of(counts));
    }

    @Override
    public int delete() {
      ran++;
      Integer next = counts.poll();
      return next == null ? 0 : next;
    }
  }

  @Test
  void runsBatchesUntilOneDeletesNothing_andSumsWhatTheyDeleted() {
    var batches = new ScriptedBatches(1000, 1000, 3);

    assertThat(RetentionBatches.deleteUntilDrainedOrStopped(StopSignal.NEVER, batches))
        .isEqualTo(2003);
    assertThat(batches.ran).as("three that deleted rows and one that deleted none").isEqualTo(4);
  }

  @Test
  void aShortBatchDoesNotEndTheLoop() {
    var batches = new ScriptedBatches(7, 1000);

    assertThat(RetentionBatches.deleteUntilDrainedOrStopped(StopSignal.NEVER, batches))
        .isEqualTo(1007);
  }

  @Test
  void aStopAlreadyRequestedRunsNoBatch() {
    var batches = new ScriptedBatches(1000);

    assertThat(RetentionBatches.deleteUntilDrainedOrStopped(() -> true, batches)).isZero();
    assertThat(batches.ran).isZero();
  }

  @Test
  void aStopBetweenBatchesKeepsWhatTheBatchesBeforeItDeleted() {
    var consulted = new AtomicInteger();
    StopSignal stopAfterTwo = () -> consulted.incrementAndGet() > 2;
    var batches = new ScriptedBatches(1000, 1000, 1000);

    assertThat(RetentionBatches.deleteUntilDrainedOrStopped(stopAfterTwo, batches)).isEqualTo(2000);
    assertThat(batches.ran).isEqualTo(2);
    assertThat(consulted).as("consulted before each batch").hasValue(3);
  }

  @Test
  void aNullStopIsRejectedBeforeAnyBatch() {
    var batches = new ScriptedBatches(1000);

    assertThatThrownBy(() -> RetentionBatches.deleteUntilDrainedOrStopped(null, batches))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("stop is required");
    assertThat(batches.ran).isZero();
  }

  @Test
  void aBatchFailurePropagatesUnwrapped_afterTheBatchesBeforeIt() {
    var ran = new AtomicInteger();
    var failure = new SQLException("connection lost");
    RetentionBatches.Batch<SQLException> failingSecond =
        () -> {
          if (ran.incrementAndGet() == 2) {
            throw failure;
          }
          return 1000;
        };

    assertThatThrownBy(
            () -> RetentionBatches.deleteUntilDrainedOrStopped(StopSignal.NEVER, failingSecond))
        .isSameAs(failure);
    assertThat(ran).hasValue(2);
  }
}
