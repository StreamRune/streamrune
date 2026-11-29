package org.streamrune.core;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class StopSignalTest {

  @Test
  void neverAsksToStop() {
    assertThat(StopSignal.NEVER.stopRequested()).isFalse();
    assertThat(StopSignal.NEVER.stopRequested()).as("on every consultation").isFalse();
  }
}
