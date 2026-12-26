package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.streamrune.runtime.LocalStripedLocker;

class StartupSummaryTest {

  @Test
  void theLockerIsNamedByItsClass() {
    assertThat(StartupSummary.locker(new LocalStripedLocker(1))).isEqualTo("LocalStripedLocker");
    assertThat(StartupSummary.locker(null)).isEqualTo("none");
  }
}
