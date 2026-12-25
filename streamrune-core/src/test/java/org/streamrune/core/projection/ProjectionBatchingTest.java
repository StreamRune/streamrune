package org.streamrune.core.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class ProjectionBatchingTest {

  @Test
  void aSizeGivenAloneKeepsTheOthersDefaultWhileTheBatchFits() {
    assertEquals(new ProjectionBatching(50, 100), ProjectionBatching.DEFAULT);
    assertEquals(new ProjectionBatching(80, 100), ProjectionBatching.ofBatch(80));
    assertEquals(new ProjectionBatching(200, 200), ProjectionBatching.ofBatch(200));
    assertEquals(new ProjectionBatching(50, 500), ProjectionBatching.ofFetch(500));
    assertEquals(new ProjectionBatching(20, 20), ProjectionBatching.ofFetch(20));
  }

  @Test
  void aSizeIsPositive() {
    assertThrows(IllegalArgumentException.class, () -> new ProjectionBatching(0, 100));
    assertThrows(IllegalArgumentException.class, () -> new ProjectionBatching(50, 0));
    assertThrows(IllegalArgumentException.class, () -> ProjectionBatching.ofBatch(-1));
    assertThrows(IllegalArgumentException.class, () -> ProjectionBatching.ofFetch(-1));
  }
}
