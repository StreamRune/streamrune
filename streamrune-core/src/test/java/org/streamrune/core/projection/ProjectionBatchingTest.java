package org.streamrune.core.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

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
    assertRefused("batchSize must be positive", () -> new ProjectionBatching(0, 100));
    assertRefused("batchSize must be positive", () -> new ProjectionBatching(0, 0));
    assertRefused("fetchSize must be positive", () -> new ProjectionBatching(50, 0));
    assertRefused("batchSize must be positive", () -> ProjectionBatching.ofBatch(-1));
    assertRefused("fetchSize must be positive", () -> ProjectionBatching.ofFetch(-1));
  }

  private static void assertRefused(String message, Executable call) {
    assertEquals(message, assertThrows(IllegalArgumentException.class, call).getMessage());
  }
}
