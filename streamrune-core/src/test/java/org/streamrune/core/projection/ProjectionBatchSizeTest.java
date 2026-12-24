package org.streamrune.core.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ProjectionBatchSizeTest {

  @Test
  void aSizeGivenAloneKeepsTheOthersDefaultWhileTheBatchFits() {
    assertEquals(new ProjectionBatchSize(50, 100), ProjectionBatchSize.DEFAULT);
    assertEquals(new ProjectionBatchSize(80, 100), ProjectionBatchSize.ofBatch(80));
    assertEquals(new ProjectionBatchSize(200, 200), ProjectionBatchSize.ofBatch(200));
    assertEquals(new ProjectionBatchSize(50, 500), ProjectionBatchSize.ofFetch(500));
    assertEquals(new ProjectionBatchSize(20, 20), ProjectionBatchSize.ofFetch(20));
  }

  @Test
  void theBatchFitsAPageAtLeastItsSize() {
    assertTrue(new ProjectionBatchSize(100, 100).batchFitsThePage());
    assertFalse(new ProjectionBatchSize(101, 100).batchFitsThePage());
  }

  @Test
  void aSizeIsPositive() {
    assertThrows(IllegalArgumentException.class, () -> new ProjectionBatchSize(0, 100));
    assertThrows(IllegalArgumentException.class, () -> new ProjectionBatchSize(50, 0));
    assertThrows(IllegalArgumentException.class, () -> ProjectionBatchSize.ofBatch(-1));
    assertThrows(IllegalArgumentException.class, () -> ProjectionBatchSize.ofFetch(-1));
  }
}
