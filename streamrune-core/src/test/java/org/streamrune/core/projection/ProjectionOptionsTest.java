package org.streamrune.core.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.subscription.StartPosition;

class ProjectionOptionsTest {

  private static final ProjectionBatching SIZES = new ProjectionBatching(10, 100);

  @Test
  void theDefault_statesNothing() {
    assertTrue(ProjectionOptions.DEFAULT.batching().isEmpty());
    assertTrue(ProjectionOptions.DEFAULT.startAt().isEmpty());
  }

  @Test
  void eachSettingIsACopy_andKeepsTheOthers() {
    var both = ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD).batching(SIZES);
    var otherOrder = ProjectionOptions.DEFAULT.batching(SIZES).startAt(StartPosition.HEAD);

    assertEquals(Optional.of(SIZES), both.batching());
    assertEquals(Optional.of(StartPosition.HEAD), both.startAt());
    assertEquals(both, otherOrder);
    assertEquals(both.hashCode(), otherOrder.hashCode());
    assertTrue(ProjectionOptions.DEFAULT.startAt().isEmpty());
  }

  @Test
  void optionsThatDifferInOneSetting_areNotEqual() {
    var head = ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD);

    assertNotEquals(head, ProjectionOptions.DEFAULT);
    assertNotEquals(head, head.batching(SIZES));
    assertNotEquals(head, ProjectionOptions.DEFAULT.startAt(StartPosition.BEGINNING));
    assertNotEquals(head, "head");
    assertEquals("ProjectionOptions[batching=null, startAt=HEAD]", head.toString());
  }

  @Test
  void nullSettings_areRefused() {
    assertThrows(NullPointerException.class, () -> ProjectionOptions.DEFAULT.startAt(null));
    assertThrows(NullPointerException.class, () -> ProjectionOptions.DEFAULT.batching(null));
  }
}
