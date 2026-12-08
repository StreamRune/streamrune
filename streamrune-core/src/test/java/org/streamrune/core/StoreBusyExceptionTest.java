package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;

class StoreBusyExceptionTest {

  @Test
  void keepsItsMessageAndCause() {
    SQLException busy = new SQLException("database is locked", "57014");

    StoreBusyException thrown = new StoreBusyException("write lock not granted", busy);

    assertInstanceOf(EventStoreException.class, thrown);
    assertEquals("write lock not granted", thrown.getMessage());
    assertSame(busy, thrown.getCause());
  }

  @Test
  void isAnInfrastructureFailureForTheCommandBus() {
    StoreBusyException thrown = new StoreBusyException("busy", new SQLException("busy"));

    assertFalse(CommandFailureClassification.isPermanentRejection(thrown));
    assertFalse(CommandFailureClassification.isDeterministicPerAggregate(thrown));
    assertFalse(CommandFailureClassification.isReaderBehindStoredSchema(thrown));
  }

  @Test
  void isTransientForAProjection() {
    StoreBusyException thrown = new StoreBusyException("busy", new SQLException("busy"));

    assertEquals(
        ProjectionErrorClass.TRANSIENT, ProjectionErrorClassifier.DEFAULT.classify(thrown));
  }
}
