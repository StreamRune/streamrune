package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.streamrune.core.IdempotencyKeyConflictException.RecordedName;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;

class IdempotencyKeyConflictExceptionTest {

  private static final IdempotencyKey KEY = new IdempotencyKey("order-42-ship");
  private static final StreamId ORDER_42 =
      new StreamId(new AggregateType("order"), new AggregateId("42"));
  private static final StreamId ORDER_43 =
      new StreamId(new AggregateType("order"), new AggregateId("43"));

  private static IdempotencyKeyConflictException conflict(StreamId presented) {
    return new IdempotencyKeyConflictException(KEY, "ShipOrder", ORDER_42, "Dispatch", presented);
  }

  @Test
  void carriesTheRecordedAndThePresentedTypeAndStream() {
    var e = conflict(ORDER_43);
    assertEquals(KEY, e.key());
    assertEquals("ShipOrder", e.recordedCommandType());
    assertEquals(ORDER_42, e.recordedStreamId());
    assertEquals("Dispatch", e.presentedCommandType());
    assertEquals(ORDER_43, e.presentedStreamId());
    assertFalse(e.sameStream());
    assertTrue(conflict(ORDER_42).sameStream());
  }

  @Test
  void isAnIllegalArgumentSoEveryCallerThatRejectsAMisusedKeyKeepsItsVerdict() {
    assertInstanceOf(IllegalArgumentException.class, conflict(ORDER_42));
  }

  @Test
  void aConflictNoBusReExaminedIsUnstamped() {
    assertEquals(RecordedName.UNSTAMPED, conflict(ORDER_42).recordedName());
  }

  @Test
  void theMessageNamesBothSidesAndSaysKeysMustNotBeReused() {
    var message = conflict(ORDER_43).getMessage();
    assertEquals(
        "idempotency key 'order-42-ship' was recorded for command type ShipOrder on stream order:42"
            + " but was presented with Dispatch on stream order:43 — keys must not be reused across commands",
        message);
  }

  @Test
  void theMessageRendersStoredAndCallerSuppliedValuesWithoutControlCharacters() {
    var e =
        new IdempotencyKeyConflictException(
            new IdempotencyKey("k"), "Ship\nOrder\u202e", ORDER_42, "Dispatch", ORDER_42);
    assertFalse(e.getMessage().contains("\n"), e.getMessage());
    assertFalse(e.getMessage().contains("\u202e"), e.getMessage());
    assertEquals("Ship\nOrder\u202e", e.recordedCommandType());
  }

  @Test
  void aStampedCopyKeepsEverythingAndSaysWhatTheRecordedNameIs() {
    var original = conflict(ORDER_42);
    var unknown = original.withRecordedName(RecordedName.UNKNOWN);
    assertNotSame(original, unknown);
    assertEquals(RecordedName.UNKNOWN, unknown.recordedName());
    assertEquals(RecordedName.UNSTAMPED, original.recordedName());
    assertEquals(KEY, unknown.key());
    assertEquals("ShipOrder", unknown.recordedCommandType());
    assertEquals(ORDER_42, unknown.recordedStreamId());
    assertEquals("Dispatch", unknown.presentedCommandType());
    assertEquals(ORDER_42, unknown.presentedStreamId());
    assertArrayEquals(original.getStackTrace(), unknown.getStackTrace());
    assertTrue(unknown.getMessage().startsWith(original.getMessage()), unknown.getMessage());
    assertTrue(unknown.getMessage().contains("alias"), unknown.getMessage());

    var known = original.withRecordedName(RecordedName.KNOWN);
    assertEquals(RecordedName.KNOWN, known.recordedName());
    assertTrue(known.getMessage().contains("another class"), known.getMessage());
    assertTrue(known.getMessage().contains("another stream"), known.getMessage());

    var restamped = unknown.withRecordedName(RecordedName.KNOWN);
    assertEquals(known.getMessage(), restamped.getMessage());
  }

  @Test
  void aStampIsKnownOrUnknownNeverUnstamped() {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> conflict(ORDER_42).withRecordedName(RecordedName.UNSTAMPED));
    assertTrue(e.getMessage().contains("UNSTAMPED"), e.getMessage());
  }

  @Test
  void aStampedCopyKeepsTheSuppressedExceptions() {
    var original = conflict(ORDER_42);
    var suppressed = new IllegalStateException("rollback failed");
    original.addSuppressed(suppressed);
    assertArrayEquals(
        new Throwable[] {suppressed},
        original.withRecordedName(RecordedName.UNKNOWN).getSuppressed());
  }

  @Test
  void isFinalSoAStampCannotEraseASubclass() {
    assertTrue(
        java.lang.reflect.Modifier.isFinal(IdempotencyKeyConflictException.class.getModifiers()));
  }

  @Test
  void aStampedCopyKeepsTheCause() {
    var cause = new RuntimeException("store");
    var original = conflict(ORDER_42);
    original.initCause(cause);
    assertEquals(cause, original.withRecordedName(RecordedName.KNOWN).getCause());
  }

  @Test
  void refusesNull() {
    assertThrows(
        NullPointerException.class,
        () -> new IdempotencyKeyConflictException(null, "A", ORDER_42, "B", ORDER_42));
    assertThrows(
        NullPointerException.class,
        () -> new IdempotencyKeyConflictException(KEY, null, ORDER_42, "B", ORDER_42));
    assertThrows(
        NullPointerException.class,
        () -> new IdempotencyKeyConflictException(KEY, "A", null, "B", ORDER_42));
    assertThrows(
        NullPointerException.class,
        () -> new IdempotencyKeyConflictException(KEY, "A", ORDER_42, null, ORDER_42));
    assertThrows(
        NullPointerException.class,
        () -> new IdempotencyKeyConflictException(KEY, "A", ORDER_42, "B", null));
    assertThrows(NullPointerException.class, () -> conflict(ORDER_42).withRecordedName(null));
  }
}
