package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * The contract of an {@link EventStore} that fences a saga's forward command ({@link
 * EventStore#appendWithKey(StreamId, List, Version, IdempotencyKey, String, SagaOrigin)}) against
 * the rows of a {@link SagaStore}. Run by {@code InMemorySagaForwardFenceTest} and {@code
 * PostgresSagaForwardFenceTest}; extend it to prove a custom event store.
 *
 * <p>The rows are written through the {@link SagaStore} API only, so the contract states what a
 * fence must answer for each row a conforming saga store can hold: a row in its forward phase
 * admits the command; a row carrying a compensation episode stamp, a terminal row, a row of another
 * saga type and a missing row refuse it, and a refused command stores nothing and leaves its key
 * unclaimed.
 */
public abstract class SagaForwardFenceContract {

  /**
   * Creates the contract suite. A subclass supplies the event store and the saga store under test.
   */
  public SagaForwardFenceContract() {}

  /**
   * The event store under test, with a command inbox, fencing against {@link #sagaStore()}'s rows.
   * The same instance throughout one test, a fresh one (with empty storage) for each test.
   *
   * @return the event store under test
   */
  protected abstract EventStore eventStore();

  /**
   * The saga store whose rows {@link #eventStore()} fences against; fresh for each test.
   *
   * @return the saga store whose rows the event store fences against
   */
  protected abstract SagaStore sagaStore();

  /**
   * The state the contract's saga rows carry.
   *
   * @param status the status of the saga
   */
  public record FenceState(SagaStatus status) implements SagaState {
    /** Creates the state from the JSON form of its status. */
    @JsonCreator
    public FenceState(@JsonProperty("status") SagaStatus status) {
      this.status = status;
    }
  }

  /**
   * The event the contract's commands append.
   *
   * @param value the value of the event
   */
  public record FenceEvent(String value) implements DomainEvent {
    /** Creates the event from the JSON form of its value. */
    @JsonCreator
    public FenceEvent(@JsonProperty("value") String value) {
      this.value = value;
    }
  }

  /** The event type name the contract's events are stored under. */
  public static final EventType EVENT_TYPE = new EventType("FenceEvent");

  /** The saga type of the contract's saga. */
  public static final SagaType TYPE = SagaType.of("fence-saga");

  /** The id of the contract's saga. */
  protected static final SagaId ID = SagaId.of("fence-saga-1");

  /** The origin of a forward command of the contract's saga. */
  protected static final SagaOrigin FORWARD_OF = forwardOf(ID);

  /** The stream that the commands append to. */
  protected static final StreamId TARGET =
      StreamId.of(AggregateType.of("fence_target"), AggregateId.of("target-1"));

  /** The command type of the commands of the cases. */
  protected static final String COMMAND_TYPE = "FenceCommand";

  /**
   * The origin of a forward command of the contract's saga {@code sagaId}.
   *
   * @param sagaId the id of the saga
   * @return the origin of a forward command of the saga
   */
  protected static SagaOrigin forwardOf(SagaId sagaId) {
    return SagaEnvelopes.metadataCausedBy(TYPE, sagaId).sagaOrigin();
  }

  /**
   * Creates an event of the stream at the version.
   *
   * @param streamId the stream of the event
   * @param version the version of the event
   * @return the event envelope
   */
  protected static EventEnvelope event(StreamId streamId, long version) {
    return EventStoreFixture.event(
        streamId, new Version(version), EVENT_TYPE, new FenceEvent("v" + version));
  }

  /**
   * A one-event keyed append of the next event of {@code streamId}, fenced by {@code forwardOf}.
   *
   * @param streamId the stream to append to
   * @param key the idempotency key of the append
   * @param forwardOf the origin of a forward command, or {@code null} for none
   * @return the result of the append
   */
  protected IdempotentAppendResult append(
      StreamId streamId, IdempotencyKey key, SagaOrigin forwardOf) {
    long head = stored(streamId).size();
    return eventStore()
        .appendWithKey(
            streamId,
            List.of(event(streamId, head + 1)),
            new Version(head),
            key,
            COMMAND_TYPE,
            forwardOf);
  }

  /**
   * Reads back the stored events of the stream, up to 100.
   *
   * @param streamId the stream to read
   * @return the events of the stream
   */
  protected List<EventEnvelope> stored(StreamId streamId) {
    return eventStore().readStream(streamId, Version.initial(), 100);
  }

  /**
   * Creates a running row of the saga, with no episode.
   *
   * @param sagaId the id of the saga
   */
  protected void forwardRow(SagaId sagaId) {
    sagaStore().create(sagaId, TYPE, new FenceState(SagaStatus.RUNNING), SagaStatus.RUNNING);
  }

  /**
   * A row in its compensation episode: created RUNNING at version 1, then claimed.
   *
   * @param sagaId the id of the saga
   */
  protected void stampedRow(SagaId sagaId) {
    forwardRow(sagaId);
    sagaStore().claimCompensating(sagaId, TYPE, new FenceState(SagaStatus.COMPENSATING), 1L);
  }

  private void assertRefused(SagaOrigin forwardOf, Executable append) {
    var refusal = assertThrows(SagaForwardFencedException.class, append);
    assertEquals(forwardOf.sagaId(), refusal.sagaId());
    assertEquals(forwardOf.sagaType(), refusal.sagaType());
  }

  /** A forward row accepts the command. */
  @Test
  public void aForwardRowAcceptsTheCommand() {
    forwardRow(ID);

    var result = append(TARGET, IdempotencyKey.of("fwd-1"), FORWARD_OF);

    assertFalse(result.alreadyApplied());
    assertEquals(1, result.globalOffsets().size());
    assertEquals(1, stored(TARGET).size());
  }

  /**
   * A row in its compensation episode refuses the command, stores nothing, and leaves the key
   * unclaimed.
   */
  @Test
  public void aRowInItsEpisodeRefusesTheCommandStoresNothingAndLeavesTheKeyUnclaimed() {
    stampedRow(ID);
    IdempotencyKey key = IdempotencyKey.of("fwd-after-stamp");

    assertRefused(FORWARD_OF, () -> append(TARGET, key, FORWARD_OF));

    assertTrue(stored(TARGET).isEmpty(), "a refused command stores no event");
    var later = append(TARGET, key, null);
    assertFalse(later.alreadyApplied(), "the refused command left its key unclaimed");
    assertEquals(1, stored(TARGET).size());
  }

  /** A terminal row refuses the command. */
  @Test
  public void aTerminalRowRefusesTheCommand() {
    for (SagaStatus terminal :
        List.of(SagaStatus.COMPLETED, SagaStatus.COMPENSATED, SagaStatus.FAILED)) {
      SagaId sagaId = SagaId.of("fence-terminal-" + terminal.name().toLowerCase());
      sagaStore().create(sagaId, TYPE, new FenceState(terminal), terminal, false);
      StreamId target =
          StreamId.of(AggregateType.of("fence_target"), AggregateId.of(sagaId.value()));
      SagaOrigin origin = forwardOf(sagaId);

      assertRefused(
          origin, () -> append(target, IdempotencyKey.of("fwd-" + sagaId.value()), origin));

      assertTrue(stored(target).isEmpty(), terminal + ": a refused command stores no event");
    }
  }

  /** A faulted row without a stamp accepts the command. */
  @Test
  public void aFaultedRowWithoutAStampAcceptsTheCommand() {
    forwardRow(ID);
    sagaStore().markFaulted(ID, TYPE, 1L);

    var result = append(TARGET, IdempotencyKey.of("fwd-faulted"), FORWARD_OF);

    assertFalse(result.alreadyApplied());
    assertEquals(1, stored(TARGET).size());
  }

  /** A saga without a row refuses the command. */
  @Test
  public void noRowRefusesTheCommand() {
    assertRefused(FORWARD_OF, () -> append(TARGET, IdempotencyKey.of("fwd-no-row"), FORWARD_OF));

    assertTrue(stored(TARGET).isEmpty());
  }

  /** A row of another saga type refuses the command. */
  @Test
  public void aRowOfAnotherSagaTypeRefusesTheCommand() {
    SagaType other = SagaType.of("fence.another-saga");
    sagaStore().create(ID, other, new FenceState(SagaStatus.RUNNING), SagaStatus.RUNNING);

    assertRefused(
        FORWARD_OF, () -> append(TARGET, IdempotencyKey.of("fwd-other-type"), FORWARD_OF));

    assertTrue(stored(TARGET).isEmpty());
  }

  /** A command without a forward origin is not fenced. */
  @Test
  public void aCommandWithoutAForwardOriginIsNotFenced() {
    stampedRow(ID);

    var result = append(TARGET, IdempotencyKey.of("unfenced"), null);

    assertFalse(result.alreadyApplied());
    assertEquals(1, stored(TARGET).size());
  }

  /** A key claimed before the stamp is answered from the inbox. */
  @Test
  public void aKeyClaimedBeforeTheStampIsAnsweredFromTheInbox() {
    forwardRow(ID);
    IdempotencyKey key = IdempotencyKey.of("fwd-before-stamp");
    var first = append(TARGET, key, FORWARD_OF);
    sagaStore().claimCompensating(ID, TYPE, new FenceState(SagaStatus.COMPENSATING), 1L);

    var replay =
        eventStore()
            .appendWithKey(
                TARGET,
                List.of(event(TARGET, 1)),
                Version.initial(),
                key,
                COMMAND_TYPE,
                FORWARD_OF);

    assertTrue(
        replay.alreadyApplied(), "the command committed before the stamp; its result stands");
    assertEquals(first.globalOffsets(), replay.globalOffsets());
    assertEquals(1, stored(TARGET).size());
  }

  /** A forward command with no events is fenced too. */
  @Test
  public void aZeroEventForwardCommandIsFencedToo() {
    stampedRow(ID);
    IdempotencyKey key = IdempotencyKey.of("fwd-zero-events");

    assertRefused(
        FORWARD_OF,
        () ->
            eventStore()
                .appendWithKey(
                    TARGET, List.of(), Version.initial(), key, COMMAND_TYPE, FORWARD_OF));

    var later =
        eventStore().appendWithKey(TARGET, List.of(), Version.initial(), key, COMMAND_TYPE, null);
    assertFalse(later.alreadyApplied(), "the refused zero-event command left its key unclaimed");
  }

  /** The store reports the identity of the saga rows that it fences against. */
  @Test
  public void theStoreFencesAgainstTheSagaStoresRows() {
    Object identity = eventStore().sagaFenceStorageIdentity();

    assertNotNull(identity, "a fencing store reports the rows it reads");
    assertEquals(sagaStore().storageIdentity(), identity);
  }
}
