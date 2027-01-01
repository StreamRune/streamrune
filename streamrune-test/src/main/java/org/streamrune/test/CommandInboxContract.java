package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.LongStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandInbox.InboxResult;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StopSignal;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreContract.CrashPoint;

/**
 * The contract every {@link CommandInbox} must honour, together with the {@link EventStore} that
 * writes its rows. Run by {@code InMemoryCommandInboxContractTest} and {@code
 * PostgresCommandInboxContractTest}. To prove a custom inbox, extend it and implement the two
 * hooks:
 *
 * <ul>
 *   <li>{@link #newStore()} — an empty inbox and the event store whose keyed append records into
 *       it, as one {@link Inboxed} pair.
 *   <li>{@link #setProcessedAt(Inboxed, IdempotencyKey, Instant)} — moves a recorded row's
 *       processed time, so the retention cases age rows deterministically instead of waiting.
 * </ul>
 *
 * <p>and, for a pair whose keyed append the suite can kill, {@link #supportsCrashInjection()},
 * {@link #crashAt(Inboxed, CrashPoint)} and {@link #reopen(Inboxed)}.
 *
 * <p>The inbox has no write method of its own: a row is written by {@link EventStore#appendWithKey}
 * in the same atomic step as the command's events. The contract therefore writes through that
 * method and reads back through the inbox. The promises, as the {@link CommandInbox} and {@link
 * EventStore#appendWithKey} javadoc state them:
 *
 * <ol>
 *   <li>{@link CommandInbox#find} of a key never processed is empty.
 *   <li>A processed command is found under its key with the result it recorded: its command type,
 *       its stream (aggregate type included), its final version, the global offsets of its events
 *       in order, and the time it was processed. {@link InboxResult#requireBoundTo} of the row
 *       found accepts its own command type and stream and refuses the same id value under another
 *       aggregate type.
 *   <li>A zero-event command is recorded too, with no offsets and the expected version as its final
 *       version, so a redelivery is not re-run.
 *   <li>A keyed append that fails records nothing: the row and the events are visible together or
 *       not at all.
 *   <li>A keyed append killed before it is durable records nothing, and the command run again is
 *       recorded once; one killed after it is durable is recorded with its events (Interrupted
 *       writes in the {@link EventStore} javadoc).
 *   <li>A replay leaves the recorded row as it was.
 *   <li>{@link CommandInbox#deleteProcessedBefore} deletes exactly the rows processed strictly
 *       before the cutoff, returns how many it deleted, and a deleted key is not found: a command
 *       presenting it again is processed again.
 * </ol>
 */
public abstract class CommandInboxContract {

  /** Creates the contract suite. A subclass supplies the pair of inbox and store under test. */
  public CommandInboxContract() {}

  /**
   * An inbox and the event store that writes its rows.
   *
   * @param store the event store whose {@link EventStore#appendWithKey} records into {@code inbox}
   * @param inbox the inbox under test
   */
  public record Inboxed(EventStore store, CommandInbox inbox) {
    /** Rejects a null store or inbox. */
    public Inboxed {
      Objects.requireNonNull(store, "store is required");
      Objects.requireNonNull(inbox, "inbox is required");
    }
  }

  /**
   * A new pair over empty storage: an inbox with no rows and an event store with no events whose
   * {@link EventStore#appendWithKey} records each processed command into that inbox, in the same
   * atomic step as the command's events, as the store's production wiring does. The suite calls it
   * once before each test.
   *
   * @return the inbox and the event store, over empty storage
   */
  protected abstract Inboxed newStore();

  /**
   * Whether the suite can build a pair whose storage fails, with {@link
   * #storeWithFailingStorage(StorageFailure)}; {@code false} by default, since failing the storage
   * takes a hook into it that only the store's own test can give. For a store that returns {@code
   * true} the outage cases check that a call during a storage outage throws the store's exception
   * with an {@link java.sql.SQLException} in its cause chain, whether the storage failed with one
   * or with an unchecked exception (see {@link org.streamrune.core.EventStoreException}).
   *
   * @return whether {@link #storeWithFailingStorage(StorageFailure)} is implemented
   */
  protected boolean supportsStorageOutage() {
    return false;
  }

  /**
   * A pair of its own whose every request for a connection fails as {@code kind} says. It never
   * shares a data source, a pool or a handle with the store under test, which the other cases go on
   * using. Called only when {@link #supportsStorageOutage()}.
   *
   * @param kind how the storage fails
   * @return a pair whose storage fails
   */
  protected Inboxed storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  /**
   * Sets the processed time of the row recorded under {@code key} in {@code inboxed}'s inbox to
   * {@code processedAt}, leaving the rest of the row as it was; afterwards {@link
   * CommandInbox#find} reports {@code processedAt} and {@link CommandInbox#deleteProcessedBefore}
   * compares it with its cutoff. The suite calls it only for a recorded key, with whole-second
   * instants any timestamp column stores exactly. It is the only way the suite ages a row; a store
   * reaches it through whatever its storage offers (an {@code UPDATE} of the timestamp column, a
   * test-only method of an in-memory inbox), never through the inbox's public API.
   *
   * @param inboxed the pair whose inbox holds the row
   * @param key the key of the row
   * @param processedAt the processed time to set
   */
  protected abstract void setProcessedAt(Inboxed inboxed, IdempotencyKey key, Instant processedAt);

  /**
   * The most rows one batch of the store's retention delete removes; the stop cases seed one row
   * more than this, so the delete needs a second batch. The default is 1000, the batch size of
   * every store the framework ships; a store with another batch size, or a test that lowers it to
   * keep the seeding cheap, overrides it.
   *
   * @return the batch size, 1000 by default
   */
  protected int retentionDeleteBatchSize() {
    return 1000;
  }

  /**
   * Whether the suite can make a keyed append of the pair die at a {@link CrashPoint} with {@link
   * #crashAt(Inboxed, CrashPoint)}; {@code false} by default, as on {@link
   * EventStoreContract#supportsCrashInjection()}. A pair that returns {@code true} implements
   * {@link #reopen(Inboxed)} too.
   *
   * @return {@code false} by default
   */
  protected boolean supportsCrashInjection() {
    return false;
  }

  /**
   * Arms {@code inboxed} so that the next keyed append of its store that reaches {@code point} dies
   * there as it would if the process running it were killed, as {@link
   * EventStoreContract#crashAt(EventStore, CrashPoint)} describes. Called only when {@link
   * #supportsCrashInjection()}, with {@link CrashPoint#AFTER_KEY_CLAIM}, {@link
   * CrashPoint#AFTER_OFFSET_RESERVATION}, {@link CrashPoint#AFTER_FIRST_EVENT_WRITE} or {@link
   * CrashPoint#AFTER_COMMIT}.
   *
   * @param inboxed the pair to arm
   * @param point the point at which the next keyed append dies
   */
  protected void crashAt(Inboxed inboxed, CrashPoint point) {
    throw new UnsupportedOperationException("the suite cannot crash a write of the store");
  }

  /**
   * A new pair over the same data as {@code inboxed}, as a restarted process opens it: it reads
   * every row and event {@code inboxed} stored, and {@code inboxed} is not used again. Called only
   * when {@link #supportsCrashInjection()}.
   *
   * @param inboxed the pair whose data the new pair reads
   * @return the new pair over the same data
   */
  protected Inboxed reopen(Inboxed inboxed) {
    throw new UnsupportedOperationException("the pair cannot be reopened");
  }

  /**
   * The event the contract's commands append.
   *
   * @param value the value of the event
   */
  public record InboxEvent(String value) implements DomainEvent {
    /** Creates the event from the value that its JSON names. */
    @JsonCreator
    public InboxEvent(@JsonProperty("value") String value) {
      this.value = value;
    }
  }

  /** The event type name the contract's events are stored under. */
  public static final EventType EVENT_TYPE = new EventType("InboxEvent");

  /** The aggregate type of the products of the cases. */
  protected static final AggregateType PRODUCT = AggregateType.of("inbox_product");

  /** The stream of the product of the cases. */
  protected static final StreamId STREAM = StreamId.of(PRODUCT, AggregateId.of("p-1"));

  /** The same id value as {@link #STREAM}, under another aggregate type: a different stream. */
  protected static final StreamId STREAM_OTHER_TYPE =
      StreamId.of(AggregateType.of("inbox_inventory"), AggregateId.of("p-1"));

  /** The command type of the create-product command. */
  protected static final String COMMAND_TYPE = "CreateProduct";

  /** A fixed processed time the retention cases age rows to and cut off around. */
  protected static final Instant AGED = Instant.parse("2026-01-01T00:00:00Z");

  /** The pair under test; fresh and empty for each test. */
  protected Inboxed inboxed;

  @BeforeEach
  void freshStore() {
    inboxed = newStore();
  }

  /**
   * The inbox under test.
   *
   * @return the inbox under test
   */
  protected final CommandInbox inbox() {
    return inboxed.inbox();
  }

  /**
   * The event store that writes the rows of {@link #inbox()}.
   *
   * @return the event store that writes the rows of the inbox
   */
  protected final EventStore eventStore() {
    return inboxed.store();
  }

  /**
   * Creates count events at consecutive versions, from fromVersion.
   *
   * @param streamId the stream of the events
   * @param fromVersion the version of the first event
   * @param count the number of events
   * @return the events
   */
  protected static List<EventEnvelope> events(StreamId streamId, long fromVersion, int count) {
    return LongStream.range(fromVersion, fromVersion + count)
        .mapToObj(
            v ->
                EventStoreFixture.event(
                    streamId, new Version(v), EVENT_TYPE, new InboxEvent("v" + v)))
        .toList();
  }

  /**
   * A keyed append of {@code count} events at the head of a stream that is {@code head} long.
   *
   * @param key the idempotency key of the append
   * @param streamId the stream to append to
   * @param head the version the stream is at
   * @param count the number of events to append
   * @return the result of the append
   */
  protected IdempotentAppendResult process(
      IdempotencyKey key, StreamId streamId, long head, int count) {
    return eventStore()
        .appendWithKey(
            streamId, events(streamId, head + 1, count), new Version(head), key, COMMAND_TYPE);
  }

  /** A key that was never processed is not found. */
  @Test
  public void aKeyNeverProcessedIsNotFound() {
    assertTrue(inbox().find(IdempotencyKey.of("never-processed")).isEmpty());
  }

  /** A processed command is found with the result it recorded. */
  @Test
  public void aProcessedCommandIsFoundWithTheResultItRecorded() {
    IdempotencyKey key = IdempotencyKey.of("inbox-recorded");

    var result = process(key, STREAM, 0, 2);

    InboxResult row = inbox().find(key).orElseThrow();
    assertEquals(key, row.key());
    assertEquals(COMMAND_TYPE, row.commandType());
    assertEquals(STREAM, row.streamId());
    assertNotEquals(STREAM_OTHER_TYPE, row.streamId(), "the aggregate type is part of the stream");
    assertEquals(new Version(2), row.finalVersion());
    assertEquals(result.finalVersion(), row.finalVersion());
    assertEquals(result.globalOffsets(), row.globalOffsets());
    assertEquals(2, row.globalOffsets().size());
    assertNotNull(row.processedAt());
  }

  /** A command type of exactly the column width is found as recorded. */
  @Test
  public void aCommandTypeOfExactlyTheColumnWidthIsFoundAsRecorded() {
    IdempotencyKey ascii = IdempotencyKey.of("inbox-long-command-ascii");
    IdempotencyKey supplementary = IdempotencyKey.of("inbox-long-command-supplementary");
    String asciiType = "c".repeat(CommandInbox.MAX_COMMAND_TYPE_LENGTH);
    String supplementaryType = "😀".repeat(CommandInbox.MAX_COMMAND_TYPE_LENGTH);

    eventStore().appendWithKey(STREAM, events(STREAM, 1, 1), Version.initial(), ascii, asciiType);
    eventStore()
        .appendWithKey(
            STREAM_OTHER_TYPE,
            events(STREAM_OTHER_TYPE, 1, 1),
            Version.initial(),
            supplementary,
            supplementaryType);

    assertEquals(asciiType, inbox().find(ascii).orElseThrow().commandType());
    assertEquals(supplementaryType, inbox().find(supplementary).orElseThrow().commandType());
  }

  /** A command type over the column width is refused, and leaves no row. */
  @Test
  public void aCommandTypeOverTheColumnWidthIsRefusedAndLeavesNoRow() {
    IdempotencyKey key = IdempotencyKey.of("inbox-too-long-command");
    String tooLong = "c".repeat(CommandInbox.MAX_COMMAND_TYPE_LENGTH + 1);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            eventStore()
                .appendWithKey(STREAM, events(STREAM, 1, 1), Version.initial(), key, tooLong));

    assertTrue(inbox().find(key).isEmpty());
    assertTrue(eventStore().readStream(STREAM, Version.initial(), 10).isEmpty());
  }

  /**
   * A found row is bound to its own stream, and refuses the same id under another aggregate type.
   */
  @Test
  public void aFoundRowIsBoundToItsOwnStreamAndNotToTheSameIdUnderAnotherType() {
    IdempotencyKey key = IdempotencyKey.of("inbox-bound");
    process(key, STREAM, 0, 1);

    InboxResult row = inbox().find(key).orElseThrow();

    assertDoesNotThrow(() -> row.requireBoundTo(COMMAND_TYPE, STREAM));
    assertThrows(
        IllegalArgumentException.class, () -> row.requireBoundTo(COMMAND_TYPE, STREAM_OTHER_TYPE));
  }

  /**
   * A command with no events is recorded with no offsets, and its expected version as the final
   * version.
   */
  @Test
  public void aZeroEventCommandIsRecordedWithNoOffsets() {
    process(IdempotencyKey.of("inbox-before-zero-events"), STREAM, 0, 2);
    IdempotencyKey key = IdempotencyKey.of("inbox-zero-events");

    var result = eventStore().appendWithKey(STREAM, List.of(), new Version(2), key, COMMAND_TYPE);

    InboxResult row = inbox().find(key).orElseThrow();
    assertTrue(row.globalOffsets().isEmpty());
    assertEquals(new Version(2), row.finalVersion(), "the expected version is the final version");
    assertEquals(result.finalVersion(), row.finalVersion());
    assertEquals(STREAM, row.streamId());
  }

  /** A keyed append that fails records no row. */
  @Test
  public void aKeyedAppendThatFailsRecordsNothing() {
    process(IdempotencyKey.of("inbox-first"), STREAM, 0, 1);
    IdempotencyKey key = IdempotencyKey.of("inbox-conflicting");

    assertThrows(OptimisticLockException.class, () -> process(key, STREAM, 0, 1));

    assertTrue(inbox().find(key).isEmpty(), "the failed command left no row");
  }

  /** A keyed append killed after claiming its key records no row. */
  @Test
  public void aKeyedAppendKilledAfterClaimingItsKeyRecordsNothing() {
    assertAKeyedAppendKilledBeforeItIsDurableRecordsNothing(CrashPoint.AFTER_KEY_CLAIM);
  }

  /** A keyed append killed after taking its offsets records no row. */
  @Test
  public void aKeyedAppendKilledAfterTakingItsOffsetsRecordsNothing() {
    assertAKeyedAppendKilledBeforeItIsDurableRecordsNothing(CrashPoint.AFTER_OFFSET_RESERVATION);
  }

  /** A keyed append killed after its first event records no row. */
  @Test
  public void aKeyedAppendKilledAfterItsFirstEventRecordsNothing() {
    assertAKeyedAppendKilledBeforeItIsDurableRecordsNothing(CrashPoint.AFTER_FIRST_EVENT_WRITE);
  }

  /** A keyed append killed after it is durable is recorded with its events. */
  @Test
  public void aKeyedAppendKilledAfterItIsDurableIsRecordedWithItsEvents() {
    assumeTrue(supportsCrashInjection(), "the suite cannot crash a write of the store");
    IdempotencyKey key = IdempotencyKey.of("inbox-killed-durable");

    killed(CrashPoint.AFTER_COMMIT, () -> process(key, STREAM, 0, 2));

    InboxResult row = inbox().find(key).orElseThrow(() -> new AssertionError("no row recorded"));
    List<EventEnvelope> stored = eventStore().readStream(STREAM, Version.initial(), 100);
    assertEquals(2, stored.size(), "the events were stored with the row");
    assertEquals(stored.stream().map(EventEnvelope::globalOffset).toList(), row.globalOffsets());
    assertEquals(new Version(2), row.finalVersion());
    assertTrue(process(key, STREAM, 0, 2).alreadyApplied());
  }

  /**
   * A keyed append of two events dies at {@code point}: the restarted pair has no row and no event
   * of it, and the command run again is recorded with the offsets of the events it stores.
   */
  private void assertAKeyedAppendKilledBeforeItIsDurableRecordsNothing(CrashPoint point) {
    assumeTrue(supportsCrashInjection(), "the suite cannot crash a write of the store");
    IdempotencyKey key = IdempotencyKey.of("inbox-killed-" + point.name().toLowerCase(Locale.ROOT));

    killed(point, () -> process(key, STREAM, 0, 2));

    assertTrue(inbox().find(key).isEmpty(), "the killed command left no row");
    assertTrue(eventStore().readStream(STREAM, Version.initial(), 100).isEmpty());
    var rerun = process(key, STREAM, 0, 2);
    assertFalse(rerun.alreadyApplied());
    assertEquals(rerun.globalOffsets(), inbox().find(key).orElseThrow().globalOffsets());
    assertEquals(2, eventStore().readStream(STREAM, Version.initial(), 100).size());
  }

  /**
   * Runs {@code write} on the pair armed to die at {@code point}, checks that the call fails, and
   * replaces the pair with the one a restarted process opens over the same data.
   */
  private void killed(CrashPoint point, Runnable write) {
    crashAt(inboxed, point);
    assertThrows(Throwable.class, write::run, "the write died at " + point);
    inboxed = reopen(inboxed);
  }

  /** A replay leaves the recorded row as it was. */
  @Test
  public void aReplayLeavesTheRecordedRowAsItWas() {
    IdempotencyKey key = IdempotencyKey.of("inbox-replayed");
    process(key, STREAM, 0, 1);
    InboxResult recorded = inbox().find(key).orElseThrow();

    var replay = process(key, STREAM, 0, 1);

    assertTrue(replay.alreadyApplied());
    assertEquals(recorded, inbox().find(key).orElseThrow());
  }

  /** A row is found with the processed time it was aged to. */
  @Test
  public void aRowIsFoundWithTheProcessedTimeItWasAgedTo() {
    IdempotencyKey key = IdempotencyKey.of("inbox-aged");
    process(key, STREAM, 0, 1);
    InboxResult recorded = inbox().find(key).orElseThrow();

    setProcessedAt(inboxed, key, AGED);

    InboxResult aged = inbox().find(key).orElseThrow();
    assertEquals(AGED, aged.processedAt());
    assertEquals(
        new InboxResult(
            recorded.key(),
            recorded.commandType(),
            recorded.streamId(),
            recorded.finalVersion(),
            recorded.globalOffsets(),
            AGED),
        aged,
        "only the processed time changed");
  }

  /** Deleting the rows processed before the cutoff deletes every one of them. */
  @Test
  public void deleteProcessedBeforeDeletesEveryRowProcessedBeforeTheCutoff() {
    IdempotencyKey first = IdempotencyKey.of("inbox-old-1");
    IdempotencyKey second = IdempotencyKey.of("inbox-old-2");
    process(first, STREAM, 0, 1);
    process(second, STREAM_OTHER_TYPE, 0, 1);
    setProcessedAt(inboxed, first, AGED);
    setProcessedAt(inboxed, second, AGED.plusSeconds(1));

    int deleted = inbox().deleteProcessedBefore(AGED.plusSeconds(2), StopSignal.NEVER);

    assertEquals(2, deleted);
    assertTrue(inbox().find(IdempotencyKey.of("inbox-old-1")).isEmpty());
    assertTrue(inbox().find(IdempotencyKey.of("inbox-old-2")).isEmpty());
  }

  /** A key deleted by retention is processed again. */
  @Test
  public void aKeyDeletedByRetentionIsProcessedAgain() {
    IdempotencyKey key = IdempotencyKey.of("inbox-expired");
    var first = process(key, STREAM, 0, 1);
    setProcessedAt(inboxed, key, AGED);
    assertEquals(1, inbox().deleteProcessedBefore(AGED.plusSeconds(1), StopSignal.NEVER));

    var again = process(key, STREAM, 1, 1);

    assertFalse(again.alreadyApplied(), "a deleted key does not answer a redelivery");
    assertEquals(new Version(2), again.finalVersion());
    assertEquals(1, again.globalOffsets().size());
    assertNotEquals(first.globalOffsets(), again.globalOffsets());
    assertEquals(
        2, eventStore().readStream(STREAM, Version.initial(), 10).size(), "its events are stored");
    InboxResult row = inbox().find(key).orElseThrow();
    assertEquals(again.globalOffsets(), row.globalOffsets());
    assertEquals(new Version(2), row.finalVersion());
  }

  /** Deleting the rows processed before the cutoff keeps a row processed at the cutoff. */
  @Test
  public void deleteProcessedBeforeKeepsARowProcessedAtTheCutoff() {
    IdempotencyKey key = IdempotencyKey.of("inbox-at-cutoff");
    process(key, STREAM, 0, 1);
    Instant processedAt = inbox().find(key).orElseThrow().processedAt();

    int deleted = inbox().deleteProcessedBefore(processedAt, StopSignal.NEVER);

    assertEquals(0, deleted, "strictly before the cutoff: a row processed at it stays");
    assertTrue(inbox().find(key).isPresent());
  }

  /** Deleting the rows processed before the cutoff keeps the rows processed after it. */
  @Test
  public void deleteProcessedBeforeKeepsRowsProcessedAfterTheCutoff() {
    IdempotencyKey older = IdempotencyKey.of("inbox-older");
    IdempotencyKey atCutoff = IdempotencyKey.of("inbox-at-aged-cutoff");
    IdempotencyKey newer = IdempotencyKey.of("inbox-newer");
    process(older, STREAM, 0, 1);
    process(atCutoff, STREAM, 1, 1);
    process(newer, STREAM, 2, 1);
    setProcessedAt(inboxed, older, AGED.minusSeconds(1));
    setProcessedAt(inboxed, atCutoff, AGED);
    setProcessedAt(inboxed, newer, AGED.plusSeconds(1));

    int deleted = inbox().deleteProcessedBefore(AGED, StopSignal.NEVER);

    assertEquals(1, deleted);
    assertTrue(inbox().find(older).isEmpty());
    assertTrue(inbox().find(atCutoff).isPresent(), "a row processed at the cutoff stays");
    assertTrue(inbox().find(newer).isPresent());
  }

  /** Records {@code count} zero-event commands, each processed now. */
  private void processZeroEventCommands(int count) {
    for (int i = 0; i < count; i++) {
      eventStore()
          .appendWithKey(
              STREAM,
              List.of(),
              Version.initial(),
              IdempotencyKey.of("inbox-bulk-" + i),
              COMMAND_TYPE);
    }
  }

  /** A delete starts no batch when the stop is already requested. */
  @Test
  public void deleteProcessedBeforeStartsNoBatchWhenTheStopIsAlreadyRequested() {
    process(IdempotencyKey.of("inbox-stop-1"), STREAM, 0, 1);
    var stop = new StopAfterConsultations(0);

    assertEquals(0, inbox().deleteProcessedBefore(Instant.now().plusSeconds(86_400), stop));

    assertEquals(1, stop.consulted(), "consulted once, before the first batch");
    assertTrue(inbox().find(IdempotencyKey.of("inbox-stop-1")).isPresent());
  }

  /** A delete stops after the batch in flight, and the next call deletes the rest. */
  @Test
  public void deleteProcessedBeforeStopsAfterTheBatchInFlight_andTheNextCallDeletesTheRest() {
    int batch = retentionDeleteBatchSize();
    processZeroEventCommands(batch + 1);
    Instant cutoff = Instant.now().plusSeconds(86_400);
    var stop = new StopAfterConsultations(1);

    assertEquals(batch, inbox().deleteProcessedBefore(cutoff, stop), "one whole batch");

    assertEquals(2, stop.consulted(), "consulted before each batch");
    assertEquals(1, inbox().deleteProcessedBefore(cutoff, StopSignal.NEVER), "the rest");
  }

  /** A delete rejects a null cutoff before it consults the stop signal. */
  @Test
  public void deleteProcessedBeforeRejectsANullCutoff_beforeConsultingTheStop() {
    process(IdempotencyKey.of("inbox-null-cutoff"), STREAM, 0, 1);

    assertThrows(NullPointerException.class, () -> inbox().deleteProcessedBefore(null, () -> true));
    assertTrue(inbox().find(IdempotencyKey.of("inbox-null-cutoff")).isPresent());
  }

  /** A delete rejects a null stop signal. */
  @Test
  public void deleteProcessedBeforeRejectsANullStopSignal() {
    process(IdempotencyKey.of("inbox-null-stop"), STREAM, 0, 1);

    assertThrows(
        IllegalArgumentException.class,
        () -> inbox().deleteProcessedBefore(Instant.now().plusSeconds(86_400), null));
    assertTrue(inbox().find(IdempotencyKey.of("inbox-null-stop")).isPresent());
  }

  /** A delete of an empty inbox deletes nothing. */
  @Test
  public void deleteProcessedBeforeOfAnEmptyInboxDeletesNothing() {
    assertEquals(
        0, inbox().deleteProcessedBefore(Instant.now().plusSeconds(86_400), StopSignal.NEVER));
  }

  /**
   * During a storage outage that throws an {@link java.sql.SQLException}, every call throws the
   * store's exception with it in the cause chain.
   */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheStorageThrowsAnSqlException() {
    assertStorageOutage(StorageFailure.CHECKED);
  }

  /**
   * During a storage outage whose data source throws an unchecked exception, every call throws the
   * store's exception with an {@link java.sql.SQLException} in the cause chain: the store converts
   * the failed borrow, so a caller reads it as a failure a retry may heal.
   */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheDataSourceThrowsUnchecked() {
    assertStorageOutage(StorageFailure.UNCHECKED);
  }

  private void assertStorageOutage(StorageFailure kind) {
    assumeTrue(supportsStorageOutage(), "the suite cannot fail the storage of the store");
    Inboxed failing = storeWithFailingStorage(kind);
    assertStoreFailure(kind, "find", () -> failing.inbox().find(IdempotencyKey.of("outage-key")));
    assertStoreFailure(
        kind,
        "deleteProcessedBefore",
        () -> failing.inbox().deleteProcessedBefore(AGED, StopSignal.NEVER));
    assertStoreFailure(
        kind,
        "appendWithKey",
        () ->
            failing
                .store()
                .appendWithKey(
                    STREAM,
                    events(STREAM, 1, 1),
                    Version.initial(),
                    IdempotencyKey.of("outage-key"),
                    COMMAND_TYPE));
  }
}
