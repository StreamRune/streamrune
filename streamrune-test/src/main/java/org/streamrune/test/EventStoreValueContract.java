package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.EventStoreContract.A;
import static org.streamrune.test.EventStoreContract.B;
import static org.streamrune.test.EventStoreContract.COMMAND_TYPE;
import static org.streamrune.test.EventStoreContract.EVENT_TYPE;
import static org.streamrune.test.EventStoreContract.ORDER;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonRawValue;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreContract.ContractEvent;
import org.streamrune.test.EventStoreContract.ContractState;
import org.streamrune.test.EventStoreContract.Setup;

/**
 * What an {@link EventStore} does with the values of an event, a snapshot or an id that a backend
 * cannot store as they are, beside {@link EventStoreContract}, which holds the cases of U+0000 and
 * of numbers. A store that passes both reads back what the shipped stores read back:
 *
 * <ul>
 *   <li>Half of a surrogate pair, which UTF-8 cannot write, in a text of an event, of its metadata,
 *       of an {@code @Encrypted} field or of a snapshot state is stored as {@code ?}; it is not
 *       refused. Written as an escape, by a serializer of the application's, it is refused with
 *       {@link UnstorableValueException}, and nothing is stored.
 *   <li>An append with an {@code @Encrypted} field whose subject holds such a half is refused the
 *       same way, and no field of the append creates a subject key.
 *   <li>Stream ids and idempotency keys that differ in one supplementary-plane character, or that
 *       hold {@code ?} or U+FFFD in its place, are streams and keys of their own.
 * </ul>
 *
 * <p>To run it on a store of your own, extend it and implement {@link
 * #newStore(EventStoreContract.Setup)} and {@link #reopen(EventStore, EventStoreContract.Setup)} as
 * for {@link EventStoreContract}. The shipped stores run it as a nested class of their {@code
 * EventStoreContract} tests.
 */
public abstract class EventStoreValueContract {

  /** For a subclass that supplies the store under test through the hooks. */
  protected EventStoreValueContract() {}

  /**
   * A new store over empty storage, built with {@code setup}, as {@link
   * EventStoreContract#newStore(EventStoreContract.Setup)} describes.
   *
   * @param setup the registry, crypto engine, upcasters and migrations of the store
   * @return the store
   */
  protected abstract EventStore newStore(EventStoreContract.Setup setup);

  /**
   * A new store over the same data as {@code store}, built with {@code setup}, as {@link
   * EventStoreContract#reopen(EventStore, EventStoreContract.Setup)} describes.
   *
   * @param store the store whose data the new one reads
   * @param setup the setup of the new store
   * @return the new store
   */
  protected abstract EventStore reopen(EventStore store, EventStoreContract.Setup setup);

  /**
   * Whether the store implements {@code appendWithKey}; {@code true} by default.
   *
   * @return whether the cases of a keyed append run
   */
  protected boolean supportsIdempotentAppend() {
    return true;
  }

  /**
   * Whether the store keeps snapshots; {@code true} by default.
   *
   * @return whether the cases of a snapshot run
   */
  protected boolean supportsSnapshots() {
    return true;
  }

  /**
   * Whether the store implements {@code lastGlobalOffset}; {@code true} by default.
   *
   * @return whether a refused append is checked against the global head
   */
  protected boolean supportsLastGlobalOffset() {
    return true;
  }

  private static final EventType SECRET_EVENT = new EventType("ContractSecretEvent");
  private static final String SUBJECT = "contract-subject-1";

  /** Texts one character apart: a supplementary one, or one an encoder writes for another. */
  private static final List<String> NEARLY_EQUAL =
      List.of("\uD83D\uDE00", "\uD83D\uDE01", "\uD83E\uDE00", "?", "??", "\uFFFD");

  /** An event with an encrypted text. */
  private record SecretEvent(String subject, @Encrypted(subjectId = "subject") String value)
      implements DomainEvent {
    @JsonCreator
    SecretEvent(@JsonProperty("subject") String subject, @JsonProperty("value") String value) {
      this.subject = subject;
      this.value = value;
    }
  }

  private EventStore store;

  @BeforeEach
  void freshStore() {
    store = newStore(Setup.defaults());
  }

  /** The default setup with {@link SecretEvent} registered too, and the engine it needs. */
  private static Setup secretTypes(CryptoEngine crypto) {
    return Setup.defaults()
        .withRegistry(
            SimpleEventTypeRegistry.builder()
                .registerEvent(EVENT_TYPE, ContractEvent.class)
                .registerEvent(SECRET_EVENT, SecretEvent.class)
                .registerState(ContractState.class.getSimpleName(), ContractState.class)
                .build())
        .withCrypto(crypto);
  }

  private static EventEnvelope named(
      StreamId streamId, long version, EventType type, DomainEvent event) {
    return EventStoreFixture.event(streamId, new Version(version), type, event);
  }

  private static List<EventEnvelope> storedBy(EventStore reader, StreamId streamId) {
    return reader.readStream(streamId, Version.initial(), Integer.MAX_VALUE);
  }

  private List<EventEnvelope> stored(StreamId streamId) {
    return storedBy(store, streamId);
  }

  private GlobalOffset headOrNull() {
    return supportsLastGlobalOffset() ? store.lastGlobalOffset() : null;
  }

  /** Appends one event to {@link EventStoreContract#A} at {@code head} under {@code key}. */
  private IdempotentAppendResult keyed(long head, IdempotencyKey key) {
    return store.appendWithKey(
        A,
        List.of(named(A, head + 1, EVENT_TYPE, new ContractEvent("keyed"))),
        new Version(head),
        key,
        COMMAND_TYPE);
  }

  /**
   * Asserts that {@code append} is refused as the caller's invalid input, an {@link
   * UnstorableValueException}, and that it stored nothing on {@link EventStoreContract#A} and kept
   * the global head.
   */
  private void assertRefusedStoringNothing(Runnable append) {
    store.append(B, List.of(named(B, 1, EVENT_TYPE, new ContractEvent("b"))), Version.initial());
    GlobalOffset head = headOrNull();

    UnstorableValueException refused = assertThrows(UnstorableValueException.class, append::run);

    assertTrue(refused instanceof IllegalArgumentException, "invalid input: " + refused);
    assertTrue(stored(A).isEmpty(), "nothing is stored");
    assertEquals(head, headOrNull(), "the global head stays");
  }

  /**
   * A subject id UTF-8 cannot write is refused like a value no store holds: the key of another
   * subject is stored under the same bytes.
   */
  @Test
  public void anEncryptedFieldOfASubjectHoldingHalfASurrogatePairIsRefusedAndStoresNothing() {
    var crypto = new InMemoryCryptoEngine();
    store = newStore(secretTypes(crypto));
    SubjectId first = SubjectId.of("subject-first");

    assertRefusedStoringNothing(
        () ->
            store.append(
                A,
                List.of(
                    EventStoreFixture.event(
                        A,
                        new Version(1),
                        SECRET_EVENT,
                        new SecretEvent(first.value(), "a@example.com")),
                    EventStoreFixture.event(
                        A,
                        new Version(2),
                        SECRET_EVENT,
                        new SecretEvent("subject\uD83D", "b@example.com"))),
                Version.initial()));

    assertFalse(crypto.isKeyAvailable(first), "no event of a refused append creates a key");
  }

  /**
   * Half of a surrogate pair in a text is stored as {@code ?}, one for each half, and a whole pair
   * as it is: in an event, in its metadata, in an encrypted field and in a snapshot.
   */
  @Test
  public void halfASurrogatePairInATextIsStoredAsAQuestionMark() {
    Setup setup = secretTypes(new InMemoryCryptoEngine());
    store = newStore(setup);
    String text = "a\uD83Db\uDE00\uD83D c\uD83D\uDE00";
    String stored = "a?b?? c\uD83D\uDE00";
    EventEnvelope event = named(A, 1, EVENT_TYPE, new ContractEvent(text));
    EventMetadata metadata = event.metadata();
    store.append(
        A,
        List.of(
            new EventEnvelope(
                event.globalOffset(),
                A,
                event.version(),
                EVENT_TYPE,
                event.event(),
                new EventMetadata(
                    metadata.eventId(),
                    metadata.commandId(),
                    null,
                    metadata.correlationId(),
                    null,
                    null,
                    metadata.timestamp(),
                    Map.of("note", text)))),
        Version.initial());
    store.append(
        B, List.of(named(B, 1, SECRET_EVENT, new SecretEvent(SUBJECT, text))), Version.initial());

    for (EventStore reader : List.of(store, reopen(store, setup))) {
      EventEnvelope read = storedBy(reader, A).getFirst();
      assertEquals(new ContractEvent(stored), read.event());
      assertEquals(Map.of("note", stored), read.metadata().baggage());
      assertEquals(new SecretEvent(SUBJECT, stored), storedBy(reader, B).getFirst().event());
    }
    if (supportsSnapshots()) {
      store.saveSnapshot(A, new Version(1), new ContractState(text));
      assertEquals(new ContractState(stored), store.load(A).snapshotState());
    }
  }

  /** An event whose serializer writes the JSON text itself. */
  private record RawEvent(@JsonRawValue String json) implements DomainEvent {}

  /** A state whose serializer writes the JSON text itself. */
  private record RawState(@JsonRawValue String json) implements AggregateState {}

  /**
   * Half of a surrogate pair written as an escape, which PostgreSQL's {@code jsonb} refuses, is
   * refused by every store, in a value and in a property name: a text column would keep it, and it
   * would read back as a string no id type accepts. A whole pair and an escaped backslash before a
   * {@code u} are stored.
   */
  @Test
  public void halfASurrogatePairWrittenAsAnEscapeIsRefusedAndStoresNothing() {
    EventType raw = EventType.of("Raw");
    store =
        newStore(
            Setup.defaults()
                .withRegistry(
                    SimpleEventTypeRegistry.builder()
                        .registerEvent(raw, RawEvent.class)
                        .registerState("RawState", RawState.class)
                        .build()));
    for (String json :
        List.of("\"x\\ud83d\"", "\"\\uDE00x\"", "{\"\\ud83d\":1}", "[\"\\ude00\\ud83d\"]")) {
      var refused =
          assertThrows(
              UnstorableValueException.class,
              () ->
                  store.append(
                      A, List.of(named(A, 1, raw, new RawEvent(json))), Version.initial()));
      assertEquals(
          ProjectionErrorClass.POISON, ProjectionErrorClassifier.DEFAULT.classify(refused));
    }
    assertTrue(stored(A).isEmpty(), "nothing is stored");

    store.append(
        A,
        List.of(
            named(A, 1, raw, new RawEvent("\"\\ud83d\\ude00\"")),
            named(A, 2, raw, new RawEvent("\"\\\\ud83d\""))),
        Version.initial());
    assertEquals(
        List.of(new RawEvent("\uD83D\uDE00"), new RawEvent("\\ud83d")),
        stored(A).stream().map(EventEnvelope::event).toList());
    if (supportsSnapshots()) {
      assertThrows(
          UnstorableValueException.class,
          () -> store.saveSnapshot(A, new Version(2), new RawState("\"\\ud83d\"")));
      assertNull(store.load(A).snapshotState());
    }
  }

  // ── Identifiers outside ASCII ───────────────────────────────────────────────────────────────

  /**
   * Ids that differ only in a character UTF-16 writes as a surrogate pair, or that hold the {@code
   * ?} an encoder writes for a character it cannot encode, name streams of their own.
   */
  @Test
  public void idsThatDifferInOneSupplementaryCharacterAreStreamsOfTheirOwn() {
    for (String id : NEARLY_EQUAL) {
      StreamId stream = StreamId.of(ORDER, AggregateId.of("near-" + id));
      store.append(
          stream,
          List.of(named(stream, 1, EVENT_TYPE, new ContractEvent("of " + id))),
          Version.initial());
    }

    for (String id : NEARLY_EQUAL) {
      List<EventEnvelope> stored = stored(StreamId.of(ORDER, AggregateId.of("near-" + id)));
      assertEquals(1, stored.size());
      assertEquals(new ContractEvent("of " + id), stored.getFirst().event());
      assertEquals("near-" + id, stored.getFirst().streamId().aggregateId().value());
    }
  }

  /** The keys of such ids are keys of their own: none is answered with another one's result. */
  @Test
  public void keysThatDifferInOneSupplementaryCharacterAreRecordedApart() {
    assumeTrue(supportsIdempotentAppend(), "the store does not implement appendWithKey");
    long head = 0;
    for (String id : NEARLY_EQUAL) {
      IdempotencyKey key = IdempotencyKey.scopedTo("near", id);
      assertFalse(keyed(head, key).alreadyApplied(), id);
      head++;
      assertTrue(keyed(head, key).alreadyApplied(), id);
    }
    assertEquals(NEARLY_EQUAL.size(), stored(A).size());
  }
}
