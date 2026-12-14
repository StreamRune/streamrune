package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * Serialization tests: {@link InMemoryEventStore} round-trips every payload through Jackson,
 * surfacing in unit tests the failures {@code PostgresEventStore} raises in production.
 */
class InMemoryEventStoreSerializingTest {

  private static final AggregateType TYPE = AggregateType.of("cart");

  record Added(String sku, Instant at) implements DomainEvent {}

  record PiiRegistered(String userId, @Encrypted(subjectId = "userId") String email)
      implements DomainEvent {}

  record PricedOrderPlaced(
      String customerId,
      @Encrypted(subjectId = "customerId") String shippingAddress,
      BigDecimal total,
      Instant placedAt)
      implements DomainEvent {}

  /** Jackson cannot serialize this: plain Object has no properties (FAIL_ON_EMPTY_BEANS). */
  record Unmappable(Object payload) implements DomainEvent {}

  /** Shape-incompatible with {@link Added} — deserializing Added JSON into this fails. */
  record Incompatible(int totallyDifferent) implements DomainEvent {}

  record CartState(int items) implements AggregateState {}

  private final EventTypeRegistry registry =
      SimpleEventTypeRegistry.builder()
          .registerEvent("Added", Added.class)
          .registerEvent("PiiRegistered", PiiRegistered.class)
          .registerEvent("PricedOrderPlaced", PricedOrderPlaced.class)
          .registerEvent("Unmappable", Unmappable.class)
          .registerState("CartState", CartState.class)
          .build();

  private EventMetadata metadata(long v) {
    return new EventMetadata(
        EventId.of("evt_" + v),
        CommandId.of("cmd_" + v),
        null,
        CorrelationId.of("corr"),
        null,
        null,
        Instant.parse("2026-01-01T00:00:00Z"));
  }

  private EventEnvelope envelope(StreamId id, long v, DomainEvent event, String type) {
    return new EventEnvelope(
        GlobalOffset.of(1), id, new Version(v), new EventType(type), event, metadata(v));
  }

  @Test
  void roundTripsEventAndMetadataThroughJackson() {
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));
    var original = new Added("A", Instant.parse("2026-02-03T04:05:06Z"));
    store.append(s, List.of(envelope(s, 1, original, "Added")), Version.initial());

    var loaded = store.load(s).events().getFirst();
    assertEquals(original, loaded.event(), "round-trip must preserve the event's value");
    assertNotSame(original, loaded.event(), "the store must not keep the appended instance");
    assertEquals(metadata(1), loaded.metadata());
  }

  record OrderSagaState(SagaStatus status) implements SagaState {}

  @Test
  void roundTripsTheSagaOrigin() {
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));
    SagaId sagaId = SagaId.of("order-saga-42");
    var original = new Added("A", Instant.parse("2026-02-03T04:05:06Z"));
    // The store resolves the payload class by its registered name, as PostgreSQL does.
    EventMetadata sagaCaused =
        SagaEnvelopes.metadataCausedBy(SagaType.of("order-saga-state"), sagaId);
    store.append(
        s,
        List.of(
            new EventEnvelope(
                GlobalOffset.initial(),
                s,
                Version.initial().next(),
                new EventType("Added"),
                original,
                sagaCaused)),
        Version.initial());

    var loaded = store.load(s).events().getFirst();

    assertEquals(
        new SagaOrigin(SagaType.of("order-saga-state"), sagaId, 0), loaded.metadata().sagaOrigin());
    assertNotSame(sagaCaused.sagaOrigin(), loaded.metadata().sagaOrigin(), "read back from JSON");
    assertEquals(sagaCaused, loaded.metadata());
  }

  @Test
  void unserializableEventFailsAtAppendLikePostgres() {
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));
    var bad = new Unmappable(new Object());

    var ex =
        assertThrows(
            EventStoreException.class,
            () -> store.append(s, List.of(envelope(s, 1, bad, "Unmappable")), Version.initial()));
    assertTrue(ex.getMessage().contains("cart-1"));
    assertTrue(store.load(s).events().isEmpty(), "failed append must leave nothing stored");
    assertEquals(GlobalOffset.of(0), store.lastGlobalOffset());
  }

  @Test
  void undeserializableEventFailsOnReadLikePostgres() {
    // A later deployment registers the stored event type under a shape-incompatible class: the
    // deserialization leg fails on READ — the same failure PostgresEventStore raises when reading
    // the event back, at the same point in the lifecycle.
    var writer =
        new InMemoryEventStore(
            SimpleEventTypeRegistry.builder().registerEvent("Added", Added.class).build());
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));
    writer.append(
        s, List.of(envelope(s, 1, new Added("A", Instant.EPOCH), "Added")), Version.initial());
    var badRegistry =
        SimpleEventTypeRegistry.builder().registerEvent("Added", Incompatible.class).build();
    var store = InMemoryEventStore.sharingStorageOf(writer, badRegistry, null);

    var ex = assertThrows(EventStoreException.class, () -> store.load(s));
    assertTrue(ex.getMessage().contains("deserialize"));
  }

  @Test
  void serializationFailureOnAnyEventLeavesNothingAppended() {
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));
    var good = envelope(s, 1, new Added("A", Instant.EPOCH), "Added");
    var bad = envelope(s, 2, new Unmappable(new Object()), "Unmappable");

    assertThrows(
        EventStoreException.class, () -> store.append(s, List.of(good, bad), Version.initial()));
    assertTrue(store.load(s).events().isEmpty(), "atomicity: partial appends are not allowed");
  }

  @Test
  void encryptedFieldsRoundTripThroughTheCryptoModule() {
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("user-1"));
    var original = new PiiRegistered("user-42", "alice@example.com");
    store.append(s, List.of(envelope(s, 1, original, "PiiRegistered")), Version.initial());

    var loaded = (PiiRegistered) store.load(s).events().getFirst().event();
    assertEquals("alice@example.com", loaded.email(), "encrypt-then-decrypt must round-trip");
    assertNotSame(original, loaded);
  }

  @Test
  void encryptedFieldWithNullSubjectIdFailsAtAppendNotInProduction() {
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("user-1"));
    var bad = new PiiRegistered(null, "alice@example.com");

    // The CryptoShreddingModule fails fast rather than writing plaintext PII. Depending on
    // how Jackson surfaces the serializer failure it may or may not be wrapped — what matters
    // is that the append throws and stores nothing, instead of passing silently in-memory
    // and exploding in production.
    assertThrows(
        RuntimeException.class,
        () -> store.append(s, List.of(envelope(s, 1, bad, "PiiRegistered")), Version.initial()));
    assertTrue(store.load(s).events().isEmpty());
  }

  @Test
  void snapshotStateRoundTripsThroughJackson() {
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));
    store.append(
        s, List.of(envelope(s, 1, new Added("A", Instant.EPOCH), "Added")), Version.initial());
    var state = new CartState(7);
    store.saveSnapshot(s, new Version(1), state);

    var history = store.load(s);
    assertEquals(state, history.snapshotState());
    assertNotSame(
        state, history.snapshotState(), "the store must not keep the saved state instance");
  }

  @Test
  void snapshotWithUnregisteredStateTypeFailsLikePostgres() {
    var emptyRegistry = SimpleEventTypeRegistry.builder().build();
    var store = new InMemoryEventStore(emptyRegistry);
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));

    var ex =
        assertThrows(
            UnregisteredEventClassException.class,
            () -> store.saveSnapshot(s, new Version(1), new CartState(1)));
    assertEquals(CartState.class, ex.type());
  }

  @Test
  void snapshotWithMismatchedRegistrationFailsLikePostgres() {
    var mismatched =
        SimpleEventTypeRegistry.builder()
            .registerState("CartState", InMemoryEventStoreSerializingTest.class)
            .build();
    var store = new InMemoryEventStore(mismatched);
    StreamId s = StreamId.of(TYPE, AggregateId.of("cart-1"));

    var ex =
        assertThrows(
            UnregisteredEventClassException.class,
            () -> store.saveSnapshot(s, new Version(1), new CartState(1)));
    assertEquals(CartState.class, ex.type());
  }

  @Test
  void constructorsRequireARegistryAndAMapper() {
    var mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    assertThrows(
        NullPointerException.class, () -> new InMemoryEventStore((EventTypeRegistry) null));
    assertThrows(
        NullPointerException.class, () -> new InMemoryEventStore(null, new InMemoryCryptoEngine()));
    assertThrows(NullPointerException.class, () -> new InMemoryEventStore(null, registry));
    assertThrows(NullPointerException.class, () -> new InMemoryEventStore(mapper, null));
    assertDoesNotThrow(() -> new InMemoryEventStore(mapper, registry));
    var plain = SimpleEventTypeRegistry.builder().registerEvent("Added", Added.class).build();
    assertDoesNotThrow(() -> new InMemoryEventStore(plain, null));
  }

  @Test
  void aRegistryWithAnEncryptedTypeIsRefusedWithoutACryptoEngine() {
    var plain = SimpleEventTypeRegistry.builder().registerEvent("Added", Added.class).build();
    var source = new InMemoryEventStore(plain);

    // every path that builds a store over a registry runs the check PostgresEventStore runs
    var refused = assertThrows(IllegalStateException.class, () -> new InMemoryEventStore(registry));
    assertTrue(refused.getMessage().contains("PiiRegistered.email"), refused.getMessage());
    assertThrows(
        IllegalStateException.class, () -> new InMemoryEventStore(registry, (CryptoEngine) null));
    assertThrows(
        IllegalStateException.class,
        () -> InMemoryEventStore.sharingStorageOf(source, registry, null));
    assertThrows(
        IllegalStateException.class,
        () -> InMemoryEventStoreFactory.builder(registry).build().create());
    assertThrows(IllegalStateException.class, () -> EventStoreFixture.store(registry));

    // with an engine the same registry is accepted, by every path
    var engine = new InMemoryCryptoEngine();
    assertDoesNotThrow(() -> new InMemoryEventStore(registry, engine));
    assertDoesNotThrow(() -> InMemoryEventStore.sharingStorageOf(source, registry, engine));
    assertDoesNotThrow(
        () -> InMemoryEventStoreFactory.builder(registry).cryptoEngine(engine).build().create());
  }

  @Test
  void aRegistryThatDoesNotListItsTypesIsRefusedWithoutACryptoEngineAndAcceptedWithOne() {
    EventTypeRegistry unlisted =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return Added.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return CartState.class;
          }
        };

    var refused =
        assertThrows(UnsupportedOperationException.class, () -> new InMemoryEventStore(unlisted));
    assertTrue(refused.getMessage().contains("registeredTypes()"), refused.getMessage());
    assertDoesNotThrow(() -> new InMemoryEventStore(unlisted, new InMemoryCryptoEngine()));
  }

  @Test
  void encryptedEventKeepsItsOtherComponentsExactThroughTheStore() {
    // The store's mapper writes an Instant as seconds.nanos and a BigDecimal with its scale; an
    // event carrying an @Encrypted component must read both back exactly, as a plain event does.
    var store = new InMemoryEventStore(registry, new InMemoryCryptoEngine());
    StreamId s = StreamId.of(TYPE, AggregateId.of("order-19"));
    var original =
        new PricedOrderPlaced(
            "user-19",
            "1 Main St",
            new BigDecimal("19.90"),
            Instant.ofEpochSecond(1_700_000_000L, 123_456_789));
    store.append(s, List.of(envelope(s, 1, original, "PricedOrderPlaced")), Version.initial());

    var loaded = (PricedOrderPlaced) store.load(s).events().getFirst().event();

    assertEquals(original, loaded, "an encrypted event must round-trip its other components");
    assertEquals(2, loaded.total().scale(), "BigDecimal scale must survive the load");
  }

  @Test
  void aReopenedStoreRequiresItsSourceAndARegistry() {
    var source = new InMemoryEventStore(registry, new InMemoryCryptoEngine());

    assertThrows(
        NullPointerException.class,
        () -> InMemoryEventStore.sharingStorageOf(null, registry, null));
    assertThrows(
        NullPointerException.class, () -> InMemoryEventStore.sharingStorageOf(source, null, null));
  }
}
