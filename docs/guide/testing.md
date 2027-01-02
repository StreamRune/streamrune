# Testing StreamRune Applications

StreamRune is designed for testability. Because `Decider` is a pure function, unit tests
need no framework setup, no Spring context, and no database — they start in milliseconds.
This guide covers all test layers from fast unit tests to full TestContainers integration
tests.

The test kit, `org.streamrune:streamrune-test`, runs on JUnit Jupiter 5.12.2 or newer, 6.x included,
and does not choose your JUnit version: it requires `junit-jupiter-api` at 5.12.2 and brings no
JUnit BOM of its own, so a JUnit at or above 5.12.2 that your build or framework manages is the one
your tests run on. With Maven, manage JUnit through `org.junit:junit-bom` in
`<dependencyManagement>` (Spring Boot and Quarkus do).

The examples use a variant of the quick start's order aggregate: its records are nested in the
sealed interfaces (`OrderCommand.CreateOrder`, `OrderEvent.OrderCreated`) and its state carries an
`OrderStatus`. The tests have the same shape for the quick start's `OrderDecider`. A test of a
Spring Boot, Quarkus or Micronaut application starts the application with the framework's own test
support (`@SpringBootTest`, `@QuarkusTest`, `@MicronautTest`) against the PostgreSQL container of
[Integration Testing with TestContainers](#integration-testing-with-testcontainers).

---

## Unit Testing Deciders

`Decider.decide` and `Decider.evolve` are plain Java methods. Call them directly.

```java
package com.example.order;

import static org.junit.jupiter.api.Assertions.*;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainException;

class OrderDeciderTest {

  private final OrderDecider decider = new OrderDecider();

  // --- Happy path ---

  @Test
  void createOrder_emitsOrderCreated() {
    var cmd   = new OrderCommand.CreateOrder("ord-1", "cust-42");
    var state = decider.initialState();

    List<OrderEvent> events = decider.decide(cmd, state);

    assertEquals(1, events.size());
    assertInstanceOf(OrderEvent.OrderCreated.class, events.getFirst());

    var created = (OrderEvent.OrderCreated) events.getFirst();
    assertEquals("ord-1",   created.orderId());
    assertEquals("cust-42", created.customerId());
  }

  @Test
  void confirmOrder_emitsOrderConfirmed_whenStateIsNew() {
    var state = decider.evolve(
        decider.initialState(),
        new OrderEvent.OrderCreated("ord-1", "cust-42"));

    List<OrderEvent> events = decider.decide(
        new OrderCommand.ConfirmOrder("ord-1"), state);

    assertEquals(1, events.size());
    assertInstanceOf(OrderEvent.OrderConfirmed.class, events.getFirst());
  }

  // --- Business rule rejection ---

  @Test
  void confirmOrder_throwsDomainException_whenAlreadyConfirmed() {
    // Bring state to CONFIRMED
    var state = decider.initialState();
    state = decider.evolve(state, new OrderEvent.OrderCreated("ord-1", "cust-42"));
    state = decider.evolve(state, new OrderEvent.OrderConfirmed("ord-1"));

    var confirmedState = state;
    var cmd = new OrderCommand.ConfirmOrder("ord-1");

    assertThrows(DomainException.class, () -> decider.decide(cmd, confirmedState));
  }

  // --- Evolve / state transitions ---

  @Test
  void evolve_setsStatusToConfirmed() {
    var state = decider.initialState();
    state = decider.evolve(state, new OrderEvent.OrderCreated("ord-1", "cust-42"));
    state = decider.evolve(state, new OrderEvent.OrderConfirmed("ord-1"));

    assertEquals(OrderStatus.CONFIRMED, state.status());
  }

  @Test
  void evolve_setsStatusToCancelled() {
    var state = decider.initialState();
    state = decider.evolve(state, new OrderEvent.OrderCreated("ord-1", "cust-42"));
    state = decider.evolve(state, new OrderEvent.OrderCancelled("ord-1", "customer request"));

    assertEquals(OrderStatus.CANCELLED, state.status());
  }

  @Test
  void initialState_hasNoOrderId() {
    assertNull(decider.initialState().orderId());
  }
}
```

No Spring context. No mock framework needed. The entire suite runs in under 50 ms.

### The same tests with DeciderFixture

`DeciderFixture` (in `streamrune-test`) wraps that pattern in a given/when/then DSL: `given(...)`
folds events into the decider's initial state with `evolve`, `when(command)` runs `decide` and
captures the produced events — or the thrown exception — and the `expect*` methods assert on them.
It calls `decide` and `evolve` only, not the decider's `guard` hook, so it tests business rules
rather than authorization.

```java
import static org.junit.jupiter.api.Assertions.assertEquals;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainException;
import org.streamrune.test.DeciderFixture;

class OrderDeciderFixtureTest {

  @Test
  void confirm_emitsOrderConfirmed() {
    DeciderFixture.of(new OrderDecider())
        .given(new OrderEvent.OrderCreated("ord-1", "cust-42"))
        .when(new OrderCommand.ConfirmOrder("ord-1"))
        .expectEvents(new OrderEvent.OrderConfirmed("ord-1"))
        .expectState(state -> assertEquals(OrderStatus.CONFIRMED, state.status()));
  }

  @Test
  void confirmTwice_isRejected() {
    DeciderFixture.of(new OrderDecider())
        .given(new OrderEvent.OrderCreated("ord-1", "cust-42"),
               new OrderEvent.OrderConfirmed("ord-1"))
        .when(new OrderCommand.ConfirmOrder("ord-1"))
        .expectFailedWith(DomainException.class, "Cannot confirm");
  }
}
```

A command on a fresh aggregate starts from no events: call `given()` with no arguments (the fixture
has no `when` of its own, so the `given` step is always there):

```java
DeciderFixture.of(new OrderDecider())
    .given()
    .when(new OrderCommand.CreateOrder("ord-1", "cust-42"))
    .expectEvents(new OrderEvent.OrderCreated("ord-1", "cust-42"));
```

The other assertions are `expectNoEvents()`, `expectException(type)`, `expectStateMatches(expected)`
and `expectProduced(eventsAssertion, stateAssertion)`; `givenEvents(...)` and `whenCommand(...)` are
aliases of `given(...)` and `when(...)`.

---

## Integration Testing with InMemoryEventStore

Use `InMemoryEventStore` from the `streamrune-test` module to run end-to-end command
pipelines without a database. Create a fresh store in `@BeforeEach` so tests do not
share state.

The store keeps what `PostgresEventStore` keeps: every event, its metadata and every snapshot state
is serialized to JSON on append (encrypting `@Encrypted` fields when the store is given a
`CryptoEngine`) and deserialized on every read, through an `EventTypeRegistry` and the upcasters
you give it. A read therefore returns objects equal to the ones appended, never the same instances,
and an event type you forgot to register — or one Jackson cannot serialize — fails the unit test
instead of production. Build the store from the registry your application gives
`PostgresEventStore`, or from one that registers what the test appends:
`new InMemoryEventStore(typeRegistry)`, or `new InMemoryEventStore(typeRegistry, cryptoEngine)`
with an `InMemoryCryptoEngine` to exercise crypto-shredding. As `PostgresEventStore` does, the store
refuses a registry that holds an `@Encrypted` type when it has no crypto engine: building it throws
an `IllegalStateException` naming the field, because the field would be stored as plaintext. The
check scans the types the registry lists, so a hand-written `EventTypeRegistry` must override
`registeredTypes()`: without an engine, a registry that does not is refused with that method's
`UnsupportedOperationException`. Text with half of a surrogate pair, which UTF-8 cannot write, reads
back with `?` in its place, as from the databases; a test that compares, hashes or signs such text
before it is stored fails here as it does in production. The other in-memory stores (sagas, outbox,
dead letters, read models) hold objects, not encoded text, and keep such a half as it is.

```java
package com.example.order;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus.CommandResult;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.StreamRune;
import org.streamrune.test.InMemoryEventStore;

class OrderIntegrationTest {

  private static final AggregateType ORDER = AggregateType.of("order");

  // Every event type the deciders append, and the state type for snapshots.
  private static final EventTypeRegistry TYPES = SimpleEventTypeRegistry.builder()
      .registerEvent(OrderEvent.OrderCreated.class)
      .registerEvent(OrderEvent.OrderConfirmed.class)
      .registerEvent(OrderEvent.OrderCancelled.class)
      .registerState("OrderState", OrderState.class)
      .build();

  private StreamRune streamRune;

  @BeforeEach
  void setUp() {
    // One registration for the whole sealed OrderCommand hierarchy: register(...) takes a
    // Decider<C, ?, ?> for the registered Class<C>, so the class must be OrderCommand — the
    // decider's own command type — not one of its records. The registration also names the
    // aggregate type, so the events land in streams like "order:ord-1".
    streamRune = StreamRune.builder()
        .eventStore(new InMemoryEventStore(TYPES))
        .eventTypeRegistry(TYPES)
        .register(ORDER, OrderCommand.class, cmd -> AggregateId.of(switch (cmd) {
              case OrderCommand.CreateOrder c  -> c.orderId();
              case OrderCommand.ConfirmOrder c -> c.orderId();
              case OrderCommand.CancelOrder c  -> c.orderId();
            }), new OrderDecider())
        .build();
  }

  // --- Happy path: create then confirm ---

  @Test
  void createAndConfirm_succeedInSequence() {
    streamRune.execute(new OrderCommand.CreateOrder("ord-1", "cust-42"));

    CommandResult result = streamRune.execute(
        new OrderCommand.ConfirmOrder("ord-1"));

    assertEquals(1, result.events().size());
    assertInstanceOf(OrderEvent.OrderConfirmed.class, result.events().getFirst());
  }

  // --- Failure path: business rule violation ---

  @Test
  void cancelTwice_throwsDomainException() {
    // Create then cancel — order is now CANCELLED.
    // A second cancel must be rejected by the business rule.
    streamRune.execute(new OrderCommand.CreateOrder("ord-3", "cust-77"));
    streamRune.execute(new OrderCommand.CancelOrder("ord-3", "changed my mind"));

    assertThrows(DomainException.class, () ->
        streamRune.execute(new OrderCommand.CancelOrder("ord-3", "again")));
  }

  @Test
  void doubleConfirm_throwsDomainException() {
    streamRune.execute(new OrderCommand.CreateOrder("ord-2", "cust-99"));
    streamRune.execute(new OrderCommand.ConfirmOrder("ord-2"));

    assertThrows(DomainException.class, () ->
        streamRune.execute(new OrderCommand.ConfirmOrder("ord-2")));
  }
}
```

---

## Using EventStoreFixture

`EventStoreFixture` provides a fluent given/when/then DSL for testing event store
operations directly — optimistic lock checks, event counts, and append semantics —
without going through the command bus. `EventStoreFixture.store(TYPES)` runs it over a fresh
`InMemoryEventStore` that reads through the registry `TYPES` of the previous section;
`EventStoreFixture.store(eventStore)` runs it over a store of your own.


The fixture is available from `streamrune-test`. The static `event(...)` factory takes a
typed `EventType` and a typed `Version` (there is no bare-int or bare-String overload):

```java
import java.util.List;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

AggregateType ORDER = AggregateType.of("order");   // declared once; the examples below use it
```

Each stage executes against the store immediately: `given().append(...)` seeds state and
lets failures propagate as setup errors; `when().append(...)` captures the outcome and
returns the `ThenStage` directly (there is no separate `.then()` call).

### Example 1: Testing optimistic lock exception

When two concurrent appends target the same stream version, the second must be rejected
with `OptimisticLockException`:

```java
@Test
void append_throwsOptimisticLockException_onVersionConflict() {
  var streamId = StreamId.of(ORDER, AggregateId.of("ord-1"));

  // given: one event already appended (stream now at version 1)
  // when:  a second append claims the stale initial version
  // then:  OptimisticLockException is thrown
  EventStoreFixture.store(TYPES)
      .given()
          .append(streamId, List.of(
              EventStoreFixture.event(streamId, new Version(1), EventType.of("OrderCreated"),
                  new OrderEvent.OrderCreated("ord-1", "cust-1"))))
      .when()
          .append(streamId, List.of(
              EventStoreFixture.event(streamId, new Version(1), EventType.of("OrderCreated"),
                  new OrderEvent.OrderCreated("ord-1", "cust-2"))),
              Version.initial())  // stale expected version
          .expectOptimisticLockException();
}
```

### Example 2: Testing event count after append

After two sequential appends the stream should contain exactly two events. The second
append expects the stream to be at version 1 (the version left by the seeded event):

```java
@Test
void append_persistsEvents_andCountMatches() {
  var streamId = StreamId.of(ORDER, AggregateId.of("ord-2"));

  EventStoreFixture.store(TYPES)
      .given()
          .append(streamId, List.of(
              EventStoreFixture.event(streamId, new Version(1), EventType.of("OrderCreated"),
                  new OrderEvent.OrderCreated("ord-2", "cust-3"))))
      .when()
          .append(streamId, List.of(
              EventStoreFixture.event(streamId, new Version(2), EventType.of("OrderConfirmed"),
                  new OrderEvent.OrderConfirmed("ord-2"))),
              new Version(1))
          .eventsPersisted()
          .expectEventCount(streamId, 2);
}
```

### Example 3: Asserting the loaded version

`when().load(streamId)` captures the aggregate history so the `then` stage can assert its
version or inspect it directly:

```java
@Test
void load_reportsCurrentVersion() {
  var streamId = StreamId.of(ORDER, AggregateId.of("ord-4"));

  EventStoreFixture.store(TYPES)
      .given()
          .append(streamId, List.of(
              EventStoreFixture.event(streamId, new Version(1), EventType.of("OrderCreated"),
                  new OrderEvent.OrderCreated("ord-4", "cust-9"))))
      .when()
          .load(streamId)
          .expectLoadedVersion(1);
}
```

The `ThenStage` methods:

| Method | Description |
|---|---|
| `eventsPersisted()` | Asserts the `when().append(...)` succeeded (no exception) |
| `expectOptimisticLockException()` | Asserts the `when().append(...)` threw `OptimisticLockException` |
| `expectEventCount(streamId, n)` | Loads the stream and asserts it contains exactly `n` events |
| `expectLoadedVersion(v)` | Asserts the version of the history captured by `when().load(...)` |
| `loadedHistory()` | Returns the `AggregateHistory` captured by `when().load(...)` for custom assertions |
| `getEventStore()` | Returns the underlying store for custom assertions |

---

## Integration Testing with TestContainers

For tests that must run against real PostgreSQL semantics (transaction isolation, advisory
locks, Flyway migrations) use the Testcontainers JUnit Jupiter extension.

Start the PostgreSQL major version you run in production. StreamRune requires 17 or newer — an
older server is refused at startup — so the image below is `postgres:17-alpine`.

Application contexts that share one database must agree on its sagas. The integrations refuse a
start while a saga that is not over, or a saga dead-letter entry, is stored under a saga type no
`SagaRunner` of the context drives: a context with other saga beans than the one before it, or with
none, meets the sagas the earlier one left. Empty `saga_state` and `saga_dead_letters` between such
contexts, or list the other context's types in `streamrune.saga.other-service-types`.

### Gradle dependencies

```kotlin
testImplementation("org.testcontainers:testcontainers-junit-jupiter:2.0.5")
testImplementation("org.testcontainers:testcontainers-postgresql:2.0.5")
testImplementation("org.postgresql:postgresql:42.7.10")
```

### Test class skeleton

```java
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.postgres.PostgresEventStore;
import org.streamrune.postgres.PostgresEventStoreFactory;
import org.streamrune.runtime.StreamRune;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class OrderPostgresIntegrationTest {

  static final AggregateType ORDER = AggregateType.of("order");

  static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerSealed(OrderEvent.class).build();

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer("postgres:17-alpine")
          .withDatabaseName("streamrune_test");

  static PGSimpleDataSource dataSource;

  PostgresEventStore eventStore;
  StreamRune streamRune;

  @BeforeAll
  static void dataSource() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
  }

  @BeforeEach
  void setUp() {
    // create() applies the StreamRune schema (Flyway, on a history table of its own) and
    // validates it, so the empty container database needs no other setup.
    eventStore = new PostgresEventStoreFactory(dataSource, TYPES).create();
    streamRune = StreamRune.builder()
        .eventStore(eventStore)
        .eventTypeRegistry(TYPES)
        .register(ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider())
        .build();
  }

  @AfterEach
  void tearDown() {
    streamRune.close();
    eventStore.close();
  }

  @Test
  void createAndConfirm_persistAcrossRestarts() {
    streamRune.execute(new OrderCommand.CreateOrder("ord-1", "cust-42"));
    streamRune.execute(new OrderCommand.ConfirmOrder("ord-1"));

    // A second store over the same database reads what the first one wrote.
    try (PostgresEventStore restarted = new PostgresEventStoreFactory(dataSource, TYPES).create()) {
      var history = restarted.load(StreamId.of(ORDER, AggregateId.of("ord-1")));
      assertEquals(2, history.events().size());
    }
  }
}
```

The container's database lives as long as the test class, so tests of one class see each other's
streams: give each test its own aggregate ids. `registerSealed(OrderEvent.class)` names every event
the sealed root permits by its simple class name, as `registerEvent(...)` would one at a time.

---

## Testing Projections

Projections implement a single method: `process(List<EventEnvelope>)`. Test them
directly — no runner needed.

### Build test envelopes

```java
import org.streamrune.test.EventStoreFixture;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

AggregateType ORDER = AggregateType.of("order");
StreamId streamId = StreamId.of(ORDER, AggregateId.of("ord-1"));

var envelope = EventStoreFixture.event(
    streamId, new Version(1), EventType.of("OrderCreated"),
    new OrderEvent.OrderCreated("ord-1", "cust-42"));
```

A stream id is the typed pair `order:ord-1`; assert `envelope.aggregateType()` when a test needs to know
which aggregate an event belongs to.

### Happy path test

```java
@Test
void process_buildsReadModel_fromOrderCreated() {
  var projection = new OrderRegistry();
  var streamId   = StreamId.of(ORDER, AggregateId.of("ord-1"));

  projection.process(List.of(
      EventStoreFixture.event(streamId, new Version(1), EventType.of("OrderCreated"),
          new OrderEvent.OrderCreated("ord-1", "cust-42"))));

  assertEquals("NEW", projection.statusFor("ord-1"));
}
```

### Idempotency test

Processing the same event twice must produce the same result (the `AT_LEAST_ONCE_IDEMPOTENT`
contract, and what a dead-letter replay needs under every mode, because it applies a range at least
once):

```java
@Test
void process_isIdempotent_forDuplicateEvents() {
  var projection = new OrderRegistry();
  var streamId   = StreamId.of(ORDER, AggregateId.of("ord-1"));

  var envelope = EventStoreFixture.event(
      streamId, new Version(1), EventType.of("OrderCreated"),
      new OrderEvent.OrderCreated("ord-1", "cust-42"));

  projection.process(List.of(envelope));
  projection.process(List.of(envelope));   // same event again

  // Must still be "NEW" — not doubled, not errored
  assertEquals("NEW", projection.statusFor("ord-1"));
}
```

### Unit-testing a TRANSACTIONAL_LOCAL projection without PostgreSQL

`InMemoryProjectionRepository` (in `streamrune-test`) is a `ProjectionRepository`, a fencing-capable
`AtomicBatchProcessor` and the `OffsetStore` of its own checkpoint in one object, so one instance
plays the parts a `PostgresReadModelStore`'s `JdbcProjectionRepository` and its
`PostgresReadModelCheckpoints` play in production — the
rollback included. Construct the projection over it, pass the same instance to the runner as its
offset store and its processor, and run the projection `TRANSACTIONAL_LOCAL`. The assertions use
AssertJ (`org.assertj:assertj-core`, test scope), which `streamrune-test` does not bring:

```java
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryProjectionRepository;

static final AggregateType ORDER = AggregateType.of("order");   // the aggregate type the events are filed under

record OrderView(String orderId, String status) {}

class OrderProjection extends BaseProjection {
  OrderProjection(ProjectionRepository repository) {
    super(repository, "orders");   // saves under the name it is registered under
  }

  @Override
  public void process(List<EventEnvelope> batch) {
    for (var envelope : batch) {
      if (envelope.event() instanceof OrderEvent.OrderCreated e) {
        save(e.orderId(), new OrderView(e.orderId(), "NEW"));
      }
    }
  }
}

@Test
void transactionalLocal_commitsTheRowAndTheCheckpointTogether() throws Exception {
  var eventStore = new InMemoryEventStore(TYPES);
  var streamId = StreamId.of(ORDER, AggregateId.of("ord-1"));
  eventStore.append(streamId, List.of(EventStoreFixture.event(streamId, new Version(1),
      EventType.of("OrderCreated"), new OrderEvent.OrderCreated("ord-1", "cust-42"))),
      Version.initial());

  var repo = new InMemoryProjectionRepository();           // ProjectionRepository + AtomicBatchProcessor + OffsetStore
  var projection = new OrderProjection(repo);               // extends BaseProjection
  try (var runner = runnerOf(eventStore, repo, projection)) {
    runner.start();                                        // the projection runs on its own thread
    waitUntil(() -> repo.committedOffset(ProjectionName.of("orders")).equals(GlobalOffset.of(1)));
  }

  assertThat(repo.findById(ProjectionName.of("orders"), "ord-1", OrderView.class)).isPresent();
}

static MultiProjectionRunner runnerOf(
    InMemoryEventStore eventStore, InMemoryProjectionRepository repo, BaseProjection projection) {
  return MultiProjectionRunner.builder()
      .eventStore(eventStore)
      .offsetStore(repo)
      .atomicProcessor(repo)
      .register(ProjectionName.of("orders"), projection, ProjectionErrorStrategy.HALT,
          ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
      .build();
}

static void waitUntil(BooleanSupplier reached) throws InterruptedException {
  long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
  while (!reached.getAsBoolean()) {
    if (System.nanoTime() > deadline) {
      throw new AssertionError("not reached within 10 s");
    }
    Thread.sleep(10);
  }
}
```

The rollback: a projection that throws mid-batch leaves neither the row nor the checkpoint.

```java
@Test
void transactionalLocal_rollsBackTheRowAndTheCheckpointTogether() throws Exception {
  // eventStore holds the OrderCreated event of ord-1, appended as above
  var repo = new InMemoryProjectionRepository();
  var attempted = new AtomicBoolean();
  var failing = new BaseProjection(repo, "orders") {
    @Override
    public void process(List<EventEnvelope> batch) {
      save("ord-1", new OrderView("ord-1", "NEW"));         // written in the batch's transaction ...
      attempted.set(true);
      throw new IllegalStateException("projection bug");    // ... and rolled back with it
    }
  };
  try (var runner = runnerOf(eventStore, repo, failing)) {
    runner.start();
    waitUntil(attempted::get);                             // the runner tries the batch again and again
  }                                                       // close() waits for the batch in flight

  assertThat(repo.findById(ProjectionName.of("orders"), "ord-1", OrderView.class)).isEmpty();
  assertThat(repo.committedOffset(ProjectionName.of("orders"))).isEqualTo(GlobalOffset.initial());
}
```

The same runner refuses the projection when the pairing cannot keep the promise — a second
`InMemoryProjectionRepository` as the processor is another store, and
`AtomicBatchProcessor.nonAtomicAtLeastOnce()` cannot hold a transaction — so a test of that wiring
is an `assertThatThrownBy(...).isInstanceOf(IllegalArgumentException.class)` on the builder's
`build()`. Use
`org.streamrune.test.InMemoryOffsetStore` beside `nonAtomicAtLeastOnce()` for an
`AT_LEAST_ONCE_IDEMPOTENT` projection; with `InMemoryProjectionRepository` as the processor, pass the
repository itself as the offset store, because its checkpoint is the one it advances.

`AtomicBatchProcessorContract` (also in `streamrune-test`) is what a custom transactional processor
extends to prove it honours `transactional()` and `fencesCheckpoint()`: a JUnit suite that checks
the handed repository is never `null`, an updater exception commits nothing, the write and the checkpoint become visible
together, a stale epoch and an overlapping batch are rejected before the updater writes, the
updater's exception reaches the caller as the same instance, after-commit actions run only after a
commit and one that throws leaves the batch committed, and `writesTo` holds through a forwarding
proxy.
`InMemoryProjectionRepository` and `JdbcProjectionRepository` both pass it.
`AtomicBatchProcessorFailureContract` has the cases of a write the store refuses while the updater
catches the exception: the batch and the replay fail, commit nothing, and are classified as the
refusal is. It takes four of the same hooks.

The paged reads of `InMemoryProjectionRepository` return what `JdbcProjectionRepository` returns:
`findAll(name, type, pageRequest)` honours the sort and `findAllBy(name, type, filter, pageRequest)`
the filter, with the same text comparison (a decimal number as PostgreSQL prints it), code-point
order, id tiebreak and refusals, `@Encrypted` components included (see
[Reading read models](concepts.md#reading-read-models-pages-filters-and-indexes)), so a query
handler's order and filter are tested without PostgreSQL. It reads a field as the JSON text a mapper
writes — by default one configured as the JDBC repository's default mapper; pass the production
mapper to `new InMemoryProjectionRepository(objectMapper)` when it differs (a naming strategy, a
custom serializer). Like the JDBC repository, it refuses at `save` a read model that mapper cannot
write. Its `declareIndex` checks the keys and records the index without creating anything, and
`declaredIndexes()` returns what was declared, so the wiring that declares indexes runs, and is
asserted, in a test too.

`ProjectionRepositoryQueryContract` (also in `streamrune-test`) is the JUnit suite of those reads
and of index declaration: the filter, the order and its tiebreak, numbers, the paging, the total, a
page past an `int` offset, the field rule, `@Encrypted` components, and `declareIndex`.
`InMemoryProjectionRepository` and `JdbcProjectionRepository` both pass it; extend it, implementing
`repository()`, to prove a repository of your own.

`ProjectionRepositoryBulkContract` is the suite of `findAllById`, `saveAll` and `deleteAllById`: the
order of the result, missing and repeated ids, empty input, refused arguments, a call of thousands
of rows, and the rows, contents and versions the single-row calls would leave. Implement
`repository()`; the other hooks are optional. `supportsBatches()` with `inBatch(name, work)` adds
the commit and the rollback of a batch, and `runsInBatch()` runs every case on the batch's
repository. `runsEachCallInOneTransaction()` (`false` by default) holds a repository to the promise
that a failed `saveAll` leaves none of its rows, which the interface does not make. The suite fails
a call with a read model that holds U+0000, also as the last of thousands of rows: a store that
splits a call and finds the character while it writes is held to the promise across its statements,
one that refuses it before the first statement is not, and no case makes a `deleteAllById` fail.
Cover both in a test of the store. `encryptsReadModels()` with `forgetSubject(subjectId)` adds the
redaction of a forgotten subject.
`supportsStorageOutage()` works as in [Proving a storage backend](#proving-a-storage-backend).
`InMemoryProjectionRepository`, `JdbcProjectionRepository` and `SqliteProjectionRepository` pass it,
and so does a decorator that inherits the three methods.

---

## Testing a listener that dispatches commands

A listener that reacts to an event with a command — a process manager — is tested against a real
bus: `InMemoryCommandBus` runs the decider and stores the events as `VirtualThreadCommandBus` does,
and makes the same check of the bound context first. It names an event by its simple name
(`TestEventTypes.simpleNames()`); when the store's registry names an event otherwise, give the bus
that registry with `eventTypeRegistry(...)`. An event the bus's registry has no name for fails the
command with `UnregisteredEventClassException` before the store is called.

```java
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.test.InMemoryCommandBus;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.SagaEnvelopes;

AggregateType PAYMENT = AggregateType.of("payment");
StreamId payment = StreamId.of(PAYMENT, AggregateId.of("pay-1"));

var inbox = new InMemoryCommandInbox();                  // the store writes it, the bus reads it
var eventStore = new InMemoryEventStore(paymentTypes)    // registers the payment events
    .withCommandInbox(inbox);
CommandBus commandBus = InMemoryCommandBus.builder()
    .eventStore(eventStore)
    .commandInbox(inbox)
    .register(new InMemoryCommandBus.DeciderRegistration<>(
        PAYMENT, CapturePayment.class, c -> AggregateId.of(c.paymentId()), new PaymentDecider()))
    .build();

// The listener under test: it captures a payment the order saga initiated.
EventListener processManager = events -> {
    for (EventEnvelope event : events) {
        if (event.event() instanceof PaymentInitiated initiated) {
            StreamRuneContext.continuing(event).run(() ->
                commandBus.execute(
                    new CapturePayment(initiated.paymentId()),
                    IdempotencyKey.of("capture:" + event.metadata().eventId().value())));
        }
    }
};

// The reply to a command the saga dispatched itself.
EventEnvelope initiated = SagaEnvelopes.causedBy(
    OrderSaga.TYPE, SagaId.of("order-saga-42"), payment, new PaymentInitiated("pay-1"));

processManager.onEvents(List.of(initiated));
processManager.onEvents(List.of(initiated));             // delivered again: answered from the inbox

assertEquals(1, eventStore.load(payment).events().size());
EventMetadata captured = eventStore.load(payment).events().getLast().metadata();
assertEquals(SagaId.of("order-saga-42"), captured.sagaOrigin().sagaId());
assertEquals(1, captured.sagaOrigin().hop());
assertEquals(CausationId.of(initiated.metadata().eventId().value()), captured.causationId());
```

The listener sends its command under an idempotency key, so the bus needs a command inbox, as in
production: the same `InMemoryCommandInbox` goes to the event store with `withCommandInbox(inbox)`,
which records the key together with the events, and to the bus with `commandInbox(inbox)`, which
looks the key up. A repeated key returns the recorded outcome (`idempotentReplay()`) without running
the decider, and a key recorded for another command or stream is refused with
`IdempotencyKeyConflictException`. A bus built without an inbox answers
`supportsIdempotentExecution()` with `false` and refuses the keyed call with
`UnsupportedOperationException`.

`InMemoryEventSubscription` drives such a listener from the store instead of by hand: every
append notifies it and it delivers the new events on the thread that appended. An append made by a
second thread while a delivery is in progress returns at once, and the delivery in progress delivers
its event, in offset order, on its own thread; a delivery that fails leaves the event pending. When
the listener waits for the threads it handed work to, their events are delivered before that
delivery returns; that work must not call `poll()` or need a lock the delivering thread holds. A
`poll()` waits for a delivery in progress and then delivers everything pending. With
`StartPosition.HEAD` as the fourth constructor argument it delivers only the events appended after
`start()`.

### A hand-written `CommandBus` double is a bus of your own

Every shipped command bus and query bus begins a dispatch with
`StreamRuneContext.requireNoForeignReservedCorrelationId()`: a dispatch bound to a correlation id in
the reserved `streamrune:` form that is not the bound saga origin's is refused with
`ReservedCorrelationIdException`. A test double you write — a recording `CommandBus`, a mock — makes
that check only if you put it there. A listener that copies the reserved id of a saga-caused event
into a `RequestContext` of its own, instead of dispatching inside `continuing`, then passes its unit
test against the double and is refused by the bus it runs on in production, on every delivery: the
subscription keeps its checkpoint and delivers the event again without end, the bus logs one `WARN`
per attempt, the poll loop one `ERROR`, and the subscription's health entry stays `DEGRADED`.

Use `InMemoryCommandBus`, or make the check the first statement of the double:

```java
final class RecordingCommandBus implements CommandBus {
    final List<Command> executed = new ArrayList<>();

    @Override
    public boolean supportsIdempotentExecution() {
        return true;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
        return execute(command, null);
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        StreamRuneContext.requireNoForeignReservedCorrelationId();   // what every shipped bus does first
        executed.add(command);
        return new CommandResult(List.of(), null, null, null);
    }
}
```

A custom bus that is more than a double extends `CommandBusProvenanceContract`, which holds the rule
among its cases (see the `streamrune-test` README).

### Envelopes for a saga's reply and for a continuation's

`SagaEnvelopes` builds, without a saga or a bus, the envelope of an event a saga's command or a
continuation stored. It names each event by its simple name (`TestEventTypes.simpleName(type)`),
which is what a command bus on `TestEventTypes.simpleNames()` or on a registry that registers the
event by its simple name stores; a bus whose registry names the event otherwise stores another
name:

| Call | The event it stands for |
|---|---|
| `causedBy(sagaType, sagaId, streamId, event)` | the reply to a command the saga dispatched itself: the saga's origin at hop 0, no causation id |
| `continuationOf(cause, streamId, event)` | the event of a command a listener dispatched inside `StreamRuneContext.continuing(cause)`: the origin of `cause` one hop further, the id of `cause` as the causation id, no user, no baggage |
| `causedBy(sagaType, sagaId, hop, streamId, event)` | the same saga-caused event `hop` continuations away: the last of a chain of `continuationOf` envelopes |
| `metadataCausedBy(sagaType, sagaId)`, `metadataOfContinuation(cause)` | the metadata alone, for an envelope you build at an offset of your choosing |

`continuationOf` binds `continuing(cause)` and asks `InMemoryCommandBus` for the metadata it writes
under those bindings, so a hand-built continuation and a stored one cannot differ. A `SagaRunner`
routes by the origin's saga type and saga id; the hop count and the causation id take no part in
that, so a hop-0 envelope reaches the saga exactly as a continuation's reply does. Build the later
hop where the code under test reads the hop, the causation id, or the stored shape of the event.

Each envelope sits at global offset 0. A `SagaRunner` skips an event at or below the offset its saga
applied last, so append the envelope to an event store first (and read it back), or build an
envelope at a later offset around the metadata. A store refuses the envelope unless its registry
reads the simple name back as the event's class: register the event under its simple name there
(`registerEvent(Class)`), or build the envelope with `new EventEnvelope(...)` and the registry's
`eventTypeOf(event.getClass())`.

---

## Testing a saga with SagaFixture

`SagaFixture` runs a saga without a subscription, an event store or command handlers. `of(...)`
hands your code the saga's own `SagaRunner.Builder`, already wired with an `InMemorySagaStore`, an
`InMemorySagaDeadLetterStore`, a bus that records every command the saga dispatches and executes
none, and a `MutableClock` at `SagaFixture.START`; you add the saga. Each step stores its events at
the next global offset and delivers them as one page through `asEventListener()`, as a subscription
does, and `expectCommands` reads the commands of the latest step. The example is an order saga with
a payment step and a 30-minute deadline, not the saga guide's: it reserves stock for a placed order,
charges the payment once the stock is reserved, and releases the stock when the deadline passes
before the payment is confirmed:

```java
var decider = new OrderSagaDecider();   // a SagaDecider with timeout() of 30 minutes
SagaFixture<OrderSaga.State> saga =
    SagaFixture.of(
            OrderSaga.State.class,
            builder ->
                builder
                    .decider(decider)
                    // OrderSaga.sagaOf answers "no saga" for an order id no saga id can hold
                    .startWhen(event ->
                        event.event() instanceof OrderPlaced e && OrderSaga.sagaOf(e.orderId()).isPresent())
                    .extractSagaId(event ->
                        OrderSaga.sagaOf(((OrderPlaced) event.event()).orderId()).orElseThrow()))
        .withTimeouts(builder -> builder.decider(decider));
StreamId order = StreamId.of(AggregateType.of("order"), AggregateId.of("1"));
SagaId orderSaga = OrderSaga.sagaOf("1").orElseThrow();

saga.when(order, new OrderPlaced("1"))                 // an event a request stored
    .expectCommands(new ReserveStock("1"))
    .expectState(orderSaga, state -> state.status() == SagaStatus.RUNNING)
    .replyingTo(orderSaga, new StockReserved("1"))     // the reply to the saga's own command
    .expectCommands(new ChargePayment("1"))
    .advance(Duration.ofMinutes(31))
    .runTimeouts()                                     // one poll of the SagaTimeoutRunner
    .expectCommands(new ReleaseStock("1"))
    .expectStatus(orderSaga, SagaStatus.COMPENSATED);
```

| Call | What it does |
|---|---|
| `given(events...)`, `when(event)`, `when(streamId, event)` | Steps: deliver stored events. `event(streamId, payload)` builds one as a request stores it (no saga origin, the fixture clock's instant) |
| `replyingTo(sagaId, event)`, `replyingTo(sagaId, streamId, event)` | A step: delivers the reply to a command the saga dispatched (`reply(...)`, from `SagaEnvelopes`, at the fixture clock's instant) |
| `advance(duration)`, `runTimeouts()` | Moves the clock; one poll of the timeout runner `withTimeouts(...)` built over the same stores and clock |
| `redeliver()` | A step: the events of the last delivery again, at the same offsets — what a subscription delivers after a crash before its checkpoint |
| `failing(commandType, failure)` | Every later dispatch of that command type throws: a rejected command, or a compensation that cannot be dispatched |
| `expectCommands(...)`, `expectNoCommands()` | The commands of the latest step, in order |
| `expectState(id, predicate)`, `expectStatus(id, status)`, `expectCompensating(id)`, `expectCompleted(id)`, `expectDeadLettered(id)` | The saga's row and its dead-letter entries |
| `saga(id)`, `dispatched()`, `delivered()`, `runner()`, `sagaStore()`, `deadLetterStore()`, `clock()`, `sagaStoreFaults()` | The parts, for an assertion of your own |

The builder starts with `forwardFence(false)`: the recording bus stores nothing, so it fences
nothing. It also starts with `parallelism(1)`, where a production runner steps up to 4 sagas of a
page at once: the runner steps the sagas of a page one after the other, in page order, on the
test's thread, so `expectCommands` sees the commands of a page in the order of their events. To run
the fixture's sagas in parallel, end the builder customizer above with `.parallelism(4)`, after
`.extractSagaId(...)`: the customizer runs after the fixture's defaults. The events of one saga keep
their order; the commands of different sagas of a page then come in no fixed order, so read them as
a set (`dispatched()`) rather than with `expectCommands`. A runner you wire yourself over
`InMemoryCommandBus` needs `parallelism(1)`, because that bus is not thread-safe (see
[Parallel steps](advanced/saga.md#parallel-steps)).

A crash point of a step is a fault of the saga store the runner writes through:

```java
saga.sagaStoreFaults().crashAfter("createGenesisPending");   // stop after the first write
assertThrows(InjectedFaultException.class, () -> saga.when(order, new OrderPlaced("1")));
saga.redeliver()                                             // the subscription delivers it again
    .expectCommands(new ReserveStock("1"))
    .expectStatus(orderSaga, SagaStatus.RUNNING);
```

The saga guide shows the fixture on its own quick example, a saga without a deadline
([Quick example](advanced/saga.md#quick-example)).

---

## Testing Failure Modes

### DomainException via assertThrows

```java
@Test
void cancelCancelledOrder_throwsDomainException() {
  var decider = new OrderDecider();
  var state   = decider.initialState();

  // Evolve to CANCELLED
  state = decider.evolve(state, new OrderEvent.OrderCreated("ord-1", "cust-42"));
  state = decider.evolve(state, new OrderEvent.OrderCancelled("ord-1", "changed my mind"));

  var cancelledState = state;
  assertThrows(DomainException.class, () ->
      decider.decide(new OrderCommand.CancelOrder("ord-1", "again"),
                     cancelledState));
}
```

### OptimisticLockException via EventStoreFixture

(`ORDER` is the `AggregateType` constant declared above.)

```java
@Test
void concurrentAppend_throwsOptimisticLockException() {
  var streamId = StreamId.of(ORDER, AggregateId.of("ord-x"));

  EventStoreFixture.store(TYPES)
      .given()
          .append(streamId, List.of(
              EventStoreFixture.event(streamId, new Version(1), EventType.of("OrderCreated"),
                  new OrderEvent.OrderCreated("ord-x", "cust-1"))))
      .when()
          .append(streamId, List.of(
              EventStoreFixture.event(streamId, new Version(1), EventType.of("OrderCreated"),
                  new OrderEvent.OrderCreated("ord-x", "cust-2"))),
              Version.initial())
          .expectOptimisticLockException();
}
```

### Store failures and crash points with FaultSchedule

Every store port has a fault-injecting decorator in the kit — `FaultInjectingEventStore`,
`FaultInjectingSagaStore`, `FaultInjectingSagaDeadLetterStore`, `FaultInjectingDeadLetterQueue`,
`FaultInjectingOffsetStore`, `FaultInjectingProjectionDeadLetterStore`,
`FaultInjectingOutboxStore` — that forwards every method of its interface, the default methods included, and consults a
`FaultSchedule` on each call. A method is named by its Java name; the overloads of a name share it:

```java
var faults = FaultSchedule.none()
    .failOnce("append")                 // the next append throws before anything is stored
    .crashAfter("saveOffset");          // the next checkpoint is stored, then the call throws
var events = new FaultInjectingEventStore(new InMemoryEventStore(TYPES), faults);
var offsets = new FaultInjectingOffsetStore(new InMemoryOffsetStore(), faults);

// ... run the code under test, catch InjectedFaultException where the "crash" stops it,
// run it again over the same stores, assert that it converges ...
assertEquals(2, faults.calls("append"));
```

`failAt(method, n)` fails the n-th call, `failAlways(method)` every later one, and
`throwing(() -> new EventStoreException("down", new SQLException()))` replaces
`InjectedFaultException`, to exercise how a transient failure is classified. A misspelled method
name fails where it is written. A flow that writes in more than one step has a crash point after
each write; `crashAfter` stops it there.

### Command bus decorators with FaultInjectingCommandBus

`FaultInjectingCommandBus` does the same for the command bus: both `execute` methods and the two wiring
probes, `supportsIdempotentExecution()` and `sagaFenceStorageIdentity()`, reach the wrapped bus on
the calling thread, and each call consults the `FaultSchedule` (`"execute"` names both `execute`
methods). A saga runner accepts it wherever it accepts the wrapped bus. Subclass it to observe or
fail a command, and hand `super` the command and the key you received:

```java
class CountingBus extends FaultInjectingCommandBus {
  final AtomicInteger keyed = new AtomicInteger();

  CountingBus(CommandBus delegate) {
    super(delegate);
  }

  @Override
  public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
    keyed.incrementAndGet();
    return super.execute(command, key);
  }
}
```

A decorator in application code extends `org.streamrune.core.ForwardingCommandBus` instead: the
same forwarding without a `FaultSchedule`, in `streamrune-core`, and the class the test one extends.
It forwards a method added to `CommandBus` in a later release as well. A decorator that implements
`CommandBus` directly forwards the same four methods itself: one that leaves the probes to their
defaults reports a bus without an inbox and without a saga fence, and `SagaRunner.Builder.build()`
refuses it.

---

## Recording doubles

`RecordingStreamRuneMetrics` records every call of the metrics port under its `MetricNames` meter,
with the tags the call carries; its queries refuse a name outside `MetricNames`:

```java
var metrics = new RecordingStreamRuneMetrics();
// ... build the runner with .metrics(metrics) and drive it ...
metrics.assertIncremented(MetricNames.PROJECTIONS_DEAD_LETTERED,
    MetricNames.TAG_PROJECTION_NAME, "orders");
assertEquals(3, metrics.total(MetricNames.INBOX_SWEPT_ROWS));         // rows, summed
assertEquals(OptionalLong.of(0), metrics.lastGauge(MetricNames.OUTBOX_PENDING));
```

`ScriptedSubscriptionLeadership` is a `SubscriptionLeadership` the test drives through a failover:

```java
var leadership = ScriptedSubscriptionLeadership.granting();   // new ScriptedSubscriptionLeadership() denies until grant()
// ... a runner built with .leadership(leadership) leads ...
leadership.revoke();     // the lease is gone: the runner stands by
leadership.grant();      // free again: the runner takes it, with a greater epoch
assertEquals(2, leadership.acquisitions());
```

---

## Recorded event streams

`EventStreamFixtures` keeps an event stream in a file: record it once from an `InMemoryEventStore`,
check the file in, and replay it into a fresh store in a later test, so a projection runs over a
history nobody rebuilds by hand:

```java
EventStreamFixtures.write(store, Path.of("src/test/resources/orders.json"));   // once

var replayed = new InMemoryEventStore(typeRegistry);
EventStreamFixtures.appendTo(replayed, EventStreamFixtures.read(Path.of("src/test/resources/orders.json")));
```

The file is a JSON array of `{streamId, version, eventType, schemaVersion, payload, metadata}`,
written with sorted keys, so the same stream is always the same file, and its ids, timestamps and
decimal numbers replay unchanged. `appendTo` binds each payload as the store binds a stored one: the
store's `EventTypeRegistry` resolves the type (an unregistered one fails with
`UnknownEventTypeException`) and its upcasters upcast a payload written at an older schema version.
`write` serializes the payloads with a copy of the store's own `ObjectMapper`, so a type that declares its own serializer by annotation
reads back, and leaves the fields of an `@Encrypted` event in the clear: the file holds
them as plain text. `appendTo` binds the payloads as they are, without decrypting, so replaying a
file into a store built with a crypto engine (`new InMemoryEventStore(typeRegistry, cryptoEngine)`)
stores each of those fields encrypted. A fixture file therefore holds personal data as plain text — record
it from synthetic data only, and keep it in test resources.

---

## Proving a storage backend

A backend that stores events in another database implements the storage interfaces of
`streamrune-core`. For each of them `streamrune-test` holds one or more abstract JUnit suites that
test what the interface's javadoc promises: a test class of the backend extends the suite, implements its
factory hooks, and inherits the tests. The shipped stores run the same suites, so a backend that
passes behaves as they do: `InMemoryEventStore` (with and without a command inbox) and
`PostgresEventStore` run `EventStoreContract`, `InMemoryCommandInbox` and `PostgresCommandInbox` run
`CommandInboxContract`, and `InMemoryOffsetStore`, `InMemoryProjectionRepository` and
`PostgresOffsetStore` run `OffsetStoreContract` and `OffsetStoreStartContract`.

```java
@Testcontainers
class MyEventStoreContractTest extends EventStoreContract {

  @Override
  protected EventStore newStore(Setup setup) {
    emptyTheTables();                                    // empty storage, offsets from 1 again
    return build(setup);
  }

  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    return build(newDataSource(), setup);                // the same tables, connections of its own
  }

  private EventStore build(Setup setup) {
    return build(dataSource, setup);
  }

  private EventStore build(DataSource source, Setup setup) {
    return new MyEventStore(source, setup.registry(), setup.crypto(), setup.upcasters(),
        setup.migrations(), new MyCommandInbox(source));
  }
}
```

- `EventStoreContract` — `newStore(setup)` returns an `EventStore` over empty storage with a command
  inbox, built with a `Setup`: the type registry, crypto engine, upcasters and snapshot migrations
  of a deployment (`Setup.defaults()` resolves the suite's types and has no crypto, upcasters or
  migrations). A store built with a registry that holds an `@Encrypted` type and no engine must
  refuse it with an `IllegalStateException` from `newStore`: call
  `EncryptedTypeGuard.check(setup.registry(), setup.crypto())` from `streamrune-crypto-api` in
  your store's constructor to do it with the message of the shipped stores. `reopen(store, setup)` returns a new store over the same data as `store`, built with
  a possibly different setup, as a deployment restarted with another configuration sees what it
  stored before. It covers version assignment, strict conflict detection (an expected version behind or beyond the
  head), the empty append, atomicity (also of appends racing for one version), the absence of
  idempotence by default, the reads, the global head (also while appends run concurrently),
  snapshots, `appendWithKey`, the event type names (an append under a name the registry would not
  read back as the event's class is refused and writes nothing; a name under an alias is stored; a
  renamed class reads its former name; a snapshot is stored under the state's registered name) and
  reopening over stored data. The suite appends
  `EventStoreContract.ContractEvent` under the event type `ContractEvent` and saves
  `EventStoreContract.ContractState` snapshots: a registry-backed store names and resolves both
  through the registry of its `Setup`, on write as on read. The javadoc lets a store leave four capabilities out, answering them with
  `UnsupportedOperationException`; a store that does overrides `supportsIdempotentAppend()`,
  `supportsSnapshots()`, `supportsSnapshotSchemaVersions()` or `supportsLastGlobalOffset()` to return
  `false`, and the suite checks the refusal instead. A store whose snapshots a `SnapshotPurger`
  purges overrides `purgeSnapshot(streamId)` to purge one and return `true`, which runs the purge
  generation cases. The saga forward fence has its own suite, `SagaForwardFenceContract`.
  Three more hooks reach what the SPI cannot. `supportsMultipleInstances()` (`true` by default)
  runs the concurrency cases a second time with their workers split over `store` and a second
  instance from `reopen`, used alongside it as another process of the deployment; a store whose
  storage lives in one process, as the in-memory one, returns `false`. `supportsTransactionalOutbox()`
  (`false` by default) with `outboxOf(store)` checks that the entries `EventStoreContract.OUTBOX_MAPPER` derives are
  stored with their append and never with a refused or replayed one. `supportsCrashInjection()`
  (`false` by default) with `crashAt(store, point)` kills a write at each `EventStoreContract.CrashPoint` (after the key
  claim, the offset reservation, the first event, the first outbox entry or the commit of an append;
  during or after a snapshot save) and checks what a reopened store reads: nothing of a write killed
  before it is durable, all of one killed after, and at most one effect for a keyed append run
  again.
  `PostgresEventStoreContractTest` kills the backend from a row trigger for the points before the
  commit, and from a connection wrapper right after it.
- `EventStoreUpcastingContract` — the same two hooks, `newStore(setup)` and `reopen(store, setup)`. It
  covers what an `EventUpcaster` receives and what binds after it: decimals with every digit and
  trailing zero, times to the nanosecond, bytes, `@Encrypted` text, a mutable map for every step, and
  the upcasters a store refuses when it is built.
- `EventStoreValueContract` — for the values and ids a backend may not store as they are, beside
  `EventStoreContract`, with the same `newStore(setup)`, `reopen(store, setup)` and `supports…()`
  hooks: half of a surrogate pair is stored as `?` in a text and refused as an escape or in the
  subject of an `@Encrypted` field, and ids and idempotency keys that differ in one
  supplementary-plane character are streams and keys of their own.
- `PartitionedReadContract` — for `readGlobalStream(afterOffset, maxCount, partition)`, with the same
  `newStore(setup)`. It covers that the partitions of a count together hold every event once, that no
  event is missing up to `scannedTo`, also while appends run, and that only the end of the stream is
  `drained`. A store that keeps the default of the interface passes it.
- `CommandInboxContract` — `newStore()` returns an `Inboxed` pair: an empty `CommandInbox` and the
  event store whose `appendWithKey` writes its rows (the inbox has no write method of its own).
  `setProcessedAt(inboxed, key, processedAt)` moves a recorded row's processed time, so the
  retention cases age rows without waiting. It covers the recorded result of a processed command,
  the zero-event command, a failed keyed append that records nothing, and `deleteProcessedBefore`
  with its `StopSignal` (no batch once a stop is requested, one whole batch when the stop arrives
  during it). The stop cases seed one row more than `retentionDeleteBatchSize()`, 1000 by default;
  a store with another batch size overrides it, and the PostgreSQL and SQLite suites lower it to 3
  to keep the seeding cheap. The `DeadLetterQueueContract`, `OutboxStoreContract`
  and `SagaDeadLetterStoreContract` retention cases work the same way.
  A pair whose keyed append can be killed overrides `supportsCrashInjection()`, `crashAt(inboxed,
  point)` and `reopen(inboxed)`: a command killed before it is durable leaves no row, one killed
  after is recorded with its events.
- `OffsetStoreContract` — `newStore()` returns an `OffsetStore`. It covers reads, saves, per-name
  isolation, `reset` and the monotonic guard; a store without the guard overrides
  `guardsAgainstRegression()` to return `false`.
- `OffsetStoreStartContract` — for a store that implements `beginAt`, `startOffset` and `discard`,
  beside `OffsetStoreContract`; `newStore()` returns the `OffsetStore`. It covers the first start of
  a name that has never begun, the start that stands afterwards (also a start at `0` on an empty
  store, and of several concurrent ones exactly one), the start a save keeps and a `reset` sets to
  `0`, and `discard`. A store that leaves the three methods to their defaults records no start and
  does not run it.

A store whose storage the suite can fail overrides `supportsStorageOutage()` (`false` by default)
and `storeWithFailingStorage(kind)` in `EventStoreContract`, `CommandInboxContract`,
`OffsetStoreContract`, `OffsetStoreStartContract`,
`OutboxStoreContract`, `SagaStoreContract`, `SagaDeadLetterStoreContract`,
`DeadLetterQueueContract`, `ProjectionDeadLetterStoreContract`, `ProjectionRepositoryQueryContract`,
`ProjectionRepositoryBulkContract`, `AuditStoreContract` and `EventAuditStoreContract`. The hook
returns a store of its own, never one that shares a data source, pool or handle with the store under
test, whose every request for a connection fails as the `StorageFailure` names: `CHECKED` with an
`SQLException`, `UNCHECKED` with an unchecked exception, as a closed pool or an application's routing
data source throws. The cases then check that each read and write throws `EventStoreException` (or a
subtype) with an `SQLException` in its cause chain, the shape the retry classifiers of the framework
read as a failure a retry may heal. The PostgreSQL and SQLite suites implement it; the in-memory
stores have no storage to fail and skip it.

A released suite gets no new case in a minor release, so a backend that passes the suites of one
version passes the same suites of the next. What a release adds is a suite of its own:
`EventStoreValueContract`, `OutboxStoreValueContract`, `DeadLetterQueueValueContract`,
`CryptoKeyStoreSubjectContract`, `CryptoKeyStoreMissingKeyContract`,
`AtomicBatchProcessorFailureContract`, `ProjectionRepositoryBulkContract` and
`OffsetStoreStartContract` in `1.1.0`, and `PartitionedReadContract` in `1.2.0`. Add a test class for each that applies to your backend. A
`@Nested` class inside the test of the first suite can call its factory hooks, as the shipped
stores' tests do.

`InMemoryEventStoreContractTest`, `InMemoryCommandInboxContractTest` and
`InMemoryOffsetStoreContractTest` in `streamrune-test`, and their `Postgres…ContractTest`
counterparts in `streamrune-postgres`, show the factory hooks for the shipped stores. A store that
keeps snapshots overrides `load(StreamId, int)` to honour `EventStore.IGNORE_SNAPSHOT`, also when it
has no snapshot schema versions: the interface's default would read the snapshot.

---

## The kit, type by type

Every public type of `streamrune-test` (package `org.streamrune.test`):

| Type | What it is for |
|---|---|
| `InMemoryEventStore` | An `EventStore` with the semantics of `PostgresEventStore`: optimistic locking, one global order, snapshots, JSON payloads read back through an `EventTypeRegistry`, upcasting and crypto-shredding. |
| `InMemoryEventStoreFactory` | An `EventStoreFactory` that creates `InMemoryEventStore`s over a given `EventTypeRegistry` and optional `CryptoEngine`, for wiring that asks for a factory. |

| `InMemoryCommandBus` | A `CommandBus` without locks, retries or interceptors that runs each decider's `guard` before `decide`; it names events through `eventTypeRegistry(...)`, by their simple name without one, and executes keyed commands with a `commandInbox(...)`. |
| `InMemoryQueryBus` | A `QueryBus` that dispatches by the exact query class. |
| `InMemoryEventSubscription` | An `EventSubscription` with the at-most-once notification semantics of PostgreSQL `LISTEN`/`NOTIFY`, to test push-driven wiring without Docker. |
| `InMemoryOffsetStore` | An `OffsetStore` with the monotonic guard of the PostgreSQL one. |
| `InMemoryProjectionRepository` | A `ProjectionRepository`, a fencing `AtomicBatchProcessor` and its own checkpoint in one object, to run a `TRANSACTIONAL_LOCAL` projection without PostgreSQL. |
| `InMemoryProjectionDeadLetterStore` | A `ProjectionDeadLetterStore`; `all()` returns every entry for an assertion. |
| `InMemoryCommandInbox` | A `CommandInbox`; the in-memory event store appends and claims under one lock. |
| `InMemoryDeadLetterQueue` | A `DeadLetterQueue` that stamps `publishedAt` from the `Clock` it is given and refuses JSON the databases cannot store: U+0000, a number `numeric` cannot hold, half of a surrogate pair written as an escape. The PostgreSQL and SQLite queues also refuse text that is not JSON; this one stores it. |
| `InMemoryOutboxStore` | An `OutboxStore` with the claim, lease and ordering rules of `PostgresOutboxStore`, its retry times taken from the `Clock` it is given. A saved entry starts as a new one, `PENDING` without attempts, whatever state it carries: for a `FAILED` or `DELIVERED` one, claim it with `loadPending` and mark it. It keeps the `createdAt` it is given, where the databases stamp their own time. `all()` returns the entries in the order they were saved. |
| `FaultInjectingOutboxStore` | An `OutboxStore` that forwards every call to a delegate and injects the faults of a `FaultSchedule`; or override one method to make that call fail, block or record. |
| `FaultInjectingEventStore`, `FaultInjectingSagaStore`, `FaultInjectingSagaDeadLetterStore`, `FaultInjectingDeadLetterQueue`, `FaultInjectingOffsetStore`, `FaultInjectingProjectionDeadLetterStore` | The same for the other store ports: every method forwarded, the default methods included, each call consulting the `FaultSchedule`. |
| `FaultInjectingCommandBus` | A `CommandBus` that forwards both `execute` methods and the wiring probes `supportsIdempotentExecution()` and `sagaFenceStorageIdentity()` to a delegate on the calling thread, each call consulting the `FaultSchedule`; the base class of a bus decorator in a test. It extends `ForwardingCommandBus` of `streamrune-core`, the base class of a bus decorator in an application. |
| `FaultSchedule` | The faults a fault-injecting store injects — `failOnce`, `failAt`, `failAlways`, `crashAfter`, `throwing` — and the count of every call. |
| `InjectedFaultException` | What a `FaultSchedule` throws unless it names another failure. |
| `RecordingStreamRuneMetrics` | A `StreamRuneMetrics` that records every call under its `MetricNames` meter and tags; `assertIncremented`, `count`, `total`, `lastGauge`. |
| `ScriptedSubscriptionLeadership` | A `SubscriptionLeadership` the test grants, denies and revokes, counting attempts, acquisitions and resignations; `granting()` starts granting, the constructor denying. |
| `InMemorySagaStore` | A `SagaStore` that keeps the state objects themselves and stamps their times from the `Clock` it is given. It writes no JSON, so it also keeps state the PostgreSQL and SQLite stores refuse, where the runner quarantines the event: U+0000 in a string (a `char` component left at its default is one), a number `numeric` cannot hold, half of a surrogate pair written as an escape. Test a saga whose state can hold such a value on the store it runs on. |
| `InMemorySagaDeadLetterStore` | A `SagaDeadLetterStore` whose `publish` is an upsert per saga, saga type and event offset, as in PostgreSQL. `all()` returns the entries by event offset. |
| `InMemoryCryptoEngine` | An AES-256-GCM `CryptoEngine` with its keys in memory and the terminal erasure of the production engines. |
| `MutableClock` | A `Clock` the test sets and advances: retry backoff, timeouts and timestamps without sleeping. |
| `DeciderFixture` | Given events, when a command, then events or a domain exception, for a decider. |
| `EventStoreFixture` | Given/when/then over an event store's appends; `event(...)` builds a test envelope. |
| `ProjectionFixture` | Feeds a projection events in sequence and asserts on its state. |
| `SagaFixture` | Given events, when an event, then the commands a saga dispatched and its state, over in-memory stores, a recording bus and a `MutableClock`. |
| `EventStreamFixtures` | Writes the events of an `InMemoryEventStore` to a JSON file, reads it back, and appends it to a fresh store. |
| `TestEventTypes` | `simpleNames()`: an `EventTypeRegistry` for a command bus that names any class by its simple name and resolves the names it has handed out; `simpleName(type)`: the name alone. Not for a store, whose `@Encrypted` check runs over the types its registry lists when it is built. |
| `SagaEnvelopes` | The metadata and envelopes of the events a saga's commands, and the commands of a continuation, produce. |
| `EventPayloadAssertions` | `assertRoundTrips(event)` and `assertUpcastBinds(...)`: an event that writes what it cannot read, or an upcaster that writes a misspelled key, fails the test instead of a read in production. |
| `EventStoreUpcastingContract` | The contract suite of what an `EventStore` hands to an `EventUpcaster` and binds after it: exact decimals and times, `@Encrypted` text, a mutable map for every step, the upcasters a store refuses. |
| `AtomicBatchProcessorContract` | The contract suite of a transactional, fencing `AtomicBatchProcessor` (`transactional()`, `fencesCheckpoint()`); extend it to prove a custom processor. |
| `AtomicBatchProcessorFailureContract` | The contract suite beside `AtomicBatchProcessorContract`: that a batch or a replay whose updater catches a refused write fails, commits nothing and is classified as the refusal is. |
| `ProjectionRepositoryQueryContract` | The contract suite of a `ProjectionRepository`'s paged reads and index declaration: filter, numbers, code-point order with the id tiebreak, paging, totals, the field rule, `@Encrypted` components. |
| `ProjectionRepositoryBulkContract` | The contract suite of a `ProjectionRepository`'s bulk methods `findAllById`, `saveAll` and `deleteAllById`: result order, versions, refused arguments, and the commit and rollback of a batch. |
| `CommandBusProvenanceContract` | The contract suite of where a `CommandBus` takes an event's saga origin and causation id from; extend it for a custom bus. |
| `OutboxStoreContract` | The contract suite of every `OutboxStore`: status transitions, both ordering modes, retention and replay. |
| `OutboxStoreValueContract` | The contract suite beside `OutboxStoreContract`: that an `OutboxStore` stores a saved entry as a new one, whatever delivery state it carries, and refuses a payload with half of a surrogate pair written as an escape. |
| `SagaStoreContract` | The contract suite of every `SagaStore`: the recovery state a saga runner, step executor and replayer depend on. |
| `SagaDeadLetterStoreContract` | The contract suite of every `SagaDeadLetterStore`: stored facts win, and the shield decides what retention removes. |
| `SagaForwardFenceContract` | The contract suite of an `EventStore` that fences a saga's forward command against the rows of a `SagaStore`. |
| `EventStoreContract` | The contract suite of every `EventStore`: versions, conflicts, atomicity, reads, the global head, snapshots and the idempotent append; extend it to prove a custom store. |
| `EventStoreValueContract` | The contract suite beside `EventStoreContract`: what an `EventStore` does with half of a surrogate pair in a text or a subject, and with ids and idempotency keys that differ in one supplementary-plane character. |
| `PartitionedReadContract` | The contract suite beside `EventStoreContract`: what the read of one partition of the global stream returns, and how far it says it looked. |
| `CommandInboxContract` | The contract suite of every `CommandInbox`, written through the keyed append of its event store: the recorded result and retention. |
| `DeadLetterQueueContract` | The contract suite of every `DeadLetterQueue`: newest-first read, retry bookkeeping, counts, lookup by idempotency key and retention. |
| `DeadLetterQueueValueContract` | The contract suite beside `DeadLetterQueueContract`: that a `DeadLetterQueue` refuses a payload PostgreSQL's `jsonb` cannot store with `UnstorableValueException`, and stores nothing. |
| `CommandNamesContract` | The contract suite of the names a `VirtualThreadCommandBus` stores its commands under, over one backend's event store, command inbox and dead letter queue: inbox rows, dead-letter entries, a keyed re-send after a class rename, a replay through an alias. |
| `StoredNamesAssertion` | Compares the command, event, state and saga names an application writes with a names file it commits, and names the pin or alias that fixes a mismatch. |
| `AuditStoreContract`, `EventAuditStoreContract` | The contract suites of the audit sinks: what `save` accepts, the one-entry-per-`eventId` rule and the atomic `saveAll`. |
| `CryptoKeyStoreContract`, `ForgottenSubjectStoreContract` | The contract suites of a crypto engine that keeps per-subject keys and tombstones itself (per-subject keys, terminal erasure, `reinstate`, the ciphertext bound `maxCiphertextLength`; a heap-only engine skips the restart cases) and of a `ForgottenSubjectStore` (idempotent tombstones, first-write-wins evidence, durability across a restart). |
| `CryptoKeyStoreSubjectContract` | The contract suite beside `CryptoKeyStoreContract`: that subjects whose ids differ in one supplementary-plane character have keys of their own. |
| `CryptoKeyStoreMissingKeyContract` | The contract suite beside `CryptoKeyStoreContract`: that a key missing without a record of its erasure is a `CryptoOperationException`, and an erased one a `KeyNotFoundException`. |
| `CommandAuditQueryContract`, `EventAuditQueryContract`, `ComplianceReportQueryContract` | The contract suites of the audit reads: filters, inclusive time windows, order, paging, the causal chain and the compliance totals. |
| `ProjectionDeadLetterStoreContract` | The contract suite of every `ProjectionDeadLetterStore`: oldest-first reads, per-projection isolation, discard and the backlog count. |
| `OffsetStoreContract` | The contract suite of every `OffsetStore`: reads, saves, `reset` and the monotonic guard. |
| `OffsetStoreStartContract` | The contract suite of an `OffsetStore` that records where a projection begins: `beginAt`, `startOffset`, `discard`, and the start `reset` records. |
| `StorageFailure` | How the storage of a store fails in the storage-outage cases of the contract suites: `CHECKED` (an `SQLException`) or `UNCHECKED` (an unchecked exception from the data source). |
| `NativeReflectionTypes` | Derives from code the StreamRune types a GraalVM native image registers for reflection; the integrations' native-hint tests compare their hints with it. |
| `ShippedMigrationScripts` | Lists the Flyway migration scripts StreamRune ships, from the class path, so a native-image test can check each is a registered resource. |
| `UnregisteredSealedTypes` | Builds a sealed type that looks like one a native image did not register (`isSealed()` with no permitted subclasses), to test the code that refuses it. |

A test that controls time passes a `MutableClock` to the store it exercises and advances it:

```java
var clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
var outbox = new InMemoryOutboxStore(clock);
outbox.save(OutboxEntry.pending(
    OutboxEntryId.of("entry-1"), "{\"orderId\":\"1\"}", "OrderPlaced",
    StreamId.of(AggregateType.of("order"), AggregateId.of("1"))));

OutboxEntry claimed = outbox.loadPending(10).getFirst();
outbox.markRetry(claimed.id(), 1, "timeout", Duration.ofSeconds(5), outbox.claimedBy());
assertTrue(outbox.loadPending(10).isEmpty());            // its retry time is 5 s away

clock.advance(Duration.ofSeconds(5));
assertEquals(1, outbox.loadPending(10).size());          // and has come
```

The runners, the outbox poller, the subscriptions and `StreamRune` take a clock as well:
`clock(Clock)` on their builders decides the timestamps they record and the durations they measure
(without one they read the system clock and time with `System.nanoTime()`, and a system clock such
as `Clock.systemUTC()` leaves the timing on `System.nanoTime()` too):

```java
var subscription = PollingEventSubscription.builder()
    // ... the store, the offsets, a listener that advances the clock by 250 ms ...
    .metrics(metrics)
    .clock(clock)
    .build();
// streamrune.subscriptions.delivery.latency records 250 ms for that delivery
```

A started `ScheduledProjectionRunner` sleeps in real time for the distance its clock computes to the
next fire: advancing the clock does not make it fire, so a test reads the next fire from `status()`
without starting the runner.

A test of what happens when one store call fails schedules the fault, or overrides that call alone:

```java
var failingDelivery =
    new FaultInjectingOutboxStore(new InMemoryOutboxStore(), FaultSchedule.none().failOnce("markDelivered"));

var customised =
    new FaultInjectingOutboxStore(new InMemoryOutboxStore()) {
      @Override
      public boolean markDelivered(OutboxEntryId id, String claimedBy) {
        throw new IllegalStateException("simulated crash after the publish");
      }
    };
```

A test of an event class or an upcaster binds the payload the way the event store does:

```java
OrderPlaced placed = new OrderPlaced("order-1", "SKU-A", 2);
EventPayloadAssertions.assertRoundTrips(placed);
String storedAtVersion1 = """
    {"orderId": "order-1", "sku": "SKU-A"}
    """;
EventPayloadAssertions.assertUpcastBinds(
    new OrderPlacedUpcaster(), storedAtVersion1, 1, OrderPlaced.class);
```

Give `assertUpcastBinds` the stored JSON as text: the steps then receive the value types they receive
in production, a decimal as a `BigDecimal` for example, so a cast to `Double` fails in the test. The
overload that takes a `Map` passes on the values the test put there.

---

## Test Dependency Matrix

| Test type | Modules required | Database? |
|---|---|---|
| Decider unit test | `streamrune-core` | No |
| DeciderFixture test | `streamrune-test` | No |
| Integration test (in-memory) | `streamrune-core`, `streamrune-runtime`, `streamrune-test` | No |
| EventStoreFixture test | `streamrune-test` | No |
| Projection unit test | `streamrune-core`, `streamrune-test` | No |
| Saga test (`SagaFixture`) | `streamrune-test` (it brings `streamrune-runtime`) | No |
| `TRANSACTIONAL_LOCAL` projection test (runner, rollback) | `streamrune-core`, `streamrune-runtime`, `streamrune-test`, AssertJ | No |
| Postgres integration test | `streamrune-postgres`, TestContainers | Yes (container) |

---

## What Next?

| Guide | Description |
|---|---|
| [concepts.md](concepts.md) | CQRS/ES theory and the Decider pattern |
| [getting-started.md](getting-started.md) | Build a full application from scratch |
| [streamrune-ecommerce-demo](https://github.com/StreamRune/streamrune-ecommerce-demo) (separate repository) | Real-world domain with projections and three frameworks |
