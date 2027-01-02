# StreamRune Test

In-memory event store and test fixtures for StreamRune.

## Overview

Provides `InMemoryEventStore` for unit tests, fixtures that simplify testing deciders, projections and sagas, in-memory doubles of the other framework stores and buses (`InMemoryCommandBus`, `InMemoryQueryBus`, `InMemorySagaStore`, `InMemoryDeadLetterQueue`, `InMemoryCryptoEngine`, …), fault-injecting forwarding stores and a fault-injecting command bus, and recording doubles of the metrics port and the leadership.

## Installation

```groovy
// build.gradle
testImplementation("org.streamrune:streamrune-test:1.1.1")
```

```kotlin
// build.gradle.kts
testImplementation("org.streamrune:streamrune-test:1.1.1")
```

> A release resolves from `https://maven.streamrune.com`: see
> [Add StreamRune](../docs/guide/getting-started.md#add-streamrune). The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../README.md#preview-builds). The [CHANGELOG](../CHANGELOG.md) says what
> each release contains.

## InMemoryEventStore

Thread-safe in-memory implementation of `EventStore` that mirrors `PostgresEventStore`'s observable semantics: strict optimistic locking, serialized global ordering, snapshots with schema versions (`withMigrations(...)` for snapshot migrations) and upcasting on read (`withUpcasters(...)`). Like `PostgresEventStore` it stores JSON, not object references: `new InMemoryEventStore(typeRegistry)` (or `new InMemoryEventStore(typeRegistry, cryptoEngine)`, which a registry with an `@Encrypted` type requires: without an engine the store refuses it, as `PostgresEventStore` does) serializes every event, its metadata and every snapshot state on write and reads them back through the `EventTypeRegistry`; like the real stores it refuses an append under a name its registry would not read back as the event's class and stores a snapshot under the name the registry gives the state class, so type registration, Jackson mapping, `@Encrypted` fields and crypto-shredding are exercised in every unit test. Use in unit tests — events are lost on JVM shutdown. `withCommandInbox(inbox).withSagaStore(sagaStore)` wires the command inbox and the `InMemorySagaStore` whose entries a saga's forward command is fenced against, as `PostgresEventStore` fences it against `saga_state`: a keyed append with a saga origin is refused (`SagaForwardFencedException`, nothing stored, key unclaimed) once that saga's entry carries a compensation episode stamp, is terminal or is gone.

```java
var typeRegistry = SimpleEventTypeRegistry.builder()
    .registerEvent(OrderPlaced.class)
    .build();
var store = new InMemoryEventStore(typeRegistry);


StreamId streamId = StreamId.of(AggregateType.of("order"), AggregateId.of("order-1"));
// EventStoreFixture.event(...) fills in test metadata; the store assigns version and offset on append.
var envelope = EventStoreFixture.event(
    streamId, new Version(1), new EventType("OrderPlaced"),
    new OrderPlaced("order-1", "SKU-A", 2));

store.append(streamId, List.of(envelope), Version.initial());
var history = store.load(streamId);

assertEquals(1, history.events().size());
```

## Test Fixtures

| Fixture | Purpose |
|---|---|
| `EventStoreFixture` | Given/when/then for event-store appends; `event(...)` builds test envelopes |
| `DeciderFixture` | Given/when/then testing for deciders |
| `ProjectionFixture` | Test projections with events fed in sequence |
| `InMemoryEventStoreFactory` | `EventStoreFactory` for DI environments |
| `InMemoryCommandBus` | Minimal `CommandBus` (no locking, retries, interceptors or metrics) that names every command as the runtime bus does — derived from its registrations, with the `CommandNames` given to `commandNames(...)`, an unnamed class refused before its state is loaded — and every event through the registry given to `eventTypeRegistry(...)` (by its simple name, `TestEventTypes.simpleNames()`, without one; an event the registry has no name for fails the command with `UnregisteredEventClassException` before the store is called), runs each decider's `guard` before `decide`, like the runtime bus, executes a keyed command when it has the event store's `InMemoryCommandInbox` (`commandInbox(inbox)`, and `withCommandInbox(inbox)` on the store), and refuses a dispatch bound to a reserved correlation id that is not the bound saga origin's (`ReservedCorrelationIdException`), like every shipped bus. Test a listener that dispatches commands against it rather than against a hand-written `CommandBus` double: a double makes that check only when its `execute` begins with `StreamRuneContext.requireNoForeignReservedCorrelationId()` |
| `InMemoryQueryBus` | Minimal `QueryBus`; makes the same check of the bound correlation id before it looks up a handler |
| `InMemoryProjectionRepository` | A `ProjectionRepository`, a fencing-capable `AtomicBatchProcessor` and the `OffsetStore` of its own checkpoint in one object: pass the same instance as the projection's repository and the runner's `offsetStore(...)`/`atomicProcessor(...)` to run a `TRANSACTIONAL_LOCAL` projection, rollback included, without PostgreSQL; its paged reads sort and filter as `JdbcProjectionRepository` does |
| `InMemoryOffsetStore` | `OffsetStore` for a runner on `AtomicBatchProcessor.nonAtomicAtLeastOnce()` (`AT_LEAST_ONCE_IDEMPOTENT` projections); mirrors the monotonic guard |
| `AtomicBatchProcessorContract` | Abstract JUnit contract suite of what `AtomicBatchProcessor.transactional()` and `fencesCheckpoint()` promise; `InMemoryProjectionRepository`, `JdbcProjectionRepository` and `SqliteReadModelStore` pass it — extend it to prove a custom transactional processor |
| `AtomicBatchProcessorFailureContract` | Abstract JUnit contract suite beside `AtomicBatchProcessorContract`: that a batch or a replay whose updater catches a refused write fails, commits nothing and is classified as the refusal is |
| `ProjectionRepositoryQueryContract` | Abstract JUnit contract suite of the paged reads and index declaration of a `ProjectionRepository` (filter, numbers, code-point order with the id tiebreak, paging, totals, the field rule, `@Encrypted` components, `declareIndex`); `InMemoryProjectionRepository`, `JdbcProjectionRepository` and `SqliteProjectionRepository` pass it — implement `repository()` |
| `ProjectionRepositoryBulkContract` | Abstract JUnit contract suite of the bulk methods of a `ProjectionRepository` (`findAllById`, `saveAll`, `deleteAllById`: result order, missing and repeated ids, versions, refused arguments, commit and rollback of a batch); `InMemoryProjectionRepository`, `JdbcProjectionRepository` and `SqliteProjectionRepository` pass it — implement `repository()`, and the optional hooks for a batch, for a call that is one transaction and for a storage outage |
| `TestEventTypes` | `simpleNames()` returns a new `EventTypeRegistry` for a command bus that names any event or state class by its simple name and resolves the names it has handed out; two classes with one simple name are refused, naming both. `simpleName(type)` is the name alone. Not a store's registry: a store checks the `@Encrypted` types its registry lists when it is built, and this one lists only the classes named so far — give a store a `SimpleEventTypeRegistry` |
| `SagaEnvelopes` | `metadataCausedBy(sagaType, sagaId)` and `causedBy(sagaType, sagaId, streamId, event)` build the metadata and the envelope (the event named by its simple name) of an event a saga's own command produced (`EventMetadata.sagaOrigin` at hop 0), to feed a saga, a projection or a listener under test. `metadataOfContinuation(cause)` and `continuationOf(cause, streamId, event)` build those of an event a listener's command produced inside `StreamRuneContext.continuing(cause)` — the origin of `cause` one hop further, the id of `cause` as `causationId` — taken from `InMemoryCommandBus` under the bindings of `continuing`, and `causedBy(sagaType, sagaId, hop, streamId, event)` chains `hop` continuations. A `SagaRunner` routes all of them alike: the hop takes no part in routing. An envelope sits at global offset 0: append it to the event store first (or build an envelope at a later offset around `metadataCausedBy`) before handing it to a `SagaRunner` that already applied an event, which skips offsets it has passed. A store accepts such an envelope only if its registry reads the simple name back as the event's class: register the event under its simple name there, or build the envelope with `new EventEnvelope(...)` and the registry's `eventTypeOf(event.getClass())` |
| `CommandBusProvenanceContract` | Abstract JUnit contract suite of where a `CommandBus` takes `EventMetadata.sagaOrigin` and `causationId` from (the bound `StreamRuneContext.CAUSE` and nothing else: with no cause bound an event carries neither, whatever its baggage holds) and of what a command executed inside `StreamRuneContext.continuing(event)` stores (the event's id as `causationId`, its origin one hop further, no user). `InMemoryCommandBus` and `VirtualThreadCommandBus` pass it — extend it and implement `newBus(eventStore)` for a custom bus. What it requires of the bus: (1) with no cause bound, no stored event carries an origin or a causation id, whatever the correlation id, baggage, user, captured authority or saga flag; (2) a bound cause decides both for every stored event; (3) inside `continuing` the bus stores what that helper binds; (4) with a saga origin bound the stored correlation id is the origin's reserved one, whatever id the bound context holds, so a stored event has a reserved correlation id if and only if it has an origin; (5) a dispatch bound to a reserved correlation id that is not the bound origin's — no origin, or another saga's — throws `ReservedCorrelationIdException` and stores nothing, also inside a continuation of an event that holds a reserved correlation id and no origin (call `StreamRuneContext.requireNoForeignReservedCorrelationId()` first); (6) a task wrapped with `StreamRuneContext.wrap` inside a saga dispatch executes on another thread without being refused; (7) a context bound to `null` is no context — the command executes with no user, a non-reserved correlation id of the bus's own and no origin |
| `SagaStoreContract`, `SagaDeadLetterStoreContract` | Abstract JUnit contract suites the shipped saga stores pass; extend one and implement its `newStore(...)` factory method(s) to run it against a custom `SagaStore` / `SagaDeadLetterStore` |
| `SagaForwardFenceContract` | Abstract JUnit contract suite of an `EventStore` that fences a saga's forward command against the rows of a `SagaStore`; extend it to prove a custom event store |
| `OutboxStoreContract` | Abstract JUnit contract suite every `OutboxStore` honours (status transitions, both ordering modes, retention, replay); `InMemoryOutboxStore`, `PostgresOutboxStore` and `SqliteOutboxStore` pass it |
| `OutboxStoreValueContract` | Abstract JUnit contract suite beside `OutboxStoreContract`: that an `OutboxStore` stores a saved entry as a new one, whatever delivery state it carries, and refuses a payload with half of a surrogate pair written as an escape |
| `EventStoreContract` | Abstract JUnit contract suite every `EventStore` honours (version assignment, strict conflict detection, empty appends, atomicity, no idempotence by default, reads, the global head, snapshots, `appendWithKey`, event type names); `InMemoryEventStore`, `PostgresEventStore` and `SqliteEventStore` pass it — extend it and implement `newStore()` to prove a custom store; a store that leaves out a capability the javadoc lets it leave out overrides its `supports…()` hook to return `false`, and `purgeSnapshot(streamId)` runs the purge-generation cases for a store with a `SnapshotPurger`; `supportsMultipleInstances()` (on by default), `supportsTransactionalOutbox()` and `supportsCrashInjection()` (off by default) run the cases with a second instance, the outbox and killed writes |
| `EventStoreUpcastingContract` | Abstract JUnit contract suite of what an `EventStore` hands to an `EventUpcaster` and binds after it: exact decimals, times to the nanosecond, bytes and `@Encrypted` text, a mutable map for every step, and the upcasters a store refuses (an unknown event type, a current version below 1); implement `newStore(Setup)` and `reopen(store, Setup)` as for `EventStoreContract` |
| `EventStoreValueContract` | Abstract JUnit contract suite beside `EventStoreContract`: what an `EventStore` does with half of a surrogate pair in a text or a subject, and with ids and idempotency keys that differ in one supplementary-plane character |
| `PartitionedReadContract` | Abstract JUnit contract suite beside `EventStoreContract`: what `readGlobalStream(afterOffset, maxCount, partition)` returns, and how far it says it looked; implement `newStore(Setup)` |
| `CommandInboxContract` | Abstract JUnit contract suite every `CommandInbox` honours, written through the `appendWithKey` of its event store (the recorded result, the zero-event command, a failed keyed append records nothing, `deleteProcessedBefore`); `InMemoryCommandInbox`, `PostgresCommandInbox` and `SqliteCommandInbox` pass it — implement `inbox()` and `eventStore()` |
| `DeadLetterQueueContract` | Abstract JUnit contract suite every `DeadLetterQueue` honours (newest-first read, find, discard, retry bookkeeping, counts, lookup by idempotency key, retention); `InMemoryDeadLetterQueue`, `PostgresDeadLetterQueue` and `SqliteDeadLetterQueue` pass it — implement `newQueue()` |
| `DeadLetterQueueValueContract` | Abstract JUnit contract suite beside `DeadLetterQueueContract`: that a `DeadLetterQueue` refuses a payload PostgreSQL's `jsonb` cannot store with `UnstorableValueException`, and stores nothing; `InMemoryDeadLetterQueue`, `PostgresDeadLetterQueue` and `SqliteDeadLetterQueue` pass it — implement `newQueue()` |
| `CommandNamesContract` | Abstract JUnit contract suite of the names a `VirtualThreadCommandBus` stores its commands under, over one backend's event store, command inbox and dead letter queue: the inbox row and the dead-letter entry hold the registry's name, a keyed re-send after a class rename is answered from the inbox with a pin or an alias and is an `IdempotencyKeyConflictException` stamped `UNKNOWN` without, two overlapping sends under two names are answered as a replay, and a dead-letter entry under a former name replays through an alias; the in-memory, PostgreSQL (both append modes) and SQLite backends pass it — implement `openStores()` |
| `StoredNamesAssertion` | Compares a bus's `commandTypes()`, an `EventTypeRegistry` and the application's sagas (`sagas(orchestrators)` and `sagaDeciders(deciders)`, each one's `sagaType()`) with a names file the application commits (`command <name>`, `event <name>`, `state <name>`, `saga <name>`) and fails with the pin or alias line that fixes a mismatch; `render()` writes the file |
| `AuditStoreContract`, `EventAuditStoreContract` | Abstract JUnit contract suites of the write-only audit sinks: what `AuditStore.save` accepts (every outcome, query-origin and subject entries, a repeated `commandId`) and `EventAuditStore`'s one-entry-per-`eventId` rule with atomic `saveAll`; `InMemoryEventAuditStore`, `PostgresEventAuditStore` and `SqliteEventAuditStore` pass `EventAuditStoreContract`; `PostgresAuditStore` and `SqliteAuditStore` pass `AuditStoreContract` (the command side has no in-memory store) — implement `newStore()` |
| `CommandAuditQueryContract`, `EventAuditQueryContract`, `ComplianceReportQueryContract` | Abstract JUnit contract suites of the audit reads over what a writer stored (filters, inclusive time windows, `occurredAt`-ascending order, paging, the causal chain, the compliance totals over a known fixture); `InMemoryEventAuditStore`, `InMemoryComplianceReportQuery`, the Postgres queries and the SQLite queries pass them; implement `writer()` and `query()` over shared storage |
| `ProjectionDeadLetterStoreContract` | Abstract JUnit contract suite every `ProjectionDeadLetterStore` honours (oldest-first reads, per-projection isolation, discard, backlog count); `InMemoryProjectionDeadLetterStore`, `PostgresProjectionDeadLetterStore` and `SqliteProjectionDeadLetterStore` pass it — implement `newStore()` |
| `OffsetStoreContract` | Abstract JUnit contract suite every `OffsetStore` honours (reads, saves, per-name isolation, `reset`, the monotonic guard); `InMemoryOffsetStore`, `InMemoryProjectionRepository`, `PostgresOffsetStore`, `SqliteOffsetStore` and `SqliteReadModelCheckpoints` pass it — implement `newStore()`, and override `guardsAgainstRegression()` for a store without the guard |
| `OffsetStoreStartContract` | Abstract JUnit contract suite of an `OffsetStore` that records where a projection begins (`beginAt` once per name, also when called concurrently, `startOffset`, `discard`, the start `reset` records); the stores that pass `OffsetStoreContract` pass it — implement `newStore()`. A store that leaves the three methods to their defaults does not run it |
| `StorageFailure` | How `storeWithFailingStorage(kind)` of a contract suite fails a store's storage: `CHECKED` (an `SQLException`) or `UNCHECKED` (an unchecked exception from the data source); a suite whose store overrides `supportsStorageOutage()` checks that every call then throws `EventStoreException` with an `SQLException` in its cause chain |
| `CryptoKeyStoreContract` | Abstract JUnit contract suite every key-store-backed `CryptoEngine` honours (keys minted per subject and kept across a restart, terminal and idempotent `deleteKey`, `reinstate` without bringing old ciphertext back, subject isolation, concurrent first use, a `maxCiphertextLength` that bounds every ciphertext); `PostgresCryptoEngine`, `FileSystemCryptoEngine`, `InMemoryCryptoEngine` and `CachedCryptoEngine` (over the in-memory engine) pass it (also an `encrypt` racing `deleteKey` and the tampered-ciphertext and per-subject `reinstate` rules) — implement `newEngine()` and `sameKeysNewInstance(engine)`, and override `durable()` to return `false` for an engine whose keys do not survive a restart |
| `CryptoKeyStoreSubjectContract` | Abstract JUnit contract suite beside `CryptoKeyStoreContract`: that subjects whose ids differ in one supplementary-plane character have keys of their own |
| `CryptoKeyStoreMissingKeyContract` | Abstract JUnit contract suite beside `CryptoKeyStoreContract`: that a key missing without a record of its erasure is a `CryptoOperationException`, and an erased one a `KeyNotFoundException` |
| `ForgottenSubjectStoreContract` | Abstract JUnit contract suite every `ForgottenSubjectStore` honours (idempotent forget and reinstate, first-write-wins `forgottenAt` and key-creation evidence, null arguments, concurrent erasure, durability across a restart); `InMemoryForgottenSubjectStore` and `JdbcForgottenSubjectStore` pass it (for a store that tracks the first-forget instant and the key-creation evidence) — implement `newStore()`, and for a durable store override `durable()` and `sameStateNewInstance(store)` |
| `InMemoryOutboxStore` | `OutboxStore` with the claim, lease and ordering rules of `PostgresOutboxStore`; retry times come from the `Clock` it is given; a saved entry starts as a new one, whatever delivery state it carries, and `all()` returns the entries in the order they were saved |
| `FaultSchedule` | The faults a fault-injecting store injects, by the Java name of the method: `failOnce`, `failAt(method, n)` and `failAlways` throw before the delegate runs, `crashAfter` lets the delegate write and then throws (a crash between two steps); `throwing(supplier)` names the failure, `calls(method)` and `calls()` count every call, failed ones included. A name the decorated interface does not have is refused when the decorator is built |
| `InjectedFaultException` | What a `FaultSchedule` throws unless `throwing(...)` names another failure; its message names the method, the call and whether the delegate ran |
| `FaultInjectingEventStore`, `FaultInjectingSagaStore`, `FaultInjectingSagaDeadLetterStore`, `FaultInjectingDeadLetterQueue`, `FaultInjectingOffsetStore`, `FaultInjectingProjectionDeadLetterStore` | A store that forwards every method of its interface — the default methods included, so `appendWithKey`, `load(id, int)`, `lastGlobalOffset()` and the counts reach the delegate, never a throwing default — and consults its `FaultSchedule` on each call: `new FaultInjectingEventStore(store, FaultSchedule.none().crashAfter("append"))`. Subclass one to override a single call |
| `FaultInjectingOutboxStore` | `OutboxStore` that forwards every call to a delegate, with a `FaultSchedule` like the other fault-injecting stores (`new FaultInjectingOutboxStore(store, schedule)`); or subclass it and override the one call a test makes fail, block or record |
| `FaultInjectingCommandBus` | `CommandBus` that forwards both `execute` methods and the wiring probes `supportsIdempotentExecution()` and `sagaFenceStorageIdentity()` to a delegate, on the calling thread, with a `FaultSchedule` like the fault-injecting stores (`"execute"` names both `execute` methods); a saga runner accepts it wherever it accepts the delegate. Subclass it to observe or fail a command, handing `super` the command and the key it received. It extends `ForwardingCommandBus` of `streamrune-core`, the base class of a bus decorator in an application |
| `RecordingStreamRuneMetrics` | `StreamRuneMetrics` that records every call under its `MetricNames` meter, with the tags it carries and its amount: `count`, `total`, `lastGauge` (a supplied gauge is read when asked), `samples` and `assertIncremented(meter, tagKey, tagValue, …)`, which fails listing what was recorded. A meter name or tag key outside `MetricNames` is refused |
| `ScriptedSubscriptionLeadership` | `SubscriptionLeadership` the test scripts: built with `new` it denies until `grant()`, `ScriptedSubscriptionLeadership.granting()` grants from the start; it keeps the held leases under `deny()`, drops them on `revoke()` (the next `current()` reports the loss), hands out a greater epoch for every acquisition, and counts `attempts()`, `acquisitions()` and `resignations()` |
| `SagaFixture` | Given events, when an event, then the commands a saga dispatched and the state it keeps: `SagaFixture.of(State.class, builder -> builder.orchestrator(saga))` builds the `SagaRunner` over in-memory stores, a bus that records the commands and executes none, and a `MutableClock`; `given`, `when`, `replyingTo`, `redeliver`, `advance(...).runTimeouts()`, `expectCommands`, `expectState`, `expectStatus`, `expectCompensating`, `expectCompleted`, `expectDeadLettered`; `failing(commandType, failure)` rejects a command, `sagaStoreFaults()` scripts the saga store |
| `EventStreamFixtures` | Event streams in files: `write(store, file)` records every event of an `InMemoryEventStore` as JSON (stream, version, type, schema version, payload as the store's own mapper writes it with `@Encrypted` fields in the clear, metadata), `read(file)` parses it, `appendTo(store, events)` replays it into a fresh store — the store's registry resolves each type, its upcasters upcast an older payload — and a stream written again is the same file |
| `InMemoryCommandInbox` | `CommandInbox`; `InMemoryEventStore.withCommandInbox(inbox)` claims a key and appends under one lock |
| `InMemorySagaDeadLetterStore` | `SagaDeadLetterStore` whose `publish` is an upsert per saga, saga type and event offset, as in PostgreSQL; `all()` returns the entries by event offset |
| `InMemorySagaStore` | `SagaStore` that keeps the state objects themselves and stamps their times from the `Clock` it is given; `InMemoryEventStore.withSagaStore(store)` fences a saga's forward command against it, as `PostgresEventStore` fences it against `saga_state` |
| `InMemoryDeadLetterQueue` | `DeadLetterQueue` that stamps `publishedAt` from the `Clock` it is given; `all()` returns every stored entry |
| `InMemoryCryptoEngine` | AES-256-GCM `CryptoEngine` with its keys in memory and the terminal erasure of the production engines: a forgotten subject's key is gone, and only `reinstate` registers the subject again |
| `InMemoryProjectionDeadLetterStore` | `ProjectionDeadLetterStore`; `all()` returns every stored entry |
| `InMemoryEventSubscription` | `EventSubscription` with the at-most-once notification semantics of PostgreSQL `LISTEN`/`NOTIFY`, for push-driven wiring without Docker |
| `MutableClock` | `Clock` the test sets and advances (`startingAt(instant)`, `advance(duration)`): backoff, timeouts and timestamps without sleeping |
| `EventPayloadAssertions` | `assertRoundTrips(event)` and `assertUpcastBinds(upcaster, storedJson, fromVersion, eventClass)` bind payloads strictly, as the event stores do; the JSON text reaches the upcaster with the value types of production, a `Map` as the test wrote it |
| `NativeReflectionTypes` | Derives from code the framework types a GraalVM native image must register for reflection; the integrations' native-hint tests compare their hints with it |
| `ShippedMigrationScripts` | Lists the shipped Flyway migration scripts from the class path, for the native-image resource tests |
| `UnregisteredSealedTypes` | Builds a sealed type shaped like one a native image did not register (`isSealed()` with no permitted subclasses) |

## DeciderFixture example

```java
DeciderFixture.of(new OrderDecider())
    .given()                                            // prior events, folded in with evolve()
    .when(new PlaceOrder("order-1", "SKU-A", 2))
    .expectEvents(new OrderPlaced("order-1", "SKU-A", 2))
    .expectState(state -> assertEquals("SKU-A", state.product()));

DeciderFixture.of(new OrderDecider())
    .given(new OrderPlaced("order-1", "SKU-A", 2))
    .when(new PlaceOrder("order-1", "SKU-A", 2))
    .expectNoEvents();
```

`given(E...)` takes events, `when(C)` runs `decide`, and the `expect...` methods (`expectEvents`,
`expectNoEvents`, `expectException`, `expectFailedWith`, `expectState`, `expectStateMatches`,
`expectProduced`) assert with JUnit and chain. `DeciderFixture` calls `decide` only, not `guard` —
test authorization through `InMemoryCommandBus`.

## SagaFixture example

```java
SagaFixture<OrderSaga.State> saga =
    SagaFixture.of(OrderSaga.State.class, builder -> builder.orchestrator(new OrderSaga()));
SagaId orderSaga = SagaId.of("order-saga-1");

saga.when(StreamId.of(AggregateType.of("order"), AggregateId.of("1")), new OrderPlaced("1"))
    .expectCommands(new ReserveStock("1"))
    .replyingTo(orderSaga, new StockReserved("1"))
    .expectCompleted(orderSaga);
```

Each step stores its events at the next global offset and delivers them through the runner's
`asEventListener()`; `expectCommands` reads the commands of the latest step. The saga guide and the
testing guide show the timeout runner (`withTimeouts`, `advance`, `runTimeouts`) and a crash point
(`sagaStoreFaults().crashAfter(...)`, `redeliver()`).

## A crash point with FaultSchedule

```java
var faults = FaultSchedule.none().crashAfter("saveOffset");
var offsets = new FaultInjectingOffsetStore(new InMemoryOffsetStore(), faults);
// ... the subscription delivers a page and saves its checkpoint; the save is stored and then
// InjectedFaultException stops the flow, as a crash after the write would ...
// restart the subscription over the same stores and assert that the projection converges
assertEquals(1, faults.calls("saveOffset"));
```

## Requirements

- Java 25
- JUnit Jupiter 5.12.2 or newer, 6.x included (`junit-jupiter-api`, an `api` dependency at 5.12.2).
  The kit brings no JUnit BOM of its own and raises no JUnit at or above 5.12.2, so your tests run
  on the JUnit your build manages. With Maven, manage JUnit through `org.junit:junit-bom` in
  `<dependencyManagement>` (or declare JUnit before the kit): otherwise Maven's nearest-first rule
  can take the kit's `junit-jupiter-api` beside a newer `junit-jupiter-engine`, and the engine fails
  to start.
- Depends on `streamrune-core`, `streamrune-runtime` (for `SagaFixture`) and `streamrune-crypto-api`, plus Jackson

## Known Limitations

- **`InMemoryEventStore` is not a real EventStore** — use it only in tests. It is in-process only: nothing is durable and nothing is shared across processes, and it does not model the single-writer append-throughput ceiling of `PostgresEventStore`.
