# StreamRune API Reference

StreamRune exposes its public API in three layers: **core contracts** (interfaces and records in
`streamrune-core` that you implement or receive), **value types** (typed wrappers that appear as
parameters and return values), and **extension points** (interfaces you optionally implement for
snapshotting, schema migration, interception, and subscriptions). The `StreamRune` facade in
`streamrune-runtime` is a bootstrap convenience that wires a command bus, an event store and
projections through one builder; the complete option set of the command bus is
`VirtualThreadCommandBus.Builder`, which the integrations use. Persistence is provided by a backend:
`streamrune-postgres` (`PostgresEventStore` / `PostgresEventStoreFactory`), the default, or
`streamrune-sqlite`, which runs on one SQLite file for one application instance (see the
[SQLite guide](../guide/sqlite.md)). Both are opened through the backend SPI of `streamrune-core`
([4.8](#48-storage-backends-streamrunebackend-and-backendstores)). Types and members marked `@Internal` are public only because another
StreamRune module uses them and are not part of the public API; see
[API stability](../../README.md#api-stability).

## Section 1: Overview

```mermaid
graph TD
    App["Your Application"]
    SR["StreamRune facade\n(CommandBus)"]
    CB["VirtualThreadCommandBus"]
    D["Decider&lt;C,S,E&gt;"]
    ES["EventStore"]
    PG["PostgresEventStore"]
    Proj["Projections\n(PollingEventSubscription)"]

    App -->|execute(command)| SR
    SR --> CB
    CB -->|load + decide + append| ES
    CB --> D
    ES --> PG
    PG -->|LISTEN/NOTIFY| Proj
```

---

## Section 2: Core Contracts

### 2.1 EventStore

`EventStore` is the persistence abstraction for append-only event streams with optional snapshots.
You rarely call it directly — `VirtualThreadCommandBus` (via `StreamRune`) handles all
`load`/`append`/`saveSnapshot` calls on your behalf. You interact with it directly only when
building custom projections or subscription runners.

| Method | Signature | When to use |
|---|---|---|
| `load` | `AggregateHistory load(StreamId streamId)` | Default load; uses any stored snapshot regardless of schema version. |
| `load` (versioned) | `AggregateHistory load(StreamId streamId, int expectedSnapshotVersion)` | Use when snapshot schema versioning is active (i.e., `SnapshotPolicy.everyNEvents(n, version)`). Pass the current `snapshotVersion`; mismatching snapshots are silently dropped and all events are replayed instead. Pass `0` to skip version check (equivalent to the single-arg overload), or `EventStore.IGNORE_SNAPSHOT` (`-1`) to read no snapshot at all; that is what `SnapshotPolicy.never()`, the default, uses. |
| `append` | `AppendResult append(StreamId streamId, List<EventEnvelope> events, Version expectedVersion)` | Always — called by the command bus after `Decider.decide()`. Throws `OptimisticLockException` when the stream's version is not `expectedVersion`, also when a concurrent append stored it first. |
| `saveSnapshot` | `boolean saveSnapshot(StreamId streamId, Version version, AggregateState state, int snapshotVersion, long snapshotPurgeGeneration)` | The one save every store implements, and what the command bus calls: saves a snapshot of a state built from a load that saw `snapshotPurgeGeneration` (`AggregateHistory.snapshotPurgeGeneration()`), and writes nothing (returns `false`) when the stream's snapshot was purged by a GDPR forget since that load. A store without a purge record stores and returns `true`. |
| `saveSnapshot` (versioned) | `void saveSnapshot(StreamId streamId, Version version, AggregateState state, int snapshotVersion)` | Default: saves at purge generation `0`, for a caller with no load behind the state (a test, a tool); throws `IllegalStateException` on a stream whose snapshot was purged. |
| `saveSnapshot` (unversioned) | `void saveSnapshot(StreamId streamId, Version version, AggregateState state)` | Default: the versioned save at snapshot schema version `1`. |
| `readGlobalStream` | `List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount)` | Used by projections and subscriptions to consume the global event log. |
| `readGlobalStream` (one partition) | `PartitionPage readGlobalStream(GlobalOffset afterOffset, int maxCount, StreamPartition partition)` | Use when several readers share the global event log: partition `index` of `count` holds the same whole streams on every read. Read on after `PartitionPage.scannedTo()`, not after the last event, and stop only on a page that is `drained()`: a page can be empty while the partition has events further on. Default: reads every event and filters in Java; `PostgresEventStore` filters in the database. |
| `readStream` | `List<EventEnvelope> readStream(StreamId streamId, Version afterVersion, int maxCount)` | Used when replaying a single aggregate stream without loading its snapshot. |

`AppendResult` is a nested record:

```java
record AppendResult(List<GlobalOffset> globalOffsets, Version finalVersion)
```

> **Note:** you rarely call `EventStore` directly; the `VirtualThreadCommandBus` (via `StreamRune`) does.

---

### 2.2 Decider\<C, S, E\>

`Decider` is the pure function contract at the heart of the framework — no I/O, no side effects,
no mutable state. It replaces traditional stateful aggregates with three simple functions that the
command bus calls in sequence. All business logic lives here.

| Type parameter | Constraint | Recommendation |
|---|---|---|
| `C` | Command type | Sealed interface with one record per command variant |
| `S` | `extends AggregateState` | Immutable record; registered in `SimpleEventTypeRegistry` for snapshots |
| `E` | `extends DomainEvent` | Sealed interface with one record per event variant |

```java
S initialState();
List<E> decide(C command, S state);
S evolve(S state, E event);
```

```mermaid
sequenceDiagram
    participant Bus as CommandBus
    participant ES as EventStore
    participant D as Decider<C,S,E>

    Bus->>ES: load(streamId)
    ES-->>Bus: AggregateHistory
    Bus->>D: initialState() or evolve(state, event) × N
    D-->>Bus: current state S
    Bus->>D: decide(command, state)
    D-->>Bus: List<E> events
    Bus->>ES: append(streamId, events, expectedVersion)
    ES-->>Bus: AppendResult
```

- `initialState()`: called by the command bus for a brand-new stream (no events, no snapshot).
- `decide()`: evaluates the command; throw a `DomainException` to reject a command the state does
  not allow; return an empty list only for a valid command that has nothing to record (the bus
  reports it as a success).
- `evolve()`: called once per event to fold state; called for both snapshot replay and new events.
  Must be deterministic and side-effect-free.

---

### 2.3 CommandBus

`CommandBus` is the synchronous command dispatcher. `StreamRune` implements this interface — use
`StreamRune` directly in application code rather than depending on `CommandBus` directly.

```java
record CommandResult(
    List<? extends DomainEvent> events,
    StreamId streamId,
    Version finalVersion,
    List<GlobalOffset> globalOffsets,
    List<EventEnvelope> envelopes,
    String shortCircuitedBy,
    ShortCircuitReason reason)
```

`reason` is a discriminator explaining why the handler did or did not run — never `null`:

- `ShortCircuitReason.NONE` — the command executed normally; `events`/`envelopes` are what it produced.
- `ShortCircuitReason.VETOED` — an interceptor's `before()` rejected the command; nothing ran, no events. This is a genuine rejection — map it to `403`/`409`.
- `ShortCircuitReason.IDEMPOTENT_REPLAY` — a prior keyed execution already persisted these events; this call re-ran nothing but the outcome is the original success. **Not a rejection** — map it to `200`/`2xx`, never `409`. A redelivered command (broker redelivery, saga resume, DLQ replay) short-circuits this way.

Three convenience predicates read `reason()` for you: `shortCircuited()` (`reason() != NONE`), `vetoed()`, and `idempotentReplay()`. `shortCircuitedBy` is a human/diagnostic label only (the interceptor name, or the idempotency key value) — branch on `reason()`/the predicates, not on that string.

For async dispatch, use `AsyncCommandBus.executeAsync(C command)` which returns
`CompletableFuture<CommandResult>`. `VirtualThreadCommandBus` implements both `CommandBus` and
`AsyncCommandBus`. `executeAsync` is bounded by an in-flight admission budget
(`streamrune.max-in-flight-async-commands`): past that budget it returns
an already-FAILED future carrying `CommandBusOverloadedException` instead of queuing unbounded
work — treat it as a retry-later signal, the same as `CommandBusClosedException`. A command frees
its slot before its future completes, so a caller that resubmits as soon as the previous future
completes (or from a stage chained on it) is never refused by its own finished command. Cancelling
the returned future (or a caller-applied timeout) never cancels or rolls back a command that has
already committed; it only affects whether the caller observes the result — the command keeps its
slot until it actually finishes.

A decorator of the bus (metrics, tracing, rate limiting) extends `ForwardingCommandBus` and
overrides what it changes. The base class forwards every `CommandBus` method to the wrapped bus on
the calling thread, the wiring probes `supportsIdempotentExecution()` and
`sagaFenceStorageIdentity()` and methods added in later releases included, so the saga runners
accept the decorator wherever they accept the wrapped bus. The dead-letter retry runner replays
keyed through it as well and takes, besides, the registry the wrapped bus names commands with:
`commandTypeRegistry(bus.commandTypes())`. The Spring Boot, Quarkus and Micronaut integrations
build it that way over the application's `CommandBus` bean: on Spring and Micronaut mark the
decorator `@Primary`. The decorator hands a replayed command on with the idempotency key it received:
under a changed key the inbox does not recognize the command, and one that has completed in the
meantime runs again. For a decorator that does not forward `supportsIdempotentExecution()`, Spring
Boot replays on the auto-configured bus, where that one deduplicates, and logs a `WARN`; Quarkus and Micronaut refuse the start when the
runner works under a lease (see
[Retry and resilience](../guide/advanced/retry-and-resilience.md#the-automatic-retry-runner)).

---

### 2.4 AggregateHistory

`AggregateHistory` is the result of loading an aggregate stream from the event store. It bundles
the latest snapshot state (if any) with all events that occurred after that snapshot, so the
command bus can reconstruct the current aggregate state by first applying the snapshot and then
replaying subsequent events.

When `snapshotState` is `null`, either no snapshot has ever been saved for this stream, or a
snapshot exists but its stored schema version did not match the `expectedSnapshotVersion` passed to
`EventStore.load(StreamId, int)`. In the latter case, all events from the beginning of the stream
are included in the `events` list.

```java
record AggregateHistory(
    AggregateState snapshotState,     // null if no snapshot or version mismatch
    List<EventEnvelope> events,       // events after the snapshot (all events if no snapshot)
    Version version,                  // latest version of the stream
    Version lastSnapshotVersion,      // Version.initial() if no snapshot
    long snapshotPurgeGeneration)     // how often the stream's snapshot was purged; 0 if never
```

A four-argument constructor builds a history whose `snapshotPurgeGeneration` is `0`.

> **Note:** you rarely construct this directly. The command bus reads it from `EventStore.load()`.
>
> `AggregateHistory.empty()` returns a history with no snapshot, no events, and version 0.

---

### 2.5 EventEnvelope

**Unit of storage.** Wraps a domain event with its positional metadata. `globalOffset` is
`GlobalOffset.initial()` when built before append; the store-assigned value is in
`AppendResult.globalOffsets`. You encounter this in every projection and subscription handler.

Exact record signature: `record EventEnvelope(GlobalOffset globalOffset, StreamId streamId, Version version, EventType eventType, DomainEvent event, EventMetadata metadata)`

`aggregateType()` and `aggregateId()` return the two parts of `streamId()`.

---

## Section 3: Value Types

### StreamId

`record StreamId(AggregateType aggregateType, AggregateId aggregateId)`

The typed identity of one stream: the aggregate type plus the aggregate id. `value()` and
`toString()` show it as `<type>:<id>` (for example `order:ord-42`) — the form used in Java, JSON,
logs and the Kafka message key. The database stores no such text: every stream-keyed table keeps
the two parts in the columns `aggregate_type` and `aggregate_id`.

| Member | Meaning |
|---|---|
| `of(AggregateType, AggregateId)` | The one way application code builds a stream id. Refuses an id of more than 255 characters, so an over-long id fails where the pair is built, before any interceptor runs. |
| `aggregateType()`, `aggregateId()` | The two parts. |
| `value()` | `<type>:<id>` — also the JSON form (a plain string). |
| `parse(String)` | The decode door for `<type>:<id>` text read back from JSON or a Kafka key; it splits at the first `:` (a type never contains one) and is not for application ingress. |

Two aggregate types may use the same id value: `StreamId.of(PRODUCT, AggregateId.of("p-1"))` and
`StreamId.of(INVENTORY, AggregateId.of("p-1"))` are two streams, with their own versions, locks,
snapshots, dead-letter rows and outbox ordering. You encounter `StreamId` in every `EventStore`
method and in `CommandResult`.

### AggregateType

`record AggregateType(String value)`

The name an aggregate's decider is registered under, such as `order` or `inventory`. `of(String)`
validates the syntax `[a-z][a-z0-9_]{0,31}` — a lowercase letter, then lowercase letters, digits
and underscores, at most 32 characters, no `:` — and is the door to use for a constant:
`static final AggregateType ORDER = AggregateType.of("order");`. The canonical constructor is the
decode door for values read back from storage. A type name is permanent: renaming it renames the
streams. You encounter `AggregateType` in `StreamRune.builder().register(...)`, in
`EventEnvelope.aggregateType()`, in `CommandContext.aggregateType`, and in `AuditEntry`.

### Where the typed stream appears

| Type | Member |
|---|---|
| `EventEnvelope` | `streamId()`, plus the convenience accessors `aggregateType()` and `aggregateId()` |
| `CommandInterceptor.CommandContext` | the component `aggregateType`, and `streamId()` (`null` when the command has no target aggregate) |
| `AuditEntry` | the nullable component `aggregateType` beside `aggregateId` — `null` for query-origin and subject entries |
| `AggregateLocker` | `acquireLock(StreamId, Duration)` — one lock per typed stream |
| `LockAcquisitionException` | `streamId()` |
| `OutboxEntry` | the `streamId` ordering key (nullable: `null` means no ordering) |
| `DeadLetterQueue` records | one `streamId` component; `aggregateId()` is derived from it |

### Version

`record Version(long value)`

Per-stream monotonically increasing sequence number starting at 0. Used for optimistic locking:
`EventStore.append` checks that `expectedVersion` matches the stored version; mismatches throw
`OptimisticLockException`. `Version.initial()` returns `Version(0)`. You encounter `Version` in
`EventStore.append`, `AggregateHistory`, `EventEnvelope`, and `AppendResult`.

### GlobalOffset

`record GlobalOffset(long value)`

Monotonically increasing sequence number across all streams in the event store, assigned by the
database on insert. Unlike `Version`, which resets per stream, `GlobalOffset` is unique across the
entire store and is guaranteed never to decrease. `GlobalOffset.initial()` returns `GlobalOffset(0)`
and is used as the sentinel value before append. You encounter `GlobalOffset` in
`EventEnvelope.globalOffset`, `AppendResult.globalOffsets`, and `EventStore.readGlobalStream`.

### EventMetadata

`record EventMetadata(EventId eventId, CommandId commandId, TraceId traceId, CorrelationId correlationId, CausationId causationId, UserId userId, Instant timestamp, Map<String, String> baggage, SagaOrigin sagaOrigin, SpanLink spanContext)`

Causal metadata attached to every persisted event. Built automatically by
`VirtualThreadCommandBus`, which copies the caller's trace id (the `X-Trace-Id` header) and user
ID from `StreamRuneContext` when a request context is bound, and writes `spanContext` from its own
`command/{CommandType}` span: `SpanLink.NONE` when the command was not traced. The spans that later
handle the event link to `spanContext` only (`SpanLink.of(metadata)`); the caller-supplied
`traceId` is correlation data and never builds a link. You encounter this inside
`EventEnvelope.metadata()` when writing projections or building audit trails.

The PostgreSQL event store keeps it as JSON in the `event_stream.metadata` column and binds it back
to this record on every read. `eventId`, `commandId`, `correlationId` and `timestamp` are required, the other components
are optional (`baggage` defaults to an empty map, a missing `sagaOrigin` key reads as `null`), and a
key the record does not define is refused, except `spanId`: stored metadata can carry that key, and
a read ignores it.
A row written outside the framework — a hand-written `INSERT`, a data migration — with metadata
that does not bind fails every read of its stream and of the global stream.

`sagaOrigin` is the saga whose dispatch caused the event (see `SagaOrigin` below) and `null` for
every other event. The command bus writes it; the two shorter constructors (without `sagaOrigin`,
and without `baggage` and `sagaOrigin`) build metadata with no origin.

`causationId` is the id of the event the command reacted to, and `null` for a causation root. The
command bus writes it too, and from one source: the triggering event under a saga's dispatch, the
causing event under `StreamRuneContext.continuing` (below). No request header or baggage entry
sets it.

The correlation id is the caller's: the first value of the request's `X-Correlation-Id` header, kept
exactly as sent and generated when absent or blank. A client chooses it in every identity mode, so it is tracing data
and nothing is addressed, authorized or deduplicated by it. One form is the framework's own: an
event that carries a saga origin carries the reserved correlation id `streamrune:saga:<sagaType>:<sagaId>`,
and no other event a shipped command bus stores carries a correlation id with the `streamrune:`
prefix (`IdConstraints.RESERVED_PREFIX`; `IdConstraints.isReserved(String)` is the exact,
case-sensitive prefix test). `RequestContext.fromRequest` refuses the prefix, the three request
filters answer that refusal with `400 Bad Request`, and the command and query buses refuse a
dispatch bound to a reserved correlation id that is not the bound saga origin's
(`ReservedCorrelationIdException`, below). No API turns a correlation id back into a saga id. See
[What a client controls in event metadata](../guide/production.md#what-a-client-controls-in-event-metadata).

### SagaOrigin

`record SagaOrigin(SagaType sagaType, SagaId sagaId, int hop)` in `org.streamrune.core.saga`

The saga whose dispatch caused an event. Every command a saga dispatches — forward and
compensation, on the event path, the timeout runner, the compensation-retry sweeper and the
dead-letter replayer — runs with the saga's origin bound as the dispatch cause
(`StreamRuneContext.CAUSE`), and the command bus copies it into `EventMetadata.sagaOrigin` of each
event the command stores. `sagaType` is the name the saga declares (`SagaOrchestrator.sagaType()`,
a `SagaType` of at most 100 characters matching `^[a-z][a-z0-9._-]{0,99}$`), `sagaId` the saga
instance, and `hop` is `0` for an event produced by a command the saga dispatched itself and
`n` for an event produced by the n-th continuation in a row after such an event (`nextHop()`,
called by `StreamRuneContext.continuing` alone).

The origin a saga binds depends only on its type and its id, so a redelivery, a replay or a resume
of the same step stores the same origin as the first attempt would have. No request header, baggage
entry or dead-letter row sets it. An origin states who caused an event; it grants no authority.
`SagaRunner` reads it: a non-start event whose origin names the runner's saga type (compared
exactly) belongs to the saga the origin names, and the application is not asked; the hop count takes
no part in that. Every other event is handed to `correlateByEventData(streamId, event)` — see
[Saga › How it works](../guide/advanced/saga.md#how-it-works).
In a test, `SagaEnvelopes.causedBy(sagaType, sagaId, streamId, event)` from `streamrune-test`
builds an envelope that carries one at hop 0, and `SagaEnvelopes.continuationOf(cause, streamId,
event)` the envelope of a continuation's event: the origin of `cause` one hop further, with the id
of `cause` as its `causationId`. Both reach the saga the same way; see
[Testing a listener that dispatches commands](../guide/testing.md#testing-a-listener-that-dispatches-commands).

```java
CorrelationId correlationId()   // streamrune:saga:<sagaType>:<sagaId>
```

The reserved correlation id of the origin's saga: the `streamrune:` prefix, `saga:`, the saga type,
`:`, then the saga id verbatim. It depends on the saga type and the saga id alone, so every hop of
one saga's work shares it, and two sagas of different types over one business id have two. Saga
dispatch binds it around each command, and the command bus writes it into every event that carries
the origin, whatever the bound request context holds. It is a derived value, not a component: the
stored origin has the three keys `sagaType`, `sagaId` and `hop`. It can be up to 372 characters
long, 117 more than a saga id.

### StreamRuneContext.continuing

`static ScopedValue.Carrier continuing(EventEnvelope cause)` in `org.streamrune.core.StreamRuneContext`

The bindings for commands a listener dispatches in reaction to `cause`, an event read from the
store:

```java
StreamRuneContext.continuing(event).run(() -> commandBus.execute(command, key));
```

| The command's events | Value |
|---|---|
| `correlationId`, `traceId` | the causing event's |
| `causationId` | the causing event's `eventId` |
| `sagaOrigin` | the causing event's origin with `hop + 1`; `null` when it has none |
| `userId` | `null` |
| `baggage` | empty |

The command runs with no user, no captured authority and no baggage, and
`StreamRuneContext.isSagaDispatch()` is `false` inside the bindings even on the thread of a saga's
dispatch: the origin says who caused an event and grants nothing. A policy that reads
`StreamRuneContext.cause()` reads its `sagaOrigin()`: a cause without an origin says only that the
command continues some stored event, and nothing about who wrote that event.

`continuing` trusts the envelope it is given. It is meant for an envelope read from the event store
(what a subscription delivers), whose metadata the command bus wrote. An envelope built by hand, or
from request data, carries whatever origin, causation id and correlation id its author wrote, and
the framework vouches for none of it. One such envelope is refused later: for an event that holds a
reserved correlation id and no origin — metadata no command bus writes — the continuation binds
that id without an origin, and the command bus rejects its command with
`ReservedCorrelationIdException`. For an event that holds an origin and another correlation id,
the continuation binds the origin's correlation id.

Failures:

- A failed command dispatched inside `continuing` is not published to the dead letter queue,
  whether or not the causing event carries a saga origin; the listener's subscription is its only
  retry. Let a failure a later attempt can cure propagate out
  of the listener, so that the subscription delivers the event again; a listener that swallows it
  loses the command.
- A rejection by the domain (`DomainException` and its subtypes, `IllegalArgumentException`) fails
  on every delivery and is never dead-lettered. A plain `EventListener` has no skip for the event,
  so a propagated rejection stops its subscription's progress until someone intervenes: catch it
  in the listener and return, or dispatch the command that records the refusal.
- Under `executeAsync` or `StreamRuneContext.wrap` the failure reaches only the future, or only the
  other thread. A listener that relies on redelivery waits for the outcome before it returns.
- A listener that wants a failed command parked in the dead letter queue dispatches it outside
  `continuing`, under a request context of its own: an ordinary command, whose replayed events
  carry no `causationId` and no saga origin.

Give the command an idempotency key derived from the causing event, so that a redelivery after the
command committed stores nothing; without a key that redelivery executes the command a second time.
`continuing` throws `IllegalStateException` for an event whose origin is at hop `Integer.MAX_VALUE`.

### ReservedCorrelationIdException

`final class ReservedCorrelationIdException extends RuntimeException` in `org.streamrune.core`

```java
static void requireNoForeignReservedCorrelationId()   // in org.streamrune.core.StreamRuneContext
```

Thrown when a command or a query is dispatched under a correlation id with the reserved
`streamrune:` prefix that is not the bound saga origin's own: no origin is bound, or the origin of
another saga. Saga dispatch and `StreamRuneContext.continuing` bind a reserved correlation id
together with its origin, and `wrap` and `executeAsync` carry the two together, so nothing the
framework binds is refused. What is refused was bound by other code: a request context built with
the plain `RequestContext` constructor from a client's value, a listener that copied a saga-caused
event's correlation id into a context of its own, a context captured with `capture()` and rebound
on another thread without the cause.

`VirtualThreadCommandBus`, `SimpleQueryBus`, `CachingQueryBus`, `AuditingQueryBus` and the
in-memory buses of `streamrune-test` make the check first in every dispatch, before a handler is
looked up and before any interceptor, authorizer, cache or audit store is reached; the production
buses log the refusal at `WARN` with its fixed reason. Nothing of the dispatch is audited, retried,
stored or dead-lettered. A command or query bus of your own calls
`StreamRuneContext.requireNoForeignReservedCorrelationId()` at the same point.

The exception is neither an `IllegalArgumentException` nor a `DomainException`: a `catch` written
for a rejection by the domain does not swallow it. It is a permanent rejection for the dead letter
queue and the circuit breaker (`CommandFailureClassification.isPermanentRejection`). Its message
names the prefix and the two binders, never the bound value.

### AggregateState

Marker interface that all aggregate state classes must implement. The framework casts deserialized
snapshot payloads to this type, so state classes must also be registered in `EventTypeRegistry`.
Implement as an immutable `record` — sealed interfaces with record permits are recommended. You
encounter this as the `S` type parameter on `Decider<C, S, E>` and as
`AggregateHistory.snapshotState()`.

### DomainEvent

Marker interface that all domain event classes must implement. Sealed interfaces with one `record`
per event variant are strongly recommended. Events must be serializable by the configured Jackson
`ObjectMapper`. You encounter this as the `E` type parameter on `Decider<C, S, E>` and inside
`EventEnvelope.event()`.

---

## Section 4: Policies and Extension Points

### 4.1 SnapshotPolicy

Controls when the framework persists aggregate snapshots, reducing replay time for long-lived
aggregates.

```java
// Never snapshot (default)
SnapshotPolicy.never()

// Snapshot every 50 events, schema version 1
SnapshotPolicy.everyNEvents(50)

// Snapshot every 50 events, schema version 2 (after state class changed)
SnapshotPolicy.everyNEvents(50, 2)
```

When `EveryNEvents(n, snapshotVersion)` is active, the command bus saves a snapshot after
accumulating `n` events since the last snapshot. The `snapshotVersion` tag is stored alongside the
snapshot payload; on load, if the stored `snapshotVersion` does not match `expectedSnapshotVersion`,
the snapshot is discarded and the aggregate is rebuilt from all events. Increment `snapshotVersion`
whenever the aggregate state class structure changes (fields added, renamed, or removed) to ensure
stale snapshots are not silently misinterpreted.

---

### 4.2 EventTypeRegistry

Maps event and snapshot state classes to the names they are stored under, in both directions.
`eventTypeOf(Class)` and `stateTypeOf(Class)` name a class for the write path;
`resolveEventType(EventType)` and `resolveStateType(String)` resolve a stored name back to its
class for the read path. Required by `PostgresEventStore` for JSON deserialization — without it,
the store cannot map the `event_type` column value back to the correct Java class.

Each class has one **canonical** name: the name it is written under. An **alias** is a former
name of a class: rows stored under it are read as the class, and it is never written. Renaming an
event class is therefore a registry change, not a data migration: register the new name as
canonical and the old one as an alias. Naming is by exact class: a subclass of a registered class
has no name until it is registered itself.

The default implementation is `SimpleEventTypeRegistry`, built via its fluent builder:

```java
EventTypeRegistry registry = SimpleEventTypeRegistry.builder()
    .registerEvent("OrderPlaced", OrderPlaced.class)
    .registerEventAlias("OrderCreated", OrderPlaced.class)
    .registerEvent(OrderCancelled.class) // canonical name "OrderCancelled", the simple name
    .registerState("OrderState", OrderState.class)
    .build();
```

| Builder method | Meaning |
|---|---|
| `registerEvent(String name, Class<?> type)`, `registerEvent(EventType, Class<?>)` | `name` is the canonical name of `type`: written and read. |
| `registerEvent(Class<?> type)` | The canonical name is `type.getSimpleName()`; a class without one (an anonymous class) is refused. |
| `registerEventAlias(String formerName, Class<?> type)` | Read only: rows stored under `formerName` are read as `type`. `build()` refuses an alias whose class has no canonical name. |
| `registerSealed(Class<?> sealedRoot)` | Every leaf of the sealed hierarchy under `sealedRoot`, through every sealed level, under its simple name. |
| `registerSealed(Class<?> sealedRoot, Function<Class<?>, String> naming)` | The same, each leaf under `naming.apply(leaf)`. |
| `registerState(String name, Class<?> type)`, `registerState(Class<?> type)` | The canonical name of a snapshot state class, explicit or the simple name. |

A leaf of a sealed hierarchy is a permitted subclass that is not sealed itself; a sealed type is not
registered. `registerSealed` refuses a root that is not sealed, a leaf that is an interface or an
abstract class (its implementations cannot be listed), and a naming function that returns `null`
or a name that breaks the rules below, each with an `IllegalArgumentException` naming the class.
Every leaf is named and checked before the first is registered, so a refused call registers none. Two hierarchies whose
leaves share simple names, such as two nested `Created` records, are kept apart by a naming
function:

```java
EventTypeRegistry registry = SimpleEventTypeRegistry.builder()
    .registerSealed(OrderEvent.class, leaf -> "order." + leaf.getSimpleName())
    .registerSealed(PaymentEvent.class, leaf -> "payment." + leaf.getSimpleName())
    .build();
```

Every name is checked when it is registered: an event name is non-blank and at most 255
characters, counted in code points as the `event_type` column counts them; a state name is
non-blank and at most 255 code points; neither may contain a control character. A name is
registered once, canonical or alias, and a class has one canonical name: either conflict is an
`IllegalStateException` that names both parties.

`eventTypeOf` and `stateTypeOf` refuse a class without a canonical name with
`UnregisteredEventClassException`, an `EventStoreException`; a registry builds that refusal with
`UnregisteredEventClassException.forEvent(eventClass)` or `forState(stateClass)`, whose message
names the class and the registration that fixes it. The exception's constructors take the class, a
message and, optionally, a cause. The command bus's failure classification treats it as
deterministic: a command that fails with it is dead-lettered (a replay succeeds once the class is
registered) and does not count toward the circuit breaker. A registry whose `eventTypeOf` throws
`UnsupportedOperationException` for a class the bus is asked to store is answered the same way: the
bus raises an `UnregisteredEventClassException` with the registry's exception as its cause. A
saga's forward command that fails with `UnregisteredEventClassException`, or with
`UnknownEventTypeException` (a stored name the registry does not resolve, or a name the store's
registry does not know on the append), is not compensated: the saga is quarantined — `FAULTED`, its
triggering event a saga dead-letter entry — and `SagaDeadLetterReplayer.replayAll` completes the
step after the fix, under the same idempotency keys, with the saga's forward deadline restarted.
See [Event, command and saga names](../guide/advanced/type-names.md).

The command bus names every event it appends through its registry: `VirtualThreadCommandBus.Builder`
and `StreamRune.Builder` take it with `eventTypeRegistry(...)`, and an event whose class has no
canonical name fails the command before the store is called, so nothing of it is written. The
`StreamRune` builder can instead accumulate a registry of its own with `registerEventType(name,
class)` and `registerStateType(name, class)`, which it hands to the store it creates and to the bus.

The stores check the names they are handed. `PostgresEventStore`, `SqliteEventStore` and the test
kit's `InMemoryEventStore` refuse an append in which an envelope carries a name their registry
would not read back as the class of its event: `UnknownEventTypeException` for a name the registry
does not know, `UnregisteredEventClassException` for a name of another class. Every name is
checked before the first event is serialized, so nothing is written: no event, no claimed
idempotency key, no outbox or audit row, no subject key of an `@Encrypted` field. A name under an
alias of the event's class is accepted. A bus and a store that share one registry never meet the
refusal; it guards envelopes built by hand and a bus wired with another registry. A snapshot is
stored under `stateTypeOf` of its state class.

You encounter the registry when you build an event store (`PostgresEventStoreFactory`,
`PostgresEventStore`, `SqliteEventStore`) or a command bus directly, and as the `EventTypeRegistry`
bean of an application with deciders on Spring Boot, Quarkus or Micronaut: the integrations build
the store and the bus on that one bean, and an application that declares a `DeciderRegistration`
bean and no `EventTypeRegistry` bean does not start.
A custom implementation that names classes for the write path implements `eventTypeOf` and
`stateTypeOf`; their defaults throw `UnsupportedOperationException`, so a registry that only
resolves names fails loudly when asked to name a class. A command bus built with a decider asks its
registry to name a class at `build()`; a registry that answers with `UnsupportedOperationException`
is refused with an `IllegalStateException`, so on Spring Boot, Quarkus and Micronaut such an
application does not start. A custom implementation also implements
`registeredTypes()`: building a `PostgresEventStore` without a `CryptoEngine` lists every
registered type to refuse one with an `@Encrypted` field, and refuses a registry that cannot list
its types.

#### Command names: `CommandTypeRegistry` and `CommandNames`

A command is stored under a name too: in `command_inbox.command_type` (the binding of an
idempotency key), in `dead_letter_queue.command_type` (what the retry runner resolves on replay) and
in `audit_log.command_type`. `CommandTypeRegistry` maps command classes to those names:
`commandTypeOf(Class)` names a class for the write path (`UnregisteredCommandClassException` when it
has no name), `resolveCommandType(String)` resolves a stored name, canonical or alias, to an
`Optional` class, `answersTo(Class, String)` says whether a stored name is the canonical name or an
alias of exactly that class, and `registeredTypes()` lists the named classes. All four are abstract.

The command bus derives its registry from its decider registrations (`DerivedCommandTypes`): every
concrete class of a registered sealed root, and every registered concrete root, under its simple
name. `CommandNames` holds the application's own choices, applied to that derivation:

| `CommandNames.Builder` method | Meaning |
|---|---|
| `name(String name, Class<?> commandClass)` | The canonical name of one class in place of the default rule; also names an implementation of a non-sealed root, or a subclass of a non-final class, which the derivation cannot list. |
| `naming(Class<?> sealedRoot, Function<Class<?>, String> naming)` | A naming function for every leaf of one registered sealed root. |
| `alias(String formerName, Class<?> commandClass)` | A former name: stored rows under it are read as the class, and it is never written. |

`name` wins over the `naming` of the class's root, which wins over the default rule. The bus
refuses at `build()` two classes that derive one name, an override for a class no registration
covers, and a `name` for a sealed type that is not a leaf; a command instance nothing names is
refused at dispatch, before an interceptor, the inbox or the decider sees it. An explicit registry
(`SimpleCommandTypeRegistry.builder()` with `registerCommand(String, Class)`, `registerCommand(Class)`,
`registerCommandAlias(String, Class)`, `registerSealed(Class[, naming])`) replaces the derivation, is
refused beside `CommandNames`, and must name every command the bus routes and can list.

```java
VirtualThreadCommandBus bus = VirtualThreadCommandBus.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(eventTypes)
    .commandNames(CommandNames.builder()
        .name("ShipOrder", DispatchOrder.class)   // a renamed class keeps its stored name
        .build())
    .register(AggregateType.of("order"), OrderCommand.class, c -> AggregateId.of(c.orderId()), decider)
    .build();
bus.commandTypes();   // the registry in use
```

A name starts with a character that can start a Java identifier, continues with characters that
can follow one or `.`, `-`, `:`, contains no invisible (default-ignorable) character, and is at most
255 characters long; the prefix `GDPR_` is reserved. The bus logs the names in use at `INFO` when
it is built. `CommandInterceptor.CommandContext#commandType` carries the registered name, as do the
`command.type` metric tag and the `command/<name>` span. On Spring Boot, Quarkus and Micronaut a
`CommandNames` or `CommandTypeRegistry` bean reaches the bus the integration builds; see
[Event, command and saga names](../guide/advanced/type-names.md) for the startup refusals, a
rename, and the troubleshooting table.

---

### 4.3 CommandInterceptor

Command interceptors execute cross-cutting concerns around each command execution: audit logging,
authorization checks, rate limiting, metrics collection, circuit breaking. `before()` returns a
`boolean`. Returning `false` **vetoes** the command: the command handler never runs, and the bus
returns a `CommandResult` whose `reason()` is `VETOED` and whose `shortCircuitedBy()` names the
vetoing interceptor.

Interceptors registered via `StreamRune.builder().interceptors(...)` run `before` in registration
order, and `after` and `onError` in reverse registration order, like a middleware stack. Which
callbacks an interceptor receives depends on how the command ends:

| The command... | `before()` | `after()` | `onError()` |
|---|---|---|---|
| executes and commits | every interceptor, in order | every interceptor, in reverse, with `ctx.result()` populated (reason `NONE`) | not called |
| is vetoed by an interceptor's `before()` | up to and including the vetoing one | **called**, in reverse, on every interceptor whose `before()` returned `true`, with a `VETOED` result; the vetoing interceptor itself gets no callback | not called: a veto is a decision, not a failure |
| is an idempotent replay | every interceptor, in order | every interceptor, in reverse, with an `IDEMPOTENT_REPLAY` result | not called |
| fails before commit | every interceptor, in order | not called | every interceptor, in reverse |
| has a `before()` that throws | up to the throwing one, whose exception propagates to the caller | not called | in reverse, on the interceptors whose `before()` returned `true`; neither the thrower nor the ones that never ran |

So `after()` does **not** mean "the command executed". Read `ctx.result()` before counting a success
or releasing a resource there: a vetoed command reaches the `after()` of every interceptor
registered ahead of the vetoing one (use `result().vetoed()`, or `reason()`, to tell it apart).
`AuditCommandInterceptor` relies on this to record `VETOED` rows. An exception thrown from `after()`
or `onError()` is logged and swallowed by the bus, and never changes the command's outcome. The full
contract is the javadoc of `CommandInterceptor`.

The `CommandInterceptor` interface provides two static factory methods:
- `compose(first, second)` — creates a new interceptor that chains two interceptors. If either `before()` returns `false` the composed unit vetoes, and the bus treats the whole unit as the vetoing interceptor: neither member receives `after()` for that command.
- `noop()` — returns a no-op interceptor useful as a placeholder or test double.

Built-in implementations provided by `streamrune-runtime` and integrations:
- `AuditCommandInterceptor` — writes one `AuditEntry` per command to an `AuditStore`: `SUCCESS`, `FAILURE`, or `VETOED`.
- `AuthorizationCommandInterceptor` — evaluates a `CommandAuthorizationPolicy` before execution.
- `AnnotationAuthorizationInterceptor` — enforces `@RequireRole` and `@RequirePermission` on the command type.
- `BeanValidationInterceptor` — validates the command with JSR-380 Bean Validation before execution.
- `CircuitBreakerCommandInterceptor` — opens the circuit after a configurable failure threshold.
- `TracingCommandInterceptor` — starts the span of each command; `VirtualThreadCommandBus.Builder.tracing(StreamRuneTracing)` adds it. The bus reads the span of the executing command from the first traced `TracingCommandInterceptor` of its chain, whether the builder added it or the application registered it with `interceptors(...)`, and writes it into `EventMetadata.spanContext`. Its span name and attribute keys are constants of `org.streamrune.core.tracing.TraceAttributes`.

---

### 4.4 EventUpcaster

```java
public interface EventUpcaster {
    EventType eventType();         // e.g., new EventType("OrderPlaced")
    int currentVersion();          // e.g., 3
    Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion);
}
```

Handles one event type; that one upcaster owns every version step of the type (building the event
store refuses a second upcaster for the same type, one for a name its `EventTypeRegistry` does not
resolve, and one whose `currentVersion()` is below 1). An event class whose rows carry several names,
its canonical name and aliases, needs an upcaster for each. The store applies the steps automatically: if the
stored `schema_version` is 1 and `currentVersion()` is 3, `upcast` is called twice (1→2, then 2→3).
On write, the current schema version is recorded in the `schema_version` column; on read, if the
stored version is lower than `currentVersion()`, upcasting is applied before deserialization, and a
stored version above it fails the read. Register on the store
(`PostgresEventStore.builder().upcasters(List.of(...))`), via
`StreamRune.builder().upcasters(List.of(...))` together with an event store factory, or — with the
Spring, Quarkus or Micronaut integration — as `EventUpcaster` beans.

The map a step receives can be changed. A number with a fraction or an exponent is a `BigDecimal` in
it, a whole number an `Integer`, a `Long` or a `BigInteger`. Do not cast to `Double`: use
`new BigDecimal(value.toString())` or `((Number) value).doubleValue()`.

**The stamp records the writer's chain, not the payload.** The version recorded on write is the
`currentVersion()` the writing store's chain has for the type at that moment — 1 when it has no
upcaster for it. An event appended by a release that already had the new field but not yet the
upcaster is stamped 1, and every later read runs the 1→2 step on a payload that already carries the
field. Write every step so it keeps what the payload already has: `putIfAbsent` for a new field
with a default, never an unconditional `put`, which would replace the real value on every read.

**What a step receives.** `eventData` is a mutable map for every step, whatever the step before it
returned, with the values of the stored JSON:

| Stored value | In the map |
|---|---|
| a number without a fraction and an exponent | `Integer`, `Long` or `BigInteger`, the smallest that holds it |
| any other number | `BigDecimal` with every digit and trailing zero, never `Double` |
| an `Instant` (as the framework's mapper writes it) | `BigDecimal`, seconds with nine decimals |
| a `LocalDate`, `LocalTime`, `LocalDateTime` or `YearMonth` (likewise) | `List<Object>` of whole numbers, `[2026, 1, 2]` |
| a `byte[]` | `String`, its Base64 text |
| an `@Encrypted` component | `String`, its ciphertext: decryption happens after the last step, so a step can rename or drop it and cannot read, split or convert it |
| an object, an array | `Map<String, Object>`, `List<Object>`, both mutable as they are read from the stored JSON |

PostgreSQL returns a number in plain notation (`1E+3` as `1000`), so the class can differ from the
one written: read a number as `(Number) value` or `new BigDecimal(value.toString())`. The exponent of
a decimal can be very large: check `scale()` before `toBigInteger()` or `toPlainString()`.

The result binds to the event class as the stored JSON does: a `BigDecimal` component receives every
digit, and a component without a type of its own (`Object`, `Map<String, Object>`, `JsonNode`) a
`Double`, as it does without an upcaster. Two values differ: a `double` or `float` of `-0.0` reads
as `0.0`, since a `BigDecimal` has no negative zero, and a number that binds to a `String` component
can have another notation (`1e3` reads as `"1E+3"`).

Put a whole number a step computes as an `Integer`, a `Long` or a `BigInteger`, for example with
`value.longValueExact()`. A `BigDecimal` with decimal places, `5.00` included, binds as a decimal, to a
`long` component through a `double`.

**A stored version above the reader's is refused with `EventSchemaAheadException`.** The read
fails closed rather than binding a newer-shaped payload to an older class. The exception
(an `EventStoreException`, deliberately not an `EventDeserializationException`) carries
`eventType()`, `storedVersion()` and `readerVersion()`, and is classified as retry-later:

| Consumer | Verdict |
|---|---|
| Command bus dead letter queue | dead-lettered (a replay on an upgraded replica succeeds) |
| `DeadLetterRetryRunner` | `RetryOutcome.READER_BEHIND`: a replay that fails with it counts no attempt; the entry records the replay's time and is replayed again after its backoff. `RetryOutcome.UNKNOWN_COMMAND_TYPE` (no command class answers to the stored name) and `RetryOutcome.NOT_ROUTED` (the runner's bus names the command and does not route it) count no attempt either, and neither does `RetryOutcome.NOT_COUNTED` (an open circuit, a veto, an outage of the store or the key store, or a payload with a field or type this release does not know) |
| Circuit breaker | **not** counted (the store answered; this replica's code is behind) |
| A saga's forward command (never dead-lettered) | retry-later: the saga is left as it is and the event delivered again; the refusal compensates nothing |
| `ReadPoisonClassifier`, `ProjectionErrorClassifier.DEFAULT` | transient: the projection or subscription stops at that event and retries it, never quarantines it |

**Every shape change bumps the version.** Payloads bind strictly: a property the event class does
not declare fails the read with `EventDeserializationException`, which is read poison. Bump the
type's schema version for every change to its payload's shape, an added field included; the version
is the upcaster's `currentVersion()`, so a bump needs an upcaster even when its step returns the
payload unchanged (an added, nullable field). A removed field's step drops the key; a renamed one
moves it.

**Deployment order.** Registering an upcaster whose `currentVersion()` is `n` makes that node
*write* `n` at once, and a node whose chain stops below `n` cannot read those events. A rolling
deployment of such a change therefore has a window in which the replicas on the previous release
refuse every event the upgraded replicas wrote, and retry it. The procedure, and what the old
replicas do in the window, is in the production guide:
[rolling out an event-schema change](../guide/production.md#rolling-out-an-event-schema-change).
A new event type is different: a replica that has not registered it fails the read with
`UnknownEventTypeException`, which stays read poison, so its projections halt. Deploy the readers
of a new type before any writer emits it.

---

### 4.5 SnapshotMigration

```java
public interface SnapshotMigration {
    int fromVersion();
    int toVersion();
    AggregateState migrate(AggregateState state);
    Class<? extends AggregateState> toType();   // default null: the result's class is not checked
}
```

Override `toType()`: a step that returns another class then fails, where it would be saved as a
snapshot of the new version.

Used when you want to migrate existing snapshots in-place rather than simply ignoring them.
Differs from `EventUpcaster` in that it operates on already-deserialized state objects rather than
raw JSON maps, so it is type-safe and avoids a re-serialization round-trip. When both snapshot
migration and event upcasting are needed, upcasting is applied first (to events), then snapshot
migration (to the snapshot state). The interface is defined in `streamrune-core`; migration
instances are applied automatically by the store when a snapshot at `fromVersion()` is loaded.

---

### 4.6 SubscriptionLifecycle

```java
public interface SubscriptionLifecycle extends EventSubscription {
    void pause();   // throws IllegalStateException if not RUNNING
    void resume();  // throws IllegalStateException if not PAUSED
    SubscriptionLifecycleState state();
}
```

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> RUNNING : start()
    RUNNING --> PAUSED : pause()
    PAUSED --> RUNNING : resume()
    RUNNING --> STOPPED : close()
    PAUSED --> STOPPED : close()
```

State machine: `CREATED → RUNNING → PAUSED → RUNNING → STOPPED`. The `STOPPED` state is terminal;
once stopped, a subscription cannot be restarted. Implemented by `PollingEventSubscription` (pure
polling, woken by an `AppendSignal` when it has one). `HybridEventSubscription` implements it too and
is deprecated. Use
`pause()` / `resume()` to temporarily halt event delivery during backpressure or maintenance
windows without losing position — the next `resume()` continues from the last committed offset.

`startAt(StartPosition)` on the builders says where a subscription that has never run begins, at the
first event or at the head of the stream; `awaitBegun(Duration)` waits until that start is recorded
and returns an `AwaitedStart`: the offset, or why there is none.
See [Where a saga, a subscription or a projection starts](../guide/advanced/start-positions.md).

`PollingEventSubscription.Builder.appendSignal(AppendSignal)` has an event store's appends wake the
subscription from its idle wait (`ContinuousProjectionRunner` and `MultiProjectionRunner` take it
too). `AppendSignal` (`org.streamrune.core.subscription`) is a value that every signalled append
changes: the subscription takes `current()` before it reads and `awaitChange(seen, timeout)` after
an empty read, so no append falls between the two. `minWakeInterval()` (10 ms by
default) is the shortest time a woken loop leaves between two reads; a decorator forwards it. `OutboxPoller.Builder.appendSignal(AppendSignal)`
wakes the outbox relay the same way, after a cycle that delivered everything it claimed.

### 4.7 Server-Sent Events: `SseEventPublisher` and `SseEventFeed`

`GET /api/sse/{aggregateType}/{aggregateId}` (Spring, Quarkus, Micronaut; off unless
`streamrune.sse.enabled=true`) streams the events of one aggregate. Two runtime classes sit behind
it:

```java
public class SseEventPublisher implements AutoCloseable {
    void subscribe(StreamId streamId, SseSubscriber subscriber, Consumer<Throwable> onDisconnect);
    void unsubscribe(StreamId streamId, SseSubscriber subscriber);
    void publish(EventEnvelope envelope);   // routed by envelope.streamId()
    boolean hasSubscribers();               // what the feed asks before it reads: true while a subscriber is registered
}

public final class SseEventFeed implements AutoCloseable {
    SseEventFeed(EventStore eventStore, SseEventPublisher publisher, Duration pollingInterval);
    SseEventFeed(EventStore eventStore, SseEventPublisher publisher, Duration pollingInterval,
        AppendSignal appendSignal);   // woken by the event store's appends (SQLite, PostgreSQL NOTIFY)
    void start();              // begins at EventStore.lastGlobalOffset(); replaces a subscription whose thread has died
    boolean isRunning();       // started, and the polling thread is alive
    boolean isStarted();       // between start() and close(), whatever became of the thread
    int consecutiveFailures(); // failed polls in a row (a read of events, or of the head while idle); the feed retries with backoff
    void close();
}

public class BackgroundRelayHealthContributor {
    void registerSseEventFeed(SseEventFeed feed);   // reports the feed as the sse-event-feed component
}
```

- `SseEventPublisher` is the in-process fan-out: one bounded queue and one virtual-thread worker per
  subscriber. `publish` takes only the envelope and routes it by the envelope's own `streamId()`, so
  an event cannot reach the subscribers of another stream. A subscriber that cannot keep up is
  disconnected rather than skipped. `hasSubscribers()` is the publisher's contract with the feed:
  it never answers `false` while a subscriber is registered. An application that replaces the
  publisher bean with a subclass registers its subscribers through `super.subscribe`, or overrides
  `hasSubscribers()` under the same contract; otherwise the feed finds nobody and reads nothing.
- `SseEventFeed` is what publishes. The integrations create one per application instance when the
  endpoint is enabled, start it with the application and close it on shutdown. It is a
  `PollingEventSubscription` on the global stream that starts at the head of the stream, keeps its
  position in memory, and never replays history. It reads events only while the publisher has a
  subscriber: a poll with none reads `EventStore.lastGlobalOffset()` and moves the position there,
  without reading an event. It captures that head before it checks for subscribers, so an event
  stored after a client subscribed is never skipped; that rests on the contract of
  `EventStore.lastGlobalOffset()`, the head below which no event becomes readable later. An application's own `SseEventFeed` bean replaces
  the integration's; the application then starts and stops it, and registers it with
  `BackgroundRelayHealthContributor.registerSseEventFeed` to have it reported by the health
  indicator. A feed that is started and not running has lost its polling thread to a JVM `Error`;
  nothing restarts it, and the next `start()` replaces its subscription by one that begins at the
  head of that moment.

| | |
|---|---|
| Frame | `id` = global offset, `data` = the decrypted domain event as JSON; a `: keepalive` comment as soon as the client is subscribed and every keepalive interval |
| Authorization | the `SseAuthorizer` bean — `boolean isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId)` — decides per caller and `StreamId` once, before a stream is opened, and is not asked again while it is open; `caller` is the request context the request filter built for the request (`userId()`: the caller, `null` when unauthenticated; `authority()`: the roles and permissions resolved at the request edge, `null` when none was captured), and a request without a request context of its caller is answered `403` without asking the authorizer; `streamrune.sse.timeout` ends the stream and so bounds how long a revoked caller keeps reading; without an authorizer every stream answers `403` |
| Delivery | live, best-effort, at-most-once: only to clients connected at that moment, nothing is redelivered, `Last-Event-ID` is not honoured |
| Order | version order within a stream |
| Latency | normally within `streamrune.sse.polling-interval` (default `1s`, at least `1ms`) of the commit, where an append wakes the feed sooner: on SQLite within milliseconds, on PostgreSQL with push on within about `streamrune.subscription.listen-notify.min-interval` (default `250ms`); longer while a failed read is retried with backoff |
| Cost | an instance with no client connected reads the head of the global stream once per polling interval (after an append too: on SQLite at most every 10 ms, on PostgreSQL with push on at most every `streamrune.subscription.listen-notify.min-interval`) and no event; an instance with at least one client, on any stream, reads and decrypts every event of the global stream |
| Health | the feed is the `sse-event-feed` component of the health indicator: `DOWN` when its polling thread has died, `DEGRADED` while its reads fail |
| Properties | `streamrune.sse.enabled`, `.polling-interval`, `.timeout`, `.keep-alive-interval` |

Use the endpoint to tell a connected client that an aggregate changed; a consumer that must see
every event is a projection. Applications do not call `publish` for the shipped endpoint — the feed
already does, and a second publisher would write every frame twice.

### 4.8 Storage backends: `StreamRuneBackend` and `BackendStores`

The package `org.streamrune.core.backend` is the seam between StreamRune and the storage
technology it runs on. It names core and JDK types only, so a plain-Java application opens a
backend without an integration module; the integrations use the same types.

| Type | What it is |
|---|---|
| `StreamRuneBackend` | One storage technology: `name()` (`postgres` or `sqlite`, the value of `streamrune.backend`), `verify(dataSource)`, which fails fast on a database that is not the backend's, and `open(context)`. Implemented by `PostgresBackend` (`streamrune-postgres`) and `SqliteBackend` (`streamrune-sqlite`). |
| `BackendContext` | What a bundle is opened with: the `DataSource`, the `CryptoEngine` (or `null`), the clock, metrics, tracing, and whether the stores migrate and validate their schema. |
| `BackendStores` | The bundle of stores over one `DataSource`, one accessor per storage port: `eventStoreFactory(options)`, `offsetStore()`, `defaultReadModelStore()`, `sagaStore()`, `sagaDeadLetterStore()`, `outboxStore(options)`, `commandInbox()`, `deadLetterQueue()`, `projectionDeadLetterStore()`, the audit stores and queries, `snapshotPurger(streamsForSubject)` and `leadership(leaseTtl)`. `appendSignal()` is the signal that wakes the polling subscriptions over the bundle's event stores: the file's on SQLite, `AppendSignal.NOOP` on PostgreSQL. `releaseConnections()` returns a connection the backend holds for its lifetime (SQLite: its write connection) as a shutdown step before the `DataSource` closes; the stores stay usable. `AutoCloseable`: the application closes it when it stops. |
| `EventStoreOptions`, `OutboxOptions` | What the two configurable stores are built with: the type registry, upcasters, the outbox and the command inbox written inside each append; the outbox claim lease and ordering mode. |
| `BackendOptionException` | An option value a backend cannot honour, naming the option. |

```java
StreamRuneBackend backend = new SqliteBackend();          // or new PostgresBackend()
backend.verify(dataSource);
BackendStores stores = backend.open(new BackendContext(
    dataSource, cryptoEngine, Clock.systemUTC(), StreamRuneMetrics.NOOP, StreamRuneTracing.NOOP,
    true,    // migrate the event-store series
    true,    // migrate the read-model series
    true));  // validate the schema
EventStore eventStore = stores.eventStoreFactory(options).create();
```

A store handed to another store of the bundle (the outbox and the inbox in `EventStoreOptions`)
must come from the same bundle: the event store writes it in the transaction of its own append. The
[SQLite guide](../guide/sqlite.md#plain-java) wires a whole application this way.

### 4.9 Projections and their read models

The guides are the reference for these types, and the Javadoc for each method:

| Type | What it is | Described in |
|---|---|---|
| `Projection`, `BaseProjection`, `ProjectionRepository` | A projection and the store of its read models, one row (`save`, `findById`, `delete`) or many (`saveAll`, `findAllById`, `deleteAllById`) at a time | [The `Projection` interface](../guide/concepts.md#the-projection-interface) |
| `ReadModelRows` | The rows of one batch: `loadRows`, `loadMore` and `writeRows` of `BaseProjection` | [Reading and writing a batch at once](../guide/read-model-stores.md#reading-and-writing-a-batch-at-once) |
| `ProjectionOptions`, `ProjectionBatching` | The settings of one registration: its start and its sizes | [Batch size and fetch size](../guide/concepts.md#batch-size-and-fetch-size) |
| `StartPosition`, `AwaitedStart`, `SubscriptionStartRefusedException` | Where a consumer that has never run begins, the wait for it, and the refusal of one that does not say | [Where a saga, a subscription or a projection starts](../guide/advanced/start-positions.md) |
| `ProjectionErrorClassifier` | Whether `SKIP` and `DLQ` retry a failed batch or give it up | [Delivery modes](../guide/concepts.md#delivery-modes--what-a-projection-promises) |
| `ReadModelSerializationException` | An `EventStoreException`: the `ObjectMapper` cannot write a read model | [Delivery modes](../guide/concepts.md#delivery-modes--what-a-projection-promises) |
| `PostgresAppendSignal` | The `AppendSignal` of PostgreSQL: one `LISTEN` connection wakes every loop built with it | [Push delivery](../guide/production.md#push-delivery-listennotify) |

`StoreBusyException`, an `EventStoreException` too, says that a lock or a permit was
not granted in time. Nothing was stored, and the same call can succeed later.

---

## Section 5: Configuration — StreamRune.builder()

`StreamRune.Builder` is a bootstrap convenience: call `StreamRune.builder()`, configure the
components, then call `build()` to obtain a ready-to-use `StreamRune` instance, which is itself the
`CommandBus`. It passes the common options through to a `VirtualThreadCommandBus.Builder`. The
complete option set of the command bus is that builder's (`maxInFlightAsyncCommands`,
`dlqEligible`, `deadLetterRetryPolicy`, `inboxRetentionMaxAge`, `allowGraalJit` and the others),
and it is the builder the Spring, Quarkus and Micronaut integrations and the e-commerce demo use;
an application that needs one of those options builds the bus and its runners directly.

| Method | Description | Default |
|---|---|---|
| `eventStore(EventStore)` | Sets the event store directly. Mutually exclusive with `eventStoreFactory`. | — (required unless `eventStoreFactory` is set) |
| `eventStoreFactory(EventStoreFactory)` | Sets a factory to lazily create the event store (e.g., `PostgresEventStoreFactory`). | — |
| `eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)` | Sets a provider that receives the builder's accumulated settings (type registry, crypto engine, upcasters) and returns the `EventStoreFactory`. `close()` closes the factory it returned when it is `AutoCloseable`. | — |
| `eventTypeRegistry(EventTypeRegistry)` | The registry the command bus names every event through; for `eventStoreFactory(ConfiguredEventStoreFactory)` and `eventStoreFactoryProvider(...)` also the one `EventStoreSettings.typeRegistry()` carries. Exclusive with `registerEventType` / `registerStateType`. | — (required with `eventStore(...)` and `eventStoreFactory(EventStoreFactory)`) |
| `registerEventType(String name, Class<?> eventClass)` | Registers an event class under a name in the facade's own registry: the command bus stores its events under that name, and the store the facade builds reads the name back. Factory forms only. With a decider registered and neither this, `registerStateType` nor `eventTypeRegistry(...)` called, `build()` refuses. | — |
| `registerStateType(String name, Class<?> stateClass)` | Registers a snapshot state class under a name in the facade's own registry: the store the facade builds saves the aggregate's snapshots under that name and reads the name back to the class. Factory forms only. | — |
| `commandNames(CommandNames)` | The application's command names, applied to the registry the command bus derives from its registrations (see [Command names](#command-names-commandtyperegistry-and-commandnames)). Refused beside `commandTypeRegistry(...)`. `commandTypes()` on the built facade returns the registry in use; a `DeadLetterRetryRunner` on the facade reads with it. | none (every command under its simple name) |
| `commandTypeRegistry(CommandTypeRegistry)` | An explicit command registry in place of the derived one; `build()` refuses one that does not name every command the bus routes and can list. | none |
| `register(AggregateType, Class<C>, Function<C,AggregateId>, Decider<C,?,?>)` | Registers a decider for a command type under the aggregate type it belongs to, with a **typed** `AggregateId` extractor function (not a raw `String`). The call refuses (`IllegalArgumentException`) a second registration for the same command type, a command type that overlaps an already-registered one (one is assignable to the other) under a different aggregate type, and a decider instance already registered under a different aggregate type. Several unrelated command roots may share one aggregate type. | — (required per command type) |
| `commandInbox(CommandInbox)` | The inbox the command bus executes keyed commands with: `execute(command, key)` records each key and answers a repeated key with the recorded result. A saga runner and the dead-letter retry runner need it; `supportsIdempotentExecution()` reports `true` only with it. The event store stores the inbox rows in the transaction of the append (for PostgreSQL, a `PostgresCommandInbox` over the store's `DataSource`). | none (a keyed call is refused) |
| `locker(AggregateLocker)` | Overrides the default striped in-process locker (`AggregateLocker.acquireLock(StreamId, Duration)` locks one typed stream). | `LocalStripedLocker` with 1024 stripes |
| `lockTimeout(Duration)` | Maximum wait time to acquire an aggregate lock; `null` is rejected at the builder. | `Duration.ofSeconds(5)` |
| `stripeCount(int)` | Stripe count for the default `LocalStripedLocker`. | `1024` |
| `retryPolicy(RetryPolicy)` | Retry policy for a transient failure: `OptimisticLockException` and `LockException`. | `RetryPolicy.DEFAULT` (3 attempts, 50 ms initial, 2× backoff, jitter) |
| `snapshotPolicy(SnapshotPolicy)` | Controls when snapshots are persisted. | `SnapshotPolicy.never()` |
| `cryptoEngine(CryptoEngine)` | Enables field-level encryption via the `@Encrypted` annotation. | none |
| `upcasters(List<EventUpcaster>)` | Event upcasters for schema evolution. Applied on read. `null` is rejected. | none |
| `interceptors(List<CommandInterceptor>)` | Command interceptors for cross-cutting concerns. | none |
| `interceptors(CommandInterceptor...)` | Varargs convenience form of `interceptors(List)`. | none |
| `tracing(StreamRuneTracing)` | The tracing the command bus starts the `command/{CommandType}` span through, and its default locker the `lock/acquire` span, and that decorates each projection registered with `registerProjection` (see [Tracing](../guide/production.md#tracing)). | `StreamRuneTracing.NOOP` (traces nothing) |
| `asyncTaskWrapper(UnaryOperator<Runnable>)` | Wraps each task `executeAsync` spawns. Runs on the submitting thread, so it can capture thread-bound caller context (a logging MDC, for example) that does not cross into the new virtual thread. The trace context needs none: the bus carries it through its tracing's `StreamRuneTracing.propagating(Runnable)`, around the wrapper, so an async command's span, and a span the wrapper opens, is a child of the caller's; a wrapper that makes another context current around the task (a root one, for a trace of its own) decides the command's. | none |
| `unboundRequestContext(Supplier<RequestContext>)` | Where a command dispatched on a thread with `StreamRuneContext.CURRENT` unbound takes its request context from. Asked once per dispatch on the dispatching thread (on entry to `execute`, at submission in `executeAsync`), never while `CURRENT` is bound; its answer is bound as `CURRENT` for the whole dispatch, so it is the identity the command is authorized and audited as. `null` answer: no context. The Spring, Micronaut and Quarkus integrations set it to the request's context (see their READMEs). | none |
| `objectMapper(ObjectMapper)` | The Jackson `ObjectMapper` that writes a command as JSON when the bus dead-letters it. Required when `deadLetterQueue` is set. The retry runner rebuilds the command from that JSON on replay, so a command type must round-trip through Jackson (records do by default; see [Dead-letter queue](../guide/advanced/retry-and-resilience.md#dead-letter-queue)). `DeadLetterRetryRunner.createObjectMapper(cryptoEngine)` builds a mapper for both sides. | none (the framework integrations supply one) |
| `deadLetterQueue(DeadLetterQueue)` | Persists commands that fail after all retries. Once a command's entry is stored, `execute` throws `CommandDeadLetteredException` (`commandId()`, `streamId()`, `idempotencyKey()`, `pendingOutcome()`, the failure as its cause): the outcome is pending, not final (see [A dead-lettered command's caller is told so](../guide/advanced/retry-and-resilience.md#a-dead-lettered-commands-caller-is-told-so)). | none |
| `metrics(StreamRuneMetrics)` | Metrics collector (e.g., `MicrometerStreamRuneMetrics`). `null` is rejected. | `StreamRuneMetrics.NOOP` |
| `registerProjection(ProjectionName name, Projection, ProjectionDeliveryMode)` | Deprecated: use `register(...)` of a `MultiProjectionRunner` built beside the facade. Registers a projection to run via `startProjections()` under its declared delivery mode — `TRANSACTIONAL_LOCAL`, `AT_LEAST_ONCE_IDEMPOTENT` or `EXTERNAL_EFFECT`; required, there is no default (see [Delivery modes](../guide/concepts.md#delivery-modes--what-a-projection-promises)). The runner checks the mode against its `AtomicBatchProcessor` before it reads an event. | none |
| `registerProjection(ProjectionName, Projection, ProjectionDeliveryMode, ReadModelStore)` | Deprecated: use `register(...)` of a `MultiProjectionRunner` built beside the facade. As above, on an explicit read-model store: the projection's checkpoint is read from and committed through `store.checkpointTarget()`, so a `TRANSACTIONAL_LOCAL` projection's read models and checkpoint commit in one transaction of that store, and the runner checks the mode against the store's processor. Throws `IllegalArgumentException` if the projection's `writeTarget()` is not `store.repository()`. | none |
| `registerProjection(ProjectionName, Projection, ProjectionDeliveryMode, CheckpointTarget)` | Deprecated: use `register(...)` of a `MultiProjectionRunner` built beside the facade. As above, on an explicit checkpoint target — typically `offsetStore.subscriptionCheckpoint()` for an `AT_LEAST_ONCE_IDEMPOTENT` projection that writes outside any read-model store. `startProjections()` calls `ProjectionRunner.run(name, projection, mode, target)`; `ContinuousProjectionRunner` and `PollingProjectionRunner` route it, and a runner that cannot route refuses it (`UnsupportedOperationException`, logged by projection name) rather than running it on its own pair. | none |
| `registerProjection(ProjectionName, Projection, ProjectionDeliveryMode, CheckpointTarget, ProjectionOptions)` | For an application that keeps the deprecated methods above and has to state a start: as above, with the settings of this projection: its start position and its sizes (see [Where a projection starts](../guide/concepts.md#where-a-projection-starts)). The target can be `null` for the runner's own pair. A runner that does not implement `ProjectionRunner.run(name, projection, mode, target, options)` refuses options that state something. | none |
| `projectionRunner(ProjectionRunner)` | Deprecated: build a `MultiProjectionRunner` beside the facade. Sets the projection runner implementation. | none |
| `projectionRunnerFactory(ProjectionRunnerFactory)` | Deprecated: build a `MultiProjectionRunner` beside the facade. Creates one runner per registered projection. | none |
| `subscriptionConfig(SubscriptionConfig)` | Deprecated: use `subscriptionConfig(...)` of the `MultiProjectionRunner`. Sets polling interval and jitter for live subscriptions. | `SubscriptionConfig.DEFAULT` |
| `build()` | Builds the `StreamRune` instance. Throws `IllegalStateException` if neither `eventStore` nor `eventStoreFactory` is configured, or if a registered command type declares `@RequireRole`/`@RequirePermission` and no `AnnotationAuthorizationInterceptor` is among the interceptors (see [Authorization](../guide/advanced/authorization.md#annotation-based-authorization)). | — |

**Optional collaborators take no `null`.** Across the framework's builders and constructors,
`metrics(...)`, `tracing(...)`, `leadership(...)`, `healthContributor(...)` and `upcasters(...)`
default to their empty value: `StreamRuneMetrics.NOOP`, `StreamRuneTracing.NOOP`,
`SubscriptionLeadership.NOOP` (always leader, unfenced), `SubscriptionHealthContributor.NOOP`
(registers nothing, reports no subscription) and no upcasters. Pass that value, or leave the
setter out; a `null` argument throws `NullPointerException` with the message `<name> is required`.
The documented exceptions are `PostgresEventStore.create(...)` and
`InMemoryEventStore.withUpcasters(...)`, whose upcaster list may be `null` for none.

---

## Javadoc

For exhaustive method-level detail, type hierarchies, and record component documentation, see
the generated Javadoc:

```bash
./gradlew javadoc
# Output: build/docs/javadoc/index.html
```

The Javadoc is organized by module:
- `streamrune-core` — all contracts, value types, and extension point interfaces
- `streamrune-runtime` — `StreamRune` facade, `VirtualThreadCommandBus`, and built-in interceptors
- `streamrune-postgres` — `PostgresEventStore`, `PostgresEventStoreFactory`, and Postgres-specific types
- `streamrune-sqlite` — `SqliteBackend`, the `SqliteDatabase` handle, and the SQLite stores
