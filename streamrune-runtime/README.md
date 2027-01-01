# StreamRune Runtime

Command bus, projection runners, and aggregate locking for StreamRune.

## Overview

StreamRune Runtime provides the runtime layer for a StreamRune application: a command bus built on Java virtual threads, projection runners for building read models, and distributed aggregate locking.

`StreamRune` is a bootstrap convenience: a fluent builder facade that wires together an `EventStore`, registered deciders, projections, and cross-cutting concerns, and is itself the `CommandBus`. Its builder passes the common options through to `VirtualThreadCommandBus.Builder`, whose complete option set the Spring, Quarkus and Micronaut integrations use; build the bus and its runners directly for an option the facade does not offer.

```mermaid
graph LR
    C[Command] --> B[CommandBus]
    B --> D[Decider]
    D --> E[EventStore]
    E --> F[(events)]
    F --> G[ProjectionRunner]
    G --> Q[Query views]
```

## Usage

```java
var streamRune = StreamRune.builder()
    // Crypto/upcasters/type-registrations/tracing are only honored on a store the facade
    // constructs itself — pass eventStoreFactoryProvider(...) so the engine reaches it.
    // The store borrows from your DataSource; closing the DataSource stays with you.
    .eventStoreFactoryProvider(settings ->
        new PostgresEventStoreFactory(dataSource, settings.typeRegistry())
            .cryptoEngine(settings.cryptoEngine())
            .upcasters(settings.upcasters())
            .tracing(settings.tracing()))
    .cryptoEngine(cryptoEngine)
    .tracing(tracing)
    // One registry for the store and the command bus: the bus stores OrderPlaced under
    // "OrderPlaced", and the store reads that name back to the class.
    .registerEventType("OrderPlaced", OrderPlaced.class)
    .register(AggregateType.of("order"), PlaceOrderCommand.class,
        c -> AggregateId.of(c.orderId()), new OrderDecider())
    .metrics(micrometerMetrics)
    .build();

CommandBus.CommandResult result = streamRune.execute(new PlaceOrderCommand(orderId, items));
```

> If you already hold a **pre-built** `EventStore` (or pass a configured factory to
> `eventStoreFactory(EventStoreFactory)`), set the engine on the store's factory
> directly (e.g. `new PostgresEventStoreFactory(...).cryptoEngine(...)`) and do **not** also
> call `.cryptoEngine(...)` on the `StreamRune` builder — `build()` rejects crypto, upcasters,
> and `registerEventType`/`registerStateType` on those forms via `requireNotConfigured`.
> Pass the registry that store reads with to `eventTypeRegistry(...)` instead: the command bus
> names every event through it, and `build()` refuses these forms without it.
>
> ```java
> var typeRegistry = SimpleEventTypeRegistry.builder().registerSealed(OrderEvent.class).build();
> var streamRune = StreamRune.builder()
>     .eventStore(new PostgresEventStoreFactory(dataSource, typeRegistry).create())
>     .eventTypeRegistry(typeRegistry)
>     .register(AggregateType.of("order"), PlaceOrderCommand.class,
>         c -> AggregateId.of(c.orderId()), new OrderDecider())
>     .build();
> ```

## Key Components

| Component | Description |
|---|---|
| `StreamRune` | Fluent builder facade, implements `CommandBus` and `AutoCloseable` |
| `VirtualThreadCommandBus` | Command bus using Java virtual threads for concurrent command processing; names every event it appends through its `EventTypeRegistry` and refuses an event class the registry has no name for before anything is written; names every command once, at dispatch, through its command registry (`commandTypes()`: derived from its registrations with the `CommandNames` given to `commandNames(...)`, or the one given to `commandTypeRegistry(...)`), and stores that name in the inbox, the dead-letter queue and the audit log |
| `DerivedCommandTypes` | The command registry a bus derives from its decider registrations: every concrete class of a registered sealed root and every registered concrete root under its simple name, with the `CommandNames` overrides applied. A bus walks its sealed command roots every time it is built, so in a native image each sealed root must be registered for reflection |
| `LocalStripedLocker` | Per-aggregate-ID locking with configurable stripe count (default: 1024) |
| `ContinuousProjectionRunner` | Runs one projection continuously |
| `MultiProjectionRunner` / `ScheduledProjectionRunner` | Run one registration or many, continuously or on a cron schedule |
| `PollingProjectionRunner` | Deprecated: use `MultiProjectionRunner` |
| `DeadLetterRetryRunner` | Replays dead-lettered commands on a schedule or on an operator's request |
| `ProjectionDeadLetterReplayer` | Applies the batches a `DLQ` projection gave up |
| `SagaRunner`, `SagaTimeoutRunner`, `SagaCompensationRetrySweeper`, `SagaDeadLetterReplayer` | Step the sagas, enforce their deadlines, retry their compensations, replay their dead letters |
| `OutboxPoller` | Relays the outbox to an `OutboxPublisher` |
| `SseEventPublisher` | In-process fan-out behind the Server-Sent Events endpoint: `publish(EventEnvelope)` routes an event to the subscribers of its own stream |
| `SseEventFeed` | Publishes every event stored after its start to an `SseEventPublisher` — a polling subscription that begins at the head of the global stream; live, best-effort, at-most-once |

## Builder Options

| Option | Description |
|---|---|
| `eventStore(EventStore)` | A pre-built event store (not closed by `close()`) |
| `eventTypeRegistry(EventTypeRegistry)` | The registry the command bus names every event through, and the one a factory form's `EventStoreSettings` carries; required with `eventStore(...)` and `eventStoreFactory(EventStoreFactory)`, exclusive with `registerEventType`/`registerStateType` |
| `registerEventType(String, Class)` / `registerStateType(String, Class)` | Accumulate the facade's own registry, for the factory forms; with a decider registered, `build()` refuses a facade where neither these nor `eventTypeRegistry(...)` configure one |
| `eventStoreFactoryProvider(settings -> factory)` | Builds the event store factory from the collected settings; the facade calls `create()`, and closes the factory on `close()` when it is `AutoCloseable` |
| `commandNames(CommandNames)` / `commandTypeRegistry(CommandTypeRegistry)` | The names commands are stored under: overrides of the derived names, or an explicit registry (one or the other); `commandTypes()` on the facade returns the registry in use |
| `register(AggregateType, Class, Function, Decider)` | Register a decider for a command type under the aggregate type its streams carry (`order` → streams `order:<id>`); refuses a duplicate command type, overlapping command roots under different types, and one decider instance under two types |
| `commandInbox(CommandInbox)` | The inbox keyed commands (`execute(command, key)`) are recorded in; a saga runner and the dead-letter retry runner need it |
| `cryptoEngine(CryptoEngine)` | Encryption engine for event payloads (factory forms only) |
| `upcasters(List<EventUpcaster>)` | Schema migration chain (factory forms only) |
| `locker(AggregateLocker)` | Aggregate locking (default: `LocalStripedLocker`) |
| `retryPolicy(RetryPolicy)` | Retry policy for optimistic lock conflicts |
| `snapshotPolicy(SnapshotPolicy)` | Snapshot frequency |
| `metrics(StreamRuneMetrics)` | Metrics collector (use `MicrometerStreamRuneMetrics` from `streamrune-integration-api`) |
| `registerProjection(ProjectionName, Projection, ProjectionDeliveryMode)` | Deprecated: use `register(...)` of a `MultiProjectionRunner` built beside the facade. Register a projection to run under its declared delivery mode (required, no default); requires `projectionRunnerFactory(...)` or `projectionRunner(...)`, otherwise `build()` throws |
| `projectionRunnerFactory((store, config) -> runner)` | Deprecated: build a `MultiProjectionRunner` beside the facade. Creates one projection runner per registered projection |
| `deadLetterQueue(DeadLetterQueue)` | Queue for failed commands after retries exhausted (requires `objectMapper(...)`) |

## Requirements

- Java 25 (uses virtual threads)
- Depends on `streamrune-core` and `streamrune-crypto-api`

## Installation

```groovy
// build.gradle
implementation("org.streamrune:streamrune-runtime:1.1.1")
```

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-runtime:1.1.1")
```

> A release resolves from `https://maven.streamrune.com`: see
> [Add StreamRune](../docs/guide/getting-started.md#add-streamrune). The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../README.md#preview-builds). The [CHANGELOG](../CHANGELOG.md) says what
> each release contains.

## Best Practices

- **Use virtual threads correctly** — `execute(...)` runs the command synchronously on the calling thread and blocks it on the aggregate lock and event-store I/O, so call it from virtual threads where you can; `VirtualThreadCommandBus.executeAsync(...)` (the `AsyncCommandBus` contract; the `StreamRune` facade exposes only `execute`) runs each command on its own virtual thread.
- **Stripe count** — `LocalStripedLocker` uses 1024 stripes by default. Increase for high-contention aggregates, or use `PgAdvisoryLocker` for distributed deployments.
- **Snapshot policy** — configure `SnapshotPolicy.everyNEvents(100)` or similar to avoid replaying all events on every aggregate load.
- **Declare what each projection promises** — every runner builder takes an explicit `atomicProcessor(...)` and every registration a `ProjectionDeliveryMode`. A projection that extends `BaseProjection` over the `JdbcProjectionRepository` you pass as the processor is `TRANSACTIONAL_LOCAL` (its writes and the checkpoint commit in one transaction); one that writes anywhere else is `AT_LEAST_ONCE_IDEMPOTENT` and must be idempotent. `AtomicBatchProcessor.nonAtomicAtLeastOnce()` is the processor for a runner of `AT_LEAST_ONCE_IDEMPOTENT` projections without leadership. The runners check the pairing before they read an event — see [Delivery modes](../docs/guide/concepts.md#delivery-modes--what-a-projection-promises).

  ```java
  // Read models, their checkpoints (readmodel_checkpoint) and the processor, on one DataSource;
  // create(...) applies and validates the read-model schema.
  var store = PostgresReadModelStore.create(
      "postgres", dataSource, JdbcProjectionRepository.createObjectMapper(cryptoEngine), true, true);
  var runner = ContinuousProjectionRunner.builder()
      .eventStore(eventStore)
      .offsetStore(store.checkpoints())         // PostgresReadModelCheckpoints: what the processor advances
      .atomicProcessor(store.processor())       // the store's JdbcProjectionRepository
      .build();
  // run(...) blocks until the runner is stopped; give it a thread of its own.
  // OrderProjection extends BaseProjection and saves under the name it is registered under.
  runner.run(ProjectionName.of("orders"), new OrderProjection(store.repository()),
      ProjectionDeliveryMode.TRANSACTIONAL_LOCAL);
  ```

  A `JdbcProjectionRepository` checkpoints in `readmodel_checkpoint`, so never give its runner a
  `PostgresOffsetStore` (the event store's `subscription_checkpoint`): the runner would re-read
  batches the processor already committed and halt. An `AT_LEAST_ONCE_IDEMPOTENT` projection that
  writes elsewhere runs on `PostgresOffsetStore#subscriptionCheckpoint()` instead.
- **Close on shutdown** — call `streamRune.close()` to stop projections, close the command bus, close the event store the facade created from a factory when it is `AutoCloseable` (a PostgreSQL store in group-commit mode holds its batcher thread until then), and close an `AutoCloseable` factory passed via `eventStoreFactory(EventStoreFactory)` or produced by `eventStoreFactoryProvider(...)`. A store passed via `eventStore(EventStore)` is not closed: close it yourself after the facade. `PostgresEventStoreFactory` owns nothing to close: the event store borrows from your `DataSource`, which you close yourself.

## Known Limitations

- `LocalStripedLocker` is **single-JVM only** — does not coordinate across nodes. Use `PgAdvisoryLocker` from `streamrune-postgres` for distributed deployments.
- The module is built with a Java 25 toolchain and requires a Java 25 runtime.
- Projection runners run on every instance by default (`SubscriptionLeadership.NOOP`, always leader). For multiple replicas, pass `LeaseBasedLeadership` from `streamrune-postgres` — a database-clocked lease with a fencing epoch — to the runner builders' `leadership(...)`, together with a processor that fences (`JdbcProjectionRepository`, or `PostgresSubscriptionCheckpointProcessor` from `PostgresOffsetStore#subscriptionCheckpoint()`; a runner refuses real leadership over one that does not), so at most one replica consumes each projection and a superseded leader's writes are rejected. The Spring, Quarkus and Micronaut integrations wire it automatically when a `DataSource` is present (`streamrune.subscription.single-active-consumer.enabled`, default on).
- The plain facade has no health surface: a projection thread started by `startProjections()` that dies is reported only as an ERROR log.
- `SseEventPublisher` and `SseEventFeed` require a web framework integration (Spring, Quarkus, or Micronaut) to expose the SSE endpoint; the integration creates, starts and closes both when `streamrune.sse.enabled=true`. The feed is not durable: it keeps no stored offset and delivers only to clients connected at that moment.
