# StreamRune Postgres

PostgreSQL-backed `EventStore` implementation. Uses JSONB for event payloads, advisory locks for distributed concurrency, and LISTEN/NOTIFY for live event delivery.

## Overview

Production-grade persistence for StreamRune. Optimistic locking via a unique constraint on `(aggregate_type, aggregate_id, version)`, snapshot storage, gap-free commit-ordered global offsets, a dead letter queue, and subscription support via PostgreSQL LISTEN/NOTIFY.

```mermaid
graph LR
    APP[Application] --> PS[PostgresEventStore]
    PS --> PG[(PostgreSQL)]
    PG -->|LISTEN/NOTIFY| SUB[Subscriptions]
```

## Installation

```groovy
// build.gradle
implementation("org.streamrune:streamrune-postgres:1.1.0")
```

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-postgres:1.1.0")
```

> A release resolves from `mavenCentral()`; the [Status](../README.md#status) of the README says
> whether it is published yet. The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../README.md#preview-builds). The [CHANGELOG](../CHANGELOG.md) says what
> each release contains.

Besides HikariCP, Flyway, the PostgreSQL JDBC driver and SLF4J, the module brings, at runtime scope
only, Dropwizard Metrics 4.2 and 5.0 (`metrics-core` and `metrics-healthchecks` of each) and
Micrometer: HikariCP checks for those types, and a GraalVM native-image build of the Quarkus and
Micronaut integrations fails unless they resolve. StreamRune never creates them, and HikariCP uses
them only when the application hands it a registry of its own, so a dependency report or a
vulnerability scan of an application lists them although StreamRune never runs them.

## Database Schema

The schema ships with the module as a Flyway series at `classpath:db/streamrune-migration`: the
baseline `V001__streamrune_baseline.sql` and `V002__subscription_start_offset.sql`, which adds the
column `start_offset` to `subscription_checkpoint`. It is recorded in its own history table,
`flyway_schema_history_streamrune`, so it never shares a version namespace with the application's
own migrations, and every object is created unqualified in the connection's current schema. The
baseline creates `event_stream`, `global_offset_lock`, `snapshot_store`, `subscription_checkpoint`,
`subscription_leases`, `projection_dead_letters`, `command_inbox`, `dead_letter_queue`,
`audit_log`, `event_audit_log`, `outbox_events`, `saga_state` and `saga_dead_letters`, and the functions
`streamrune_raise(text, text, text)`, through which the append reports a failed check, and
`streamrune_take_offsets(integer)`, through which it takes the global write lane. Read the
files themselves for the column definitions.

`PostgresEventStoreFactory.create()` applies it by default (`autoInitializeSchema(true)`); it
tolerates a schema that already holds the application's own tables. When the configured
`CryptoEngine` needs crypto tables, it also applies the crypto baseline at
`classpath:db/crypto-migration` (shipped in `streamrune-postgres-crypto`) on its own history table,
`flyway_schema_history_crypto`.

The factory looks up each script by its exact name instead of letting Flyway list the
migration directory, so auto-initialization also works in a GraalVM native image, provided the
scripts are registered as resources (the Spring, Quarkus and Micronaut integrations register both
series; a plain-Java application follows Quickstart §10). A script missing from the class path
fails `create()` and `initializeSchema()` with an `IllegalStateException` that names it, before
anything is written. The module's `native-image.properties` enables the `https` URL protocol, which
Flyway needs to construct itself in a native image.

Flyway logs through SLF4J, the facade the framework itself logs through: the factory names the
back end (`loggers("slf4j")`) instead of leaving Flyway to probe the class path for one. In a native
image that probe sees only the classes registered for reflection, so its outcome would depend on
the rest of the image.

`create()` then validates the schema with `SchemaValidator` (`validateSchema(true)` by default):
a missing required table or column, a missing `global_offset_lock` row or one the connected role
cannot lock (`SELECT` and `UPDATE`), a `streamrune_raise` function that is missing, not a `VOLATILE`
function returning `boolean` or not executable by the connected role (`EXECUTE`), a
`streamrune_take_offsets` function that is missing, not a `VOLATILE` function returning `bigint`
with `SET enable_seqscan = off` or not executable, a checkpoint above the highest stored offset, or
a `flyway_schema_history_streamrune` version
behind the one this build ships fails with `SchemaValidationException`; a missing history table only
logs a warning. To manage the schema yourself, call `autoInitializeSchema(false)` and apply the same
migration location with your own Flyway run, on the same history table.

## Usage

```java
PostgresEventStoreFactory factory = new PostgresEventStoreFactory(dataSource, typeRegistry)
    .cryptoEngine(cryptoEngine)                  // optional
    .upcasters(upcasters)                        // optional
    .statementTimeout(Duration.ofSeconds(30))    // optional, the default
    .maxConcurrentAppends(4)                     // optional, the default
    .appendMode(AppendMode.SINGLE_FLIGHT);       // optional, the default; or GROUP_COMMIT
PostgresEventStore store = factory.create(); // applies + validates the schema
// ...
store.close(); // on shutdown, before the pool: ends a group-commit store's batcher thread
```

The store borrows one connection from `dataSource` per operation and returns it when the operation
ends. The factory builds no pool of its own and changes none of the DataSource's settings, so pass
your application's connection pool (HikariCP, Agroal, …): its size and settings are the ones in
force, and closing it stays with your application. A plain `PGSimpleDataSource` works, but opens a
new physical connection for every operation.

`statementTimeout` (default 30 s; `Duration.ZERO` sets none) bounds every statement the store runs.
An append transaction carries it as `SET LOCAL statement_timeout`, which also covers the outbox,
inbox and audit rows written in that transaction; every other statement carries it as its JDBC
query timeout. Neither touches the connection's session, so the next borrower sees your own
`statement_timeout` again. A statement past the bound fails with SQLState `57014`, reported as an
`EventStoreException`. An append transaction as a whole is bounded one second above it
(`transaction_timeout`, SQLState `25P04`). The transaction of a group-commit batch (below) also
sets `SET LOCAL plan_cache_mode = force_generic_plan`, so the server keeps one plan of the statement
that decides the batch, and `SET LOCAL enable_seqscan = off`, so the head of each stream, the
command inbox and the saga rows are read through their indexes whatever the statistics say. Both end with the transaction, so they are safe under transaction
pooling; with `prepareThreshold=0` the server plans that statement for every batch.

An append is one multi-statement batch that ends with its own `COMMIT`. At most
`maxConcurrentAppends` appends of a store are in the database at a time; further ones wait for a
permit without a connection. An append whose idempotency key or saga another transaction holds is
refused by the server and sent again after a pause, in which it holds neither permit nor connection.
All waits of one append together take at most one statement timeout, then it fails with a
`StoreBusyException` (an `EventStoreException`) caused by SQLState `57014`; nothing is stored. The [production
guide](../docs/guide/production.md#write-capacity-one-global-write-lane) has the sizing, the
failures and the driver and server settings (`socketTimeout`, `preferQueryMode`,
`log_min_error_statement`). Where the server logs slow statements or runs `auto_explain`, set
`log_parameter_max_length = 0` and `auto_explain.log_parameter_max_length = 0` for the application's
role, or the log holds the payloads of appends that waited for the global write lane (the row lock
of `global_offset_lock` that `streamrune_take_offsets` takes); leave
`log_parameter_max_length_on_error` at `0`. One append must stay below 1 GB.

`appendMode(AppendMode.GROUP_COMMIT)` (`streamrune.event-store.append-mode=group-commit` with an
integration) is the opt-in alternative to single flight: one thread of the store, its batcher
(`streamrune-append-batcher-<n>`), commits the appends that queued while its previous batch ran as
one transaction with one flush, at most 128 appends or 4,096 events, without a timer. Each append is
still decided on its own; `maxConcurrentAppends` does not apply, and the batcher holds one pool
connection at a time. When a batch loses its session around the commit, every append of the batch
fails with an unknown outcome and the batch is not sent again: keyed appends replay from the
recorded result, unkeyed ones carry the single-flight risk for up to 128 appends at once. The store
is `AutoCloseable`; close it to stop the batcher. The [production
guide](../docs/guide/production.md#group-commit-opt-in) has when it pays off, with measured numbers,
what it costs and why it is not the default.

The `event_type` column holds the name each envelope carries, and the store refuses an append in
which an envelope carries a name `typeRegistry` would not read back as the class of its event
(`UnknownEventTypeException` for a name the registry does not know,
`UnregisteredEventClassException` for a name of another class). The check runs on the caller's
thread before the first event is serialized, before a permit, a connection or, in group-commit
mode, a place in a batch: a refused append writes nothing, claims no key, creates no subject key of
an `@Encrypted` field and fails no other caller's append. A command bus that names its events
through the same registry never meets the refusal. The `state_type` column of `snapshot_store`
holds the name the registry gives the state class (`stateTypeOf`).

## JSONB Event Format

**Payload column:**
```json
{
  "orderId": "order-123",
  "product": "Widget",
  "qty": 3
}
```

`@Encrypted` fields are stored as ciphertext in the payload when a `CryptoEngine` is configured.

**Metadata column:** the serialized `EventMetadata` record — `eventId`, `commandId`, `traceId`,
`correlationId`, `causationId`, `userId`, `timestamp`, `baggage`, `sagaOrigin` (the
saga whose dispatch caused the event as `{"sagaType": …, "sagaId": …, "hop": …}`, `null` for every
other event) and `spanContext` (the span of the command that appended the event as `{"traceId": …,
"spanId": …}`, left out when the command was not traced). An event with an origin holds the reserved correlation id `streamrune:saga:<sagaType>:<sagaId>`,
up to 372 characters; every other event holds the caller's own, which the request edge bounds at
255 characters and refuses with the `streamrune:` prefix.

## Key Components

| Component | Description |
|---|---|
| `PostgresEventStore` | Main implementation, JSONB storage, optimistic locking |
| `PostgresEventStoreFactory` | Factory: constructor + fluent setters + `create()`; applies and validates the schema, builds the store on your DataSource |
| `PgAdvisoryLocker` | Distributed locking via `pg_advisory_xact_lock` |
| `PostgresNotificationSubscription` | Live events via LISTEN/NOTIFY |
| `HybridEventSubscription` | Combines polling + notifications |
| `PostgresAppendSignal` | The `AppendSignal` that one `LISTEN` connection drives: every polling subscription, outbox relay or feed built with it reads after a `NOTIFY`, within milliseconds when it has been idle for the signal's `minWakeInterval` (default 250 ms), otherwise once that is over since its last read (measured at the default: median 10–18 ms with appends 2 s apart, 10–126 ms at 50 to 200 appends/s, 99th percentile up to 266 ms); the integrations' bean on PostgreSQL |
| `PostgresDeadLetterQueue` | Dead letter queue for failed commands |
| `LeaseBasedLeadership` | Single-active-consumer leadership: a database-clocked lease with a fencing epoch |
| `SchemaValidator` | Checks required tables, columns, the global write lane (row, privileges, `streamrune_take_offsets`), the `streamrune_raise` function, checkpoints against the highest offset and the schema history version |
| `PostgresServerVersion` | The supported server floor (PostgreSQL 17) and its startup check, `requireSupported(dataSource)`; `UnsupportedServerVersionException` is what an older server gets |

## Requirements

- Java 25
- PostgreSQL 17 or newer (uses JSONB, advisory locks). CI runs every PostgreSQL-backed suite on 17 and on 18; `PostgresEventStoreFactory.create()` refuses an older server with `UnsupportedServerVersionException` before it migrates anything, whatever the schema flags say (`PostgresServerVersion.requireSupported(dataSource)` is the same check for code that builds the stores without the factory)
- Depends on `streamrune-core`, `streamrune-runtime` and `streamrune-crypto-api`, plus Flyway, HikariCP and the PostgreSQL JDBC driver
- HikariCP is an `api` dependency, so it is on your compile classpath: the module builds HikariCP pools (the LISTEN pool, and the lock pool of `PgAdvisoryLocker.withDedicatedPool(jdbcUrl, username, password, maxPoolSize[, metricsTrackerFactory])`), and that last convenience takes HikariCP's `MetricsTrackerFactory`. It is the only public signature that names a HikariCP type: `withDedicatedPool(DataSource)` takes a pool of any library, and `PostgresNotificationSubscription.createListenDataSource` returns a `ListenDataSource` (a `DataSource` the subscription closes with itself)

## Best Practices

- **Size the pools** — the store borrows from the pool you give it (see Usage), which should have at
  least `maxConcurrentAppends` plus one connections for appends and their `NOTIFY` (two in
  group-commit mode: the batcher's and the `NOTIFY`'s), plus what everything else uses. `PgAdvisoryLocker` holds a lock connection for the whole command while the store
  borrows another, so prefer `PgAdvisoryLocker.withDedicatedPool(jdbcUrl, username, password,
  maxPoolSize)` over sharing the event-store pool; `withDedicatedPool(jdbcUrl, username, password,
  maxPoolSize, metricsTrackerFactory)` lets you observe that pool, named `streamrune-advisory-lock`
  (`new MicrometerMetricsTrackerFactory(registry)` gives `hikaricp.connections.*`), whose saturation
  otherwise shows only as failed lock acquisitions (a `LockException` after the pool's 10-second
  connection timeout). `PgAdvisoryLocker.withDedicatedPool(pool)` takes a `DataSource` you built for
  the locker alone with any pool library; the locker closes it when it is `AutoCloseable`.
- **Let the factory own the schema** — keep `autoInitializeSchema` on unless you apply `db/streamrune-migration` yourself; keep `validateSchema` on either way.
- **Use `HybridEventSubscription` for live delivery** — LISTEN/NOTIFY push plus a polling fallback; its javadoc names it the recommended subscription for production.
- **Share one `LISTEN` connection among many subscriptions** — build one started `PostgresAppendSignal` per application and pass it to each `PollingEventSubscription.Builder.appendSignal(...)`: a `HybridEventSubscription` holds a `LISTEN` connection of its own, the signal one for all of them. The integrations do this on PostgreSQL (see [Push delivery](../docs/guide/production.md#push-delivery-listennotify)).
- **Combine with `PgAdvisoryLocker`** — for distributed deployments, use advisory locks instead of `LocalStripedLocker`.

## Known Limitations

- **One write lane** — every append locks the one row of `global_offset_lock`, takes the offsets
  after `max(event_stream.global_offset)` and holds that row lock until it commits, so appends to
  unrelated streams serialize. No client round trip happens while the lock is held, and the lock
  writes no row version, so a long snapshot elsewhere in the database does not slow it. This is the
  price of gap-free, commit-ordered global offsets: write throughput does not grow with application
  instances (see the `PostgresEventStore` class javadoc). Group commit shares one commit among the
  appends that arrive together, so the lane bounds batches instead. Reads and projections never
  touch the lane. Never delete the newest rows of `event_stream`: their offsets would be handed out
  again.
- **Single writable primary** — no multi-master replication; use primary/standby failover (e.g. Patroni) for HA.
- **NOTIFY is best-effort** — it is sent after the append returned its connection, at most once every 20 ms per event store, and carries only the newest committed global offset; events are always read from `event_stream`. A lost notification is recovered by the subscriptions' polling fallback.
- **No embedded mode** — requires a running PostgreSQL instance. Use `InMemoryEventStore` for development without Docker.
