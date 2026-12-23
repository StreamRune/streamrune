# StreamRune 1.0.0 in detail

Area by area, what `1.0.0`, the first release of StreamRune, ships; its entry in the
[CHANGELOG](../../CHANGELOG.md) lists the modules, the requirements, the known limitations and the
license.

## Streams and aggregate types

- A stream is the typed pair `StreamId(AggregateType, AggregateId)`, shown as `<aggregateType>:<aggregateId>`
  in JSON, log lines and the Kafka message key. Two aggregate types may use the same id value without
  sharing a stream, a version counter, a lock, a snapshot, an idempotency binding, a dead-letter row
  or an outbox head.
- Every decider registration names its aggregate type:
  `register(AggregateType, Class<C>, Function<C, AggregateId>, Decider)` on `VirtualThreadCommandBus`,
  the `StreamRune` builder, `InMemoryCommandBus` and the integrations' `DeciderRegistration` beans.
  `AggregateType` syntax is `[a-z][a-z0-9_]{0,31}`. A registration that repeats a command type,
  overlaps a registered command root under a different aggregate type, or registers one decider
  instance under two types is refused with `IllegalArgumentException`; the bus logs each registered
  aggregate type when it is built.
- The command bus composes the `StreamId` once per command, before any interceptor runs.
  `CommandContext`, `AuditEntry` and `EventEnvelope` carry the aggregate type; `AggregateLocker`
  locks a `StreamId`; a dead-letter record holds one `streamId`; the span attribute
  `streamrune.aggregate.type` names it.
- `StreamId` has no bare-string factory. `StreamId.of(AggregateType, AggregateId)` builds one;
  `StreamId.parse` is the decode path for a stored `<type>:<id>` text form. An HTTP request carries the
  two parts as two values (SSE: `GET /api/sse/{aggregateType}/{aggregateId}`, `400` on an invalid
  part).
- `AggregateId.of(value)` is the ingress factory: it refuses a blank value, a value longer than 255
  UTF-16 code units and any C0, DEL or C1 control character with `IllegalArgumentException`, so a
  client-supplied id becomes a rejection before any interceptor runs instead of an SQL error at
  append. The `StreamId` constructor bounds the id by its `VARCHAR(255)` column as well.
- Every stream-keyed table keys on `(aggregate_type, aggregate_id)`; no table stores a composed stream
  id. The columns carry a syntax `CHECK` on the type and, where the stream is optional (dead-letter
  queue, outbox), a both-or-neither `CHECK`.

## Event store — PostgreSQL, gap-free global order

- `EventStore` contract: `load`, versioned `load(streamId, expectedSnapshotVersion)`,
  `append(streamId, events, expectedVersion)` with optimistic concurrency, `appendWithKey`
  (idempotency key committed with the events), `saveSnapshot`, `readStream`, `readGlobalStream`,
  `lastGlobalOffset`. `AppendResult` returns the store-assigned `GlobalOffset`s and the final
  `Version`.
- Saga forward fence in the append: `appendWithKey(…, SagaOrigin forwardOf)` reads the named saga's
  row in the append transaction — after the command inbox claims the key, before any event is
  written — and refuses the append with `SagaForwardFencedException` (nothing stored: no event, no
  inbox key, no outbox or audit row) once the row carries a compensation episode, is terminal or is
  gone. The read takes a transaction-scoped lock that every `PostgresSagaStore` write which stamps
  an episode, ends the saga or deletes its row also takes, so a forward append lands wholly before
  such a write or reads its result; behind such a write the append is refused and sent again after a
  pause in which it holds nothing. `EventStore.sagaFenceStorageIdentity()` (and
  `CommandBus.sagaFenceStorageIdentity()`) names the saga rows a store fences against —
  `PostgresEventStore` answers its `DataSource`, which equals a `PostgresSagaStore`'s
  `storageIdentity()` over the same object; `null` means the store cannot fence. The command bus
  hands the origin to the store only for the forward command saga dispatch names.
- `PostgresEventStore` / `PostgresEventStoreFactory`: JSONB payload and metadata columns, the unique
  constraint `event_stream_stream_version_key` on `(aggregate_type, aggregate_id, version)` for
  optimistic locking (`OptimisticLockException` on conflict), and gap-free, commit-ordered global
  offsets taken under one global write lane: an append locks the single row of `global_offset_lock`
  (`streamrune_take_offsets`), numbers its events after `max(global_offset)` read once the lock is
  granted, and holds the lock until the append transaction commits or rolls back. A committed
  offset N means every offset below N is committed; a rolled-back append leaves no hole. The lock
  writes no row version, so a snapshot that another session holds open does not slow appends.
- **An append is one flight.** The store sends the whole transaction, `COMMIT` included, as one
  multi-statement batch: the settings, the key's claim, the saga's fence, the head check, the
  lane, the events, the outbox entries and the audit entries. No client round trip happens while
  the lane is held.
- **Bounded concurrency.** At most `maxConcurrentAppends`
  (`streamrune.event-store.max-concurrent-appends`, default 4) appends of one store are in the
  database; the others wait without a connection. An append whose key or saga another transaction
  holds pauses (1 ms doubling to 50 ms) without permit, connection or lock and is sent again. One
  deadline, the statement bound, covers all waits; past it the append fails with a
  `StoreBusyException`, interrupted in a wait with an `EventStoreException`, both caused by SQLState
  `57014`; it has stored nothing. Meters:
  `events.append.permit.wait` and `events.append.retries{reason}`.
- **Group commit (opt-in).** `appendMode(AppendMode.GROUP_COMMIT)`
  (`streamrune.event-store.append-mode=group-commit`; `single-flight` is the default) has one thread
  of the store, `streamrune-append-batcher-<n>`, commit the appends that queued while its previous
  batch ran as one transaction with one flush: at most 128 appends or 4,096 events, no timer, one
  pool connection at a time, no permits. Each append is decided on its own and gets the outcome,
  offsets and exceptions of single flight. When a batch loses its session around the commit, every
  append of the batch fails with an unknown outcome and the batch is not sent again: keyed appends
  replay, unkeyed ones carry the single-flight risk for up to 128 appends at once. The store is
  `AutoCloseable` (`PostgresEventStoreFactory.create()` returns `PostgresEventStore`), and the
  integrations, the `StreamRune` facade and a `BackendStores` bundle close it on shutdown; SQLite
  refuses the mode at startup.
  Meters: `events.append.batch.size`, `events.append.batch.deferred`,
  `events.append.batch.redecided`, `events.append.batch.split` and `events.append.outcome.unknown`.
  When it pays off and what it costs: [Group commit](../guide/production.md#group-commit-opt-in).
- **The application's `DataSource` is used as given.** The factory builds no connection pool of its
  own, changes no setting of the `DataSource` and owns nothing that needs closing; the store borrows
  one connection per operation, and the append's `NOTIFY` one more. Hand it a pooled `DataSource`,
  which should have at least `maxConcurrentAppends` plus one connections, plus what the application
  uses.
- **Statement bound.** Every statement the store runs is bounded — `statementTimeout(Duration)`,
  `streamrune.event-store.statement-timeout`, 30 seconds by default, `0s` for none — per transaction
  (`SET LOCAL statement_timeout`) or per statement (the JDBC query timeout), never on the pooled
  session.
- **Transaction bound of an append.** An append transaction also sets `SET LOCAL
  transaction_timeout` one second above the statement bound, in the same batch: a client
  that goes silent inside an append — paused, or cut off from the database without its connection
  closing — has its session ended by the server at that bound (SQLState `25P04`), which releases the
  command's key, a saga's shared fence lock and the global write lane. Transaction-scoped, so it
  works behind a transaction-pooling PgBouncer. A statement bound of zero sets neither bound. Keep
  the driver's `socketTimeout` above this bound; the event store logs a WARN at startup when a
  borrowed connection's network timeout is 0 or not above it.
- Store writes commit correctly on a pool configured with `auto-commit=false` as well as with the
  default: the store commits after its statement and rolls back on failure, leaving the pool's
  setting untouched. This covers the outbox, offsets, snapshots, dead letters, saga state, leases,
  audit, retention sweeps, crypto tombstones, the projection repository, `pg_notify` and `LISTEN`.
- One Flyway baseline per series, each on its own history table so it never collides with the
  application's own migrations: `classpath:db/streamrune-migration/V001__streamrune_baseline.sql`
  recorded in `flyway_schema_history_streamrune` creates `event_stream`, `global_offset_lock`,
  `snapshot_store`, `subscription_checkpoint`, `subscription_leases`, `projection_dead_letters`,
  `command_inbox`, `dead_letter_queue`, `audit_log`, `event_audit_log`, `outbox_events`, `saga_state`
  and `saga_dead_letters`, plus the function `streamrune_raise(text, text, text)`, through which an
  append reports a failed check (`VOLATILE`; the runtime role needs `EXECUTE` on it), and the
  function `streamrune_take_offsets(integer)`, through which an append takes the global write lane
  (`VOLATILE`, `SET enable_seqscan = off`; the runtime role needs `EXECUTE` on it and `SELECT` and
  `UPDATE` on `global_offset_lock`). The factory freezes the lock row after the baseline created
  it and checks that it is frozen; a start that could not freeze it logs a WARN, and the next
  start tries again. A `command_inbox` row holds its command's `event_count`, not its offsets. The crypto
  series `classpath:db/crypto-migration/V001__crypto_baseline.sql` (in
  `streamrune-postgres-crypto`, history table `flyway_schema_history_crypto`) creates
  `encryption_keys`, `forgotten_subjects` and `erased_key_generations`, each only when absent. Every
  object is created unqualified in the connection's current schema.
- The factory applies the baseline at startup (`autoInitializeSchema`, default on; the integrations'
  `streamrune.event-store.schema.auto-initialize`), applies the crypto series when the configured
  `CryptoEngine` reports crypto tables, then validates (`validateSchema`, default on): a missing
  required table or column, a `streamrune_raise` function that is missing, not a `VOLATILE` function
  returning `boolean` or not executable by the role, a `streamrune_take_offsets` function that is
  missing, not of the baseline's declaration or not executable, a `global_offset_lock` without its
  row or that the role cannot lock, a checkpoint above `max(global_offset)`, or a schema-history
  version behind the one this build ships is a `SchemaValidationException` and the application does
  not start. A version ahead of this build or a missing history table only logs a warning.
  Missing-column messages carry the exact `ALTER TABLE`. The Flyway runs of the event-store, crypto
  and read-model series use READ COMMITTED whatever the default isolation of the pool or the
  database, and give each connection back with its own isolation, so replicas that start together
  on a new database under a default of SERIALIZABLE or REPEATABLE READ all start and apply each
  series once. Schema auto-initialization works in a
  GraalVM native image; a missing migration script fails startup and names it. Flyway logs through
  SLF4J: the factory names the back end instead of leaving Flyway to probe the class path for one.
- **PostgreSQL 17 or newer is enforced.** `PostgresEventStoreFactory.create()`, `initializeSchema()`
  and the static `PostgresEventStore.create(...)` read the server version first and throw
  `UnsupportedServerVersionException` on an older server, before anything is written;
  `PostgresServerVersion.requireSupported(dataSource)` is the same check for stores built by hand.
- `PostgresEventStore.create(...)` and `PostgresEventStore.builder().build()` refuse, before touching
  the database, a registered type with an `@Encrypted` component when no `CryptoEngine` is
  configured.
- `EventMetadata` on every envelope: `eventId`, `commandId`, `traceId`, `spanContext`, `correlationId`,
  `causationId`, `userId`, `timestamp`, allow-listed W3C baggage and `sagaOrigin`, built by the
  command bus from the bound `StreamRuneContext`. `sagaOrigin` (`SagaOrigin`: saga type, saga id,
  hop) names the saga whose dispatch caused the event and is `null` on every other event;
  `causationId` names the event the command reacted to and is `null` on a causation root. The bus
  copies both from the dispatch cause (`StreamRuneContext.CAUSE`) that saga dispatch and
  `StreamRuneContext.continuing` bind, never from a request header or a baggage entry.
- `StreamRuneContext.continuing(EventEnvelope)` returns the bindings for commands a listener
  dispatches in reaction to a stored event (a process manager):
  `StreamRuneContext.continuing(event).run(() -> commandBus.execute(command, key))`. The events of
  such a command carry the causing event's id as `causationId`, its correlation and trace ids, and
  its saga origin one hop further (`SagaOrigin.nextHop()`), or no origin when the causing event has
  none. A continuation runs with no user, no captured authority, no baggage and without the saga
  privileges (`StreamRuneContext.isSagaDispatch()` is `false`). A failed command dispatched inside
  `continuing` is not dead-lettered, whether or not the causing event carries a saga origin: the
  listener lets a failure worth retrying propagate and its subscription delivers the event again,
  and handles a rejection by the domain itself. A listener that wants a failed command parked in
  the dead letter queue dispatches it outside `continuing`. `continuing`
  trusts the envelope it is given, which is meant to be one read from the event store.
- `PgAdvisoryLocker` — distributed per-stream pessimistic locking via `pg_advisory_xact_lock` over the
  typed stream, on a dedicated pool so lock connections never starve the application pool.
  `withDedicatedPool(DataSource)` takes a pool built with any library; the locker owns it and closes
  it with itself. The HikariCP conveniences `withDedicatedPool(jdbcUrl, username, password,
  maxPoolSize[, MetricsTrackerFactory])` build one named `streamrune-advisory-lock`; the five-argument
  form makes it report to the HikariCP metrics tracker factory handed in (`new
  MicrometerMetricsTrackerFactory(registry)` gives `hikaricp.connections.*` tagged with the pool
  name); the four-argument form builds it without one, and its saturation then shows only as failed
  lock acquisitions (a `LockException` after the pool's 10-second connection timeout). The dedicated
  pool is fixed-size: it keeps `maxPoolSize` connections open, idle or not, because a HikariCP pool
  that grows on demand can open fewer connections than a burst of commands waits for.
- Typed identifiers: `StreamId`, `AggregateType`, `AggregateId`, `Version`, `GlobalOffset`,
  `EventId`, `CommandId`, `CorrelationId`, `CausationId`, `TraceId`, `SpanId`, `UserId`,
  `SubjectId`, `IdempotencyKey`, `ProjectionName`, `SubscriptionName`, `SagaId`, `SagaType`,
  `EventType`; every one but `StreamId` is a single `value()` that serializes as a plain JSON value
  (`EventType.value()` included). The leadership, lease, health, subscription and
  projection-registration surfaces take the typed names: `SubscriptionLeadership.tryAcquire` /
  `current` / `resign`, `SubscriptionHealth.name()`, `SubscriptionHealthContributor`,
  `SubscriptionLease.of`, the subscription builders' `subscriptionName(...)`, the projection
  registrations of `MultiProjectionRunner`, `ScheduledProjectionRunner`,
  `InlineProjectionInterceptor` and `StreamRune.Builder`, and the runners' `status()` maps, keyed by
  `ProjectionName`. Ingress factories (`AggregateId.of`, `AggregateType.of`,
  `IdempotencyKey.of`/`scopedTo`, `RequestContext.fromRequest`) refuse malformed values before any
  interceptor runs — `IdempotencyKey.of` and `scopedTo` also refuse the prefixes of the keys the
  framework derives (`IdempotencyKey.RESERVED_PREFIXES`: `saga:`, `dlq-replay:`); the canonical
  constructors are the decode path for values read back from
  storage. Exception messages quote ids, names and configuration text sanitized.

## SQLite backend — one file, one instance

- `streamrune-sqlite` implements every store `streamrune-postgres` does on one SQLite file, for a
  small service that runs as one instance: the event store and snapshots, offsets, sagas and saga
  dead letters, outbox, command inbox, the command and projection dead-letter stores, audit stores
  and queries, and `SqliteReadModelStore` (default store `sqlite`). Each store passes the contract
  suite the PostgreSQL store passes. `streamrune-sqlite-crypto` adds a key-store engine in the same
  file, the SQLite forgotten-subject store and an in-process forget signal.
- `SqliteBackend` is selected by `streamrune.backend=sqlite` in the three integrations, or opened
  directly in plain Java (`new SqliteBackend().open(context)`). Every store is built on one
  `SqliteDatabase` handle, which verifies the connection settings at startup (`journal_mode=WAL`,
  `synchronous=FULL`, `foreign_keys`, a `busy_timeout`, `transaction_mode=IMMEDIATE`,
  `secure_delete=ON`, autocommit
  connections, a UTF-8 file, SQLite 3.45 or newer) and refuses in-memory databases and attached
  ones.
- An instance guard, an operating-system lock on `<database-file>.lock` held from opening the
  stores until they are closed, makes a second process on the file fail its start; a crashed process releases it.
- Global offsets are gap-free and appear in commit order. Writes serialize on SQLite's one write
  lock per file, which is also the saga forward fence; read-model queries return PostgreSQL's rows
  in PostgreSQL's order. There is no leadership, no statement timeout and no push subscription.
- Native image: the backend classes, the schema scripts and the guard's foreign downcalls are
  registered, and on Quarkus the driver's constructor. A native image of a whole Quarkus
  application on SQLite was built with GraalVM CE 25.0.1 and run; Spring Boot and Micronaut native
  images on SQLite have not been built. See [SQLite backend](../guide/sqlite.md).

## Snapshots, schema evolution and upcasting

- `SnapshotPolicy.never()` or `SnapshotPolicy.everyNEvents(n, snapshotVersion)` (`everyNEvents(n)` is
  schema version 1). `never()` is the `VirtualThreadCommandBus` builder default; the three
  integrations default to `everyNEvents(streamrune.snapshot-every-n-events)` — `100` events at
  snapshot schema version 1 — unless an application `SnapshotPolicy` bean replaces the policy. A
  stored snapshot whose schema version differs from the expected one is migrated through the
  registered `SnapshotMigration` chain when a complete chain exists, otherwise discarded and the
  aggregate rebuilt from all events. A migration step that throws discards the snapshot (metrics
  reason `migration_failure`) unless the failure is crypto-related, which propagates. Snapshot
  version `0` is rejected.
- `SnapshotMigration` steps (`fromVersion`, `toVersion`, `migrate(AggregateState)`, optional
  `toType()` result check) are registered on the store (`PostgresEventStoreFactory.snapshotMigrations(...)`,
  `InMemoryEventStore.withMigrations(...)`) and applied on load against the old state class resolved
  by the `EventTypeRegistry`.
- `EventUpcaster`: one upcaster owns every version step of one event type; a stored `schema_version`
  below the upcaster chain's version is upcast one step at a time before the payload is bound to its
  class. The stored version records the writer's chain, not the payload shape, so upcaster steps
  keep values the payload already has (`putIfAbsent`). A store refuses to read an event stored at a
  schema version above what its chain reaches rather than mis-binding it, with
  `EventSchemaAheadException` (`eventType()`, `storedVersion()`, `readerVersion()`): an
  `EventStoreException`, not an `EventDeserializationException`, classified as retry-later. A
  command that fails with it is dead-lettered and does not count toward the circuit breaker
  (`CommandFailureClassification.isReaderBehindStoredSchema`), and `ReadPoisonClassifier` and
  `ProjectionErrorClassifier.DEFAULT` treat it as transient whatever frame wraps it, so a replica on
  the previous release stops at a newer event and retries it instead of quarantining it. A
  dead-letter replay that fails with it counts no attempt (`RetryOutcome.READER_BEHIND`, and the
  `streamrune.dlq.reader_behind` counter tagged by command type), so a rollout that keeps the retry
  runner's lease on a replica of the previous release neither exhausts the entry nor, under
  `discardAfterMaxRetries`, discards the command. The replay records its time (`updateAttempts` with
  the entry's own count): the entry moves behind the entries queued after it and is replayed again
  after its backoff, so a run of such entries longer than a page delays the entries after it by one
  poll per page. On the schedule it takes no slot of the poll's batch, so the entries behind it in
  the page the poll read are replayed in the same poll. One line per poll names each event type with
  its stored and read schema versions and the command types refused (five of each, then a count); it
  is logged at WARN when the poll reached the end of a full page with its batch not full while an
  entry is queued after the page — the poll reads one row beyond the page to know, and leaves that
  row to the next poll, which reads it in its own page — and at INFO otherwise. A saga's forward
  command that fails with it is retry-later: the saga is left as it is and the event delivered again
  until a replica that reads it completes the step, instead of compensating a flow in which nothing
  failed; `UnknownEventTypeException` quarantines the saga there. A compensation command that fails
  with it attempted nothing either: the episode stays `COMPENSATING`, the outcome is `RETRY_REFUSED`
  (as for a refused admission), and `SagaCompensationRetrySweeper` does not count the re-drive
  toward its give-up horizon, so a rollout longer than `compensation-retry-give-up-after` faults no
  saga; the key-age bound still applies.
- Event payloads bind strictly: a stored property the event class does not declare fails the read
  with `EventDeserializationException`. Every change to an event payload's shape, an added field
  included, therefore bumps the type's schema version through its upcaster (a step that returns the
  payload unchanged suffices for an added, nullable field), so a replica on the previous release
  pauses with `EventSchemaAheadException` instead of misreading. The production guide describes the
  rollout of each kind of change — a payload change, a new event type (readers first, since
  `UnknownEventTypeException` stays read poison), a state-class change (bump `snapshotVersion`), a
  saga state class change (stop and switch: a `saga_state` row carries no schema version, binds
  strictly, and a replica that cannot bind it quarantines the saga, so such a release is not rolled
  back while rows of the new shape exist) — and what the replicas still on the previous release do
  meanwhile, a saga's forward command included. `EventPayloadAssertions` in
  `streamrune-test` (`assertRoundTrips`, `assertUpcastBinds`) catches, at test time, an event class
  that does not read what it writes and an upcaster step that writes a key the event class does not
  declare.
- Command names: the command bus names every command it stores — in the command inbox, the
  dead-letter queue, the audit log, the metric tag `command.type` and the span `command/<name>` —
  through a `CommandTypeRegistry`. By default (`CommandNames`) a command's name is its simple class
  name, derived from the deciders' sealed command roots; `CommandNames.Builder#name` pins a name and
  `#alias` adds a read-only former one; `SimpleCommandTypeRegistry` is the explicit registry. The bus
  build refuses two classes with one name, a name outside the identifier rules and the reserved
  prefix `GDPR_`; the integrations refuse two `CommandNames` or `CommandTypeRegistry` beans, a bean
  a bus was not built with, and two buses that name one class differently. The inbox binds a key to
  the name through `CommandTypeRegistry#answersTo`, and a conflict is stamped `KNOWN` or `UNKNOWN`
  (`IdempotencyKeyConflictException`). An event class without a name fails with
  `UnregisteredEventClassException`, a command class with `UnregisteredCommandClassException`.
  `StoredNamesAssertion` in `streamrune-test` compares the names an application stores with a names
  file it commits. A class renamed in a release pins its stored name; once a release has stored the
  new name, the stored one becomes an alias. See [Event, command and saga
  names](../guide/advanced/type-names.md).
- Saga names: a saga declares its name in `sagaType()`; the name, not a class, is in its rows, its
  dead-letter entries, its idempotency keys, its reserved correlation id and its lease, and changes
  only by a drain-and-switch that renames the saga's subscription with it. The integrations refuse a
  start while sagas that are not over, or saga dead letters, wait under a saga type no runner of the
  application drives.
- `EventTypeRegistry` decides the stored name of every event and snapshot state, on write as on
  read: `eventTypeOf` / `stateTypeOf` name a class, `resolveEventType` / `resolveStateType` resolve
  a stored name. `SimpleEventTypeRegistry` keeps one canonical name per class, read-only aliases for
  former names (`registerEventAlias`), and registers a sealed hierarchy's leaves at once
  (`registerSealed`); the `StreamRune` builder's `registerEventType` / `registerStateType`
  maintain one for you. A rename ships in two releases: the new name as an alias first, then
  swapped with the canonical one.
- `PostgresSnapshotStorePurger` — the `SnapshotPurger` for `snapshot_store`: purges the snapshots
  of the streams an application-supplied `subjectId -> streams` mapping names. Each stream's row
  keeps no state (`state_type` and `state_payload` `NULL`) and its `purge_generation` goes up by one.
  A load returns the generation (`AggregateHistory.snapshotPurgeGeneration()`), the command bus saves
  with it (`EventStore.saveSnapshot(streamId, version, state, snapshotVersion,
  snapshotPurgeGeneration)`, which returns whether the snapshot was stored), and `PostgresEventStore`
  writes only while the row still has that generation, in one conditional upsert. A command in
  flight across a forget therefore never stores the state it loaded before the forget, on any
  replica and with any `AggregateLocker`; the next command snapshots again, from events whose
  `@Encrypted` fields read `[REDACTED]` on a replica whose decrypt cache does not hold the
  subject's plaintext. A refused save is logged at INFO, counted in `streamrune.snapshots.refused`
  and not in `streamrune.snapshots.created`. The purge-aware `saveSnapshot` is the one save every
  `EventStore` implements; the three- and four-argument overloads save at generation `0` and throw
  `IllegalStateException` on a stream whose snapshot was purged. A purged stream keeps a row with
  `version` `0` and no state; deleting such rows by hand while commands are in flight lets a stale
  snapshot back in.

## Command bus, idempotency and the command inbox

- `VirtualThreadCommandBus` (implements `CommandBus` and `AsyncCommandBus`): load → `Decider.guard`
  → `Decider.decide` → append, under a per-stream lock (`LocalStripedLocker`, 1024 stripes by
  default, or `PgAdvisoryLocker`), with `RetryPolicy` retries for `OptimisticLockException` and
  `LockException` only (default 3 attempts, 50 ms, ×2, jitter). `lockTimeout` defaults to 5 s; zero
  means a single non-blocking attempt; the builder refuses `null`, the lockers reject a negative value,
  and the integrations reject a negative `streamrune.lock-timeout` at startup.
- The bus names every event through its `EventTypeRegistry` (`eventTypeRegistry(...)` on
  `VirtualThreadCommandBus.Builder` and `StreamRune.Builder`); an event class the registry has no
  name for fails the command with `UnregisteredEventClassException` before the append, so nothing
  is written, and the event stores refuse an envelope whose name their registry would not read back
  as its class. Built with a decider, the bus refuses a registry that only resolves names (its
  `eventTypeOf` throws `UnsupportedOperationException`). An application with deciders on Spring
  Boot, Quarkus or Micronaut declares an `EventTypeRegistry` bean, which the store and the bus
  share; without one, or with one that only resolves names, it does not start.
- `CommandResult` carries the events, `streamId`, `finalVersion`, `globalOffsets`, the envelopes and
  a never-null `ShortCircuitReason` (`NONE`, `VETOED`, `IDEMPOTENT_REPLAY`) with the predicates
  `shortCircuited()`, `vetoed()`, `idempotentReplay()`.
- `CommandExecutionException` (the failure the bus throws for a non-runtime or interrupted
  execution, and the supertype of `CommandDeadLetteredException`) carries `command()`,
  `commandId()` and `streamId()`. Its `toString()`, the first line of a logged stack trace, names
  the command's type, both ids (log-sanitized) and the cause's type, and never renders the command:
  a command's own `toString` writes every component, `@Encrypted` ones included, in the clear.
- `executeAsync` returns a `CompletableFuture<CommandResult>` on a fresh virtual thread and is bounded
  by an in-flight admission budget (`maxInFlightAsyncCommands`, default 10,000;
  `streamrune.max-in-flight-async-commands` on all three integrations): past it the call returns an
  already-failed future carrying `CommandBusOverloadedException`. A command frees its admission slot
  before its future completes, so a caller that resubmits on completion is never refused by its own
  finished command. The synchronous `execute` is not gated. `close()` drains in-flight commands.
- Idempotent (effectively-once) execution: `execute(command, IdempotencyKey)` records the key inside
  the append transaction (`EventStore.appendWithKey`); a replay reconstructs the original result
  from the `command_inbox` row (on PostgreSQL with the offsets of the events the row names) without
  running the handler and reports `idempotentReplay() == true`. The bus re-checks the key under the
  aggregate lock on every attempt and once more when a keyed decider rejects, so a duplicate that
  overlaps the original execution is answered from the inbox, never turned into a business
  rejection. A key is bound to its command type and its stream — reuse with another command or
  stream throws `IllegalArgumentException`. `IdempotencyKey.scopedTo(scope, key)` builds
  caller-scoped keys. `supportsIdempotentExecution()` reports whether a `CommandInbox` is wired;
  without one the keyed overload throws `IllegalStateException`.
- `CommandInbox` SPI (`find`, `deleteProcessedBefore`) with `PostgresCommandInbox`; the write side
  lives only inside `appendWithKey`. `InboxRetentionSweeper` prunes processed keys after
  `streamrune.inbox.retention-max-age` (default 7 days; zero or negative disables pruning). The window
  is a correctness setting: it must outlast the longest redelivery horizon.
- `CommandInterceptor` (`before` / `after` / `onError`, `compose`, `noop`), executed in registration
  order for `before` and reverse order for `after`/`onError`; when an interceptor vetoes a command,
  `after()` runs with a `VETOED` result on every interceptor ahead of it. Shipped interceptors:
  `AuditCommandInterceptor`, `AuthorizationCommandInterceptor`, `AnnotationAuthorizationInterceptor`,
  `CircuitBreakerCommandInterceptor`, `BeanValidationInterceptor` (Jakarta Validation →
  `ValidationException`), `TracingCommandInterceptor`, `InlineProjectionInterceptor`.
- A bus decorator forwards every `CommandBus` method to the bus it wraps, the `default` ones
  included: both `execute` methods with the command instance and the idempotency key it received,
  on the calling thread, and the wiring probes `supportsIdempotentExecution()` and
  `sagaFenceStorageIdentity()`. A decorator that leaves the probes to their defaults reports a bus
  without a command inbox and without a saga fence: `SagaRunner` and `SagaTimeoutRunner` refuse it at
  `build()` with a message that names the bus class and the decorator case. `ForwardingCommandBus`
  (`streamrune-core`) forwards them all, and a method added in a later release as well: it is the
  base class of a bus decorator, and `FaultInjectingCommandBus` (`streamrune-test`) extends it with
  a `FaultSchedule`. An `EventStore` decorator likewise forwards every method,
  `sagaFenceStorageIdentity()` included (`FaultInjectingEventStore`).
- Circuit breaker: `CLOSED → OPEN` after `failureThreshold` consecutive infrastructure failures,
  `HALF_OPEN` after `cooldown` with exactly one probe (30 s probe timeout). Business rejections
  (`DomainException`, `IllegalArgumentException`, a `SubjectForgottenException` in the cause chain)
  and deterministic per-aggregate stored-data failures never count.
- Command dead-letter queue: after retries are exhausted, infrastructure failures (never business
  rejections) are published to the `DeadLetterQueue` (`PostgresDeadLetterQueue`; the command is
  stored as JSON through `DeadLetterRetryRunner.createObjectMapper(cryptoEngine)`, so its own
  `@Encrypted` components are ciphertext; a payload that cannot be serialized is stored as a
  metadata-only entry, which is never dispatched). A command that can be dead-lettered must
  round-trip through Jackson, because the retry runner rebuilds it from the stored JSON. Once the
  entry is stored, `execute` throws `CommandDeadLetteredException` (a `CommandExecutionException`
  carrying `commandId()`, the entry's id, `streamId()` and the nullable `idempotencyKey()`, with the
  failure as its cause) instead of the failure: the command's outcome is pending, because a replay
  of the entry can still apply it, so a caller of a keyed command re-sends only under the same key
  or waits, and a new key is a second operation. Its message and `toString()` carry neither the
  payload nor the key. The failure itself propagates when no entry is stored (a failed publish, an
  ineligible failure, a replay, a command a saga or a `continuing` listener dispatches), and it is
  what the interceptors' `onError` and an `executeAsync` future receive.
  `CommandDeadLetteredException.pendingOutcome()` says what happens to the entry:
  `QUEUED_FOR_REPLAY` while the retry schedule replays it, `AWAITING_OPERATOR` for an unkeyed
  command and for a keyed entry that exhausted its replays or whose command was first received
  longer ago than the command-inbox window; a constructor takes it. The retry guide and the
  idempotency guide map the HTTP answer by it: `QUEUED_FOR_REPLAY` is `503` with a `Retry-After` of
  at least the retry runner's interval (`streamrune.dead-letter.retry-interval`, `1m` on the
  integrations) and the reason "queued for replay", and the guides prefer waiting over re-sending;
  `AWAITING_OPERATOR` is `500` with no `Retry-After` and the reason "awaiting an operator", since a
  re-send of an unkeyed command would be a second operation beside an operator's replay; never
  `202`. Under `DeadLetterRetryPolicy.discardAfterMaxRetries` a client that waits is not told when
  its command is dropped.
  `DeadLetterRetryRunner` re-dispatches entries under the command's original idempotency key (or a
  deterministic `dlq-replay:<commandId>` key), resolves an entry's stored command name with the
  registry of the bus it replays on (`DeadLetterRetryRunner.commandTypes()`; over a decorator bus,
  the registry given to `commandTypeRegistry(...)`), refuses to replay an entry whose `@Encrypted`
  fields read `[REDACTED]`, is leadership-gated, and offers an on-demand `retry(CommandId)` that runs
  on its own virtual thread with the context recorded on the entry, never the operator's identity,
  correlation, baggage, saga marker or dispatch cause, and returns a `RetryOutcome` (`REPLAYED`,
  `FAILED`, `ADMISSION_REFUSED`, `READER_BEHIND`, `UNKNOWN_COMMAND_TYPE`, `NOT_ROUTED`,
  `STALE_REPLAY_BLOCKED`, `NOT_DEDUPLICATED`, `NOT_FOUND`). An entry whose stored name no command
  class of the release answers to (`UNKNOWN_COMMAND_TYPE`, counted in
  `streamrune.dlq.unknown_command_type`), and one whose command the runner's bus names and does not
  route, an entry of another bus of the application (`NOT_ROUTED`), execute nothing and count no
  attempt, on the schedule and on demand. A replay restores user,
  correlation id and trace id and never a saga origin or a causation id; a command dispatched with a
  dispatch cause bound (a saga's own dispatch, or a `StreamRuneContext.continuing` reaction to a
  stored event) is not dead-lettered, its caller retries it. `DeadLetterRetentionSweeper` prunes
  after `streamrune.dead-letter.retention-max-age` (default 7 days; zero or negative disables
  pruning) and is registered for any `DeadLetterQueue` bean; `streamrune.dead-letter.enabled=false`
  switches off only the automatic retry runner.
- One entry per keyed command. The queue keeps one entry per command — its type and its stream —
  under a key: a keyed command that fails while an entry of the same command is stored under its
  key stores no second entry, also when two replicas dead-letter it at the same moment, and
  `CommandDeadLetteredException` names the stored entry (`commandId()` is then that entry's id,
  which another send stored); a different command under the key and an unkeyed command store an
  entry of their own. `PostgresDeadLetterQueue` decides it atomically, through the unique partial
  index `idx_dlq_idempotency_key` of the baseline migration over the key, the command type and the
  stream (`NULLS NOT DISTINCT`) and an insert `ON CONFLICT DO NOTHING`; a duplicate command id is
  still refused by the primary key. `InMemoryDeadLetterQueue` applies the same rule under a lock.
  The bus looks the key up before it publishes and reads the key's entries back after a keyed
  publish, so the send whose publish stored nothing is answered with the entry that holds the
  command. The lookup is `DeadLetterQueue.findByIdempotencyKey(IdempotencyKey)`, an optional
  capability (the default throws `UnsupportedOperationException`, and the bus then stores an entry
  for every failed send, as for an unkeyed command); `FaultInjectingDeadLetterQueue` forwards it. The
  bus answers such a re-send by the
  rules of `VirtualThreadCommandBus.Builder.deadLetterRetryPolicy(…)` and `inboxRetentionMaxAge(…)`;
  the Spring, Quarkus and Micronaut integrations hand the bus the retry runner's policy and window
  from the same keys. A `DeadLetterRetryRunner` built over a `VirtualThreadCommandBus` with a
  command inbox logs one WARN when its `maxRetries` or inbox window differs from the bus's, naming
  both values and the two builder methods.
- Only replays that the command inbox can deduplicate against the caller's own retry run
  automatically. An unkeyed command's caller may already have retried it successfully, and a replay
  would then apply it a second time (a relative "adjust stock by +50" twice), so under
  `DeadLetterRetryPolicy.DEFAULT` the scheduled retry replays keyed entries only and leaves the rest
  to an operator; `DeadLetterRetryPolicy.unkeyedReplay()` (`OPERATOR_ONLY` / `AUTOMATIC`) and
  `streamrune.dead-letter.unkeyed-replay` (`operator-only` / `automatic`) choose. The store filters
  the scheduled read (`DeadLetterQueue.readRetryable(maxRetries, limit, includeUnkeyed,
  keyedFirstAttemptAtOrAfter)`), so a
  backlog of unkeyed entries never starves the keyed ones. A keyed entry first received longer ago
  than the inbox retention window (`Builder.inboxRetentionMaxAge`, which the integrations set from
  `streamrune.inbox.retention-max-age`) is left out of the scheduled read, and an operator's
  `retry(commandId)` refuses it (`STALE_REPLAY_BLOCKED`, a WARN, `streamrune.dlq.stale_replay_blocked`),
  until an operator either discards it or forces it with `retry(commandId, true)`. Under
  `OPERATOR_ONLY`, an operator's `retry(commandId)` of an entry the inbox cannot deduplicate at all
  — unkeyed, or on a bus without an inbox — is refused the same way (`NOT_DEDUPLICATED`) unless
  forced; under `AUTOMATIC` it is replayed, as on the schedule. A forced replay's WARN names the
  user bound to the calling thread. The gauge `streamrune.dlq.awaiting_operator`
  (`DeadLetterQueue.countAwaitingOperator`) counts the entries the schedule will never replay; and
  the integrations refuse to start when
  `streamrune.dead-letter.retention-max-age` exceeds `streamrune.inbox.retention-max-age` with a
  `CommandInbox` and a `DeadLetterQueue` configured.

## Aggregates and deciders

- `Decider<C extends Command, S extends AggregateState, E extends DomainEvent>` — a pure function in
  three methods (`initialState`, `decide`, `evolve`) plus the optional `guard(command, state)`
  authorization hook, run on the loaded state before `decide` (also for the creating command, where
  `state` is `initialState()`). Commands implement the `Command` marker; sealed interfaces with one
  record per variant are the idiomatic shape, and one registration covers a whole sealed hierarchy.
- Business rules are rejected with `DomainException` (and its `ValidationException` /
  `AuthorizationException` subtypes); these propagate immediately, are never retried, never
  dead-lettered and never open the circuit breaker.
- `Authorization.requireOwner(ownerId)`, `Authorization.requireOwnerOrSaga(ownerId)` (admits a
  saga-dispatched command, which carries no end user), `@RequireRole`, `@RequirePermission` and
  `CommandAuthorizationPolicy` for ownership and role checks (see Security).
- `StreamRune` facade (`streamrune-runtime`): a bootstrap convenience, a fluent builder wiring the
  event store (`eventStore`, `eventStoreFactory`, or `eventStoreFactoryProvider`, which threads the
  crypto engine, upcasters and type registry into the store it constructs), deciders (`register`),
  the command inbox (`commandInbox`, which keyed execution, saga runners and keyed dead-letter
  replays need), locker, retry and snapshot policies, interceptors, metrics, dead-letter queue,
  projections and subscription config. It implements `CommandBus` and `AutoCloseable`. The complete
  option set is `VirtualThreadCommandBus.Builder`, which the integrations use.

## Projections and read models

- **Every projection registration declares a `ProjectionDeliveryMode`; there is no default.**
  - `TRANSACTIONAL_LOCAL` — the read-model write and the checkpoint commit in one transaction. Needs
    a processor with `transactional()` and `fencesCheckpoint()` and a projection that writes through
    the repository handed to `process(batch, repository)`.
  - `AT_LEAST_ONCE_IDEMPOTENT` — the write and the checkpoint commit separately; the projection is
    handed `null` as its repository under every processor and must dedup, version-guard or upsert.
    Declaring this mode is the only acceptance of at-least-once delivery.
  - `EXTERNAL_EFFECT` — the projection's job is a side effect outside the database: it writes an
    outbox row through the handed repository in the checkpoint's transaction, and a relay delivers it
    at-least-once. Mechanically identical to `TRANSACTIONAL_LOCAL`.
- The mode is required on `MultiProjectionRunner.Builder.register(name, projection[, strategy], mode)`,
  `ScheduledProjectionRunner.Builder.register(name, projection, cron[, strategy], mode)`,
  `StreamRune.Builder.registerProjection(name, projection, mode)`,
  `ProjectionRunner.run(name, projection, mode)` and `@ProjectionConfig(deliveryMode = …)`.
- Every runner requires an explicit `AtomicBatchProcessor` (the `PollingProjectionRunner`
  constructors take it as their fifth argument). `JdbcProjectionRepository` is the transactional,
  fencing processor; the non-transactional two-commit processor is reachable only as
  `AtomicBatchProcessor.nonAtomicAtLeastOnce()`, which refuses a non-zero leadership epoch.
- `ProjectionDeliveryPolicy` checks each registration at `build()`/`run()`, before any event is read:
  `TRANSACTIONAL_LOCAL`/`EXTERNAL_EFFECT` need a fencing processor, a projection that declares it
  writes through the handed repository (`writesThroughRepository()`) and — when the projection exposes
  `Projection.writeTarget()` (`BaseProjection` returns its repository, the decorators forward it) — a
  processor whose `writesTo(target)` is true, compared by `ProjectionRepository.writeTargetIdentity()`
  (a `JdbcProjectionRepository`'s identity is its `(DataSource, ObjectMapper)` pair, so a bean proxy
  on either side verifies). Each executing runner logs one INFO line per registration and records the
  gauge `streamrune.projections.delivery_mode{projection.name, delivery.mode}`.
- Under `nonAtomicAtLeastOnce()` a failed checkpoint save after a successful `process` is a
  `ProjectionCheckpointSaveException`, retried from the unchanged checkpoint under every error
  strategy (on the next tick for `ScheduledProjectionRunner`); the range is never skipped and never
  dead-lettered.
- `BaseProjection` provides `save()`, `findById()` and `delete()` helpers that use the batch's handed
  repository and the captured one otherwise; inside `process` a projection writes only through them.
- `ProjectionFencingPolicy`: a leadership-aware runner refuses to build real (multi-replica)
  `SubscriptionLeadership` over a processor whose `fencesCheckpoint()` is `false`.
- Runners: `ContinuousProjectionRunner` / `MultiProjectionRunner` (polling the global stream, one
  virtual thread per registration), `ScheduledProjectionRunner` (cron-triggered drain,
  `CronExpression`), `PollingProjectionRunner`; `ProjectionRunner.reset(name)` rewinds the offset
  only — read models and dead-letter entries are left in place; a clean rebuild deletes them first.
  Stopping a runner or a polling subscription never interrupts a store write in progress.
- `@ProjectionConfig(name, mode, cron, errorStrategy, batchSize, fetchSize, deliveryMode)` for the
  three integrations; per-projection properties `streamrune.projections.<name>.*` override the
  annotation. `Mode.CONTINUOUS` and `Mode.SCHEDULED` are durable, checkpointed and recover by offset
  replay; `Mode.INLINE` runs on the command thread after the command's events commit, ordered per
  aggregate within one JVM, with no checkpoint and no recovery, and must declare
  `AT_LEAST_ONCE_IDEMPOTENT`.
- Error strategies (`ProjectionErrorStrategy`): `HALT` (retry from the checkpoint, stop the runner
  after a bounded number of consecutive failures of one batch), `SKIP`, `DLQ`. A skipped batch is
  recorded nowhere; under `AT_LEAST_ONCE_IDEMPOTENT` the writes made before the failure stand, so it
  may be partially applied. Under `DLQ`,
  `ProjectionErrorClassifier` separates `TRANSIENT` (`SQLException`, bare `CryptoOperationException`,
  `EventStoreException`, I/O — retried with capped backoff) from `POISON` (deserialization, unknown
  event type, `CryptoMappingException`, `SubjectForgottenException`, everything else —
  dead-lettered); the failed `[fromOffset, toOffset]` range lands in `projection_dead_letters` as
  metadata only (never the payload) and the runner continues past it.
- `ProjectionDeadLetterReplayer(eventStore, deadLetterStore, targets)` takes each projection's
  `CheckpointTarget` — the pair its runner registration reads and commits through — and replays
  each projection on its own target's processor (`ProjectionDeadLetterReplayer(eventStore,
  deadLetterStore, processor)` for a runner whose projections share one processor).
  `replay(name, projection, deliveryMode, max)` re-reads each range from the event store
  oldest-first and applies it through `AtomicBatchProcessor.executeReplay`, under the lock a live
  batch of that projection takes (on `JdbcProjectionRepository`, the `readmodel_checkpoint` row
  `FOR UPDATE`): a replay and a live batch never interleave, so a read-modify-write projection keeps
  both writes, and a replay is safe while the runner is live. A `TRANSACTIONAL_LOCAL` /
  `EXTERNAL_EFFECT` projection is handed the replay transaction's repository and its range is
  applied all-or-nothing; an `AT_LEAST_ONCE_IDEMPOTENT` one is handed `null`. Replay reports
  `replayed` / `failed` / `fenced`, never moves the checkpoint's offset or epoch, and is
  at-least-once: it commits the range and then discards the entry, so a crash between the two
  applies the range again on the next replay.
- `AtomicBatchProcessor.serializesReplay()` says whether a processor has that lock.
  `nonAtomicAtLeastOnce()` does not, and `replay` refuses it with an `IllegalStateException` before
  reading an entry; `replayWithRunnerStopped(name, projection, max)` replays such a registration
  with no lock, on the caller's guarantee that no runner is processing the projection.
- `Projection.processDeadLetterReplay(List, ProjectionRepository)` is the replay hook; it receives
  the repository a live batch of the registration would receive.
- `JdbcProjectionRepository`: one table per projection name (`<name>_view`, names matching
  `[a-z_][a-z0-9_]{0,57}`, checked at startup, never rewritten); `executeAtomically` locks the
  checkpoint row `FOR UPDATE`, applies the epoch fence, the overlap guard (a batch starting at or
  before the committed checkpoint is rejected) and the monotonic guard, and commits read-model writes
  and the offset together. `afterCommit(...)` hooks run once the transaction committed and are dropped
  on rollback. A `<name>_view` table is created by the first read or write of that name, or by
  `AtomicBatchProcessor.prepareReadModel(name)`, which the runners call before each batch of a
  `TRANSACTIONAL_LOCAL` / `EXTERNAL_EFFECT` registration; a checkpoint commit creates none, so an
  at-least-once projection that keeps its read models elsewhere leaves no empty table. Replicas that
  create one table at once all succeed: a session that loses the creation race takes the failure as
  the table the other session created and runs the statement again, up to three attempts, under a
  savepoint inside a batch transaction.
- `JdbcProjectionRepository` calls the crypto engine outside its connection: its saves, finds and
  queries outside a batch serialise a read model before they borrow a connection and deserialise it
  after they returned it, so they never hold two connections when an engine on the same pool
  (`PostgresCryptoEngine`) borrows one. A `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` batch cannot
  release its transaction's connection: over `@Encrypted` read models with `PostgresCryptoEngine` it
  holds two while the engine runs, so P such projections catching up at once need at least P+1
  connections, and 2P keeps their encrypts from queuing behind one spare (the production guide's
  pool section).
- `ProjectionCommitFencedException.guard()` names the guard that rejected a commit (`EPOCH_FENCE`,
  `OVERLAP`, `MONOTONIC`). A runner stands by on `EPOCH_FENCE`. It tolerates one `OVERLAP` or
  `MONOTONIC` rejection and re-reads; a second consecutive one while the checkpoint its
  `OffsetStore` returns has not moved halts the projection with a
  `ProjectionCheckpointDivergedException` (`ProjectionState.ERROR` /
  `ScheduledProjectionState.ERROR`, health `DOWN`), whose message names the likely causes: the
  processor and the offset store are not over the same `DataSource`, or two runners share the
  projection name.
- `PostgresOffsetStore` and `PostgresReadModelCheckpoints` ignore a backward or sideways
  `saveOffset` (a monotonic no-op); `OffsetStore.reset(name)` is the deliberate rewind for a
  rebuild, called on the offset store the projection reads — its checkpoint target's checkpoints
  (a read-model store's `readmodel_checkpoint`, or the event store's `subscription_checkpoint`), or
  through the runner that holds the registration.
- `WindowedProjection` — time-windowed aggregation over `Window(start, end)`, `WindowSink`,
  `LateDataPolicy` (`DROP`, `REOPEN`), self-fencing on the highest offset it has accumulated.
- `Projection.writesThroughRepository()` is a declaration, `false` by default and `true` in
  `BaseProjection`; it is never inferred from the concrete class, because the class a container hands
  the runner can be a generated interceptor subclass (Quarkus, Micronaut) that declares every
  method of the bean. A custom projection that overrides `process(List, ProjectionRepository)`
  without extending `BaseProjection` must also override `writesThroughRepository()` to return `true`
  (the delivery policy refuses a `TRANSACTIONAL_LOCAL`/`EXTERNAL_EFFECT` registration otherwise), and
  no projection class needs registering for native-image reflection on this account.
- Spring refuses at startup a `CONTINUOUS` or `SCHEDULED` projection bean that is a CGLIB proxy of
  a `BaseProjection` subclass (an aspect applies to the class): the final two-argument `process`
  cannot be forwarded and would run on the uninitialised proxy. The proxy is refused, not unwrapped,
  so no advice is silently dropped. On Quarkus such a proxied subclass needs
  `quarkus.arc.transform-unproxyable-classes=true`, the default.
- Decorators `TracingProjectionDecorator`, `ValidatingProjectionDecorator` and `CacheAwareProjection`
  forward `process(List, ProjectionRepository)`, `writesThroughRepository()`, `writeTarget()` and
  `processDeadLetterReplay(List, ProjectionRepository)` to their delegate.
- Projection names, subscription names and offsets share one `subscription_checkpoint` namespace; the modes
  use no extra table.
- Paged reads: `ProjectionRepository.findAll(name, type, pageRequest)` and `findAllBy(name, type,
  FieldEquals.of(field, value), pageRequest)` — equality on one top-level read-model field, compared
  as text (`data->>'field'`; a decimal as PostgreSQL prints `numeric`). Both order by the sort's
  fields as JSON text in code-point order (`COLLATE "C"`, whatever the database collation), a
  missing field last ascending, and break every tie by the id; unsorted reads order by id (the
  `<projection>_view.id` column is `COLLATE "C"`). The page and its total come from one statement,
  and a page beyond the last reads only the count. `id`, `version` and `updated_at` are reserved
  column names; a field outside `[A-Za-z0-9_]+`, a filter on a column and a filter or sort on an
  `@Encrypted` record component are refused. `InMemoryProjectionRepository` sorts and filters the
  same way; `ProjectionRepositoryQueryContract` runs against both.
- `ProjectionIndex.forFilter(name, field, sort)` / `forSort(name, sort)` declare the index a read
  needs through `ProjectionRepository.declareIndex(index)`. `JdbcProjectionRepository` creates it
  with the table (`CREATE INDEX IF NOT EXISTS`, not `CONCURRENTLY`, deterministic name within 63
  bytes, safe on concurrent replicas; an `INVALID` index of the name fails the declaration);
  `createIndexSql(index)` returns the statement for a manual `CONCURRENTLY` build on a large table.
  The Spring, Quarkus and Micronaut integrations declare every `ProjectionIndex` bean at startup on
  the application's `ProjectionRepository` bean, before the runners start.

## Queries and the query cache

- `QueryBus` (`dispatch(Query<R>)`, `register(Class<Q>, QueryHandler<Q, R>)`) with `SimpleQueryBus`,
  `AuditingQueryBus` (for `@Auditable` queries) and `CachingQueryBus`; `Page`, `PageRequest`, `Sort`
  for paginated read models (`PageRequest.offset()` is a `long`; `Page.hasNext()` does not overflow
  at the last page index).
- `@Cacheable(ttlSeconds, maxEntries, scope, invalidateOn)` on a query record opts it into a
  per-query-type Caffeine cache (defaults: 60 s, 1000 entries, `Scope.USER` — keyed by the calling
  `UserId`; anonymous callers bypass the cache; `Scope.GLOBAL` keys by the query alone). The
  javadoc of `CachingQueryBus`, on why a `USER`-scope query without a caller bypasses the cache, and
  of `UnboundRequestContextQueryBus` say where each integration binds the caller.
  `invalidateOn` evicts a query type's entries after the batch that processed a listed event type has
  committed (`CacheInvalidator`, wired through `CacheAwareProjection` or
  `ProjectionRepository.afterCommit`). `evict(Class)` and `evictAll()` for manual eviction.
- `QueryAuthorizer` (`authorize(UserId user, Query<?> query)`, the caller first, as in
  `CommandAuthorizationPolicy`) runs before the cache is touched on every dispatch of a `@Cacheable`
  query, hit or miss. Without one the cache has no authorization opinion — a cache hit skips the
  handler and whatever check it performs.
- `streamrune.query-cache.enabled=true` (default `false`) makes the integrations produce the
  `CachingQueryBus` as the primary `QueryBus` plus a `CacheInvalidator` bean; an application
  `QueryAuthorizer` bean is auto-detected.

## Subscriptions

- `EventSubscription` / `SubscriptionLifecycle` (`CREATED → RUNNING ⇄ PAUSED → STOPPED`;
  `close()` is terminal) with `PollingEventSubscription` (global stream), `StreamEventSubscription`
  (one stream) and `HybridEventSubscription` (PostgreSQL LISTEN/NOTIFY push plus polling fallback —
  the recommended production subscription). `PostgresNotificationSubscription` listens on any
  `DataSource` it is given; `PostgresNotificationSubscription.createListenDataSource(DataSource)`
  builds a one-connection `ListenDataSource` (`DataSource` and `AutoCloseable`, naming no pool
  library) for one listener, and the subscription or listener it is handed to closes it with
  itself. Closing a subscription never interrupts a delivery in progress.
- `AppendSignal` (`BackendStores.appendSignal()`): on SQLite each committed append wakes the polling
  subscriptions of the process that were built with it (`.appendSignal(signal)` on
  `PollingEventSubscription`, `ContinuousProjectionRunner` and `MultiProjectionRunner`, and the
  four-argument `SseEventFeed` constructor), and the outbox relay (`OutboxPoller.Builder.appendSignal`)
  after a cycle that delivered everything it claimed; `NOOP` on PostgreSQL. The integrations expose
  it as a bean and wire it.
- `SubscriptionConfig.DEFAULT` = LISTEN/NOTIFY on, 5 s polling interval, 1 s jitter;
  `SubscriptionConfig.pollingOnly(interval)` for transaction-pooling proxies.
- `ResilientPollLoop`: a transient `RuntimeException` in the poll loop is logged and retried with
  capped exponential backoff plus jitter. Nothing shortens the backoff: an append signal, and a
  LISTEN/NOTIFY notification of a `HybridEventSubscription`, end only the idle wait of the polling
  thread, which alone reads and delivers; `PostgresNotificationSubscription` waits out the same
  backoff after a failed poll, and a notification during the backoff is served by the retry. A read that the owner's own interrupt cut short on a stop
  or a pause — the thread is interrupted, or the failure's cause chain holds an interruption — ends
  the loop with one INFO line and no stack trace, not an ERROR. `PgNotificationListener` reconnects with capped backoff and
  detects a connection whose server vanished without closing it: after 10 s without a notification it
  runs `SELECT 1` with a 5 s timeout and reconnects on failure. `HybridEventSubscription.pushHealthy()`
  and `pushPathStatus()` report the push path, which reads dead after 30 s without a LISTEN
  connection. `NOTIFY` is sent after the append returned its connection, at most once every 20 ms
  per event store, and carries only the newest committed offset; events are always read from
  `event_stream`, so a lost notification costs latency, never delivery.
- `SubscriptionHealthContributor` + `HealthTrackingEventListener`: per-subscription status.
  `DOWN` only for a stopped or terminally halted subscription; `DEGRADED` for lag at or above
  `streamrune.subscription.health.lag-threshold` (default 1000 events), consecutive delivery errors
  or failed reads of the event stream (`ReadFailureAware`: `PollingEventSubscription`,
  `HybridEventSubscription`, a `ContinuousProjectionRunner` while it catches up and through a live
  subscription that counts them (the polling one it builds, a `HybridEventSubscription`, or a
  factory-built one that implements `ReadFailureAware`), and the drains of a
  `ScheduledProjectionRunner` count them in `errorCount`; a `PostgresNotificationSubscription`
  counts none), `PAUSED`, a dead push path, or a checkpoint ahead of the stream head (one WARN per
  episode); `UP` otherwise. Lag never turns the health check `DOWN`, so a catch-up or a rebuild
  keeps every replica ready; alert on the `streamrune.subscriptions.lag` gauge.
- Single-active-consumer leadership: `LeaseBasedLeadership` is a persisted, database-clocked lease in
  `subscription_leases` with a strictly increasing fencing `epoch` — acquire, renew (at `lease-ttl / 3`)
  and resign are each one statement on a borrowed connection, correct under any connection-pooling
  mode including PgBouncer transaction mode; a renew queued behind a resign cannot extend the resigned
  lease. Failover completes within `streamrune.subscription.single-active-consumer.lease-ttl` (default
  15 s) regardless of how the leader died. A leader whose renews cannot reach the database stops
  reporting the lease (`current()` empty) once one TTL has passed since its last successful renew,
  measured on the monotonic clock, so a step of the system clock neither delays that nor stands a
  healthy leader down. The leader stamps its epoch on the checkpoint row at
  takeover before reading anything (a failed stamp fails closed), and `JdbcProjectionRepository`
  rejects any checkpoint commit whose epoch is below the stamped one. `single-active-consumer.enabled=false`
  selects `SubscriptionLeadership.NOOP` (always leader, epoch 0, unfenced) for single-instance
  deployments. The same leadership gates `DeadLetterRetryRunner` and the saga sweepers.
- Leased event subscriptions: `PollingEventSubscription`, `HybridEventSubscription` and
  `PostgresNotificationSubscription` take `.lease(SubscriptionLease)`, `.leadership(SubscriptionLeadership)`
  (a lease named after the subscription) or `.sagaRunner(runner)` (the runner's listener and lease);
  `build()` refuses two of them that name one thing. A `SubscriptionLease` is a named lease over a
  `SubscriptionLeadership` with one anchor per process — the subscription, which alone acquires and
  resigns — and followers that act only while the anchor leads. A leased subscription asks for the
  lease before every checkpoint read, at most once per polling interval, and no notification wakes
  it; a standby reads and saves nothing. A lease lost during a drain ends it after the page in
  flight; pause, close and a terminal exit resign only after the poll thread left its page, and
  `resume()` waits for that page before it takes the lease again (a `resume()` from inside the
  listener cannot, and resigns before that page's checkpoint is saved). `LeaseRole` (`NOT_REPORTED`,
  `UNGATED`, `LEADING`, `STANDBY`) names the role a subscription plays under its lease.
- Subscription health reports the lease role: `SubscriptionHealth.role` is a `LeaseRole`, read from a
  registration that implements `LeaseRoleAware` (`PollingEventSubscription` and
  `HybridEventSubscription` do) and `NOT_REPORTED` for any other. The projection runners report the
  role they play under their own lease for their whole run (`STANDBY` until they take it, which a
  scheduled projection does at its first fire, then `LEADING`; `UNGATED` without one), the live
  subscription of a `ContinuousProjectionRunner` included, which holds no lease of its own; a
  runner's dead-lettered or skipped batches keep its entry `DEGRADED` while it stands by. A standby subscription is `RUNNING` with no delivery errors
  and shares the leader's lag: `UP` while a replica leads, `DEGRADED` on every replica once the
  shared lag crosses the threshold, never `DOWN`. `PollingEventSubscription.Builder.healthContributor(...)` and
  `HybridEventSubscription.Builder.healthContributor(...)` register an application-built
  subscription with the `SubscriptionHealthContributor` on `start()` and unregister it on `close()`;
  a hybrid subscription registers itself, so a dead LISTEN/NOTIFY push path still reads `DEGRADED`.
  A subscription built with `healthContributor(...)` also records each page whose listener throws
  as a delivery error and clears the errors when a page is delivered, like a
  `HealthTrackingEventListener` around its listener (it wraps the listener itself and does not count
  twice when the application wrapped it for the same contributor and name).
- A `SubscriptionLease` anchor logs one INFO line when this process takes the lease and one when a
  check finds it gone, naming the lease. A saga follower whose lease no subscription of its process
  anchored logs its INFO on its second unanchored poll instead of its first, so a subscription that
  starts just after the follower costs no line.

## Sagas

- `SagaOrchestrator<S extends SagaState>` (routing + logic) or `SagaDecider<S>` (logic only, routing
  configured on the builder with `startWhen`, `extractSagaId` and the optional
  `correlateByEventData`), driven by `SagaRunner` as an `EventListener` on any subscription.
  Each declares its name in `sagaType()` (`^[a-z][a-z0-9._-]{0,99}$`): its rows, its saga
  dead-letter entries, the origin and the correlation id of the events its commands produce, its
  idempotency keys and its lease carry it, and renaming its classes changes nothing stored. A
  changed name is a drain-and-switch; the integrations refuse a start while sagas that are not over,
  or saga dead letters, are stored under a type no `SagaRunner` drives, unless
  `streamrune.saga.other-service-types` lists it or another process holds its lease live
  (`SagaTypeOwnership.requireNoUnclaimedRows`). A type admitted on another process's live lease is
  watched by the health component `saga-types`, which reads `DEGRADED` once two reads in a row find
  it stranded. A start event over a row of another saga type is quarantined as a null-saga entry.
  `SagaCommand.of(command, aggregateId)` names each dispatch's target. Domain code recognises a saga
  dispatch through `StreamRuneContext.isSagaDispatch()` (`StreamRuneContext.SAGA_OWNED`).
- Saga routing: a start event names its saga through `extractSagaId`. The reply to a command a saga
  dispatched reaches that saga by the saga origin the command bus wrote into the event
  (`EventMetadata.sagaOrigin`), with no routing code in the application; the runner compares the
  origin's saga type with its own exactly. An event of any other cause — a user's own action, a
  webhook, a saga of another type — is routed by `correlateByEventData(streamId, event)`, which
  receives the stream id and the payload and none of the metadata; its default is "no saga of this
  type". When both could apply the origin decides, so the reply to a saga's command reaches the
  dispatching saga even where another saga of the same type watches that aggregate. A listener that
  reacts to a saga's event with a command of its own keeps the origin with
  `StreamRuneContext.continuing`. A correlation id is tracing data a client chooses with
  `X-Correlation-Id`; it routes nothing. Saga dispatch binds the reserved correlation id
  `streamrune:saga:<sagaType>:<sagaId>` around a saga's commands and a continuation of a saga-caused event
  keeps it, so an event a shipped command bus stores carries a correlation id with the
  `streamrune:` prefix if and only if it carries a saga origin: the request edge refuses the
  prefix from a client, and the command buses and the query buses (`VirtualThreadCommandBus`,
  `SimpleQueryBus`, `CachingQueryBus`, `AuditingQueryBus`, and the in-memory buses of
  `streamrune-test`) refuse a dispatch bound to a reserved correlation id that is not the bound
  saga origin's own, with `ReservedCorrelationIdException`
  (`StreamRuneContext.requireNoForeignReservedCorrelationId()`): before any interceptor, authorizer
  or audit store is reached, not retried, not dead-lettered, logged at `WARN`, and neither an
  `IllegalArgumentException` nor a `DomainException`. The command audit and the query audit record
  the correlation id the events of the dispatch carry, so an audit row has the reserved form only
  for a dispatch that ran with that saga's origin bound. A command dispatched with neither a
  request context nor a saga origin bound is audited under the id the command bus generates for
  its events, chosen before the interceptors run. A saga type belongs to one saga:
  the three integrations refuse, at startup, two `SagaRunner` beans that declare the same saga name
  over the same `SagaStore`, and two that declare one name over two state classes
  (`SagaTypeOwnership.requireOneRunnerPerSagaType`), in their default
  wiring and with a store of the application's own. One store is one instance, or two instances
  with equal `SagaStore.storageIdentity()` — the store itself by default, the `DataSource` for
  `PostgresSagaStore`; a custom store that shares rows between instances overrides it, and
  `SagaStoreContract` requires the answer to be stable and non-null. An orchestrator method that
  the interface does not declare is never called by the runner: mark the routing methods
  `@Override`.
- Saga origin: every event a saga-issued command produces carries `EventMetadata.sagaOrigin` — the
  saga's type and id at hop 0 — on the event path, the timeout runner, the compensation-retry sweeper
  and the dead-letter replayer alike; events of forward commands carry the triggering event's id as
  `causationId`, and events of compensation commands carry the id of the event that opened the
  compensation episode (none when a timeout or an operator opened it). Saga dispatch binds both as
  `StreamRuneContext.CAUSE` (read with `StreamRuneContext.cause()`), `executeAsync` and
  `StreamRuneContext.wrap` carry the binding across threads, and the origin a saga binds depends
  only on its type and id, so a rerun stores the same saga origin and causation id.
- Lifecycle: `STARTED`, `RUNNING`, `COMPLETED`, `COMPENSATING`, `COMPENSATED`, `FAILED`, `FAULTED`.
  The `saga_state` row's `status` is authoritative. Recovery facts live on the row and are written only
  by the code that establishes them: `genesis_applied`, `pre_fault_status`, `dead_letter_pending`,
  `last_applied_offset`, `last_replayed_offset`; the compensation episode is identified by
  `episode_version` and `episode_claimed_at`, stamped by the very write that lands a row at
  `COMPENSATING` and enforced by the `saga_state_episode_stamped` `CHECK` constraint. A row in a
  compensation episode without the stamp is refused with `SagaUnstampedCompensationEpisodeException`.
  The same write records `episode_cause_event_id` (`LoadedSaga.episodeCauseEventId()`), the id of the
  event that opened the episode: `SagaStore.claimCompensating` and `createGenesisPending` take it as
  `episodeCause`, `applyEvent` takes it from `AppliedEvent.withEventId`. Every resume path reads it
  from the row and dispatches the episode's compensation commands with it as their causation id.
- The episode stamp is read, never computed: `SagaStepExecutor` takes the episode version (the scope
  of the compensation keys), the claim instant (the anchor of the key-age guards) and the cause from
  the saga row on every dispatch — on a resume from the row its adapter loaded, on a call that opens
  an episode with a claim of its own (a delivery whose forward command is rejected, a timeout claim,
  `compensateFaulted`) from the row read back after the claim and before the first compensation
  command. The version a claim lands at is the optimistic-lock token of the terminal or fault write
  and the mark by which the read recognises the claimed row; it is never a stamp value. The call
  that opens an episode and every path that resumes it, one after another or concurrently, therefore
  present the same keys to the command inbox and each compensation command is stored once; this
  includes a saga whose own `evolve` yields `COMPENSATING` on its start event and whose forward
  command is then rejected. A `SagaStore` is read-your-writes for this: a `load` that follows a
  returned `claimCompensating` returns the claimed row.
- Genesis-pending insert: a start event's row is written before its first command is dispatched and
  committed (`genesis_applied = TRUE`) after the dispatch loop, so a saga never dispatches without a
  row and a crashed start is visible to the timeout runner. The row is never inserted as
  `COMPENSATING`: a start that evolves to `COMPENSATING` is inserted as `STARTED` with the evolved
  state and enters its compensation episode with the commit, stamped with the start event as cause
  — the order a correlated event's step has. Its forward commands are therefore dispatched, and
  dispatched again after a retry-later failure or a crash, before a second delivery, a correlated
  event or the compensation-retry sweeper can compensate: a second delivery re-drives the forward
  loop, a correlated event is held as genesis-pending, the sweeper does not see the row. The timeout
  runner claims a start at its deadline, as it claims any start whose dispatch has not completed:
  within one process after a delivery that is dispatching at that moment has written (the step
  lock, below); from another node underneath it, and the forward fence (below) refuses the
  delivery's next forward command.
- Step lock, within one process: `SagaRunner` holds an in-memory lock per saga (`SagaStepLock`,
  keyed by saga type and saga id) around every step — a live delivery and a replay feed, from before
  the read of the row to after the write — and a claim that has no event of its own takes it around
  its read and its claim: the timeout runner's claim and `SagaDeadLetterReplayer.compensateFaulted`.
  While a step is in flight on another thread the claim is not made and nothing is written, so that
  step's forward command is stored before its saga's compensation, and two deliveries of one saga
  on two threads run one after the other. The exception is a delivery nested on the thread of a
  step of the same saga, which runs as without the lock; no subscription of the framework delivers
  that way. The lock is released before any compensation command; a delivery waits for it for at
  most 30 s and then fails with `SagaStepLockException` and is redelivered. It writes nothing,
  needs no configuration and reaches no other process: a timeout runner or a delivery on another
  node claims underneath a step in flight, and the forward fence (below) refuses that step's next
  forward command.
- Forward fence, on any number of processes: `SagaRunner` dispatches each forward command with its
  saga named, and the event store refuses the command in the
  transaction that would store it once the saga row carries a compensation episode, is terminal or
  is gone — so no forward command of a saga is stored after its compensation opened, or after it
  ended, whatever runs the claim and however long the step takes. The refused step goes on from the
  row: it resumes the open episode under its stamp, stops at an ended saga (`SKIPPED_HALTED`; a
  live correlated event of a saga that faulted inside its episode is held), reports a stale view
  for a row that is gone, and quarantines the event when the row is in a forward status; it claims
  nothing of its own, is not retried and never runs its forward loop again.
  Each refusal logs one INFO line and counts one `saga.forward_commands_fenced` sample.
  Compensation commands are not fenced. On by default: `SagaRunner.Builder.forwardFence(false)`
  switches it off, and `build()` refuses a runner whose command bus cannot fence, or fences against
  other saga rows than its `SagaStore` keeps, naming that opt-out. The integrations apply their
  default (`streamrune.saga.forward-fence`) to runners that named none, and
  `SagaForwardFenceDefault.effectiveOf(runner)` reads the setting a runner ended up with. The
  in-memory stores fence when the `InMemorySagaStore` is wired into the `InMemoryEventStore` with
  `withSagaStore`.
- Saga-row write bound: every `UPDATE` and `DELETE` of `saga_state` by `PostgresSagaStore`, the
  exclusive fence-lock statement before a fence-changing one, and the `saga_state` statements of
  `PostgresSagaDeadLetterStore` (the shield writes and the row lock of the shield clear) carry a
  5-second JDBC query timeout (SQLState `57014` past it, an `EventStoreException` its caller
  retries). The transactions that hold a saga row across statements — a write that stamps, ends or
  deletes a saga, and the dead-letter store's two shield transactions — set `SET LOCAL
  idle_in_transaction_session_timeout` to the same 5 s, so a writer that goes silent before its
  commit releases the fence lock and the row within 5 s. On a pool that hands out `autoCommit=false`
  connections every single-statement saga write, inserts included, sets the same idle bound as its
  transaction's first statement. A claim behind a forward
  append that went silent waits at most 5 s and is made by a later poll once the append's
  transaction bound ended it, so a saga's deadline is late by at most one statement timeout, one
  second and one poll interval on any number of processes. Behind PgBouncer in transaction mode the
  cancel is forwarded to the linked server connection.
- `SagaTimeoutRunner` names its step lock: `Builder.sagaRunner(runner)` shares the runner's, and
  `build()` refuses a builder that names neither `sagaRunner(...)` nor `stepLock(...)`. A lock of
  its own, `stepLock(new SagaStepLock())`, is the explicit choice of a timeout runner that claims
  underneath a step in flight (no `SagaRunner` of the saga type in the process, or the deadline is
  to win). A bound runner makes a deferred claim on the first poll that finds the saga free, and
  waits for the step (5 s, in arrival order) once three polls in a row passed the saga over. When
  the wait passes with the step still in flight, a runner bound to a `SagaRunner` whose forward
  fence is on makes the claim underneath the step, at INFO: the step's later forward commands are
  refused at their commit and the step resumes the episode. With the fence off, or a lock wired
  with `stepLock(...)`, it never claims underneath a step that does not return: each such poll logs
  a WARN and counts `saga.timeout_claims_deferred`, and the `saga-timeout:<saga type>` health
  component reads `DEGRADED`. A deferred saga takes no slot of the batch — the poll reads two more ids for each one,
  up to three times `batchSize` — so other sagas past their deadline are claimed in the same poll.
- A compensation episode opened underneath a forward step that executed a command is reported. A
  step that executed at least one forward command that stored events in a call (a command the inbox
  answered is not counted), whose write after the forward loop or whose own claim is then refused,
  and whose row carries a compensation episode without recording the step's event as applied, logs
  one line — saga type, saga id, event offset, number of commands executed — and counts one
  `saga.compensation_under_forward_step` sample. This covers the claims the step lock does not hold
  back: a timeout runner on another node or one given a lock of its own, a delivery on another
  node, and a step nested on the thread of the step that loses. The report does not know the order
  in which the step's command and the compensation were stored — before it, which a cancel/void
  compensation covers, or after it, which nothing undoes — so each sample is a saga whose target
  aggregates are to be inspected. With the forward fence on, a command dispatched after the claim
  is refused, so a sample means commands stored before the episode opened, and the line is an INFO
  that says the compensation has to cover them; the WARN is kept for a runner with the fence off. A twin delivery that lost an ordinary race and a later event that
  opens no episode are not reported; neither is a step that never reaches a write after a late
  command, nor a step whose own claim loses to a twin of the same event whose rejection did not
  repeat. The report changes no outcome and reads the row once, on a path that has already lost
  its write.
- Effectively-once dispatch: every saga command goes through `CommandBus.execute(command, key)` —
  forward commands keyed `saga:<sagaType>:<sagaId>:<triggerOffset>:<index>`, every compensation
  command keyed `saga:<sagaType>:<sagaId>:episode:<episodeVersion>:comp:<index>` — so a redelivery, a crash-resume
  or a concurrent re-driver dedups in the command inbox instead of re-executing a refund.
- Forward-command failure classification: a proven retry-later failure (`CircuitBreakerOpenException`,
  an interceptor veto, `CommandBusClosedException`, `CommandBusOverloadedException`,
  `OptimisticLockException`, `LockException`, `SQLException`, a bare `CryptoOperationException`,
  `EventSchemaAheadException` — a replica behind the stored schema during a rolling deployment)
  leaves the saga untouched and propagates so the event is redelivered; everything else claims
  `COMPENSATING` first, then calls `compensate(state, failure, failedCommand)` and dispatches the undo.
- Binding refusals: a saga command that the command bus refuses for the bindings of the saga's own
  dispatch (`ReservedCorrelationIdException`, `SagaBindingsMismatchException`) is a failed invariant,
  never an answer about the business, and is never compensated because of the refusal. A forward
  command refused so is retried later — the saga stays as it was (a running saga stays `RUNNING`) and
  its event is delivered again, and a refusal that persists ends as the saga's timeout, or, for a
  saga that declares none, holds the saga subscription until fixed; a
  compensation command refused so leaves its episode `COMPENSATING` and is re-driven as a counted
  attempt, faulted (`FAULTED`) for an operator once
  `streamrune.saga.compensation-retry-give-up-after` has passed. Both log at `ERROR`, after the
  bus's own `WARN` line. Saga dispatch hands its saga (origin and causation id) to the command bus
  outside the scoped values, and the bus refuses a mismatch with what it reads
  (`SagaBindingsMismatchException`) before anything is looked up or stored; the command's events take
  their origin, causation id and correlation id, and a fenced forward command its fence, from the
  handed saga. Only the saga's own command takes what the dispatch hands over — the same command
  instance or the saga's key, so also under a key a bus decorator rewrote: a keyed command a
  decorator dispatches of its own on the same thread before it delegates (an audit or metering
  command) is not compared and not fenced, and runs under the saga's bindings, its events carrying
  the saga's provenance. A decorator that hands the bus another command object under another key
  makes the saga's own command neither compared nor fenced, as a bus of another kind does, so a
  decorator forwards the command instance or its key.
- Compensation outcomes: all undo commands succeed → `COMPENSATED`; a deterministic rejection or an
  empty `compensate()` list → `FAILED`; a transient failure, a veto or a binding refusal → the episode
  stays `COMPENSATING` and is re-driven under the same keys by a redelivered correlated event, by
  `SagaTimeoutRunner`, or by the leadership-gated `SagaCompensationRetrySweeper` (default on, interval
  60 s, give-up horizon 1 h → `FAULTED`). The sweeper faults past the horizon only a saga it
  re-drove in the cycle just before; a cycle that re-drives nothing (standby, a failed store read)
  leaves no such evidence, so after a restart, a store outage or a standby period longer than the
  horizon every due saga gets one real re-drive before it can be faulted.
- `SagaTimeoutRunner` serves forward timeouts (by deadline start) and `COMPENSATING` re-picks (by last
  write) as two populations interleaved in each batch, retries a failing poll with capped exponential
  backoff (up to one minute, jittered), and refuses at `build()` a decider without a `timeout()`, a
  non-positive `pollInterval` and a non-positive `batchSize`. It is `AutoCloseable`: `start()` begins
  polling and `close()` stops it.
  Built from a `SagaRunner`, it claims the sagas of each query in parallel, each holding one of the
  runner's slots, which the runner's steps share: steps and deadline claims of a saga type together
  stay within the runner's parallelism per bound subscription, except the claim of a saga whose own
  step is in flight, made without a slot when none frees within its claim wait, and a slot is taken
  before the saga's step lock. Built with `stepLock(...)` it acts on one saga at a time. A poll cycle queries
  again at once after a full batch that acted on a saga, for at most 10 poll intervals; the
  compensation-retry sweeper and `DeadLetterRetryRunner` drain the same way, one entry after the
  other.
- Failure model: an exception (or a `null` router result) from `isStartEvent`,
  `correlateByEventData`, `extractSagaId`, `initialState`, `evolve`, `handle` or `compensate` is poison — the event is
  quarantined in the `SagaDeadLetterStore` as metadata only (never the payload), the saga is marked
  `FAULTED` with its `pre_fault_status`, and the batch continues. The entry and the shield are one
  write and the fault write follows it, so a process that stops between them leaves a state the
  redelivery completes: the saga ends `FAULTED` with the poison's own entry. Store and
  dead-letter-store infrastructure failures propagate and the batch is retried. A forward command
  refused for a type name or a registration (`UnregisteredEventClassException`,
  `UnknownEventTypeException`, `UnregisteredCommandClassException`, `NoDeciderException`, an
  `IdempotencyKeyConflictException` stamped `UNKNOWN`) takes the same path, nothing compensated;
  its entry is anchored at the earlier of the event's timestamp and the instant of publication, and
  the
  replay that takes the saga out of `FAULTED` restarts its forward deadline (`deadline_from`).
- Held events: a correlated event its saga cannot consume yet is recorded under the saga, never
  dropped, and drained oldest-first by `replayAll`. A hold never replaces an entry already recorded
  at the event's offset and never records an event the saga has applied by the time it writes
  (`SagaDeadLetterStore.publishShieldedIfAbsent`), so a poison event whose page is delivered again
  keeps its own exception class name and message. Terminal sagas ignore further events;
  redeliveries at or below `last_applied_offset` are skipped before `evolve` runs.
- Operator recovery with `SagaDeadLetterReplayer`: `replayAll(sagaId)`, `replay(sagaId, offset)`,
  `discard(sagaId, offset)`, `resumeFaulted(sagaId)` for a give-up fault without a dead-letter entry,
  and `compensateFaulted(sagaId)` for a forward fault whose entry an operator discarded (metered as
  `streamrune.saga.compensate_faulted`). Replay outcomes: `REPLAYED`, `STILL_POISON`, `ENTRY_NOT_FOUND`,
  `EVENT_NOT_FOUND`, `STALE_REDRIVE_BLOCKED`, `STALE_COMPENSATION_BLOCKED`, `TARGET_PENDING`,
  `SAGA_ROW_PENDING`, `OLDER_ENTRY_PENDING`; resume outcomes `RESUMED`, `STILL_POISON`, `NO_PROGRESS`,
  `STALE_COMPENSATION_BLOCKED`, `SAGA_NOT_FOUND`, `NOT_FAULTED`, `FORWARD_FAULT`, `ENTRIES_PENDING`;
  compensate outcomes `TERMINAL`, `COMPENSATING`, `POISON`, `CLAIM_LOST`, `SAGA_NOT_FOUND`,
  `NOT_FAULTED`, `COMPENSATION_FAULT`, `ENTRIES_PENDING`. The `force` overloads lift only the key-age
  refusals, never ordering. `discard` logs a WARNING naming `compensateFaulted` or `resumeFaulted`
  when it leaves a `FAULTED` saga with no entry.
- Key-age guards: a compensation episode older than `streamrune.inbox.retention-max-age` (anchored on
  `episode_claimed_at`) is refused by the replayer and faulted without dispatch by the sweeper, the
  timeout runner and the event path, because its dedup keys may have been pruned. A zero or negative
  inbox window disables pruning and makes every guard inert.
- Retention: `SagaDeadLetterRetentionSweeper` prunes entries after
  `streamrune.saga.dead-letter-retention-max-age` (default 7 days), never a recovery handle.
  The integrations refuse startup when that window exceeds the inbox window (`SagaRetentionValidator`,
  `@Internal`).
- Lost saga-row write, run again in place: a delivery or a replay feed whose write of the saga row
  loses its compare-and-swap to another writer — a twin delivery, a deadline claim, another process —
  reads the row that won and routes the event on it again, up to three attempts in all, holding the
  saga's step lock throughout, with no backoff and without the subscription redelivering the page.
  The router decides what the run again does (a twin that applied the event makes it a redelivery,
  a claim that won is resumed, an ended saga drops the event, a `FAULTED` saga holds it, a removed
  row drops a correlated event and a start event creates it again). On the third conflict in a row
  the runner logs one WARN and the conflict takes the path of any infrastructure failure: the
  subscription redelivers the page, and the replay call fails. A forward command's own version
  conflict is a retry-later failure and is not run again. Counts one `saga.delivery_retried` sample
  per run again.
- Saga leadership: `SagaRunner.Builder.leadership(bean)` gives the runner the lease
  `"saga:" + saga type` (`SagaRunner.lease()`). The saga's subscription built with
  `.sagaRunner(runner)` anchors it; the `SagaTimeoutRunner` built with `.sagaRunner(runner)` and the
  `SagaCompensationRetrySweeper` built from the runner follow it — they act only on the replica that
  leads and never acquire or resign. With N replicas one delivers the saga type, claims its deadlines
  and retries its compensations; the others take over within one attempt interval of a clean stop and
  within the lease TTL of a crash. Correctness does not rest on it: the saga row's compare-and-swap,
  the command inbox and the forward fence hold during a handover overlap. A runner without
  leadership (absent or `NOOP`) delivers on every replica. A follower whose lease no
  subscription of its process anchored logs one INFO on its second unanchored poll within 15 s of
  its start and one WARN past it, and its relay health reads `DEGRADED`; a runner with a lease delivering through
  `listener(runner.asEventListener())` logs one WARN. A sweeper of a runner without a lease keeps its
  own lease, `"saga-compensation-retry:" + saga type`. Closing a started timeout runner on the
  replica that leads its saga type logs a WARN naming the consequence (no replica claims that saga
  type's deadlines until the runner starts again or the replica stops leading); closing a started
  sweeper there logs an INFO to the same effect.
- A replay feed of a correlated event is never applied over a row whose start step is not applied
  yet: the drain defers such an entry (`SAGA_ROW_PENDING`) before the feed, and the step executor
  refuses the feed itself (`SKIPPED_GENESIS_PENDING`). A row deleted and inserted again for the saga
  id between the drain's read and the feed's, or between the attempts of a step run again, therefore
  keeps its entry deferred, and the event is applied after the genesis. The refusal dispatches and
  writes nothing; the entry stays. A claimed compensation episode is still resumed.
- Saga-dispatched commands run as the saga system principal: both authorization interceptors skip the
  per-user check for a saga dispatch (every skip is logged); `Decider.guard` admits one through
  `Authorization.requireOwnerOrSaga`. The principal belongs to the saga's command while its
  dispatch runs: a command dispatched while it runs is authorized as the bound user. Other interceptors still apply, and a veto decides nothing: the
  saga stays as it is and the work is redelivered, bounded by the saga's `timeout()`.
- `@Encrypted` saga-state fields are encrypted at rest and within forget scope when the
  `PostgresSagaStore` is built with `PostgresSagaStore.createObjectMapper(cryptoEngine)` — the mapper
  is an explicit, mandatory constructor argument.
- A `SagaStore` insert of a different saga type under the same `SagaId` throws
  `SagaTypeCollisionException`; lookups, drains and discards are saga-type scoped, and the saga
  dead-letter store keys an entry by saga id, saga type and event offset, so the entries of two
  colliding types at one offset stay apart.
- Parallel saga steps: `SagaRunner` steps the sagas of a page at the same time, at most
  `SagaRunner.Builder.parallelism(n)` (1 to 64, default 4; `parallelism(1)` steps the page serially
  and ends it at its first failure). The events of one saga run in offset order, one step at a time;
  between sagas of one type there is no order. The page is acknowledged whole: the listener returns
  when every item ran to its end and throws the failure of the item with the lowest offset (the
  others suppressed), so the checkpoint never passes an event that was not handled. A failed saga ends
  its own part of the page and the others finish; a connection-class failure or the third failed step
  of the page stops the page, with the steps in flight finishing; poison is quarantined on its step's
  thread and never blocks. What is connection-class comes from the saga store,
  `SagaStore.connectionFailureClassifier()` (default `ConnectionFailureClassifier.GENERIC`:
  SQLState class `08` and the JDBC transient and non-transient connection exceptions;
  `PostgresSagaStore` adds `57P01`, `57P02`, `57P03` and `53300`), or from
  `SagaRunner.Builder.connectionFailureClassifier(...)`. Under an integration the value comes, in
  precedence order, from `streamrune.saga.subscriptions.<name>.parallelism` of a subscription bound
  to the runner, the builder, then `streamrune.saga.parallelism` (default 4); a runner that named
  nothing reports the source `streamrune.saga.parallelism`, and only a runner wired by hand falls
  back to the built-in 4. A changed value applies from the next page. A runner bound to k subscriptions can
  have k pages, so k times the parallelism steps, in flight; a closed subscription releases its bind.
  At parallelism 1 the runner routes the whole page before its first step. At a parallelism above 1 a
  page that is not acknowledged, also one whose routing failed, is reported by a WARN, the first such
  page and then at most once per 5 minutes with the number of pages since, and `close()` called from
  inside a step waits for the page's join, up to 30 seconds. A saga type's connection budget is
  `parallelism × (1 + AggregateLocker.applicationPoolConnectionsPerLock())` connections of the
  application's pool per bound subscription (0 per lock for `LocalStripedLocker` and
  `PgAdvisoryLocker.withDedicatedPool`, 1 for a `PgAdvisoryLocker` built with its constructor,
  whatever `DataSource` it is given, and for a locker that does not say). Give the subscription a fetch size of at
  least 4 × `parallelism`; an orchestrator keeps no mutable fields, and scoped values other than the
  request context, the dispatch cause and — when the runner has a tracing — the trace context are not
  carried to a step.
- Four meters, recorded at a parallelism above 1 only and counted across the runner's pages, tagged
  by `saga.type`: `streamrune.saga.steps.in_flight` and `streamrune.saga.page.pending` (gauges),
  `streamrune.saga.page.effective_parallelism` (a distribution summary of each multi-saga page's step
  time divided by its wall time) and `streamrune.saga.page.failed` (a counter of failed pages, one
  per page that is not acknowledged, also one whose routing failed, tagged `stop`: `connection`,
  `third_failure` or `none`; `connection` is decided from the failure the page stopped on, else from
  the one it threw).

## Transactional outbox

- `OutboxEventMapper.toOutbox(EventEnvelope)` runs on the append path and its `OutboxEntry`s are saved
  on the append's own connection: a command's events and its outbox rows commit or roll back
  together. Set both the mapper and the backend's outbox store (`BackendStores.outboxStore(OutboxOptions)`,
  a `PostgresOutboxStore`; on the factory, or as two beans in an integration). `OutboxEntryId` is the idempotency key; saving the same id twice is a no-op.
- Ordering modes (`OutboxOrderingMode`, one of the store's `OutboxOptions`, logged at relay start):
  - `STRICT_PER_AGGREGATE` (**default**) — `OutboxEntry.streamId` is mandatory
    (`OutboxOrderingViolationException` otherwise); a terminal `FAILED` head blocks every later entry
    of its stream until an operator replays or skips it.
  - `AVAILABILITY_FIRST` — `streamId` optional; successors are delivered past a `FAILED` head and a
    later replay arrives after them — for telemetry and order-tolerant, idempotent consumers.
- Order is per stream `(aggregate_type, aggregate_id)`: two aggregate types sharing an id value have
  independent heads. `seq` is commit order because every append writes its entries after it took the
  global write lane and holds that lock through commit (on SQLite, the write lock).
  `loadPending` claims at most one entry per stream at a time — always its lowest-`seq` eligible
  entry — with `FOR UPDATE SKIP LOCKED` under a claim lease (default 4 minutes); the partial unique
  index `ux_outbox_one_inflight_per_stream` makes "at most one `IN_PROGRESS` per stream" a database
  invariant. Entries without a stream are claimed freely in parallel.
- `OutboxPoller` (virtual thread; `batchSize` 100, `pollInterval` 1 s, `RetryPolicy` 10 attempts,
  backoff capped at 60 s): every `mark*` write is a compare-and-set on the claiming identity; a lost
  lease is a logged no-op. Delivery outcomes are classified per publisher by hand-off phase: a
  **transport** failure (pre-hand-off) is retried forever and never counts toward `FAILED`; an
  **in-flight** failure (post-hand-off) holds the claim until the lease expires; a **per-entry**
  rejection burns an attempt and reaches terminal `FAILED` after `maxAttempts`. The per-batch publish
  deadline is `min(80 % of the lease, lease − publisher.inFlightHorizon())`. `build()` refuses a lease
  that does not strictly exceed the publisher's in-flight horizon, a store whose `orderingMode()` or
  `claimLease()` returns `null` (a non-positive lease is the explicit opt-out), and a non-positive
  batch size or poll interval.
- A poll cycle claims the next batch at once while the last one delivered at least one entry,
  every entry of it was confirmed or rejected for itself, and it came back full (`batchSize`
  entries) or delivered an entry of a stream, so a stream's queue is delivered in one cycle. An
  empty batch, a partial batch of entries without a stream or of entries written since a partial
  batch before it, a batch that delivered nothing, a batch that claimed again an entry the batch
  just before it failed (a retry due at once), a stop, a publish cut short by its deadline, a
  transport failure or an in-flight hand-off ends the cycle, and the relay waits `pollInterval`. One cycle drains for
  at most ten poll intervals plus the batch in progress, measured on the monotonic clock. Each batch
  keeps its own claim, publish deadline and `outbox/relay` span; the gauges are sampled once per
  cycle, so they can be up to about eleven poll intervals old while a backlog drains.
- Stopping the relay mid-batch records the deliveries the broker confirmed, keeps an entry whose
  publish the stop cut short claimed until its lease expires, and returns the untouched entries to
  `PENDING` at once. A stop during a claim waits for the claim statement and releases the batch it
  claimed.
- Status model: `PENDING`, `IN_PROGRESS`, `DELIVERED`, `FAILED` (unresolved until an operator acts),
  `SKIPPED` (terminal, audited with `skipped_at`, `skipped_by`, `skip_reason`). `OutboxStore.delete`
  refuses a `FAILED` row; `findByStatus(status, limit)` is the read-only listing.
- `OutboxFailedReplayer`: `replay(id)` / `replayFailed(max)` reset `FAILED → PENDING` at the original
  `seq`; `skip(id, operator, reason)` / `skipFailed(max, operator, reason)` mark `SKIPPED` and release
  the stream. A skip is not a delivery.
- Publishers: `HttpOutboxPublisher` (JSON `POST`, `X-Outbox-Entry-Id` and `X-Outbox-Payload-Type`
  headers), `KafkaOutboxPublisher` (synchronous `send().get(sendTimeout)`, caller-owned producer,
  record key = the stream's `<type>:<id>` text form), `RabbitMqOutboxPublisher` (publisher confirms,
  caller-owned channel; `build()` rejects a channel that does not enter confirm mode, a channel that
  left confirm mode is a transport failure, and an entry id or payload type longer than an AMQP short
  string — 255 UTF-8 bytes — is a per-entry failure). A custom `OutboxPublisher` that does not
  override `classifyFailure` treats every failure as transport and should override `inFlightHorizon()`.
  A publisher that overrides `publishBatch(entries, deadline, spans)` starts and closes each entry's
  `outbox/publish` scope through `spans`, on the publishing thread, one entry at a time.
- `OutboxRetentionSweeper` (hourly in the integrations) prunes `DELIVERED` rows after
  `streamrune.outbox.retention-max-age` (7 days) and `SKIPPED` rows after
  `streamrune.outbox.skipped-retention-max-age` (30 days); `FAILED` is never pruned. Integration
  properties: `streamrune.outbox.enabled` (default `false`), `batch-size` (`100`), `flush-interval`
  (`5s`), `retry-max-attempts` (`10`), `retry-initial-delay` (`1s`), `retry-backoff-multiplier`
  (`2.0`). On
  all three integrations startup fails when `streamrune.outbox.enabled=true` has no `OutboxStore`
  (the message names the `BackendStores` form; the broker modules ship publishers only) or has neither
  an `OutboxPublisher` nor an application `OutboxPoller`, since nothing would relay the entries the
  event store writes; the messages are the same on the three, and say that an application
  whose outbox table an external relay reads sets `streamrune.outbox.enabled=false` (the property
  switches the framework's relay, not the event store's write). Quarkus says so when more than one
  publisher bean matches, and when the only publisher beans carry a qualifier. On all three integrations, startup also fails when an `OutboxEventMapper` is paired with a
  store the event store cannot write in the append transaction, and when a `CommandInbox` or
  `EventAuditStore` bean is such a store: build them from the `BackendStores` bean.

## GDPR — encryption at rest and crypto-shredding

- `@Encrypted(subjectId = "…")` on a `String` record component encrypts that field under the named
  subject's key; `CryptoShreddingModule` (Jackson) encrypts on serialize and decrypts on deserialize,
  and a field whose key is gone reads as `CryptoShreddingModule.REDACTED` (`"[REDACTED]"`) so replays
  and rebuilds keep working. The record's other components read back exactly as written (`BigDecimal`
  scale, `Instant`/`Duration`/`OffsetDateTime` nanoseconds) whatever the mapper's float configuration.
  Startup refuses any registered type with an `@Encrypted` component when no `CryptoEngine` is
  configured.
- The module fails closed, with `CryptoOperationException`, on every Jackson shape that would bypass
  the encrypting writer or lose the subject id (non-`String` components, `@JsonFormat(shape = ARRAY)`,
  class-level `@JsonValue`/`@JsonSerialize`/`@JsonDeserialize`, the record as a `Map` key,
  `@JsonIgnore` on the subject-id component, filters and views that hide either component).
  `@JsonProperty` renames and `@JsonUnwrapped` prefixes/suffixes are supported (the latter needs
  jackson-databind 2.19+).
- `CryptoEngine` SPI: `encrypt`, `decrypt`, `deleteKey` (terminal — GDPR Article 17), `reinstate`,
  `isKeyAvailable`, `requiredCryptoTables`, `maxCiphertextLength` (an upper bound of the ciphertext
  for a plaintext length, by which an event store refuses an `@Encrypted` field too long to store
  before it encrypts anything; 1024 bytes of overhead by default), and `afterErasure`, a best-effort
  clean-up of the engine's storage that `ForgetSubjectService.forget` calls last (a no-op by
  default; the SQLite key store truncates its `-wal` file; a decorating engine forwards it). After
  `deleteKey`, `encrypt` throws `SubjectForgottenException` and `decrypt` of old ciphertext reads
  `[REDACTED]` on every shipped backend. `CryptoMappingException` marks a deterministic verdict on a
  blob (malformed, tampered, unsupported version) that read paths quarantine instead of retry; a
  bare `CryptoOperationException` is an outage and is retried.
- Four backends, each via `builder()`:
  - **postgres** — `PostgresCryptoEngine`: per-subject AES-256-GCM keys in `encryption_keys`,
    tombstones in `forgotten_subjects`, destroyed key generations in `erased_key_generations`;
    `deleteKey` deletes the key, records its generation and writes the tombstone in one transaction.
  - **filesystem** — `FileSystemCryptoEngine`: keys under `keyDirectory(Path)`; every mint, erasure
    step and reinstate is fsynced in order, and a key file whose forces failed is forced again before
    the next encrypt uses it.
  - **vault** — `VaultCryptoEngine`: HashiCorp Vault transit (`subject-<SHA-256>` key names, token
    auth, retries with backoff on 429/5xx); `deleteKey` records a durable tombstone, sets
    `deletion_allowed=true` on the transit key and deletes it (the token needs `update` on
    `<mount>/keys/+/config` and `delete` on `<mount>/keys/+`).
  - **aws-kms** — `AwsKmsCryptoEngine`: envelope encryption under one customer managed key. Each
    value is encrypted locally with AES-256-GCM under a data key from KMS `GenerateDataKey`, wrapped
    under a per-subject encryption context and stored in the ciphertext (envelope version 2:
    `SRKC`, version byte, wrapped-key length, wrapped key, nonce, ciphertext and tag; the
    associated data is magic, version and the subject hash, so a CMK migration re-wraps data keys
    in place with `kms:ReEncrypt`), so values of any size are encrypted — KMS `Encrypt` and its
    4,096-byte limit are not used. A bounded data-key cache (`dataKeyCacheMaximumSize`, default
    1,000 entries; `dataKeyCacheExpireAfterWrite`, default 5 minutes, expired keys swept at the next
    store, eviction or once-a-second lookup; a new data key after 2^24 values) makes it one KMS
    call per subject and window instead of one per value. The integrations set it from
    `streamrune.crypto.aws.data-key-cache.maximum-size` and `.expire-after-write`, and turn it off
    with `streamrune.crypto.cache.enabled=false`. The IAM
    permissions are `kms:GenerateDataKey`, `kms:Decrypt` and `kms:DescribeKey`. Erasure is a durable
    per-subject tombstone, read before every cache lookup and KMS call; `deleteKey` also drops the
    subject's cached data keys.
- Verified encryption and retried decryption: the PostgreSQL, SQLite, filesystem and AWS KMS engines
  verify each encryption before they return it, the way `decrypt` reads it, with an independent
  cipher. A value that does not decrypt to its plaintext, or a check that fails in any way, is
  discarded and `encrypt` throws the transient (bare) `CryptoOperationException`, so the caller
  retries and a wrong cipher result is never stored; on postgres, filesystem and SQLite (outside a
  projection batch) the retry reuses the key the first attempt minted. A decryption whose
  authentication tag does not match is retried once with a fresh cipher before it fails with
  `CryptoMappingException`, so a corrupted, tampered or foreign value keeps its verdict. Each
  discarded encryption counts in `streamrune.crypto.encrypt_self_check_failed` and each retried
  decryption in
  `streamrune.crypto.decrypt_retried` (tagged `outcome`: `RECOVERED` or `FAILED`), recorded through
  `metrics(StreamRuneMetrics)` on the four engine builders — the integrations pass their metrics
  bean — and each logs a `WARN`.
- Vault and AWS KMS `build()` fail closed without a `ForgottenSubjectStore`; `JdbcForgottenSubjectStore`
  is the durable one, auto-wired by the integrations whenever a `DataSource` is present.
- postgres, sqlite and filesystem keep a key-generation byte in every ciphertext header, so a
  subject that is erased, reinstated and re-keyed still reads pre-erasure ciphertext as
  `[REDACTED]`.
- `CachedCryptoEngine` caches decrypts with a mandatory bounded TTL (`streamrune.crypto.cache.expire-after-write`,
  default 5 minutes) and a `CryptoForgetSignal` (`PostgresCryptoForgetSignal`, LISTEN/NOTIFY) so a
  `deleteKey` on one replica evicts its peers — on Quarkus through a one-connection Agroal pool.
  Each time a replica's `LISTEN` takes effect — the first time and after every reconnect — it
  evicts its whole plaintext cache, so a subject a peer forgot while that replica could not hear is
  read from the key store again; a decrypt in flight across an eviction does not stay cached.
  `CryptoForgetSignal.isListening()` says whether the replica hears, and the `crypto-forget-listen`
  health component reads `DEGRADED` while it does not, and `DOWN` once a JVM `Error` has ended the
  listen thread (`CryptoForgetSignal.isListeningTerminated()`); a subscriber's `RuntimeException`
  is logged and the thread keeps listening. The cache fails closed: when the eviction a forget
  requires throws, the engine evicts everything, and when that throws too it stops using its cache
  (`CachedCryptoEngine.isCacheDisabled()`; every decrypt goes to the key store) and the
  `crypto-plaintext-cache` health component reads `DOWN` until the replica is restarted. A LISTEN connection that stops answering
  (its server vanished without closing it) is found by a liveness probe after 30 s of silence and
  replaced. The LISTEN session is named `<application name>-streamrune-crypto-forget-listen` (or
  `streamrune-crypto-forget-listen`) in `pg_stat_activity`, and several forget channels are
  reported as `crypto-forget-listen`, `crypto-forget-listen-2`, and so on.
  `streamrune.crypto.cache.enabled=false` skips the cache.
- `CryptoForgetSignal` SPI: `subscribe(Consumer<String> onForget, Runnable onListening)` is the one
  method to implement besides `publish` — `onListening` runs each time the channel starts hearing,
  before any token heard from then on, and the one-argument `subscribe(onForget)` is a default that
  passes a no-op. `isSubscribed()` and `isListening()` report the listening side (both default to
  `false`); a custom channel is reported by `crypto-forget-listen` only when it implements them.
  `isListeningTerminated()` (default `false`) reports a listening side that an `Error` ended.
- `ForgetSubjectService.forget(subjectId, requestedBy)` deletes the key first, then runs every
  registered `SubjectDataPurger` (a failing purger is audited and counted on
  `streamrune.gdpr.purge_failed`, the rest still run), then evicts the query cache (a failed
  eviction is audited and counted the same way), then calls the engine's `afterErasure` (whatever it
  throws is logged and never fails the forget), and returns a `ForgetResult` with `fullyErased()`,
  `failedPurgers()` and `queryCacheEvicted()`. A controller may return it under Jackson 2, Jackson 3
  and Micronaut Serde; its `toString()` shows the subject's hash and no failure text. An interrupted erasure is completed by
  calling `forget` again. `ForgetSubjectService.reinstate(subjectId, requestedBy)` lifts a tombstone
  and records it as `GDPR_REINSTATE`. `ExportSubjectDataService.export(subjectId, requestedBy)`
  (Article 15) collects one JSON section per `SubjectDataCollector` into a `SubjectExport`. A section
  is a JSON value of plain Java types (maps, collections, strings, numbers, booleans, null), so a
  controller that returns the export answers with the subject's data under Jackson 2, Jackson 3 and
  Micronaut Serde; a payload of any other type is a failure of its collector. A failing collector
  ends the export with `GdprExportException`, which carries the sections collected before it, the
  collector's name and the `SubjectId`, and whose message names the subject by its hash.
  `SubjectExport.toString()` shows the subject's hash and the section names, not the data. Both
  builders read each collector's or purger's `name()` once and refuse two under one name; a `name()`
  that throws or returns nothing is replaced by the class name with a WARN.
- A forget purges aggregate snapshots, or the application says it has none. A snapshot keeps every
  field of the aggregate state not marked `@Encrypted` in the clear, so `ForgetSubjectService.Builder.build()`
  refuses a service whose purgers hold no `SnapshotPurger` (`streamrune-core`;
  `PostgresSnapshotStorePurger` implements it) unless `withoutSnapshotPurge()` is called, and
  refuses both together; the `IllegalStateException` says what to add. Breaking for a service built
  by hand: add a `PostgresSnapshotStorePurger` to `purgers(...)`, or call `withoutSnapshotPurge()`.
- The integrations' auto-configured `ForgetSubjectService` applies the same rule to the
  `SubjectDataPurger` beans: declare a `SnapshotPurger` bean, built with `BackendStores.snapshotPurger` (the integration cannot
  build one, since which streams hold a subject is the application's mapping), or set
  `streamrune.gdpr.snapshot-purge=none` (default `required`). Otherwise startup fails — on Quarkus
  and Micronaut too, where `StreamRuneConfigValidator` builds the service on the startup event — with
  a message naming the bean and the property; an unknown value, or `none` beside a `SnapshotPurger`
  bean, fails it as well. The marker is read on the purger object: a wrapper must implement
  `SnapshotPurger` itself; on Quarkus the integration looks through the client proxy of a
  normal-scoped purger bean to the instance behind it.
- Crypto-shredding covers events, snapshots, saga state and the `@Encrypted` components of dead-lettered
  commands. Saga and projection dead-letter stores hold metadata only and point at `event_stream`.
- The GDPR audit rows store the requester as given, except when it equals the subject id (a
  self-service request): `forget`, `reinstate` and `export` then store the subject's hash in
  `audit_log.user_id`, beside the same hash in `aggregate_id`.
- The request identities — `event_stream.metadata.userId`, `audit_log.user_id`,
  `event_audit_log.user_id`, `dead_letter_queue.user_id` — are outside erasure by design; the GDPR
  guide lists them and recommends an `AuthenticatedUserResolver` that returns an opaque id.
- `ForgetResult.fullyErased()` describes the moment `forget` returns. A projection page decrypted
  before the key deletion and written after the purgers is outside it; the GDPR guide gives the two
  ways to close it: the projection deletes the subject's rows on an event that says the subject is
  forgotten, provided no later event carries the subject's data (the subject's decider refuses
  commands once forgotten; for data on other streams, append that event after `forget` returns, or
  let the projection treat the subject as forgotten from that event on, or combine with the second
  way); or `forget` is called again once the projections have passed the head of the global stream
  read after the forget. A peer replica whose decrypt cache still holds the subject's plaintext until
  the forget signal evicts it is outside it too.
- `streamrune.crypto.subject_redacted` and `streamrune.crypto.keystore_systemic_failure` distinguish
  lawful per-subject redaction from a wiped or misconfigured key store.

## Security and identity

- `RequestContext.userId` — the identity every authorization check and the audit trust — is derived by
  one rule, `RequestIdentityPolicy`, in all three HTTP integrations, and it fails closed:
  - **Trusted gateway** with `streamrune.security.trust-user-id-header=true`: `X-User-Id` is the
    identity (even when a resolver is present) and `X-User-Role` becomes baggage `role`; a header
    sent more than once resolves to anonymous.
  - **Authenticated principal** when an `AuthenticatedUserResolver` is available (Spring Security,
    Quarkus Security, Micronaut Security, or your own bean) and the flag is off: `X-User-Id` is
    ignored and a disagreeing header is logged.
  - **Anonymous** otherwise: every request runs without a user and the headers are ignored.
  The mode is logged once at startup; startup is refused when command authorization is configured and
  the mode is anonymous.
- `CommandAuthorizationPolicy.authorize(userId, command)` via `AuthorizationCommandInterceptor`;
  `@RequireRole` / `@RequirePermission` on a command type or any supertype via
  `AnnotationAuthorizationInterceptor` and a `UserRoleResolver`. A `VirtualThreadCommandBus` refuses to
  build when a registered command declares `@RequireRole`/`@RequirePermission` and no
  `AnnotationAuthorizationInterceptor` is in its own chain; the Spring, Quarkus and Micronaut startup
  checks read the chain of every command bus bean, also one the application builds itself.
- Micronaut: the request's caller reaches every command and query on every thread Micronaut runs a
  route on. A route whose body arrives after the request head (the default `streamed` server type)
  runs on a Netty event loop, and an `@ExecuteOn` controller on its executor under either server
  type, both outside the request filter's `ScopedValue` binding. The module's command bus binds the
  context the filter stored on the request for a dispatch that starts with
  `StreamRuneContext.CURRENT` unbound (`VirtualThreadCommandBus.Builder#unboundRequestContext`,
  asked on entry to `execute` and at submission in `executeAsync`), its `QueryBus` bean does the
  same (`UnboundRequestContextQueryBus`, in `streamrune-runtime`), a saga replay
  (`SagaDeadLetterReplayer`) run from such a route records the operator, and
  `StreamRuneContextHelper.get()` answers the request's context first. A bound context is never
  replaced, and a dispatch with no request current runs without one. A task Micronaut propagates
  the request to (`@ExecuteOn`, `@Async`, a Micronaut executor) dispatches as the caller of that
  request, also after the response was sent.
- Spring: a `Callable` or a `WebAsyncTask` a controller returns dispatches its commands and queries
  as the request's caller. `ScopedValueFilter` stores the request context on the request as well,
  and `RequestAttributeContextSource` answers it on the thread Spring MVC runs the task on, where the
  request's attributes are current; in a servlet web application the auto-configured command bus
  takes the caller from it, and the auto-configured `QueryBus` bean is an
  `UnboundRequestContextQueryBus` over it (reach the chain behind it through `delegate()`). `@Async`
  methods, `DeferredResult`, threads of the application's own and WebFlux stay the application's to
  bind. Keep `threadContextInheritable` at its default (`false`) on the `DispatcherServlet` and on
  any `RequestContextFilter`: with it, a pooled thread created while one request is handled
  inherits that request's attributes, and a dispatch from another request on that thread is
  attributed to the first request's caller.
- Quarkus: the request's caller reaches every command and query a resource method dispatches, with
  nothing bound in the method. A JAX-RS filter cannot wrap the resource method, so
  `StreamRuneRequestFilter` stores the request's context in the request-scoped
  `StreamRuneRequestContextHolder` and `StreamRuneContext.CURRENT` is unbound while the method runs.
  The produced command bus is built with `StreamRuneRequestContextHolder::ofCurrentRequest` as its
  unbound-request-context source — the holder's context while a CDI request context is active on
  the calling thread, which Quarkus REST keeps on every thread it runs a request on — and the
  `QueryBus` bean is an `UnboundRequestContextQueryBus` over the same source, so authorization, the
  command and query audit, the events' metadata, a command sent through `executeAsync` and a saga
  replay (`SagaDeadLetterReplayer`) run from the method name the request's caller.
  `StreamRuneRequestFilter.withContext(...)` / `callWithContext(...)` bind the context for code that
  reads the caller outside a bus dispatch; a bound context is never replaced, and a dispatch with no
  request context active runs without one. The integration wiring contract checks on Spring, Quarkus and
  Micronaut that a command a route dispatches with nothing bound is audited as the request's
  caller.
- Off-thread authorization: request-scoped resolvers are evaluated once at the request edge and the
  result travels in `RequestContext.authority()`, so `executeAsync` authorizes like synchronous
  execution; the replayed command of a dead-letter replay runs under a recorded system principal,
  and a command dispatched while it runs is authorized like any other. The captured authority is
  process-local and never persisted.
- Server-Sent Events `GET /api/sse/{aggregateType}/{aggregateId}` (all three integrations) is off by
  default (`streamrune.sse.enabled`); when on, every stream is denied until an `SseAuthorizer` bean
  checks the caller against the requested `StreamId`:
  `isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId)`. `caller` is the
  request context the integration's request filter built for the request — `caller.userId()` the
  caller (`null` when unauthenticated), `caller.authority()` the roles and permissions the
  `UserRoleResolver` resolved for that user at the request edge (`null` when none was captured) —
  so a rule by role reads no request-scoped state of the web framework. The endpoint hands the
  context over only when it carries the caller the `RequestIdentityPolicy` resolves; a request
  without a request context, or with one that names another user, is answered `403` and the
  authorizer is not called. The authorizer is called on a thread that may
  block — the servlet request thread on Spring, a worker thread with the request scope active on
  Quarkus, the blocking executor on Micronaut with the framework's request filter — so it can look
  ownership up in a database, and a refusal is the `403` response. It decides once, when the stream
  opens; `streamrune.sse.timeout` (default `5m`) ends every stream and is the bound on how long a revoked caller
  keeps reading. The integration feeds the endpoint itself: one
  `SseEventFeed` per application instance, a polling subscription (`streamrune.sse.polling-interval`,
  default `1s`; on SQLite an append wakes it) that starts at the head of the global stream with the application, keeps no stored
  offset, never replays history, and stops with the application; open streams end with it:
  completed before the web server stops on Spring, and on Quarkus in an application built with
  `quarkus.shutdown.delay-enabled=true`; closed with the server on Micronaut and in a Quarkus
  application built without that property, where a connected client also holds a graceful
  shutdown for the whole `quarkus.shutdown.timeout`. The feed reads events only while a client is subscribed to its instance: an instance with no
  client connected reads the head of the global stream once per polling interval and reads and
  decrypts no event, and an instance with at least one client, on any stream, reads and decrypts
  every event of the global stream. A client that connects to an idle instance receives every event
  of its stream stored after its opening frame. The feed is the `sse-event-feed` component of the health indicators (`DOWN` when
  its polling thread has died, until the application restarts or calls `start()` on the feed), and an application's own `SseEventFeed` bean replaces it. Each frame carries the global offset as `id` and the decrypted event as JSON. An event the
  JSON mapper cannot write ends every stream it was published to and is not logged; on Micronaut the
  log names the stream, the global offset, the event type and the class of the exception. A stream
  opens with one `: keepalive` comment frame, written as soon as the client is subscribed, so the
  response is committed at once and a client that has read the frame receives every event of the
  stream stored from then on while it stays connected; the same comment is written every
  `streamrune.sse.keep-alive-interval` (default `30s`, the same on Spring, Quarkus and Micronaut). Delivery is
  live, best-effort and at-most-once: only clients connected at that moment receive a frame, nothing
  is redelivered and `Last-Event-ID` is not honoured. `SseEventPublisher.publish(EventEnvelope)`
  routes an event by its own `streamId()`, so it cannot reach the subscribers of another stream.
  `SseEventPublisher.hasSubscribers()` is what the feed asks before it reads, and it never answers
  `false` while a subscriber is registered; a publisher subclass that keeps subscribers of its own
  overrides it under that contract. The feed relies on `EventStore.lastGlobalOffset()` naming a
  head below which no event becomes readable later.
- Only allow-listed OpenTelemetry baggage keys (`streamrune.metadata.baggage-allowlist`; the default
  list is empty) reach event metadata, as plain entries: no baggage key sets a metadata field.
  `LogSanitizer` strips control characters from every value the framework logs or persists as free
  text. The `toString()` of `OutboxEntry`, `DeadLetterQueue.DeadLetterEntry` and
  `DeadLetterQueue.DeadLetterPublishRequest` leaves out the payload, the error text and the other
  fields that can be or quote personal data; that of `SagaDeadLetterEntry`,
  `ProjectionDeadLetterEntry` and `AuditEntry` leaves out the error text.

## Audit

- `AuditCommandInterceptor` writes an `AuditEntry` (`commandId`, `commandType`, `aggregateType`,
  `aggregateId`, `userId`, `occurredAt`, `outcome`, `errorMessage`, `eventCount`, `correlationId`) for
  every command — `SUCCESS`, `FAILURE` or `VETOED` — to an append-only `AuditStore`
  (`PostgresAuditStore`, `audit_log`). Auto-registered in every integration when a `DataSource` is
  present.
- Event audit trail (`streamrune.event-audit-enabled`, default `false`): `EventAuditEntry` per
  persisted event written by `PostgresEventAuditStore` in the append transaction, queried through
  `EventAuditQuery` / `CommandAuditQuery`, and summarised by `ComplianceReportQuery`.
- Paged audit reads (`CommandAuditQuery`, and `EventAuditQuery` on PostgreSQL and SQLite) order by
  `occurredAt` and break every tie by the row id (`audit_log.id`, `event_audit_log.id`); `idx_audit_occurred_at`,
  `idx_event_audit_occurred_at` and `idx_event_audit_stream` end with `id`. The page and its total
  come from one statement, and a page beyond the last reads only the count. An entry appears on
  exactly one page of a window that receives no entry between the reads.
- GDPR actions (forget, reinstate, export) are audited through the same store; `userId` is stored in
  plaintext by design so the trail survives the subject's erasure.

## Framework integrations

Spring Boot 4, Quarkus and Micronaut each auto-configure the same picture from a `DataSource` and a
set of `streamrune.*` properties with the same names on all three (a `Duration` takes the short form
`30s`/`7d` or ISO-8601 `PT30S`/`PT168H` on each; every interval is a `Duration` key without a unit
suffix — `streamrune.polling-interval`, `streamrune.retry-initial-delay`,
`streamrune.dead-letter.retry-interval`, `streamrune.outbox.flush-interval`, … — and a bare number
would be milliseconds to Spring and seconds to Quarkus, so the three refuse a duration without its
unit, zero included — write `0s`. Each refuses to
start on a value it cannot read and on a switch spelled other than `true` or `false`, naming the
property and the value; Spring and Micronaut refuse a duration property written with a `-ms`
suffix, naming the key to set, and Quarkus every name its mapping does not declare — see
[What the integrations refuse](../guide/configuration.md#what-the-integrations-refuse)):

- The storage backend `streamrune.backend` names (`postgres`, the default, or `sqlite`), opened once on the
  `DataSource` and exposed as the `BackendStores` bean, which builds every store the integration
  wires: the event store (through `BackendStores.eventStoreFactory`), a `VirtualThreadCommandBus`
  with the backend's command inbox and audit store, the subscription leadership and the default
  read-model store (named after the backend; `ReadModelStore.DEFAULT` is its alias), saga runners
  with the backend's saga store and saga dead-letter store and a `SagaCompensationRetrySweeper` per
  saga runner. The store beans are declared with their interface types. The application declares
  its optional infrastructure from `BackendStores`: the outbox store, the command dead-letter queue
  (no integration creates one; with one, a `DeadLetterRetryRunner` and its retention sweeper join),
  the snapshot purger. Also: the retention
  sweepers, the outbox poller when `streamrune.outbox.enabled=true`, health, Micrometer metrics
  (`streamrune.metrics.enabled`, `streamrune.metrics.prefix`), the tracing of every area through the
  `OpenTelemetry` bean or the global OpenTelemetry (see below), the query cache, SSE, and the request filter that binds
  `StreamRuneContext` from `X-Trace-Id`, `X-Correlation-Id`, the resolved identity and allow-listed
  baggage.
- `streamrune.saga.forward-fence` (`auto` / `on` / `off`, default `auto`) sets the forward fence of
  every `SagaRunner` bean whose builder named none: `auto` follows
  `streamrune.subscription.single-active-consumer.enabled`, `on` and `off` set it regardless, and
  a runner's own `forwardFence(...)` wins. The boolean spellings (`true`/`false`, `yes`/`no`, …)
  read as `on`/`off`, so an unquoted YAML `on` works; an unknown value fails startup.
- `streamrune.saga.parallelism` (1 to 64, default 4) sets the parallelism of every `SagaRunner` bean
  whose builder named none, and `streamrune.saga.subscriptions.<name>.parallelism` that of the
  runner bound to the subscription of that name, over the builder. A value that is not a whole number
  from 1 to 64 fails startup, and so do a key under `streamrune.saga.subscriptions.` that is not
  `<name>.parallelism` and a name no saga runner is bound to, also without saga runners; the
  refusal lists the bound names. Spring writes in brackets a name with a character it would drop
  (`[orders/v2]`; a dotted name reads the same as `[orders.v2]` or `orders.v2`) and two names of one
  property source that differ only in case, `-` or `_` (`[Orders]`, `[orders]`), Quarkus writes a
  dotted name quoted (`"orders.v2"`) or unquoted, Micronaut unbracketed as it is; Spring and
  Micronaut refuse two written names they read as one property, naming both keys. An environment
  variable yields a lower-case name with `_` read as `.`, so a variable for a hyphenated name names
  another subscription and is refused; such a name is set in the file or as a system property. Once the application has built its saga subscriptions (Quarkus: an observer at
  the default priority or lower; Micronaut: an order below `Ordered.LOWEST_PRECEDENCE`), each
  integration logs one INFO line per runner with its parallelism, the property that decided it and
  its connection budget. It refuses the start when the aggregate lock shares the application's pool
  and `stepsInFlightAtMost × applicationPoolConnectionsPerLock()` reaches the pool's maximum size,
  naming the ways out in this order: give the locker a pool of its own
  (`PgAdvisoryLocker.withDedicatedPool`), raise the pool, or lower `streamrune.saga.parallelism`. It
  logs a WARN when the steps' budget exceeds half the pool. The pool's size is read from HikariCP and,
  on Quarkus, from Agroal; a pool whose size cannot be read is neither refused nor warned about.
- `streamrune.subscription.single-active-consumer.enabled` has one meaning on all three
  integrations: the condition that creates the `LeaseBasedLeadership` bean and the forward fence's
  `auto` both read it through `SingleActiveConsumerSetting` (`streamrune-integration-api`), which
  accepts `true`/`false`, `on`/`off`, `yes`/`no`, `y`/`n`, `t`/`f` and `1`/`0`, case-insensitive. An
  unknown value fails startup with a message naming the property and the value.
- Two `SubscriptionLeadership` beans with none marked the default (`@Primary` on Spring and
  Micronaut, `@Alternative` with a `@Priority` on Quarkus) fail startup on all three integrations.
  Spring and Quarkus name both bean classes; Micronaut's
  container refuses the non-unique bean.
- The request filters (`ScopedValueFilter`, `StreamRuneRequestFilter`, `StreamRuneContextFilter`)
  answer a request whose correlation id, trace id or user id `RequestContext.fromRequest` refuses —
  a value longer than 255 characters, a control character, or a correlation id that starts with
  the reserved `streamrune:` prefix (`IdConstraints.RESERVED_PREFIX`, `IdConstraints.isReserved`) —
  with the same answer on the three integrations: status `400 Bad Request`, content type
  `text/plain;charset=UTF-8` and the body `RequestIdentityPolicy.REFUSED_REQUEST_CONTEXT`, before
  any controller, resource method or command runs. The Spring filter writes it without an error
  dispatch, so error pages and a security rule for the error path take no part. Every other
  correlation id is kept exactly as sent; of an `X-Correlation-Id` or `X-Trace-Id` header sent more
  than once the first value is the header on the three integrations. The correlation, trace and
  baggage headers are caller-supplied in every identity mode, the trusted-gateway mode included;
  nothing may be addressed, authorized or deduplicated by them. An authenticated principal the
  request edge refuses is logged at `WARN` once per reason (its length, a control character).
- Deciders are registered as `DeciderRegistration` beans carrying their aggregate type;
  `@ProjectionConfig` beans are discovered into a `MultiProjectionRunner` (`CONTINUOUS`), a
  `ScheduledProjectionRunner` (`SCHEDULED`) and the `InlineProjectionInterceptor` (`INLINE`) while
  `streamrune.projections.auto-discovery.enabled` is `true` (the default). A runner, sweeper or retry
  runner bean you define replaces the framework's, and you own its lifecycle.
- A runner's processor is chosen by declared need, never by the presence of a `DataSource` or a bean:
  a runner gets the single `AtomicBatchProcessor` bean when one of its registrations declares a
  transactional mode or when leadership must fence, fails to start when it needs one and none (or
  more than one) exists, and otherwise runs on `nonAtomicAtLeastOnce()`.
- Crypto engines bind through `streamrune.crypto.<filesystem|postgres|sqlite|vault|aws>.enabled`
  and their keys; the Vault and AWS KMS engines get a `JdbcForgottenSubjectStore` on the application
  `DataSource`, and the PostgreSQL, SQLite, filesystem and AWS KMS engines the integration's
  `StreamRuneMetrics` bean.
- Startup validators, all fail-closed: `StreamRuneConfigValidator` (durations),
  `SagaRetentionValidator`, `SagaStateCryptoValidator`, `StreamRuneAuthorizationValidator`,
  `StreamRuneCommandNamesValidator` (the command names every command bus stores),
  `StreamRuneRequestIdentityValidator`, the `@Encrypted`-without-engine check, and the JVM check
  (`GraalJitGuard`, see Operations; `streamrune.jvm.allow-graal-jit`).
  `CommandValidationStartupCheck` refuses the start for the Jakarta constraints of a registered
  command that nothing would check, as far as it can read them: no Bean Validation provider on
  Spring Boot and Quarkus; on Quarkus, constraints the command validation interceptor's validator
  does not know (`quarkus-hibernate-validator` knows only the classes in Quarkus' index, and the
  refusal names the remedy for the command's module and its supertypes'); on Micronaut, no bean
  introspection, a constraint or cascade on a type argument, or one inherited from an interface,
  compiled without `micronaut-validation-processor`, or a constrained field the introspection
  exposes as no property. It inspects registered command types and
  the permitted subtypes of sealed ones, on Spring Boot and Quarkus logs a `WARN` naming an
  interface or abstract class that
  is not sealed, whose subtypes it cannot see, and in a native image reads only the members
  registered for reflection. The validator the
  integrations share, `SagaRetentionValidator`, and `GraalJitGuard` are
  `@Internal`: the names a refused startup prints, not API. The command bus and the event store take
  one `CommandInbox` bean, and the backend refuses an inbox it cannot write in the append
  transaction (see the outbox section), so no separate inbox-wiring validator exists. A startup banner
  (`streamrune.startup-log`) reports the active configuration; its projection count covers the
  `@ProjectionConfig` projections the integration runs, not a disabled one or one of a mode whose
  runner or inline interceptor the application declares itself (the
  [configuration reference](../guide/configuration.md) states the rule).
- Health: Spring Boot Actuator `streamRune` (`StreamRuneHealthIndicator`), Quarkus `@Readiness`
  `streamrune` (`StreamRuneHealthCheck`, always listed in `/q/health/ready`), Micronaut `streamrune`
  (`StreamRuneHealthIndicator`): `DOWN` when the database refuses a connection, when any subscription
  is `DOWN`, or when a started background relay's thread died; `subscription.<name>` and
  `relay.<component>` details (`relay.crypto-forget-listen` where a cached crypto engine listens on
  the PostgreSQL forget channel, `relay.crypto-plaintext-cache` for the cache it evicts). Each `subscription.<name>` detail carries the subscription's lease
  `role` (`UNGATED`, `LEADING`, `STANDBY` or `NOT_REPORTED`) beside its `state`, `lag`, `errorCount`
  and `status`. At startup each integration logs one WARN per `SagaRunner` that carries no lease
  while the application has a real `SubscriptionLeadership` bean: its saga type is delivered on every
  replica.
- **Spring Boot**: `StreamRuneAutoConfiguration`, `StreamRuneProperties` (immutable records bound
  through their constructors), `@StreamRuneComponent` stereotype, `StreamRuneFailureAnalyzer`,
  `SmartLifecycle` runners, `streamrune.validation-enabled` (Jakarta Validation interceptor, default
  `true`), the starter. The SSE endpoint completes every open stream on shutdown, before the web
  server's graceful-shutdown drain. `StreamRuneRuntimeHints` exposes `registerDomainPackages(...)` /
  `registerSerializableTypes(...)` for native-image reflection.
- **Quarkus**: `StreamRuneProducers` (CDI), `ProjectionProducer`, `StreamRuneLifecycle`,
  `@ConfigMapping` properties, JAX-RS request filter, `StreamRuneReflectionConfig`, HikariCP
  reachability metadata. Application `CommandInterceptor` beans join the framework's chain; an
  application bean of a framework interceptor's type replaces that interceptor in its slot (also when
  it is normal-scoped); every interceptor survives build-time removal of unused beans. Crypto backend
  and SSE/query-cache selection are build-time properties (`@IfBuildProperty`). Every normal-scoped
  bean class of the module has a constructor Arc can proxy (a non-private no-argument one beside
  the `@Inject` one, and no final method), and every bean class has public observer and disposer
  methods. Quarkus REST creates the request filter during static initialization; the filter reads
  `streamrune.metadata.baggage-allowlist`, the `RequestIdentityPolicy` and the `UserRoleResolver`
  from the runtime configuration when the first request arrives, so in a native image
  `streamrune.security.trust-user-id-header` is the running application's setting, not the build's.
  The configuration mapping declares the `streamrune.projections.` keys, so they are accepted in
  `application.properties` and as system properties; while auto-discovery is on, a
  `<name>.enabled` or `<name>.error-strategy` key whose name no `@ProjectionConfig` projection of the
  running application has fails the start. The crypto cache expiries
  `streamrune.crypto.cache.expire-after-write` and
  `streamrune.crypto.aws.data-key-cache.expire-after-write` bind as `Duration`s with a default of
  `PT5M`, and `streamrune.crypto.cache.expire-after-access` as an optional one; an empty
  `expire-after-write=` is a binding error. A Server-Sent Events client that closes its connection is
  logged at `DEBUG` by `org.streamrune.quarkus.SseController`: Quarkus REST's `ERROR` line for the
  closed connection (`ClosedChannelException` or Vert.x's equivalent) is filtered on Quarkus REST's publisher logger, so the filter applies to
  every streaming endpoint of the application; any other failure of a frame keeps its `ERROR` line.
- **Micronaut**: `StreamRuneMicronautModule`, `ProjectionFactory`, `StreamRuneLifecycle`,
  `StreamRuneContextFilter` with `StreamRuneContextHelper`, `BeanValidationInterceptor` with Micronaut's
  compile-time validator (`@Introspected` commands), `configuration-metadata.json`, `reflect-config.json`.
- **GraalVM native image** (measured on GraalVM CE 25.0.1): each integration ships reachability
  metadata for the framework's own types. The application registers its own events, state records and
  nested value objects, and lists every sealed command/event root and nested sealed level as a
  `{"type": "…"}` entry in its own `reachability-metadata.json` (on Spring, `registerDomainPackages`
  covers it). A sealed type the image reports with no permitted subclasses is refused at startup.
  Schema auto-initialization needs no native-image setting in the application: the Quarkus and
  Micronaut integrations ship reachability metadata for what Flyway reaches by name at run time
  (Quarkus: the plugin service file, every plugin it names, the copied configuration extensions'
  fields, the SLF4J log creator, and run-time initialization of `InsertRowLock`; Micronaut: the
  copied configuration extensions and the SLF4J log creator), and a Spring Boot build takes it from
  the GraalVM reachability-metadata repository.
  Micronaut images need `-H:+SharedArenaSupport`. Every jar is compiled with `-parameters`.

## Observability

- Micrometer metrics through `MicrometerStreamRuneMetrics` (prefix `streamrune` by default), every meter
  named from `org.streamrune.core.metrics.MetricNames`, one label set per metric name (`unknown` where a
  call site has no value):
  - commands: `commands.dispatched`, `commands.succeeded`, `commands.failed`, `commands.duration`,
    `commands.retried`, `commands.short.circuited`, `commands.async.rejected`, `commands.in_flight`,
    `locks.wait`
  - events and snapshots: `events.appended`, `events.replayed`, `events.duration`,
    `events.append.permit.wait`, `events.append.retries{reason}`, `events.append.batch.size`,
    `events.append.batch.deferred`, `events.append.batch.redecided`, `events.append.batch.split`,
    `events.append.outcome.unknown`,
    `snapshots.created`, `snapshots.loaded`, `snapshots.refused`, `snapshots.discarded{reason}`
  - command DLQ and inbox: `dlq.published`, `dlq.exhausted`, `dlq.pending`, `dlq.awaiting_operator`,
    `dlq.stale_replay_blocked`, `dlq.reader_behind`, `dlq.unknown_command_type`, `dlq.swept_rows`,
    `dlq.retry.consecutive_failures`, `inbox.replay_hits`, `inbox.swept_rows`
  - projections and subscriptions: `projections.processed`, `projections.failed`,
    `projections.dead_lettered`, `projections.dead_letter_backlog`, `projections.duration`,
    `projections.delivery_mode`, `subscriptions.events.received`, `subscriptions.delivery.latency`,
    `subscriptions.lag`, `subscriptions.listener.reconnects`
  - queries: `queries.dispatched`, `queries.duration`, `queries.cache.hits`, `queries.cache.misses`
  - tracing: `tracing.failures{operation}`
  - sagas (tagged `saga.type`): `saga.quarantined`, `saga.faulted`, `saga.skipped_while_faulted`,
    `saga.event_held{hold.reason}`, `saga.replay_deferred`, `saga.compensation{outcome}`,
    `saga.compensation_retries`, `saga.cas_conflicts`, `saga.compensation_under_forward_step`,
    `saga.forward_commands_fenced`, `saga.delivery_retried`,
    `saga.compensating`, `saga.timed_out`, `saga.timeout_claims_deferred`, `saga.faulted_backlog`, `saga.faulted_rows`, `saga.replayed{outcome}`,
    `saga.forced_stale_resume`, `saga.resume_faulted{outcome}`, `saga.compensate_faulted`,
    `saga.dead_letters_swept`, `saga.steps.in_flight`, `saga.page.pending`,
    `saga.page.effective_parallelism`, `saga.page.failed`
  - outbox: `outbox.pending`, `outbox.in_flight`, `outbox.in_flight_horizon_violation`,
    `outbox.delivery_failed`, `outbox.blocked_aggregates`, `outbox.blockage_age_seconds`,
    `outbox.skipped`, `outbox.skipped_swept`, `outbox.replayed`, `outbox.swept_rows`,
    `outbox.relay.consecutive_failures`
  - crypto and GDPR: `crypto.subject_redacted`, `crypto.keystore_systemic_failure`,
    `crypto.encrypt_self_check_failed`, `crypto.decrypt_retried{outcome}`,
    `gdpr.purge_failed{purger}`
- OpenTelemetry spans, names and attribute keys defined in `org.streamrune.core.tracing.TraceAttributes`
  (plain strings, no OpenTelemetry type, so a store module of your own emits the standard spans
  without `opentelemetry-api`): `command/{CommandType}`, `subscription/{name}/deliver`,
  `projection/{name}/process`, `eventstore/append` (→ `append/serialize`), `eventstore/load`
  (→ `load/deserialize`, `snapshot/load`), `eventstore/snapshot/save`, `eventstore/read`,
  `lock/acquire`, `outbox/relay`, `outbox/publish` and `saga/{type}/step`, `/compensate`,
  `/timeout`. Attributes are `streamrune.`-prefixed; ids pass `LogSanitizer.sanitizeForTrace` (cut
  at 256 characters followed by `...`). Expected outcomes are attributes, not errors
  (`streamrune.append.outcome` `APPENDED`/`CONFLICT`/`DUPLICATE`/`FENCED`, a lock `TIMEOUT`, a saga
  step `DEFERRED`, a command its domain rejected: `streamrune.command.rejection.type`, no error
  status, a saga forward command the fence refused: `streamrune.command.outcome` `FENCED`), background work with nothing to do emits no span, a consumer's poll is one trace (the
  `eventstore/read` span starts only under a current span), and a recorded error carries the
  exception's type and its own message, sanitized and cut at 256 characters, never the messages of
  its causes. A subscription's delivery span clears the baggage while its listener runs. An
  `executeAsync` command continues the caller's trace (`StreamRuneTracing.propagating`).
- Tracing goes through the `org.streamrune.core.tracing.StreamRuneTracing` seam, `NOOP` by default,
  which takes no `null` (`SpanLink.NONE`, `SpanBaggage.KEEP`, `SpanAttributes.empty()`).
  `OpenTelemetryTracing.of(OpenTelemetry, TracingSettings)` is the only method that takes an
  `OpenTelemetry`; `TracingSettings` switches tracing off as a whole or per area, and the builders
  of the command bus, the event store, the lockers (`traced(...)`), the subscriptions, the
  projection runners, the outbox poller, the saga runners and `StreamRune` take it through
  `tracing(...)`. With OpenTelemetry present and the sampler dropping a trace, each span still
  costs about 0.2 µs; switching its area off removes that.
- The integrations wire the tracing themselves: a `StreamRuneTracing` bean built from the
  application's `OpenTelemetry` bean, or, without one, from `GlobalOpenTelemetry` (so the
  OpenTelemetry Java agent works out of the box), `NOOP` when neither exists or when the SDK is
  switched off by its own settings (`otel.sdk.disabled=true`, `management.opentelemetry.enabled=false`,
  `quarkus.otel.sdk.disabled=true`, …); an application's own
  `StreamRuneTracing` bean wins. Every component an integration builds takes it, and the command bus
  adds the command interceptor itself, never twice. `streamrune.tracing.enabled` and
  `streamrune.tracing.<area>.enabled` (`command`, `subscription`, `projection`, `event-store`,
  `lock`, `outbox`, `saga`; all `true` by default) switch tracing off as a whole or per area. Saga
  and timeout runners, subscriptions, buses and projection runners an application builds itself
  take the bean on their builders. Spring and Micronaut start without `opentelemetry-api`.
- The command bus writes the span of each command into `EventMetadata.spanContext`, from its own
  command span, never from a StreamRune header, the request context or baggage (`traceId` is the
  caller's `X-Trace-Id`, correlation data only); its trace id is the request's, which a
  `traceparent` header chooses; the subscription,
  saga step and outbox publish spans link to it. An `OutboxEntry` carries the command's link in
  `traceLink()` (columns `trace_id`, `span_id` of `outbox_events`). A malformed stored span context
  reads as no link, and `SpanLink.NONE` is left out of JSON.
- The optional collaborators of every builder and constructor take no `null`: `metrics(...)`,
  `tracing(...)`, `leadership(...)`, `healthContributor(...)` and `upcasters(...)` default to
  `StreamRuneMetrics.NOOP`, `StreamRuneTracing.NOOP`, `SubscriptionLeadership.NOOP`,
  `SubscriptionHealthContributor.NOOP` and no upcasters, and a `null` argument throws
  `NullPointerException` (`<name> is required`). The integrations pass the `NOOP` value when a bean
  is absent. `EventMetadata` has no `spanId`; a stored `spanId` key is ignored on read.
- Every production log line goes through SLF4J; bring the binding of your choice.
- The dedicated advisory-lock pool reports HikariCP's `hikaricp.connections.*` meters, tagged with
  its pool name `streamrune-advisory-lock`, when `PgAdvisoryLocker.withDedicatedPool` is given a
  `MetricsTrackerFactory`.
- `BackgroundRelayHealthContributor` for every background relay; a per-cycle aggregated WARN for
  transport and in-flight outbox outages.

## Operations

- Supported JVMs: JDK 25 without the Graal JIT. On JDK 25 the Graal JIT is not reliable with
  StreamRune and is not supported; the check (`org.streamrune.runtime.GraalJitGuard`, `@Internal`), run by
  `VirtualThreadCommandBus.Builder.build()` and when an integration starts, refuses to start on a JVM
  that runs it — and on a later JDK release with it, as not verified — with an
  `IllegalStateException` that names the flags. The check accepts a JVM only when it reads its JVMCI
  compiler as off (`UseJVMCICompiler=false`) or finds none; run GraalVM with
  `-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler`, the documented way to turn it off, which
  every JDK 25 HotSpot build we ran accepts. JVMs whose JIT is C2 (Temurin, Zulu) and native images
  were unaffected in our runs. The check reads the JVM's options through the module
  `jdk.management`: a runtime without it that identifies as GraalVM is refused even with the JVMCI
  compiler off (add the module, or set the opt-out once the compiler is off), and one that does not
  identify as GraalVM starts with a `WARN` line. `streamrune.jvm.allow-graal-jit=true` (default
  `false`) starts anyway, at the application's own risk, with one `ERROR` line: a configuration key
  of the three integrations, the system property of that name for a runtime built by hand, or
  `VirtualThreadCommandBus.Builder.allowGraalJit(true)`. Code that builds no command bus (a runtime
  with only a query bus, subscriptions or projections; tests on `InMemoryCommandBus` or
  `SagaFixture`) is not checked. See the production guide's
  [Supported JVMs](../guide/production.md#supported-jvms).
- Never add `classpath:db/streamrune-migration`, `classpath:db/crypto-migration` or
  `classpath:db/readmodel-migration` to your own `flyway.locations`; apply them out of band with
  `baseline-on-migrate=true`, `baseline-version=0` when the runtime role has DML-only grants
  (`streamrune.event-store.schema.auto-initialize=false` and
  `streamrune.read-model.schema.auto-initialize=false`).
- Least privilege: `SELECT`, `INSERT`, `UPDATE`, `DELETE` on StreamRune tables, `USAGE` on their
  sequences (and on the schema, unless it is `public`), the read-model `<name>_view` tables created
  ahead of time by the migration role (`JdbcProjectionRepository.createTableSql`) and `EXECUTE` on
  `streamrune_raise(text, text, text)` and `streamrune_take_offsets(integer)` (PostgreSQL grants it
  to `PUBLIC` by default); `DELETE` is required by the retention sweepers, the discard/purge paths
  and crypto key deletion.
  Revoke `DELETE` only on `event_stream` and `audit_log` if immutability must be enforced by the
  database.
- Duration properties: a window or interval that can be switched off treats zero and negative as
  "off" (retention windows); a wait treats zero as "do not wait" and rejects negative
  (`streamrune.lock-timeout`); a period with no meaningful "off" rejects both (lease TTL, sweep
  intervals). A positive value below one millisecond is rejected wherever zero is a sentinel, and
  for the projection subscriptions' `streamrune.polling-interval` and `streamrune.polling-jitter`,
  which are slept in whole milliseconds.
- Background relays stop cleanly: `OutboxPoller`, `SagaTimeoutRunner`, `SagaCompensationRetrySweeper`
  and `DeadLetterRetryRunner` are `AutoCloseable`, and `close()` interrupts the poll thread, waits
  a bounded time for it, resets the started guard so `start()` may run again, and serves one caller
  at a time. A poll thread still running after the wait keeps its component started and is logged:
  `start()` is refused while it runs, and a later `close()` interrupts and joins it again.
- Connection-pooling proxies: leadership, fencing and correctness hold under any PgBouncer mode;
  LISTEN/NOTIFY needs a session-stable connection — under transaction pooling use
  `SubscriptionConfig.pollingOnly(...)`, allow server-side prepared statements (PgBouncer 1.21+ with
  `max_prepared_statements` > 0, or `prepareThreshold=0`), set session parameters with `ALTER ROLE` /
  `ALTER DATABASE` instead of a pool's init SQL, and run schema migration over a direct connection.
- Runbooks in `docs/guide/production.md`: faulted sagas, incomplete GDPR erasures, projection dead
  letters, outbox `FAILED` entries, multi-replica deployment and write capacity, offset reset /
  rebuild, switching a projection's delivery mode, backup, restore and disaster recovery (erased
  subjects must stay erased — re-apply `deleteKey` from an external erasure record before taking
  traffic), supported JVMs, a security checklist.

## Testing support — `streamrune-test`

- `InMemoryEventStore`: thread-safe, mirrors `PostgresEventStore`'s observable semantics — strict
  optimistic locking, serialized global ordering, snapshots with schema versions (`withMigrations(...)`),
  upcasting on read (`withUpcasters(...)`); like `PostgresEventStore` it stores JSON and reads it
  back through an `EventTypeRegistry` (`new InMemoryEventStore(typeRegistry, cryptoEngine)`), so
  `@Encrypted` fields, crypto-shredding and type registration are exercised in every unit test.
  Also like `PostgresEventStore`, it refuses a registry with an `@Encrypted` type and no crypto
  engine when it is built (`IllegalStateException`; a registry that does not list its types
  with `registeredTypes()` is refused with that method's `UnsupportedOperationException`). A custom
  store applies the same rule with `EncryptedTypeGuard.check(registry, engine)`. `InMemoryEventStoreFactory` for DI.

- Fixtures: `DeciderFixture` (`given(...)` / `when(...)` / `expectEvents`, `expectNoEvents`,
  `expectException`, `expectFailedWith`, `expectState`, `expectStateMatches`, `expectProduced`),
  `EventStoreFixture`, `ProjectionFixture`, `MutableClock`, `SagaEnvelopes` (metadata and envelopes
  of saga-caused events for unit tests: `causedBy` for the reply to a saga's own command at hop 0,
  `continuationOf(cause, streamId, event)` for the event of a command dispatched inside
  `StreamRuneContext.continuing(cause)` — one hop further, with a causation id — and `causedBy` with
  a hop for a chain of them).
- In-memory doubles: `InMemoryCommandBus` (registers with an aggregate type, runs `guard` before
  `decide`), `InMemoryQueryBus`, `InMemoryCommandInbox`, `InMemoryDeadLetterQueue`,
  `InMemoryCryptoEngine` (tests only), `InMemoryEventSubscription` (delivers on the appending
  thread, outside that thread's request context, saga flag and dispatch cause, so a listener's
  command is never taken for a saga dispatch; an append from another thread during a delivery
  returns at once and that delivery delivers its event, in offset order, on its own thread),
  `InMemoryOutboxStore`,
  `InMemoryOffsetStore`, `InMemoryProjectionRepository` (a fencing-capable processor and its own offset
  store, for `TRANSACTIONAL_LOCAL` unit tests without Docker), `InMemoryProjectionDeadLetterStore`,
  `InMemorySagaStore`, `InMemorySagaDeadLetterStore`.
- Fault injection: `FaultInjectingEventStore`, `FaultInjectingSagaStore`, `FaultInjectingSagaDeadLetterStore`,
  `FaultInjectingDeadLetterQueue`, `FaultInjectingOffsetStore`, `FaultInjectingProjectionDeadLetterStore`,
  `FaultInjectingOutboxStore` and `FaultInjectingCommandBus` forward every method of their port to a
  delegate, the default methods included (the bus both `execute` methods, with the same command
  instance and key, on the calling thread), and consult a `FaultSchedule`: `failOnce`, `failAt` and
  `failAlways` throw before the delegate runs, `crashAfter` lets it write and then throws,
  `throwing(...)` names the failure (`InjectedFaultException` by default), and every call is
  counted.
- Recording doubles: `RecordingStreamRuneMetrics` records every metrics call under its `MetricNames`
  meter with its tags and amount (`count`, `total`, `lastGauge`, `assertIncremented`);
  `ScriptedSubscriptionLeadership` is a lease the test grants, denies and revokes (`granting()`
  starts granting, the constructor denying).
- `SagaFixture`: a saga's runner over in-memory stores, a bus that records the commands it dispatches
  and a `MutableClock`; steps (`given`, `when`, `replyingTo`, `redeliver`, `runTimeouts`) and
  expectations (`expectCommands`, `expectState`, `expectStatus`, `expectCompensating`,
  `expectCompleted`, `expectDeadLettered`). `streamrune-test` depends on `streamrune-runtime` for it,
  and `SagaTimeoutRunner.pollOnce()` runs one poll on the caller's thread. The fixture's runner
  steps one saga at a time (parallelism 1, against the production default of 4), so a test's
  commands come in page order; `.parallelism(n)` in the runner customizer runs the sagas of a page
  in parallel, and the commands of different sagas then have no order between them.
- `EventStreamFixtures`: the events of an `InMemoryEventStore` written to a JSON file (each payload
  as the store's own mapper writes it, `@Encrypted` fields in the clear), read back and appended to
  a fresh `InMemoryEventStore`, which resolves and upcasts each payload as it reads its own.
- Clock seams: `OutboxPoller`, `ContinuousProjectionRunner`, `ScheduledProjectionRunner`,
  `MultiProjectionRunner`, `PollingEventSubscription`, `StreamEventSubscription` and `StreamRune`
  take `clock(Clock)`; with one, the timestamps they record and the durations they measure come
  from it (without one, the system clock and `System.nanoTime()`; a system clock such as
  `Clock.systemUTC()` stamps and leaves the durations on `System.nanoTime()`).
- Contract suites a custom store can extend: `EventStoreContract`, `CommandInboxContract`,
  `OffsetStoreContract`, `SagaStoreContract`, `SagaDeadLetterStoreContract`, `OutboxStoreContract`,
  `SagaForwardFenceContract`, `AtomicBatchProcessorContract`; and `CommandBusProvenanceContract` for a
  custom `CommandBus`: the saga origin and the causation id come from the bound dispatch cause and
  from nowhere else; a command executed inside `StreamRuneContext.continuing` stores what that
  helper binds; with an origin bound the stored correlation id is the origin's reserved one; a
  dispatch bound to a reserved correlation id that is not the bound origin's is refused with
  `ReservedCorrelationIdException` and stores nothing; a task wrapped inside a saga dispatch is not
  refused on another thread; a context bound to `null` is no context (the command executes with no
  user and a correlation id of the bus's own). A
  hand-written `CommandBus` test double is such a bus: it makes the reserved-id check only when it
  calls `StreamRuneContext.requireNoForeignReservedCorrelationId()`, and `InMemoryCommandBus` does.
- Every PostgreSQL-backed suite of the framework runs on PostgreSQL 18 in the default build and on 17
  in a second CI job (Testcontainers).

## Guarantees

Each statement below is a property of the shipped code and holds under the stated conditions.

1. **Per-stream optimistic concurrency.** `append(streamId, events, expectedVersion)` succeeds only
   when `expectedVersion` is the stream's current version; otherwise it throws
   `OptimisticLockException` and appends nothing. The database enforces it with a unique constraint on
   `(aggregate_type, aggregate_id, version)`.
2. **Gap-free, commit-ordered global offsets.** Within one event store, a committed `GlobalOffset` N
   implies every offset below N is committed; a rolled-back append releases its reservation.
3. **Streams of different aggregate types never mix.** Two aggregate types that use the same id value
   have separate streams, versions, locks, snapshots, idempotency bindings and outbox heads.
4. **Events are immutable.** The framework never updates or deletes a row of `event_stream`;
   corrections are new events. Crypto-shredding changes what a field decrypts to, not the stored bytes.
5. **A keyed command executes at most once per key.** The idempotency key is committed in the same
   transaction as the events it produced; every later execution under the key, including one that
   overlaps the original, returns the recorded result with `idempotentReplay() == true` and runs no
   handler. A key presented with another command type or another stream is refused. Holds for the
   retention window of `streamrune.inbox.retention-max-age`.
6. **Business rejections are terminal, never retried, never dead-lettered.** `DomainException` (with
   `ValidationException` and `AuthorizationException`), `IllegalArgumentException` and any failure
   with a `SubjectForgottenException` in its cause chain propagate to the caller, reach no
   `DeadLetterQueue` and do not count toward the circuit breaker.
7. **Outbox atomicity and order.** Entries produced by `OutboxEventMapper` for an append commit or
   roll back with that append's events. On a `STRICT_PER_AGGREGATE` channel, entries of one stream
   written by `append` are delivered in `seq` (commit) order, at most one in flight per stream — a
   database-level invariant — and a terminal `FAILED` entry blocks its stream until an operator
   replays or skips it. The framework never deletes a `FAILED` row. Delivery is at-least-once;
   receivers deduplicate on the entry id.
8. **A transport outage never terminal-fails the backlog.** Only a per-entry rejection
   (`OutboxPublisher.classifyFailure` → `ENTRY`) burns a retry attempt; an unclassified failure
   defaults to transport.
9. **Single-active-consumer with fencing.** Under `LeaseBasedLeadership` at most one replica holds a
   name's lease at a time; a standby takes over at most one lease TTL after the leader stops renewing;
   with a fencing `AtomicBatchProcessor` (`JdbcProjectionRepository`) a checkpoint commit from a
   superseded epoch is rejected by the database before any read-model row is written. A configuration
   that pairs real leadership with a processor that cannot fence does not start.
10. **A transactional projection's read-model write and its checkpoint commit together.** A
    `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` registration that passes the startup check has its
    batch's writes through the handed repository and its checkpoint in one transaction; a crash before
    the commit rolls both back and the batch is redelivered; an overlapping, non-advancing or
    superseded-epoch batch is rejected before any write. `AT_LEAST_ONCE_IDEMPOTENT` is at-least-once.
    No mode makes an external effect inside `process` exactly-once.
11. **Saga dispatch is effectively-once per episode.** Every saga-issued command carries a
    deterministic idempotency key; redeliveries, crash-resumes and timeout or sweeper re-drives of the
    same episode dedup in the command inbox. Compensation is claimed (`COMPENSATING`, compare-and-swap)
    before any undo command is dispatched. Holds while the episode's keys are within the inbox
    retention window; the key-age guards refuse or fault an older episode instead of re-executing it.
12. **Poison never blocks the stream and never loses an event.** An orchestrator exception quarantines
    the triggering event's metadata, faults the saga and lets the batch continue; a held or quarantined
    event is kept until it is replayed or an operator discards it, and retention never prunes a
    recovery handle.
13. **Erasure is terminal on every backend.** After `deleteKey(subjectId)` returns, `encrypt` for that
    subject throws `SubjectForgottenException` and pre-erasure ciphertext reads as `[REDACTED]`;
    `reinstate` is the only, per-subject, way back.
14. **No `@Encrypted` field is persisted in plaintext by the framework's own serializers.** A
    registered `@Encrypted` type without a `CryptoEngine` fails startup; every Jackson shape that would
    bypass the encrypting writer fails closed at write time (see the known limitations of the
    `1.0.0` entry in the [CHANGELOG](../../CHANGELOG.md) for the one unguarded case).
15. **Request identity fails closed.** A client-supplied `X-User-Id` is an identity only with
    `streamrune.security.trust-user-id-header=true`; command authorization configured in anonymous
    mode is refused at startup; a role-annotated command on a bus without the annotation interceptor
    is refused when the bus is built.
16. **The schema is validated before traffic.** With validation on, a missing table or column, a
    missing lane row or one the role cannot lock, a `streamrune_raise` or `streamrune_take_offsets`
    function that is missing, not of the baseline's declaration or not executable, a checkpoint
    above the highest stored offset, or a schema-history version behind this build
    stops startup; an unsupported PostgreSQL version stops startup before any migration runs.
17. **Dead-letter replays never re-execute redacted commands.** A command dead-letter entry whose
    `@Encrypted` fields read `[REDACTED]`, or that cannot be checked, records a failed attempt and is
    never dispatched; a metadata-only entry is never dispatched.
