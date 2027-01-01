# Production Deployment Guide

Most of this guide concerns PostgreSQL. An application on the SQLite backend
(`streamrune.backend=sqlite`) reads [SQLite setup](#sqlite-setup) below and the
[SQLite guide](sqlite.md); the metrics, tracing and health sections and the runbooks apply to it as
well, except where they name a PostgreSQL feature (leases, `LISTEN`, a PostgreSQL table query).

## PostgreSQL setup

StreamRune requires **PostgreSQL 17 or newer**. Every PostgreSQL-backed test suite of the default build runs against PostgreSQL 18 (the `postgres:18-alpine` Testcontainers image) and again against PostgreSQL 17 (`postgres:17-alpine`) in the `postgres-17` CI job (the `@Tag("broker")` end-to-end suite, run by its own workflow, only on 18); no older server is tested, so none is supported.

The runtime enforces it: `PostgresEventStoreFactory.create()` — the entry point the Spring, Quarkus and Micronaut integrations all build their event store through — reads the server version before it migrates anything and throws `UnsupportedServerVersionException` below 17 (`StreamRune requires PostgreSQL 17 or newer`), and so do the plain-Java entry points the QUICKSTART uses: `PostgresEventStoreFactory.initializeSchema()` before its first migration and the static `PostgresEventStore.create(...)` before it builds the store. An unsupported server is therefore never written to through any of them. `autoInitializeSchema(false)` and `validateSchema(false)` do not switch the check off; they govern the schema, not the product. If you build stores straight from a `DataSource` any other way (`PostgresEventStore.builder()`, the saga store, the projection repository), call `PostgresServerVersion.requireSupported(dataSource)` once at startup.

**One pool: your application's.** The event store and every other StreamRune store borrow their connections from the application's `DataSource` exactly as it is given — the Spring Boot HikariCP pool, the Quarkus Agroal pool, the Micronaut pool, or the one you pass to `PostgresEventStoreFactory` yourself. StreamRune builds no pool of its own around it and changes none of its settings (auto-commit, prepared-statement threshold, timeouts), so the size you configure below is the whole budget for commands, projections, the outbox relay, saga sweepers and leadership renewals alike. Appends use at most `streamrune.event-store.max-concurrent-appends` of its connections at a time (default `4`) and the `NOTIFY` after them one more, per event store; an append whose idempotency key is already claimed also reads the recorded result, on a connection outside that limit and after it has given its own back. The pool should have that number plus one, plus what everything else needs, the replays of repeated commands included. A smaller pool works, with fewer appends in flight. In [group-commit mode](#group-commit-opt-in) the limit does not apply: the store's batcher holds one connection at a time, borrowed for each batch on its own thread, so the appends of an event store need two connections (the batcher's and the `NOTIFY`'s) plus those replays. The only connections opened outside that pool are the single-connection `LISTEN` pool of the integrations' append signal (`streamrune-events-listen`, one per instance, see [Push delivery](#push-delivery-listennotify); none with `streamrune.subscription.listen-notify.enabled=false`), the dedicated `LISTEN` connection of each `HybridEventSubscription` you build yourself (described under [Subscription resilience configuration](#subscription-resilience-configuration)), the single-connection `LISTEN` pool of the crypto-shredding forget signal (`PostgresCryptoForgetSignal`) when you use it, and `PgAdvisoryLocker.withDedicatedPool(...)` when you opt into it. A `HybridEventSubscription` opens its own `LISTEN` connection only when the pool is a `HikariDataSource`; on any other pool — Agroal on Quarkus, or a proxy around a HikariCP pool — each such subscription keeps one of the pool's own connections for its `LISTEN` for as long as it runs, so add one connection per subscription to the pool size. The append signal reads the settings of more kinds of pool, see [Push delivery](#push-delivery-listennotify). Hand the factory a pooling `DataSource`: a plain `PGSimpleDataSource` works but opens a new physical connection for every operation.

**The event store bounds its own statements.** `streamrune.event-store.statement-timeout` (default `30s`; `PostgresEventStoreFactory.statementTimeout(...)` without an integration) cancels any event-store statement that runs longer — a load, a read, a snapshot write, or an append queued on the global write lane (see [Write capacity](#write-capacity-one-global-write-lane)) — and the operation fails with an `EventStoreException` caused by SQLState `57014`. An append transaction carries the bound as `SET LOCAL statement_timeout`, which also covers the outbox, inbox and audit rows written in the same transaction and ends with it, and the transaction as a whole is bounded one second above it (`SET LOCAL transaction_timeout`, SQLState `25P04`): a client that goes silent in the middle of an append loses its session there, and the server releases the lane, the key and the saga's fence lock. The same bound limits the time an append waits in the application before it is sent (see [Write capacity](#write-capacity-one-global-write-lane)); every other statement carries it as its JDBC query timeout. A load reads a stream in pages of 500 events, and the driver applies the query timeout to the first page only: the later pages of a longer stream are fetched under your session's own `statement_timeout`. Neither is a session setting, so the connection goes back to your pool exactly as it was borrowed and your own `statement_timeout` (a role setting, `connection-init-sql`, `new-connection-sql`) still governs everything else, including the other StreamRune stores. `0` leaves event-store statements to that session setting too, and sets neither a transaction bound nor a limit on an append's waits. An enabled bound replaces a session `statement_timeout` or `transaction_timeout`, also a shorter one, for the append's transaction.

**Projection read models are bounded by your session setting, not by this property.** `JdbcProjectionRepository` (the repository of the read-model store `PostgresEventStoreFactory.createReadModelStore()` and the Spring, Quarkus and Micronaut default stores build) sets no timeout of its own. A projection batch runs your projection's writes inside the transaction that holds the projection's checkpoint-row lock, and their cost depends on your read model, not on the event store; the same repository serves your application's queries, `findAll` over a whole view included. A bound sized for an event-store statement would cancel legitimate work there, and a cancelled batch is retried and cancelled again, stalling the projection. Size the session `statement_timeout` (role, database or pool setting) for the largest projection batch and view query you run; it is what bounds them.

Connection pooling with HikariCP recommended settings:

- `maximumPoolSize`: `(cores * 2) + spindle_count`. For 4 CPU cores, start with 10.
- `minimumIdle`: equal to `maximumPoolSize`.
- `connectionTimeout`: 30000ms
- `idleTimeout`: 600000ms
- `maxLifetime`: 1800000ms
- `keepaliveTime`: 60000ms
- Projections on the JDBC processor: an at-least-once projection that writes to the processor's own `DataSource` borrows a second connection while the processor's checkpoint transaction holds one, so P such projections catching up at once need more than P connections, or they wait for `connectionTimeout` and record `TRANSIENT` failures.
- `@Encrypted` read models with `PostgresCryptoEngine`: the engine borrows a connection from the same pool for every encrypt and for every decrypt its decrypt cache does not answer. A projection that writes through the repository its batch hands it (`TRANSACTIONAL_LOCAL`, `EXTERNAL_EFFECT`) serialises its read models inside the batch transaction, so while the batch runs it holds two connections: the batch's and the engine's. P such projections catching up at once need at least P+1 connections — with P or fewer, all of them wait for `connectionTimeout` and at least one batch fails `TRANSIENT` and is retried from its checkpoint — and 2P keeps their encrypts from queuing behind one spare connection. An at-least-once projection that writes its own `@Encrypted` read models holds two at a time too, the checkpoint transaction's and either the engine's or its own write's, so the line above covers it. Outside a batch — an application query, an INLINE projection, an at-least-once projection's own writes — `JdbcProjectionRepository` serialises before it borrows a connection and deserialises after it has returned it, so those calls never hold two.

Spring example:

```properties
spring.datasource.hikari.maximum-pool-size=10
spring.datasource.hikari.minimum-idle=10
spring.datasource.hikari.connection-timeout=30000
spring.datasource.hikari.idle-timeout=600000
spring.datasource.hikari.max-lifetime=1800000
spring.datasource.hikari.keepalive-time=60000
```

On Quarkus the same budget is `quarkus.datasource.jdbc.max-size` / `min-size` (Agroal); on Micronaut, `datasources.default.maximum-pool-size` / `minimum-idle`.

> **Pool auto-commit mode on PostgreSQL: either setting works** (SQLite needs autocommit connections; see [SQLite setup](#sqlite-setup)). The stores do not depend on the pool handing out `autoCommit=true` connections. Multi-statement writes (an append with its inbox, outbox and audit rows; a saga dead-letter publish with its shield; the projection batch commit) have always run as explicit transactions. Every single-statement write — an outbox claim or `markDelivered`, a projection offset, a projection read-model row written outside a batch, a projection table creation, a fencing-epoch stamp, a snapshot, a dead-letter row, a saga state row, a lease acquire or renew, an audit row, a retention `DELETE`, a crypto tombstone, the crypto forget signal's `pg_notify` — checks the borrowed connection's mode: with `autoCommit=true` the statement commits itself, with `autoCommit=false` (for example `spring.datasource.hikari.auto-commit=false`, the usual Hibernate tuning, or a Quarkus/Micronaut pool configured the same way) the store commits after the statement and rolls back on failure. The pool's setting itself is never changed. `LISTEN` on a pooled connection is committed the same way, so push notifications arrive whichever mode the pool uses. The `NOTIFY` after an append is the exception: it switches an `autoCommit=false` connection to autocommit for its one statement and back. Reads leave an `autoCommit=false` connection's implicit transaction to the pool's rollback-on-return, which is what the pool does with any read-only transaction.
>
> Call the stores, the command bus and the operator APIs (outbox replay or skip, dead-letter discard) **outside** any transaction your framework manages: not from a Quarkus `@Transactional` method, nor anywhere else a JTA or framework transaction owns the `DataSource`'s connections. A store commits its own writes on the connection it borrows, and a pool that has enlisted that connection in the surrounding transaction refuses the commit, which fails the write and breaks the surrounding transaction. A connection that shares the surrounding transaction and does not refuse the commit (Spring's `TransactionAwareDataSourceProxy`, for example) is committed with the work that was done on it before: an append commits that work even when the append itself is refused. An append of an event store in [group-commit mode](#group-commit-opt-in) is not refused there: its batcher borrows on its own thread, outside the surrounding transaction, so the append commits on its own whatever becomes of that transaction, and a rollback of it does not undo the append. Start the call outside the transaction, or on its own thread.

> **A write whose COMMIT returned succeeds.** Once a store write's `COMMIT` returned — on a connection in autocommit, once its statement returned — the write is in the database, and the call returns its result even when closing the connection or restoring its autoCommit throws afterwards (a `SQLException` or a `RuntimeException`, usually a pool or a network that failed right after the commit). The store logs that failure at WARN on its own logger, `The <write> transaction committed, then closing its connection failed; its result is returned: …`; an occasional one is harmless, a steady stream points at the pool or the network. So a dead-lettered projection range is not replayed a second time, a delivered outbox entry is not published again, and a compare-and-set that matched no row reports the stale view. What stays a failure: anything before the `COMMIT` (rolled back), a `COMMIT` that throws (its outcome is unknown; the caller's retry resolves it as after any lost connection) and an `Error` from the cleanup. The same holds on SQLite. Two single-statement writes of the list above stay outside this rule: a lease acquire or renew whose close fails counts as failed, the leadership stands down (fail-closed) and tries again on its next tick, and the crypto forget signal's `pg_notify` is best effort.

> **PgBouncer / connection-pooling proxies.** If you are running many application instances and PostgreSQL max_connections is a limiting factor, add PgBouncer (or pgcat/Odyssey) in front of PostgreSQL. **No particular pooling mode is required for correctness of the event log or of leadership** — the next note. What a transaction-pooling proxy does change is listed in the notes after it: push notifications, server-side prepared statements, session-level settings and schema migration. They describe **transaction** pooling, the mode the project tests (`LeaseLeadershipPgBouncerTxModeIT` and `EventStorePgBouncerTxModeIT` run against PgBouncer 1.23); **statement** pooling disallows multi-statement transactions — which every append, projection commit and outbox claim is — and is not an option.
>
> **Leadership and fencing are correct under ANY pooling mode, including PgBouncer transaction mode.** Single-active-consumer leadership (`LeaseBasedLeadership`) is a persisted, DB-clocked lease in the `subscription_leases` table — not a PostgreSQL session-scoped advisory lock. Acquire and renew are each a single atomic upsert/update statement, so they need no session-stable connection and are unaffected by a rotating pool of backends. The projection-offset commit (`JdbcProjectionRepository.executeAtomically`) additionally checks the caller's held lease **epoch** — a monotonic fencing token — against the epoch already stamped on the checkpoint row, inside the same locked transaction, and rejects (rolls back) any commit from a superseded leader. Split-brain double-apply is therefore not just less likely under transaction pooling — it is **structurally impossible**: a stale leader's write is refused by the database itself before a single read-model row is touched, not merely detected after the fact. That guarantee has exactly one precondition, and the framework now **enforces** it instead of assuming it: an epoch is only a guarantee if the configured `AtomicBatchProcessor` can honour it, so the projection runners **refuse to start** when leadership is enabled and the processor cannot fence (see [the startup guard](#single-active-consumer-leadership) below). A deployment therefore either fences or does not boot — it cannot run the leadership protocol against a processor that ignores the epoch. This is proven by an acceptance IT, `LeaseLeadershipPgBouncerTxModeIT`, which drives two replicas through a real PgBouncer container in **transaction mode** with `pool_size=1` — the exact configuration that split-brained the retired advisory-lock design. See [Single-active-consumer leadership](#single-active-consumer-leadership) for the full mechanics.
>
> **LISTEN/NOTIFY.** Transaction- or statement-pooling breaks PostgreSQL `LISTEN/NOTIFY`, which push delivery relies on: a listening connection must stay attached to one backend session to receive notifications, and a transaction-pooling proxy multiplexes statements across a rotating set of backends. Through the proxy the `LISTEN` returns and no notification arrives, while the listener reads `listening`. If you run a transaction-pooling proxy, set `streamrune.subscription.listen-notify.enabled=false` in the integrations (their push listener, on by default, see [Push delivery](#push-delivery-listennotify)), and build any `HybridEventSubscription` of your own with `SubscriptionConfig.pollingOnly(Duration.ofSeconds(5))`. Delivery still works, at polling latency instead of push latency; it affects latency only, not leadership, fencing, or correctness. The switch stops the listening side only: the event store keeps sending its `NOTIFY` after each append. The crypto forget channel (`PostgresCryptoForgetSignal`) listens the same way and is quieter about it: through the proxy its `LISTEN` returns, its health component reads `UP`, and a replica serves a subject another replica forgot from its plaintext cache until the cache write-TTL. Give it a LISTEN connection that reaches PostgreSQL directly (see [GDPR erasure](advanced/gdpr-erasure.md)).
>
> **When an append notifies.** The event store sends the `NOTIFY` after the append has committed and given its connection back, so it is no part of the append's latency: at most one every 20 ms per event store, with the newest committed offset, over one connection it borrows from your pool for that statement (count one for it in the pool size, per event store). It runs on a thread of its own, so the pool must give each borrower a connection of its own: a `DataSource` that hands the same physical connection to two callers would let the `NOTIFY` commit another append's open transaction. An idle store notifies at once; a busy one covers every append since the last `NOTIFY` with the next. It is best effort: a `NOTIFY` that fails is logged at DEBUG by `org.streamrune.postgres.AppendNotifier` and dropped, the next append notifies again, and polling delivers meanwhile. A `NOTIFY` stuck on a connection whose server is gone (no statement timeout reaches it and no driver `socketTimeout` is set) holds that connection and pauses the store's push wake-ups until the driver gives up; polling delivers. A pool closed while a `NOTIFY` is in flight can make the pool log its own warning; the append is unaffected. PostgreSQL serializes the commits of all notifying transactions, and listeners fall behind on a channel that gets too many of them: with more than about nine busy event stores on one database (one per application instance, unless an instance builds several), push delivery can lag, and polling covers it.
>
> **Prepared statements — a driver and pooler setting, not a StreamRune one.** StreamRune leaves the driver's prepared-statement settings alone (see "One pool" above), and pgjdbc's default switches a statement to a named server-side prepared statement from its fifth execution on a connection. A transaction pooler that does not track those links the next transaction to a server connection that never saw the `Parse`, and the call fails with `prepared statement "S_1" does not exist` (SQLState `26000`) or, where another client left a statement of that name, `already exists` (`42P05`) — an `EventStoreException` on a command or a read, after the first few executions rather than at startup, so it shows up under load. PgBouncer tracks prepared statements from 1.21 **when `max_prepared_statements` is above `0`**, and that setting is `0` (off) in the 1.23 the project tests with; pgcat and Odyssey need their own prepared-statement support enabled, which the project does not test. Either run PgBouncer 1.21 or newer with `max_prepared_statements` set above `0`, or switch the driver's server-side prepared statements off on the application's JDBC URL, `jdbc:postgresql://pooler:6432/app?prepareThreshold=0`, which works behind any pooler at the price of parsing each statement every time. `EventStorePgBouncerTxModeIT` pins the failure and both remedies.
>
> **Session-level settings do not survive transaction pooling.** StreamRune sets none, except that schema initialization on a database or pool whose default isolation is not READ COMMITTED sets the session to READ COMMITTED for the migration and back afterwards ([Flyway in production](#flyway-in-production), item 4). The event store's statement bound is `SET LOCAL` inside the append transaction or a JDBC query timeout on the other statements (see above), so no server connection keeps it after the transaction, and the query timeout is a cancel request that PgBouncer forwards to the server connection running the statement (a proxy that does not forward cancels leaves reads, and the start's `VACUUM (FREEZE)` of the lane's row, unbounded; appends do not depend on it). An append transaction also carries `SET LOCAL transaction_timeout`, one second above that bound: transaction-scoped, so it is safe under transaction pooling, and it ends the session of a client that goes silent inside an append — through the pooler too. The transaction of a [group-commit](#group-commit-opt-in) batch carries two planner settings as well, which you see in `log_statement` and `pg_stat_activity`: `SET LOCAL plan_cache_mode = force_generic_plan`, so that the server keeps one plan of the statement that decides the batch instead of planning it again for each batch, and `SET LOCAL enable_seqscan = off`, so that the head of each stream, the command inbox and the saga rows are read through their indexes whatever the table statistics say, also while a new table grows. Both end with the transaction and are safe under transaction pooling. With `prepareThreshold=0`, the remedy for a pooler above, the server plans that statement for every batch whatever `plan_cache_mode` says: about 0.26 ms per batch with a key and a saga in the measurement of [Group commit](#group-commit-opt-in), whose numbers are those of the driver's default. Every statement that updates, deletes or locks a saga row (`saga_state`) — in `PostgresSagaStore` and in `PostgresSagaDeadLetterStore` — carries a 5-second JDBC query timeout, cancelled through the pooler's cancel forwarding in the same way (an insert of a new saga row carries none), and every transaction that holds a saga row across round trips carries `SET LOCAL idle_in_transaction_session_timeout` of the same 5 seconds: a write that stamps, ends or deletes a saga, the dead-letter store's shield transactions, and — on a pool that hands out `autoCommit=false` connections — every single-statement saga write, inserts included, whose commit follows its statement; `SagaForwardFencePgBouncerTxModeIT` runs the saga forward fence, both bounds and a cancel that arrives after its statement ended through PgBouncer 1.23 in transaction mode. What your application sets on its own is different: PgBouncer does not track a `SET` in transaction mode, so a pool's `connection-init-sql` / `new-connection-sql` such as `SET statement_timeout = 30000` runs once on whichever server connection the client happened to be linked to, stays there for every other client linked to it later — cancelling their statements at 30 s with nothing pointing at the cause — and is absent on every other server connection, including the ones carrying your own queries. Set such defaults where every server connection gets them: `ALTER ROLE app SET statement_timeout = '30s'` or `ALTER DATABASE app SET statement_timeout = '30s'`. That is also the setting that governs the stores with no bound of their own (outbox, offsets, saga reads, dead letters, leases, audit, projection read models) behind a pooler.
>
> **Run schema migration on a direct connection, not through the pooler.** Flyway 13 takes its PostgreSQL lock as a transaction-scoped advisory lock and, in that mode, works on two connections at once: one holds the lock transaction while the other runs the migration. Behind a transaction pooler that is two server connections at the same moment, and every replica waiting for the lock keeps one for itself. A pool with a single server connection therefore **can never migrate**: `streamrune.event-store.schema.auto-initialize=true` (`initializeSchema()`) waits for the second connection until the pooler's `query_wait_timeout`, fails with `FATAL: query_wait_timeout` and leaves the schema untouched. The same happens when the replicas that start together are as many as the pool has server connections: the one holding the lock finds every connection taken by the others waiting for it, and its startup fails after the timeout (measured with four replicas against four server connections; the others then migrate). With server connections to spare the lock holds — the pooler keeps the lock transaction on one server connection — and `EventStorePgBouncerTxModeIT` migrates three replicas started together through a four-connection pooler exactly once (a replica that loses the race for the new history table runs the migration again, see [Flyway in production](#flyway-in-production)); but that is a sizing coincidence, not a guarantee. With a pooler in front, set `streamrune.event-store.schema.auto-initialize=false` and apply the shipped series from a migration job that connects straight to PostgreSQL with a DDL-capable role (see the grants note below) — the way `LeaseLeadershipPgBouncerTxModeIT` provisions its schema.

> **Crypto and the pool:** if you use `@Encrypted` with a network-backed `CryptoEngine` (Vault, AWS KMS), encrypt/decrypt runs outside any pooled connection on the event store's append, load, read and snapshot paths, on the saga store's paths, and on the projection repository's calls outside a batch (its saves, finds and queries) — no pooled connection is held open across a KMS round trip there, so the `maximumPoolSize` guidance above doesn't need to be inflated to cover crypto latency on those paths. A projection batch is the exception: a projection that writes `@Encrypted` read models through the repository its batch hands it (de)serialises them inside the batch transaction, so the batch connection stays held across the KMS call (with `PostgresCryptoEngine` the batch needs a second connection instead, budgeted in the list above). Beyond projection batches, the place KMS latency still matters is the command-bus's per-aggregate lock: a command handling a same-aggregate write holds that in-process lock for the duration of any KMS call its own encryption makes — on AWS KMS only a data-key cache miss, about once per subject per `streamrune.crypto.aws.data-key-cache.expire-after-write` window, since a cached data key encrypts locally — serializing concurrent commands against the *same* aggregate. That's inherent to the pessimistic-lock model, not pool starvation, and does not tie up a database connection. On AWS KMS, also make the key policy require the engine's encryption context (`kms:EncryptionContextKeys` = `streamrune-subject`, see the [module README](../../streamrune-crypto/streamrune-aws-kms-crypto/README.md#prerequisites)), so the CMK refuses `GenerateDataKey` and `Decrypt` calls that do not carry it.

> **`PgAdvisoryLocker`'s dedicated lock pool: budget for cross-aggregate nested dispatches too.** The command bus is reentrant for a same-thread, same-aggregate nested dispatch (an INLINE process-manager projection dispatching a follow-up command against the aggregate it is already processing costs no extra lock connection), but a nested dispatch against a **different** aggregate from inside `after()` is a genuinely independent acquisition: it checks out a second lock connection while the outer one is still held for the whole outer command, so that in-flight command needs three connections concurrently (two lock, one event-store) instead of the two `PgAdvisoryLocker`'s javadoc otherwise budgets for. Size `withDedicatedPool(...)` accordingly if any INLINE projection dispatches cross-aggregate commands, or register those process managers `CONTINUOUS`/`SCHEDULED` instead, where there is no held outer lock to nest under. See `PgAdvisoryLocker`'s class javadoc for the full connection-budgeting math.

Grant minimal database privileges: `SELECT`, `INSERT`, `UPDATE`, `DELETE` on StreamRune tables, plus `USAGE` on their sequences (`audit_log.id`, `event_audit_log.id` and `outbox_events.seq` are `BIGSERIAL`, and drawing from a sequence needs `USAGE`), plus, when the tables live in a schema other than `public`, `USAGE` on that schema (`GRANT USAGE ON SCHEMA streamrune TO app_user`; without it every statement fails with `permission denied for schema`), plus `EXECUTE` on the functions `streamrune_raise(text, text, text)` and `streamrune_take_offsets(integer)` (PostgreSQL grants it to `PUBLIC` by default, so a separate `GRANT EXECUTE` is needed only where that default was revoked; schema validation reports a role that cannot execute them). The read-model tables (`<name>_view`) need the same grants, and a role without `CREATE` on the schema cannot create them: the repository looks for each table first and runs `CREATE TABLE` only when it is missing, so create them with the migration role before the deploy (`JdbcProjectionRepository.createTableSql(ProjectionName)` returns the statement, `createIndexSql` the one of each declared index) and grant them to the role, or grant it `CREATE` on the schema. Every later deploy that adds a projection or a declared index repeats the create-then-grant step; `ALTER DEFAULT PRIVILEGES FOR ROLE <migration role> IN SCHEMA <schema> GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO <role>` makes the grant automatic for tables the migration role creates later. `DELETE` is required — the retention sweepers and the discard/delete/purge paths issue `DELETE FROM` against the command inbox, outbox, saga dead-letters, command dead-letter queue, saga state (`SagaStore.delete`), projection dead-letters, projection read-model rows, and the crypto key and tombstone tables. The GDPR snapshot purger clears snapshot rows with an `INSERT ... ON CONFLICT DO UPDATE`, so it needs `INSERT` and `UPDATE` on `snapshot_store`.

The global write lane needs `SELECT` and `UPDATE` on `global_offset_lock`, since every append locks its row with `SELECT ... FOR UPDATE` and PostgreSQL checks both privileges for it, and `EXECUTE` on the function `streamrune_take_offsets(integer)`, which takes the lock (granted to `PUBLIC` by default, like `streamrune_raise`). Schema validation reports a role that lacks either; without the validation a missing table privilege fails every append only once it reaches the lock, after its head check. A migration job that applies the event-store series itself, outside `initializeSchema()`, runs `VACUUM (FREEZE) global_offset_lock` once after the baseline, as the owner of the table, as `initializeSchema()` does (see [Write capacity](#write-capacity-one-global-write-lane)).

> **These DML-only grants assume the schema is migrated out-of-band.** With the default `streamrune.event-store.schema.auto-initialize=true` (see the Flyway section below), `PostgresEventStoreFactory.create()` runs Flyway itself at startup and additionally needs `CREATE` on the schema plus `ALTER`/`CREATE INDEX` on its own tables — a role granted only `SELECT`/`INSERT`/`UPDATE`/`DELETE` fails startup the first time a migration is pending. For a DDL-less runtime role, set `streamrune.event-store.schema.auto-initialize=false` and apply `classpath:db/streamrune-migration` (recorded on its own `flyway_schema_history_streamrune` table; plus `classpath:db/crypto-migration` / `flyway_schema_history_crypto` if using a crypto backend) with a separate, DDL-capable migration role before the deploy. The default read-model store has a series of its own: unless `streamrune.read-model.schema.auto-initialize` is set, it follows the event-store switch, so with the switch off nothing creates `readmodel_checkpoint`. Apply `classpath:db/readmodel-migration` (recorded on `flyway_schema_history_readmodel`, on the read-model `DataSource` if that is a separate database) with the migration role as well, and set `streamrune.read-model.schema.auto-initialize=false` explicitly.

Enable `pg_stat_statements` for query performance monitoring.

### Pool sizing for saga parallelism

`SagaRunner` steps the sagas of a page at the same time (4 steps by default; `streamrune.saga.parallelism`, `streamrune.saga.subscriptions.<name>.parallelism` or `SagaRunner.Builder.parallelism`, see [Saga parallelism](advanced/saga.md#saga-parallelism)). Every step in flight holds a connection of the application's pool while its command loads and appends, plus what the aggregate locker holds from that pool for its lock. The connection budget of one saga type is

```
parallelism × (1 + AggregateLocker.applicationPoolConnectionsPerLock())
```

`LocalStripedLocker` (the integrations' default) and `PgAdvisoryLocker.withDedicatedPool` hold 0 connections of the application's pool per lock, `PgAdvisoryLocker` built with its constructor 1, and a locker that does not say counts as 1. The constructor counts 1 whatever `DataSource` it is given, also a pool built for locking alone, so a small application pool can still refuse the start; build such a locker with `PgAdvisoryLocker.withDedicatedPool(pool)`, which counts 0. A runner bound to k subscriptions can have k pages in flight, so multiply by k. Steps and deadline claims share the runner's slots: the `SagaTimeoutRunner` built from the runner takes the same slots for the sagas it claims, so steps and claims of one saga type together stay within this budget, and a timeout runner needs no connections of its own beyond its poll's query. The one exception is a step that does not return: once the poll waits for its saga (after passing it over on three polls) and no slot frees within the 5 second claim wait, that saga's claim goes on without a slot while its step is still in flight, so the budget can be exceeded by one step's connections (1 plus the locker's connections per lock) per such step at most. A claim whose saga's step has ended waits up to the same 5 seconds for a slot and then goes to the next poll; so does any other claim, except that once one claim of a batch has gone to the next poll this way, the batch's later claims ask once and go to the next poll at once. Neither runs without a slot. Add the budget of every saga type, of the projections and of the request threads that share the pool. A pool below the sum makes steps wait for a connection and fail with the pool's connection timeout. At startup each integration logs one INFO line per saga runner with its parallelism, where it came from and its budget.

**The refusal.** When the aggregate lock shares the application's pool and the steps in flight at most (each runner's parallelism times its subscriptions, summed over the saga runners) times `applicationPoolConnectionsPerLock()` reach the pool's maximum size, the saga workers can hold every connection as a lock connection and each wait for a second one; progress would come only from connection timeouts. The integrations refuse that start:

```
StreamRune: saga steps can hold up to 4 connections of the connection pool as aggregate locks at once (4 steps, 1 per lock), at least the pool's maximum of 4: every connection can be taken by a lock while its step waits for a second one. Give the aggregate locker a pool of its own (PgAdvisoryLocker.withDedicatedPool), raise the pool, or lower streamrune.saga.parallelism.
```

The ways out, in that order: a dedicated lock pool (`PgAdvisoryLocker.withDedicatedPool`), a larger pool, or a lower parallelism.

**The WARN.** Below that, a budget over all saga runners of more than half the pool's maximum size logs a WARN with the same numbers and ways out (without the dedicated lock pool when the locker holds no connection of the application's pool); the rest of the pool may not be enough for the projections and the requests.

The integrations read the pool's maximum size from HikariCP (an unstarted pool with no size set counts as HikariCP's default of 10) and, on Quarkus, from Agroal. A pool whose size they cannot read is neither refused nor warned about.

Give the saga's subscription a fetch size of at least 4 × `parallelism`: the page is the unit that runs in parallel, so a smaller page leaves workers idle. A growing subscription lag with a low `streamrune.saga.page.effective_parallelism` says the page waits for one long saga; a lag with `streamrune.saga.steps.in_flight` at the parallelism limit and `streamrune.saga.page.pending` above zero says the steps, not the number of sagas, limit the page. See [Parallel steps](advanced/saga.md#parallel-steps) in the saga guide.

## SQLite setup

The SQLite backend is for a small service that runs as **one instance** on one database file. The
[SQLite guide](sqlite.md) has the connection settings and every difference from PostgreSQL; these
are the points that matter in production:

- **One instance per file, enforced.** The instance guard locks `<database-file>.lock` from opening
  the stores until they are closed, and a second process on the file fails its start. A rolling deployment that starts
  the new instance before the old one stops therefore fails; stop the old one first (on Kubernetes,
  `strategy: Recreate`). Never delete the lock file, rename or move the database file, give it a
  second hard link, or bind-mount the file on its own while an instance runs: each lets a second
  instance in. Keep the file on a local disk, never on NFS or SMB.
- **The connection settings are checked at startup.** `journal_mode=WAL`, `synchronous=FULL`,
  `foreign_keys=true`, a `busy_timeout` above 0 (5000 ms is the documented value),
  `transaction_mode=IMMEDIATE` and `secure_delete=true`, as JDBC URL parameters, on a pool that hands out autocommit
  connections; anything else fails the start naming the setting.
- **One write lock for the whole file.** Every write transaction holds it from `BEGIN IMMEDIATE` to
  `COMMIT`, so writes run one after another and a writer waits at most `busy_timeout` for the file's queue, and up to `busy_timeout` again while a writer outside the stores holds SQLite's lock. Size
  `busy_timeout` above the longest projection batch or dead-letter replay; a dead-letter replay
  waits behind an open batch of any projection. After a forget, the SQLite key store's best-effort
  truncation of the `-wal` file holds the lock too: it waits about 200 ms for readers, and holds the
  lock for that wait plus the checkpoint's copy; when readers keep the file, it gives up with a WARN,
  and a later forget truncates the file.
- **No application transaction around StreamRune calls.** The stores never join one, and on SQLite
  a framework transaction on the same file holds the write lock from its start, so a store write
  inside it waits `busy_timeout` and fails.
- **A pool of at least two connections.** Each open `SqliteDatabase` handle holds one connection of
  the pool for its store writes, and the reads need at least one more; the integrations refuse a
  smaller pool at startup when they can read its size. See
  [Connection settings](sqlite.md#connection-settings) and [Pool size](sqlite.md#pool-size).
- **No statement timeout, no leadership, no push.** `streamrune.event-store.statement-timeout`
  and `streamrune.event-store.max-concurrent-appends` are ignored (one WARN each at startup when
  set), single-active-consumer leadership is off and refused
  when set to `true`. Subscriptions poll, and each committed append wakes them
  ([Polling, woken by each append](sqlite.md#polling-woken-by-each-append)).
- **Native access.** Start the JVM with `--enable-native-access=ALL-UNNAMED`: the instance guard and
  the driver use native code. Native images on SQLite were built and run with GraalVM CE 25.5
  (JDK 25.0.5): a whole Quarkus application, and a small one each of Spring Boot and Micronaut
  ([Native access and native image](sqlite.md#native-access-and-native-image)).
- **Shutdown waits for the batch in flight of each retention sweeper** that is mid-sweep: a
  sweeper's `close()` waits for its sweep so nothing writes after the guard is released. The
  store's retention delete consults the sweeper's `StopSignal` before every batch, so the wait
  covers the batch in flight, not the rest of a long purge, and is bounded by
  `streamrune.background.stop-timeout` (30 seconds by default). A sweeper that is closed again after that,
  as by a container that destroys the bean it has stopped, waits for one second more, or for the
  stop timeout again when that is shorter.
- **Back up with `VACUUM INTO` or SQLite's online backup API**, never by copying the database file
  without its `-wal` file; see [Backup and restore](sqlite.md#backup-and-restore). Use `VACUUM
  INTO` for backups that must not carry what erasures deleted: the online backup API copies pages
  as they are.

The multi-replica sections below (the aggregate lock across replicas, write capacity across
replicas, single-active-consumer leadership, connection-pooling proxies) do not apply to SQLite.

## Flyway in production

StreamRune ships its schema as **one migration series per Flyway location**, each recorded in its own history table. The `V001` baseline creates the tables; the event-store and read-model series add the column `start_offset` to their checkpoint table in `V002`:

| Series | Location | Migration | History table | Creates |
|---|---|---|---|---|
| Event store (`streamrune-postgres`) | `classpath:db/streamrune-migration` | `V001__streamrune_baseline.sql`, `V002__subscription_start_offset.sql` | `flyway_schema_history_streamrune` | `event_stream`, `global_offset_lock` (with its single row), `snapshot_store`, `subscription_checkpoint`, `subscription_leases`, `projection_dead_letters`, `command_inbox`, `dead_letter_queue`, `audit_log`, `event_audit_log`, `outbox_events`, `saga_state`, `saga_dead_letters`, and the functions `streamrune_raise(text, text, text)` and `streamrune_take_offsets(integer)` |
| Read models (`streamrune-postgres`) | `classpath:db/readmodel-migration` | `V001__readmodel_baseline.sql`, `V002__readmodel_start_offset.sql` | `flyway_schema_history_readmodel` | `readmodel_checkpoint` — the checkpoints of projections committed with their read models, applied by `PostgresReadModelStore.create(...)` (the integrations' default store, under `streamrune.read-model.schema.auto-initialize`) on the read-model `DataSource`; the `<name>_view` tables are created on first use, which needs `CREATE` on the schema; a role without it needs them created ahead of time with `JdbcProjectionRepository.createTableSql` |
| Crypto (`streamrune-postgres-crypto`) | `classpath:db/crypto-migration` | `V001__crypto_baseline.sql` | `flyway_schema_history_crypto` | `encryption_keys`, `forgotten_subjects`, `erased_key_generations` — each only when absent (`CREATE TABLE IF NOT EXISTS`) |

**Stream ids.** `(aggregate_type, aggregate_id)` is the stream key of every stream-keyed table; no table stores a composed id. Logs, JSON and the Kafka key show `<type>:<id>` — split it at the first `:` (a type never contains one). To read one aggregate type's events: `SELECT aggregate_type, aggregate_id, event_type, version FROM event_stream WHERE aggregate_type = 'inventory' ORDER BY global_offset;`

Every object is created unqualified, in the connection's current schema (`currentSchema` / `search_path`). `SchemaValidator.EXPECTED_VERSION` is the highest event-store version this build ships, `2`, and startup validation (below) compares the namespaced history against it. A migration is frozen once released; later schema changes ship as new versioned migrations on top of it.

**`start_offset`** records where a projection or subscription began: the offset it reads after. `V002` sets it to `0`, the first event, on every row the table holds; it is `NULL` on a row whose start nobody recorded. A manual `UPDATE` that rewinds a checkpoint to `0` sets it to `0` as well (see [Offset reset / rebuild path](#offset-reset--rebuild-path)).

**Rolling from `1.0.0`.** `V002` only adds a nullable column, and `1.0.0` starts and runs on the migrated database: it logs a `WARNING` that the schema version is ahead of the one it expects. So the first instance of a rolling deployment that starts on this version migrates, and the `1.0.0` instances beside it go on working. With `streamrune.event-store.schema.auto-initialize=false` or `streamrune.read-model.schema.auto-initialize=false`, apply that series' `V002` before you start this version. Without the column the startup validation refuses the schema, naming the script to apply and its location; it checks the read models and the event store one after the other, so apply both. With the validation off (`validateSchema(false)`, no integration has a property for it) the application starts and fails later: the subscription health check throws, a projection with a stated `HEAD` does not begin, and a reset fails.

Apply it through the same Flyway run that applied `V001`: the location and the history table of the series, as in the table above. The script is in this version's `streamrune-postgres` jar (`streamrune-sqlite` for SQLite), so that jar must be on the class path of the run: with the `1.0.0` jar Flyway finds nothing to apply and succeeds. An application that runs Flyway itself before StreamRune opens its stores applies `V002` when it starts on this version. Do not run the script by hand (`psql`) on a schema that has the history table: the history stays at version 1, so the startup validation refuses the event-store series (`Database schema version (1) is behind expected version (2)`), and the next Flyway run of a SQLite series fails because the column exists. The PostgreSQL scripts change nothing where the column exists, so there the next Flyway run records `V002`. It also heals a run that stopped after the script and before Flyway recorded it. Running the script by hand is enough only for a schema without the history table; the event-store series then validates with a `WARNING`.

**When the script was run by hand beside a history table.** On PostgreSQL, run Flyway once more for each series. That is all when the whole script was run. The steps below are for SQLite, and for a column that was added without the script: there Flyway records `V002` and sets no start, so do step 3 as well. The schema may hold both statements of the script or only the first. Complete it, then let Flyway record `V002` without running it. Do both for the event store and for the read models, in this order.

1. **Add the column where it is missing.** This is safe on every schema:

   ```sql
   ALTER TABLE subscription_checkpoint ADD COLUMN IF NOT EXISTS start_offset BIGINT;
   ALTER TABLE readmodel_checkpoint ADD COLUMN IF NOT EXISTS start_offset BIGINT;
   ```

   Add it exactly like that: nullable and without a default. A takeover stamp writes a row without naming the column, so with `DEFAULT 0` a consumer that has not begun reads as one that began at the first event, and an `EXTERNAL_EFFECT` projection that is new repeats its effects for all of history. On PostgreSQL the startup validation refuses a `start_offset` of another type, with a default or with `NOT NULL`, and names the `ALTER TABLE` that repairs it.

   SQLite has no `ADD COLUMN IF NOT EXISTS`. Look at the columns first, and add the column only to a table that lacks it:

   ```sql
   PRAGMA table_info(subscription_checkpoint);
   ALTER TABLE subscription_checkpoint ADD COLUMN start_offset INTEGER; -- only if it is not listed

   PRAGMA table_info(readmodel_checkpoint);
   ALTER TABLE readmodel_checkpoint ADD COLUMN start_offset INTEGER; -- only if it is not listed
   ```

2. **Find out whether an instance of this version has already worked on the schema.** That is possible with the validation off, and on PostgreSQL when the event store has its `V002` and only the read-model script was run by hand, because validation does not check that history. From then on `NULL` can also mean that a consumer has not begun. Recording a start at `0` for it says that it began at the first event: a stated `HEAD` then has no effect, and an `EXTERNAL_EFFECT` projection repeats its effects for all of history.

3. **Record the starts of the consumers that `1.0.0` ran.**

   - If no instance of this version has worked on the schema, every row belongs to such a consumer:

     ```sql
     UPDATE subscription_checkpoint SET start_offset = 0 WHERE start_offset IS NULL;
     UPDATE readmodel_checkpoint SET start_offset = 0 WHERE start_offset IS NULL;
     ```

   - If one has, do not run these two statements. Stop the instances of this version and list the rows in question, in both tables:

     ```sql
     SELECT projection_name FROM subscription_checkpoint WHERE last_offset = 0 AND start_offset IS NULL;
     SELECT projection_name FROM readmodel_checkpoint WHERE last_offset = 0 AND start_offset IS NULL;
     ```

     For each consumer that `1.0.0` already ran, set `start_offset = 0` by its `projection_name`. Leave the row of a consumer that is new in this version as it is. A row with a checkpoint above `0` goes on from there without a recorded start. Until it has one, its health details read `begun: false`, and a consumer that states `HEAD` logs a `WARN` at every start. Set `start_offset = 0` for those that `1.0.0` ran as well, and the schema is as `V002` leaves it.

4. **Run Flyway once for each series,** with this version's jar on the class path:

   ```java
   Flyway.configure()
       .dataSource(dataSource)
       .locations("classpath:db/streamrune-migration")
       .table("flyway_schema_history_streamrune")
       .target("2") // a later migration in the jar stays pending, and your next run applies it
       .skipExecutingMigrations(true) // for this one run only
       .load()
       .migrate();
   ```

   For the read models the location is `classpath:db/readmodel-migration` and the table `flyway_schema_history_readmodel`. On SQLite the locations are `classpath:db/sqlite-migration` and `classpath:db/sqlite-readmodel-migration`, with the same tables. `skipExecutingMigrations` records a migration without looking at the schema, so go back to your usual run afterwards. The starts already recorded in `start_offset` stay.

**If you ran that option without the script,** the history says `2` and the column is missing. Validation refuses the schema, and Flyway has nothing left to apply. Follow steps 1 to 3. No further Flyway run is needed.

`ALTER TABLE … ADD COLUMN` takes an `ACCESS EXCLUSIVE` lock on the checkpoint table. The migration waits for every open projection batch, and every later statement on the table waits for the migration, so the projections of all instances pause until it is done. The health output of the running instances reads the same table and waits too, up to those 10 s: give a probe that reads it a longer timeout, or expect it to fail during the migration. The two PostgreSQL scripts of `V002` bound that wait to 10 s, or to the `lock_timeout` of the session or the role when that is shorter, whoever runs them. Scripts that follow in the same transaction run under the session's own bound. A script that does not get the table in that time changes nothing and fails with SQLSTATE `55P03` and the message `V002 got no lock on subscription_checkpoint within 10s and changed nothing` (or `readmodel_checkpoint`), the application does not start, and the running instances go on. The two tables are migrated one after the other, in an order that depends on the application: a start that fails on one of them may have migrated the other already. Start it again, which an orchestrator does by itself: the next start goes on from there. If it keeps failing, a transaction holds the table; find it with `SELECT pid, state, xact_start, query FROM pg_stat_activity WHERE xact_start < now() - interval '10 seconds'`. So start the first instance of this version when no long projection batch is open.

> **StreamRune never touches Flyway's defaults — `classpath:db/migration` and `flyway_schema_history` are yours.** Both StreamRune series are namespaced: the event store at `db/streamrune-migration` / `flyway_schema_history_streamrune`, the crypto backends at `db/crypto-migration` / `flyway_schema_history_crypto`. Flyway locations share ONE version namespace, so a framework series sitting at your application's default location merges the two: your `V1__create_orders.sql` and StreamRune's `V001__streamrune_baseline.sql` are the same `MigrationVersion` and the run aborts with `Found more than one migration with version 1`. Numbering around the collision is worse, not better — `PostgresEventStoreFactory.initializeSchema()` would then execute *your* DDL under the framework's DataSource and the least-privilege credentials above. Do **not** add either StreamRune location to your own `flyway.locations`.
>
> **`streamrune.event-store.schema.auto-initialize`** (Spring `StreamRuneProperties.Schema.autoInitialize`, and the equivalent property on Quarkus/Micronaut) gates whether StreamRune runs this Flyway migration itself at startup. **Defaults to `true` on all three integrations** (`PostgresEventStoreFactory.autoInitializeSchema` also defaults `true` if you build the factory directly) — the common case needs no configuration, but it means the runtime database role needs `CREATE`/`ALTER`/`CREATE INDEX` on the schema, not just DML, unless you turn this off. Set it to `false` for a least-privilege runtime role that only ever does DML; see the Security checklist below for the DDL-less setup. It works the same way in a GraalVM native image: the factory looks up each shipped script by name, and the three integrations register the scripts as native resources (Quickstart §10).
>
> **Consequences worth knowing.**
> 1. If StreamRune's schema auto-initialization runs *before* your own Flyway (the default; `streamrune.event-store.schema.auto-initialize=true`), your Flyway then meets a non-empty schema with no `flyway_schema_history` and refuses. Set `baseline-on-migrate=true` with `baseline-version=0`, exactly as the baseline strategy below prescribes — or let your own Flyway run first, which needs nothing.
> 2. StreamRune's own run baselines at 0 for the same reason, so it tolerates a schema that already carries your tables — as long as none of them shares a name with a StreamRune table: the event-store baseline uses plain `CREATE TABLE`, so a name collision fails the migration. Baselining at 0 skips nothing: the `V001` baseline is greater than 0.
> 3. Replicas that start together on a new database may all run it. Flyway reads whether its history table exists before it takes its lock, so one replica can read the table as absent, then find the schema non-empty because another replica has just created that table, and Flyway refuses to baseline it (`Unable to baseline schema history table … as it already exists, and is empty`). `initializeSchema()` recognises that refusal and runs the migration once more; the table now exists, so Flyway takes its lock before it reads the history and applies what is still pending, usually nothing. Every replica starts and the series is recorded once (`ConcurrentSchemaInitializationIT` starts eight replicas together on a new database, twenty times over). Any other migration failure is reported as it is.
> 4. Every series runs at READ COMMITTED, whatever the default isolation of your pool or database is (`default_transaction_isolation`, a pool's `transaction-isolation`): a replica that gets Flyway's lock after another one applied the series must read the history that one committed, and under REPEATABLE READ or SERIALIZABLE it could read an older snapshot and run the baseline again (`relation "event_stream" already exists`). A connection already at READ COMMITTED, the PostgreSQL default, is used as it is; any other is set to READ COMMITTED for the migration and set back before it returns to your pool. That setting is a session setting: behind a transaction pooler it can stay on a server connection that other clients use, running their transactions at READ COMMITTED until that server connection is closed, and the set back may land on another one. On a non-default isolation, migrate on a direct connection there, as the pooler notes under [PostgreSQL setup](#postgresql-setup) advise anyway. Schema validation and the freeze of the lane's row read the schema and need no isolation of their own.
>
> **The crypto series is applied automatically when it is needed.** When schema auto-initialization is on (the default) and the configured `CryptoEngine` reports crypto tables (`CryptoEngine.requiredCryptoTables()` is non-empty), `PostgresEventStoreFactory.initializeSchema()` applies `classpath:db/crypto-migration` as well, on its own `flyway_schema_history_crypto` table and baselined at 0. Because that baseline creates each table only when it is absent, the same run fits a schema where the application already provisioned some or all of the crypto tables: missing ones are created, present ones are left as they are, and startup validation reports any runtime-required column a pre-provisioned table lacks.

Avoid `outOfOrder=true` in production.

Baseline strategy for existing schemas: `flyway.baseline-on-migrate=true` with `flyway.baseline-version=0`.

The snippets below configure **your application's own** Flyway. StreamRune's series is applied by `PostgresEventStoreFactory.initializeSchema()` on its own configuration and needs no entry here.

Spring:

```properties
spring.flyway.enabled=true
spring.flyway.locations=classpath:db/migration
# needed only when StreamRune's schema auto-initialization runs before this Flyway
spring.flyway.baseline-on-migrate=true
spring.flyway.baseline-version=0
```

Quarkus:

```properties
quarkus.flyway.migrate-at-start=true
quarkus.flyway.baseline-on-migrate=true
quarkus.flyway.baseline-version=0
```

Micronaut:

```yaml
flyway:
  datasources:
    default:
      enabled: true
      baseline-on-migrate: true
      baseline-version: 0
```

> **Never append `classpath:db/streamrune-migration` or `classpath:db/crypto-migration` to the locations above.** Each StreamRune series is
> a *separate Flyway history*, not a second location: Flyway locations share one version namespace
> and both StreamRune series start at `V001` (as, typically, does your own), so a single configuration
> resolving more than one aborts with `FlywayException: Found more than one migration with version 1`.
> Apply them with their own Flyway runs, whose `table` is `flyway_schema_history_streamrune` and
> `flyway_schema_history_crypto` respectively — that is what
> `PostgresEventStoreFactory.initializeSchema()` does automatically when schema auto-initialization
> is on. Self-managed schemas: see *Applying the crypto migrations* in
> `streamrune-crypto/streamrune-postgres-crypto/README.md` for the Flyway CLI, Spring Boot
> (`FlywayMigrationStrategy`), Quarkus (second named datasource) and Micronaut
> (`flyway.datasources.<name>.table`) recipes.

> **Startup schema validation.** With `validateSchema` on (the default), `PostgresEventStoreFactory.create()`
> runs `SchemaValidator.validate(dataSource)` against the connection's current schema and throws
> `SchemaValidationException` on any `ERROR` — **the application refuses to start**; this is fatal,
> not advisory. It reports as `ERROR`:
>
> - a current schema that cannot be determined (the `search_path` names no existing schema);
> - a missing required table or a missing required column. The check covers every table the
>   event-store baseline creates — `event_stream`, `global_offset_lock`, `snapshot_store`,
>   `subscription_checkpoint`, `subscription_leases`, `projection_dead_letters`, `command_inbox`,
>   `dead_letter_queue`, `audit_log`, `event_audit_log`, `outbox_events`, `saga_state` and
>   `saga_dead_letters` — so a schema missing any feature table, or a role that cannot see the
>   tables, fails startup outright rather than on first use of the feature;
> - the function `streamrune_raise(text, text, text)` missing from the current schema, not a
>   `VOLATILE` function returning `boolean`, or not executable by the connected role (every append
>   names it, and PostgreSQL checks `EXECUTE` when the statement starts);
> - the function `streamrune_take_offsets(integer)` missing from the current schema, not a
>   `VOLATILE` function returning `bigint` declared with `SET enable_seqscan = off`, or not
>   executable by the connected role;
> - a `global_offset_lock` without its row, or a role without `SELECT` and `UPDATE` on it (every
>   append locks the row) — the message carries the statement that fixes it;
> - a checkpoint in `subscription_checkpoint`, or in a `readmodel_checkpoint` in the same schema,
>   above `max(event_stream.global_offset)`: `event_stream` lost its newest rows (deleted, or
>   restored from a backup older than the checkpoints), the next appends would take those offsets
>   again, and the projection behind the checkpoint would never read them. The message names the
>   checkpoints and the remedy: restore the missing events, or reset the checkpoints;
> - a `flyway_schema_history_streamrune` version *behind* `SchemaValidator.EXPECTED_VERSION`.
>
> Only two things validate as `WARNING` — logged, and tolerated: the recorded version being *ahead*
> of what this build expects, and the `flyway_schema_history_streamrune` table not being found at
> all (schema not Flyway-managed). When a `CryptoEngine` is configured, `create()` additionally runs
> `SchemaValidator.validateCryptoTables(...)` over the tables the engine reports: a missing crypto
> table or runtime-required crypto column is an `ERROR` too, and a missing-column message carries
> the exact `ALTER TABLE … ADD COLUMN` to run (the crypto baseline never alters an existing table).

## Health checks

| Framework | Endpoint | Check name | Class |
|---|---|---|---|
| Spring Boot Actuator | `GET /actuator/health` | `streamRune` | `StreamRuneHealthIndicator` |
| Quarkus MicroProfile Health | `GET /q/health/ready` | `streamrune` | `StreamRuneHealthCheck` (`@Readiness`) |
| Micronaut Management | `GET /health` | `streamrune` | `StreamRuneHealthIndicator` |

Spring:

```properties
management.endpoints.web.exposure.include=health,info,metrics
management.endpoint.health.show-details=always
management.endpoint.health.group.readiness.include=readinessState,streamRune
```

Spring Boot names a health contributor after its bean minus the `HealthIndicator` suffix, so the auto-configured `streamRuneHealthIndicator` bean is the `streamRune` check (Quarkus and Micronaut name theirs `streamrune`). Spring's `liveness` and `readiness` probe groups contain only `livenessState` and `readinessState` by default, and StreamRune adds its check to neither — without the `group.readiness.include` line above, the readiness probe below never sees a `DOWN` from StreamRune. Group members are matched by exact name and validated at startup (`management.endpoint.health.validate-group-membership` defaults to `true`), so a misspelled name fails the start instead of silently dropping the check.

Quarkus: with `quarkus-smallrye-health`, `StreamRuneHealthCheck` is an ordinary `@Readiness` bean, so `/q/health/ready` (and `/q/health`) lists it beside every other readiness check — the datasource check Quarkus registers by default, and your own — and a Kubernetes readiness probe on `/q/health/ready` sees its `DOWN`. To switch it off, set `quarkus.smallrye-health.check."org.streamrune.quarkus.StreamRuneHealthCheck".enabled=false`; to replace it, switch it off and declare your own `@Readiness` check. `@Readiness` is its only bean-defining annotation (the extension gives it the `@Singleton` scope), so without the extension it is not a bean at all.

Micronaut: `/health/readiness` runs every health indicator that is not annotated `@Liveness`, so the StreamRune indicator is part of readiness with no configuration, and `/health/liveness` does not run it.

Kubernetes probes (Spring paths shown; Quarkus serves `/q/health/live` and `/q/health/ready`, Micronaut `/health/liveness` and `/health/readiness`):

```yaml
livenessProbe:
  httpGet:
    path: /actuator/health/liveness
    port: 8080
  initialDelaySeconds: 30
readinessProbe:
  httpGet:
    path: /actuator/health/readiness
    port: 8080
  initialDelaySeconds: 10
  timeoutSeconds: 10
```

Keep the StreamRune check out of the liveness probe: a database outage turns it `DOWN`, and a liveness failure restarts the pod, which does not bring the database back.

**What turns the check `DOWN`.** All three integrations build the same picture: the check is `DOWN`
when the database does not accept a connection, when a subscription is stopped or terminally halted
(a projection that exhausted its error strategy, stopped on an event it can never read, or had two
commits in a row rejected at an unchanged checkpoint because its processor and its offset store do
not share one checkpoint — see
[a processor and an offset store that disagree](concepts.md#a-processor-and-an-offset-store-that-disagree);
a live subscription that died), or when a started background relay's thread has died; otherwise it is `UP`.
These are the conditions that do not clear on their own. Everything that is still running but
behind or failing is `DEGRADED`: a subscription whose lag is at or above the lag threshold, one with
a run of consecutive delivery errors or failed reads of the event stream, one whose checkpoint or whose stream head cannot be read, a paused one, one whose LISTEN/NOTIFY push path is dead, a
relay in backoff, and a replica whose crypto forget channel does not hear its peers' forgets.
`DEGRADED` shows in that component's own `status` detail and never changes the overall status, so
alert on the details and on the metrics below as well as on the check.

**A store that does not answer is part of the answer.** The subscription part of the check reads
every checkpoint and then, once for all subscriptions, the head of the event store. It does not fail
when a store, a lease or a component of your application does. While a checkpoint cannot be read, its
subscription reads `DEGRADED` with its last known `lag` (`0` when there is none); while the head
cannot be read, every subscription does. A `WARN` of `SubscriptionHealthContributor` names the cause
at once, and again every 5 minutes with the number of calls. `startOffset` can be a minute old after
a reset. A relay component that throws when it is asked reads `DEGRADED`, and its detail `failure`
names the class of the exception.

This part waits at most 2 seconds for the checkpoints and 2 seconds for the head, and sends each
store one statement at a time, however many probes ask. With sagas, the relay component `saga-types`
reads the saga types once a minute at most and waits 2 seconds for them; without an answer it reads
`DEGRADED` until a read succeeds. The connection test before these reads takes up to 3 seconds once
the pool has given a connection. **Give the readiness probe a `timeoutSeconds` of 10:** with the
default of 1 second a database that hangs takes every instance out of service by the timeout of the
probe. One wait is not in these 9 seconds: the one of the connection test for a connection from the
pool. A store with more checkpoints than it can read in 2 seconds, about 200 at 10 ms each, reports
the last ones as `DEGRADED`.

A read on a connection whose peer is gone may never return. After 30 seconds the check sends the
next one beside it. When three of one store are stuck and a fourth is due, it ends the oldest by
closing its connection, and once a read has ended, it ends all that began before it. So the entry
recovers within about 30 seconds after the database is back, and the connections return to the pool;
`saga-types`, which is read once a minute, takes about a minute.
Until then this part of the check holds at most 3 connections for each store: for the event store's
database 6, 3 for the checkpoints and 3 for the head, with sagas 3 more for their types, and 3 more
for each read-model store. HikariCP logs a `WARN` with a stack trace for each connection closed this
way. Set the driver's `socketTimeout` or TCP keepalives to end such reads sooner.

**Lag never makes the check `DOWN`.** Lag is measured against the checkpoint every replica shares:
a projection's own checkpoint — in `readmodel_checkpoint` for one routed to a read-model store, in
`subscription_checkpoint` for one routed to the event store's subscription checkpoint — and
`subscription_checkpoint` for an event subscription. Every replica reports the same value. A new projection replaying the
store from offset 0, a projection reset for a rebuild (see [Offset reset / rebuild
path](#offset-reset--rebuild-path)), or a large burst of appends puts it behind on all replicas at
once; a lag-driven `DOWN` would take every replica out of the readiness probe until the one active
consumer caught up, and a rolling deploy would never get a Ready pod. A subscription at or above the
threshold reads `DEGRADED` with its `lag` in the detail, and the `streamrune.subscriptions.lag`
gauge (events between the global head and the last committed offset) carries the same number — alert
on a sustained rise of that gauge. The threshold is one property, with the same key on Spring,
Quarkus and Micronaut:

```properties
# Lag, in events, at or above which a running subscription reads DEGRADED (default 1000, at least 1)
streamrune.subscription.health.lag-threshold=1000
```

> **The StreamRune check reflects real subscription health.** Projection runners register their
> subscription with `SubscriptionHealthContributor` and wrap the listener in
> `HealthTrackingEventListener`, so each subscription carries its own status rather than an
> always-`UP`. The same wiring emits the `streamrune.subscriptions.lag` gauge. On a bus with no
> health contributor wired (a single-instance / no-health setup) the check stays `UP` and the gauge
> is not emitted.

The details are:

- `eventStore.lastGlobalOffset` — the head of the event store, read once for this detail and for the
  lag of every subscription. While it cannot be read, `eventStore.error` stands in its place with the
  message of the failure, or `no answer in time`; it does not change the status.
- `subscription.<name>` — `state`, `lag`, `errorCount`, `status`, `role`, one per registered
  subscription, and `store` for a projection: the checkpoint target its checkpoint lives in and its
  lag is measured against (the read-model store it is routed to, such as `postgres`, or
  `subscription_checkpoint`). `begun` tells whether a start is recorded, and `startOffset` is the
  offset it began after, `0` for the first event. `reason` says in words why the entry is
  `DEGRADED`, several causes separated by `; `, and is absent otherwise. Quarkus reports each detail as a flat key, `subscription.<name>.<detail>`.
  `role` is the subscription's role under its single-active-consumer lease:
  `UNGATED` (it takes no lease and delivers on every replica), `LEADING` (this replica holds the
  lease and delivers), `STANDBY` (another replica holds it, or none does; this one waits to take
  over) or `NOT_REPORTED` (a registration that reports no role). A projection runner reports the
  role it plays under its own lease for its whole run: `STANDBY` until it takes the lease, then
  `LEADING` while it catches up and runs live — with a `DataSource` and the default
  `streamrune.subscription.single-active-consumer.enabled=true`, the only replica of an application
  reads `LEADING`, and with the lease switched off `UNGATED`. A scheduled projection takes its
  lease at its first fire and reads `STANDBY` until then, on the only replica too. A standby is `RUNNING` and shares the
  leader's lag: with no errors of its own it reads `UP` while a replica leads, and every replica
  reads `DEGRADED` once the shared lag crosses the threshold. A subscription you build yourself reaches this list through `.healthContributor(contributor)` on
  `PollingEventSubscription.builder()`: it registers on
  `start()` and unregisters on `close()`, and it records each page its listener throws on as a
  delivery error (`errorCount`, `DEGRADED`) and clears the errors when a page is delivered, so do
  not wrap the listener in `HealthTrackingEventListener` as well. Its `errorCount` also counts the
  reads of the event stream that failed in a row, until a read succeeds. A standby subscription's run of errors ends with its lease: it reads `errorCount` 0 and counts afresh when it leads again. A projection runner's errors are the batches it dead-lettered or skipped, holes in the read model that standing by does not close: its entry keeps them, and stays `DEGRADED`, until it processes a clean batch. Its failed reads of the event stream count beside them, while it catches up, while it is live (through a live subscription that counts them) and in the drains of a scheduled projection; they end as a subscription's do, with a read that succeeds or with the lease. The integrations cannot find a subscription you build yourself
  otherwise.
- `relay.<component>` — `status` (`UP` / `DEGRADED` / `DOWN`), `started`, `alive`,
  `consecutiveFailures`, one per background relay. A relay is `DOWN` when it was started but its
  thread is not alive, `DEGRADED` while it is running with consecutive failed poll cycles; the
  table says what else a component reports. The outbox relay, the dead-letter retry
  runner, the saga timeout runner, the compensation retry sweeper and the retention sweepers read
  `DEGRADED` too when they were closed and started again from inside their own work and that work goes
  on for longer than the stop timeout: the restarted component waits for it and does nothing. The detail `waiting` says so, and is gone once that work has ended.
  (Quarkus flattens each detail into keys such as `relay.<component>.status`.)

| Relay component | Present when |
|---|---|
| `outbox-relay` | the outbox relay (`OutboxPoller`) is wired (`streamrune.outbox.enabled=true`). It also reads `DEGRADED` while its cycles complete and it delivers nothing: its last batch failed on the transport alone (the broker is down, an exchange or a topic is missing, no queue is bound), or a publish has run for longer than the claim lease. The detail `deliveries` says which. The first ends when a batch delivers an entry, or two poll intervals after the entries were due again (after their backoff of at most 60 s, or after the claim lease for an entry whose delivery was not confirmed), because another replica took them. It reads `DEGRADED` too while the transport has refused an entry at least 5 times in a row and delivers others; the relay's `WARN` names the entry. With several relays only the replica that failed it last may say so, so alert when any replica reads `DEGRADED`. See [Message-broker publishers](advanced/outbox.md#message-broker-publishers) for what a RabbitMQ entry can wait for |
| `dead-letter-retry` | the command dead-letter retry runner (`DeadLetterRetryRunner`) is wired |
| `saga-compensation-retry:<saga type>` | one per `SagaRunner`, named after its saga type, the name the saga declares (`sagaType()`), e.g. `saga-compensation-retry:order-fulfillment`. With `streamrune.saga.compensation-retry-enabled=false` the name carries a `:sampling-only` suffix — that sweeper re-drives nothing and only samples the saga backlog gauges. With the knob off **and** no `StreamRuneMetrics` wired, no sweeper is built at all and the component is **absent** — "not configured", not a failure. It reads `DEGRADED` while the sweeper selects sagas whose stored state this release cannot read; the detail `unreadableSagas` counts them, and [their compensations are not retried](advanced/saga.md#timeout-driven-compensation-and-compensating) until a release that reads them is deployed |
| `saga-timeout:<saga type>` | one per `SagaTimeoutRunner` bean, named after its saga type like the compensation-retry sweeper. Besides `DOWN` (its thread died) and `DEGRADED` on failing polls, it reads `DEGRADED` while a saga's timeout claim is deferred past the claim's wait: a step of that saga — a delivery dispatching its forward commands in this process — has not returned, and the claim is not made underneath it. That happens only when the forward fence of the saga's runner is off or the timeout runner is wired with `stepLock(...)`: with the fence on, the claim is made once the wait has passed. The log names the saga (a `WARNING` per poll). A restart of the process ends such a step and frees its lock; the first poll afterwards claims. It reads `DEGRADED` too while sagas past their deadline have a stored state this release cannot read: the detail `unreadableSagas` counts them, their deadlines are not enforced, and the other sagas of the type go on |
| `inbox-retention-sweeper`, `dead-letter-retention-sweeper`, `outbox-retention-sweeper`, `saga-dead-letter-retention-sweeper` | the framework's own retention sweepers. A sweeper whose retention is disabled never starts its thread and reads `UP` |
| `crypto-forget-listen` | the crypto engine is a `CachedCryptoEngine` whose forget channel listens for peers' forgets — the PostgreSQL channel (`PostgresCryptoForgetSignal`) the integrations wire whenever the cache is enabled and a `DataSource` is present, for every backend. It reads `DEGRADED` while this replica does not hear them: before its first `LISTEN` takes effect, from the moment its LISTEN connection fails until it is re-established, or when no LISTEN connection can be opened at all (the `Crypto-forget LISTEN disabled` WARN). A LISTEN connection whose server vanished without closing it is found by a liveness probe after 30 s without a notification, so that loss reads `UP` for about 35 s before it reads `DEGRADED`. A live database that cannot answer the probe within 5 s counts as lost too: while such a stall lasts the connection is replaced and the cache evicted about every 36 s (30 s of silence, the 5 s probe, the 1 s backoff and the time to connect), and the component flaps between `DEGRADED` and `UP` (safe for erasure; the cost is a cold cache). Several channels are reported as `crypto-forget-listen`, `crypto-forget-listen-2`, `crypto-forget-listen-3`, and so on; the same channel registered twice is reported once. Meanwhile the replica serves cached plaintext that a peer may have forgotten; when it hears again it evicts its whole plaintext cache (see [GDPR erasure](advanced/gdpr-erasure.md)), so a component that keeps switching between `DEGRADED` and `UP` also means a cache that keeps going cold. It reads `DOWN` once its listen thread has ended on a JVM `Error` — one a subscriber threw (an `OutOfMemoryError` while the engine evicted) or one of the listen loop's own: the thread does not reconnect, an `ERROR` names the channel, and the replica stays deaf to peers' forgets, its cache bounded by the write TTL alone, until it is restarted. A subscriber's `RuntimeException` is logged and the thread keeps listening. On SQLite the channel is the in-process one (`InProcessCryptoForgetSignal`), which has no connection to lose: it reads `UP` from the engine's start and `DOWN` once a subscriber's `Error` other than a `VirtualMachineError` ended it, with an `ERROR` in the log, until the replica is restarted (see [GDPR erasure](advanced/gdpr-erasure.md#on-the-sqlite-backend)). `alive` reads whether it listens. Through a transaction-pooling proxy (PgBouncer in transaction mode) the `LISTEN` returns and the probe is answered but no notification arrives: the component reads `UP` while the replica hears nothing — the LISTEN connection must reach PostgreSQL directly or through a session pooler. Absent without a crypto engine, with `streamrune.crypto.cache.enabled=false`, and without a `DataSource`. A `CachedCryptoEngine` of the application's own is reported when it is the `CryptoEngine` bean, or once the application calls `BackgroundRelayHealthContributor.registerCryptoEngine(engine)`, which registers the channel and the engine's `crypto-plaintext-cache`; `registerCryptoForgetSignal(signal)` registers the channel alone, so an engine registered only that way has no `crypto-plaintext-cache` component. Either registers no `crypto-forget-listen` for a channel whose `isSubscribed()` is `false`, the `CryptoForgetSignal` default, so a custom channel is reported only when it implements `isSubscribed()` and `isListening()` |
| `crypto-plaintext-cache` | the crypto engine is a `CachedCryptoEngine` with a forget channel (PostgreSQL's or SQLite's; not `CryptoForgetSignal.NOOP`), registered with its channel by the same call. `UP` while the engine uses its cache. `DOWN` once the engine has stopped using it: the eviction a peer's forget required threw and the eviction of the whole cache in its place threw too, or the eviction of the whole cache when the channel started listening threw. A cache that cannot evict may hold a forgotten subject's plaintext, so from then on every decrypt goes to the key store and nothing is read from or stored in the cache (`CachedCryptoEngine.isCacheDisabled()`); an `ERROR` says so once. Decrypts keep working, at the key store's cost. It stays `DOWN` until the replica is restarted. When only the eviction of one subject throws, the engine evicts everything and the component stays `UP`. The caches of several engines are reported as `crypto-plaintext-cache`, `crypto-plaintext-cache-2`, and so on. Absent wherever `crypto-forget-listen` is absent, except that a channel whose `isSubscribed()` is `false` still has its engine's cache reported. An engine of the application's own that is not the `CryptoEngine` bean has its cache reported only once the application calls `BackgroundRelayHealthContributor.registerCryptoEngine(engine)`; `registerCryptoForgetSignal(signal)` reports the channel alone |
| `sse-event-feed` | the Server-Sent Events endpoint is enabled (`streamrune.sse.enabled=true`) and the integration runs its feed (`SseEventFeed`); see the Server-Sent Events entry of the [Security checklist](#security-checklist) for what `DOWN` means there and how the feed is started again. A feed of the application's own is present once the application registers it |
| `event-notify-listen` | the backend is `postgres` (with a `DataSource`) and the integration builds the `AppendSignal` bean, a `PostgresAppendSignal`: the one `LISTEN` connection that wakes the subscriptions on `NOTIFY` (see [Push delivery](#push-delivery-listennotify)). Its detail `state` reads `listening`, `connecting` (no connection yet, or a reconnect, for less than 30 s), `reconnecting` (without a connection for longer, still trying), `stopped` (not started yet: the runners' start opens it; closed; its `LISTEN` pool could not be opened; or its listen thread ended) or `disabled` (`streamrune.subscription.listen-notify.enabled=false`). It reads `DEGRADED` while `reconnecting` or `stopped` and `UP` otherwise, never `DOWN`: the subscriptions keep delivering on their polling interval. Absent on `sqlite`, when nothing in the application waits on the bean (no `CONTINUOUS` projection, saga subscription, outbox relay or SSE feed), and when the application declares its own `AppendSignal` bean; a `PostgresAppendSignal` of the application's own is reported once it calls `BackgroundRelayHealthContributor.registerPushListener(signal)` |
| `saga-types` | the integration keeps sagas (`streamrune.saga.enabled`, with a saga store or a saga runner): the watch over the stored saga types (`SagaTypeWatch`). It reads `DEGRADED` while sagas that are not over, or saga dead letters, wait under a saga type that no `SagaRunner` of the process drives, `streamrune.saga.other-service-types` does not list and no other process holds the lease `saga:<type>` of — a type a process of another release drove when this one started, after that process stopped — found by two reads in a row, so one read in a lease hand-over gap reports nothing; and while the stores cannot be read. Its detail `strandedSagaTypes` names the types, and an `ERROR` names them when they change. The next start of the process is refused for the same types; see [Type names](advanced/type-names.md). It is computed when the health is read, at most once a minute: a process whose health nobody reads reports nothing |

## Metrics and tracing

### Metrics

Provided by Micrometer via `StreamRuneMetrics` (`org.streamrune.core.metrics.MetricNames` is the
single source of truth — the table below tracks it):

| Metric name | Type | Description |
|---|---|---|
| `streamrune.commands.dispatched` | Counter | Total commands submitted |
| `streamrune.commands.succeeded` | Counter | Commands that completed successfully |
| `streamrune.commands.failed` | Counter | Commands that failed (after retries) |
| `streamrune.commands.duration` | Timer | Command execution duration |
| `streamrune.commands.retried` | Counter | Command retry attempts (optimistic-lock conflicts, lock acquisition failures). Tagged by `command.type` (the command's name in the bus's command type registry) |
| `streamrune.commands.short.circuited` | Counter | Commands short-circuited by an interceptor (not executed). Tagged by `command.type` (the command's name in the bus's command type registry) |
| `streamrune.commands.async.rejected` | Counter | `executeAsync` calls rejected past the in-flight admission budget (see [Async command admission control](#async-command-admission-control)) — the caller gets an already-failed future carrying `CommandBusOverloadedException`, no command was attempted. A rising rate means sustained overload; tune `streamrune.max-in-flight-async-commands` or add capacity |
| `streamrune.commands.in_flight` | Gauge | Commands currently admitted through `executeAsync` and not yet complete — the live numerator against the configured `streamrune.max-in-flight-async-commands` ceiling. First `VirtualThreadCommandBus` to register this gauge against a shared `MicrometerStreamRuneMetrics` wins; each of the three integrations wires one bus per context, so this is a note, not a caveat to plan around |
| `streamrune.dlq.published` | Counter | Commands published to the dead-letter queue. Tagged by `command.type` (the command's name in the bus's command type registry) so it joins `streamrune.dlq.exhausted` per command type — `exhausted / published` for one type is that command's permanent-loss rate through the DLQ. A failed command a saga dispatched, or a listener dispatched inside `StreamRuneContext.continuing`, is not published: it counts in `streamrune.commands.failed` only, and a continuation that keeps failing shows on its subscription (`consecutiveFailures()`, the `subscription.<name>` health detail) |
| `streamrune.dlq.exhausted` | Counter | Commands that exhausted every DLQ retry: the scheduled retry gives up on them, so the business operation is lost unless an operator acts, and its domain events were never produced. The default `DeadLetterRetryPolicy` keeps an exhausted entry in the queue for inspection and an operator's `retry`; only a policy with `discardAfterMaxRetries` deletes it. Counted once per entry, as it crosses `maxRetries`. A replay ended by an outage, a veto or an open circuit counts no attempt ([What counts as an attempt](advanced/retry-and-resilience.md#what-counts-as-an-attempt)), so an entry that meets only those never appears here. **Alert on this** (the command-path analog of `outbox.delivery_failed`). Tagged by `command.type` |
| `streamrune.dlq.pending` | Gauge | Current command dead-letter-queue depth (entries queued for retry/inspection), sampled by `DeadLetterRetryRunner` once per poll cycle, at its start (while it drains a backlog of full batches a sample can be about 11 poll intervals old) — a sustained rise means commands are failing faster than they are retried/resolved; alert alongside `dlq.exhausted`. It counts every queued entry — exhausted entries kept for inspection and entries awaiting an operator included — so alert on `dlq.awaiting_operator` for the latter |
| `streamrune.dlq.awaiting_operator` | Gauge | Command dead-letter entries the `DeadLetterRetryRunner` will never replay on its schedule and that are not exhausted: unkeyed entries under the default `streamrune.dead-letter.unkeyed-replay=operator-only` (on a bus without a command inbox, keyed ones too), and keyed entries first received longer ago than `streamrune.inbox.retention-max-age`. Each waits for an operator to discard it or retry it with `force`, and none ever reaches `dlq.exhausted`. **Alert on it above zero.** Sampled each poll cycle; untagged; stays at zero for a `DeadLetterQueue` without `countAwaitingOperator` |
| `streamrune.dlq.stale_replay_blocked` | Counter | Operator retries (`retry(commandId)` without `force`) the `DeadLetterRetryRunner` refused because the entry's command ran under an idempotency key and was first received longer ago than `streamrune.inbox.retention-max-age`, so the inbox might not deduplicate it. Nothing was executed. The schedule skips such entries without counting them here — they are in `dlq.awaiting_operator`; it counts one that reached that age while its replay waited. Tagged by `command.type` |
| `streamrune.dlq.reader_behind` | Counter | Dead-letter replays that failed because the replica running them is behind the stored schema (`RetryOutcome.READER_BEHIND`: the command's aggregate holds an event a newer release stored at a `schema_version` the replica's upcaster chain does not reach), on the schedule and on an operator's `retry(commandId)`. No attempt was counted: the entry keeps its attempt count, records the replay's time and is replayed again after its backoff. Expected while a rolling deployment of an event-schema change keeps the retry runner's lease on a replica of the previous release (see [Rolling out an event-schema change](#rolling-out-an-event-schema-change)); a rate that stays above zero after the rollout ended means the replica holding the lease is still behind. Tagged by `command.type` |
| `streamrune.dlq.unknown_command_type` | Counter | Dead-letter replays whose stored command type no command class of the release answers to (`RetryOutcome.UNKNOWN_COMMAND_TYPE`: a command renamed without keeping its stored name as a pin or an alias, a replica of an older release replaying an entry a newer one stored, a removed command), on the schedule and on an operator's `retry(commandId)`. Nothing was executed and no attempt was counted: the entry keeps its attempt count, records the replay's time and is replayed again after its backoff. The runner also names such stored names at `ERROR` when it starts. Tagged by `command.type` with the stored name |
| `streamrune.dlq.not_counted` | Counter | Dead-letter replays that ended for a cause outside the command (`RetryOutcome.NOT_COUNTED`), on the schedule and on an operator's `retry(commandId)`. No attempt was counted: the entry keeps its attempt count and is replayed again after its backoff, so it never appears in `dlq.exhausted`. Expected during an outage; alert on a rate that stays above zero, because a cause that does not end by itself needs an operator (see [What counts as an attempt](advanced/retry-and-resilience.md#what-counts-as-an-attempt)). Tagged by `command.type` and `reason`: `circuit_open`, `vetoed` (an interceptor), `outage` (the store or the key store), `payload` (a field or type this release does not know) |
| `streamrune.dlq.swept_rows` | Counter | Command dead-letter-queue rows swept by the housekeeping job |
| `streamrune.dlq.retry.consecutive_failures` | Gauge | Consecutive poll-cycle failures of the `DeadLetterRetryRunner` — `0` when healthy, rising while the runner is in backoff (DLQ store unreachable); a nonzero value means the runner is DEGRADED but still running |
| `streamrune.outbox.relay.consecutive_failures` | Gauge | Consecutive poll-cycle failures of the outbox relay (`OutboxPoller`) — `0` when the relay is healthy, rising while it is in backoff (store/broker unreachable). Written at the start of each cycle and whenever the count changes: at once when a cycle fails, and back to `0` as soon as the relay stores the outcome of a batch after a failure, inside a draining cycle rather than at its end. A cycle that stores a batch and then fails still counts as one more failure in a row, so the count and the relay's backoff keep rising across such cycles. The `outbox-relay` health component reads the same count live. Combine with the relay-liveness health check to catch a wholly dead relay thread |
| `streamrune.locks.wait` | Timer | Time spent waiting to acquire an aggregate lock |
| `streamrune.events.appended` | Counter | Total domain events persisted |
| `streamrune.events.replayed` | Counter | Events folded into aggregate state during reconstruction (the events after the snapshot, or the whole stream when none exists). `events.replayed / commands.dispatched` is the average replay depth — a rising ratio means the snapshot interval is too coarse |
| `streamrune.events.duration` | Timer | Event append duration — the whole `append` or `appendWithKey` call, its waits included, sampled on both the success and the failure path (a keyed zero-event inbox claim appends nothing and is not sampled) |
| `streamrune.events.append.permit.wait` | Timer | Time an append waited for a permit of its event store before it borrowed a connection, also when it gave up; one sample per flight, so an append that is sent again has several. The PostgreSQL store runs at most `streamrune.event-store.max-concurrent-appends` (default 4; `maxConcurrentAppends` on the factory) appends at a time; a rising wait means appends arrive faster than they commit. The wait is part of `streamrune.events.duration`. A store in group-commit mode has no permits and records none |
| `streamrune.events.append.retries` | Counter | Flights of appends refused because another transaction held a lock they need. Each is sent again after a pause, unless its append gives up there; that last refusal is counted too. Tagged by `reason`: `key` (the idempotency key's lock) or `fence` (the saga's) |
| `streamrune.events.append.batch.size` | DistributionSummary | Appends sent in one batch of a PostgreSQL event store in [group-commit mode](#group-commit-opt-in); one sample per batch that committed, so the count is the batches committed and the sum the appends sent. An append that follows another append of the batch (no idempotency key, the same stream and expected version as an append without a key in the batch, answered from that append's outcome) is not sent and not counted. A size that stays near 1 under load means either that the appends do not queue behind a running batch, and the mode brings nothing, or that they target the same few streams or keys, which `batch.deferred` then shows; a size at the cap (128) means appends queue faster than a batch commits |
| `streamrune.events.append.batch.deferred` | Counter | Appends a batch left for the next batch because their stream or idempotency key is already in it; an append left by several batches is counted by each, so the count per append is the number of batches an append waited for its stream or key. A rising ratio means more appends target the same few streams or keys, which a batch cannot take together |
| `streamrune.events.append.batch.redecided` | Counter | Batches another writer overtook (a deadlock, a serialization failure, or a version or key claimed meanwhile) that were decided again on the database's current state and sent again. A rising rate means other writers write the same streams, or use the same idempotency keys, through another event store or another instance |
| `streamrune.events.append.batch.split` | Counter | Batches sent again in two halves: the database refused the batch, and the halves find the append it refuses, or another writer overtook the batch twice in a row. Each refused append costs a few flights. A rate that rises with `batch.redecided` points at other writers; one that rises alone, at appends the database refuses, whose callers get a failure that names the cause |
| `streamrune.events.append.outcome.unknown` | Counter | Appends of an event store in group-commit mode whose batch lost its connection around the commit, so they may be stored; a single-flight append whose outcome is unknown is not counted. They are not sent again, and their callers get the failure; read the stream, or send the command again with its idempotency key, to learn whether it was stored. Any rise means the database or the network dropped a connection while committing. **Alert on this** |
| `streamrune.projections.processed` | Counter | Events processed by projections |
| `streamrune.projections.failed` | Counter | Projection processing failures, one per failed attempt: a batch that is retried counts once for each attempt. A read of the event stream that fails is not counted: it shows as `streamrune.subscriptions.lag` and a `DEGRADED` health entry |
| `streamrune.projections.dead_lettered` | Counter | Projection batches dead-lettered under the DLQ error strategy, counted once the checkpoint has moved past the batch — the read model advances **past** the failed range, so **alert on this** |
| `streamrune.projections.skipped` | Counter | Projection batches given up under the SKIP error strategy, tagged `projection.name`, counted once the checkpoint has moved past the batch. The range is recorded nowhere but in one WARN, so every increment is a hole in the read model that only a rebuild fills. **Alert on any increase** |
| `streamrune.projections.dead_letter_backlog` | Gauge | Current projection dead-letter backlog — total un-replayed dead-letter entries across all projections, sampled every 10 seconds by the projection runners (at the next tick by a scheduled one) and within a second or so after a dead-letter write. Unlike `projections.dead_lettered` (a counter fired once at dead-letter time), this is the standing depth: the runner advances the checkpoint **past** every dead-lettered range (read-model holes) and stays health-UP, so once a failure burst ends nothing else signals that N ranges are un-replayed. **Alert on any sustained nonzero value** — nothing but an operator removes an entry, by a replay or a discard. Fleet-wide (untagged) |
| `streamrune.projections.duration` | Timer | Projection processing duration |
| `streamrune.projections.delivery_mode` | Gauge (value 1) | One sample per started projection registration, INLINE included, tagged `projection.name` and `delivery.mode` — what each projection promises (see [Delivery modes](concepts.md#delivery-modes--what-a-projection-promises)). Alert when a projection you consider authoritative reports a mode other than `TRANSACTIONAL_LOCAL` |
| `streamrune.subscriptions.events.received` | Counter | Events received by subscriptions |
| `streamrune.subscriptions.delivery.latency` | Timer | Subscription delivery latency |
| `streamrune.subscriptions.lag` | Gauge | Events between the global head and the last committed offset |
| `streamrune.subscriptions.listener.reconnects` | Counter | LISTEN/NOTIFY listener reconnect attempts — a **rising** count signals a *flapping* push path. A LISTEN connection whose server vanished without closing it is detected by the listener's liveness probe and counts here too. It cannot tell you the push path is **dead**: a listener that failed at startup never increments it and one that exhausted a finite reconnect cap stops incrementing it, so both read exactly what a perfectly healthy listener reads. For a dead push path use the subscription health signal below, not this counter |
| `streamrune.tracing.failures` | Counter | Failures of the tracing that StreamRune caught, tagged `operation` (`enabled`, `start`, `startChild`, `propagating`, `setAttribute`, `recordSuccess`, `recordError`, `link`, `close`): a sampler or a span processor of the OpenTelemetry SDK, or a `StreamRuneTracing` of your own, threw, and the traced work went on without the span. OpenTelemetry SDK 1.69 or newer catches a span processor's failure itself, unless it is a `LinkageError`, a `VirtualMachineError` or a `ThreadDeath`, and logs it under its own logger, so such a failure never reaches this counter. A correct tracing never throws — **alert on any nonzero value**: spans are being lost. The first failure also logs a `WARN` (logger `org.streamrune.runtime.GuardedTracing`), later ones at most once per five minutes; when counting the failure throws too, the exception of that `WARN` carries the metrics failure as suppressed. Counted in the `StreamRuneMetrics` of the component whose tracing failed: the metrics bean under an integration, the `metrics(...)` of the builder in hand-built wiring. A component built without metrics (a locker made with `traced(tracing)` alone, a builder with no `metrics(...)`) logs the failure and counts nothing |
| `streamrune.snapshots.created` | Counter | Snapshots created |
| `streamrune.snapshots.refused` | Counter | Snapshot saves refused because a GDPR forget purged the stream's snapshot after the command loaded it; nothing was written and the next command snapshots again. Nonzero means forgets raced commands on the same aggregates |
| `streamrune.snapshots.loaded` | Counter | Snapshots loaded during aggregate reconstruction |
| `streamrune.snapshots.discarded` | Counter | Stored snapshots discarded on load — the aggregate is rebuilt by replaying all events instead of wedging. Tagged by `reason`: `deserialize_failure` (the payload could not be deserialized — a plain Jackson/IO failure, e.g. an aggregate-state field renamed/removed without a snapshot-version bump) or `migration_failure` (a registered `SnapshotMigration` step threw). Expected near-zero; a nonzero rate flags a snapshot-schema evolution mistake |
| `streamrune.crypto.subject_redacted` | Counter | A decrypt fell back to the `[REDACTED]` tombstone because the subject's key was erased. Expected at a low, steady rate, and a high one while a projection is rebuilt. A key that is missing without a record of its erasure does not count here: the reader fails and waits. For an empty or wrong key store alert on `streamrune.subscriptions.lag`, on projections and subscriptions that stay `DEGRADED`, and on `streamrune.dlq.not_counted` with the reason `outage` or `circuit_open`; `streamrune.projections.failed` does not count a read of an event that fails. An engine of your own that throws `KeyNotFoundException` for a key it lost shows as a spike |
| `streamrune.crypto.keystore_systemic_failure` | Counter | Many distinct subjects were redacted with no successful decrypt in between. Emitted once per episode alongside an `ERROR` log. With the shipped engines, which redact only with a record of the erasure, it means that many subjects were erased or that the tombstones name subjects nobody erased, and it does not report a lost key store (see the row above); with an engine of your own it can mean an empty or wrong key store — **look into any nonzero value** |
| `streamrune.crypto.encrypt_self_check_failed` | Counter | A crypto engine discarded an encryption whose result did not decrypt to the plaintext with an independent cipher, or whose check failed. The engines verify every encryption before they return it, so a wrong cipher result is never returned: the engine throws the transient `CryptoOperationException` and the caller retries. A correct encryption never fails the check — **alert on any nonzero value**: it is a wrong cipher result, whatever its cause, and worth reporting; each occurrence also logs a `WARN` |
| `streamrune.crypto.decrypt_retried` | Counter | A decryption failed its authentication tag and the engine retried it once with a fresh cipher. Tagged by `outcome`: `RECOVERED` — the retry read the value, so a transient fault failed the first attempt; normal operation never produces one — **alert on any nonzero value**; `FAILED` — the retry failed too: the value is corrupted, tampered or written under another key and stays the deterministic `CryptoMappingException`. Each occurrence logs a `WARN` with its outcome |
| `streamrune.gdpr.purge_failed` | Counter | A GDPR right-to-erasure read-model purge FAILED after the subject's key was already crypto-shredded — unencrypted derived PII may remain in that read model (an Article-17 gap that must not be reported as fully erased). Terminal and alert-worthy — **page on any nonzero value**. Tagged by `purger` |
| `streamrune.queries.dispatched` | Counter | Queries dispatched on the query bus |
| `streamrune.queries.duration` | Timer | Query handling duration |
| `streamrune.queries.cache.hits` | Counter | Query results served from the query cache |
| `streamrune.queries.cache.misses` | Counter | Query cache misses (result computed by the handler) |
| `streamrune.saga.quarantined` | Counter | Events quarantined into the saga dead-letter store — every entry the saga runner writes, whatever the cause: a poison event, or one of the holds counted by `saga.event_held` and `saga.skipped_while_faulted`. Tagged by `saga.type` |
| `streamrune.saga.faulted` | Counter | Sagas that transitioned into `FAULTED`, from any path (step execution, the saga runner's poison handler, the compensation-retry sweeper giving up, the timeout runner) — **alert on this** to detect faulted sagas (see [Operations runbook](#operations-runbook-faulted-sagas) below). Tagged by `saga.type` |
| `streamrune.saga.skipped_while_faulted` | Counter | Correlated events delivered to an already-`FAULTED` saga and therefore **recorded instead of processed**. A strict subset of `saga.quarantined`, as is `saga.event_held`, so `quarantined − skipped_while_faulted − event_held` is the genuine-poison count (a NEW defect, a forward command quarantined for a type name or a registration, or a start event that met another saga type's row — except the event path's refusals to resume a compensation episode older than the command-inbox retention window, which go through the same poison handler and are recognizable by the entry's error type `org.streamrune.runtime.SagaStaleCompensationEpisodeException`) while this series is the **blast radius** of a fault you already know about — a rising rate means business events are piling up behind a halted saga, i.e. how urgent the pending `SagaDeadLetterReplayer.replayAll(sagaId)` is. Replayed events are not counted, nor is an event already recorded when its page is delivered again — the poison event itself, or an event held before — whose entry is kept as it is. Tagged by `saga.type` |
| `streamrune.saga.event_held` | Counter | Correlated events **held** — recorded in the saga dead-letter store instead of processed — because their known saga cannot consume them yet. Tagged by `saga.type` and `hold.reason`: `GENESIS_PENDING` (the saga's start step has not committed), `BACKLOG_PENDING` (the saga already owns dead-letter entries, and later events wait behind them), `BEFORE_START` (the saga has no row but already owns a dead-letter entry). A strict subset of `saga.quarantined`; the `FAULTED` hold keeps its own series, `saga.skipped_while_faulted`. An event already recorded is not counted again when its page is delivered again. Every held event waits for a `SagaDeadLetterReplayer.replayAll(sagaId)` |
| `streamrune.saga.event_dropped` | Counter | Correlated events **dropped** because their saga has no state and no dead-letter entry. Tagged by `saga.type`. Expected for a while after a saga began at the head of the event store ([Where a subscription starts](advanced/subscription-lifecycle.md#where-a-subscription-starts)): these events belong to sagas that would have started before it. A rate that does not fall means that `correlateByEventData` names sagas no start event creates |
| `streamrune.saga.replay_deferred` | Counter | Dead-letter entries a `replayAll` drain deferred behind a saga genesis that is not applied yet, without feeding them (outcome `SAGA_ROW_PENDING`). Never a `saga.replayed` sample. Tagged by `saga.type` |
| `streamrune.saga.compensation` | Counter | Saga compensation attempts, tagged by `saga.type` and `outcome`: `COMPENSATED` and `FAILED` (terminal), `RETRY` (a transient failure — the saga stays `COMPENSATING` for a resume) and `RETRY_REFUSED` (every failed compensation command attempted nothing — refused admission by an open circuit breaker, a closing bus or an interceptor veto, or refused by a replica behind the stored schema of its aggregate; the saga also stays `COMPENSATING`). A dashboard that counts only `outcome="RETRY"` misses the refused attempts |
| `streamrune.saga.compensation_retries` | Counter | Compensation episodes re-driven out of band by `SagaCompensationRetrySweeper` — a no-timeout saga whose compensation failed transiently. A sustained nonzero rate means compensations are not completing on the first attempt; alert alongside `saga.faulted`. Counts only re-drives that actually dispatched: one refused admission wholesale (open circuit breaker, closing bus, interceptor veto) is not counted — it shows as `saga.compensation{outcome="RETRY_REFUSED"}` and an INFO log line. Tagged by `saga.type` |
| `streamrune.saga.cas_conflicts` | Counter | Optimistic-concurrency (CAS) conflicts while persisting saga state, tagged by `saga.type` |
| `streamrune.saga.compensation_under_forward_step` | Counter | Compensation episodes opened underneath a forward saga step that executed a command — by a timeout claim the step lock does not hold back (a timeout runner on another node, or one given a lock of its own), by a delivery on another node whose own command was rejected, or by a step nested on the thread of that step. The compensation is computed from a state that does not include the step. The sample says that this happened, not in which order the step's command and the compensation were stored: a command stored before the compensation ran is what a cancel/void compensation covers, one stored after it is undone by nothing. With the forward fence on (the default), a command the step dispatched after the claim was refused, so the sample means commands stored before the episode opened — what a cancel/void compensation covers — and the line beside it is an `INFO`; `saga.forward_commands_fenced` is the signal of the race. One sample per step, beside a line that names the saga type, the saga id, the event's offset and the number of forward commands the step executed: `INFO` with the fence on, `WARNING` with it off. **Alert on any increase only for runners built with `forwardFence(false)`**, and inspect the target aggregates of that saga for an effect its compensation did not undo — see the [runbook](#operations-runbook-a-compensation-episode-opened-under-a-forward-step). Tagged by `saga.type` |
| `streamrune.saga.forward_commands_fenced` | Counter | Forward saga commands the event store refused at their commit because the saga left its forward phase while the step was in flight — a compensation episode opened, or the saga ended (see [Timeout-driven compensation](advanced/saga.md#timeout-driven-compensation-and-compensating)). The command stored nothing, and the step went on from the saga row: it resumed the episode or stopped at the ended saga. One sample per refused command, beside an `INFO` line naming the saga. No alert is needed — a refused command leaves nothing to undo; a rate that climbs means compensations open while steps are still running, most often a saga `timeout()` shorter than the steps it bounds. Tagged by `saga.type` |
| `streamrune.saga.delivery_retried` | Counter | Saga steps run again in place after the saga row's compare-and-swap was lost to another writer — a twin delivery, a deadline claim, another process (see [Concurrency](advanced/saga.md#concurrency)). One sample per run again, at most two per event; the step reads the row that won and routes the event on it, without a backoff and without the subscription redelivering the page. No alert is needed — a steady rate means several writers meet on the same sagas: every replica delivering a saga type, or deadlines falling inside steps. Tagged by `saga.type` |
| `streamrune.saga.steps.in_flight` | Gauge | Saga steps running right now across the runner's pages: started and not yet finished. Reported only by a runner with a parallelism above 1, at every step start and end; each page removes its own share when it ends, so the gauge is 0 once every page has ended. A runner bound to k subscriptions can have k pages in flight, so the gauge can read up to k times the parallelism. It counts steps only: the timeout runner's deadline claims share the steps' slots but are not counted here, and a step that waits for a slot a claim holds counts as in flight. A value that stays at the parallelism limit while `streamrune.saga.page.pending` is above zero means the page is limited by the number of concurrent steps, not by the number of sagas. Tagged by `saga.type` |
| `streamrune.saga.page.pending` | Gauge | Saga steps of the runner's pages in hand that have not started yet — the queue behind the running steps, across the runner's pages; reported together with `streamrune.saga.steps.in_flight`, by a runner with a parallelism above 1 only; each page removes its own share when it ends (also a page that stopped with steps not started). Tagged by `saga.type` |
| `streamrune.saga.page.effective_parallelism` | DistributionSummary | For each page whose steps ran on more than one thread (a runner with a parallelism above 1, a page with steps of at least two sagas; a page with steps of one saga has no sample): the sum of its step times divided by the page's wall time. Near the runner's parallelism the workers are busy; near 1 while the subscription lags, the page waits for one long saga. The median is published: the `quantile="0.5"` series on Prometheus; on a registry without native percentiles, a gauge named like this meter with `.percentile` appended, tagged `phi="0.5"`. Tagged by `saga.type` |
| `streamrune.saga.page.failed` | Counter | Pages of saga steps that ended with a failure, one per failed page of a runner with a parallelism above 1, also a page that ended at an unroutable event because its quarantine write failed (none for an `Error` or an interrupted delivery). The WARN beside it is written for the first failed page, then at most once per 5 minutes with the number of pages since; the counter counts every one. The `stop` tag is `connection` when the failure the page stopped on (or, when it did not stop, the one it threw) is connection-class — a lost database connection, a pool that handed out none in time, a server that shuts down, refuses the login or has no connection or disk space left — `third_failure` when three or more steps of the page failed, `none` otherwise. Tagged by `saga.type` and `stop` |
| `streamrune.saga.compensating` | Gauge | Current `COMPENSATING` backlog (refunds/stock releases not yet completed), sampled by `SagaCompensationRetrySweeper` once per cycle, at its start (while it drains a backlog of full batches a sample can be about 11 retry intervals old) — a sustained rise means compensations are not completing (a stalled/dead saga driver or a stuck downstream). Sampled whenever sagas are enabled and a `SagaRunner` bean exists: `streamrune.saga.compensation-retry-enabled=false` only switches the sweeper to sampling-only (the re-drive stops, the sample does not). Tagged by `saga.type` |
| `streamrune.saga.timed_out` | Gauge | Sagas picked up by the first query of `SagaTimeoutRunner`'s most recent poll cycle — sampled once per cycle, at its start, so while a backlog drains (full batches follow each other at once for up to 10 poll intervals) it can be about 11 poll intervals old — forward timeouts plus `COMPENSATING` re-picks, bounded by its batch size (and two more for each saga whose claim the poll defers or whose state this release cannot read, which takes no slot), each population getting at least half the batch when both are backlogged — a sustained nonzero value means they are not being drained: a stalled runner, timeouts arriving faster than compensation completes, or re-picked episodes whose compensation keeps failing (compare `streamrune.saga.compensating`). Tagged by `saga.type` |
| `streamrune.saga.timeout_claims_deferred` | Counter | Timeout claims `SagaTimeoutRunner` did not make because a step of the saga was in flight in its process: one sample for each saga past its deadline that a poll passes over. The claim is not made underneath a delivery that is dispatching that saga's forward commands; the saga stays selected, holds no slot of the batch, and is claimed by the first poll that finds it free. A few samples around a deadline are a delivery that happened to be in flight. With the forward fence of the saga's runner on (the default), the samples of one saga stop at the bounded wait: the poll that waited claims underneath the step, logging an `INFO`, and the step's later forward commands are refused. With the fence off, or for a timeout runner wired with `stepLock(...)`, **alert on a rate that persists**: a step of that saga has not returned — one forward command that hangs, or attempts that follow each other without a gap — and its deadline is not enforced in that process meanwhile (the `saga-timeout:<saga type>` health component reads `DEGRADED`, and a `WARNING` per poll names the saga). Look at the command bus and the aggregate the saga is dispatching to; a restart of the process ends such a step and frees its lock. Tagged by `saga.type` |
| `streamrune.saga.faulted_backlog` | Gauge | **Stranded recovery handles**: the saga dead-letter entries the retention guard currently protects — entries whose owning saga row is `FAULTED` or carries the dead-letter shield (`dead_letter_pending`), named entries whose saga has no row at all, and every null-saga entry the replayer has resolved to a target (`target_saga_id`). Sampled by `SagaDeadLetterRetentionSweeper` each cycle. This is the retention guard's exact complement **minus the age filter** — the question is "how many recovery handles are stranded right now?", not "how old are they?", so an entry too young to be a prune candidate is counted. Because the guard protects that population rather than pruning it, it grows silently — `saga.faulted` fires once at fault time and is not a standing depth. **Alert on any sustained nonzero value**: every unit is a halted or held business process waiting on an operator drain or discard. Fleet-wide (untagged); not sampled while dead-letter retention is disabled, and disabled for a `SagaDeadLetterStore` that does not implement `countFaultedBacklog` |
| `streamrune.saga.faulted_rows` | Gauge | Current count of saga rows sitting in `FAULTED`, per saga type, sampled by `SagaCompensationRetrySweeper` each cycle (also with `compensation-retry-enabled=false` — sampling-only mode). The **full** halted population — whereas `saga.faulted_backlog` counts dead-letter entries, the framework's automatic quarantine paths fault a saga with **no dead-letter entry at all** (stuck-compensation give-up, stale/past-dwell timeout, a `compensate()` that threw on a sweeper/timeout resume), and those show on no other standing series. **Alert on any sustained nonzero value**; read together with `saga.faulted_backlog` (the entries a drain can work off). Tagged by `saga.type` |
| `streamrune.saga.replayed` | Counter | `SagaDeadLetterReplayer` steps, tagged by `saga.type` and `outcome` (`REPLAYED`/`STILL_POISON`/`ENTRY_NOT_FOUND`/`EVENT_NOT_FOUND`/`STALE_REDRIVE_BLOCKED`/`STALE_COMPENSATION_BLOCKED`/`TARGET_PENDING`/`OLDER_ENTRY_PENDING` — see the [outcome table](#replay)). A deferral (`SAGA_ROW_PENDING`) is never a sample here; it is counted by `saga.replay_deferred` |
| `streamrune.saga.forced_stale_resume` | Counter | Stale compensation episodes an operator **forced** to resume: a `SagaDeadLetterReplayer.replay(..., true)` / `replayAll(sagaId, true)` feed, or a `resumeFaulted(sagaId, true)`, reached the step executor over a compensation episode older than `streamrune.inbox.retention-max-age`, and the executor honoured the operator's at-least-once acknowledgement instead of refusing the resume. Every sample is an episode whose already-succeeded compensations may have re-executed (their dedup keys were pruned) — each should match a reconciliation someone performed. Recorded on the `SagaRunner`'s metrics; a forced feed over a fresh episode is not counted. Tagged by `saga.type` |
| `streamrune.saga.resume_faulted` | Counter | `SagaDeadLetterReplayer.resumeFaulted` calls — the operator resume of a give-up-faulted compensation episode — tagged by `saga.type` and `outcome` (`RESUMED`/`STILL_POISON`/`NO_PROGRESS`/`STALE_COMPENSATION_BLOCKED`/`SAGA_NOT_FOUND`/`NOT_FAULTED`/`FORWARD_FAULT`/`ENTRIES_PENDING` — see [Resume a give-up fault](#resume-a-give-up-fault)). Refusals are samples too |
| `streamrune.saga.compensate_faulted` | Counter | `SagaDeadLetterReplayer.compensateFaulted` calls — the operator compensation of a forward-faulted saga with no dead-letter entry left — tagged by `saga.type` and `outcome` (`TERMINAL`/`COMPENSATING`/`POISON`/`CLAIM_LOST`/`SAGA_NOT_FOUND`/`NOT_FAULTED`/`COMPENSATION_FAULT`/`ENTRIES_PENDING` — see [Compensate a stranded forward fault](#compensate-a-stranded-forward-fault)). Refusals are samples too; every other sample is an undo an operator decided on |
| `streamrune.saga.dead_letters_swept` | Counter | Saga dead-letter rows swept by `SagaDeadLetterRetentionSweeper` |
| `streamrune.inbox.replay_hits` | Counter | Commands recognized as replays via the command inbox and not re-executed |
| `streamrune.inbox.swept_rows` | Counter | Command-inbox rows swept by `InboxRetentionSweeper` |
| `streamrune.outbox.swept_rows` | Counter | Outbox rows swept by `OutboxRetentionSweeper` |
| `streamrune.outbox.pending` | Gauge | Current `PENDING` outbox backlog (events not yet delivered to the broker), sampled by `OutboxPoller` at the start of each poll cycle (while the relay drains a backlog a cycle lasts up to 10 poll intervals plus one batch, so the value can be that old) — a rising value flags a lagging or stalled relay *before* any entry exhausts its retry ladder, complementing `delivery_failed` |
| `streamrune.outbox.in_flight` | Gauge | Current `IN_PROGRESS` outbox count, sampled by `OutboxPoller` at the start of each poll cycle (up to ~11 poll intervals old while a backlog drains) — entries claimed for delivery whose transport outcome is unknown (e.g. a load balancer accepting and resetting the connection after the receiver processed the request but before the response returned). During a sustained post-hand-off transport outage this is the **only** series that moves: `outbox.pending` reads ~0 (entries are `IN_PROGRESS`, not `PENDING`) and `delivery_failed` never fires (an in-flight outcome burns no retry attempt). **Alert on it staying high for longer than about 11 poll intervals** — see [outbox.md's "Alert on `streamrune.outbox.in_flight`"](advanced/outbox.md#alert-on-streamruneoutboxin_flight-not-only-on-streamruneoutboxpending) |
| `streamrune.outbox.in_flight_horizon_violation` | Counter | An `OutboxPublisher` contract violation caught at delivery time: `classifyFailure` returned `IN_FLIGHT` while the publisher's `inFlightHorizon()` still reports the `ZERO` default, so the claim lease was never validated against the transport's real in-flight window. The poller fails safe (it holds the claim for the full lease), but any nonzero rate means that custom publisher must override `inFlightHorizon()` with an honest bound. Incremented once per held entry |
| `streamrune.outbox.delivery_failed` | Counter | Outbox entries that reached terminal `FAILED` after exhausting retries — alert on this (see the [outbox-FAILED runbook](#operations-runbook-outbox-failed-entries) below) |
| `streamrune.outbox.blocked_aggregates` | Gauge | Distinct non-null streams with an unresolved `FAILED` entry — blocked on a strict channel, gapped on an availability-first one; ticket when > 0 for longer than about 11 poll intervals. Sampled by `OutboxPoller` at the start of each poll cycle, which lasts up to 10 poll intervals plus one batch while the relay drains a backlog |
| `streamrune.outbox.blockage_age_seconds` | Gauge | Age of the oldest unresolved `FAILED` entry of any aggregate, `0` when none; **the primary alert**, e.g. > 900 s; rises until that entry is replayed or skipped (see the [outbox-FAILED runbook](#operations-runbook-outbox-failed-entries) below). Sampled by `OutboxPoller` at the start of each poll cycle (up to ~11 poll intervals old while a backlog drains) |
| `streamrune.outbox.skipped` | Counter | Operator skips, one per row; a rising rate means messages are dropped routinely — review the mapper or the consumer |
| `streamrune.outbox.skipped_swept` | Counter | `SKIPPED` rows pruned by `OutboxRetentionSweeper`; `FAILED` rows are never swept |
| `streamrune.outbox.replayed` | Counter | `FAILED` outbox entries reset to `PENDING` by `OutboxFailedReplayer` |

Recording a sample is best effort, like tracing. When the `StreamRuneMetrics` throws (a meter
filter or a tag limit of the registry, a `NoClassDefFoundError` after a bad deployment, a
defect in an implementation of your own), the runtime's components (the command bus, the
projection and saga runners, the subscriptions, the outbox poller, the sweepers, the query
buses, and the read path and subscriptions the stores use) and the PostgreSQL LISTEN listener
lose the sample, and the work goes on with its true outcome: a committed command returns its
result, so a caller does not retry it and append its events twice. The crypto engines and
`CryptoShreddingModule` keep the same rule with a guard of their own, which logs under
`org.streamrune.crypto.CryptoMetricsGuard`: a decryption keeps its result, a failed self-check
stays transient, and a forgotten subject's field is still redacted. The one exception is
a `VirtualMachineError` (`OutOfMemoryError`, `StackOverflowError`, `InternalError`,
`UnknownError`), which reaches the caller; when the work is already failing with an exception
it carries that exception as suppressed, and when the work is failing with an `Error` the work's
`Error` stays the one thrown. Each failure is logged at `WARN` by
`org.streamrune.runtime.GuardedMetrics`, naming the operation and the component (with the
projection, subscription or saga type it serves): the first at once, then at most once per five
minutes per component, with the number of failures since.

An `Error` that still leaves a command whose outcome stands (one thrown by an interceptor's
`after()`, by a lock release, by the snapshot taken after the append, or a
`VirtualMachineError` of the metrics) is the outcome the caller sees. The command is not
counted failed and its interceptors get `after()`, not `onError()`; the bus logs one `ERROR`
naming the stream and the version the command reached and what that outcome was. Events a
command committed stay committed, and a caller that retries it without an idempotency key
appends them again.

Key tags: `command.type`, `event.type`, `stream.id` (log/exemplar correlation only — never a metric
tag, unbounded cardinality), `projection.name`, `subscription.name`, `query.type`, `saga.type`
(bounded: the name the saga declares, the value `saga_state.saga_type` holds: one series per
saga), `outcome` (bounded:
enum name).

**One metric name, one label set.** Every series StreamRune emits under a given
metric name carries the same label keys — Prometheus maps a metric name onto one family and rejects
mixing shapes within it, and a mismatched series is silently dropped from the scrape rather than
reported. Where a call site has no value for a family's dimension it reports the literal `unknown`
rather than omitting the label. In the default wiring you will therefore see
`streamrune_commands_dispatched_total{command_type="unknown"}` and
`streamrune_events_appended_total{event_type="unknown"}`: the command bus counts dispatches and
appends fleet-wide and does not break them down by type. That is the metric behaving as designed,
not a misconfiguration. Aggregates (`sum(rate(streamrune_commands_dispatched_total[5m]))`) are
unaffected, and if a future release starts reporting the real type, traffic simply moves out of the
`unknown` bucket — the metric's shape, and the dashboards written against it, stay valid.

The command-type family follows the same rule the other way round: `commands.retried`,
`commands.short.circuited` and `dlq.published` are registered at startup as a
`command_type="unknown"` zero series and then carry the real `command.type` on every sample, and
`dlq.exhausted`, `dlq.stale_replay_blocked`, `dlq.reader_behind`, `dlq.unknown_command_type` and `dlq.not_counted` register each type on first use. Write queries over them as
`sum(rate(streamrune_commands_retried_total[5m]))` for the total or
`sum by (command_type) (rate(streamrune_commands_retried_total[5m]))` per type — a bare `rate(...)`
returns one series per command type.

### Tracing

Every span name and attribute key below is a constant or a name helper of
`org.streamrune.core.tracing.TraceAttributes`, plain strings with no OpenTelemetry type. The
emitters' tests assert the emitted name and the **exact** attribute-key set against them, and a
doc-lint test holds this table to them — the span-side equivalent of the `MetricNames` guard, so
this table cannot drift from what is actually exported. All StreamRune span attributes carry the
`streamrune.` prefix. Span names are path-shaped (`command/PlaceOrder`, not `command.PlaceOrder`).

| Emitter | Span name | Kind | Attributes |
| --- | --- | --- | --- |
| `TracingCommandInterceptor` | `command/{CommandType}` | `INTERNAL` | `streamrune.command.type`, `streamrune.command.id`, `streamrune.aggregate.type`, `streamrune.aggregate.id`, `streamrune.stream.id`, `streamrune.command.rejection.type`, `streamrune.command.outcome` |
| `TracingEventListener` | `subscription/{name}/deliver` | `CONSUMER` | `streamrune.subscription.name`, `streamrune.batch.size` |
| `TracingProjectionDecorator` | `projection/{name}/process` | `INTERNAL` | `streamrune.projection.name`, `streamrune.batch.size` |
| `PostgresEventStore`, `InMemoryEventStore` | `eventstore/append` | `INTERNAL` | `streamrune.stream.id`, `streamrune.aggregate.type`, `streamrune.event.count`, `streamrune.expected.version`, `streamrune.outbox.entry.count`, `streamrune.append.outcome` |
| `PostgresEventStore`, `InMemoryEventStore` | `eventstore/append/serialize` | `INTERNAL` | `streamrune.event.count` |
| `PostgresEventStore`, `InMemoryEventStore` | `eventstore/load` | `INTERNAL` | `streamrune.stream.id`, `streamrune.aggregate.type`, `streamrune.event.count`, `streamrune.snapshot.used` |
| `PostgresEventStore`, `InMemoryEventStore` | `eventstore/load/deserialize` | `INTERNAL` | `streamrune.event.count`, `streamrune.upcast.count` |
| `PostgresEventStore`, `InMemoryEventStore` | `eventstore/snapshot/load` | `INTERNAL` | `streamrune.stream.id`, `streamrune.stream.version`, `streamrune.snapshot.outcome` |
| `PostgresEventStore`, `InMemoryEventStore` | `eventstore/snapshot/save` | `INTERNAL` | `streamrune.stream.id`, `streamrune.stream.version`, `streamrune.snapshot.outcome` |
| `PostgresEventStore`, `InMemoryEventStore` | `eventstore/read` | `INTERNAL` | `streamrune.event.count`, `streamrune.read.kind` |
| `PgAdvisoryLocker`, `LocalStripedLocker` | `lock/acquire` | `INTERNAL` | `streamrune.stream.id`, `streamrune.lock.outcome` |
| `OutboxPoller` | `outbox/relay` | `INTERNAL` | `streamrune.batch.size`, `streamrune.outbox.published`, `streamrune.outbox.failed` |
| `OutboxPoller` | `outbox/publish` | `PRODUCER` | `streamrune.outbox.entry.id`, `streamrune.outbox.payload.type` |
| `SagaRunner` | `saga/{SagaType}/step` | `INTERNAL` | `streamrune.saga.type`, `streamrune.saga.id`, `streamrune.saga.step.outcome` |
| `SagaRunner`, `SagaTimeoutRunner` | `saga/{SagaType}/compensate` | `INTERNAL` | `streamrune.saga.type`, `streamrune.saga.id`, `streamrune.saga.compensation.index`, `streamrune.command.rejection.type` |
| `SagaTimeoutRunner` | `saga/{SagaType}/timeout` | `INTERNAL` | `streamrune.saga.type`, `streamrune.saga.id` |

- `streamrune.stream.id` (`<type>:<id>`, for example `order:ord-42`) is set when the span starts,
  so a command that fails before committing carries its stream too.
- `streamrune.aggregate.type` and `streamrune.aggregate.id` are the two parts of that stream; both
  are absent for a command with no aggregate id.
- An attribute that holds an id passes `LogSanitizer.sanitizeForTrace`, which removes control,
  separator and format characters and cuts a longer value to its first 256 characters followed by
  `...`, 259 characters in all; an ordinary id is unchanged.
- **What a span carries, and what it does not.** No attribute is taken from an event payload, a
  metadata value, baggage, an `@Encrypted` value, a crypto subject id, a user id, a role or SQL.
  The ids in the table are exported as they are, so an id that names a person is in every trace
  of its aggregate: where the aggregate's id is the crypto subject (`@Encrypted(subjectId = …)`)
  or the caller's user id, `streamrune.aggregate.id` and `streamrune.stream.id` carry it, and a
  `ForgetSubjectService.forget` does not reach the trace backend. Choose ids that are not personal
  data, as the event store, which keeps them in plaintext columns, needs anyway. A failure exports
  the exception's own message, sanitized as free text and cut at 256 characters (`...` after it),
  with its type and its stack trace (the messages of its causes are left out); a message of yours
  must not quote personal data. A command its domain rejects exports the rejection's type only,
  never its message: its `command/…` span keeps the unset status, and when it is a saga's
  compensation command its `saga/{SagaType}/compensate` span is `ERROR` (a refused compensation
  is a failure of the saga) and records it by type too, as a `CompensationRejectedException`
  without a message around the rejection, with `streamrune.command.rejection.type`. A subscription's delivery span clears the OpenTelemetry baggage while its
  listener runs, so no caller's baggage, `role` included, travels with the listener's outbound
  calls; the listener reads an event's baggage from that event's metadata.
- **Which process emitted a span.** StreamRune's attributes name types and ids, never the process.
  With several replicas sending to one backend, give each its own resource attribute
  `service.instance.id`: `OTEL_RESOURCE_ATTRIBUTES=service.instance.id=$HOSTNAME` for the SDK
  and the Java agent, `management.opentelemetry.resource-attributes` on Spring Boot,
  `quarkus.otel.resource.attributes` on Quarkus. A saga step or a projection batch then shows the
  replica that led it.
- The `streamrune.` prefix is reserved for the framework. A module of your own, such as an event
  store for another database, emits the standard spans with these constants through
  `StreamRuneTracing`, and adds attributes of its own under a prefix of its own. The seam takes no
  `null`: no attributes is `SpanAttributes.empty()`, no link is `SpanLink.NONE` (the span starts
  without a link, so `NONE` never reaches an exporter) and leaving the baggage alone is
  `SpanBaggage.KEEP`; `SpanBaggage.replace(map)` replaces it, and an empty map clears it.
- The command bus writes the span of each command into the metadata of the events it appends,
  `EventMetadata.spanContext` (`SpanLink.NONE` when the command was not traced: no tracing, the
  command area off), and the spans that later handle those events link back to it through
  `SpanLink.of(metadata)`. The bus takes it from its own `command/{CommandType}` span, a command
  a saga or a continuation dispatches included, and never from a header, the request context or
  baggage: the metadata's `traceId` is the caller's `X-Trace-Id` and never builds a link. The span
  id of `spanContext` is the command span's own; its trace id follows the OpenTelemetry context of
  the request, so a `traceparent` header that the server's instrumentation accepts chooses it. No
  StreamRune header, baggage entry or request-context value is ever copied into it. A span the
  sampler drops still has a valid context, so the links hold under a parent-based sampler. An SDK
  whose tracer provider has no span processor at all hands out no-op spans (OpenTelemetry SDK 1.67
  or newer), which have no context: StreamRune's spans then carry no link.
  `TracingEventListener` links its span to the command of the first event it delivers,
  `saga/{SagaType}/step` to the command of the event it handles, and `outbox/publish` to the
  command whose append wrote the entry.
- Inside a command the spans nest: `command/{CommandType}` holds `lock/acquire`, then
  `eventstore/load` (with `eventstore/snapshot/load` when the stream has a stored snapshot, and
  `eventstore/load/deserialize`), then `eventstore/append` (with `eventstore/append/serialize`).
  The JDBC spans of an instrumentation such as the OpenTelemetry Java agent nest under
  `eventstore/append` and `eventstore/load`, a broker client's spans under `outbox/publish`. An
  append made on a virtual thread executes its statement on a helper virtual thread
  (`streamrune-append-flight`), so that an interrupt of the caller cannot cut a sent append off: the
  caller's thread locals are not visible there, and the JDBC span of that execution (or a log line
  with an `MDC`) does not see the `eventstore/append` span as its parent. A
  command a saga step or a compensation dispatches runs on the saga's thread, so its `command/…`
  span nests under the saga's. A command run through `executeAsync` runs on a virtual thread of
  its own: the bus carries the caller's trace context to it through its tracing's
  `StreamRuneTracing.propagating(Runnable)`, so its span nests under the caller's span as a
  synchronous command's does, on a bus an integration builds too. It is made current around the
  bus's `asyncTaskWrapper`, so a span the wrapper opens nests there too, and a wrapper that makes
  another context current around the task (a root one) puts the command in that context's trace.
  An implementation of the seam
  whose context is bound to a thread overrides `propagating`; its default returns the task as it is.
- `eventstore/read` covers a read from the start of its query to the end of its events'
  deserialization, as a child of the span current on the reading thread: a read a request
  handler or a listener makes nests under their span. A read with no span current starts none:
  the poll of a subscription or a projection runner, whose `subscription/{name}/deliver` or
  `projection/{name}/process` span is the poll's one trace. The seam method is
  `StreamRuneTracing.startChild`; its default starts the span whether a span is current or not,
  and `OpenTelemetryTracing` starts it only under a valid current span. `eventstore/snapshot/load` covers turning the stored snapshot into the state
  the load starts from (deserialize, decrypt, migrate), after the snapshot's row was read in the
  load's own query; a stream without a stored snapshot starts none, and its load span carries
  `streamrune.snapshot.used` `false`.
- Background work with nothing to do starts no span: a poll that reads no event (an idle
  subscription or projection runner), an outbox poll that claims no entry, a saga timeout poll that
  finds no saga past its deadline and a timeout claim deferred while a step of the saga is in
  flight add no trace. `outbox/relay` covers one batch that claimed entries — an outbox poll that
  drains several batches starts one per batch, each its own trace — and
  `saga/{SagaType}/timeout` one saga the timeout runner acts on.
- An expected outcome is an attribute value, and the span is not marked as failed: a command a
  `DomainException` rejected — its decider, or authorization or validation in front of it
  (`streamrune.command.rejection.type`, the exception's class name; its message is not exported,
  and the span records no exception, as an HTTP server span does for a `4xx`), a saga's forward
  command the saga forward fence refused (`streamrune.command.outcome` `FENCED` on its
  `command/…` span, as on its `eventstore/append` span), a lock held
  past the timeout (`streamrune.lock.outcome` `TIMEOUT`, or `INTERRUPTED`), an append that lost
  its optimistic-lock check (`streamrune.append.outcome` `CONFLICT`; `DUPLICATE` for a keyed
  append whose key was already recorded; `FENCED` for a saga's forward command the saga forward
  fence refused), a saga event held for later or a saga step that waits for another step of its
  saga (`streamrune.saga.step.outcome` `DEFERRED`). A failure records the `ERROR` status and the
  exception's type, its own message and its stack trace; the messages of its causes are left out,
  because they can quote the data the failing code was handling.
- `streamrune.snapshot.outcome` is `HIT` or `DISCARDED` on a load (a discarded snapshot replays
  the stream from its start, and `streamrune.stream.version` is then `0`) and `SAVED` or `SKIPPED`
  on a save (a GDPR purge of the stream's snapshot intervened). `streamrune.stream.version` is the
  stream version the snapshot holds the state at, not the snapshot's schema version.
  `streamrune.saga.step.outcome` is one of `ADVANCED`, `COMPLETED`, `COMPENSATING`,
  `COMPENSATED`, `FAILED`, `FAULTED`, `SKIPPED` and `DEFERRED`, on a live delivery and on a
  dead-letter replay alike; it is absent when the step failed and the event is delivered again.
- `outbox/publish` covers one entry's hand-off to its transport. The poller passes an
  `OutboxEntrySpans` to `OutboxPublisher.publishBatch(entries, deadline, spans)`, and the publisher
  starts each entry's span through it: the default batch path around each `publish` (the Kafka
  publisher, a publisher of your own), the RabbitMQ publisher around each `basicPublish`, before it
  awaits the batch's confirms. A publisher that wraps another passes the `spans` on. With the outbox
  area off the poller passes `OutboxEntrySpans.NONE`, and the publisher delivers exactly as with
  tracing on. The status of `outbox/publish` is that of the hand-off: a RabbitMQ nack or confirm
  timeout that arrives later counts in `streamrune.outbox.failed` of `outbox/relay`.
- `outbox/publish` links to the command span through the entry. `PostgresEventStore` writes the
  span context of the source event's metadata with each entry in the append transaction,
  in the `trace_id` and `span_id` columns of `outbox_events`, and the store reads them back as
  `OutboxEntry.traceLink()`. The store always sets it from the source event, replacing any link a
  mapper or a caller set; an entry passed to `append(streamId, events, expectedVersion,
  outboxEntries)` takes the first event's. An entry without a link carries `SpanLink.NONE`, never `null`: when the command was not
  traced, or the ids are not W3C ids (32 and 16 lowercase hexadecimal characters, not all zeros).
  In JSON, the admin endpoints that list entries included, `NONE` is left out: an entry without a
  link has no `traceLink` property. The store writes `NONE` as two `NULL` columns and reads
  `NULL`s, or a stored value that is not a W3C id, back as `NONE`: the span has no link, and the
  entry is delivered all the same.
- With OpenTelemetry present and the sampler dropping a trace, StreamRune still creates its spans,
  non-recording ones at about 0.2 µs each and roughly six per command; switching an area off
  removes that cost.
- The in-memory `InMemoryEventStore` starts the same event-store spans as `PostgresEventStore`,
  with an outbox entry count of `0`.

- The subscription and projection decorators also wrap a listener or a projection of your own;
  the runners and subscriptions given a tracing apply them, never twice.

#### Tracing with an integration

The Spring Boot, Quarkus and Micronaut integrations build one `StreamRuneTracing` bean and hand it
to everything they build. Its settings are the master switch `streamrune.tracing.enabled` and one
switch per area, `streamrune.tracing.<area>.enabled` (`command`, `subscription`, `projection`,
`event-store`, `lock`, `outbox`, `saga`), all `true` by default; see the
[configuration reference](configuration.md#tracing). On Quarkus they are runtime configuration, so
a deployment switches an area without a rebuild.

- **Where the OpenTelemetry comes from.** The bean traces through the application's
  `OpenTelemetry` bean (the one Spring Boot's OpenTelemetry support, the Quarkus OpenTelemetry
  extension or Micronaut's OpenTelemetry tracing module provides). Without one it takes the global
  OpenTelemetry, `GlobalOpenTelemetry.get()`, so an application run with the OpenTelemetry Java
  agent, which registers the global instance before the application starts, is traced with no
  bean and no code. The integration reads the global instance once, while it starts, and
  OpenTelemetry fixes the global instance on its first read: an SDK the application registers
  globally itself is registered before the application context starts, or is an `OpenTelemetry`
  bean; otherwise the application's own `GlobalOpenTelemetry.set` fails with
  `GlobalOpenTelemetry.set has already been called`. Expose the SDK as an `OpenTelemetry` bean, or
  register it before the context starts.
- **Without OpenTelemetry the tracing is `StreamRuneTracing.NOOP`.** That is the bean when the
  OpenTelemetry found has no tracer provider of its own (no bean, and nothing registered
  globally); when `streamrune.tracing.enabled` is `false`; on Spring and Micronaut, when
  `opentelemetry-api` is not on the classpath at all (those two do not depend on it — it is a
  compile-only dependency — and an application without it starts and runs; the Quarkus
  integration depends on it); and when the SDK is switched off by one of its own settings:
  `otel.sdk.disabled=true` (system property, environment variable or configuration key) on every
  integration, `management.opentelemetry.enabled=false` on Spring Boot, `quarkus.otel.enabled=false`,
  `quarkus.otel.sdk.disabled=true` or `quarkus.otel.traces.enabled=false` on Quarkus. The
  integration logs which setting switched it off at `INFO`. A value is read as the component that
  owns the key reads it: Spring Boot switches its SDK off for any value of
  `management.opentelemetry.enabled` but `true`, and SmallRye Config reads `yes`, `on` and `1` as
  `true` for the Quarkus keys. Spring Boot maps the environment variable `OTEL_SDK_DISABLED` onto
  `management.opentelemetry.enabled`; `otel.sdk.disabled` is the switch of an SDK Spring Boot does
  not build, the OpenTelemetry Java agent's. `management.tracing.enabled`, Spring Boot 3's
  spelling of the export switch, is not one.
  With `NOOP` nothing is traced, the keys do nothing, no event carries a
  span context, and the cost is one branch per traced call. Any other SDK makes StreamRune start
  its spans and write their span context into every event's metadata and every outbox row: one
  whose sampler drops every trace, and one without an exporter whose tracer provider still has a
  span processor. Spring Boot's own SDK with `management.tracing.export.enabled=false` is one: Spring
  Boot registers its batch span processor whatever the exporters. An SDK whose tracer provider has
  no span processor at all hands out no-op spans from OpenTelemetry SDK 1.67 on, and StreamRune's
  spans then have no span context to write. The OpenTelemetry SDK autoconfiguration alone builds no
  span processor from `otel.traces.exporter=none`, and Micronaut uses it that way: it sets `none`
  unless the application configures an exporter, and adds a span processor only from a
  `SpanProcessor` bean. The OpenTelemetry Java agent with `otel.traces.exporter=none` keeps its
  thread-details span processor, so its spans keep their span context; it has no span processor
  only when `otel.javaagent.add-thread-details=false` is set as well. `otel.traces.exporter=noop`
  (SDK 1.69 or newer) keeps a span processor that exports nothing. Below SDK 1.67 — Quarkus 3.40 manages 1.62, Micronaut 5.2 1.64 — an SDK without
  a span processor still starts spans with a span context, `quarkus.otel.traces.exporter=none`
  included. `streamrune.tracing.enabled=false` stops the spans whatever the SDK.
- **Tracing never fails the work it traces.** Every component guards the tracing it is given, and
  `OpenTelemetryTracing.of` returns its tracing already guarded. When the OpenTelemetry SDK throws
  underneath it — a sampler, a span processor's `onStart` or `onEnd`, a context storage — or a
  `StreamRuneTracing` of your own throws, the span is lost and the work goes on with its true
  outcome: the command commits and returns its result, the lock is handed over or released, the
  subscription delivers, the saga step and the timeout claim run. The one exception is a
  `VirtualMachineError` (`OutOfMemoryError`, `StackOverflowError`, `InternalError`,
  `UnknownError`) that the tracing throws, or that counting or logging a failure of the tracing
  throws: it reaches the caller as it is, neither counted nor logged, since work in a JVM in that
  state cannot be said to go on. A task the tracing's wrapper was to run under the caller's trace
  context, when that wrapper fails before it started the task, is still run, once, before that
  error is thrown, whether the error came from the wrapper or from reporting its failure. An error
  of `propagating` itself, while the task is handed over, reaches the submitter and the task is
  not run (`executeAsync` then throws it). Every other `Error`, a
  `NoClassDefFoundError` in the tracing say, is caught like an exception. Each failure is counted in
  `streamrune.tracing.failures`, tagged by the operation that threw, wherever the component has
  metrics to count in: the integrations hand every component the tracing bound to the metrics
  bean, and a builder that is given both a `tracing(...)` and a `metrics(...)` binds them itself.
  It is also logged at `WARN` by `org.streamrune.runtime.GuardedTracing`: the first failure at
  once, then at most once per five minutes with the number of failures since. The tracing
  `OpenTelemetryTracing.of` returns is one guard, with one count and one `WARN` stream; a
  `StreamRuneTracing` of your own is guarded by each component it is handed to, so its `WARN` is
  rate-limited per component. A command that ends in an `Error` (a `NoClassDefFoundError` after a
  bad deployment, a `StackOverflowError`) ends its span too and restores the trace context of the
  calling thread, and that `Error` is the one the caller sees: an `Error` an interceptor's
  `onError()` throws on the way is attached to it as a suppressed exception, and an exception
  such a callback throws is logged.
- **What the integration hands it to.** The event store it builds on the application's
  `DataSource` (`PostgresEventStoreFactory.tracing`), its default `LocalStripedLocker`, the command
  bus, the outbox poller, the continuous and scheduled projection runners, and each inline
  projection, which its interceptor runs decorated with `TracingProjectionDecorator`. The command
  bus adds the `TracingCommandInterceptor` in its slot ahead of every framework interceptor,
  so no interceptor bean is needed. An `AggregateLocker` bean of the application that is a
  `PgAdvisoryLocker` or a `LocalStripedLocker` is traced too: the bus takes the locker its
  `traced(tracing)` returns, on the same locks.
- **What the application keeps.** A `StreamRuneTracing` bean of the application replaces the
  integration's everywhere. A `TracingCommandInterceptor` bean of the application is the
  one the integration's bus runs, never beside a second. A component the application builds
  itself takes the bean on its builder:
  - a `SagaRunner` and a `SagaTimeoutRunner` (`tracing(tracing)`);
  - a command bus of its own (`VirtualThreadCommandBus.Builder.tracing`, which adds the
    interceptor even when the bus is given an explicit interceptor list), and a `PgAdvisoryLocker`
    it hands to that bus (`traced(tracing)`: the builder does not trace a locker it is given);
  - a projection runner of its own (`MultiProjectionRunner.Builder.tracing`,
    `ScheduledProjectionRunner.Builder.tracing`) and a subscription of its own;
  - an `EventStoreFactory` bean of its own (`PostgresEventStoreFactory.tracing`), an event store
    built from `StreamRune.EventStoreSettings` (`settings.tracing()`);
  - an outbox poller of its own (`OutboxPoller.Builder.tracing`).

```java
@Bean
SagaRunner<OrderState> orderSaga(
    SagaStore sagaStore,
    SagaDeadLetterStore sagaDeadLetterStore,
    CommandBus bus,
    StreamRuneTracing tracing) {
  return SagaRunner.<OrderState>builder()
      .orchestrator(new OrderOrchestrator())
      .sagaStore(sagaStore)
      .commandBus(bus)
      .sagaDeadLetterStore(sagaDeadLetterStore)
      .tracing(tracing)
      .build();
}
```

To switch an area off, set its key: `streamrune.tracing.event-store.enabled=false` keeps the
command, lock, outbox and saga spans and drops the `eventstore/…` ones, for example when the JDBC
spans of the Java agent already show the store's time. `streamrune.tracing.enabled=false` starts
no StreamRune span at all and leaves the application's own spans and the agent's untouched.

#### Tracing without an integration

Without an integration, the builders take the tracing as one value.
`OpenTelemetryTracing.of(openTelemetry, settings)` returns a `StreamRuneTracing`.
`OpenTelemetryTracing` and `TracingSettings` are in `org.streamrune.runtime`; `StreamRuneTracing`
and `TracingArea` are in `org.streamrune.core.tracing`. The settings hold the master switch and the
switch per area:
`TracingSettings.builder().enabled(boolean).area(TracingArea, boolean).build()`,
`TracingSettings.allEnabled()` or `TracingSettings.disabled()`. `tracing(StreamRuneTracing)` on
`VirtualThreadCommandBus.Builder` adds the command interceptor ahead of every framework interceptor,
unless the chain already holds one; on the subscription builders
(`PollingEventSubscription`, `StreamEventSubscription`, `HybridEventSubscription`,
`PostgresNotificationSubscription`) it wraps the listener, and on the projection runner builders
(`ContinuousProjectionRunner`, `MultiProjectionRunner`, `ScheduledProjectionRunner`) it decorates
the projection, never twice. `StreamRune.Builder` passes it to the command bus, whose default
`LocalStripedLocker` traces through it too, and decorates the projections it registers. The
components an application builds take it on their own: `tracing(StreamRuneTracing)` on
`PostgresEventStore.Builder`, `PostgresEventStoreFactory`, `OutboxPoller.Builder`,
`SagaRunner.Builder` and `SagaTimeoutRunner.Builder`, `traced(StreamRuneTracing)` on
`PgAdvisoryLocker` and `LocalStripedLocker`, and `withTracing(StreamRuneTracing)` on
`InMemoryEventStore`. The default, `StreamRuneTracing.NOOP`, traces nothing and loads no
OpenTelemetry class. `OpenTelemetryTracing.of` is the one method that takes an `OpenTelemetry`: the
emitters' constructors and their `traced(...)` factories take a `StreamRuneTracing`, so a module of
your own compiles and runs without the `opentelemetry-api` dependency.

```java
StreamRuneTracing tracing = OpenTelemetryTracing.of(openTelemetry,
    TracingSettings.builder().area(TracingArea.PROJECTION, false).build());
VirtualThreadCommandBus bus = VirtualThreadCommandBus.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(typeRegistry)
    .tracing(tracing)
    .build();
```

```properties
otel.exporter.otlp.endpoint=http://collector:4317
otel.service.name=my-streamrune-app
```

## Snapshot strategy recommendations

Start with `SnapshotPolicy.never()` and profile aggregate load times before enabling snapshots.

Interval guidance:

- High-write aggregates (shopping carts, counters): every 50–100 events.
- Medium-write aggregates (orders, accounts): every 100–500 events.
- Low-write aggregates (user profiles, product catalog): every 1000+ events or `never()`.

Always set `snapshotVersion = 1` initially. Increment only when your state class changes.

> **Both of those are reached through a `SnapshotPolicy` bean, not a property.** `streamrune.snapshot-every-n-events` only feeds the framework's *default* policy — `everyNEvents(n)` at snapshot schema version 1 — and it is validated `> 0`, so it can neither bump the schema version nor turn snapshots off. Define a `SnapshotPolicy` bean (Spring `@Bean`, Quarkus `@Produces`, Micronaut `@Singleton` on a `@Factory`) and it replaces the default wholesale; see [snapshot versioning](advanced/snapshot-versioning.md#configuration). Without such a bean the version stays at 1 on all three integrations, so a registered `SnapshotMigration` is applied only to a stored snapshot whose version is not 1 and from which the registered migrations reach 1.

Monitor `streamrune.snapshots.created` and `streamrune.snapshots.loaded` metrics. `created`
rises each time the policy fires and the store accepts the write; `loaded` rises each time an
aggregate is rehydrated from a stored snapshot. A `created` count that climbs while `loaded`
stays flat means the expected `snapshotVersion` and the stored one disagree, so every load
discards the snapshot and replays the full stream — watch `streamrune.events.replayed` for the
confirming rise.

## Subscription resilience configuration

A transient `RuntimeException` in the polling loop does not terminate the subscription. The poll loop runs inside `ResilientPollLoop`, which logs the exception and retries with capped exponential backoff plus jitter (the polling interval after the first failure, doubled per failure in a row, at most 60 seconds); the loop exits only when its `keepRunning` condition becomes false or the thread is interrupted. There is no `STOPPED` state to watch for on a transient error, so no restart watchdog is needed. The backoff holds for every path that delivers: a LISTEN/NOTIFY notification only ends the polling thread's idle wait, so a page that failed is not delivered again before its backoff is over however many appends notify meanwhile, and `PostgresNotificationSubscription` waits out the same backoff after a failed poll. A notification that arrives during the backoff is served by the retry that ends it.

Instead, treat a subscription that keeps failing as **degraded but still running**, and watch the **exposed** signals rather than the internal poll-loop counter (`ResilientPollLoop` and its `consecutiveFailures()` are package-private — not an operator API):

- **Health status.** Wire the subscription with `SubscriptionHealthContributor` (a subscription you build yourself: `.healthContributor(contributor)` on its builder, which also records each failed page — no `HealthTrackingEventListener` needed); the health check (`GET /actuator/health`, `/q/health/ready`, or `/health` — see [Health checks](#health-checks) above) then carries a `subscription.<name>` detail whose status is `DEGRADED` while the subscription is running but paused, failing (any run of consecutive errors: pages its listener threw on, and reads of the event stream that failed, both counted in `errorCount`) or lagging (lag at or above `streamrune.subscription.health.lag-threshold`), and `DOWN` only when it is stopped or terminally halted — a `DOWN` subscription also turns the whole check `DOWN`. A standby reads nothing and reports no errors; the replica that leads the subscription reports them. Alert on the check going `DOWN` and on a sustained `DEGRADED` detail.
- **An event no replica can read.** A read of the event stream fails for a whole page when one event in it cannot be read: its type is not in the replica's `EventTypeRegistry`, its payload does not bind to its class (a shape change without a schema-version bump), an upcaster throws, or the class refuses a stored value. A subscription you build yourself stops at the checkpoint before that page and retries the read with the backoff above, and stays `RUNNING` (except a saga's subscription that has never begun and states no start: when the first stored event cannot be read five times in a row, it is refused and stops, see [What a refusal looks like](advanced/start-positions.md#what-a-refusal-looks-like)): a `PollingEventSubscription` or a `HybridEventSubscription` reports `DEGRADED` in its health detail with the failed reads in `errorCount` (`consecutiveReadFailures()` on the subscription counts them too), and its lag grows with every append; a `PostgresNotificationSubscription` retries the same way but has no health entry of its own. The first failed read at a checkpoint logs a `WARN` naming the subscription and that checkpoint (`cannot read the event stream after offset N`); each failed poll logs the store's exception at `ERROR`. A saga runner that leads keeps claiming its deadlines meanwhile. The remedy is a deployment that makes the event readable — register the type, add the upcaster, relax the constructor: the subscription retries on its own, reads the page and goes on from its checkpoint, and its health returns to `UP`. To skip an event that cannot be made readable, deploy the subscription with `fetchSize(1)`: it delivers the readable events before the event one by one and stands right before it, and the `WARN` names that checkpoint. Then move the checkpoint to the event's offset — the first stored offset above that checkpoint — with `OffsetStore.saveOffset(name, offset)`; the next retry reads past it, and the event is never delivered. The save only moves a checkpoint forward; at a larger fetch size it would also pass the readable events before the event in its page. A projection reads the same event with a read-poison bound and halts instead (see the table in [Rolling out an event-schema change](#rolling-out-an-event-schema-change)). Do not set `readPoisonBound` on a leased subscription such as a saga's: each replica that takes the lease stops at the bound in turn, the check of every replica turns `DOWN`, and no replica holds the lease, so none claims the saga type's deadlines.
- **Metrics.** Alert on rising subscription lag (`streamrune.subscriptions.lag`) to catch a subscription that is retrying but not making progress — for example a poisoned event, an unavailable database, or a broken projection handler — and on `streamrune.subscriptions.listener.reconnects` to catch a flapping LISTEN/NOTIFY push path. A failed lag read does not reset the gauge to `0` (the caught-up value): it holds its last known value and logs a `WARN`, so the alert stays firable during exactly the store trouble it exists to catch.
- **A dead push path reports `DEGRADED`, not `UP`.** A `HybridEventSubscription` whose LISTEN/NOTIFY listener is not delivering — it failed at startup (its LISTEN data source could not be created), exhausted a finite reconnect cap, or has been without a LISTEN connection for longer than its 30-second reconnect grace (`max_connections` reached, credentials scoped to the main pool only, TLS handshake failure, a failed-over primary that is not reachable yet) — keeps delivering, because polling guarantees delivery. But it delivers at the *poll interval* instead of in milliseconds until the push path is back. That degradation is folded into subscription health as `DEGRADED` (never `DOWN` — data still flows) with a one-shot `WARN` naming the subscription, and it appears in the `subscription.<name>` health detail; it returns to `UP` once the listener has a LISTEN connection again. A routine reconnect that succeeds within the grace, and the first connect after start, do not degrade it. `streamrune.subscriptions.listener.reconnects` **cannot** tell you this (see the metrics table); the health status can. A `pollingOnly` subscription has no push path and is never degraded for it.

> **Single-active-consumer is enforced for projections, the command dead-letter retry runner and the saga compensation retry sweeper, and for an event subscription built with a lease (`.lease(...)`, `.leadership(...)` or `.sagaRunner(runner)`). A saga's subscription joins them when its runner carries a lease (`SagaRunner.Builder.leadership(...)`), and then its timeout runner and its sweeper follow it. Other event subscriptions are not gated, and a saga's correctness does not rest on a single consumer either way (see [Multi-replica deployment](#multi-replica-deployment)).**

Polling interval: `streamrune.polling-interval`, default `5s`. It is the safety net: in the integrations an append wakes the subscriptions, on PostgreSQL through the event store's `NOTIFY` ([Push delivery](#push-delivery-listennotify), on by default, `streamrune.subscription.listen-notify.enabled`; measured at the default: median 10–18 ms with appends 2 s apart, 10–126 ms at 50 to 200 appends/s, 99th percentile up to 266 ms) and on SQLite through the database file's signal, within milliseconds ([SQLite](sqlite.md#polling-woken-by-each-append)), so leave the default. For near-real-time delivery outside an integration, wake the subscription with a `PostgresAppendSignal` (or a `HybridEventSubscription`) rather than reducing the interval below `1s`.

Jitter: keep at 20–30% of polling interval.

`fetchSize`: increase to 500–1000 for high-throughput catch-up, reduce to 100 for steady-state. This is the setting of a subscription; for the `batchSize` and `fetchSize` of a projection runner see [Reading and writing a batch at once](read-model-stores.md#reading-and-writing-a-batch-at-once).

Use `SubscriptionConfig.DEFAULT` for production (LISTEN/NOTIFY enabled). Use `pollingOnly()` only if PostgreSQL `LISTEN/NOTIFY` is not available (e.g., PgBouncer in transaction pooling mode). Note that `pollingOnly()` addresses only the push path — single-active-consumer leadership and its epoch fencing are already safe under any pooling mode, including transaction mode, so there is nothing else to configure for leadership. Prepared statements, session-level settings and schema migration behind a pooler are separate settings, covered in the [PgBouncer note](#postgresql-setup) above; see also [Single-active-consumer leadership](#single-active-consumer-leadership).

> **The LISTEN/NOTIFY listener survives failover.** `PgNotificationListener` reconnects with capped
> exponential backoff and, by default, **never permanently gives up** — a PostgreSQL failover of any
> length does not strand the push notifications. Each reconnect attempt logs at WARN and increments
> the `streamrune.subscriptions.listener.reconnects` metric, so a **rising** count is a flapping push
> path and a **flat, stuck** count on a listener that stopped is the signal that the push path is
> dead. Delivery never depends on it: polling remains the delivery-liveness guarantee, so LISTEN/NOTIFY
> only lowers latency. `HybridEventSubscription.pushHealthy()` exposes push liveness independently of
> `isRunning()` (which stays polling-based) — a `false` there means notifications are not
> lowering latency and warrants attention, but the subscription is still delivering via polling. A
> finite `HybridEventSubscription.Builder`/`PgNotificationListener` reconnect cap is opt-in, for
> tests or a deliberate fail-fast; leave it unbounded in production.
>
> **A failover that leaves the old connection open is detected too.** When the database host dies
> without closing its connections — a crashed node, an instance replaced behind a virtual IP or a
> DNS name — the LISTEN connection stays open on the client and simply never receives anything
> again; no error ever arrives. The listener therefore runs `SELECT 1` on its LISTEN connection
> after 10 seconds without a notification and waits at most 5 seconds for the answer. A connection
> that cannot answer is replaced through the reconnect path above, so a silent loss is noticed
> within about 15 seconds; a busy channel proves its connection alive with every notification and
> is never probed. `PostgresNotificationSubscription` probes its
> LISTEN connection the same way. The dedicated LISTEN pool that `createListenDataSource` builds
> from a HikariCP pool inherits that pool's JDBC URL (or data source class), credentials and
> `dataSourceProperties` (TLS settings, application name, timeouts), and turns on the driver's
> `tcpKeepAlive` unless the main pool sets it — nothing to configure for the LISTEN connection
> separately. A main pool configured over a `DataSource` instance or a JNDI name is followed there,
> and that object is only read, never changed: a `PGSimpleDataSource` connects through a copy of its
> settings, with `tcpKeepAlive` on when it was configured with its property setters; one configured
> with `setUrl` keeps its own value, off by default. Any other class makes the connection itself. In
> both of these cases set `tcpKeepAlive` yourself if you want it. From any other DataSource it reads the URL and credentials through `getJdbcUrl()`,
> `getUrl()` or `getURL()` (and `getUsername()`/`getUser()`, `getPassword()`). Agroal on Quarkus and
> DataSource proxies expose none of these, so `createListenDataSource` refuses them with an
> `IllegalArgumentException`: build a dedicated single-connection pool from the same settings
> (on Quarkus, `quarkus.datasource.*`) and pass it to the subscription builder's
> `listenDataSource(DataSource)`, which accepts any DataSource and closes it with the
> subscription — the same remedy as the crypto forget signal's two-argument constructor.
> `HybridEventSubscription` needs none of this: on a pool that is not HikariCP it borrows its LISTEN
> connection from the pool itself (see the pool budget above), and returns it without the `LISTEN`
> registration when it is closed. An Agroal pool you build yourself needs an exception sorter
> (`PostgreSQLExceptionSorter`, which Quarkus sets) or validation on borrow: without either it lends
> a broken connection again, and the listener cannot replace the one it lost.

### Push delivery (LISTEN/NOTIFY)

On PostgreSQL the three integrations wake their subscriptions on the event store's `NOTIFY`. Their
`AppendSignal` bean is a `PostgresAppendSignal`: one `LISTEN streamrune_events` connection per
application instance, whose notifications wake every poll loop that waits on the bean. A projection
then catches up after the append instead of at its next poll (`streamrune.polling-interval`, `5s` by
default), and the interval stays the safety net. A loop that has been idle for
`streamrune.subscription.listen-notify.min-interval` (default `250ms`) reads within milliseconds;
one that read more recently reads once that interval is over. The measured delays are below.

| Woken by `NOTIFY` | Why |
|---|---|
| The runners of the `CONTINUOUS` projections | They read the global stream: an append is what they wait for |
| A saga's subscription built with `.sagaRunner(runner)` (the runner hands it the bean) | The same; a standby for the saga's lease is not woken, see below |
| The outbox relay | Its entries commit in the transaction of the append that notifies |
| The Server-Sent Events feed | It reads the global stream |

The `SCHEDULED` projections, the dead-letter retry runner, the saga timeout runners and
compensation-retry sweepers and the retention sweepers keep their own schedules: none of them waits
for an append. A subscription you build yourself is woken when you pass the bean to its builder
(`PollingEventSubscription.Builder.appendSignal(signal)`).

**Connections.** The `LISTEN` connection does not come from your pool. It is the one connection of a
pool opened from your `DataSource`'s settings when the runners start: a HikariCP pool (also one
behind a wrapper that `unwrap`s to it, and one configured over a `DataSource` instance or a JNDI
name, whose connections it then makes the same way without changing a setting of that object) and a
`DataSource` that exposes its JDBC URL (`PGSimpleDataSource`) are read the way
`PostgresNotificationSubscription.createListenDataSource` reads them, and on Quarkus the integration
opens it from the Agroal datasource's connection configuration. From a pool configured with a JDBC
URL it copies the credentials when it starts: a rotation you apply to your running pool does not
reach it, and its next reconnect fails its login until the application restarts. Its session carries
the application name `streamrune-events-listen` (after your own, when you set one, cut so that the
whole fits PostgreSQL's 63 bytes), so `pg_stat_activity` tells it apart. A `DataSource` instance or
JNDI object that does not hand out the PostgreSQL driver's own connections (another pool, a proxy)
keeps its own session name, and when it is a pool, the `LISTEN` connection is one of that pool's for
the life of the application, with a `WARN`: size it one connection larger. A `DataSource` whose
settings cannot be read lends one of its own connections for the life of the application instead,
with a `WARN` at startup: size that pool one connection larger. However many projections and sagas
an instance runs, it holds one `LISTEN` connection, so count one server connection per instance in
`max_connections` (one more with the crypto forget channel). A `HybridEventSubscription` you build
yourself holds a `LISTEN` connection of its own and is deprecated: use a `PollingEventSubscription`
with the bean.

**What a wake-up does, and what it never does.** A notification ends the idle wait of a poll loop
and nothing else: the loop reads on its own thread from its checkpoint, so a duplicate or spurious
wake-up costs one read that finds nothing new, and a lost one costs latency up to the interval. It
does not shorten the backoff after a failed poll, does not wake a paused subscription, and does not
wake a standby: a subscription under the single-active-consumer lease asks for the lease before
every read, so a replica that does not hold it reads nothing however many notifications it hears.
After a read that found everything delivered, a loop reads again on a notification no sooner than
`streamrune.subscription.listen-notify.min-interval` (default `250ms`) later, so a steady stream of
appends is read in batches.

**How late it is.** At the default `min-interval` of `250ms`, from the return of `append` until a
projection receives the event, on one instance with 20 `CONTINUOUS` projections, the outbox relay
and an idle SSE feed, against PostgreSQL 17 in Docker on a laptop that had other work running (two
runs each, 90 s with appends 2 s apart, 30 s otherwise; every projection counts):

| Appends | Median | 90th percentile | 99th percentile | Longest |
|---|---|---|---|---|
| One every 2 s | 18 and 10 ms | 54 and 17 ms | 86 and 43 ms | 90 and 47 ms |
| 50/s | 126 and 78 ms | 230 and 227 ms | 256 and 266 ms | 264 and 358 ms |
| 200/s | 121 and 10 ms | 228 and 41 ms | 252 and 220 ms | 277 and 327 ms |
| 50/s, push off (one run) | 2,754 ms | 4,965 ms | 5,674 ms | 6,003 ms |

A loop reads at once when it has been idle for the interval, and otherwise at its end, so with steady
appends the delay spreads over 0 to 250 ms, plus the time of the read. The first append after a
reconnect waits up to the interval too, since the reconnect itself makes every loop read.

**What it costs.** Each wake-up makes every waiting loop of the instance run its reads: a
`CONTINUOUS` projection its checkpoint read, its stream read and the transaction of its batch, the
outbox relay its claim transaction (also when the appends wrote no outbox entry), an SSE feed
without clients one `SELECT max(global_offset)`. With appends arriving steadily the channel
notifies up to 50 times a second per event store, so the minimum interval, not the append rate,
sets how often the loops read. Measured on one instance with 20 `CONTINUOUS` projections, the
outbox relay and an idle SSE feed, against PostgreSQL 17 in Docker on a laptop, statements per
second on the server:

| Appends/s | Push off (5 s polling) | Push, `0s` | Push, `100ms` | Push, `250ms` (default) | Push, `500ms` | Push, `1s` |
|---|---|---|---|---|---|---|
| 50 | 320 | 8,505 | 2,501 | 1,100 | 664 | 450 |
| 200 | 1,093 | 18,284 | 4,085 | 3,036 | 2,037 | 1,306 |

Server CPU at 200 appends/s: 22 % of one core with push off, 33 % at `250ms`, 220 % at `0s`. The
cost grows with the number of loops an instance runs, not with the number of instances that
append; at an append rate that keeps the projections reading all the time the loops do not wait,
and push changes nothing. Raise the interval for many projections or a small database, lower it
for latency; push off leaves the polling interval alone.

**Failures.** Correctness never depends on the `NOTIFY`:

| What happens | What follows |
|---|---|
| A `NOTIFY` is lost (best effort, the sender's connection failed) | The loops read at the end of their interval |
| The `LISTEN` connection breaks, or PostgreSQL restarts | The listener reconnects after a backoff of 500 ms doubling to 10 s, one attempt at a time per instance; an attempt waits up to 5 s for its connection, while its pool tries to connect several times (about ten times when the server refuses at once), and each failed one is counted in `streamrune.subscriptions.listener.reconnects` and logged at `WARN`, with the stack trace for the first of an outage; the loops poll meanwhile. When its `LISTEN` takes effect again it wakes every loop once, so what was appended while it was away is read at once |
| The server vanishes without closing the connection | Found by a `SELECT 1` after 10 s without a notification, answered within 5 s or replaced as above |
| A burst of notifications | The listener only counts them; each loop reads once per wait, no sooner than `streamrune.subscription.listen-notify.min-interval` after its last read |
| The `LISTEN` pool cannot be opened at start (no driver for the URL, Agroal refuses the configuration) | A `WARN`; the component reads `stopped` and the loops poll |
| The application start is refused by a startup check | The bean opens its pool and starts its listener with the runners, so a start refused before them leaves no `LISTEN` session behind. On Micronaut the saga parallelism check runs after the runners have started: end the process after its refusal, as for the runners themselves |
| The application shuts down | The bean is closed with the context: the listener's thread is joined and its pool closed |

**Health.** The relay component `event-notify-listen` reports the listener (`state`: `listening`,
`connecting`, `reconnecting`, `stopped` or `disabled`). It reads `DEGRADED` after 30 s without a
`LISTEN` connection, never `DOWN`: delivery goes on by polling.

**PgBouncer.** Behind a proxy in transaction or statement mode the `LISTEN` returns and no
notification ever arrives, while the component reads `listening`. Set
`streamrune.subscription.listen-notify.enabled=false` there: the bean is `AppendSignal.NOOP`, no
`LISTEN` connection is opened, and the subscriptions read on their interval, which you may then
shorten. To keep push delivery behind such a proxy, declare an `AppendSignal` bean of your own:
`PostgresAppendSignal.builder().listenDataSource(pool).build()` over a pool of one connection that
reaches PostgreSQL directly or through a session pooler, started after it is built and closed with
the application; the integrations then use it, and `BackgroundRelayHealthContributor.registerPushListener(signal)`
reports it.

## Duration properties: what zero and a negative value mean

Every `Duration` knob accepts the compact form (`30s`, `30d`) or ISO-8601 (`PT30S`, `PT720H`), on
each of the three integrations. Write zero with its unit, `0s` (or `PT0S`): a bare `0` is a number
without a unit, which every integration refuses at startup, naming the property (see
[What the integrations refuse](configuration.md#what-the-integrations-refuse)). What a **zero** or a **negative** value does is *not*
uniform across the knobs, because the knobs do not all measure the same kind of thing. The rule
StreamRune froze for 1.0.0 is:

- **A window or interval that can be switched off** treats zero *and* negative as "off". Retention
  windows and the SSE reapers are in this class.
- **A wait that can legitimately be "do not wait"** treats zero as "try once, immediately" and a
  **negative value as a configuration error**. `streamrune.lock-timeout` is in this class.
- **A period that has no meaningful "off"** rejects zero and negative outright. Lease TTLs and sweep
  intervals are in this class — a zero-length lease or a zero-period sweep is not a weaker setting,
  it is an unrunnable one.

A negative duration is never a valid StreamRune value anywhere: it either means "disabled" (where
zero already says that more clearly) or it is rejected. Nothing interprets it as a magnitude.

**The millisecond floor.** For the knobs whose zero is a *sentinel* — `streamrune.lock-timeout`
("do not wait"), the single-active-consumer lease TTL, `streamrune.event-store.statement-timeout`
("no bound"; programmatically `PostgresEventStoreFactory.statementTimeout`), and the programmatic
`MultiProjectionRunner.Builder.stopTimeout` ("wait forever", via `Thread.join(0)`) — a **positive
value shorter than one millisecond is rejected on the same terms as a negative one**. Every wait
bound in these paths is a whole number of milliseconds (PostgreSQL's `lock_timeout` and
`statement_timeout` take an integer count of them; `Lock#tryLock` and `Thread#join` are called with
them), so a shorter value truncates to `0` and is then read as the *sentinel* rather than as "very
short": `SET lock_timeout = '0ms'` means **no timeout at all** to PostgreSQL, so a configured
`500us` bound became an unbounded wait, while the in-process locker read the same value as "try
once", and `Thread.join(0)` on shutdown means **wait for the projection thread forever** — the
tightest configured stop bound became an unbounded shutdown hang. StreamRune rejects rather than
rounding up, for the same reason it does not clamp a negative value: substituting a number the
operator did not write hides the mistake instead of reporting it. Spring accepts `500us`/`500ns`;
Quarkus and Micronaut accept `PT0.0005S` — all of the property-bound knobs fail the boot with a
message naming the floor, and the two programmatic knobs (`PostgresEventStoreFactory.statementTimeout`
and `MultiProjectionRunner.Builder.stopTimeout`) throw `IllegalArgumentException` at construction /
`build()` for the same reason.

Defaults are written as the [configuration reference](configuration.md#how-defaults-are-written) describes.

| Property | Default | `0s` | Negative |
|---|---|---|---|
| `streamrune.lock-timeout` | `5s` | **Do not wait**: a single non-blocking attempt; a lock held elsewhere fails the command immediately (retryable `LockException`) | **Rejected at boot** on all three integrations (`IllegalStateException` from `StreamRuneConfigValidator`), and by both `AggregateLocker` implementations (`IllegalArgumentException`) if wired programmatically. A **positive value below `1ms`** is rejected the same way — see the millisecond floor above |
| `streamrune.event-store.statement-timeout` | `30s` | **No bound of the store's own**: event-store statements run as long as the session's `statement_timeout` (your role, pool or server setting) allows | **Rejected at boot** on all three integrations (`IllegalStateException` naming the property). A **positive value below `1ms`** is rejected the same way — see the millisecond floor above — and so is a value above `2147483647ms` (about 24.8 days), the largest `statement_timeout` PostgreSQL accepts |
| `streamrune.circuit-breaker-cooldown` | `30s` | Valid: an OPEN circuit probes on the very next command | Rejected — `CircuitBreakerCommandInterceptor` throws `IllegalArgumentException` at construction, so the app fails to start |
| `streamrune.subscription.single-active-consumer.lease-ttl` | `15s` | Rejected — `LeaseBasedLeadership` requires a TTL of at least `1ms`, so the app fails to start (whenever leadership is actually wired: `single-active-consumer.enabled=true`, the default, with a `DataSource` present). A **positive value below `1ms`** is rejected the same way: it truncated to a lease that was already expired when written, so every replica took over on every poll | Rejected, same path |
| `streamrune.saga.compensation-retry-interval` | `1m` | Rejected — `SagaCompensationRetrySweeper.build()` requires a positive interval (a zero period is a tight spin loop). Reached whenever sagas are enabled and a `SagaRunner` bean exists — the sweeper is built even with `streamrune.saga.compensation-retry-enabled=false` (sampling-only mode, so the saga backlog gauges stay live), and the value is validated either way. The one exception: with the knob off **and** no `StreamRuneMetrics` wired, no sweeper is built at all, so the value is never read | Rejected, same path |
| `streamrune.saga.compensation-retry-give-up-after` | `1h` | Rejected — same builder, same reason, same gate (built even in sampling-only mode, with the same no-metrics exception). Note it additionally must stay strictly **below** `streamrune.inbox.retention-max-age` (a `WARNING`, not a boot failure, emitted only while compensation retry is enabled) | Rejected, same path |
| `streamrune.sse.timeout` | `5m` | Disables the emitter timeout, leaving the keepalive as the sole dead-client reaper. It also removes the re-authorization bound: the `SseAuthorizer` is asked once, when a stream opens, so a caller whose access is revoked keeps reading until the stream ends, and without a timeout that is as long as the connection lives | Same as `0s` |
| `streamrune.sse.keep-alive-interval` | `30s` | Disables the keepalive, leaving the timeout as the sole reaper | Same as `0s` |
| `streamrune.sse.polling-interval` | `1s` | Rejected — the feed of the SSE endpoint needs an interval of at least `1ms`, so an application with `streamrune.sse.enabled=true` fails to start with a message naming the property. A **positive value below `1ms`** is rejected the same way — the polling thread sleeps whole milliseconds, so a shorter interval would be no pause at all between two reads of the global stream | Rejected, same path |
| `streamrune.polling-interval` | `5s` | Rejected — a projection subscription sleeps whole milliseconds between two polls, so it needs an interval of at least `1ms`: an application with a continuous projection fails to start with a message naming the property (`SubscriptionConfig`). A **positive value below `1ms`** is rejected the same way, since it would be no pause at all between two reads of the event store | Rejected, same path |
| `streamrune.subscription.listen-notify.min-interval` | `250ms` | Leaves 10 ms between two reads of a woken loop | Same as `0s` |
| `streamrune.background.stop-timeout` | `30s` | **Rejected at boot** on all three integrations (`IllegalStateException` naming the property), and by the builders and the constructors of the background loops (`IllegalArgumentException`) if wired programmatically. A **positive value below `1ms`** is rejected the same way | Rejected, same path |
| `streamrune.polling-jitter` | `1s` | Disables the jitter: every replica polls on the interval itself | Rejected, same path as `streamrune.polling-interval`; a **positive value below `1ms`** is rejected the same way, since it would be slept as no jitter |
| `streamrune.inbox.retention-max-age` | `7d` | Disables inbox pruning — keys are never swept, so they can never go stale; this also normalizes every consumer of the knob (compensation sweeper, `SagaTimeoutRunner`, `SagaDeadLetterReplayer`, the boot validator) to guard-inert | Same as `0s` |
| `streamrune.dead-letter.retention-max-age` | `7d` | Disables command-DLQ pruning — unbounded retention, which **fails startup** whenever a `CommandInbox` and a `DeadLetterQueue` are configured and inbox pruning is on (see [Retention and GDPR](#retention-and-gdpr)) | Same as `0s` |
| `streamrune.outbox.retention-max-age` | `7d` | Disables DELIVERED outbox pruning | Same as `0s` |
| `streamrune.outbox.skipped-retention-max-age` | `30d` | Disables SKIPPED outbox pruning | Same as `0s` |
| `streamrune.saga.dead-letter-retention-max-age` | `7d` | **Carve-out — see below** | Same as `0s` |

> **The retention carve-out: `streamrune.saga.dead-letter-retention-max-age`.** Setting it to zero or
> negative does disable pruning, exactly like its sibling retention knobs — but "never pruned" means
> **unbounded** retention, and this is the one retention window that carries an upper-bound invariant
> as well as a lower one: it **must not exceed** `streamrune.inbox.retention-max-age`, because a
> dead-letter that faulted mid-compensation stays replayable for its whole window and its replay
> re-derives the original command-inbox dedup keys. Outliving those keys turns a replay into a
> re-execution of an already-succeeded compensation (double refund). So with sagas
> enabled and a `SagaDeadLetterStore` bean present (the default), zero/negative violates the
> invariant and `SagaRetentionValidator` throws `IllegalStateException` at startup: **every replica
> fails to boot** rather than merely skipping a sweep. This asymmetry with the other retention knobs
> is deliberate and was kept at the 1.0.0 freeze — relaxing it would trade a loud boot failure for a
> silent correctness hazard. To retain saga dead-letters longer, raise **both**
> `streamrune.saga.dead-letter-retention-max-age` and `streamrune.inbox.retention-max-age` together,
> or set the inbox knob to zero/negative first (the validator reads that as "the inbox never prunes,
> so nothing can outlive it").

## Operations runbook: faulted sagas

A saga is marked `FAULTED` when an orchestrator pure-logic method (`isStartEvent`, `correlateByEventData`, `extractSagaId`, `evolve`, `handle`, `compensate`) throws, and when a forward command is refused for a type name or a registration (see [Event, command and saga names](advanced/type-names.md#troubleshooting-a-name-the-running-release-cannot-match)) — see [Failure model](advanced/saga.md#failure-model-poison-events-and-faulted). This is a deterministic bug, not a transient failure: it does not resolve itself on retry, so it needs an operator to detect, inspect, fix, and replay (or discard). The same drain also releases correlated events the runner **held** for a saga that could not consume them yet (see `streamrune.saga.event_held`).

### Detect

- **Alert on the `streamrune.saga.faulted` metric.** Every fault increments this counter, tagged with `saga.type`.
- **Alert on the `streamrune.saga.faulted_backlog` gauge** for the *standing* population, which the counter cannot show. It counts the dead-letter entries the retention guard is protecting right now — entries whose saga row is `FAULTED` or shielded, named entries whose saga has no row, and null-saga entries resolved to a target — i.e. the recovery handles waiting for a drain or a discard. The counter fires once, at fault time; if the alert on it is missed (or the fix takes longer than the alert's retention), the gauge is what still shows the work outstanding. It falls back to zero on its own as each entry is replayed or discarded. Sampled once per `SagaDeadLetterRetentionSweeper` cycle, so it needs dead-letter retention enabled.
- **Watch `streamrune.saga.event_held`** (by `hold.reason`) and `streamrune.saga.skipped_while_faulted`: correlated events recorded instead of processed because their saga was genesis-pending, already had a backlog, had no row yet, or was `FAULTED`. Each affected saga needs a `replayAll` once its blocker is gone.
- **Enumerate faulted sagas** with `SagaStore.findByStatus(sagaType, SagaStatus.FAULTED, limit)`, ordered newest-first.
- **Timeout-path and give-up FAULTED sagas have NO quarantine entry.** If `compensate` itself throws during `SagaTimeoutRunner` processing, there is no triggering *event* to quarantine (only an internal timeout signal) — the saga is marked `FAULTED` directly, with nothing in `SagaDeadLetterStore`. The same holds for a `compensate` that throws on a sweeper or timeout-runner resume (a resume triggered by a live correlated event is quarantined like any other poison event) and for the automatic give-up and stale-key faults of the compensation sweeper and the timeout runner. `findByStatus` is the only way to discover these, and `streamrune.saga.faulted_rows` (per saga type) is the gauge that counts them; `SagaDeadLetterStore.findAll`/`findBySaga` will not show them. Such a row reads `status = 'FAULTED'`, `pre_fault_status = 'COMPENSATING'` with no dead-letter entry; [Resume a give-up fault](#resume-a-give-up-fault) recovers it.
- **A forward fault whose entry was discarded has no quarantine entry either.** It reads `status = 'FAULTED'` with `pre_fault_status` `NULL`, `STARTED` or `RUNNING` and nothing in `SagaDeadLetterStore`; `findByStatus` and `streamrune.saga.faulted_rows` still show it, and the discard that left it logged a `WARNING`. [Compensate a stranded forward fault](#compensate-a-stranded-forward-fault) recovers it.

### Inspect

- For event-path faults, look up the quarantine entry: `SagaDeadLetterStore.findBySaga(sagaId)` (or `findAll(limit)` across all sagas). Each entry carries metadata only — saga id/type, event offset/type, exception class name and message, fault timestamps (`faultedAt`, the immutable `firstFaultedAt`), the immutable first-replay anchor, and for a null-saga entry the resolved `targetSagaId` — never the event payload.
- **The payload is deliberately not duplicated.** To inspect the actual event data, read the event store at the entry's `eventOffset` — `event_stream` remains the single crypto-governed, shreddable source of truth. Post-crypto-shred, that read correctly comes back with the `@Encrypted` fields redacted. `EVENT_NOT_FOUND` from the replayer means something else: the event store could not read the offset at all.
- **The saga row records its recovery facts** — the replayer and the runner read them rather than inferring anything from the row's shape, and so can you:

  | `saga_state` column | Meaning |
  |---|---|
  | `genesis_applied` | `TRUE` once the start event's forward step committed; `FALSE` from the saga's first write until then (genesis-pending) |
  | `pre_fault_status` | The status a fault replaced — what a replay resumes from. `NULL` unless `status = 'FAULTED'`, and `NULL` on a genesis-pending fault |
  | `dead_letter_pending` | The shield: the saga owns at least one dead-letter entry (named, or as the resolved target of a null-saga entry). Live correlated events are held while it is `TRUE` (a `COMPENSATING` saga's live events resume its episode instead) |
  | `last_applied_offset` | Highest global offset ever applied; a live redelivery at or below it is skipped |
  | `last_replayed_offset` | The offset the last replay feed applied; a rerun of exactly that feed is skipped |

- For timeout-path and give-up faults (no quarantine entry), inspect application logs around the fault time and the saga's persisted state (`SagaStore.load`) to diagnose what `compensate` failed on, or why the episode never completed (the sweeper's give-up `WARN` names the horizon or the stale key age).

### Fix and deploy

Faults are deterministic orchestrator bugs — diagnose the root cause in `evolve`/`handle`/`compensate`/`correlateByEventData`/`extractSagaId` (or, for a forward command refused for a type name or a registration, in the registration it names — the event type registration, the command name, or the decider: see [Event, command and saga names](advanced/type-names.md#troubleshooting-a-name-the-running-release-cannot-match)), fix it, and deploy before attempting replay (or, for a give-up fault, before resuming it). A give-up fault caused by a downstream outage rather than a bug needs no deploy — only the outage resolved. Replaying against the same buggy code just re-quarantines the same entry.

### Replay

Once a fix has shipped, use `SagaDeadLetterReplayer` to drain the saga's quarantined events. It is not auto-configured — build one per saga type, against the same `SagaRunner` the subscription drives:

```java
SagaDeadLetterReplayer replayer = SagaDeadLetterReplayer.builder()
    .sagaDeadLetterStore(sagaDeadLetterStore)
    .sagaStore(sagaStore)         // the store object the SagaRunner was built with
    .eventStore(eventStore)
    .sagaRunner(runner)          // the same SagaRunner<S> wired to the subscription
    .inboxRetentionMaxAge(inboxRetention) // streamrune.inbox.retention-max-age; arms both STALE_* guards
    .metrics(metrics)            // optional; defaults to StreamRuneMetrics.NOOP
    .build();

// the normal path — drain every entry of the saga, oldest offset first:
List<SagaDeadLetterReplayer.ReplayOutcome> outcomes = replayer.replayAll(sagaId);
// one entry (refused while an older entry of the saga is pending):
SagaDeadLetterReplayer.ReplayOutcome outcome = replayer.replay(sagaId, eventOffset);
// abandon an entry instead of replaying it:
boolean removed = replayer.discard(sagaId, eventOffset);
```

`replay(sagaId, eventOffset, true)` and `replayAll(sagaId, true)` lift the two key-age refusals (`STALE_*` below) — nothing else. `force` is your per-saga acknowledgement of at-least-once, and it is passed to the step executor too, so the executor's own event-path key-age guard resumes a stale compensation episode instead of refusing it (a `WARNING` names the saga; `streamrune.saga.forced_stale_resume` counts it). Without `inboxRetentionMaxAge` the replayer cannot reason about key age and both refusals are inert; pass your deployment's raw `streamrune.inbox.retention-max-age` (zero/negative — inbox pruning disabled — also normalizes to inert).

| Outcome | Meaning | Entry and saga row afterwards |
|---|---|---|
| `REPLAYED` | The event was fed and consumed — or it was moot: the saga is already terminal, the event was already applied, or a null-saga entry routes to no saga. | Entry discarded. |
| `STILL_POISON` | The feed re-recorded the fault (the same or another exception, including a router that still throws), or a resumed compensation made no durable progress so the row is still `FAULTED`. | Entry kept (refreshed when the fault was re-recorded); the saga the fault was recorded against is `FAULTED` — a null-saga entry whose router still throws names no saga, so no row is faulted. Fix and drain again. |
| `ENTRY_NOT_FOUND` | No entry of this replayer's saga type exists at `(sagaId, eventOffset)`. | N/A. |
| `EVENT_NOT_FOUND` | The event store cannot read the entry's offset; nothing was fed. | Entry kept; row unchanged, and its shield keeps holding live correlated events. `discard(sagaId, eventOffset)` is the remedy — if it leaves a forward-faulted saga with no entry, see [Compensate a stranded forward fault](#compensate-a-stranded-forward-fault). |
| `STALE_COMPENSATION_BLOCKED` | The saga faulted mid-compensation and its episode claim (`episode_claimed_at`, which every write that enters `COMPENSATING` stamps — a row in an episode without it is refused outright with `SagaUnstampedCompensationEpisodeException`, a saga-store contract violation) is older than `inboxRetentionMaxAge`: a succeeded compensation's inbox dedup key may already be pruned, so a resume could re-execute it (double refund). A claim that reaches that age while the replay runs is refused too, and other compensations may have been applied by then. | Entry kept; row unchanged. Reconcile which compensations ran, then force: the forced resume re-dispatches every compensation of the episode under its original key, and one whose key was already pruned **executes again** — the at-least-once `force` acknowledges. A crash mid-resume leaves the row `FAULTED` (a plain rerun is refused again); a forced rerun dedups the compensations the crashed attempt executed and runs only the rest. |
| `STALE_REDRIVE_BLOCKED` | The entry's anchor (`first_replay_started_at`) is older than `inboxRetentionMaxAge`. The anchor is the earliest instant a forward command of the entry's event can have been keyed: the event's timestamp (or the instant of publication, if earlier) when the poison was raised after the step dispatched (a forward command refused for a type name or a registration, a fence refusal the step cannot route or a failed read after it, a state-conversion failure after the forward loop, a poison of a step run again after a lost compare-and-swap), otherwise the instant of the entry's first replay, stamped once just before its first feed. It never moves. A forward command keyed since then may be pruned from the inbox, so a re-drive could execute it again (a duplicate charge). The first replay of an entry anchored at its event can be refused; the first replay of any other entry stamps the anchor and is not. Commands an earlier delivery of the same event stored are not covered when the entry was then written as a hold or by a poison raised before dispatch: before you replay such an entry later than the inbox window after its event, verify what ran, because this refusal does not come. | Entry kept; row unchanged. Verify which forward commands executed, then force: `replay(sagaId, eventOffset, true)` for that entry, or `replayAll(sagaId, true)` — which lifts both key-age refusals for **every** entry of the drain, so reconcile all of them first. |
| `TARGET_PENDING` | A null-saga entry now routes to a saga that is `FAULTED`, genesis-pending, or has an older entry pending. The resolved target is recorded on the entry (`target_saga_id`) and the target saga is shielded before any refusal, anchor or feed. | Entry kept — never pruned while resolved. `replayAll(targetSagaId)` folds it in at its causal position. |
| `SAGA_ROW_PENDING` | Deferred: a correlated entry whose saga has no row, or whose genesis is not applied (and which is not mid-compensation) — found before the feed, or when the step executor refused the feed and nothing was dispatched or written. Counted by `streamrune.saga.replay_deferred`, never by `streamrune.saga.replayed`. | Entry kept. `replayAll` feeds deferred entries once a start entry lands in the same pass; entries still deferred afterwards mean the start event is still poison, was discarded, or its live delivery has not completed (a WARN says so) — fix or replay the start, or discard them. |
| `OLDER_ENTRY_PENDING` | Single `replay` refused: an older entry of the same saga (named, or null-saga resolved to it) is pending and must be applied first. `force` does not override ordering. | Entry kept. Use `replayAll(sagaId)`, or discard the older entry deliberately. |

**The drain.** `replayAll(sagaId)` takes the saga's named entries plus every null-saga entry resolved to it and feeds them oldest offset first; a null-saga entry at the same offset as a named one is discarded first (the named entry is the record). `SAGA_ROW_PENDING` entries are stepped over and retried after a start entry lands; **any other non-`REPLAYED` outcome stops the drain** — nothing is ever fed ahead of a blocker, and the WARN names the blocking offset and how many entries stay quarantined behind it. A drain adds no write of its own when it stops: `EVENT_NOT_FOUND` and the `STALE_*` refusals leave the row unchanged, and a `STILL_POISON` row is `FAULTED` by its own fresh fault. The shield is cleared only by the dead-letter store's own conditional clear, and only when no named or resolved entry of the saga is left — after a drain, a single replay, or a `discard`. Entries that arrive while the drain runs are drained by the same call, in up to 10 passes; a `WARN` names what is left after them. A single `replay` of the only entry of a saga does the same; when the saga has other entries, it leaves them. Check afterwards that the saga has no entry, and run the drain again if it has one: a `RUNNING` saga with an entry left holds its later events and is compensated at its deadline.

**The replayer never un-faults.** A `FAULTED` row is cleared only by the saga executor's own successful write as part of the feed, and a still-poison feed re-records its fault through the runner.

Lookup, `replayAll` and discard are **saga-type-scoped**: an entry owned by a different saga type under a colliding `SagaId` is invisible to this replayer (`ENTRY_NOT_FOUND`) and can never be fed through the wrong orchestrator or deleted by it — drain it through its own type's replayer.

**Crash convergence.** Every durable write the replayer makes is a single statement, and the remedy for a crash or infrastructure failure between any two of them is simply to **rerun the same `replay`/`replayAll`**: a feed that already committed is recognised as applied (an applied genesis for a start entry, the row's `last_replayed_offset` for a correlated one) and its entry is discarded as moot, and forward commands the first attempt already dispatched dedup on their deterministic keys in the command inbox.

**Quiescence assumption.** A drain is an operator action and assumes it is the only recovery actor on that saga while it runs: nothing coordinates two drains of the same saga, or a `replay`/`discard` of one of its entries running alongside a drain — run one at a time per saga. (Live delivery is kept out of the way by the shield, which holds live correlated events for a saga that owns entries; a `COMPENSATING` saga's live events resume its episode instead.) Each step classifies its outcome by re-reading the saga row after the feed, so an interleaved writer can make one call mis-report its outcome; it cannot lose an event — an entry is discarded only once its feed committed or proved moot — and rerunning `replayAll` afterwards converges.

**A null-saga entry can outlive its event.** When the routing is repaired while the page of the event is still delivered again, the redelivery can apply the event live, and its entry stays. A replay discards such an entry as moot only while the event is the last one the saga applied; after a later event it would apply the event a second time (the `WARNING` of an out-of-order feed says so and names the saga and both offsets). Suspect such an entry when the repaired release started after an unclean stop, or while `streamrune.saga.page.failed` was rising. Then look at the saga's state before you replay the entry, and `discard(null, eventOffset)` it when the event is already in there.

**Null-saga entries can accumulate duplicate rows.** When `sagaId` could never be identified (e.g. `correlateByEventData`/`extractSagaId` itself threw), the PostgreSQL store's `saga_id` column is `NULL`, and SQL's standard `NULL`-distinct semantics mean the idempotent-upsert-on-publish behavior does **not** apply across repeated failed replay attempts at the same offset — each failed re-quarantine can insert an additional row rather than updating one (see `PostgresSagaDeadLetterStoreTest.publish_nullSagaEntry_sameOffsetTwice_insertsTwoRows_discardRemovesBoth`, which pins this as an accepted, documented divergence from the in-memory test double). Each new row is born carrying the set's oldest first-fault and first-replay instants and its newest resolved target, so a re-quarantine does not reset the evidence the key-age guards and retention read. `discard(null, eventOffset)` removes **all** matching null-saga rows at once (it matches `saga_id IS NULL`); the retention sweeper (below) independently clears stray duplicates of an entry that was never resolved to a target.

### Resume a give-up fault

A compensation episode the compensation-retry sweeper or the timeout runner gave up on — past the give-up horizon, over a stale episode, or when `compensate` threw on their resume — is `FAULTED` with `pre_fault_status = COMPENSATING` and has **no dead-letter entry**, so `replayAll` has nothing to feed. Do not repair the row in the database: resume it with the same replayer:

```java
// fresh episode — resumes under the episode's own keys; committed compensations dedup:
SagaDeadLetterReplayer.ResumeOutcome outcome = replayer.resumeFaulted(sagaId);
// stale episode — after reconciling which compensations actually executed downstream:
replayer.resumeFaulted(sagaId, true);
```

The resume runs through the step executor's own compensation resume, the one the sweeper uses: no dead-letter entry is fabricated and no un-fault is written — only the episode's terminal write (`COMPENSATED`, or `FAILED` on a permanent compensation rejection) clears the fault.

| Outcome | Meaning | Saga row afterwards / what to do |
|---|---|---|
| `RESUMED` | The episode ran to its terminal write. | `COMPENSATED` or `FAILED`. Verify downstream. A live correlated event that arrived during the resume (e.g. one a dispatched compensation emitted) was held behind the fault: the replayer then logs a `WARNING` naming `replayAll(sagaId)`, which discards such entries as moot and clears the shield. |
| `STILL_POISON` | `compensate` still throws, or the terminal write cannot convert the saga state. | When `compensate` threw, re-faulted in place with no entry written; when the terminal write cannot convert the state, unchanged — nothing is written. Fix, deploy, resume again. |
| `NO_PROGRESS` | A compensation failed transiently or was refused admission, or the terminal write lost a race to a concurrent writer; the resume wrote nothing durable. | Still `FAULTED` — the sweeper never re-drives a `FAULTED` row. Resume again once the cause has cleared; a rerun dedups every compensation that already executed. |
| `STALE_COMPENSATION_BLOCKED` | The episode's claim (`episode_claimed_at`) is older than the inbox retention window. Nothing was dispatched, unless the claim reached that age while the resume ran: then the command that waited was not run, and other compensations may have been applied by this call. Refused by the replayer's `inboxRetentionMaxAge` or, without it, by the step executor's key-age guard. | Unchanged. Reconcile, this call included, then `resumeFaulted(sagaId, true)`: the forced resume re-dispatches the episode at-least-once — a compensation whose key was pruned **executes again** (`WARNING`, `streamrune.saga.forced_stale_resume`). |
| `SAGA_NOT_FOUND` | No saga row of this replayer's type. | — |
| `NOT_FAULTED` | The row is live, `COMPENSATING` (the sweeper re-drives it) or terminal. | Unchanged. |
| `FORWARD_FAULT` | A forward-step fault (`pre_fault_status` is not `COMPENSATING`); its poison event is a dead-letter entry until someone discards it. | Unchanged. Use `replayAll(sagaId)`; once its entry was discarded and nothing is left to drain, [`compensateFaulted(sagaId)`](#compensate-a-stranded-forward-fault). |
| `ENTRIES_PENDING` | Dead-letter entries (named, or resolved null-saga entries) are pending for the saga, e.g. a live event held behind the fault. | Unchanged. Use `replayAll(sagaId)`: its first feed resumes the same episode under the same keys. |

`force` lifts only `STALE_COMPENSATION_BLOCKED`. Every outcome is logged and counted by `streamrune.saga.resume_faulted`. **Crash convergence:** if the process dies after some compensations committed and before the terminal write, the row stays `FAULTED` over the same episode (a stale one is still refused without `force` — the crash forges no license); rerun the same call — the committed compensations dedup on the keys the crashed attempt wrote and only the rest run.

### Compensate a stranded forward fault

Discarding the poison entry of a forward fault — the remedy for `EVENT_NOT_FOUND`, or for a business process cancelled out-of-band — leaves the row `FAULTED` (`pre_fault_status` `NULL`, `STARTED` or `RUNNING`) with no entry, and **nothing advances it**: `replayAll` has nothing to feed, `resumeFaulted` answers `FORWARD_FAULT`, and `FAULTED` time is outside every automatic driver — `SagaTimeoutRunner` and the compensation-retry sweeper both skip a `FAULTED` row, so the saga's `timeout()` never compensates it while it is faulted. Its forward side effects stay in place. The discard logs a `WARNING` naming the remedy, and `streamrune.saga.faulted_rows` keeps counting the row. Do not repair it in the database: compensate it with the same replayer:

```java
SagaDeadLetterReplayer.CompensateOutcome outcome = replayer.compensateFaulted(sagaId);
```

It is the claim the timeout runner would have made, taken from the faulted row: a compare-and-swap to `COMPENSATING` that stamps a fresh episode, then `compensate()` over the persisted state under the new episode's keys — no forward command runs again, and there is no key-age refusal and no `force`. If the saga can instead proceed without the discarded event, wait for a later correlated event to be held behind the fault and drain it with `replayAll(sagaId)`, whose forward write clears the fault. A saga that faulted before its genesis was applied has only `compensateFaulted`.

| Outcome | Meaning | Saga row afterwards / what to do |
|---|---|---|
| `TERMINAL` | Claimed and compensated. | `COMPENSATED` or `FAILED`. Verify downstream; a `WARNING` names `replayAll(sagaId)` if a live event was held behind the fault while the call ran. |
| `COMPENSATING` | Claimed; a compensation failed transiently or was refused admission, or the terminal write lost a race. | A claimed `COMPENSATING` episode: the sweeper, the timeout runner and correlated events re-drive it under the same keys. Nothing to do. |
| `POISON` | `compensate` threw on the new episode — or the claim could not convert the saga state, and nothing was written. | `FAULTED` inside the new episode with no entry — the give-up shape. Fix, deploy, then [`resumeFaulted(sagaId)`](#resume-a-give-up-fault). |
| `CLAIM_LOST` | A concurrent writer moved the row first, or a step of the saga is in flight in this process and the claim is not made underneath it; nothing was dispatched. | Re-read the row before deciding again. |
| `SAGA_NOT_FOUND` | No saga row of this replayer's type. | — |
| `NOT_FAULTED` | The row is live, `COMPENSATING` or terminal. | Unchanged. |
| `COMPENSATION_FAULT` | The row faulted inside a compensation episode; a fresh claim would re-execute its committed compensations. | Unchanged. Use `resumeFaulted(sagaId)`. |
| `ENTRIES_PENDING` | Dead-letter entries are pending for the saga. | Unchanged. `replayAll(sagaId)`, or `discard` each entry deliberately, then compensate. |

Every outcome is logged and counted by `streamrune.saga.compensate_faulted`. **Crash convergence:** before the claim commits nothing is written — rerun the call. After it commits the row is an ordinary claimed `COMPENSATING` episode (a rerun answers `NOT_FAULTED` and dispatches nothing), and its automatic re-drivers finish it under the same keys — the compensations the crashed call executed dedup and only the rest run.

### Verify (or discard)

After a `REPLAYED` (or `RESUMED`) outcome, confirm the saga progressed as expected (`SagaStore.load`, downstream projections/read models). If an entry should be abandoned instead of replayed (e.g. the business process was cancelled out-of-band, or its event cannot be read), call **`SagaDeadLetterReplayer.discard(sagaId, eventOffset)`** — no replay attempt required. Discard through the replayer, not `SagaDeadLetterStore.discard` directly: the replayer also clears the saga's shield once its backlog is empty, whereas a bare store delete leaves the shield set and the saga's live correlated events held. Discarding the last entry of a `FAULTED` saga leaves it with nothing to drain, so the replayer then logs a `WARNING` naming its remedy — [Compensate a stranded forward fault](#compensate-a-stranded-forward-fault) for a forward fault, [Resume a give-up fault](#resume-a-give-up-fault) for a fault inside a compensation episode.

**A replayed saga gets its whole deadline again.** `FAULTED` time does not count toward `timeout()`: the write that moves a saga from `FAULTED` back to `STARTED` or `RUNNING` restarts its deadline (`deadline_from`), so a saga replayed long after its fault is not compensated by the next `SagaTimeoutRunner` poll. To compensate a long-faulted saga instead of completing it, discard its entries and [compensate the stranded forward fault](#compensate-a-stranded-forward-fault).

### Retention and GDPR

Quarantine metadata, command-inbox rows, and command dead-letter queue entries are all subject to storage-limitation retention. Defaults are written as the [configuration reference](configuration.md#how-defaults-are-written) describes.

| Property | Default | Sweeper |
|---|---|---|
| `streamrune.saga.dead-letter-retention-max-age` | `7d` | `SagaDeadLetterRetentionSweeper` — deletes `saga_dead_letters` rows whose **`first_faulted_at`** (the immutable first-fault instant, kept by every re-quarantine) is older than the window, so repeated failed replays cannot extend an entry's life. **Never prunes a recovery handle:** an entry whose owning saga row is `FAULTED` or carries the dead-letter shield (`dead_letter_pending`), a named entry whose saga has no row, or a null-saga entry the replayer has resolved to a target (`target_saga_id`) — each is the only record of an event its saga never consumed, so it stays until a drain feeds it or an operator discards it, and `streamrune.saga.faulted_backlog` counts it meanwhile. A null-saga entry that was never resolved stays prunable. **Removing a saga row does not release its entries** — whether an operator deletes it by hand or application code calls `SagaStore.delete(...)` (for example, a cleanup of terminal sagas): the entries become row-less named entries, retained forever and counted in `faulted_backlog`. Discard them through `SagaDeadLetterReplayer.discard(sagaId, eventOffset)` before or after removing the row. **Must not exceed** `streamrune.inbox.retention-max-age`: a mid-compensation dead-letter that outlives its inbox dedup keys re-executes an already-succeeded compensation on replay (double refund), so the boot-time `SagaRetentionValidator` fails fast on a violating config, and a `SagaDeadLetterReplayer` built with `inboxRetentionMaxAge` refuses (`STALE_COMPENSATION_BLOCKED`) to resume a mid-compensation entry whose episode claim (`episode_claimed_at`, which every write that enters `COMPENSATING` stamps; a row in an episode without it is refused with `SagaUnstampedCompensationEpisodeException`, never measured from `updated_at`) is older than the inbox window |
| `streamrune.inbox.retention-max-age` | `7d` | `InboxRetentionSweeper` — deletes processed command-inbox rows older than the window; **must** exceed your actual broker redelivery/subscription-replay horizon, or a pruned key cannot prevent a genuine duplicate dispatch |
| `streamrune.dead-letter.retention-max-age` | `7d` | `DeadLetterRetentionSweeper` — deletes `dead_letter_queue` rows older than the window. A command DLQ entry stores the full command payload (`@Encrypted` fields encrypted, per the crypto-shredding mapper); this bounds how long it sits queryable. **Must not exceed** `streamrune.inbox.retention-max-age`: a keyed entry is replayed under its caller's key, and that replay is a no-op only while the inbox still holds the key's row — retried after the inbox sweeper pruned the row, it executes the command a second time although the caller's own retry already completed it. So the boot-time `CommandDeadLetterRetentionValidator` fails fast on a violating config whenever a `CommandInbox` and a `DeadLetterQueue` are configured, and the retry runner skips a keyed entry first received longer ago than the inbox window on its schedule (the store leaves it out of the read; `streamrune.dlq.awaiting_operator` counts it) and refuses it (`STALE_REPLAY_BLOCKED`) on an operator's `retry(commandId)`, unless the operator forces it after checking that the command's effect is absent. Decide on an entry within the window: discard it if its effect is present, retry it if not. **Independent of `streamrune.dead-letter.enabled`** — that switch turns off only the automatic retry runner; the bus keeps dead-lettering and this sweeper keeps pruning. Zero or negative is what turns pruning off |

All three accept the compact duration form (e.g. `7d`) or ISO-8601 (e.g. `PT168H`) on every integration; zero or negative disables pruning for that sweeper — **except** the two dead-letter windows, `streamrune.saga.dead-letter-retention-max-age` and `streamrune.dead-letter.retention-max-age`, where "disabled" means unbounded retention, which violates the "must not exceed inbox retention" invariant in the rows above and makes `SagaRetentionValidator.validateDeadLetterRetention` (sagas enabled and a `SagaDeadLetterStore` bean present, the default) or `CommandDeadLetterRetentionValidator` (a `CommandInbox` and a `DeadLetterQueue` configured) throw `IllegalStateException` at startup — every replica fails to boot rather than merely skipping pruning. To retain dead-letter entries longer, raise the dead-letter window **and** `streamrune.inbox.retention-max-age` together (or set the inbox property itself to zero/negative first, which the validators treat as "never prunes, so nothing can outlive it").

**With a `CommandInbox` of your own, set `streamrune.inbox.retention-max-age` to its actual pruning window** (zero or negative if it never prunes). The command dead-letter boot check and the retry runner's stale-key refusal read that property whatever inbox is wired; a value that disagrees with your pruning either refuses a valid configuration or replays entries whose rows are gone.

The saga dead-letter and inbox sweepers sweep an application bean declared with the PostgreSQL type (`PostgresSagaDeadLetterStore` / `PostgresCommandInbox`) when there is one, and otherwise the backend's own store, the one `BackendStores` built (so an application bean that returns `stores.commandInbox()` keeps its sweeper whatever type it declares). If your application supplies a `SagaDeadLetterStore` or `CommandInbox` of another type, the framework never sweeps it — retention for a store you own is yours to enforce (build the corresponding sweeper yourself and start/stop it with your own lifecycle). Without a `DataSource` there is no backend store to sweep; on Quarkus the saga producer then logs a `WARN`, so an absent saga dead-letter sweeper is never silent.

The command dead-letter sweeper follows the `DeadLetterQueue` bean instead. No integration creates a `DeadLetterQueue` for you — you declare the bean (typically `stores.deadLetterQueue()` in a bean method that takes the integration's `BackendStores` bean, as for the [outbox store](advanced/outbox.md#with-an-integration)) — and the framework registers a `DeadLetterRetentionSweeper` for whichever queue bean exists, so retention applies to a queue you supplied too. It does **not** depend on `streamrune.dead-letter.enabled`: that switch controls only the automatic `DeadLetterRetryRunner` (no `dead-letter-retry` relay component while it is `false`), whereas the bus dead-letters into the queue bean regardless. A deployment that turns automatic replays off and retries from an admin screen therefore still has its entries pruned after `streamrune.dead-letter.retention-max-age`; to keep them for ever, set that property to zero or negative (the sweeper logs at startup that retention is disabled), or declare your own `DeadLetterRetentionSweeper` bean, which replaces the framework's.

> **Saga compensation dwell invariant:** keep `streamrune.saga.compensation-retry-give-up-after` (default 1h) strictly **below** `streamrune.inbox.retention-max-age` (default 7d). A `COMPENSATING` episode that dwells past the inbox window loses its succeeded-compensation dedup keys to the sweeper, so a later resume re-executes an already-succeeded compensation (double refund / double stock release). With `streamrune.saga.compensation-retry-enabled=true` (the default — the setting this bound belongs to) the auto-configs validate this at startup and log a loud `WARNING` (with the exact values) if it is violated. Both dwell bounds (the sweeper's give-up horizon and `SagaTimeoutRunner.maxCompensatingDwell`) are measured from the episode's durable claim instant (`episode_claimed_at`, fault-cycle-immutable), never the refreshable `updated_at`, so a fault→replay cycle cannot reset the clock and re-open the dwell window. If you disable the compensation-retry sweeper but keep a `SagaTimeoutRunner`, set that runner's `maxCompensatingDwell` below the inbox window so the timeout path still caps dwell. A re-drive whose every failed command attempted nothing — refused admission (open circuit breaker, closing bus, interceptor veto), or refused by a replica behind the stored schema of the command's aggregate — is not counted as an attempt, so the give-up horizon never fires on it: a saga whose re-drives keep being refused stays `COMPENSATING` until one is admitted or the key-age guard below faults it; a deployment that wants a shorter bound caps the dwell with `SagaTimeoutRunner.maxCompensatingDwell`.
>
> **Runtime key-age guard:** the boot-time validation above only `WARN`s, and no in-process bound helps across a *deployment-wide outage* longer than the inbox window. The automatic re-drive paths therefore carry the same key-age guard as `SagaDeadLetterReplayer`'s `STALE_COMPENSATION_BLOCKED`, on the same `episode_claimed_at` anchor: the auto-wired sweeper FAULTs (without dispatching) any `COMPENSATING` episode older than `streamrune.inbox.retention-max-age` instead of re-driving it — even on its guaranteed first post-restart attempt — and a `SagaTimeoutRunner` does the same *before* its resume dispatch when its `Builder.inboxRetentionMaxAge` is set (application-declared runners: wire your deployment's inbox window there yourself, alongside `maxCompensatingDwell`). Such a FAULT means "this episode's dedup keys are unprovably fresh": reconcile which compensations actually executed before any forced resume. The event-path resume (a correlated or start event redelivered to a `COMPENSATING` saga) carries the same guard, armed on every `SagaRunner` bean by the integrations from the same property: it quarantines the event and FAULTs the saga instead of dispatching. A forced dead-letter replay is the one path that passes it — see `STALE_COMPENSATION_BLOCKED` under [Replay](#replay). A **zero/negative** `streamrune.inbox.retention-max-age` (inbox pruning disabled — keys never swept, never stale) normalizes to guard-inert in *every* consumer of the knob — sweeper, timeout runner, `SagaDeadLetterReplayer`, and the boot validator alike — so wire the raw deployment value everywhere without special-casing the disabled-pruning configuration.

`SagaDeadLetterEntry.errorMessage` may contain orchestrator exception text. Orchestrator authors are expected to avoid embedding raw event field values (potential PII) in exception messages, since this column is not itself subject to crypto-shredding — the framework cannot enforce this, only document it as an authoring expectation.

Crypto-shredding covers events, saga state, and the `@Encrypted` components of dead-lettered commands (the rest of a `dead_letter_queue` row — ids, user, error message — is plaintext until the row is deleted), and building the event store fails fast if a registered event or state type has an `@Encrypted` field but no `CryptoEngine` is configured. See the "GDPR crypto-shredding coverage and hardening" section in `docs/QUICKSTART.md` for the full detail (baggage allowlisting, post-forget snapshot behavior, the resurrection-race fix, and `CachedCryptoEngine`'s mandatory TTL).

**Snapshots are part of every erasure.** A snapshot stores the aggregate's state with every field not marked `@Encrypted` in the clear, and deleting the key does not touch it. `ForgetSubjectService` is therefore built only with a `SnapshotPurger` among its purgers — for `PostgresEventStore`, a `PostgresSnapshotStorePurger` that maps a subject to the streams whose snapshots hold its data — or with an explicit `withoutSnapshotPurge()`. The purge keeps a row without a state for each stream and raises its `purge_generation`, so a command in flight across the forget cannot store the snapshot it loaded before it, on any replica. With an integration, declare the purger as a bean, or set `streamrune.gdpr.snapshot-purge=none` (default `required`) if the application has never stored a snapshot; otherwise the application does not start. The integrations snapshot every 100 events by default, so `none` fits only an application that declared a `SnapshotPolicy.never()` bean from its first command; after a switch to `never()` keep the purger until the old rows are gone. See [Aggregate snapshots](advanced/gdpr-erasure.md#aggregate-snapshots-a-forget-needs-a-snapshot-purger).

## Operations runbook: a compensation episode opened under a forward step

A saga step reads the saga row, dispatches its forward commands and writes the row. A compensation claim that lands between the read and the write compensates from a state that does not include that step. Within one process the step lock keeps a timeout runner built from the saga's runner, and a second delivery on another thread, from making such a claim; the claims that still land there are a timeout runner's on another node or one given a lock of its own, a delivery's on another node whose own forward command was rejected, and that of a step nested on the thread of the step in flight. With the forward fence on (the default), every forward command the step dispatches after the claim is refused at its commit and the step resumes the episode, so a sample means commands the step stored *before* the episode opened — the executed-but-unrecorded step a cancel/void compensation covers. With a runner built with `forwardFence(false)`, a forward command the step commits after the compensation stays in place: the step's write loses its compare-and-swap, the redelivered event meets a saga in its compensation episode or a terminal one, and nothing dispatches an undo for that command. See [Timeout-driven compensation](advanced/saga.md#timeout-driven-compensation-and-compensating).

### Detect

- **With the forward fence on, a sample needs no alert.** Each command it counts was stored before the episode opened (a later one was refused at its commit), the line beside it is an `INFO`, and what remains is the compensation-completeness duty a cancel/void compensation meets. `streamrune.saga.forward_commands_fenced` counts the refused commands.
- **For runners built with `forwardFence(false)`, alert on any increase of `streamrune.saga.compensation_under_forward_step`**, tagged with `saga.type`. Each sample is one step that executed at least one forward command and then found a compensation episode on the row that does not record the step's event. The sample does not say in which order the command and the compensation were stored — that is what you inspect.
- **Find the saga in the log.** Each sample has a line from `SagaStepExecutor` — `WARNING` with the fence off, `INFO` with it on — that names the saga type, the saga id, the offset of the event the step was handling and the number of forward commands the step executed in that call.
- **With the fence off, two cases are not reported**, because the step that executed the late command loses no write of its own that would tell it. A step that fails with a retry-later failure at a later command (or whose process dies) after an earlier command committed late: its redelivery meets a terminal saga and runs no forward step. And a step whose own claim, after a rejected command, loses to a twin delivery of the same event on another node whose rejection did not repeat — the twin was rejected at an earlier command and compensated, and this step's earlier commands then succeeded. In both the saga is `COMPENSATED` (or `FAILED`) with a forward event of that saga stored after its compensation events; the comparison under *Inspect* shows it on any saga you look at.

### Inspect

- Read the event at that offset (`EventStore.readGlobalStream`) and the saga's `handle` for it: those are the forward commands in question, and their target aggregates are the ones to look at.
- Inspect the target aggregates of that saga for an effect its compensation did not undo: compare each target aggregate's stream with the saga's compensation events. A forward event stored before the compensation events is the case a cancel/void compensation covers. A forward event stored after them is an effect nothing undid.
- The saga row tells you how the episode was opened: `episode_cause_event_id` is `NULL` for a timeout claim and the id of the rejected event for a claim by a delivery.

### Act

- Undo the late effect with the command your domain has for it — the cancel/void command of that aggregate — dispatched by an operator; the saga is terminal and dispatches nothing further.

## Operations runbook: incomplete GDPR erasures

`ForgetSubjectService.forget(subjectId, requester)` runs synchronously and has no durable job behind it: a process that dies, or a step that fails, between the engine's tombstone, the key deletion, the audit rows and the purges leaves the erasure part-done. **The remedy is always the same: call `forget(subjectId, requester)` again for that subject.** Every step is idempotent and the re-call completes the shred, the purges and the query-cache eviction from wherever the previous call stopped; a part-done erasure never makes the subject readable again, because every engine records the tombstone before, or with, the key deletion. The [GDPR guide](advanced/gdpr-erasure.md#when-a-forget-does-not-finish-call-it-again) lists what each stopping point leaves behind.

### Detect

1. **At the call site.** Record each erasure request in your own store before calling `forget(...)`, and mark it done only when the call returned a `ForgetResult` with `fullyErased() == true`. A call that threw (an exception from `deleteKey`, or an `Error` carrying the crypto-shred-completed note), returned `fullyErased() == false`, or never returned (the process died) leaves the request open. This is the only signal for a process that died inside `deleteKey` before any audit row was written.
2. **Metrics and logs.** `streamrune.gdpr.purge_failed` (page on any nonzero value) and the WARN lines `GDPR forget ... failed for subject-hash=...`.
3. **Audit log.** With an audit store configured, each forget writes a `GDPR_FORGET` row with `outcome = 'SUCCESS'` and no `error_message` once the key is deleted (the shred row), then one `SUCCESS` row `purged read model '<name>'` (or a `FAILURE` row) per purger. `aggregate_id` holds the subject's hash, `SubjectId.of(id).redacted()`, never the raw id; `user_id` holds the requester, and the same hash when the subject requested its own erasure. An erasure is incomplete when its latest shred row is missing, or is not followed by a `SUCCESS` row for every registered purger:

```sql
-- Subjects whose latest shred row lacks a SUCCESS row for some purger.
-- :purger_count is the number of SubjectDataPurgers the ForgetSubjectService was built with.
WITH shred AS (
  SELECT aggregate_id AS subject_hash, max(id) AS shred_row
  FROM audit_log
  WHERE command_type = 'GDPR_FORGET' AND outcome = 'SUCCESS' AND error_message IS NULL
  GROUP BY aggregate_id)
SELECT s.subject_hash
FROM shred s
LEFT JOIN audit_log p
  ON p.aggregate_id = s.subject_hash AND p.id > s.shred_row
 AND p.command_type = 'GDPR_FORGET' AND p.outcome = 'SUCCESS'
 AND p.error_message LIKE 'purged read model %'
GROUP BY s.subject_hash
HAVING count(DISTINCT p.error_message) < :purger_count;

-- Subjects with a FAILURE row (deleteKey, a purge or the query-cache eviction failed) and no
-- shred row after it.
SELECT DISTINCT f.aggregate_id AS subject_hash
FROM audit_log f
WHERE f.command_type = 'GDPR_FORGET' AND f.outcome = 'FAILURE'
  AND NOT EXISTS (
    SELECT 1 FROM audit_log s
    WHERE s.aggregate_id = f.aggregate_id AND s.id > f.id
      AND s.command_type = 'GDPR_FORGET' AND s.outcome = 'SUCCESS' AND s.error_message IS NULL);
```

The audit log holds hashes, so map a hit back to a subject through your own request record (step 1), or compute `SubjectId.of(candidate).redacted()` for the ids you hold. The queries read the latest shred row per subject, so they cannot see a forget that died before writing any row for a subject an earlier erasure already covered (a subject forgotten, reinstated, then forgotten again): the earlier, completed erasure is the latest row they find. Step 1 covers that case.

### Fix and re-run

Fix the cause first (the key store, the audit store, the read model a purger writes to), then call `forget(subjectId, requester)` again with the same subject id. Confirm the result's `fullyErased()` is `true` and that the audit query above does not list the subject. Re-calling an erasure that had in fact completed is harmless: it repeats every step and adds one more set of rows to the append-only audit log.

### Query cache on other instances

The re-call, like the original call, evicts the `CachingQueryBus` of the instance it runs on only. Other instances keep their cached `@Cacheable` answers until the entries' TTL expires; see [Cached query answers are evicted](advanced/gdpr-erasure.md#cached-query-answers-are-evicted) for how to bound that.

## Operations runbook: projection dead letters

**Scope: `CONTINUOUS` and `SCHEDULED` projections only.** `INLINE` projections (see
[Execution modes](concepts.md#execution-modes)) have no dead-letter mechanism, no checkpoint, and
no replay path — a throwing `process()` is logged and swallowed by `InlineProjectionInterceptor`,
and the triggering command still reports success. If an INLINE projection needs the recovery this
runbook describes, register the same projection logic under CONTINUOUS or SCHEDULED as well.

When a projection batch fails under the DLQ error strategy, the runner classifies the error via `ProjectionErrorClassifier` (default, walking the whole cause chain: infra failures — an `SQLException` that is not about the row, a bare `CryptoOperationException`, and `EventStoreException`/`IOException`/`UncheckedIOException` frames — are `TRANSIENT`; an `SQLException` of SQLSTATE class `22`, `23` or `44` (a value the column refuses, a violated constraint or check option), JSON that does not parse or bind, a `SubjectForgottenException`, a deterministic frame such as `EventDeserializationException`/`UnknownEventTypeException`/`CryptoMappingException`/`ReadModelSerializationException`, and everything else are `POISON` — see [Which failures are retried](concepts.md#delivery-modes--what-a-projection-promises), and `ProjectionErrorClassifier.DEFAULT` for the precedence). A `TRANSIENT` error is retried with capped-exponential backoff and is **not** dead-lettered if it recovers, and one that is an outage of the database or the key store is retried for as long as it lasts; a `POISON` error (or a `TRANSIENT` error that exhausts the retry bound) is dead-lettered. **Both** `ContinuousProjectionRunner` and `ScheduledProjectionRunner` dead-letter and **continue** past the failed range rather than halting the projection (`state=ERROR`). Either way the failed `[fromOffset, toOffset]` range is captured in the `ProjectionDeadLetterStore` (`projection_dead_letters` table) for an operator to inspect and replay once the cause is fixed, leaving a hole in the read model behind the checkpoint in the meantime.

`SKIP` classifies and retries in the same way, but a batch it gives up is recorded nowhere: the only traces are the `streamrune.projections.skipped` counter and a WARN that names the projection, the first and the last offset of the batch, its number of events and the failure, and there is no entry to replay. **Alert on any increase of `streamrune.projections.skipped`.** Rebuild the read model to fill the hole (see [Offset reset / rebuild path](#offset-reset--rebuild-path)).

### Detect

- **Alert on `streamrune.projections.failed`.** Every projection processing failure increments this counter, tagged with `projection.name`. A run of `TRANSIENT` failures that keeps recovering is not itself a problem (no dead-letter, the projection keeps making progress). One that does not recover holds the projection at its checkpoint while the same batch is retried, up to 50 failures and about 45 minutes of backoff under `SKIP` and `DLQ`, and without a limit during an outage: the health entry reads `DEGRADED` with a rising error count, and `streamrune.subscriptions.lag` grows. Alert on a sustained rate, or on this metric combined with a growing dead-letter backlog. A `ProjectionCheckpointSaveException` retry (a projection on `nonAtomicAtLeastOnce()` whose checkpoint store is unavailable) counts on `streamrune.projections.failed` and shows as growing lag; it is never dead-lettered. On a continuous runner's live path each such retry logs the runner's WARN and also the subscription poll loop's `Poll loop '…' failed (N consecutive failure(s)); retrying in … ms` ERROR with a stack trace — the projection itself is healthy; the offset store is not.
- **Enumerate dead letters** with `ProjectionDeadLetterStore.read(projectionName, limit)` (one projection) or `readAll(limit)` (across all projections) — both return **oldest first** (`failedAt` ascending, tie-broken by `fromOffset` ascending), so a backlog larger than `limit` still surfaces its oldest (earliest-blocking) entries first instead of stranding them behind the newest. Each `ProjectionDeadLetterEntry` carries the projection name, the failed `fromOffset`/`toOffset`, `batchSize`, the exception class name (`errorType`) and message (`errorMessage`), `attempts`, and `failedAt` — metadata only, never the event payload.

**An entry says that a batch was given up, not that it is missing.** The runner writes the entry
first and moves the checkpoint second. When the move fails or the runner stops in between, the batch
is read again. If it goes through then, the range is applied and its entry stays; replaying it applies
the range a second time, which `process` has to bear anyway. Nothing deletes entries by age:
`projection_dead_letters` has no retention setting and no sweeper, because an entry is the only
record of its hole. Replay an entry, or call `discard(entry)` with the entry you have read once you
know that its range is in the read model.

**An entry never gets shorter.** There is one entry per projection and first offset. When a batch
from the same offset is given up again, the entry takes the error and the time of the last write and keeps
the longer of the two ranges. A leader that has lost its lease can write its entry late, after the next leader has
moved the checkpoint past a longer batch, and the entry is then the only record of the events at its
end. `discard(entry)` returns `false` and removes nothing when the entry has grown since you read it;
`discard(projectionName, fromOffset)` removes it in any case.

**A `ProjectionDeadLetterStore` of your own has to do the same.** Its `save` keeps the longer range,
in the write itself, and `discard(entry)` removes the entry only if its `toOffset` is not above that
of the entry it is given, in one conditional delete. A decorator around a store of the framework has
to forward `discard(entry)`. Without that, the inherited default reads the entry again and then
deletes it, and a runner that gives up a longer batch between the two loses the end of it. Until your
store does both, stop the runner of a projection before you replay its dead letters.

### Inspect

To see the actual data, re-read the event store over the entry's `[fromOffset, toOffset]` range — `event_stream` remains the single crypto-governed source of truth. A range none of whose events is left in the event store comes back empty; replaying such an entry discards it without processing, which is the correct outcome. An event that is stored and cannot be read, for example one of a type nobody registered, is no empty range: the read throws, and the replay counts the entry as `failed` and keeps it. Crypto-shredded events are still read — with their `@Encrypted` fields redacted — and a replay feeds them like any other.

### Fix and deploy

A dead-lettered batch failed deterministically (a projection bug or poison data), so replaying it against unchanged code just re-fails. Diagnose the root cause in `Projection.process(...)`, fix it, and deploy before replaying.

### Replay

Once a fix has shipped, drive recovery with `ProjectionDeadLetterReplayer` (no builder — a direct constructor takes the event store, the dead-letter store and each projection's `CheckpointTarget`: the pair its runner registration reads and commits through). Each projection replays on its own target's processor, so one replayer serves projections of several read-model stores. Replay is explicit and operator-driven; there is no background loop.

```java
// The read-model store a projection is routed to (the default store is the `postgres` one), or
// the event store's subscription checkpoint for an at-least-once projection routed to no store.
Map<ProjectionName, CheckpointTarget> targets =
    Map.of(
        ProjectionName.of("order_summary"), readModelStore.checkpointTarget(),
        ProjectionName.of("audit_feed"), offsetStore.subscriptionCheckpoint()); // writes elsewhere
ProjectionDeadLetterReplayer replayer =
    new ProjectionDeadLetterReplayer(eventStore, projectionDeadLetterStore, targets::get);

// Replay up to maxEntries dead letters for one projection, oldest range first.
ProjectionDeadLetterReplayer.ReplayResult result =
    replayer.replay(
        ProjectionName.of("order_summary"),
        orderSummaryProjection,
        ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, // the mode it is registered with
        50);

int recovered = result.replayed();   // entries re-processed (or empty); each is discarded
                                     // unless it grew to a longer range meanwhile, or
                                     // discard(entry) of your own store did not find it
int stillDead = result.failed();     // entries that failed again and were kept, also when
                                     // process() caught the exception of a failed statement
int fenced = result.fenced();        // entries the projection applied nothing from, kept
```

No failed and no fenced entry does not mean that the queue is empty: `read(projectionName, 1)` says whether the projection has entries left.

A projection the function returns `null` for is refused before any entry is read. A runner whose projections all commit through one default pair can pass that one `AtomicBatchProcessor` instead of the function.

**Build the map from the routes, not from the mode — a wrong map fails silently.** Nothing checks
the function against the runner's routing (an integration keeps the routed targets to itself), so
read each projection's target from the runner's startup INFO line (`… (checkpoint target
'<target>') …`) or its `store` health detail. The trap is an `AT_LEAST_ONCE_IDEMPOTENT`
`BaseProjection` over the injected `ProjectionRepository`: that repository is the `postgres`
store's, so routing sends the projection to the `postgres` store by its `writeTarget()` (rule 2 of
[How a projection finds its store](read-model-stores.md#how-a-projection-finds-its-store)), and it checkpoints in
`readmodel_checkpoint`, not on the subscription checkpoint. Mapped to
`offsetStore.subscriptionCheckpoint()`, its replay locks the `subscription_checkpoint` row (seeding
a stray one) while its live batches lock `readmodel_checkpoint`: replay and live batches do not
exclude each other, and a read-modify-write update can be lost — exactly what the replayer's lock
exists to prevent. Only an at-least-once projection that writes outside every store belongs on the
subscription checkpoint. A transactional projection mapped to the wrong store has its range written
into that store's database instead of its own.

Each entry is re-read from the global stream and fed to the projection through `Projection.processDeadLetterReplay`; on success the entry is discarded, unless it has grown to a longer range meanwhile: it then stays for the next replay. An `INFO` line names each entry that was replayed and not removed, also one that the `discard(entry)` of a store of your own did not find. A still-failing entry is kept and logged, and the remaining entries are still attempted, so one poisoned batch does not block recovery of the others. A feed that returns normally but reports it applied **nothing** keeps the entry too and counts it as `fenced`: a self-fencing projection such as `WindowedProjection`, whose offset fence has already moved past the hole, reads the never-accumulated range as done, and it applies nothing either from a range that starts in such a hole and reaches past the fence — replay such an entry from a fresh process before the live runner advances again, or discard it deliberately. A `Projection` decorator must forward `processDeadLetterReplay` to its delegate (the shipped decorators do), or a wrapped self-fencing projection reports "applied" and the replayer discards the range's only record.

**Replay is safe while the projection is live**, with the dead-letter stores of the framework. A store of your own, or a decorator, that inherits `discard(entry)` needs the runner stopped first ([why](#operations-runbook-projection-dead-letters)); `replay` is the same call then. Each range runs through the processor under the lock a live batch takes — on `JdbcProjectionRepository` the projection's `readmodel_checkpoint` row, `FOR UPDATE` (on the subscription checkpoint processor of an at-least-once projection, its `subscription_checkpoint` row) — so a replay and a live batch of one projection never interleave, on one replica or across several, and a read-modify-write projection does not lose either side's update. A `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` projection is handed the replay transaction's repository and its range is applied all-or-nothing; an `AT_LEAST_ONCE_IDEMPOTENT` projection is handed `null` and writes through its own repository while the replay holds the lock. A replay holds that lock for as long as the projection takes to apply the range, and the live runner waits for it: replay in batches (`maxEntries`) sized for the lag you accept.

`Projection.process(List)` **must be idempotent** under every delivery mode — the lock covers concurrency, not re-application. Replay is at-least-once: it commits the range and then discards the entry, so a crash (or a failed discard) between the two leaves the range applied and the entry queued, and the next replay applies the range again. It is also an out-of-order patch behind the projection's checkpoint (the checkpoint is never moved): later offsets in the stream were already applied when the batch was skipped.

A projection registered on `AtomicBatchProcessor.nonAtomicAtLeastOnce()` has no such lock, and `replay` refuses it with an `IllegalStateException`. Stop that projection's runner and call `replayWithRunnerStopped(name, projection, maxEntries)`; the caller guarantees nothing else is processing the projection, and nothing verifies it. Under `nonAtomicAtLeastOnce()` a dead-letter entry can only come from a projection failure, never from a checkpoint-save failure.

A projection that began at the head has no dead letter from before its start, unless an earlier projection of the same name left one: `discard` on the checkpoint store does not delete dead letters, and `replay` does not compare a range with the start. Read the pending entries before you replay them after a `discard`.

Because a dead-lettered range does not halt the projection, there is nothing to restart — the runner is already past the range and continuing live; replaying just clears the queued entry and backfills the hole sooner.

## Multi-replica deployment

This section concerns PostgreSQL: a SQLite database serves one instance (see
[SQLite setup](#sqlite-setup)).

Running more than one instance of the same application is fully supported, and the framework **enforces** single-active-consumer per projection name — and for the command dead-letter retry runner and the saga compensation retry sweeper — via a persisted, DB-clocked lease (`LeaseBasedLeadership`) instead of only documenting it as a requirement. Event subscriptions, saga subscriptions included, are not gated (see below).

> **Read-side scales horizontally; the write-side global append does not.** Adding instances scales
> reads, projections, and *per-aggregate* command concurrency — but **not** the global append rate.
> Plan write capacity against the single write lane below before sizing a write-heavy cluster.

### The aggregate lock across replicas

The three integrations wire `LocalStripedLocker` as the `AggregateLocker`: a lock in the memory of
one process, which serializes the commands of one aggregate on one replica and nothing across
replicas. Two replicas that run a command on the same aggregate at once both load it, and the second
append fails its version check (`OptimisticLockException`): the bus reloads and decides again, up to
its retry policy, and then fails and dead-letters the command; and the after-phase of the two
commands (an `INLINE` projection) is not held in commit order. The startup line of the integration
names the locker (`Locker: LocalStripedLocker`). On more than one replica, declare
`PgAdvisoryLocker.withDedicatedPool(jdbcUrl, username, password, maxPoolSize)` as the
`AggregateLocker` bean: a PostgreSQL transaction-scoped advisory lock per stream, held on a
connection of the locker's own pool for the whole command. To observe that pool, pass a HikariCP
`MetricsTrackerFactory` as a fifth argument,
`withDedicatedPool(jdbcUrl, username, password, maxPoolSize, metricsTrackerFactory)`:
`new MicrometerMetricsTrackerFactory(registry)` gives `hikaricp.connections.*` tagged with the pool's
name, `streamrune-advisory-lock`; without one, the lock pool's saturation shows only as failed lock
acquisitions (a `LockException` after the pool's 10-second connection timeout). These two build a
HikariCP pool as a convenience; `PgAdvisoryLocker.withDedicatedPool(pool)` takes a `DataSource` the
application built for the locker alone, with any pool library (on Quarkus, an Agroal pool), and
closes it with the locker when it is `AutoCloseable` — size it as below and give it a bounded
borrow timeout. The integration's default steps aside for an application's bean:

```java
// Spring: the auto-configured locker is @ConditionalOnMissingBean(AggregateLocker.class).
@Bean(destroyMethod = "close") // the locker owns its pool
AggregateLocker aggregateLocker(
        @Value("${spring.datasource.url}") String url,
        @Value("${spring.datasource.username}") String username,
        @Value("${spring.datasource.password}") String password) {
    return PgAdvisoryLocker.withDedicatedPool(url, username, password, 10);
}
```

```java
// Quarkus: the produced locker is a @DefaultBean.
@ApplicationScoped
public class AggregateLockerProducer {

    @Produces
    @Singleton
    AggregateLocker aggregateLocker(
            @ConfigProperty(name = "quarkus.datasource.jdbc.url") String url,
            @ConfigProperty(name = "quarkus.datasource.username") String username,
            @ConfigProperty(name = "quarkus.datasource.password") String password) {
        return PgAdvisoryLocker.withDedicatedPool(url, username, password, 10);
    }

    void close(@Disposes AggregateLocker locker) throws Exception {
        ((AutoCloseable) locker).close(); // the locker owns its pool
    }
}
```

```java
// Micronaut: the module's locker is @Requires(missingBeans = AggregateLocker.class).
@Factory
class AggregateLockerFactory {

    @Singleton
    @Bean(preDestroy = "close") // the locker owns its pool
    PgAdvisoryLocker aggregateLocker(
            @Value("${datasources.default.url}") String url,
            @Value("${datasources.default.username}") String username,
            @Value("${datasources.default.password}") String password) {
        return PgAdvisoryLocker.withDedicatedPool(url, username, password, 10);
    }
}
```

**The connection budget.** A command holds its lock connection for its whole run and borrows a
second connection from the application's pool for its load and its append, so size the lock pool for
the commands one replica runs at once, and the application's pool for the load and the append alone;
the two pools of every replica together stay below PostgreSQL's `max_connections`. The lock pool
`withDedicatedPool(jdbcUrl, username, password, maxPoolSize)` builds is fixed-size: it opens
`maxPoolSize` connections and keeps them open whether the replica runs commands or not, so the
budget of a replica's lock pool is its maximum, at rest as under load. It does not grow on demand
because HikariCP cannot be relied on to grow a pool under a burst: a pool below its maximum decides
whether to open another connection from a count of waiting borrowers each one read when it arrived,
so when the commands of a burst ask in another order than they arrived it opens fewer connections
than they wait for. The command left over gets a connection when another command returns one, when
a later command asks for one, or when the pool's housekeeping tops it up (every 30 seconds); if none
of these happens within the 10-second connection timeout, its lock acquisition fails with a
`LockException` while the pool is still under its maximum; the command bus retries it under its
default retry policy, the retry opens the missing connection, and the command completes about ten
seconds late. To hold fewer
connections at rest, pass a pool of your own to `withDedicatedPool(pool)`. A HikariCP pool serves a
burst without growing only up to its `minimumIdle`, and a larger `maximumPoolSize` does not change
that: set `minimumIdle` to the largest burst that must not wait and `maximumPoolSize` above it as
headroom, and a burst beyond `minimumIdle` can leave one command waiting as described. Or use a pool
library whose growth opens a connection for every waiting borrower. The application pool's
recommended `minimumIdle` equal to `maximumPoolSize` (see [PostgreSQL setup](#postgresql-setup))
keeps it out of the same race. The lock pool checks each idle connection once a minute (HikariCP's
keepalive), so a firewall or load balancer that drops idle connections does not leave dead ones for
a command to draw.

Add it up per replica. With the application pool of 10 recommended above and a lock pool of 10, a
replica holds 20 connections at all times, plus the one LISTEN connection of the integrations'
push delivery (unless `streamrune.subscription.listen-notify.enabled=false`), one for every
`HybridEventSubscription` it runs and one for the crypto engine's forget channel when its cache is
on; with two of those, 22. PostgreSQL's default `max_connections` of 100, three of them reserved for
superusers, fits four such replicas and not five. A rolling update that starts a new replica before
it stops an old one needs room for one replica more than you run, so run three, raise
`max_connections`, or lower the pools of each replica. A command whose `INLINE` projection
dispatches a command on another aggregate holds a second lock connection (see
[the dedicated lock pool](#postgresql-setup) above). `streamrune.lock-timeout` bounds the wait for a
lock with either locker.

### Rolling out an event-schema change

A replica reads only what its own code understands, and three rules decide what that is:

- **The stored `schema_version` must not be above the reader's.** A store stamps every appended
  event with the `currentVersion()` of its upcaster for the type (1 without one), and a store whose
  chain stops below the stored version refuses the event with `EventSchemaAheadException`. This
  refusal is retry-later: it never quarantines anything.
- **The stored event type must be registered with the reader.** A type the reader's
  `EventTypeRegistry` does not know fails with `UnknownEventTypeException`. It is deterministic on
  purpose: nothing stored tells "a newer release wrote it" apart from "this application forgot to
  register it", and a missing registration must fail loudly. A projection halts on it; a saga's
  forward command that meets it is quarantined (`FAULTED`, its event a saga dead-letter entry) and
  completes after the fix with `SagaDeadLetterReplayer.replayAll`, nothing compensated.
- **The stored payload must bind strictly to the reader's event class.** A property the class does
  not declare fails with `EventDeserializationException`, also deterministic read poison. A property
  the class declares but the payload lacks binds as `null` (or the primitive default).

The rule that follows: **every change to an event payload's shape bumps the event's schema
version**, an added field included. A shape change is anything that changes what binds: an added,
removed, renamed or retyped field, a new enum constant, a new polymorphic subtype, and a field
added to a nested record — the last bumps every event type that embeds the record. A replica still on the previous release then meets the first
rule, a transient pause, instead of the third, a halt or a misread. Only the new release's replicas
read the new events, and they read the old ones through the upcaster.

The first replica of a new release that appends such an event creates a window in which every
replica still on the previous release is behind. What those replicas do in the window:

| What the old replica does | Schema-version bump (`EventSchemaAheadException`) | New event type (`UnknownEventTypeException`) | Shape change without a bump |
|---|---|---|---|
| A command that loads an aggregate carrying a newer event, other than a saga's | fails, is dead-lettered (the caller gets `CommandDeadLetteredException`), does **not** count toward the circuit breaker | fails, is dead-lettered, does not count toward the breaker | an added or renamed field fails with `EventDeserializationException`, is dead-lettered and does not count toward the breaker; a removed field binds as `null` and the command decides on it with no failure |
| A saga's forward command that loads such an aggregate (a saga's commands are never dead-lettered) | fails and compensates nothing: the saga is left as it is, the event is delivered again, and the step completes on an upgraded replica | fails, and the saga is **quarantined**: `FAULTED`, its event a saga dead-letter entry, nothing compensated; `SagaDeadLetterReplayer.replayAll` completes the step once the type is registered | an added or renamed field fails with `EventDeserializationException` and the saga **compensates**; a removed field binds as `null` and the command decides on it with no failure |
| A projection it leads | stops at the first newer event and retries it (lag, no quarantine), health `DEGRADED` with the failed reads as errors, until the replica is upgraded; its lease then passes to an upgraded replica | halts after the read-poison bound (5 consecutive failures by default) with health `DOWN`, until the replica is upgraded | halts after the read-poison bound with health `DOWN` (an added or renamed field, `EventDeserializationException`); a removed field reads as `null` with no failure at all |
| A subscription you build yourself that it leads (a saga's, a process manager's) | stops at the first newer event and retries it (lag, no quarantine), health `DEGRADED` with the failed reads as errors, until the replica is upgraded; its lease then passes to an upgraded replica | stops at the page that holds the event and retries its read with backoff, health `DEGRADED` with the failed reads as errors, until the replica is upgraded; its lease then passes to an upgraded replica | as for a new event type (an added or renamed field, `EventDeserializationException`); a removed field reads as `null` with no failure at all |
| Every other command | runs normally | runs normally | runs normally |

A dead-lettered command replays once its entry is retried on an upgraded replica. The retry runner
is leased, so its automatic attempts run where the lease is, and the lease moves only when its
holder stops or fails to renew it: until then a replay may run on a replica still behind. Such a
replay fails with the same refusal and counts no attempt (`RetryOutcome.READER_BEHIND`): the entry
keeps its attempt count, and only its last attempt time becomes the replay's, so it is replayed
again once the backoff of its next attempt has passed. A poll states its replays that answered so
in one line, at INFO, which names what the replica lacks — each event type with the schema version it
is stored at and the version the replica reads up to — and the command types refused, five of each
at most with a count of the rest (DEBUG names each entry), and `streamrune.dlq.reader_behind`
counts them by command type: a rate that stays above zero after the rollout ended means the
replica that holds the runner's lease is still behind, and the line says which version it reads. A long rollout therefore neither exhausts the entry (five attempts span about 31
minutes with the integrations' defaults, about 15 under `DeadLetterRetryPolicy.DEFAULT`) nor,
under `discardAfterMaxRetries`, discards the command. Such a replay takes no slot of the poll's
batch either: the poll goes on to the entries behind it in the page it read (ten batches), which are
replayed in the same poll. The recorded time moves the entry behind the entries queued after it in
the queue's least-recently-active order, so a run of entries behind the stored schema longer than a
page delays the entries after it by one poll per page it fills, and a poll that reaches the end of
a full page with its batch not full while an entry is queued after the page states its line at WARN
instead, because it did not reach that entry (the poll reads one row beyond the page to know, and
reaches it in a later poll); nothing is lost. The runner replays a keyed entry automatically; an unkeyed one waits for an operator under the default policy, and an
operator's `retry(commandId)` on a replica still behind answers `READER_BEHIND`, counts no attempt
and records the replay's time.

A command a saga dispatches is never dead-lettered: the saga subsystem owns its recovery. Its
forward command that meets the refusal is retry-later, so the saga runner leaves the saga exactly
as it was, claims no compensation and lets the failure propagate; the subscription delivers the
event again, and the step completes once a replica that reads the newer event delivers it (the
same replica after its upgrade, or the replica that takes over the saga's lease), with the commands
that had already run answered from the command inbox. A saga whose `timeout()` elapses meanwhile is
compensated by its `SagaTimeoutRunner`, on the deadline the saga sets. A compensation command an old
replica refuses this way attempted nothing either: the episode stays `COMPENSATING`, and the
compensation retry sweeper does not count the re-drive. Its give-up horizon
(`streamrune.saga.compensation-retry-give-up-after`, `1h` by default) is the episode's age since
its claim (`episode_claimed_at`), applied only to a saga the sweeper re-drove in the cycle before,
so it does not fault the saga during the rollout, and the first re-drive on a replica that reads
the event completes the compensation. The key-age bound (`streamrune.inbox.retention-max-age`, `7d`
by default, from the same claim) still faults an episode that outlasts it; `resumeFaulted` resumes
it once the replicas read the event.

Choose the procedure by the kind of change:

1. **An event payload changes shape: bump its schema version.** The version is the
   `currentVersion()` of the type's `EventUpcaster`, so a bump always needs one, even when nothing
   is transformed: without an upcaster the type is version 1. Register one per type (as an
   `EventUpcaster` bean with an integration, or with `PostgresEventStore.builder().upcasters(...)`)
   whose step for the old version makes the stored payload bind to the new class:
   - an **added** field needs no rewrite — make it nullable, or default it in the record's compact
     constructor — so the step returns the payload unchanged. A primitive whose default is not
     `0`/`false` is the exception: the compact constructor cannot tell an absent key from a stored
     `0`, so the step writes the default (`eventData.putIfAbsent("priority", 5)`);
   - a **removed** field must be dropped from the payload (`eventData.remove("note")`), or the
     strict read of an old event fails on it;
   - a **renamed** field moves the value (`eventData.put("total", eventData.remove("amount"))`);
   - a **retyped** field converts it.

   ```java
   public final class OrderPlacedUpcaster implements EventUpcaster {
     @Override
     public EventType eventType() {
       return new EventType("OrderPlaced");
     }

     @Override
     public int currentVersion() {
       return 2;
     }

     @Override
     public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
       // 1 -> 2 added the optional giftMessage field: an old payload binds as it is.
       return eventData;
     }
   }
   ```

   The next change of the same type raises `currentVersion()` to 3 and adds the step for
   `fromVersion == 2` to the same upcaster: one upcaster owns every step of its type. The store
   refuses to start with an upcaster for a name the `EventTypeRegistry` does not know, or with a
   `currentVersion()` below 1.

   A step receives the values of the stored JSON. A number with a fraction or an exponent is a
   `BigDecimal` with every digit, never a `Double`; a whole number is an `Integer`, a `Long` or a
   `BigInteger`. Read a number as `(Number) value`, or as `new BigDecimal(value.toString())` for
   exact arithmetic, rather than with a cast to one class.
   A `double` of `-0.0` reads as `0.0` after an upcaster. An `@Encrypted` field is its ciphertext:
   a step can rename or drop it, not read or split it.
   [The API reference](../reference/api.md#44-eventupcaster) lists every type.

   In a test, `EventPayloadAssertions.assertUpcastBinds(upcaster, oldJson, 1, OrderPlaced.class)`
   from `streamrune-test` takes the old payload as JSON text, hands it to the steps as the store does
   and checks that their output binds to the new class, and
   `EventPayloadAssertions.assertRoundTrips(event)` that the class reads what it writes. Then roll
   out replica by replica (procedure 4) or stop and switch (procedure 5).
2. **A new event type: readers first.** Release A registers the type (its class in the
   `EventTypeRegistry`, and whatever the projections and sagas do with it) and emits it nowhere;
   roll A out completely. Release B emits it. A replica that has not registered the type halts its
   projections on the first such event, so no writer may emit it while such a replica runs. The
   same order protects sagas: on such a replica a saga's forward command that loads an aggregate
   carrying the type fails with `UnknownEventTypeException`, and the saga is quarantined
   (`FAULTED`) until the type is registered and `SagaDeadLetterReplayer.replayAll` runs.

   **2b. An event type is renamed: alias first, then swap.** A replica reads only the names its
   registry knows, and the registry writes each class under its canonical name. A rename therefore
   ships in two releases. Release A registers the new name as an alias of the class and keeps
   writing the old one (`registerEvent("OrderPlaced", OrderPlaced.class)` and
   `registerEventAlias("OrderSubmitted", OrderPlaced.class)`); roll A out completely. Release B
   swaps them: the new name becomes canonical and the old one an alias, so every replica of A
   reads what B writes and B still reads the rows stored under the old name. Keep the old name as
   an alias for as long as rows stored under it exist. An `EventUpcaster` is keyed by a stored name
   (its `eventType()`), not by the class: a store stamps an appended event with the
   `currentVersion()` of the upcaster for the name it writes, and reads a row through the upcaster
   for the name the row carries. An event type with an upcaster therefore needs one under every name
   its rows carry, the alias included, with the same steps and the same `currentVersion()`, in
   release A as in release B and in every later schema bump: rows under a name without an upcaster
   are written and read at version 1, and a row stored above that is refused with
   `EventSchemaAheadException`.

   **2c. A command class is moved, renamed or given another name.** A command is stored in the
   command inbox, the dead-letter queue and the audit log under its registered name: its simple
   class name unless `CommandNames` or an explicit `CommandTypeRegistry` names it otherwise. A
   move to another package changes nothing. A rename changes the default name, so pin the name as
   stored (`CommandNames.builder().name("ShipOrder", DispatchOrder.class)`) in the release that
   renames the class. A changed name ships in two releases, as an event name does: release A keeps
   writing the old name and reads the new one as an alias, release B writes the new name and keeps
   the old one as an alias for at least the inbox retention window
   (`streamrune.inbox.retention-max-age`) and while dead-letter entries are stored under it. Before
   a command type is removed, replay or discard its dead-letter entries. A replica that meets a
   name it does not answer to refuses a keyed re-send (a saga's forward command is quarantined
   instead), and its dead-letter runner counts the entry as an unknown command type and replays it
   without counting an attempt once a replica that knows the name holds its lease. See
   [Event, command and saga names](advanced/type-names.md).

   **2d. A saga is renamed, added or removed.** A saga is stored under the name its `sagaType()`
   returns. Renaming or moving its state class, its orchestrator or its decider changes nothing
   stored. The name itself has no alias: its rows, its saga dead-letter entries, the origins and
   correlation ids of the events its commands produced and its idempotency keys keep the name they
   were written with. A changed name is therefore a drain-and-switch, never a rolling deployment:
   (0) stop the saga's start events and let the release that drives the old name end its sagas,
   replaying or compensating the quarantined ones; (1) stop every replica; (2) check that no saga of
   the old name is `STARTED`, `RUNNING`, `COMPENSATING` or `FAULTED` and that no saga dead-letter
   entry of it is left; (3) retype the ended rows (`UPDATE saga_state SET saga_type = 'new-name'
   WHERE saga_type = 'old-name'`, and the same for `saga_dead_letters`) — delete only the rows of
   sagas whose start events will not be read again: a start event read again over no row starts
   its saga again under keys the inbox has never seen, and its commands run a second time; (4) give
   the saga's subscription a new name with the saga and move its checkpoint to the head; (5) start
   the release of the new name. Rename the subscription with the saga: a release that runs the
   subscription under the other saga name reads past the replies of the other name's sagas, which
   are then compensated at their deadline although every step succeeded. A rollback across a rename
   is a drain-and-switch in the other direction, or, when the new release cannot run, the old
   release on its own subscription with the new name listed; never on the new name's subscription.
   Before the new release returns, discard the collision entries the old release wrote under its
   own name for the new name's start events, rather than listing the old name.
   Never change a name in the release that fixes a quarantined naming mistake. The integrations refuse a start
   while sagas that are not over, or saga dead-letter entries, are stored under a type no
   `SagaRunner` of the application drives and no live process of another release leads, and the
   refusal prints the line that lifts it. So a release that skips a step is refused only once every
   replica of the other release has stopped: with leadership on (the PostgreSQL default), a replica
   started while one of the other release still holds the type's lease `saga:<type>` live starts
   with a `WARN`, and so does a start inside the lease of a replica that was killed rather than
   stopped (`streamrune.subscription.single-active-consumer.lease-ttl`, 15 seconds by default).
   When the last replica of the other release stops, nothing drives those sagas: the
   health component `saga-types`, computed when the health is read, reads `DEGRADED` once two of its
   reads a minute apart agree, an `ERROR` names the types, and the next start
   of any replica is refused. Stop every replica first, as step (1) says, and a skipped step is
   refused at the start. A start can also be refused once in the gap of a lease hand-over between
   two replicas of the other release; the next attempt starts. The printed line is also the rule
   for the two other changes:
   - **Adding a saga type** (release N+1 adds `refund`): during the rollout a replica of N that
     restarts starts on N+1's live lease `saga:refund`. Without leadership (a single node, SQLite),
     and for a rollback after that lease expired, N needs `streamrune.saga.other-service-types=refund`:
     add it to N's configuration before rolling out N+1, or as the first step of a rollback. The
     `refund` sagas then wait for N+1's return; N cannot drain them.
   - **Removing a saga type** (release N+1 drops `refund`): drain it as in steps (0)–(2), then
     remove it; its ended sagas may stay (logged at `WARN` on each start) or be deleted. Or list
     `refund` in N+1's `streamrune.saga.other-service-types` and leave its sagas to an operator;
     while a replica of N still leads the type during the rollout, N+1 starts on the live lease.

   An application whose sagas another service drives over the same database lists their types in
   `streamrune.saga.other-service-types` permanently. A saga name is unique per database: two
   services that share one prefix their names (`billing.order`, `shipping.order`), or they share
   one saga type, one lease and each other's timeouts. The check refuses any process that keeps
   the saga stores and drives none of a stored type while a saga of it is in flight: a second
   service on the database, a role of the same application that runs no `SagaRunner` (an API-only
   replica), and test contexts that share one database with different saga beans (clean
   `saga_state` and `saga_dead_letters` between them, or list the types). See
   [Event, command and saga names](advanced/type-names.md#changing-a-sagas-name-drain-and-switch).
3. **The aggregate's state class changes shape: bump `snapshotVersion`.** A snapshot is bound
   strictly too, but a field the state class gained binds as `null` from a snapshot the previous
   release wrote, and that snapshot then stands in for the events it covers. Raise the
   `snapshotVersion` of the `SnapshotPolicy` in the same release (`SnapshotPolicy.everyNEvents(100,
   2)`; the integrations' default policy is version 1, so declare a `SnapshotPolicy` bean): each
   release then discards the other's snapshots and replays the events, or migrates them through a
   `SnapshotMigration`. See [snapshot versioning](advanced/snapshot-versioning.md).

   **3b. A saga's state class changes shape: stop and switch (procedure 5).** A `saga_state` row
   carries no schema version, and the saga store binds it strictly to the state class of the
   release that reads it. A row written with a field the reading class does not declare fails the
   read with `SagaStateSerializationException`, which is deterministic, not retry-later: the saga
   runner quarantines the event that met the row (a saga dead-letter entry, and the saga is
   shielded) instead of pausing, and does so for every later event of that saga as well. So a
   release that adds, removes or renames a field of an `S extends SagaState`:
   - is deployed by stopping the previous release first (procedure 5), never replica by replica.
     With a saga lease, a lease that passes to a replica of the previous release while the new
     release runs — its holder stops, or its TTL runs out — quarantines every saga the new release
     wrote; without one, every replica of the previous release delivers every event and quarantines
     each such saga, and the shield it sets holds that saga's later events on the upgraded replicas
     too;
   - cannot be rolled back while rows of the new shape exist: a replica of the previous release
     quarantines each saga it meets with such a row. After a rollback, or a window that took one
     of the routes above, re-deploy the new release and drain each quarantined saga with
     `replayAll(sagaId)` (see [Replaying quarantined events](advanced/saga.md#replaying-quarantined-events)).

   The new release reads the rows the previous one wrote: an added field binds as `null` (or the
   primitive default), so give it a default where `null` is not a valid value. A removed or renamed
   field fails that read in the same way, so the new class keeps accepting the old property — a
   class-level `@JsonIgnoreProperties({"oldName"})` for a removed field, `@JsonAlias("oldName")` on
   a renamed one — for as long as rows of the old shape exist.
4. **Roll out replica by replica.** For a schema-version bump nothing is quarantined: the old
   replicas fail the commands that load an aggregate with a newer event and lag on the projections
   they lead, the circuit breaker stays closed, and the dead-lettered commands replay on the
   upgraded replicas, their replays on a replica still behind counting no attempt. A saga's
   forward command is not dead-lettered: its saga is left as it is and its event delivered again
   until an upgraded replica completes the step. Keep the window short, and send traffic to the
   upgraded replicas first where the load balancer allows it. Three kinds of change are the
   exception: a new event type (procedure 2), a renamed one (procedure 2b), a saga's changed name
   (procedure 2d) and a change to a saga's state class (procedure 3b).
5. **Stop and switch.** Stop every replica of the previous release, then start the new release
   (a blue/green cutover that stops the old fleet before the new one serves writes, or a scale to
   zero). No replica is ever behind.

A release that bumps a schema version can only be rolled forward once it has stored an event at
the new version: roll back only together with a reader that reaches that version, or every replica
of the older release refuses those events for good. In the same way, a store wired with fewer
upcasters than another store that writes the same database is behind permanently, not for a
rollout: register the same upcasters on every event store of the application.

### Write capacity: one global write lane

Every append — to *any* aggregate or stream — takes the global write lane: the function
`streamrune_take_offsets` locks the one row of `global_offset_lock` (`SELECT ... FOR UPDATE`), reads
`max(event_stream.global_offset)` on a snapshot taken after the lock was granted, and hands the
append the block of offsets right after it. The append holds the lock until its transaction commits
or rolls back (see the `PostgresEventStore` class javadoc). The whole append is one multi-statement
batch that ends with its own `COMMIT`, so no client round trip happens while the lock is held. That
lock is what makes the global offsets **gap-free and commit-ordered**: the next holder sees every
row of the one before, and a rolled-back append leaves no row, so the next holder takes the same
block instead of leaving a hole; a committed offset N means every offset below N is committed. The
readers depend on it — a projection or subscription checkpoint is a single offset, and
`readGlobalStream` never skips a committed event and never waits on an unrelated transaction
elsewhere in the database. The price is that every append's commit path (lane → events → outbox →
audit → commit) is globally serialized: **one write lane per event store**.

A row lock writes the locker into the row in place: the lane leaves no row version behind, so a
snapshot that another session of the database holds open (a `pg_dump`, a long report, a client idle
in a transaction, a standby with `hot_standby_feedback`) does not slow appends; see
[Long snapshots](#long-snapshots) for what it does slow. The lock row is never updated, so its
`xmin` only ages, and the first anti-wraparound vacuum of the table would have to freeze it with a
cleanup lock on its page, which the appends queued on the row keep pinned: under a lane that never
idles that vacuum waits. `initializeSchema()` therefore freezes the row once, right after the
baseline created it (`VACUUM (FREEZE) global_offset_lock`, outside the migration's transaction),
and checks that the row is frozen: a `VACUUM` run by a role that does not own the table, or while
another session holds an older snapshot, freezes nothing. Replicas that start together on a new
database hold such snapshots while they wait for the Flyway lock of the one that creates the row;
the schema initialization runs at READ COMMITTED whatever the default isolation is (see item 4
under [Flyway in production](#flyway-in-production)), so each retry of the lock, once a second,
takes a new snapshot. A start held back by a snapshot therefore tries again for up to three
seconds; a start whose role does not own the table does not wait. A row still unfrozen then gets a
WARN that names the statement, and every later start tries again. Each start's `VACUUM` is bounded
by two seconds, since appends of other instances may already be queued on the row: by its JDBC
query timeout, a cancel request, because a `VACUUM` cannot run inside a transaction and a
session-level `statement_timeout` would stay on a pooler's server connection. Behind a proxy that
does not forward cancels (see the pooler notes under [PostgreSQL setup](#postgresql-setup)), that
bound does not reach the server. A start that is killed while its `VACUUM` waits leaves the
`VACUUM` on the server until the row's page is free for an instant; it then freezes the row and
ends.

Rules that keep the offsets dense:

- **Never delete from the top of `event_stream`**, and never restore it alone from an older backup.
  The next appends would take the deleted offsets again, and a checkpoint that had passed them
  would never deliver the new events. Schema validation refuses to start while a checkpoint is
  above `max(event_stream.global_offset)`; a deletion at runtime, or a rewind that new appends have
  passed by the next start, is not detected.
- **A row written by hand takes the lane like an append**: call `streamrune_take_offsets(n)` once,
  in a CTE, under READ COMMITTED, and insert exactly `n` rows numbered from its result:
  `WITH c AS (SELECT streamrune_take_offsets(1) AS last) INSERT INTO event_stream (global_offset,
  …) SELECT c.last, … FROM c`. The function refuses a count below 1 and any other isolation level
  (SQLState `SR415`). A call per row commits gaps. A row inserted without the function is read
  into the next append's highest offset once it is committed, and one above the next free offset
  leaves a permanent hole that readers page over; only a row written without the lane while an
  append holds it collides with that append (`23505` on `event_stream_pkey`, an
  `EventStoreException` that names the causes and that the caller may send again).
- **A transaction that holds the lane stalls every append**: an open hand-written insert, an
  operator's `SELECT … FROM global_offset_lock FOR UPDATE`, or a prepared transaction that took it.
  The appends wait to their bound and fail with `57014`. Set `idle_in_transaction_session_timeout`
  for every role that may write by hand, and never prepare (2PC) a transaction that took the
  lane.

What an append does in the lane, and what it does before it:

| Where | What |
|---|---|
| Before it takes a permit | Check the outbox entries, serialize the events (`@Encrypted` fields included), build the audit entries |
| In the database, without the lane | Set the transaction's isolation and bounds; keyed: take the key's lock and claim the key; fenced: take the saga's fence lock and read its row; check the stream's head |
| Holding the lane | Read `max(global_offset)` through `event_stream_pkey`; write the events, the outbox entries and the audit entries, all in the one statement that took it; `COMMIT` with its WAL flush |

A client that stalls in the middle of the batch can hold what its transaction took for at most the
statement timeout plus one second (`transaction_timeout`, SQLState `25P04`).

Capacity implications an operator **must** plan for:

- **Sustained global write throughput is bounded by the serial commit rate of that lane**, not by
  appender concurrency or aggregate count. Everything inside the lane lengthens it — larger or
  multi-event appends, outbox rows, same-transaction audit rows, and above all the commit's WAL
  flush. The network between application and database does not, and neither does KMS or Vault
  latency: `@Encrypted` serialization runs before the permit and the connection are acquired. In
  [group-commit mode](#group-commit-opt-in) the lane commits a batch of appends with one flush, so
  it bounds batches, not appends.
  A local measurement: about 3,100 to 3,400 appends per second with 8, 32 and 128 clients, plain and
  with an idempotency key, and a p99 of about 22 ms from commit to listener. The environment is one
  PostgreSQL 17 in local Docker (4 CPUs), a simulated round trip of about 0.35 ms, single-event
  appends of about 150 bytes, outbox and audit on, three listeners, the default four permits and a
  pool of five. The flush of a real disk and the round trip move these numbers; they promise nothing
  about your deployment.
- **Adding app instances or threads does not raise the append ceiling.** Horizontal scale-out raises
  read/projection throughput and per-aggregate command concurrency, but every instance's appends
  still queue behind the same lane. Provision for the serial append rate, not `N ×`
  per-instance throughput.
- **At most `streamrune.event-store.max-concurrent-appends` appends of one event store are in the
  database at a time** (default `4`; `maxConcurrentAppends` on the factory). The others wait for a
  permit in the order they came, without a connection, so a burst does not take the pool. Keep it
  small: once the lane is busy, more appends in the database only queue on it, each with a
  connection. The default keeps the row busy while an append's round trip is shorter than about
  three times the time the lock is held; with a distant database the limit sets the rate instead,
  and a higher one is faster. Size
  the pool for at least this number plus one (the `NOTIFY`), plus what everything else uses: the
  read that answers an append whose key is already claimed is not under a permit. A smaller pool
  works, with fewer appends in flight. Each application instance has permits of its own.
- **A keyed append, or a saga's forward command, waits for no other append's key and for no saga's
  fence lock in the database.** When another transaction holds the idempotency key's lock or the saga's fence lock, the
  append is refused, pauses (1 ms doubling to 50 ms, with jitter) and sends its whole flight again.
  During a pause it holds no permit, no connection and no lock, so it stops no other append. Waiting
  is not free: each waiting append spends one flight per pause, under a permit like any other, so the
  more appends wait for held locks, the fewer permits are left for the rest. A saga whose fence lock
  is taken again and again without a pause slows its own forward commands; a saga takes it a handful
  of times in its life. One wait for the key does happen in the database, under a permit but without
  the lane: the claim waits for a transaction that is no append and has an uncommitted write of
  the same inbox row, which in StreamRune is the retention's delete of an expired row, until that
  commits or the statement timeout ends the append.
- **One append must stay below 1 GB.** The server takes a `Bind` message of at most 1 GB, and the
  values of the statement that writes the events (payloads, metadata, outbox and audit entries of
  the whole append) travel in one. The driver refuses a larger one before it sends it: an
  `EventStoreException` caused by SQLState `22023` (`Unable to bind parameter values for
  statement.`), and nothing is stored. Split such an append. In
  [group-commit mode](#group-commit-opt-in) the values of a whole batch travel in one `Bind`: the
  batcher splits a batch the driver refuses until each part fits, and an append that does not fit
  alone fails as above.
- **Contention surfaces as command failures, not just latency.** Size `lock_timeout` /
  `statement_timeout` with the serial append path in mind: under sustained write load appends queue
  on the lane and for permits, and once one exceeds `lock_timeout` in the database or the
  event store's own bound (`streamrune.event-store.statement-timeout`, `30s` by default) it fails
  with an `EventStoreException`. What a caller sees is listed below. Set these timeouts deliberately
  so append contention degrades predictably (bounded, observable command failures) rather than as
  unbounded latency — but do not set them so aggressively that normal queueing under peak load trips
  them.
- **Measure your own envelope before you size a write-heavy deployment.** Neither harness in the
  repository is a capacity figure: `PostgresPerformanceTest`
  (`streamrune-postgres`) drives concurrent appends and commands against a
  Testcontainers PostgreSQL and prints the rate it observed on whatever machine ran it, asserting
  only a floor; of the JMH benchmarks, the in-memory ones of `streamrune-runtime/src/jmh` are no
  proxy for `PostgresEventStore` at all, and in `streamrune-postgres/src/jmh`
  `PostgresEventStoreBenchmark` measures the latency of one append or load and
  `PostgresAppendContentionBenchmark` the append lane with small payloads and no other load.
  Load-test against your own PostgreSQL, payload sizes, encryption, outbox and projection load — the
  checklist under [Async command admission control](#async-command-admission-control) lists what to
  record.

**What a caller sees.**

| Failure of an append | Exception | Stored? |
|---|---|---|
| Waited a statement timeout for a permit, its batch (group commit), its key or its saga | `StoreBusyException` `… gave up after <n> ms waiting for an append permit` / `its batch` / `its idempotency key` / `its saga's fence lock`, caused by SQLState `57014` | No |
| Interrupted in such a wait (the interrupt status stays set) | `EventStoreException` `… was interrupted waiting for …`, caused by SQLState `57014` | No |
| A statement over the bound (`57014`), or the operator's `lock_timeout` (`55P03`) | `EventStoreException` | No |
| The stream's version differs, or a concurrent append stored it first | `OptimisticLockException` (the command bus retries) | No |
| A saga that has left its forward phase | `SagaForwardFencedException` | No |
| Its session ended by the server (`25P04`, a shutdown), or a lost connection | `EventStoreException` | Unknown: repeat it with the same expected version or key. In group-commit mode, unknown for every append of its batch once the batch was sent; a connection lost before that stored nothing |
| Group commit: the store is closed, or its batcher stopped after a failure of its own | `EventStoreException` `The event store is closed` / `The append batcher of this event store stopped …`, caused by SQLState `55000` | No |
| Group commit: a `RuntimeException` or `Error` of the batcher's own before the append's batch was sent | `EventStoreException` `A batch of appends failed before it was sent; …`, caused by SQLState `XX000`, whose cause is that failure | No |
| Group commit: the same while the batch was sent or its outcome read | `EventStoreException` `A batch of appends failed after it was sent; its outcome is unknown …`, caused by SQLState `XX000` | Unknown, as above; counted in `streamrune.events.append.outcome.unknown` |

One deadline covers all waits of an append, counted from its first; no flight starts because of a
wait after it, and one in progress keeps its own bound, so an append can take about twice the
statement timeout, plus the pool's connection timeout. A saga's forward command that gives up is
retry-later: the saga is not undone and the event is delivered again. So is one that meets a
closed group-commit store, its stopped batcher or a failure of the batcher's own, each caused by an
`SQLException` as the table shows; only an `IllegalArgumentException` under the batcher's failure,
which proves the command wrong, ends the retries. So is one that meets a
missing row of `global_offset_lock` (`SR414`, an `EventStoreException` caused by the server's
error): every append fails until an operator inserts the row again, and the saga goes on then. The
SQLite store reports its missing counter row the same way, caused by an `SQLException` with
SQLState `SR414`. The store never repeats an append whose outcome is unknown; a repetition with the
same expected version is refused if it was stored, and one with its key is answered from the
recorded result.

**Driver and server settings for the append.**

- **`socketTimeout`** of the driver, when set, must be above the statement timeout plus one second
  (more than 31 s at the default; `?socketTimeout=60`, for example). A shorter one cuts the client
  off while the server still waits for the lane and then commits, so the append's outcome is
  unknown. Do set one: an append on a dead connection holds its permit until the driver gives up,
  and as many hung flights as there are permits (four by default) stop the store's appends until
  then. Without `socketTimeout` that may be never: the driver's `tcpKeepAlive` is off by default,
  and a read that waits for the server's answer after the server acknowledged the batch has nothing
  TCP would send again, so nothing ends it. With a statement timeout of `0s` an append has no
  deadline either, and the appends that wait for a permit behind it wait as long. The setting bounds
  every statement on the connections of that pool, so keep it above the longest of them as well (as
  for the [lease statements](#single-active-consumer-leadership)). The event store logs one WARN at
  startup when a borrowed connection's network timeout (`Connection.getNetworkTimeout()`, which the
  driver answers with its `socketTimeout`) is 0, or, with a statement timeout, not above the
  statement timeout plus one second; the start goes on. The line names the smallest whole number of
  seconds above that (`socketTimeout=32` at the default).
- **`log_min_error_statement`.** In single-flight mode the store learns of a refusal through a server error (`SR409` to
  `SR414`: a version conflict, a claimed key, an ended saga, a held key or fence lock, a missing
  lane row). At PostgreSQL's default setting the server logs the whole text of the failed
  statement with each of them, which fills a log under contention. The text contains placeholders,
  not data. `ALTER ROLE <app> SET log_min_error_statement = 'fatal'` (a
  superuser, or a role granted `SET` on the parameter) keeps the statement texts of that role's
  errors out of the log; the one-line errors stay. A [group-commit](#group-commit-opt-in) batch
  decides its appends in result rows, so its refusals log nothing; only a missing lane row
  (`SR414`) and the errors that abort a batch reach the log there. One refusal is PostgreSQL's own error: when two
  appends to one stream pass the version check together, the later one fails with `23505`, and at
  the default `log_error_verbosity` the server logs its `DETAIL` line,
  `Key (aggregate_type, aggregate_id, version)=(…) already exists.`, which names the stream.
  `ALTER ROLE <app> SET log_error_verbosity = 'terse'` (same privilege) leaves the `DETAIL`,
  `HINT`, `QUERY` and `CONTEXT` lines out of every logged error of that role; it also drops the
  stream's head of an `SR409` and the `CONTEXT` line of `streamrune_raise`. It changes the server
  log only: the client still receives every field, so the store still reads the head of an
  `SR409`. The price is paid by whoever reads the log: every error of that role loses its detail
  there, a deadlock report's lines that name the waiting processes among them.
- **`log_parameter_max_length`** (privacy). The statement that writes the events is also the one that
  waits for the lane, and its parameters are the payloads, the metadata with the user id, and the
  outbox and audit entries. So where the server logs slow statements (`log_min_duration_statement`,
  `log_min_duration_sample`), it logs the data of every append that waited past the threshold: at
  the default `-1` each such line carries all parameters in full. `log_statement = 'all'` logs those
  of every append. `ALTER ROLE <app> SET log_parameter_max_length = 0` (same privilege as above)
  leaves them out. `auto_explain` has a setting of its own: with it, also
  `ALTER ROLE <app> SET auto_explain.log_parameter_max_length = 0`, and leave
  `auto_explain.log_verbose` off; a logged plan still shows constants such as the aggregate id, and
  with `log_verbose` the payloads. Leave `log_parameter_max_length_on_error` at its default `0`:
  any other value logs the parameters of every refused append, whatever `log_min_error_statement`
  says. `@Encrypted` fields are ciphertext in all of these.
- **`preferQueryMode=simple`** sends one query per statement. An append is one round trip there too,
  a little slower (10 to 12 % in a local measurement), and a refused keyed one leaves extra
  error lines in the server log (`25P02`, one for each statement after the refusal). The driver writes the values into
  the text in this mode, so the server would log payloads and keys with a failed statement: there the
  `log_min_error_statement` setting above is required. `log_parameter_max_length` does not help
  there: a logged slow statement holds the values in its text.
- **`autosave=always`** and `autosave=conservative` send no savepoint for the batch with pgjdbc
  42.7.10, the driver version the framework brings and is tested with; appends behave as without
  it. Check it again when you run another driver version. With `always` the driver does
  send a savepoint before each statement of a projection's batch, so a write that fails and that the
  projection catches leaves the transaction alive, and the batch commits its other writes and its
  checkpoint.
- **A driver or proxy that describes the statement first** (`prepareThreshold=-1`, a tool that asks
  for the statement's metadata) works, at the price of a round trip before the batch, which holds
  no lane. The session's `default_transaction_isolation` must then be `read committed`, the
  server's default: with another one such an append fails with SQLState `25001` and stores nothing.
- **A transaction pooler** needs prepared-statement tracking or `prepareThreshold=0`, as for every
  other statement (see the note on prepared statements above).

**The scaling lever is partitioning, not replicas.** If a workload needs more global append
throughput than one lane delivers, that is an architectural constraint of the gap-free design, not a
tuning knob: split the workload by bounded context or tenant across separate event stores — separate
databases, or separate schemas selected by the DataSource's `currentSchema` (the baseline creates
every object unqualified in the connection's current schema, the lane included), each with its own
lane. There is no global order across partitions; follow a cross-partition flow through the
events' correlation and causation ids rather than a merged offset. Within one lane,
[group commit](#group-commit-opt-in) shares one flush among the appends that arrive together.

### Group commit (opt-in)

Single flight, the default, commits every append on its own: one transaction and one flush of the
write-ahead log while the append holds the lane. Its rate is about one append per flush plus
the rest of the append's time in the lane, however many clients append. Group commit is a second
append mode of the PostgreSQL event store in which the appends that arrive together share one
commit. It changes how appends reach the database, not what an append promises: each append is
decided on its own and gets the outcome, the offsets and the exceptions a single-flight append gets.
Offsets stay dense and commit-ordered, the head check of a stream, the saga forward fence and the
command inbox work the same way, and an append that is refused does not hold back the others of its
batch.

**How it works.** Each event store has one batcher, a platform daemon thread named
`streamrune-append-batcher-<n>`. An append joins the store's queue and waits. The batcher takes the
appends that queued while its previous batch ran, at most 128 appends or 4,096 events, and sends
them as one multi-statement batch that ends with its own `COMMIT`: one transaction, one hold of
the lane and one flush for the whole batch. There is no timer: an append that finds the
batcher idle is sent at once, alone, so an idle store does not wait.

- A batch takes one append per stream and per idempotency key; a second one waits for the next batch
  (`streamrune.events.append.batch.deferred`). An append without a key whose stream and expected
  version are those of an append without a key in the batch follows that append instead: it is not
  sent, and gets the version conflict that append's outcome makes of it. With five hot streams and
  32 clients this gave 1.67 times the throughput of waiting for the next batch, at the 0.63 ms flush
  of the local measurement below.
- An append whose idempotency key or saga fence lock another transaction holds leaves its batch with
  nothing stored, pauses as in single flight (1 ms doubling to 50 ms) and joins the queue again.
- Another writer, through another event store or another instance, can overtake a batch between its
  decision and its write. The batch is then decided again once on the database's current state and,
  should that be overtaken too, split in halves (`batch.redecided`, `batch.split`).
- Data the server refuses (a value a column refuses, an event id already in the audit log) aborts
  the batch. The batcher splits it in halves until the refused append is alone, at most `log2(n) +
  1` flights for it, and the others commit (`batch.split`).
- An append waits for its batch within its deadline, the statement timeout, and fails past it with
  a `StoreBusyException` that says it waited for its batch, caused by SQLState `57014`; nothing is
  stored. Interrupted while queued, it leaves and is never sent, and its interrupt status stays set.
  Once a batch took it, it waits for the batch's outcome and keeps its interrupt status.

**When it pays off.** When many appends arrive at the same time and the commit's flush is a large
part of an append's time in the lane. A local measurement, appends per second, single flight / group
commit:

| Commit flush | 1 client | 32 clients | 128 clients |
|---|---|---|---|
| about 0.12 ms | 1,420 / 1,398 | 3,358 / 9,910 | 3,355 / 14,552 |
| about 0.63 ms | 824 / 796 | 1,244 / 7,523 | 1,235 / 12,497 |
| about 1.13 ms | 578 / 560 | 755 / 6,076 | 744 / 11,726 |
| about 2.14 ms | 360 / 352 | 418 / 4,386 | 425 / 10,020 |

The environment: one PostgreSQL 17 in local Docker (4 CPUs, `synchronous_commit` on) on an Apple M1
Max, the client in a container of its own (3 CPUs, a pool of five connections), a simulated round
trip of about 0.33 ms, the flush stretched by a delay added to `fdatasync` (the column gives the
flush the server measured with one client; under load the flushes of group commit were longer, 0.66
to 0.80 ms in the 0.63 ms row, since each writes more), single-event appends, the outbox, the event
audit and the command inbox on, three listeners. The one-client column and the 0.63 ms row are
medians of three interleaved pairs of runs, the other cells one pair each. The 0.12, 1.13 and 2.14
ms rows were measured while a batch did not yet carry its planner settings, the 0.63 ms row with
`plan_cache_mode` set for every batch (plain appends with 128 clients: 12,815 per second without
it, 12,497 with it); in these runs `enable_seqscan = off` was set only on the batches with a key or
a saga. Every batch sets it in the released code, which ran at 0.97 to 1.03 of these rates when the
two were measured side by side. Appends with an idempotency key, and keyed appends of
a saga's forward commands, were measured at the 0.63 ms flush: 6,736 and 6,646 per second with 32
clients, 11,101 and 11,045 with 128, and 0.97 and 0.96 of single flight's rate with one client. At
32 clients the median latency of an append was 4.2 ms against 25.4 ms with single flight. The flush
of a real disk and the round trip move these numbers; they promise nothing about your deployment.
Appends of many events narrow the lead: with idempotency keys, the event audit on, 128 clients and
1 to 128 events per append (batches of 3,400 to 3,800 events), group commit made 326 appends per
second against single flight's 250; with one to five events per append, 5,122 against 932.

In this series group commit was ahead with 32 and 128 clients at every flush, the shortest included
(about three times single flight with 32 clients at 0.12 ms), and a little behind with one client at
every flush. No flush time decides it on its own: what decides is whether appends arrive together,
and whether single flight's rate at your flush is enough. Single flight's own rate follows the flush
(in the table about 3,350 appends per second at 0.12 ms and 420 at 2.14 ms, with 32 clients as with
128); measure it on your own server before you switch.

A measurement in a public cloud, appends per second, single flight / group commit:

| Appends | 1 client | 4 clients | 16 clients | 32 clients |
|---|---|---|---|---|
| plain | 1,973 / 1,484 | 3,801 / 2,885 | 4,119 / 9,592 | 3,884 / 16,114 |
| with an idempotency key | 1,823 / 1,373 | 3,452 / 2,714 | 3,600 / 8,134 | 3,755 / 12,804 |

The environment: PostgreSQL 17 on a Hetzner Cloud CCX33 (8 dedicated vCPUs; `shared_buffers` a
quarter of the memory, `max_wal_size` 16 GB, lz4 WAL compression), the client on a CCX23 (4
dedicated vCPUs) in the same location over the private network, a round trip of about 0.18 ms,
`fdatasync` of 0.11 ms by `pg_test_fsync` and a commit flush of about 0.17 ms as the client saw it,
`synchronous_commit` on, single-event appends each to a new stream, without the outbox, the event
audit or listeners (`PostgresAppendContentionBenchmark`; one run per cell, the mean of five
5-second iterations, single flight's cells before group commit's). Here group commit fell behind
with up to four clients, at 0.75 to 0.79 of single flight's rate, and was ahead from 16 clients
on: about four times single flight with 32 clients, about 3.4 times with keys. On two servers of
the same type in the same location `fdatasync` took 0.11 and 0.27 ms, the commit flush as the
client saw it about 0.17 and 0.5 ms, and single flight's highest rate was about 4,100 and 1,550
appends per second: the server type does not tell you the flush you get, so measure the server you
run on.

**What it costs.**

- **An unknown outcome covers the whole batch.** When a batch loses its session around the commit
  (a lost connection, or a session the server ended: SQLState class `08`, `25P04`, `57P01` to
  `57P03` and the like), the server may have committed it, and every append of the batch fails with
  an `EventStoreException` whose outcome is unknown. Such a batch is never sent again. An append
  with an idempotency key, repeated with its key, is answered from the recorded result if it was
  stored, so keyed appends replay safely. An append without a key carries the same risk as a
  single-flight append whose outcome is unknown, but for up to 128 appends at once; repeated with
  the same expected version it is refused if it was stored. An application that needs exactly once
  sends its commands with idempotency keys, in either mode. In the local measurement, six kills of
  the batcher's server process under load (64 clients, 1 ms flush) left between 4 and 125 appends
  each with an unknown outcome; the three that hit a batch the process was running left 64 to 102,
  against 5 for one such kill of a single-flight store. None was lost or stored twice.
  `streamrune.events.append.outcome.unknown` counts these appends, and those of a batch the batcher
  itself failed after it was sent (a `RuntimeException` or `Error` of its own).
- **Data the server refuses costs extra flights.** The batch is aborted and split until the refused
  append is alone. With 1 % of appends carrying data the server refuses, group commit made 2,497
  appends per second (99th percentile 33 ms); with 10 %, 729, about single flight's 686 (99th
  percentile 61 ms against 46 ms), at a 1 ms flush with 32 clients and one to five events per
  append.
- **The latency of few clients.** With one client nothing queues, and a batch of one append costs
  more than a single flight: 0.96 to 0.98 of single flight's rate in the local table, with a median
  latency 0.01 to 0.05 ms higher, and 0.75 of it in the cloud measurement, 0.17 to 0.18 ms more per
  append. With four clients the cloud measurement gave 0.76 and 0.79. At a flush that short, an
  application that rarely appends from more than four threads at once gains nothing from group
  commit; where that point lies at a longer flush is not measured.
- **Projections.** A projection reads the events at the rate of its own writes, whatever the append
  mode. One that writes a read-model row for each event can fall behind a store that commits several
  thousand events per second, as group commit does in the measurements above. Have such projections
  write once per batch of events, or expect lag, and watch `streamrune.subscriptions.lag`.
- **The memory of a batch.** The values of a whole batch (the payloads, metadata, outbox and audit
  entries of up to 128 appends) travel in one `Bind` that the driver builds in the heap of the
  batcher's process, more than once over while it encodes them; single flight holds the values of as
  many appends as it has permits, four by default. With payloads of some hundred kB and many clients
  a batch can take hundreds of MB at once. Size the heap for 128 of your largest appends, or keep
  large data out of the events. A batch the driver refuses for its size is split. An
  `OutOfMemoryError` while the batch's values are bound fails all its appends as not stored (`A
  batch of appends failed before it was sent; …` in the caller table above), not counted in
  `streamrune.events.append.outcome.unknown`: nothing of the batch reached the server. One while the
  driver sends the batch or reads its result is an unknown outcome (`A batch of appends failed after
  it was sent; …`), counted there; repeat those appends as any append whose outcome is unknown.
- **A thread per event store**, held until the store is closed, and one connection the batcher holds
  while a batch is in flight (see the pool below).
- **A stopped batcher stops the store's appends.** The batcher survives a failure of its own (a
  `RuntimeException` or `Error` while it takes or sends a batch): that batch's appends fail and the
  next batch goes. Should its thread still end, the handling of such a failure failing in turn (an
  exhausted heap is the likely route), the store refuses every append with `The append batcher of
  this event store stopped …` until the application builds the store again, and logs one ERROR in
  the category `org.streamrune.postgres.PostgresEventStore` that carries the failure that ended the
  thread. Alert on that ERROR, or on appends failing with SQLState `55000`, and restart the
  instance.

**How to turn it on.** With an integration (Spring, Quarkus, Micronaut):

```properties
streamrune.event-store.append-mode=group-commit
```

Without one, on the factory or the builder:

```java
PostgresEventStore store = new PostgresEventStoreFactory(dataSource, typeRegistry)
    .appendMode(AppendMode.GROUP_COMMIT)
    .create();
```

`streamrune.event-store.max-concurrent-appends` (`maxConcurrentAppends`) does not apply in this
mode, and a value you set logs one WARN at startup. The SQLite backend refuses `group-commit` at
startup: SQLite has one writer. `PostgresEventStore` is `AutoCloseable`, and
`PostgresEventStoreFactory.create()` returns it as such: `close()` refuses new appends, fails the
queued ones and waits for the batch in flight, at most the statement timeout and two seconds, and
the thread ends. The integrations, the `StreamRune` facade and a `BackendStores` bundle close the
stores they create on shutdown; close a store you built yourself, as above, with `store.close()`
after the command bus and before the pool ([Without an
integration](advanced/subscription-lifecycle.md#without-an-integration) lists the order).

**The pool.** The batcher holds one connection of the pool at a time, borrowed for each batch, so
the appends of one event store need two connections, the batcher's and the `NOTIFY`'s, plus the
reads that answer appends whose key is already claimed, which borrow a connection after the batch.
The batcher borrows on its own thread: a `DataSource` that routes by the calling thread (a tenant or
a read-write split kept in a thread local) sees none of the caller's context there, so every append
of the store goes wherever the router sends a thread without context, whatever the caller set. Use
single flight with such a `DataSource`, or one event store for each target. The same holds for what
else a thread carries: a JTA or XA transaction of the caller does not include the append (see the
note on framework transactions under [PostgreSQL setup](#postgresql-setup)), and a span that an
instrumented driver or `DataSource` makes for a batch is no child of the command's span. And the driver's
`socketTimeout` matters more than in single flight: a batch on a dead connection stops every append
of the store until the driver gives up on it, so set it as [the driver
settings](#write-capacity-one-global-write-lane) describe. A batch's transaction also carries two
planner settings, described in the note on session-level settings under [PostgreSQL
setup](#postgresql-setup).

**Why it is not the default.** Single flight keeps the scope of an unknown outcome at one append, is
faster with few clients, by a few percent to a third in the measurements above, holds no thread and
lets the pool's connections carry several appends at once, so one hung connection does not stop the
store. Where appends seldom arrive together, or single flight's rate at your flush is enough, it
gives what you need. Group commit is a choice an application makes after it measured its own disk
and load and checked that its commands carry idempotency keys where an unknown outcome matters. Each
application instance batches its own appends; instances still share the lane, one batch at a
time.

The five meters of the mode are in [Metrics](#metrics): `streamrune.events.append.batch.size`,
`streamrune.events.append.batch.deferred`, `streamrune.events.append.batch.redecided`,
`streamrune.events.append.batch.split` and `streamrune.events.append.outcome.unknown`.

### Long snapshots

A session that keeps a snapshot or a transaction open for long — a `pg_dump`, a long report, a
client idle in a transaction after a write, a standby with `hot_standby_feedback`, a long `CREATE
INDEX` — keeps every row version that it could still see. The global write lane writes none (see
[Write capacity](#write-capacity-one-global-write-lane)), so appends keep their rate. These rows do
gain a version with each write, and slow down while the snapshot lasts; none of them refuses a
command, and all of them recover within seconds once the snapshot ends:

- **The checkpoint row of each projection** (`subscription_checkpoint`, `readmodel_checkpoint`):
  one version per batch, so that projection lags.
- **Outbox status changes** (`outbox_events`): a claim, a delivery or a failure changes `status`,
  which partial indexes read, so `idx_outbox_pending` and the primary key gain entries that the
  relay's claim walks.
- **Snapshots of hot aggregates** (`snapshot_store`): one version per snapshot save, read on every
  load of the aggregate.

What to watch: `age(backend_xmin)` and `xact_start` in `pg_stat_activity`, and `n_dead_tup` of
those tables. Set `idle_in_transaction_session_timeout` for every role other than StreamRune's (for
StreamRune's own role see
[When a projection waits for its checkpoint row](#when-a-projection-waits-for-its-checkpoint-row)),
run dumps and reports on a standby without `hot_standby_feedback`, and end long transactions on the
primary.

### Async command admission control

The global write lane above is a **deliberate design trade-off**, not a bug — it is what
makes the commit-ordered global stream possible, and no in-process admission control changes it or
substitutes for it. What the framework does bound is the intake of `VirtualThreadCommandBus.executeAsync`: spawning one
virtual thread per call with no limit would let a submission rate that outpaced the serial append
ceiling above queue pending futures and command state in memory without limit — a slow degradation
into an OOM rather than a fast, visible backpressure signal.

`Builder.maxInFlightAsyncCommands(int)` (default **10,000** — a generic safety-valve number, not a
measured throughput figure for any deployment) bounds how many async commands may be admitted
and not yet complete at once. Once exhausted, a further `executeAsync` call returns a future failed
with `CommandBusOverloadedException` **immediately** — nothing is attempted, the caller's thread is
never blocked waiting for a slot — and increments `streamrune.commands.async.rejected`. The
synchronous `execute` path is deliberately **not** gated by this budget: it is already bounded by the
caller's own threads. `close()` continues to drain in-flight commands (sync and async alike) exactly
as it does without the budget; the async budget only governs *admission*, not shutdown. A command frees its slot
just before its future completes, normally or exceptionally, so a caller that resubmits as soon as it
observes the previous result (or from a stage chained on the future) is never refused by its own
finished command; cancelling a future frees nothing early, because the command runs on until it
finishes.

This is an **admission-control safety valve**, not a capacity plan. Treat the default as a starting
point to override, not a target to reach: size `maxInFlightAsyncCommands` from **your own measured**
capacity profile, using a checklist like the one below — this guide does not, and cannot, publish a
number for your deployment:

- [ ] **Hardware and PostgreSQL/storage/replication configuration** the profile was measured against
      (CPU, memory, disk class, `synchronous_commit`, replica count and topology).
- [ ] **Connection pool size** and pool-wait time under the target load — the async budget bounds
      pending command *state*, not active connections; the pool bounds those separately, and both
      must be sized together.
- [ ] **Representative payload size and event count per command** — a capacity number measured with
      trivial payloads does not transfer to a workload with large `@Encrypted` fields or multi-event
      aggregates.
- [ ] **Concurrency and app-instance count** actually exercised during measurement, and whether the
      measured ceiling scales with instances (per the single write lane above, it should not, for
      the global append rate specifically).
- [ ] **Outbox, audit, and crypto enabled or disabled** during measurement — each adds work to the
      same commit path and changes the achievable rate.
- [ ] **p95/p99 command latency, throughput, and memory** at the target `maxInFlightAsyncCommands`,
      and headroom observed before `streamrune.commands.async.rejected` starts climbing.
- [ ] **Projection/outbox lag** under the measured load — an admission budget sized only against the
      append ceiling can still starve downstream consumers if they fall behind faster than commands
      are admitted.
- [ ] **Recovery behavior**: how the system drains `streamrune.commands.in_flight` and any
      `streamrune.commands.async.rejected` backlog once a load spike or an incident ends.

None of these numbers are invented here; run your own load test against your own deployment and
record the result alongside the configured budget. Alert on a sustained nonzero
`streamrune.commands.async.rejected` rate — it means submissions are outpacing the configured budget
(or the shared append path downstream of it) — and watch `streamrune.commands.in_flight` (a live
gauge) alongside it: pinned near the budget with rejections climbing means the budget is the active
bottleneck, while a low gauge with occasional rejections means bursts are short but sharp enough to
still exceed it momentarily.

Expose the knob via `streamrune.max-in-flight-async-commands` in all three integrations (Spring,
Quarkus, Micronaut — same property name and prefix as the other command-bus settings above it,
`streamrune.lock-timeout` / `streamrune.stripe-count`).

### Single-active-consumer leadership

`ContinuousProjectionRunner`/`MultiProjectionRunner` and `ScheduledProjectionRunner` gate all reading, processing, and offset advancement on holding a **live lease** for their projection/subscription name. Leadership is a persisted, **DB-clocked lease** (`LeaseBasedLeadership`, backed by the `subscription_leases` table) — not a PostgreSQL advisory lock. Acquire and the renew heartbeat are each a single atomic statement over that table, using the *database's* clock rather than the JVM's, so no connection is held across calls and no session-stable route to Postgres is required. Only the leader processes; every other replica of that name sits in `ProjectionState.STANDBY`, periodically retrying acquisition.

- **A STANDBY replica is still visible to `/health`.** Every projection runner registers with `SubscriptionHealthContributor` for its whole life, not only while it leads, so a replica that has never won the lease still appears in the health view. Because lag is computed against the projection's **shared** checkpoint — its store's `readmodel_checkpoint`, or `subscription_checkpoint` — the entry answers "is this subscription making progress *anywhere*?": while a healthy leader advances the checkpoint every standby reports `UP`, and if **no** replica can lead (a lease table revoked at runtime, or a leader that stood down terminally) the shared lag crosses the lag threshold and every replica reports the subscription `DEGRADED` with the growing lag in its detail. It is not `DOWN`: from the lag alone such a freeze cannot be told apart from a leader still replaying a large backlog, which must not take the replicas out of readiness (see [Health checks](#health-checks)). Alert on the `streamrune.subscriptions.lag` gauge to catch it. A runner that registered only while `LIVE` would leave an all-replicas-standby freeze reporting `UP` forever, with no entry for the projection at all.
- **The lease TTL bounds when a standby becomes the leader.** `streamrune.subscription.single-active-consumer.lease-ttl` (default **15s**) is how long a granted lease stays live before another replica may take it over: a standby wins the name **at most `lease-ttl` after** a dead leader stops renewing, whether it shut down, crashed or lost its network. **It does not bound when the new leader starts to process.** A leader that went silent in the middle of a batch has left a transaction open on the server, and that transaction holds the projection's checkpoint row until the server ends the session: see [When a projection waits for its checkpoint row](#when-a-projection-waits-for-its-checkpoint-row). A process that crashed on a host that is still up is no such case, because its connections close with it. The renew heartbeat runs at `lease-ttl / 3` (a live leader renews with ample margin before its own lease could expire).
- **No dedicated connection, no advisory locks in the leadership path.** Every lease operation (`tryAcquire`, renew, `resign`) borrows a connection from the normal pool for the duration of one statement and returns it immediately — leadership holds no connection out of `maximumPoolSize` for the process lifetime, so the pool needs no headroom per replica for it. `pg_advisory_lock`/`pg_try_advisory_lock` do not appear anywhere in this path.
- **Bound a lease statement on a dead connection.** A resign runs when a leased subscription pauses or closes, before its `close()` returns (up to 30 seconds) — and a pool bounds only how long it waits for a connection, not a statement sent on a connection whose server vanished without closing it. Set the PostgreSQL driver's `socketTimeout` (seconds; above your longest statement and above `streamrune.event-store.statement-timeout` plus one second, e.g. `?socketTimeout=60` on the JDBC URL) on the `DataSource` the leadership uses, so such a statement fails instead of waiting on a read that may never end (the driver's `tcpKeepAlive` is off by default); the lease then expires at its TTL. The same setting bounds an acquire that a stop has interrupted: the stop does not wait for it (a resign that succeeded waits for its end for up to one second), but it goes on in the background, keeps its connection until the database answers, and gives back the lease it is granted. If its connection ends first, that lease expires at its TTL. A `close()` that waited its 30 seconds says so in its `WARN` line, which names the lease resign as a possible cause.
- **Epoch fencing at the write — split-brain is impossible, not just detected.** Each successful acquisition (across all replicas) is stamped with a strictly increasing `epoch`, a fencing token. The leader threads its held epoch into every `AtomicBatchProcessor.executeAtomically` call; under the same `FOR UPDATE`-locked checkpoint-row transaction that already guards the offset advance (`readmodel_checkpoint` for `JdbcProjectionRepository`, `subscription_checkpoint` for `PostgresSubscriptionCheckpointProcessor`), the processor also rejects (rolls back) any commit whose epoch is below the epoch already stamped on that row — the signature of a superseded leader resuming after a pause. The rejection happens **before** the updater writes a single read-model row, so a stale leader's write is refused by the database itself, not merely raced and cleaned up after the fact. This is proven by two acceptance ITs: `TwoRunnerLeadershipFailoverIT` (kill the leader; the standby takes over at `epoch + 1`; the old leader's in-flight commit is rejected) and `LeaseLeadershipPgBouncerTxModeIT` (the same proof, driven through a real PgBouncer container in transaction mode with `pool_size=1` — the exact configuration that split-brained the retired advisory-lock design). See the [PgBouncer warning](#postgresql-setup) above.
- **The fence cannot be left unarmed — an unfenceable multi-replica projection does not boot.** "Split-brain is impossible" is a property of the *pairing*, not of leadership alone: the epoch is only a guarantee when the `AtomicBatchProcessor` receiving it actually rejects a superseded epoch. `ContinuousProjectionRunner`, `MultiProjectionRunner` and `ScheduledProjectionRunner` therefore refuse at `build()` — every replica, at startup, before any traffic — when leadership is anything other than `SubscriptionLeadership.NOOP` and a registration's processor does not fence its checkpoint (`fencesCheckpoint()` is `false`), with a message naming both the leadership and the processor class. The check is per registration: each one commits through the pair it is routed to. In the three integrations a `TRANSACTIONAL_LOCAL`/`EXTERNAL_EFFECT` registration goes to its read-model store (the default `postgres` store's `JdbcProjectionRepository` over `readmodel_checkpoint`, which fences), and an `AT_LEAST_ONCE_IDEMPOTENT` one that writes elsewhere to the event store's subscription checkpoint (`PostgresOffsetStore` with `PostgresSubscriptionCheckpointProcessor` over `subscription_checkpoint`, which fences too); a store that cannot fence under real leadership fails startup, naming the store. The guard therefore bites a hand-built runner given `AtomicBatchProcessor.nonAtomicAtLeastOnce()` or another non-fencing processor beside real leadership. If exactly one instance runs each projection, set `streamrune.subscription.single-active-consumer.enabled=false` — `NOOP` is epoch `0`, explicitly unfenced, and builds fine. `nonAtomicAtLeastOnce()` additionally **refuses** any commit carrying a non-zero epoch, and the default `stampFencingEpoch` throws instead of silently no-opping, so no third-party processor can disarm the fence by omission.
- **The mode is declared, checked at startup, and executed as declared.** Every registration carries a `ProjectionDeliveryMode`; `TRANSACTIONAL_LOCAL`/`EXTERNAL_EFFECT` need a fencing-capable processor, a projection that writes through the handed repository and — when the projection exposes its write target — a processor that *is* that store; `AT_LEAST_ONCE_IDEMPOTENT` is handed no transaction-scoped repository at all. The integrations route each registration to the pair its mode and its write target select (see [Delivery modes](concepts.md#delivery-modes--what-a-projection-promises)) — a `DataSource` selects nothing. A refusal is an `IllegalArgumentException` at `build()`/`run()` — a startup failure in the integrations; through the `StreamRune` facade, whose `startProjections()` runs each `ContinuousProjectionRunner` on a thread of its own, it is logged at ERROR when that thread starts and the projection does not run. It is never a warning the projection runs past; see [Delivery modes](concepts.md#delivery-modes--what-a-projection-promises) for the checks and the recipes. For a transactional registration this distinguishes two failure windows that are easy to conflate: a crash BEFORE the transaction commits rolls back BOTH the read-model write and the checkpoint together (the atomic-commit mechanism above), so the batch is simply redelivered and reprocessed from the last committed checkpoint — never assume the write survived just because the projection ran. An ACK/notification LOST AFTER a successful commit is a different, and safe, case: the checkpoint IS advanced, so a redelivery-driven reprocessing attempt re-reads from that already-advanced checkpoint and, where relevant, is additionally rejected by the epoch fence above — it is the checkpoint commit itself, not a downstream acknowledgement, that this framework treats as the durable fact. A crash while the `COMMIT` itself is in flight is decided by PostgreSQL atomically — both the read-model rows and the checkpoint are durable, or neither is; the rerun either starts after the checkpoint or re-reads the range. Nothing in the framework can observe or test the in-flight state. For an `AT_LEAST_ONCE_IDEMPOTENT` registration the read-model write is not part of that transaction: a crash after `process` returned and before the checkpoint committed, or a checkpoint transaction that dies after the projection wrote (a lost connection, a failed `COMMIT`), redelivers a batch the projection already applied — the case its idempotency promise exists for. The epoch fence and the overlap guard run before `process`, so a superseded leader's at-least-once projection writes nothing.
- **The fence is armed at takeover — and a leader that cannot arm it does not process.** Every leadership acquisition durably stamps the new epoch on the projection's checkpoint row (`AtomicBatchProcessor.stampFencingEpoch`) as the very next step after the acquire — before any read or processing — so the superseded leader's writes are rejected from the *moment of takeover*, not only after the new leader's first committed advance. A failed stamp (a DB blip) fails **closed**: the continuous runner logs a `WARN` and stands by one poll interval before retrying acquire+stamp; the scheduled runner logs a `WARN` and tries the stamp again within the fire, with a backoff, for as long as it holds the lease. Processing without the stamp would re-open the exact window the stamp closes — and with the checkpoint row unreachable, processing could not have committed anyway. **Consequence worth alerting on: a PERMANENT stamp failure loops the lease-holding runner in that WARN-and-retry standby cycle indefinitely — it does not go terminally `DOWN`.** The runner cannot distinguish a permanent failure from a transient one (the stamp is a plain checkpoint-row write; a revoked table grant looks identical to a blip), and standing down terminally on a transient would trade a self-healing stall for an operator-page outage, so looping is the intended behavior. The stall is still observable: the shared-checkpoint lag rises and is visible through the standby health entry (see the STANDBY bullet above), and each cycle emits the `WARN` ("could not stamp takeover epoch"). Alert on that repeated `WARN` and on projection lag — do not wait for a `DOWN` health transition that this failure mode never produces (lag crossing the lag threshold turns the shared entry `DEGRADED`, never `DOWN`).
- **Defense-in-depth: the overlap and monotonic guards.** `executeAtomically` retains its two pre-existing checkpoint-row checks alongside the epoch fence: it rejects a batch whose **first** offset is at or before the committed checkpoint (the overlap guard — a stale/failed-over writer that read at an older checkpoint and fetched a range extending past a newer leader's advance) and rejects a **non-advancing** offset save (the monotonic guard — a fully-behind redelivery or bare regression). All three checks share the same `FOR UPDATE` lock and roll back the whole transaction (read-model write **and** offset advance) together, so a non-idempotent projection (count++/balance/list-append) is never double-applied. The epoch fence is what specifically stops a *superseded* leader; the overlap/monotonic guards catch redeliveries and same-epoch races the epoch fence alone doesn't address.
- **`PgAdvisoryLocker` (aggregate command locking) is a separate, unaffected subsystem.** The per-aggregate pessimistic lock a command handler holds while it runs is a different mechanism entirely and uses PostgreSQL advisory locks; only subscription/projection *leadership* is held by a lease instead of an advisory lock.
- **The command DLQ retry runner is leadership-gated too.** `DeadLetterRetryRunner` shares the same `SubscriptionLeadership` (auto-wired into the runner bean in all three integrations): only the leader replica polls and re-dispatches dead-lettered commands. Without this, and without a shared `CommandInbox`, two replicas could each claim (`FOR UPDATE SKIP LOCKED` releases the row before re-execution) and re-run the same dead-lettered command, emitting duplicate domain events. Leadership alone is not enough, and the runner says so: `DeadLetterRetryRunner.Builder.build()` refuses real leadership paired with a `CommandBus` that has no `CommandInbox` (`supportsIdempotentExecution() == false`), because the gate makes one replica *poll* but cannot stop a stale leader (resumed after a pause, past its lease TTL) from re-executing an entry of a batch it already fetched — only the inbox dedups that. All three integrations configure an inbox-backed bus when a `DataSource` bean exists. With `single-active-consumer.enabled=false` it falls back to `NOOP` (always leader) like everything else, so if you disable leadership, either run exactly one instance or configure a `CommandInbox` so DLQ replays are idempotent.
- **Saga subscriptions are leadership-gated for efficiency; their correctness does not rest on it.** A `SagaRunner` built with `.leadership(bean)` carries the lease `"saga:" + saga type`; its subscription built with `.sagaRunner(runner)` anchors it, and its timeout runner and compensation-retry sweeper act only on the replica that leads (see [saga.md — Saga leadership](advanced/saga.md#saga-leadership)). A runner without a lease delivers on every replica that runs its subscription. Either way, correctness does not rest on a single consumer — the saga row is CAS-protected, every saga command is dispatched through the shared command inbox, the command bus answers a duplicate keyed dispatch from the inbox even when it overlaps the original (it looks the key up again under the aggregate lock, and once more when a keyed decider rejects), and the forward fence refuses a forward command of a saga whose compensation another replica opened or whose end another replica wrote, in the transaction that would store it — so the overlap of a handover costs duplicate deliveries that dedup (CAS conflicts run again in place, inbox hits), not double side effects. A lease could not carry that guarantee anyway: a leader paused past its TTL resumes as a second consumer until it notices, which is exactly the duplicate those mechanisms absorb. The one requirement is that every replica dispatching saga commands shares the same `command_inbox` (the integrations wire `PostgresCommandInbox` whenever a `DataSource` is present; a bus without an inbox refuses keyed dispatch). See [saga.md — Concurrency](advanced/saga.md#concurrency).
- **Saga failover bounds.** With a saga runner's lease: a clean stop or a rolling restart hands the saga type over within one standby attempt interval (the subscription's polling interval plus its jitter; for a `HybridEventSubscription` its fallback polling interval, so keep that short on a leased subscription). A crashed or partitioned leader is replaced within the lease TTL (`streamrune.subscription.single-active-consumer.lease-ttl`, 15 s by default) plus one attempt interval, and its sagas' deadlines are claimed within that plus one timeout poll interval. A saga whose forward append the dead leader left open waits up to the event store's statement timeout plus one second more: the new leader's claim waits 5 s for the saga's fence lock on each poll, fails, and is retried until the server ends the dead session. The timeout runner's `WARN` lines naming that saga in that window are expected. Alert on `relay.saga-timeout:<saga type>` and `relay.saga-compensation-retry:<saga type>` on every replica, not only on the leading one: a leader whose timeout runner stopped while its subscription keeps leading claims no deadline anywhere, and one whose sweeper stopped retries no compensation anywhere. Stopping a started timeout runner or closing a started sweeper on the leading replica logs an `INFO` naming that consequence, because the integration closes both in an order, relative to your saga subscription, that you do not control, and a normal shutdown usually closes it while the subscription still leads. At startup each integration logs one `WARN` per `SagaRunner` that carries no lease while a real `SubscriptionLeadership` bean exists — "Saga type X is delivered on every replica": pass the bean to `SagaRunner.Builder.leadership(...)` and build the saga's subscription with `.sagaRunner(runner)`. The runner is reported, not refused.
- **Disabling it.** Set `streamrune.subscription.single-active-consumer.enabled=false` to fall back to `SubscriptionLeadership.NOOP` — an always-leader lease at **epoch 0 (unfenced)**. This is today's single-writer-assumed behavior: no lease traffic, no epoch fencing (a `fencingEpoch` of `0` always passes the write-fence check). Only do this if you already guarantee exactly one instance runs each projection/subscription name by deployment topology. With `streamrune.saga.forward-fence=auto` (the default), disabling leadership also switches the saga forward fence off for the `SagaRunner` beans that did not name one; set `streamrune.saga.forward-fence=on` when more than one replica can run a saga step (rolling restarts included). See [Configuration](advanced/saga.md#configuration). The leadership bean and the fence's `auto` read the property through one parser on all three integrations, so they always agree: `true`/`false`, `on`/`off`, `yes`/`no`, `y`/`n`, `t`/`f` and `1`/`0` (case-insensitive) are accepted, and any other value fails startup with a message naming the property.
- **One leadership bean.** Every runner the integrations assemble shares one `SubscriptionLeadership` bean. An application that declares two must mark one the default (`@Primary` on Spring and Micronaut, `@Alternative` with a `@Priority` on Quarkus); otherwise startup fails, naming the beans, rather than letting each runner pick its own or none.

All three integrations arm the fence whenever they enable leadership. The `LeaseBasedLeadership` bean stays conditional on a `DataSource`; every registration's processor fences: the default read-model store's `JdbcProjectionRepository` (over `readmodel_checkpoint`) for transactional registrations, and `PostgresSubscriptionCheckpointProcessor` (over `subscription_checkpoint`, the pair `PostgresOffsetStore#subscriptionCheckpoint()` returns) for at-least-once ones that write elsewhere. An out-of-the-box Spring, Quarkus or Micronaut application with a `DataSource` is therefore fenced, not merely leadership-gated, and a registration routed to a store that cannot fence fails startup instead of running unfenced. Without a `DataSource` the subscription checkpoint is the `OffsetStore` bean with `AtomicBatchProcessor.nonAtomicAtLeastOnce()`, legal only with leadership disabled, and the runner's INFO line says so.

```properties
# Spring / Micronaut (default: enabled=true, lease-ttl=15s, whenever a DataSource bean is present;
# the default read-model store and the fencing subscription checkpoint exist on the same condition)
streamrune.subscription.single-active-consumer.enabled=true
streamrune.subscription.single-active-consumer.lease-ttl=15s
```

```properties
# Quarkus (same property names; 15s and the ISO-8601 PT15S below bind on all three)
streamrune.subscription.single-active-consumer.enabled=true
streamrune.subscription.single-active-consumer.lease-ttl=PT15S
```

### When a projection waits for its checkpoint row

Each batch of a projection locks the projection's row in `readmodel_checkpoint` or
`subscription_checkpoint` until it commits, and a new leader stamps its epoch on that row before it
reads anything. So while one transaction holds the row, no other instance processes the projection.
That is what keeps two leaders from applying the same batch, and it is why a takeover can last longer
than the lease TTL.

A batch, a stamp and the move past a skipped or dead-lettered batch wait for the row for at most **10 seconds**, or for the `lock_timeout`, the
`statement_timeout` or the `transaction_timeout` (PostgreSQL 17 and later) of the session when that is shorter. Then they fail with nothing done, the runner logs a `WARN` that names
the projection, the table and what may hold the row, and it tries again after a backoff. It goes on
trying for as long as it leads. No error strategy sees the failure, so no batch is skipped,
dead-lettered or counted towards `HALT`, and the projection goes on by itself once the row is free.
The bound covers the wait only: a batch that has the row runs for as long as it needs.

**Keep the driver's `socketTimeout` above the 10 seconds**, or set a `lock_timeout` below it. A shorter
`socketTimeout` cuts the connection before the server answers. A cut connection looks like an outage
of the database, so that failure does go to the error strategy: it counts towards `HALT`, while `SKIP`
and `DLQ` retry the batch. The value the event store asks for (32 s at the
default statement timeout) is high enough.

Who can hold the row:

| Holder | When it ends | What to do |
| --- | --- | --- |
| A batch that is still running | When it commits. A runner that waits longer than 10 seconds only logs. | Wait. Ending it makes the next leader start the same batch again. |
| A dead-letter replay of the projection | When its range is applied. A replay itself waits for an open batch without a bound. | Wait. Ending it rolls the replay back, and its dead-letter entry stays. |
| A leader that is frozen inside a batch (a paused VM or container, a debugger, a stop-the-world pause) | When it goes on: its batch commits, which is correct, and the new leader reads on after it. Every later batch of the old leader is refused by the epoch fence. Or when the server ends its session: then the batch is rolled back and the new leader reads it again. | Let it go on, or stop the instance; when neither is possible, end its session. |
| A leader whose host or network vanished inside a batch | When the PostgreSQL server notices. **On the default settings of Linux that takes more than two hours.** | End its session. Set the timeouts below, so that the server does it. |

The last case is the one to configure. Let the server test an idle connection early, in
`postgresql.conf` or with `ALTER ROLE ... SET` for StreamRune's role:

```properties
# the server gives a vanished client up after 30 + 3 x 10 seconds
tcp_keepalives_idle = 30
tcp_keepalives_interval = 10
tcp_keepalives_count = 3
# the same when the client vanished before it confirmed an answer of the server
tcp_user_timeout = 60s
```

The keepalives test a connection that is idle. When the client vanished before it confirmed the
server's last answer, the server sends that answer again instead, on Linux for about 15 minutes;
`tcp_user_timeout` ends that too. With these values a takeover takes at most the lease TTL plus about
one minute, plus the backoff of the runner.

A client that is frozen but whose host still answers passes both tests. To bound that case too, set
`idle_in_transaction_session_timeout` for StreamRune's role. The server then ends every session whose
transaction sends no statement for that long, so the value has to be well above the longest of these:

- the time a projection spends in a batch without a database statement, in a call to another service
  for example;
- the whole `process` of an `AT_LEAST_ONCE_IDEMPOTENT` projection: the transaction that holds the row
  sends nothing while the projection writes on other connections;
- the longest command under a `PgAdvisoryLocker`, whose lock transaction is idle while the command
  runs.

A value below one of them ends that session every time: the batch is read again, runs into the limit
again, and the projection does not advance.

Behind PgBouncer the server sees the pooler, which answers. There the pooler has to notice the
vanished client: set its `tcp_keepidle`, `tcp_keepintvl`, `tcp_keepcnt` and `tcp_user_timeout`, or its
`idle_transaction_timeout`, for which the three limits above count too. The bound on the wait is set for the transaction only, so it works in
transaction mode.

To find the holder, run this in the database that has the checkpoint table. The holder is the oldest
transaction; one that waits for the row is listed too, and so are the batches of other projections.
End a session only when the table above says so, that is when you know that its instance is frozen or
gone:

```sql
SELECT a.pid, a.client_addr, a.application_name, a.state, a.xact_start, a.query
FROM pg_locks l JOIN pg_stat_activity a USING (pid)
WHERE l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND l.relation IN (to_regclass('readmodel_checkpoint'), to_regclass('subscription_checkpoint'))
  AND l.mode IN ('RowShareLock', 'RowExclusiveLock') AND l.granted
ORDER BY a.xact_start;

SELECT pg_terminate_backend(<pid>);
```

Ending the session is safe: the batch rolls back whole and is read again from the checkpoint. An
`AT_LEAST_ONCE_IDEMPOTENT` projection that wrote outside the transaction applies it a second time, as
after any crash.

**A write past the batch.** An updater that calls `save`, `delete` or a locking `findById` on the
repository of the application instead of the one it was handed works on a second connection. When it
touches a row the batch has already changed, the write waits for the batch and the batch for the
write, and PostgreSQL sees no deadlock in that. Such a call fails after the same bound with an
`EventStoreException` that says so, and the batch rolls back. The bound needs two things: the write
runs on the updater's own thread, and its repository is over the same `DataSource` object as the
batch's. From another thread, or over a second pool of the same database, it waits as long as its
session allows. An `AT_LEAST_ONCE_IDEMPOTENT` projection is handed no repository and its batch locks
nothing but the checkpoint row, so its writes have no such bound and need none.

### Offset reset / rebuild path

Because the monotonic guard rejects any backward `saveOffset`, an intentional checkpoint rewind — replaying a projection from the beginning after a read-model schema change — must **not** go through `saveOffset`. Use a reset: it bypasses the guard by design (that is the whole point of a reset) and rewinds the checkpoint to `GlobalOffset.initial()`.

**Reset the checkpoint the projection reads, in the table and database it lives in.** Each projection checkpoints in the [checkpoint target it is routed to](read-model-stores.md): a projection committed with its read models — `TRANSACTIONAL_LOCAL`, `EXTERNAL_EFFECT`, and an at-least-once `BaseProjection` over a store's repository, the injected `ProjectionRepository` included — keeps it in that store's `readmodel_checkpoint`, in the store's own database; only an at-least-once projection that writes outside every store keeps it in the event store's `subscription_checkpoint`. The `OffsetStore` bean of the Spring, Quarkus and Micronaut integrations is the event store's `PostgresOffsetStore`, over `subscription_checkpoint`: `offsetStore.reset(name)` on a projection routed to a store rewinds nothing that projection reads (it seeds a stray `0` row in the wrong table), and a rebuild that then truncates `<name>_view` leaves the projection resuming from its old checkpoint into an empty table — the read model silently loses its history.

Find each projection's target in either place:

- the INFO line each runner logs when it starts the projection: `Projection '<name>' delivery mode <MODE> on <processor> (checkpoint target '<target>') — <verdict>`. The target is the store's name (`postgres`, `search`, …) or `subscription_checkpoint`;
- the `store` detail of the projection's [health entry](#health-checks) (`subscription.<name>.store` on Quarkus), which names the same target.

Then reset it there, with the projection stopped on every replica (a running batch can save a higher offset after the reset, undoing it):

```java
// A runner that holds the registration resets the registration's own pair, whatever it is routed to.
// The MultiProjectionRunner / ScheduledProjectionRunner bean of an integration is the running one:
// it refuses a reset while started.
multiProjectionRunner.stop();
multiProjectionRunner.reset(ProjectionName.of("order_summary"));
multiProjectionRunner.start();

// Name the target on a ContinuousProjectionRunner, whatever it has run...
continuousRunner.reset(ProjectionName.of("order_summary"), store.checkpointTarget());
// ...or the store's checkpoints directly.
store.checkpoints().reset(ProjectionName.of("order_summary"));       // readmodel_checkpoint

// Only for a projection whose target is subscription_checkpoint:
offsetStore.reset(ProjectionName.of("audit"));
```

`stop()` on an integration's runner stops every projection that runner holds, not only the one you rebuild; the others go on from their checkpoints after `start()`.

With every replica down, the same rewind in SQL, in the target's database (the store's for `readmodel_checkpoint`, the event store's for `subscription_checkpoint`); leave `epoch` as it is:

```sql
UPDATE readmodel_checkpoint SET last_offset = 0, start_offset = 0, updated_at = NOW()
 WHERE projection_name = 'order_summary';
```

Then restart (or let the runner naturally re-read) the projection — it replays from offset 0.

That holds for a projection that began at the head too: a reset goes to the first event, so it also processes the events before its start, and the runner logs one `WARN` when it resets one. An `EXTERNAL_EFFECT` projection then repeats its effects for all of history; use `discard` instead when it is to begin at the head again (see [Where a saga, a subscription or a projection starts](advanced/start-positions.md#the-start-is-recorded-once)).

During the replay the projection's lag is the whole event history, on every replica, until the active consumer catches up: its health detail reads `DEGRADED` and `streamrune.subscriptions.lag` jumps to the size of the store. That is expected and leaves the health check `UP`, so the replicas stay in the readiness probe; silence lag alerts for the rebuilt projection for the length of the replay, and watch the gauge fall to confirm it is progressing.

### Switching a projection's mode

The mode is configuration, checked at startup; nothing in the database records it, so the framework
cannot see what an earlier mode left behind. When you change a projection's `deliveryMode`:

1. **Stop the runner** that drives the projection (every replica).
2. **`AT_LEAST_ONCE_IDEMPOTENT` → `TRANSACTIONAL_LOCAL` on a non-idempotent read model:** rebuild it
   before the first run under the new mode. A redelivery in the at-least-once era may have applied a
   batch twice, and the transaction does not undo history. Reset the checkpoint **in the target the
   projection runs on under the new mode** — after the switch a `TRANSACTIONAL_LOCAL` projection
   checkpoints in its store's `readmodel_checkpoint`, not in `subscription_checkpoint`, so never
   through the integrations' `OffsetStore` bean (see [Offset reset / rebuild
   path](#offset-reset--rebuild-path); confirm the target on the new deployment's INFO line or
   `store` health detail) — truncate the `<name>_view` table, and discard the projection's
   dead-letter entries (`ProjectionDeadLetterStore.read(name, limit)`, then `discard(name,
   fromOffset)` for each); the replay from offset 0 then rebuilds the model inside checkpoint
   transactions. An idempotent model needs no rebuild.
3. **`TRANSACTIONAL_LOCAL` → `AT_LEAST_ONCE_IDEMPOTENT`:** nothing to migrate — the read model keeps
   its history — but from now on the runner hands the projection no transaction-scoped repository and
   its writes commit on their own, so a redelivery applies a batch again. Make `process` idempotent
   first.
4. **Either direction, when the switch also changes where the projection writes:** rebuild in the
   new store whatever the model's idempotency. A `BaseProjection` that moves onto the processor's
   repository to become `TRANSACTIONAL_LOCAL` writes to a `<name>_view` table that is empty while
   the checkpoint is already advanced, and the same holds for a move from `TRANSACTIONAL_LOCAL` to
   at-least-once writes into another store. Reset the checkpoint in the **new** target (its store's
   `readmodel_checkpoint`, or `subscription_checkpoint` for an at-least-once projection that now
   writes outside every store), discard the projection's dead-letter entries and replay from offset
   0, as in step 2; "needs no rebuild" and "nothing to migrate" above hold only while the projection
   keeps writing to the same store.

   **Not for a projection that began at the head.** Its start is in the row of the old table: a reset
   in the new one replays the events before that start too, and an `EXTERNAL_EFFECT` projection
   repeats its effects. Carry the row over instead, while every instance is stopped. From the event
   store's table to a store's in the same database (swap the two names for the other direction):

   ```sql
   INSERT INTO readmodel_checkpoint (projection_name, last_offset, start_offset)
   SELECT projection_name, last_offset, start_offset
     FROM subscription_checkpoint
    WHERE projection_name = 'order_mails'
   ON CONFLICT (projection_name) DO UPDATE
      SET last_offset = EXCLUDED.last_offset, start_offset = EXCLUDED.start_offset;
   ```

   Between two databases, read the two numbers in the old one and insert them in the new one. For a
   read model that has to be filled again, write the old `start_offset` into both columns: it then
   replays the events from its start on.
5. **Redeploy**, and confirm the INFO line and the gauge below report the new mode.

### Verifying a projection's mode at runtime

- **The INFO line** each executing runner logs once per registration when it starts:
  `Projection '<name>' delivery mode <MODE> on <processor> (checkpoint target '<target>') —
  <verdict>`. The processor is the class name, or `nonAtomicAtLeastOnce`; the target is the store
  the registration is routed to, or `subscription_checkpoint` (absent for a registration on a
  hand-built runner's own pair); the verdict says whether the write target was verified, only
  declared, or at-least-once. INLINE registrations log their own line at discovery.
- **The gauge** `streamrune.projections.delivery_mode{projection.name, delivery.mode}` (value 1).
- **The checkpoint row:** `SELECT projection_name, last_offset, epoch FROM readmodel_checkpoint` for a
  projection committed with its read models (`TRANSACTIONAL_LOCAL`, `EXTERNAL_EFFECT`), `FROM
  subscription_checkpoint` for an at-least-once one on the subscription checkpoint — an `epoch`
  above `0` means a fenced leader stamped the row, at takeover or on a commit.

### Operations runbook: outbox FAILED entries

An outbox entry reaches `FAILED` when the transport rejected it for its own sake (an `ENTRY` classification) `retryPolicy.maxAttempts()` times. It stays unresolved until an operator replays or skips it: on a `STRICT_PER_AGGREGATE` channel (the default) it blocks every later entry of its aggregate; on an `AVAILABILITY_FIRST` channel its successors are delivered past it — see [Ordering modes](advanced/outbox.md#ordering-modes).

1. **Detect.** `blockage_age_seconds` or `blocked_aggregates` alert, or `delivery_failed` incremented, or the ERROR line.
2. **Enumerate.** `OutboxStore.findByStatus(FAILED, limit)` — oldest `seq` first; read `aggregate_type`, `aggregate_id`, `last_error`, `attempts`, `processed_at`. Read-only; safe while relays poll. **Never use `loadPending` to look** — it claims.
3. **Diagnose.** `last_error` says why the transport rejected the entry (`ENTRY` kind: too large, schema rejected, HTTP 4xx). Transport outages never reach `FAILED`, and neither does a missing RabbitMQ exchange or binding.
4. **Fix and replay.** Fix the cause (size limit, consumer schema, endpoint). After raising the size limit of a running RabbitMQ broker, close the relay's connection or restart the application, since the publisher keeps the limit the broker named. `OutboxFailedReplayer.replay(id)` for one entry, `replayFailed(max)` oldest-first for many. In strict mode the entry is delivered before its successors; the aggregate resumes in order. Verify: the row reaches `DELIVERED`, `blocked_aggregates` drops.
5. **Or skip.** When the entry must never be delivered: `OutboxFailedReplayer.skip(id, operator, reason)`. The row becomes `SKIPPED` with the audit columns; if it was the blocking head, the aggregate's successors are claimable on the next poll. For many unresolvable rows at once — typically an `AVAILABILITY_FIRST` channel after a consumer change — `skipFailed(max, operator, reason)` skips the oldest `max` with one shared reason; on a strict channel prefer `skip(id)` and look at each head, because every bulk-skipped head drops one aggregate's change.

   **Contract — a skip is not a delivery.** The downstream did not receive the skipped change and will receive the successors as if it had. If the consumer's state depends on that change (inventory, payment, lifecycle, cache), emit a domain compensating or corrective event through the normal command path so the correction is itself ordered and delivered, or reconcile the consumer out of band. Record the ticket in `reason`.
6. **Never** `DELETE` a `FAILED` row by hand. `OutboxStore.delete` refuses one, but a direct SQL `DELETE` releases the aggregate with no record and the framework cannot stop it. Retention will not remove a `FAILED` row for you.
7. **Mode switch checklist.** Before restarting a channel from `AVAILABILITY_FIRST` to `STRICT_PER_AGGREGATE`: `findByStatus(FAILED, …)` must be empty, or every listed entry must be replayed or skipped first; make sure the mapper sets `streamId` on every entry (the strict store will otherwise fail appends with `OutboxOrderingViolationException`). A strict relay that still finds `FAILED` rows with no `aggregate_id` (and no `aggregate_type`) WARNs once at its first poll and keeps running — resolve them with `replay`/`skip` like any other. Before the reverse switch: understand that unresolved `FAILED` heads stop blocking and their successors go out immediately.
8. **Retention.** `SKIPPED` rows are kept for `streamrune.outbox.skipped-retention-max-age` (default 30 d; keep it at least as long as your audit requires). `DELIVERED` rows are kept for `streamrune.outbox.retention-max-age` (7 d). `FAILED` is never pruned.

## Stopping an application

A stop ends idle waits at once and lets the work in flight finish: the page a projection or a saga
subscription delivers, the outbox entries whose outcome is being stored, the saga compensation that
runs, the current batch of a retention sweep. No new work begins meanwhile. Work that hangs does not
hold the stop for ever: each background loop is given up after
`streamrune.background.stop-timeout` (30 seconds by default) with a `WARN` that names it, and each
projection thread after `MultiProjectionRunner.Builder.stopTimeout`.

**Loops that hang are waited for together.** The Spring Boot, Micronaut and Quarkus integrations
ask all their background loops to stop before they wait for the first, and the stop timeout of each
counts from that request: the outbox relay, the dead-letter retry, the four retention sweepers and
the compensation retry of each saga type. However many of them hang, they take one stop timeout
together. The rest comes on top of it, one after another:

| What hangs | What it adds, at most |
|---|---|
| A loop that is a bean, on Spring Boot and Micronaut | One second, or the stop timeout when that is shorter: the container closes the loop again when it destroys the bean. The compensation retry is no bean |
| A compensation retry, on Quarkus | One stop timeout for all of them together, when another loop hangs too: they stop before the application's own observers of the shutdown event, the other loops after them |
| A `SagaTimeoutRunner` bean | Its own stop timeout: the application declares the runner and decides when it stops |
| A projection thread | The `stopTimeout` of its runner, once for each thread |
| A database that is slow while a loop takes a lease | One second for each lease that is given back |
| A command that is still executing | The drain of the command bus, 30 seconds |

With the default of 30 seconds, five loops that hang, four of them beans, take about 34 seconds on
Spring Boot and Micronaut. On Quarkus loops that hang take about 30 seconds, or about 60 when a
compensation retry hangs together with another loop. Usually one loop hangs at most, or none, and a
stop takes milliseconds.

**What the loops use closes after them.** The subscription leadership, the command bus and the
connections of the backend stay open until every loop has ended or its stop timeout is over. An
outbox entry that the last work of a loop writes is stored, but may miss this process's relay, which
is asked to stop at the same time: it is then sent after the next start or by another replica.

**The frameworks do not cut these waits.** Their shutdown limits cover other work:

| Framework | Limit | What it bounds |
|---|---|---|
| Spring Boot | `spring.lifecycle.timeout-per-shutdown-phase` (`30s`) | Components that finish their stop in the background, such as the web server's graceful shutdown. The loops stop on the closing thread, and the limit counts from their end |
| Micronaut | `micronaut.lifecycle.graceful-shutdown.grace-period` (`15s`, off unless `micronaut.lifecycle.graceful-shutdown.enabled=true`) | Beans that implement `GracefulShutdownCapable`, such as the HTTP server. The loops do not |
| Quarkus | `quarkus.shutdown.timeout` (none) | The HTTP requests in flight |

**The platform does.** Kubernetes kills a pod after `terminationGracePeriodSeconds` (30 by default),
and `docker stop` a container after 10 seconds. Give it more than the stop timeout, plus what the
table above adds in your application; or lower the stop timeout, which should stay above the longest
saga compensation. A process killed before its stop has ended loses no stored event, but
leaves work for the next one: a saga stays `COMPENSATING` until its compensation is picked up again,
where the command inbox answers the commands that already ran; claimed outbox entries wait for their
claim lease and may be sent a second time; a lease blocks the other replicas until its TTL expires;
and a page whose checkpoint was not saved is delivered again.

## Supported JVMs

StreamRune needs JDK 25, update `25.0.3` or later.

**Known issue: late timers before 25.0.3.** On JDK 25 up to `25.0.2` a virtual thread can wake late
from `Thread.sleep` and from any wait with a timeout
([JDK-8370887](https://bugs.openjdk.org/browse/JDK-8370887)). StreamRune's poll loops and its lease
heartbeat run on virtual threads, so a subscription can stand still without an error, and an
instance can lose its leases because it renews them late.

We ran a Micronaut native image with a long polling interval. Built with GraalVM CE 25.0.1, a
subscription or the lease renewal stood still in 3 of 10 runs, once for 55 seconds. Built with a
GraalVM CE based on 25.0.5, 20 of 20 runs passed. A plain JVM is affected as well: a test without
StreamRune woke threads up to 0.8 seconds late on 25.0.1 and 25.0.2, and up to 11 ms late on 25.0.5.

A native image contains the timers of the JDK it was built with. Build it with a GraalVM based on
25.0.3 or later.

StreamRune starts on an earlier update with one `WARN` line that names the version. The check runs
when a command bus is built and when an integration starts, in a native image too.

**Known issue: the Graal JIT on JDK 25.** On JDK 25 the Graal JIT compiler is not reliable with
StreamRune, and StreamRune does not support it. We verified this on GraalVM CE 25.0.1, GraalVM CE
25.0.5 and Oracle GraalVM 25.0.4, where the Graal JIT is the default; treat every GraalVM build of
JDK 25 as affected until a fixed release is verified. Run GraalVM with the JVMCI compiler off:

```
-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler
```

GraalVM then compiles with C2. Every JDK 25 HotSpot build we ran accepts the pair; a JVM without
the JVMCI compiler (Temurin, Zulu) refuses a bare `-XX:-UseJVMCICompiler`, so set both flags, also
in a start script shared with such a JVM. JVMs whose JIT is C2 (Temurin, Zulu, or GraalVM with the
JVMCI compiler off) and native images were unaffected in our runs.

StreamRune refuses to start on a JVM that runs the Graal JIT: the start fails with an
`IllegalStateException` that names the flags. A later JDK release with the Graal JIT is refused the
same way, as not verified; a JVM without the Graal JIT and a native image are not checked. Set the
flags wherever the JVM starts: the `java` command, `JAVA_TOOL_OPTIONS`, the image's entrypoint, and
the test and run tasks of the build.

**What the check reads, and when it runs.** The check reads the JVM's options through the module
`jdk.management`: include that module in a runtime built with `jlink`, so that the check can read
them. A GraalVM runtime without it is refused even with the flags set, because the check cannot
verify them: add `jdk.management`, or, where it cannot be added, set the opt-out below once the
flags are set. A runtime without `jdk.management` that does not identify as a GraalVM build starts
with a `WARN` line. The check runs when a command bus is built and when an integration starts. Code
that runs without building a command bus — a runtime built by hand with only a query bus,
subscriptions or projections, and application tests on the test kit's `InMemoryCommandBus` or
`SagaFixture` — is not checked: set the flags on those JVMs too.

`streamrune.jvm.allow-graal-jit=true` starts StreamRune on a refused JVM anyway, at your own risk,
with one `ERROR` line. It is a configuration key of the three integrations; a runtime built by hand
reads the system property of that name, or takes
`VirtualThreadCommandBus.Builder.allowGraalJit(true)`. Set the flags instead.

## Backup, restore and disaster recovery

On the SQLite backend all of StreamRune's durable state lives in one database file, with its `-wal`
file. Back it up while the application runs with `VACUUM INTO` or SQLite's online backup API, which
copy every table at one point in time; the [SQLite guide](sqlite.md#backup-and-restore) has the
steps. The invariants below hold for that file as they do for PostgreSQL, and the drill applies to
it too. The rest of this section is about PostgreSQL.

All of StreamRune's durable state lives in PostgreSQL — apart from key material that the Vault, AWS
KMS or filesystem crypto backends keep outside it — so its recovery story is PostgreSQL's. **The
framework project has not performed a backup/restore drill against a production deployment.** What
follows states what the schema and the runtime require of a restore; it sets no recovery times.
RPO and RTO are parameters of your deployment: choose them, then prove them with the drill checklist
at the end of this section.

**Baseline: a base backup plus continuous WAL archiving (point-in-time recovery).** Per-table dumps
taken at different moments are not a substitute, because the StreamRune tables are only meaningful
relative to one another.

**Restore every StreamRune table — and the crypto key store — to one point in time.** The pairs below
carry invariants that a restore from mixed points breaks:

- `event_stream` and the checkpoints (`subscription_checkpoint`, `readmodel_checkpoint`): an append
  takes the offsets after `max(event_stream.global_offset)`, so an `event_stream` restored to an
  earlier point than a checkpoint hands its offsets out again, and the projection behind the
  checkpoint skips the new events. `SchemaValidator` refuses to start while a checkpoint in the same
  schema is above the highest offset, and names it; a read-model database restored apart is not
  checked.
- `event_stream` and `command_inbox`: an inbox row names the stream versions its command appended,
  and a client retry is answered from those events instead of re-running the command. With an inbox
  restored ahead of the events, a retry fails with `EventStoreException` while those versions do not
  exist, and once later commands have appended them it is answered with those commands' offsets:
  restore both tables to one consistent point.
- `event_stream` and `subscription_checkpoint`: readers select only offsets above their checkpoint, so a
  checkpoint restored ahead of the stream skips the events later appended at the offsets in between.
  `SchemaValidator` refuses to start while such a checkpoint is in the event-store schema (above).
  The skip stays silent for a checkpoint it does not see — one in another database, or one the new
  appends passed before the next start. Read models kept in the same database belong to the same
  point. Subscription health reports such a checkpoint as `DEGRADED` with lag 0 and logs one
  `WARN` naming the subscription, its checkpoint and the stream head, until appends carry the head
  past the checkpoint again (by then the events in between have been skipped for good).
- `readmodel_checkpoint` and the `<name>_view` tables: a projection's checkpoint commits with its read
  models, so restore them to one point; a checkpoint restored ahead of its read models skips the
  events in between, one restored behind them re-applies them.
- `event_stream` and **every** read-model store's `readmodel_checkpoint`, whatever database it is in:
  a store on another database keeps its projections' checkpoints there, not in the event-store
  database. Restore each store database to the same point as the event store; if one cannot be,
  reset and rebuild every projection routed to it (`store` health detail, or the `checkpoint target`
  in the runner's INFO line). Otherwise a store restored ahead of the restored event store holds
  checkpoints past the restored head, and the events later appended at the re-used offsets are
  skipped for good.
- `subscription_checkpoint` / `readmodel_checkpoint` and `subscription_leases`: the checkpoint row carries the last leader's fencing
  epoch; a lease table restored behind it hands out a lower epoch and the projection stops with
  `ProjectionEpochRegressionException`, whose message names the two recoveries.
- `saga_state` and `saga_dead_letters`: a saga's shield (`dead_letter_pending`) exists to protect its
  entries, and `last_applied_offset` refers to offsets in `event_stream`.
- `outbox_events` and `event_audit_log`: written in the append transaction itself, like the inbox
  row; `dead_letter_queue` and `audit_log` record the commands behind those events.
- The crypto tables `encryption_keys`, `forgotten_subjects` and `erased_key_generations` (or the
  external key store), with the erasure caveat below.

**Erased subjects must stay erased.** A restore rolls the crypto state back with everything else:
keys in the postgres backend's `encryption_keys` come back for every subject erased after the
restore point, and the erasure tombstones written after it disappear (`forgotten_subjects`, or the
filesystem backend's tombstone markers when its key directory is restored from a snapshot too). The
evidence of an erasure must therefore survive the restore independently: keep an erasure record
outside the restored database, and **before the restored system takes traffic** re-apply
`CryptoEngine.deleteKey(subjectId)` for every subject erased after the restore point. Then confirm
that an erased subject's `@Encrypted` fields read back `[REDACTED]`.

**A restore without its keys stops the readers.** When the key store is missing or older than the
events, reading a value whose key is not there fails with `CryptoOperationException`, and
projections and sagas wait instead of storing `[REDACTED]`
([A lost key is not an erased one](advanced/gdpr-erasure.md#a-lost-key-is-not-an-erased-one)). Stop
the application and bring the keys back first: a write for a subject whose key is missing creates a
new key, and one of the subject's two sets of events then stays unreadable. For a subject whose key is lost for good, run `ForgetSubjectService.forget`.

**A key volume that is not mounted.** Once the directory holds its first key, build the filesystem
engine with `streamrune.crypto.filesystem.require-existing-store=true`, or, for an engine you build
yourself, with `FileSystemCryptoEngine.builder().requireExistingKeyStore(true)`. It then refuses to start on a
missing or empty key directory. Without it, an application that starts while the volume is away
writes new keys and erasures into the mount point, and a subject forgotten there is readable again
once the volume is back.

**A backup taken after an erasure can hold the erased key too.** On the postgres backend
`deleteKey` deletes the key's row, and PostgreSQL leaves its bytes in the table's page until the
table is rewritten, in the WAL, the WAL archive and on streaming replicas until those are recycled,
and in every base backup or volume snapshot taken meanwhile. Run `VACUUM FULL encryption_keys` (or
`pg_repack`) after erasures, keep base-backup and WAL-archive retention within your erasure deadline,
and encrypt both. On SQLite the erased row is overwritten and, best effort, the `-wal` file
truncated after the forget, but a rare stale copy can stay in the database file and an online
backup until a `VACUUM`;
back up with `VACUUM INTO`. The guide lists, per backend,
what an erasure leaves where:
[What an erasure leaves behind](advanced/gdpr-erasure.md#what-an-erasure-leaves-behind).

**Key custody follows your threat model.** The postgres backend stores each subject's AES-256 key as
plaintext bytes in `encryption_keys` — there is no envelope encryption — so a backup holding that
table *and* `event_stream` holds keys and ciphertext together and must be protected like the
plaintext data; the Vault and AWS KMS backends keep key material out of the database. See
*Threat Model & Key Custody* in `streamrune-crypto/streamrune-postgres-crypto/README.md`.

**Restarting after a restore.**

1. **Stop every replica before restoring.** A process that keeps running holds leadership epochs,
   outbox claims and in-flight commands that describe the database as it was before the restore.
2. Restore to one point, and re-apply the post-restore-point erasures (above).
3. **Start one replica first.** `PostgresEventStoreFactory.create()` validates the schema, the
   checkpoints against the highest offset included, before anything runs; then scale out.
4. **Expect the outbox to deliver again.** Every outbox row that was `PENDING` or `IN_PROGRESS` at the
   restore point is delivered again — including rows the live system had already delivered after that
   point — and restored `IN_PROGRESS` claims go back to `PENDING` once their claim lease expires.
   Delivery after a restore is at-least-once: downstream consumers must deduplicate on the
   `X-Outbox-Entry-Id` header every shipped publisher sends, and anything they received for commits
   *after* the restore point refers to events that do not exist in the store — reconcile it.
   `SKIPPED` rows are terminal and are not redelivered after a restore; `FAILED` rows restored as
   `FAILED` stay blocking on a strict channel until resolved.
5. **Give a saga its checkpoint back if it was lost.** When the event store is restored without the
   row of a saga's subscription in `subscription_checkpoint`, a saga that states no start is refused:
   it delivers nothing, logs one `ERROR`, stops, and its health entry reads `DOWN`. One that states
   `startAt(StartPosition.BEGINNING)` handles the whole history again, and one that states `HEAD`
   skips what was appended since its last page, so check the row before you start either. Find the
   last offset the saga handled, in another copy of the table for example, and save it while every
   replica is stopped: `offsetStore.saveOffset(ProjectionName.of("order-saga"), offset)`. A lower
   offset is safer than a higher one as long as `saga_state` and `command_inbox` were restored to the
   same point: the runner skips what a saga has applied. If the offset is not known, state `HEAD`
   when the sagas in flight may end at their deadline, or `BEGINNING` when repeating every command is
   harmless. The same holds for an `EXTERNAL_EFFECT` projection without its row in
   `readmodel_checkpoint`; save the offset through `store.checkpoints()`.
6. **Rebuild or reconcile read models kept outside the restored database.** Projections resume from
   the restored checkpoints, but an external read model still carries the effects of events after the
   restore point; rewind its projection's checkpoint in the target it is routed to (see
   [Offset reset / rebuild path](#offset-reset--rebuild-path): `subscription_checkpoint` through the
   `OffsetStore` bean only for a projection on the subscription checkpoint, otherwise its store's
   `readmodel_checkpoint`) or reconcile it. A read-model store on another database that was not
   restored to the same point is such an external read model: reset and rebuild every projection
   routed to it (pair above).
7. The command dead-letter queue and the saga dead-letter store hold exactly what they held at the
   restore point; work them off as usual (`streamrune.dlq.pending`, `streamrune.saga.faulted_backlog`).

**Drill checklist.** Run it against a production-sized copy and record the results next to your
targets — this guide publishes no numbers for you:

- [ ] Target RPO and RTO written down.
- [ ] Base backup + WAL replay to a chosen point completes; measured restore time and data-loss
      window recorded against the targets.
- [ ] Every StreamRune table and the crypto key store came back from that same point — every
      read-model store's database included, or its projections reset and rebuilt.
- [ ] Erasures after the restore point re-applied from the external record before traffic; a sample
      erased subject reads back `[REDACTED]`.
- [ ] The first replica boots (schema validation passes) before the rest start.
- [ ] Outbox redelivery observed and deduplicated downstream; `streamrune.outbox.pending` and
      `streamrune.outbox.in_flight` drain.
- [ ] Projection lag (`streamrune.subscriptions.lag`) returns to normal; external read models rebuilt
      or reconciled.
- [ ] The dead-letter backlogs match the restore point and are worked off.

## Security checklist

- **Connection security:** always use TLS: `jdbc:postgresql://host:5432/db?sslmode=require`.
- **Least privilege:** dedicated PostgreSQL user with `GRANT USAGE ON SCHEMA streamrune TO app_user` (needed in any schema but `public`), `GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA streamrune TO app_user` and `GRANT USAGE ON ALL SEQUENCES IN SCHEMA streamrune TO app_user` (the `BIGSERIAL` columns of `audit_log`, `event_audit_log` and `outbox_events` draw from sequences). The table grant includes the `SELECT` and `UPDATE` on `global_offset_lock` that every append needs; `EXECUTE` on `streamrune_raise` and `streamrune_take_offsets` comes from `PUBLIC` unless that default was revoked. The table and sequence grants cover only objects that exist when they run, so apply them after the schema is migrated and after the migration role has created the `<name>_view` tables of the read models (`JdbcProjectionRepository.createTableSql(ProjectionName)`; a runtime role without `CREATE` on the schema cannot create them, and the repository fails with a message that says so). `DELETE` is not optional — the retention sweepers (inbox, outbox, saga dead-letters, command DLQ), saga dead-letter discard and saga deletion, projection dead-letter and projection read-model cleanup, the GDPR snapshot purge (`snapshot_store`), and crypto key deletion (`encryption_keys`, `forgotten_subjects`) all issue `DELETE FROM`. If you must further restrict it, revoke `DELETE` only on the append-only `event_stream` and `audit_log` tables (see below), never globally. **These DML-only grants are insufficient under the default configuration**: `streamrune.event-store.schema.auto-initialize=true` (the default) runs Flyway at startup, which additionally needs `CREATE` on the schema and `ALTER`/`CREATE INDEX` on its tables. Either grant those too, or set `streamrune.event-store.schema.auto-initialize=false` and apply `classpath:db/streamrune-migration` (and `classpath:db/crypto-migration` if applicable) out-of-band with a separate, DDL-capable role, which then runs `VACUUM (FREEZE) global_offset_lock` once — see the Flyway section above. Apply `classpath:db/readmodel-migration` (`flyway_schema_history_readmodel`) the same way, and set `streamrune.read-model.schema.auto-initialize=false`; the read-model store would otherwise follow the event-store switch. Grant on new tables again after each deploy that adds a projection (the grants above cover only existing tables), or use `ALTER DEFAULT PRIVILEGES`.
- **Key management for crypto:** store encryption keys in AWS KMS, HashiCorp Vault, or equivalent. Never commit keys to source control. With Vault, give the engine's token the policy listed in the [Vault module README](../../streamrune-crypto/streamrune-vault-crypto/README.md#vault-token-policy): a forget sets `deletion_allowed` on the subject's transit key and then deletes it, so the token needs `update` on `<mount>/keys/+/config` and `delete` on `<mount>/keys/+`.
- **Ingress idempotency:** any mutating endpoint a client may retry should execute its command under a server-owned, scoped `IdempotencyKey` — see [Command idempotency](advanced/idempotency.md).
- **Client-supplied aggregate ids:** build them with `AggregateId.of` in every id extractor. It refuses an id longer than 255 characters or one containing a control character (C0, DEL, C1) with `IllegalArgumentException` before any interceptor runs, so the id never reaches the `aggregate_id` columns beside the registered `aggregate_type` (`event_stream`, `audit_log`, `dead_letter_queue`); map that exception to `400`. The 255 matches the `VARCHAR(255)` `aggregate_id` columns, so a longer id is a client error rather than a failed SQL insert. It is counted in UTF-16 code units (`String.length()`), so a character outside the Basic Multilingual Plane, such as an emoji, counts as two; every id `of` accepts fits the columns. A stream id built from an id longer than 255 characters is refused too, before any interceptor runs. If your extractor adds a prefix to the client's value, bound the client's value at its own ingress so the result stays within 255; two aggregate types that share an id value need no prefix. Bind request fields as `String`, not as `AggregateId`, because Jackson builds the record through its decode constructor, which checks neither the length nor control characters. Use that constructor yourself only for ids derived from stored data, such as a saga's state — see [Getting started](getting-started.md).
- **Ids UTF-8 cannot write:** a Java string can hold half of a surrogate pair, from a JSON body with `"\ud83d"` in it or from text cut in the middle of an emoji. Drivers and key stores write each half as `?`, so two different ids would be one row, one key or one stream. `AggregateId`, `IdempotencyKey`, `SubjectId`, `SagaId`, `UserId`, `CommandId`, `EventId`, `CorrelationId`, `CausationId`, `OutboxEntryId`, `EventType`, `ProjectionName`, `SubscriptionName`, `AggregateType` and the type name of a snapshot therefore refuse such text with `IllegalArgumentException`, in the factory and in the constructor (`SagaType` and the command types refuse it by their own rules). A field of such a type in a request body makes the body one the web framework cannot bind, which Spring MVC, Quarkus REST and Micronaut answer with `400`; from an id extractor the exception reaches your own handler, as for any refused id. Shorten text you build an id from by code points, not by `substring`. An `AuthenticatedUserResolver` that builds a `UserId` from such a principal fails the request.
- **Stored names and ids:** core refuses a value longer than the `VARCHAR(255)` column that stores it, with `IllegalArgumentException`, before any store is reached, so the in-memory test stores and PostgreSQL accept the same values and an over-long name fails in a unit test, not on the first write to the database. The bounded values: an `EventType` name and the command type passed to `appendWithKey` or recorded in a dead-letter entry (`CommandInbox.requireCommandType`), a `CommandId`, a `ProjectionName` and a `SubscriptionName`, an `OutboxEntryId`, an outbox entry's `payloadType`, the operator name of an outbox skip (`OutboxStore.requireSkippedBy`) and the type name a snapshot is stored under (`EventStore.requireStateType`, also checked by `SimpleEventTypeRegistry.Builder.registerState`). Each is at most 255 characters, counted in code points as the columns count them; the message states the length and the maximum and does not echo the value. Names are normally class names or short identifiers, far below the bound. A `SagaType` is held to its own rule: at most 100 characters of `^[a-z][a-z0-9._-]{0,99}$`, refused with `IllegalArgumentException` in the same way.
- **Authorization identity:** `RequestContext.userId` — the identity every `CommandAuthorizationPolicy` / `@RequireRole` / `Authorization.requireOwner` check trusts and the audit records — fails closed. With an `AuthenticatedUserResolver` (Spring Security on the classpath, Quarkus Security, Micronaut Security enabled, or your own bean) it is the **authenticated principal** and the `X-User-Id` header is ignored; with `streamrune.security.trust-user-id-header=true` it is the `X-User-Id` header (trusted-gateway mode); with neither, every request is **anonymous** and the header is ignored. Startup is refused when a command bus runs an authorization interceptor that reads that identity (the one registered for a `CommandAuthorizationPolicy` or `UserRoleResolver` bean, or one you hand to a bus you build yourself) in the anonymous mode, and the mode is logged once at startup — check that line before going live. Set the flag **only** when a gateway authenticates every caller, overwrites `X-User-Id` with the authenticated id and strips any client-supplied value, and the service is reachable only through it; otherwise any client can act as any user. The `X-User-Role` header is read in that mode only — it becomes baggage `role`, recorded in every event's metadata — so the gateway must own it too (forward the caller's role or strip it); in the other modes it is ignored and there is no `role`. This is the behaviour of all three integrations (Quarkus checks the startup rule in a Quarkus REST application, Micronaut in every application that has not replaced `StreamRuneContextFilter`). See [Authorization](advanced/authorization.md#where-the-identity-comes-from-security).
- **Spring: the caller off the servlet thread.** `ScopedValueFilter` binds `StreamRuneContext.CURRENT` around the filter chain on the servlet thread, and stores the same context on the request. A `Callable` or `WebAsyncTask` a controller returns runs on the MVC task executor, outside that binding; Spring MVC makes the request's attributes current there, and the auto-configured command bus and query bus take the request's context from them (`RequestAttributeContextSource`) for a dispatch that starts with `CURRENT` unbound, so authorization, the command and query audit and the events' metadata name the request's caller; no setting is needed. Keep `threadContextInheritable` at its default (`false`) on the `DispatcherServlet` and on any `RequestContextFilter`: with it, a pooled thread created while one request is handled inherits that request's attributes, and a dispatch from another request on that thread, while the first is still in its handler, is attributed to the first request's caller; the source cannot tell the two apart. Work Spring MVC does not run for the request dispatches anonymously — an `@Async` method, the thread that completes a `DeferredResult`, a thread the application starts, a WebFlux handler (WebFlux has no servlet request and no `ScopedValueFilter`) — where a `@RequireRole` command is refused and an ungated one is audited with no user, unless the application binds the context itself: `ScopedValue.where(StreamRuneContext.CURRENT, ctx)`, or `StreamRuneContext.wrap(task)` on the request thread. A `VirtualThreadCommandBus` or `QueryBus` you define yourself takes the `RequestAttributeContextSource` bean: `.unboundRequestContext(source)` and `new UnboundRequestContextQueryBus(bus, source)`. See the [Spring README](../../streamrune-integration/streamrune-spring/README.md#request-identity).
- **Micronaut: the caller on every route thread.** `StreamRuneContextFilter` binds `StreamRuneContext.CURRENT` on its own thread, and Micronaut does not always run the route there: with the default `micronaut.server.netty.server-type: streamed` a route whose body arrives after the request head (a slow or chunked client, a large body) runs on a Netty event loop, and a controller annotated `@ExecuteOn(...)` runs on that executor under either server type. The module's command bus and query bus bind the context the filter stored on the request for a dispatch that starts with `CURRENT` unbound, and a saga replay (`SagaDeadLetterReplayer`) run from such a route takes its operator from the same place, so authorization, the command and query audit and the events' metadata name the request's caller on every thread a route runs on, and a dispatch with no request current stays anonymous; no setting is needed and no warning is logged. A task Micronaut propagates the request to (`@ExecuteOn`, `@Async`, a Micronaut executor) dispatches as that request's caller too, also after the response was sent. Two things stay yours: code that reads the caller outside a bus dispatch (in a controller, before it dispatches) reads `StreamRuneContextHelper.get()`, not `CURRENT`; and a `VirtualThreadCommandBus` or `QueryBus` you define yourself is built with `.unboundRequestContext(StreamRuneContextHelper::get)` and wrapped in `UnboundRequestContextQueryBus`. A plain controller that blocks should declare `@ExecuteOn(TaskExecutors.BLOCKING)` (or run under `server-type: full_content`), so it does not block the event loop. See the [Micronaut README](../../streamrune-integration/streamrune-micronaut/README.md#context-propagation).
- **Quarkus: the caller in every resource method.** A JAX-RS filter cannot wrap the resource method, so `StreamRuneRequestFilter` binds nothing: it stores the request's context in the request-scoped `StreamRuneRequestContextHolder`, and `StreamRuneContext.CURRENT` is unbound while the method runs. The produced command bus and query bus take the holder's context (`StreamRuneRequestContextHolder.ofCurrentRequest()`) for a dispatch that starts with `CURRENT` unbound while a CDI request context is active on the thread, which Quarkus REST keeps on every thread it runs a request on (the event loop, a worker thread, a virtual thread), and a saga replay (`SagaDeadLetterReplayer`) run from a resource method takes its operator from the same place: authorization, the command and query audit and the events' metadata name the request's caller with nothing bound in the method, and a dispatch with no request context active stays anonymous; no setting is needed and no warning is logged. Two things stay yours: code that reads the caller outside a bus dispatch (in a resource method, before it dispatches) binds it with `StreamRuneRequestFilter.withContext(...)` or reads `StreamRuneRequestContextHolder.context()`; and a bus you produce yourself takes the same source: a `VirtualThreadCommandBus` is built with `.unboundRequestContext(StreamRuneRequestContextHolder::ofCurrentRequest)`, and a `QueryBus` is wrapped in an `UnboundRequestContextQueryBus` over it. See the [Quarkus README](../../streamrune-integration/streamrune-quarkus/README.md#request-context-propagation).
- **Client-supplied text and numbers:** a command's text fields and numbers reach the events as the client sent them. The event store refuses a U+0000 in a string, a number PostgreSQL's `numeric` cannot hold and a value its `ObjectMapper` would not read back with `UnstorableValueException` before anything is written, on every backend; the bus neither dead-letters it nor counts it toward the circuit breaker. Map it to `400`. See [Getting started](getting-started.md#text-and-numbers-the-event-store-refuses).
- **Tracing headers are caller-supplied:** `X-Correlation-Id`, `X-Trace-Id` and the allow-listed W3C `baggage` entries are the caller's own values in every identity mode, the trusted-gateway mode included: the gateway contract covers `X-User-Id` and `X-User-Role` and nothing else. Never address, authorize or deduplicate anything by them. The request filters answer `400 Bad Request` to an id longer than 255 characters, an id that holds a control character, and a correlation id that starts with the reserved `streamrune:` prefix; every other correlation id is stored exactly as sent (of a repeated header, the first value). See [What a client controls in event metadata](#what-a-client-controls-in-event-metadata).
- **Server-Sent Events (`GET /api/sse/{aggregateType}/{aggregateId}`):** disabled by default. It streams an aggregate's **decrypted** domain events by its two-part stream id, so enabling it (`streamrune.sse.enabled=true`) without access control exposes any tenant's events (IDOR/PII). When enabled, provide an `SseAuthorizer` bean that checks the caller against the requested `StreamId`; if you enable SSE without one the framework installs a fail-closed deny-all authorizer (every stream returns `403`). The authorizer receives the caller as the request context of the request, `isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId)`: `caller.userId()` is the authenticated principal (`null` when the request is unauthenticated) and `caller.authority()` holds the roles and permissions your `UserRoleResolver` resolved for that user at the request edge, so an owner-or-role rule needs nothing else. `caller.authority()` is `null` when nothing was captured (an unauthenticated caller, no `UserRoleResolver`, a resolver that does not declare `requiresRequestContext()`, or a resolver that threw at the request edge) — `null` means the roles are unknown, never "no roles": a rule that reads a role refuses on `null` first, whether the role would admit or refuse, or asks a resolver that is a function of the user id itself (a resolver that threw at the request edge throws again, and the request ends without a stream). Decide by `caller.userId()` and `caller.authority()` only: in `caller.baggage()` the `role` entry is the forwarded `X-User-Role` header in trusted-gateway mode and absent in every other mode, and every other entry is the client's own W3C `baggage` header in every identity mode, so it must not carry an access decision. The endpoint hands the request context over only when it carries the caller the `RequestIdentityPolicy` resolves: a request that reaches the endpoint without one (the integration's request filter replaced, or registered for other paths) or with one that names another user is answered `403`, the authorizer is not called, and a `WARN` line says which. **Authorization is decided once, when the stream opens.** A caller whose access ends afterwards (a role removed, a token expired, an order reassigned) keeps receiving decrypted events until the stream ends, so `streamrune.sse.timeout` (default `5m`) is also the re-authorization bound: the stream is completed after it and the reconnecting client is authorized again. Keep it finite wherever access can change — with `streamrune.sse.timeout=0s` a revoked caller reads for as long as the connection lives.
  - **What it emits.** One frame per domain event of the requested stream: `id` is the event's global offset, `data` is the decrypted event as JSON (written by the application's JSON serializer, so on Micronaut the event types must be serializable by Micronaut Serialization and on Quarkus a JSON body writer such as `quarkus-rest-jackson` must be present). An event the serializer cannot write ends every stream it was published to; other streams go on. A reconnecting client gets the events stored from then on, so its stream ends again at the next event that cannot be written. The event itself is never logged: it is decrypted here, and a log is beyond crypto-shredding. On Micronaut the WARN names the stream, the global offset, the event type and the exception class, also for an `AssertionError`; the message and causes of any other `Error` can be logged. On Spring and Quarkus the serializer's own exception is logged with its message, by Tomcat, by Quarkus REST and by the framework's warnings, so keep data out of the exception messages of an event's accessors and of a serializer of your own, and out of the keys of a map an event holds. A stream opens with one comment frame (`: keepalive`), written as soon as the client is subscribed and whatever the keepalive interval, so the response is committed then and not with the first event; the same comment is written every `streamrune.sse.keep-alive-interval`. A client that has read the opening frame receives every event of the stream stored from then on, while it stays connected. On Spring and Micronaut the status line and the headers arrive with that frame, so an `EventSource`'s `onopen` says the same; Quarkus REST sends them just before it subscribes the client, so on Quarkus the frame, not the response head, is the signal.
  - **Who feeds it.** The integration itself. With `streamrune.sse.enabled=true` each application instance runs one `SseEventFeed`: a polling subscription on the global stream that starts at the **head** of the stream when the application starts and publishes every event stored from then on to the clients of that event's own stream. It keeps no stored offset and never replays history. Do not call `SseEventPublisher.publish` for this endpoint yourself — every frame would be written twice.
  - **Delivery guarantee: live, best-effort, at-most-once.** A frame reaches a client only while that client is connected and the instance it is connected to is running. Nothing is redelivered and `Last-Event-ID` is not honoured: events stored before the client connected, while it was reconnecting (the stream is completed after `streamrune.sse.timeout`, on shutdown, and when a slow client is disconnected), or while the instance was down are not sent to it. One exception, which a client must tolerate: an event of its stream stored shortly before it subscribed — within about one polling interval, longer while the feed's reads fail and are retried — can still arrive, because the feed had not passed it yet. Within one stream, frames arrive in version order. Treat a frame as a notification — after every (re)connect read the current state from a query or a projection — and put anything that must see every event in a projection.
  - **Latency.** A frame is normally written within `streamrune.sse.polling-interval` (default `1s`, at least `1ms`) of the commit, and sooner where each append wakes the feed: on SQLite within milliseconds, on PostgreSQL with push on within about `streamrune.subscription.listen-notify.min-interval` (default `250ms`). That is the usual delay, not a bound: a read that fails is retried with backoff, up to 60 seconds between attempts, and while an event of the global stream cannot be read (an unregistered event type, a corrupt payload) no frames are written.
  - **Cost.** The feed reads events only while a client is subscribed to the instance it runs in. An instance with no client connected reads the head of the global stream once per polling interval (`SELECT max(global_offset)` on PostgreSQL), after an append too — on SQLite at most every 10 ms, on PostgreSQL with push on no sooner than `streamrune.subscription.listen-notify.min-interval` after its last read — and nothing else: no event is read, no payload decrypted, no KMS call made, no plaintext cached, however many events are stored. An instance with at least one client connected, to any stream, reads every event of the global stream once and decrypts it, whether or not a client is subscribed to that event's stream: with a KMS-backed crypto engine it pays for its own decryption of every event, and what it caches of the decryption it caches for every event. The switch costs a client nothing: a client that connects to an idle instance receives every event of its stream stored after its opening frame, and the first frame arrives within the usual polling interval.
  - **Lifecycle.** The feed starts and stops with the application, and open streams end with it. On Spring the controller completes them before the web server's graceful shutdown (an `EventSource` sees a normal end and reconnects). On Micronaut the embedded server closes the connections as it stops, and the streams are released when the application context closes. On Quarkus it depends on a build-time property of the application, because Quarkus stops its HTTP server before it fires the shutdown event. Built with `quarkus.shutdown.delay-enabled=true`, the application fires the shutdown-delay event at the start of its shutdown and the endpoint completes every open stream then, ahead of `quarkus.shutdown.delay` and of the graceful phase: each client sees a normal end, and a stream opened later in the shutdown is answered already complete. Built without it (the Quarkus default), the HTTP server closes the connections as it stops, so a client sees its connection cut, as on Micronaut — and **with `quarkus.shutdown.timeout` set, one connected client holds the shutdown for that whole timeout**: an open stream is a request the graceful phase waits for, and nothing ends it before that phase gives up. Build a Quarkus application that sets `quarkus.shutdown.timeout` with `quarkus.shutdown.delay-enabled=true`, and keep the timeout below the orchestrator's termination grace period either way. An `EventSource` reconnects in every case. The feed needs an `EventStore` that implements `lastGlobalOffset()` (the PostgreSQL and in-memory stores do); with one that does not, startup fails with a message that names it.
  - **Health.** The feed is the `sse-event-feed` component of the framework's health indicator, beside the other polling threads: `DOWN` when its polling thread has died (the endpoint would keep admitting clients and writing keepalives while no event reaches them), `DEGRADED` while its reads fail and are retried. A polling thread dies only of a JVM `Error` out of a read or a publish (a `NoClassDefFoundError`, a `StackOverflowError`). Every replica that has a client connected reads the same event, so the feed of each of them dies on it and its check turns `DOWN` — out of the readiness probe — while commands and queries still work; a replica with no client connected reads no event and stays `UP`. Nothing restarts the feed: the check stays `DOWN` until the application restarts or calls `start()` on the feed, which replaces the dead subscription by one that begins at the head of that moment, past the event. On Spring and Micronaut the integration's feed is a bean: inject `SseEventFeed` and call `start()`. On Quarkus it is not a bean; restart the application, or run a feed of your own, which you can start again.
  - **Your own feed.** An application that declares its own `SseEventFeed` bean replaces the integration's, and starts and stops it itself. The integration registers only the feed it creates with the health indicator: call `BackgroundRelayHealthContributor.registerSseEventFeed(feed)` (the contributor is a bean on all three) to have yours reported as `sse-event-feed`.
- **Audit log protection:** add a PostgreSQL row security policy or revoke `DELETE` privilege on `audit_log` to enforce immutability.
- **Query cache authorization:** `streamrune.query-cache.enabled=true` makes a `@Cacheable` query's cache HIT skip the handler entirely — including any authorization the handler performs internally. Unlike SSE above, the framework does **not** fail closed here (there is no way to know whether a handler is meant to be caller-independent): with no `QueryAuthorizer` bean, caching runs with no authorization opinion of its own and a revoked caller keeps receiving a cached answer until TTL/invalidation. If ANY `@Cacheable` query's result depends on the caller's access, define a `QueryAuthorizer` bean (auto-detected in all three integrations) — see [query-cache.md](advanced/query-cache.md#authorization--a-cache-hit-skips-the-handler).
- **Outbox endpoint security:** webhook endpoint should verify `X-Outbox-Entry-Id` header and require HTTPS.
- **Connection string secrets:** use environment variables for `DB_PASSWORD` — never hardcode in `application.properties`. All frameworks support `${DB_PASSWORD}` interpolation.

### What a client controls in event metadata

Every stored event carries an `EventMetadata` record in `event_stream.metadata`, in plaintext and for as long as the event exists. The table says where each field comes from, and whether a request that passes one of the shipped request filters (`ScopedValueFilter`, `StreamRuneRequestFilter`, `StreamRuneContextFilter`) can choose its value.

| Field | Written from | Can a request choose it? |
|---|---|---|
| `eventId`, `commandId`, `timestamp` | generated by the command bus; the timestamp is the bus clock at the append | no |
| `correlationId` | the first value of the `X-Correlation-Id` header, kept as sent; generated when the header is absent or that value is blank; the reserved `streamrune:` form where the framework binds it (below) | **yes, in every identity mode**: any value of at most 255 characters without control characters that does not start with `streamrune:` |
| `traceId` | the first value of the `X-Trace-Id` header, kept as sent; generated when the header is absent or that value is blank | **yes, in every identity mode**: any value of at most 255 characters without control characters |
| `spanContext` | the command bus, from the span of the command that appended the event; `SpanLink.NONE`, left out of the JSON, when the command was not traced | The span id: no. The trace id follows the OpenTelemetry context of the request, so a `traceparent` header that the server's instrumentation accepts chooses it. No StreamRune header, baggage entry or request-context value is ever copied into it. |
| `causationId` | the bound dispatch cause (below) | no |
| `sagaOrigin` | the bound dispatch cause (below) | no |
| `userId` | the authenticated principal; the `X-User-Id` header in the trusted-gateway mode; `null` for an anonymous request | only where the gateway lets a client's header through |
| `baggage` | W3C baggage: the keys listed in `streamrune.metadata.baggage-allowlist` only (none by default), values of at most 256 characters | yes, for the keys you allow-listed |
| `baggage.role` | the `X-User-Role` header, in the trusted-gateway mode only | only where the gateway lets a client's header through |

> Route, authorize and deduplicate only by fields a request cannot choose, or by the event's own data under that event's access rule. Never bind request input to `EventMetadata`, `SagaOrigin` or `DispatchCause`.

**A forget does not reach `userId`.** The metadata is not encrypted, so the request identity of every command stays in the event for as long as the event exists, and the same identity is kept in `audit_log.user_id`, `event_audit_log.user_id` and `dead_letter_queue.user_id`. With an identity provider whose principal name is a login or an e-mail address, register an `AuthenticatedUserResolver` that returns an opaque id instead; see [Request identities are not erased](advanced/gdpr-erasure.md#request-identities-are-not-erased).

**The two fields no request reaches.** The command bus copies the saga origin and the causation id of an event from one binding, `StreamRuneContext.CAUSE`, and from nothing else. Saga dispatch binds it around every command a saga sends: the saga's origin, and the event the command reacts to — the triggering event of a forward command, the event that opened the episode of a compensation command. `StreamRuneContext.continuing(event)` binds it around a listener's reaction to a stored event: that event's id, and that event's origin one hop further. No header, no baggage entry and no dead-letter row is read into either field.

**The reserved correlation form.** Saga dispatch binds `streamrune:saga:<sagaType>:<sagaId>` as the correlation id of a saga's commands, and a continuation of a saga-caused event keeps it. An event stored by a shipped command bus therefore carries a correlation id with the `streamrune:` prefix if and only if it carries a saga origin. The whole prefix is reserved for ids the framework binds; the match is exact and case-sensitive, so `Streamrune:x`, `streamrune` and a bare saga id are ordinary correlation ids. A value in the reserved form is refused from anyone else, at three doors:

- `RequestContext.fromRequest` — the factory every shipped request filter builds its context with — throws `IllegalArgumentException`, as it does for an id longer than 255 characters and for a control character. Its message names the field and never the value.
- The three request filters answer that refusal themselves, before any controller or resource method runs, and with the same answer on Spring, Quarkus and Micronaut: status `400 Bad Request`, content type `text/plain;charset=UTF-8`, and the body `The request's correlation id, trace id or user id is not acceptable` (`RequestIdentityPolicy.REFUSED_REQUEST_CONTEXT`). The Spring filter writes it without `sendError`, so no error dispatch is started: your error pages, your `@ControllerAdvice` and the rule your security filter chain has for the error path take no part. On Spring the `400` carries CORS headers only when CORS runs ahead of the filter (order `-90`) — Spring Security's `cors()`, or a `CorsFilter` registered with a lower order; with CORS configured in Spring MVC (`addCorsMappings`, `@CrossOrigin`) or a `CorsFilter` bean at its default order, a browser of another origin sees a network error instead of the status (see the [Spring integration README](../../streamrune-integration/streamrune-spring/README.md#request-identity)). The refused value is neither echoed nor logged.
- The command buses (`VirtualThreadCommandBus`, `InMemoryCommandBus`) and the query buses (`SimpleQueryBus`, `CachingQueryBus`, `AuditingQueryBus`, `InMemoryQueryBus`) refuse a dispatch whose bound correlation id is reserved and is not the bound saga origin's own — no origin is bound, or the origin of another saga — with `ReservedCorrelationIdException`, first thing: before a handler is looked up and before any interceptor, authorizer, cache or audit store is reached. The command or query is not audited, not retried, not stored and not dead-lettered, and the production buses log the refusal at `WARN` with its fixed reason. A refused command is counted — `streamrune.commands.dispatched` before the check, `streamrune.commands.failed` after it — and a refused query is not counted by any meter. The exception is neither an `IllegalArgumentException` nor a `DomainException`, so code that takes a rejection by the domain as an answer does not swallow it. A bus of your own makes the same check with `StreamRuneContext.requireNoForeignReservedCorrelationId()` — a hand-written test double of `CommandBus` included (see [Testing a listener that dispatches commands](testing.md#testing-a-listener-that-dispatches-commands)).

The reserved form is tracing data like every other correlation id. A saga is routed by the origin, its idempotency keys are derived from the saga type and the saga id, and no API turns a correlation id back into a saga id. Reserving the form guarantees one thing: a correlation id that saga dispatch bound never came from a client. The command audit, the query audit and the event audit record the correlation id the dispatch ran under — the bound saga origin's whenever an origin is bound — so a row a shipped bus wrote carries `streamrune:saga:<sagaType>:<sagaId>` if and only if the command or query ran with that saga's origin bound: a command the saga dispatched, a command of a continuation, a command or query nested in either. A command dispatched with neither a context nor an origin bound has an id the command bus generates before its interceptors run, and its audit row and its events carry that one. A log line or a trace of your own that prints the correlation id shows the same value. It is up to 117 characters longer than the saga id (the prefix, a saga type of at most 100 characters and a separator), so up to 372 characters; `event_stream.metadata` and the `correlation_id` columns of `audit_log`, `event_audit_log` and `dead_letter_queue` hold any length.

**A gateway or an upstream service.** A caller that propagates correlation ids of its own sees them stored exactly as sent, in every identity mode. A caller that consumed a saga-caused event of this service and sends that event's correlation id back in `X-Correlation-Id` is answered `400`: it sends an id of its own.

**A header sent more than once.** Of a repeated `X-Correlation-Id` or `X-Trace-Id` header the first value is the header, on the three integrations alike; a blank first value counts as an absent header and an id is generated, whatever the later values are. One header line whose value holds a comma is one value and is stored whole. So `X-Correlation-Id: ok` followed by a second `X-Correlation-Id` line binds `ok`, and a reserved or over-long first value is answered `400` whatever follows it. `X-User-Id` and `X-User-Role` are different: there every value counts, and a repeated header is no identity and no role (see [Authorization](advanced/authorization.md#where-the-identity-comes-from-security)).

**An ingress you write yourself.** Build its request context with `RequestContext.fromRequest` and answer its `IllegalArgumentException` with `400`. The plain `RequestContext` constructor checks nothing — it is the path saga dispatch, a continuation and a dead-letter replay rebuild a context on — so an ingress that hands it request values admits an id of any length, a control character and the reserved prefix. For the prefix the shipped command and query buses are the second door: such a request fails at its first command or query, audited or not, with a `ReservedCorrelationIdException` your own code maps to a status. An ingress that uses neither `fromRequest` nor a shipped bus — it appends to the event store directly, or runs a bus of its own that does not call `StreamRuneContext.requireNoForeignReservedCorrelationId()` — can store a reserved correlation id on an event without a saga origin. The framework takes no decision from a correlation id, so that reaches only application code that keys on correlation ids, which the rule above forbids.
