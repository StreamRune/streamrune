# Configuration reference

Every configuration property of the Spring Boot, Quarkus and Micronaut integrations, with its
default. The three bind the same keys under the `streamrune.` prefix, with the same defaults;
Spring and Micronaut also declare them in their configuration metadata, so an IDE completes them.
A property that exists on one integration only is described in that integration's README, such as
Micronaut's switch for its runner lifecycle. The guides explain what each setting does; this page
lists them all.

## How defaults are written

A default is written in one form in this guide and in every other table with a `Default` column:

- a duration as the shortest exact one of `Nd`, `Nh`, `Nm`, `Ns` and `Nms`: `7d`, `1m`, `30s`,
  `500ms`. All three integrations accept that form as it is, and ISO-8601 (`PT168H` for `7d`,
  `PT60S` for `1m`, `PT0.05S` for `50ms`) as well;
- a boolean or a number as its value: `true`, `100`, `2.0`; a text as it is: `operator-only`;
- `—` where the property has no default.

The tests of each integration (`ConfigurationDocLintTest`) compare every such table with the
defaults the integration binds, and fail on a key that the guides do not name or that the
integration does not bind.

## What the integrations refuse

The three integrations read a value the same way, or refuse to start on it with a message that
names the property and the value:

- **A duration without its unit.** `5000` would be milliseconds on Spring and seconds on Quarkus,
  so all three refuse a number without a unit, zero included: write `5000ms`, and zero as `0s`.
- **A value an integration cannot read as the property's type**, such as `soon` for a duration or
  `many` for a number. Spring and Quarkus refuse it when they bind it. Micronaut would bind the
  property's default in its place, so its integration refuses it at startup: a unit in upper case
  or after a space (`1D`, `1 d`), a decimal (`1.5d`), and a number of milliseconds above 2147483647
  (`2592000000ms`; write `30d`) among them.
- **A switch spelled other than `true` or `false`**, in lower case: `TRUE`, `yes`, `on` and `1`
  are refused, because the frameworks read them differently and a bean condition can read a
  spelling one way while the bound setting reads it the other. That holds for a value that reaches
  the integration as text: a properties file, an environment variable, a system property or quoted
  YAML. The YAML parser of all three integrations reads an unquoted `yes`, `on`, `no`, `off` or
  `TRUE` as a YAML boolean before StreamRune sees it, so it arrives as `true` or `false` and is
  accepted; quoted (`'yes'`), it stays text and is refused. Spring and Micronaut refuse an empty switch
  too; Quarkus reads it as not set. The per-projection switches
  (`streamrune.projections.<name>.enabled`, `streamrune.projections.auto-discovery.enabled`) and
  `streamrune.subscription.single-active-consumer.enabled` are read by one parser on all three, for the
  setting and the bean condition alike, which takes `true`/`false`, `on`/`off`, `yes`/`no`,
  `y`/`n`, `t`/`f` and `1`/`0` in any case.
- **A name that reads like a property but is none.** Quarkus refuses every `streamrune.` name its
  configuration mapping does not declare. Under `streamrune.projections.` the names hold the names
  of the application's projections, so the mapping declares every name there, and the start is
  refused for one that is not `auto-discovery.enabled`, or `<name>.enabled`,
  `<name>.error-strategy`, `<name>.batch-size`, `<name>.fetch-size` or `<name>.start-at` for the
  name of a `@ProjectionConfig` projection; as SmallRye does, it
  checks no name set in the process environment or a `.env` file, and none when
  `quarkus.config.mapping.validate-unknown=false`. The `<name>` is checked against the projection
  beans of the running application, so write a key for a projection that exists in one profile
  only under that profile (`%prod.streamrune.projections.<name>.enabled`); while
  `streamrune.projections.auto-discovery.enabled=false` no `<name>` is checked, because none is
  read. Spring and Micronaut ignore a name they do not bind, with three exceptions they refuse: a
  duration property written with a `-ms` suffix and the outbox retry multiplier written as
  `retry-multiplier` instead of `retry-backoff-multiplier`, both naming the property to set
  instead, and `streamrune.projections.<name>.batch-size`, `.fetch-size` or `.start-at` for a
  projection the application does not have.

## Backend

| Property | Default | Meaning |
|---|---|---|
| `streamrune.backend` | `postgres` | The storage backend every store is opened on: `postgres` or `sqlite` (needs `org.streamrune:streamrune-sqlite` on the classpath, and `streamrune-sqlite-crypto` with a crypto engine). Any other value fails the start, with or without a `DataSource`, with a message that lists `postgres, sqlite`. On `sqlite`, a `DataSource` of another database fails the start naming both; see [SQLite backend](sqlite.md). |

With a `DataSource`, each integration opens the stores through the backend once and exposes them
as a `BackendStores` bean (`org.streamrune.core.backend`). The framework's own stores are taken
from it, and an application builds its optional infrastructure from it rather than from a
backend's classes: `stores.outboxStore(new OutboxOptions(claimLease, orderingMode))` for the
[transactional outbox](advanced/outbox.md#with-an-integration), `stores.deadLetterQueue()` for
dead-lettered commands, `stores.snapshotPurger(streamsForSubject)` for
[GDPR erasure](advanced/gdpr-erasure.md). Inject it like any bean: a parameter of a Spring `@Bean`
method, a Quarkus `@Produces` method or a Micronaut factory method. The bundle builds each store
once, so every caller receives the same instance (a snapshot purger is new on every call); the
integration closes the bundle at shutdown.

The event store writes the outbox, the command inbox and the event audit store inside the
transaction of its append, so these must be the backend's own stores. An `OutboxStore` (with an
`OutboxEventMapper`), `CommandInbox` or `EventAuditStore` bean of another type fails the start when
the framework's event store factory is built, with a message that names the store and ends with
`build it from this backend's BackendStores`. An application that keeps such a store supplies its
own `EventStoreFactory`.

The framework's store beans are declared with their interface type: `CommandInbox`,
`SagaDeadLetterStore`, `EventAuditStore`, `EventAuditQuery`, `ProjectionDeadLetterStore`,
`OffsetStore` and the default `ReadModelStore`. Inject them by the interface; a lookup or a bean
condition by a PostgreSQL class (`PostgresCommandInbox`, `PostgresReadModelStore`, …) does not find
them.

The default read-model store is named after the backend: `postgres` or `sqlite`. A projection that declares
`@ProjectionConfig(readModelStore = ReadModelStore.DEFAULT)` (the text `default`) is routed to the
default store whatever the backend's name; `default` is reserved, so a store of that name fails the
start. See [Read-model stores](read-model-stores.md).

On `sqlite` the integrations open the backend's stores when the application starts: they verify
the `DataSource` (a SQLite database with the required connection settings) and take the instance
guard of the database file, so a second process on the same file fails the start. These settings
behave differently there:

- `streamrune.subscription.single-active-consumer.enabled` means `false` when it is not set, and
  `true` fails the start: SQLite serves one instance and needs no lease. The saga forward fence's
  `auto` follows it, so it is off unless `streamrune.saga.forward-fence` is `on`.
- `streamrune.event-store.statement-timeout` is ignored, because SQLite has no statement timeout;
  setting it logs one WARN at startup asking to remove it. Waiting for the write lock is bounded by
  the connection's `busy_timeout`.
- `streamrune.event-store.max-concurrent-appends` is ignored, because SQLite runs one write at a
  time; setting it logs one WARN at startup asking to remove it.
- `streamrune.event-store.append-mode=group-commit` fails the start, because SQLite has one writer
  and group commit needs a PostgreSQL event store; `single-flight`, the default, is accepted.
- `streamrune.crypto.sqlite.enabled` switches on the SQLite key-store engine, which needs
  `streamrune.backend=sqlite`; `streamrune.crypto.postgres.enabled` needs `postgres`. Enabling the
  key-store engine of the other backend fails the start.

The connection settings, the instance guard and everything else that differs are in
[SQLite backend](sqlite.md).

## Commands, locking and retries

| Property | Default | Meaning |
|---|---|---|
| `streamrune.snapshot-every-n-events` | `100` | Events between two snapshots of an aggregate under the default snapshot policy. |
| `streamrune.retry-max-attempts` | `3` | Attempts of a command that met a transient failure: an optimistic-lock conflict on the append (`OptimisticLockException`) or a lock not acquired in time (`LockException`). Other failures are not retried. |
| `streamrune.retry-initial-delay` | `50ms` | Delay before the first retry. |
| `streamrune.retry-backoff-multiplier` | `2.0` | Factor by which the retry delay grows with each attempt. |
| `streamrune.lock-timeout` | `5s` | How long a command waits for its aggregate's lock; `0s` tries once, a negative value fails the start. |
| `streamrune.stripe-count` | `1024` | Stripes of the in-process aggregate locker. |
| `streamrune.max-in-flight-async-commands` | `10000` | `executeAsync` commands admitted and not yet complete beyond which the next one is refused. |
| `streamrune.circuit-breaker-failure-threshold` | `5` | Consecutive infrastructure failures that open the circuit breaker. Permanent rejections (such as a `DomainException`, which a validation failure is, an `IllegalArgumentException`, or a forgotten subject), failures tied to one aggregate's stored data and a replica behind the stored schema do not count; see `CircuitBreakerCommandInterceptor.INFRASTRUCTURE_FAILURES` and [Retry and resilience](advanced/retry-and-resilience.md). |
| `streamrune.circuit-breaker-cooldown` | `30s` | How long an open circuit waits before it lets a probe through. |
| `streamrune.validation-enabled` | `true` | Whether the Bean Validation command interceptor is registered. Constraints that would not be checked refuse the start, naming the command: on Spring and Quarkus a registered command that declares Jakarta constraints while no Bean Validation provider is on the classpath (`spring-boot-starter-validation`, `quarkus-hibernate-validator`); on Quarkus one whose constraints the validator of the command validation interceptor (the framework's or the application's) does not know of, which is a command outside Quarkus' index or one inheriting its constraints from a supertype outside it (index their modules with `quarkus.index-dependency.<name>.group-id` and `.artifact-id`); on Micronaut one that declares them without a bean introspection (`@Introspected`), one with a constraint or cascade on a type argument (`List<@NotBlank String>`) or one inherited from an interface compiled without `micronaut-validation-processor`, and one with a constrained field its introspection exposes as no property. Without such a command, the start goes on; on Spring and Quarkus without a provider it logs one `INFO` line that command validation has nothing to check, or one `WARN` naming the registered interfaces and abstract classes that are not sealed, whose subtypes the check cannot see. The check inspects each registered command type and the permitted subtypes of a sealed one. In a native image the check reads only what the image registers for reflection: a command type whose fields are not registered is treated as declaring no constraint. Keep a provider there, or register the command types for reflection. `false` runs every command without its constraints checked. |
| `streamrune.security.trust-user-id-header` | `false` | `true` takes the identity from `X-User-Id`: only behind a gateway that authenticates every caller and sets it. |
| `streamrune.web.authorization-exception-mapping.enabled` | `true` | Whether an `AuthorizationException` that no exception handler of the application matches is answered with `403` and the text `Forbidden`. `false` leaves it to the web framework, which answers `500`. See [HTTP status of a denial](advanced/authorization.md#http-status-of-a-denial). |
| `streamrune.metadata.baggage-allowlist` | — | OpenTelemetry baggage keys a request may carry into event metadata; none by default. |

## Event store, projections and subscriptions

| Property | Default | Meaning |
|---|---|---|
| `streamrune.event-store.schema.auto-initialize` | `true` | Whether the framework's Flyway migrations run at startup. |
| `streamrune.read-model.schema.auto-initialize` | — | Whether the default read-model store applies the read-model migration series (`db/readmodel-migration` on `postgres`, `db/sqlite-readmodel-migration` on `sqlite`: `readmodel_checkpoint`, where projections committed with their read models keep their checkpoints) at startup; unset, it follows `streamrune.event-store.schema.auto-initialize`. |
| `streamrune.event-store.statement-timeout` | `30s` | Bound on every statement of the event store, and on the waits of one append before it is sent; an append's transaction is bounded one second above it. `0s` sets none of its own. Ignored on `sqlite`, which has no statement timeout: a value set there logs one WARN at startup. |
| `streamrune.event-store.max-concurrent-appends` | `4` | How many appends may be in flight at once on one event store of this instance; at least `1`, a lower value fails the start. Further appends wait without a connection, at most one `statement-timeout`. Size the connection pool for at least this value plus one (see [Write capacity](production.md#write-capacity-one-global-write-lane)). Ignored on `sqlite`, which runs one write at a time: a value set there logs one WARN at startup. |
| `streamrune.event-store.append-mode` | `single-flight` | How appends reach the database: `single-flight`, or `group-commit`, which commits the appends that queued while the previous batch ran as one transaction. Case does not matter; any other value fails the start. PostgreSQL only: `group-commit` on `sqlite` fails the start. With `group-commit`, `max-concurrent-appends` does not apply and a value you set logs one WARN. When it pays off, what it costs (an unknown outcome covers a whole batch) and why it is not the default: [Group commit](production.md#group-commit-opt-in). |
| `streamrune.polling-interval` | `5s` | Catch-up polling interval of the auto-configured projection subscriptions; at least `1ms`. On `sqlite`, and on `postgres` while `streamrune.subscription.listen-notify.enabled` is `true`, an append wakes them, and the interval is the safety net. |
| `streamrune.polling-jitter` | `1s` | Random jitter added to that interval; `0s` disables it, a positive value below `1ms` fails the start. |
| `streamrune.projections.auto-discovery.enabled` | `true` | Whether the integration builds and starts the runners of the `@ProjectionConfig` projections. |
| `streamrune.projections.<name>.enabled` | `true` | Whether the projection of that name is discovered. |
| `streamrune.projections.<name>.error-strategy` | — | The error strategy of that projection; unset, the one its `@ProjectionConfig` names. |
| `streamrune.projections.<name>.batch-size` | — | The most events that projection is handed at a time, a whole number of at least `1`; unset, the `batchSize` of its `@ProjectionConfig`, and without one `50`, or its fetch size when only that is given and smaller. The batch is the unit of the commit and of `SKIP` and `DLQ`. Above a fetch size that is given too, the start fails, naming the projection and where both are written. Not read for an `INLINE` projection, which has neither size: the start logs one `WARN`. A name no projection has fails startup, see below. See [Batch size and fetch size](concepts.md#batch-size-and-fetch-size). |
| `streamrune.projections.<name>.fetch-size` | — | The most events the runner reads, and holds in memory, at a time while that projection catches up or on a scheduled drain, a whole number of at least `1`; unset, the `fetchSize` of its `@ProjectionConfig`, and without one the larger of `100` and its batch size. |
| `streamrune.projections.<name>.start-at` | — | Where that projection begins when it has never run: `beginning`, the first event, or `head`, only the events appended from then on; in any case. Unset, the `startAt` of its `@ProjectionConfig`, and without one the first event, except that an `EXTERNAL_EFFECT` projection then refuses the start on an event store with history. Another value refuses the start, and so does any value for an `INLINE` projection. Without effect on a projection that has begun. See [Where a saga, a subscription or a projection starts](advanced/start-positions.md). |
| `streamrune.projection-dlq-enabled` | `false` | Whether the backend's projection dead-letter store is created (with a `DataSource`). |
| `streamrune.subscription.health.lag-threshold` | `1000` | Lag, in events, at or above which a running subscription reads `DEGRADED`; at least `1`, a lower value fails the start. |
| `streamrune.subscription.single-active-consumer.enabled` | — | Whether a lease elects one replica per subscription (with a `DataSource`). Unset: on with `streamrune.backend=postgres`, off with `sqlite`, where `true` fails the start (SQLite is single-instance). |
| `streamrune.subscription.single-active-consumer.lease-ttl` | `15s` | How long a lease outlives its last renewal: the bound on when a standby becomes the leader. A leader that vanished inside a batch can hold the projection longer; see [When a projection waits for its checkpoint row](production.md#when-a-projection-waits-for-its-checkpoint-row). |
| `streamrune.subscription.listen-notify.enabled` | `true` | Whether, on `postgres`, the integration's `AppendSignal` bean is a `PostgresAppendSignal`: one `LISTEN` connection per application, from a pool of one connection opened from the `DataSource`'s settings, whose `NOTIFY` wake-ups make the projection runners, the saga subscriptions, the outbox relay and the SSE feed read after an append, within milliseconds when they have been idle for `streamrune.subscription.listen-notify.min-interval`, otherwise once it is over since their last read (measured at the default: median 10–18 ms with appends 2 s apart, 10–126 ms at 50 to 200 appends/s, 99th percentile up to 266 ms); their polling interval stays the safety net. `false` makes the bean `AppendSignal.NOOP`: they read on their interval alone. Set it `false` behind PgBouncer in transaction or statement mode, where `LISTEN` receives nothing (see [Push delivery](production.md#push-delivery-listennotify)). `true` or `false`; any other value fails the start, on `sqlite` too, where the value is otherwise ignored: an append wakes them through the database file's own signal. `false` stops the listening side only: the event store sends its `NOTIFY` after each append either way. An application's own `AppendSignal` bean replaces the integration's whatever the value. |
| `streamrune.subscription.listen-notify.min-interval` | `250ms` | On `postgres` with push on: the shortest time a woken loop (a projection runner, a saga subscription, the outbox relay, the SSE feed) leaves between the end of a read and the next read a `NOTIFY` brings forward. Every notification wakes every waiting loop of the application at once, and each runs its read statements, so this bounds the load of push delivery, at the price of up to this much latency; a notification within the interval is not lost, the loop reads at its end. A loop's polling interval caps it. `0s` or a negative value leaves 10 ms; a number without a unit is refused. See [Push delivery](production.md#push-delivery-listennotify) for its measured cost. |
| `streamrune.event-audit-enabled` | `false` | Whether the event audit store and its query are created (with a `DataSource`). |
| `streamrune.query-cache.enabled` | `false` | Whether the `CachingQueryBus` is created. Quarkus reads it at build time. |

The `<name>` of `streamrune.projections.<name>.batch-size`, `.fetch-size` and `.start-at` is the
`name` of a `@ProjectionConfig` projection of the application. Any other name fails the start with a
message that lists the projections there are; inline and disabled projections count. A projection
that exists only under some profile, or behind a condition, needs its keys in the configuration of
that profile. Quarkus checks `.enabled` and `.error-strategy` too, unless
`quarkus.config.mapping.validate-unknown=false`; Spring Boot and Micronaut ignore these two under
an unknown name.

Write the name as the projection declares it. Spring Boot and Micronaut read some other spellings of
a key too, `batchSize` for `batch-size` for example, and which ones depends on the name; Quarkus
reads the key only as written here, with the name plain or in double quotes. A spelling that is not read fails the start like an unknown
name. Three things are not checked: a key given as an environment variable, whose name cannot be
mapped back; a key in a Spring property source that does not list its keys; and any key while
`streamrune.projections.auto-discovery.enabled` is `false`.

A name with a dot, `orders.v2`, is read as it is on all three, for every one of the five settings.
The framework's own form is read too:

- Spring Boot, in brackets: `streamrune.projections[orders.v2].enabled`, in YAML the key
  `"[orders.v2]"`. Brackets also serve a name with another special character, `[orders/v2]`.
- Quarkus, in double quotes: `streamrune.projections."orders.v2".enabled`, in YAML the key
  `"orders.v2"`.
- Micronaut has no other form; a quoted YAML key `"orders.v2"` is the name as it is.

When both forms are set, the one from the source of higher precedence wins. Two different values of
the same precedence fail the start with a message that names both keys.

Projection indexes are beans, not properties: at startup, before the projection runners start,
each `org.streamrune.core.projection.ProjectionIndex` bean in the context is declared on the
application's `ProjectionRepository` bean — the default store's repository (`JdbcProjectionRepository`
on `postgres`, `SqliteProjectionRepository` on `sqlite`) or one the application defines — which creates the index with its table if it does not exist (see
[Reading read models](concepts.md#reading-read-models-pages-filters-and-indexes)). An index whose
key the repository refuses, an index that cannot be created, or index beans without a repository
bean fail the start.

## Background loops

| Property | Default | Meaning |
|---|---|---|
| `streamrune.background.stop-timeout` | `30s` | How long a stop waits for the work a background loop has in flight: one value for the outbox relay, the dead-letter retry, the saga timeouts, the compensation retry and the four retention sweepers, each of which waits for itself. A shutdown asks them to stop together, so these waits run side by side; a `SagaTimeoutRunner` bean adds its own. At least `1ms`; a shorter, zero or negative value fails the start. A `SagaTimeoutRunner` bean whose builder names a `stopTimeout` keeps it, and any other loop the application builds itself has the one it was built with. Projections have their own: `MultiProjectionRunner.Builder.stopTimeout`. See [Stopping an application](production.md#stopping-an-application). |

## Sagas

| Property | Default | Meaning |
|---|---|---|
| `streamrune.saga.enabled` | `true` | Whether the backend's saga stores are created (with a `DataSource`). |
| `streamrune.saga.forward-fence` | `auto` | The forward fence of the runners that set none: `auto` follows single-active-consumer, `on`, `off`. |
| `streamrune.saga.other-service-types` | — | Saga types another service, or another release during a rollout, drives over the same database; the startup check for sagas of a type no runner drives leaves them alone. None by default. |
| `streamrune.saga.parallelism` | `4` | Saga steps of one saga type in flight at once, 1–64, for the runners that set none. |
| `streamrune.saga.subscriptions.<name>.parallelism` | — | The same for the saga whose subscription has that name; wins over the runner's builder. An unknown name fails startup. |
| `streamrune.saga.compensation-retry-enabled` | `true` | Whether the compensation-retry sweeper re-drives stuck compensations; `false` leaves it sampling the gauges. |
| `streamrune.saga.compensation-retry-interval` | `1m` | How often the sweeper re-drives, and the age an episode reaches before it is re-driven. |
| `streamrune.saga.compensation-retry-give-up-after` | `1h` | How long a saga may stay `COMPENSATING` before the sweeper faults it. |
| `streamrune.saga.dead-letter-retention-max-age` | `7d` | How long saga dead letters are kept; at most the inbox window. |

## Command inbox and dead letters

| Property | Default | Meaning |
|---|---|---|
| `streamrune.inbox.retention-max-age` | `7d` | How long processed command-inbox rows are kept; `0s` or negative keeps them. |
| `streamrune.dead-letter.enabled` | `true` | Whether the retry runner replays dead-lettered commands automatically. |
| `streamrune.dead-letter.max-retries` | `5` | Failed replays of an entry before it is exhausted. A replay ended by an outage, a veto or an open circuit does not count; see [What counts as an attempt](advanced/retry-and-resilience.md#what-counts-as-an-attempt). |
| `streamrune.dead-letter.retry-interval` | `1m` | Interval between two polls of the retry runner, and the delay before the first replay of an entry; the delay doubles with each further one. |
| `streamrune.dead-letter.retention-max-age` | `7d` | How long dead-letter entries are kept; at most the inbox window when a command inbox exists. |
| `streamrune.dead-letter.unkeyed-replay` | `operator-only` | Whether entries of commands without an idempotency key replay automatically (`automatic`) or wait for an operator. |

## Transactional outbox

| Property | Default | Meaning |
|---|---|---|
| `streamrune.outbox.enabled` | `false` | Whether the outbox relay runs. |
| `streamrune.outbox.batch-size` | `100` | Entries the relay claims per batch, at most one per stream. A poll claims the next batch at once while they come back full or deliver entries of streams, whose next entries the following claim finds. |
| `streamrune.outbox.flush-interval` | `5s` | Interval between two polls of the relay (a relay you build with `OutboxPoller.builder()` waits `1s` by default): the wait after a poll that ended on an empty batch, a partial batch of entries without a stream or of entries written since the batch before it, a batch that delivered nothing, claimed again an entry the batch before it failed, or hit a transport or in-flight failure, or its drain budget of ten intervals. A poll that failed waits the relay's backoff instead. On `sqlite`, and on `postgres` while `streamrune.subscription.listen-notify.enabled` is `true`, an append ends the wait after a poll that delivered everything it claimed. |
| `streamrune.outbox.retry-max-attempts` | `10` | Delivery attempts a rejected entry may accrue before it is `FAILED`. |
| `streamrune.outbox.retry-initial-delay` | `1s` | First retry delay; it grows by the multiplier, up to 60s. |
| `streamrune.outbox.retry-backoff-multiplier` | `2.0` | Factor by which the retry delay grows with each attempt. |
| `streamrune.outbox.retention-max-age` | `7d` | How long delivered entries are kept; `0s` or negative keeps them. |
| `streamrune.outbox.skipped-retention-max-age` | `30d` | How long skipped entries are kept; `0s` or negative keeps them. |

## Server-Sent Events

| Property | Default | Meaning |
|---|---|---|
| `streamrune.sse.enabled` | `false` | Whether the Server-Sent Events endpoint and its feed exist. Quarkus reads it at build time. |
| `streamrune.sse.timeout` | `5m` | How long a stream stays open; `0s` or negative sets no timeout. |
| `streamrune.sse.keep-alive-interval` | `30s` | Interval of the keepalive comment frame; `0s` or negative writes none, a positive value below `1ms` fails the start while `streamrune.sse.enabled` is `true`. |
| `streamrune.sse.polling-interval` | `1s` | How often the feed reads the global stream; at least `1ms`. On `sqlite`, and on `postgres` while `streamrune.subscription.listen-notify.enabled` is `true`, an append wakes it, and the interval is the safety net. |

## Metrics and startup

| Property | Default | Meaning |
|---|---|---|
| `streamrune.metrics.enabled` | `true` | Whether the Micrometer `StreamRuneMetrics` bean is created. |
| `streamrune.metrics.prefix` | `streamrune` | The prefix of every meter name. |
| `streamrune.startup-log` | `true` | Whether the integration logs its banner at startup. Its `Locker: <class>` names the `AggregateLocker` bean, which the integration's command bus takes: `LocalStripedLocker`, the default, locks inside one instance only, see [The aggregate lock across replicas](production.md#the-aggregate-lock-across-replicas); `none` without such a bean. A command bus you build yourself has the locker you give it. The line says `several beans, none preferred` when the application declares several and marks none: the integration takes none of them, and only a command bus of the application's own can use one. The integration's command bus, which needs one, refuses that start. Quarkus and Micronaut refuse it without that bus too, so the text appears on Spring Boot only. Its `Projections: <n> active` counts the `@ProjectionConfig` projections the integration runs: not one that `streamrune.projections.<name>.enabled=false` disables, none while `streamrune.projections.auto-discovery.enabled` is `false`, none of a mode whose runner or inline interceptor the application declares itself, and on Micronaut no `CONTINUOUS` or `SCHEDULED` one while the runner lifecycle is [switched off](../../streamrune-integration/streamrune-micronaut/README.md#lifecycle). The line counts an `INLINE` projection registered on the integration's interceptor, also where the application builds its own command bus, which runs it only with that interceptor. |
| `streamrune.jvm.allow-graal-jit` | `false` | `true` starts on a JVM the startup check refuses (one that runs the Graal JIT, or a GraalVM runtime whose options the check cannot read), with an `ERROR` line; see [Supported JVMs](production.md#supported-jvms). |

## Tracing

The switches of the spans StreamRune starts. They take effect when the application has
OpenTelemetry: an `OpenTelemetry` bean, or else a registered global OpenTelemetry, such as the
OpenTelemetry Java agent's. Without it nothing is traced and the switches do nothing. An SDK that
is present but switched off counts as no OpenTelemetry when one of its own settings says so:
`otel.sdk.disabled=true` on every integration, `management.opentelemetry.enabled=false` on Spring Boot,
`quarkus.otel.enabled=false`, `quarkus.otel.sdk.disabled=true` or
`quarkus.otel.traces.enabled=false` on Quarkus. Any other SDK makes StreamRune start spans and
write their span context into events and outbox rows: one whose sampler drops every trace, and
one without an exporter whose tracer provider still has a span processor, such as Spring Boot's
own SDK with `management.tracing.export.enabled=false`. An SDK whose tracer provider has no span
processor at all hands out no-op spans from OpenTelemetry SDK 1.67 on, so no span context is
written: on that SDK, `otel.traces.exporter=none` gives Micronaut no span processor unless the
application defines a `SpanProcessor` bean, and gives the OpenTelemetry Java agent none only when
`otel.javaagent.add-thread-details=false` is set as well (the agent otherwise keeps its
thread-details span processor); `otel.traces.exporter=noop` (SDK 1.69 or newer) keeps one that
exports nothing. `streamrune.tracing.enabled=false` is the switch that stops it whatever the SDK.
See [Tracing](production.md#tracing).

| Property | Default | Meaning |
|---|---|---|
| `streamrune.tracing.enabled` | `true` | Master switch: `false` starts no StreamRune span at all. |
| `streamrune.tracing.command.enabled` | `true` | Whether the `command/{CommandType}` spans are started. |
| `streamrune.tracing.subscription.enabled` | `true` | Whether the `subscription/{name}/deliver` spans are started. |
| `streamrune.tracing.projection.enabled` | `true` | Whether the `projection/{name}/process` spans are started. |
| `streamrune.tracing.event-store.enabled` | `true` | Whether the `eventstore/…` spans, snapshots included, are started. |
| `streamrune.tracing.lock.enabled` | `true` | Whether the `lock/acquire` spans are started. |
| `streamrune.tracing.outbox.enabled` | `true` | Whether the `outbox/relay` and `outbox/publish` spans are started. |
| `streamrune.tracing.saga.enabled` | `true` | Whether the `saga/{SagaType}/…` spans are started. |

## GDPR and encryption

| Property | Default | Meaning |
|---|---|---|
| `streamrune.gdpr.snapshot-purge` | `required` | `required`: the forget service needs a `SnapshotPurger` bean; `none`: no snapshot was ever stored. |
| `streamrune.crypto.cache.enabled` | `true` | Whether decrypted values are cached (`CachedCryptoEngine`); `false` also turns the AWS KMS data-key cache off. |
| `streamrune.crypto.cache.maximum-size` | `10000` | Decrypted entries the cache holds. |
| `streamrune.crypto.cache.expire-after-write` | `5m` | How long a cached entry lives after it was written. |
| `streamrune.crypto.cache.expire-after-access` | — | How long a cached entry lives after its last access; unset, entries expire by write age only. |
| `streamrune.crypto.filesystem.enabled` | `false` | Whether the file-system key engine is active. |
| `streamrune.crypto.filesystem.key-directory` | `/var/lib/streamrune/keys` | Directory of the file-system engine's keys. |
| `streamrune.crypto.filesystem.require-existing-store` | `false` | Whether the application starts only when the key directory holds a key store. On, a missing or empty directory, such as the mount point of a volume that is away, refuses the start. For a new store, create the directory with the subdirectory `00` in it, or switch the setting on once the first key is stored. |
| `streamrune.crypto.postgres.enabled` | `false` | Whether the PostgreSQL key engine is active; needs `streamrune.backend=postgres`. |
| `streamrune.crypto.sqlite.enabled` | `false` | Whether the SQLite key engine is active; needs `streamrune.backend=sqlite` and `org.streamrune:streamrune-sqlite-crypto`. Keys live in the default key table of the SQLite database. |
| `streamrune.crypto.postgres.table-name` | `encryption_keys` | Table of the PostgreSQL engine's keys. |
| `streamrune.crypto.vault.enabled` | `false` | Whether the Vault transit engine is active. |
| `streamrune.crypto.vault.address` | `http://localhost:8200` | Address of the Vault server. |
| `streamrune.crypto.vault.token` | — | Vault token; required when the engine is active. |
| `streamrune.crypto.vault.engine-mount` | `transit` | Mount path of Vault's transit engine. |
| `streamrune.crypto.aws.enabled` | `false` | Whether the AWS KMS engine is active. |
| `streamrune.crypto.aws.region` | — | AWS region; required when the engine is active. |
| `streamrune.crypto.aws.kms-key-id` | — | KMS key id or ARN; required when the engine is active. |
| `streamrune.crypto.aws.data-key-cache.maximum-size` | `1000` | Plaintext data keys cached per map; `0` turns the cache off. |
| `streamrune.crypto.aws.data-key-cache.expire-after-write` | `5m` | How long a cached data key lives after it was stored. |
