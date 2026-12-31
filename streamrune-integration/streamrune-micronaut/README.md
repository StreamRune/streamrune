# StreamRune Micronaut

Micronaut integration for StreamRune using DI and `ApplicationEventListener`.

## Overview

Inject `CommandBus` (`org.streamrune.core.CommandBus`) via constructor injection and use Micronaut's
context lifecycle for startup and shutdown. The module produces a `VirtualThreadCommandBus`, which
implements `CommandBus`. There is no injectable `StreamRune` bean — the `StreamRune` facade is the
programmatic bootstrap API only.

Each decider reaches the command bus as a `DeciderRegistration` bean, and an application with
deciders declares an `EventTypeRegistry` bean that names every event they return and every
snapshot state: the command bus stores each event under the name the registry gives its class, and
the event store reads the name back through the same bean. An application that declares a
`DeciderRegistration` bean and no `EventTypeRegistry` bean does not start: the message names the
missing bean.

Commands need no registry: the command bus stores each command — in the command inbox, the
dead-letter queue and the audit log — under its simple class name, derived from the
`DeciderRegistration` beans. To choose names yourself, declare one `@Singleton` `CommandNames` bean
(or one explicit `CommandTypeRegistry` bean instead); the module gives it to the command bus, and
the dead-letter retry runner reads with the same names. `StreamRuneCommandNamesValidator` checks
every `VirtualThreadCommandBus` bean, qualified or not, and refuses the start for two such beans,
one of each, a bean that a bus the application defines itself was not built with, a bus built with
another instance of the bean (the check compares by instance: a `@Bean` without a scope, or a copy
a `@Factory` gets by calling its own `@Bean` method — take the bean as a parameter instead), and two buses that name one command differently or
give one name to two classes. See
[Event, command and saga names](../../docs/guide/advanced/type-names.md).

```java
@Factory
public class OrderBeans {
    @Singleton
    EventTypeRegistry eventTypeRegistry() {
        return SimpleEventTypeRegistry.builder()
            .registerSealed(OrderEvent.class)               // every OrderEvent record, by simple name
            .registerState("OrderState", OrderState.class)  // snapshots
            .build();
    }
}
```

```java
@Singleton
public class OrderService {
    private final CommandBus commandBus;

    public OrderService(CommandBus commandBus) {
        this.commandBus = commandBus;
    }

    public void placeOrder(PlaceOrderCommand cmd) {
        commandBus.execute(cmd);
    }
}
```

## Installation

```groovy
// build.gradle
implementation("org.streamrune:streamrune-micronaut:1.1.0")
```

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-micronaut:1.1.0")
```

> A release resolves from `https://maven.streamrune.com`: see
> [Add StreamRune](../../docs/guide/getting-started.md#add-streamrune). The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../../README.md#preview-builds). The [CHANGELOG](../../CHANGELOG.md) says what
> each release contains.

## Configuration

Every key and its default are in the [configuration reference](../../docs/guide/configuration.md);
the ones most applications set:

```yaml
streamrune:
  # the storage backend every store is built on: postgres or sqlite (streamrune.backend)
  backend: postgres
  snapshot-every-n-events: 100
  retry-max-attempts: 3
  lock-timeout: 5s
  stripe-count: 1024
  event-store:
    # bound on every event-store statement, per transaction or statement (never on the pooled
    # session); 0s sets none
    statement-timeout: 30s
    # appends in flight at once on one event store (PostgreSQL only); the pool should have at least
    # this value plus one connections
    max-concurrent-appends: 4
    # how appends reach the database: single-flight (default), or group-commit, which commits the
    # appends that queue while a batch runs as one transaction (PostgreSQL only; SQLite refuses it)
    append-mode: single-flight
  read-model:
    schema:
      # the default read-model store's migration series; unset, it follows
      # event-store.schema.auto-initialize
      # auto-initialize:
```

The event store borrows its connections from your `DataSource` bean as given and builds no pool of
its own; size the datasource pool for everything StreamRune runs.

**More than one replica: a database-wide aggregate lock.** The module's `AggregateLocker` is the
in-process `LocalStripedLocker`, which serializes one aggregate's commands within one replica only.
On more than one replica declare `PgAdvisoryLocker.withDedicatedPool(...)` as the `AggregateLocker`
bean; the module's locker is `@Requires(missingBeans = AggregateLocker.class)` and steps aside:

```java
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

A command holds its lock connection for its whole run and borrows a second one from the
datasource pool for its load and its append, so size the lock pool for the commands one replica runs
at once and the datasource pool for the load and the append alone; the two pools of every replica
together stay below PostgreSQL's `max_connections` (see
[the aggregate lock across replicas](../../docs/guide/production.md#the-aggregate-lock-across-replicas)).

`streamrune.security.trust-user-id-header` (default `false`) selects where the request identity
comes from — see [Request identity](#request-identity).

**Push delivery on PostgreSQL.** The `AppendSignal` bean listens for the event store's `NOTIFY` on
one more connection per instance, the one connection of a pool opened from the `DataSource`'s
settings when the runners start, and wakes the projection runners, the saga subscriptions, the
outbox relay and the SSE feed with it; `streamrune.polling-interval` stays the safety net. A woken
loop reads again no sooner than `streamrune.subscription.listen-notify.min-interval` (default
`250ms`) after its last read, which bounds the load of the wake-ups. An application with nothing
that waits on the bean opens no such connection. The session is named `streamrune-events-listen`,
after your application name when you set one (cut to fit PostgreSQL's 63 bytes), unless the
connection comes from a `DataSource` that does not hand out the driver's own connections.
`streamrune.subscription.listen-notify.enabled=false` turns it off, as behind a transaction-pooling
proxy (see [Push delivery](../../docs/guide/production.md#push-delivery-listennotify)).

## Key Components

| Component | Description |
|---|---|
| `StreamRuneMicronautModule` | Factory producing framework default beans (`@Requires(missingBeans = ...)` — application beans of the same type always win) |
| `StreamRuneMicronautProperties` | `@ConfigurationProperties` record bound from `streamrune.*` |
| `StreamRuneContextFilter` | HTTP filter that builds the request context — `X-Trace-Id` / `X-Correlation-Id` (generated when missing), and the user id and `X-User-Role` (baggage `role`, trusted-gateway mode only) as `RequestIdentityPolicy` allows (see [Request identity](#request-identity)) — and binds `StreamRuneContext.CURRENT` around the request; answers `400` to an id the request edge refuses |
| `StreamRuneRequestIdentityValidator` | Startup listener: logs the request-identity mode once and refuses startup when a command bus authorizes against the request identity but requests can have no identity |
| `ProjectionIndexDeclarer` (`@Internal`) | Startup listener: declares every `ProjectionIndex` bean on the application's `ProjectionRepository` bean (the default read-model store's repository or its own) before the projection runners start; a refused key or a failed creation fails startup |
| `StreamRuneAuthorizationValidator` | Startup listener: refuses startup when a command bus registers `@RequireRole`/`@RequirePermission` commands without an `AnnotationAuthorizationInterceptor` in its chain |
| `CommandValidationStartupCheck` | Startup listener: refuses startup when a command bus validates through Micronaut's validator and registers a command whose Jakarta constraints that validator would not check: no bean introspection, a constraint or cascade on a type argument, or one inherited from an interface, compiled without `micronaut-validation-processor`, or a constrained field the introspection exposes as no property |
| `StreamRuneContextHelper` | The request context of the request the calling thread serves, where `StreamRuneContext.CURRENT` is not bound: the context the filter stored on the current request, and otherwise a ThreadLocal mirror kept in sync by Micronaut's `PropagatedContext` (see [Context Propagation](#context-propagation)) |
| `UnboundRequestContextQueryBus` (`streamrune-runtime`) | The `QueryBus` bean's outer layer: a query dispatched where `StreamRuneContext.CURRENT` is not bound runs under the request's context (see [Context Propagation](#context-propagation)) |
| `StreamRuneLifecycle` | Starts `MultiProjectionRunner`, `ScheduledProjectionRunner`, `OutboxPoller`, the outbox, inbox, saga dead-letter and command dead-letter retention sweepers, and `DeadLetterRetryRunner` on context startup and closes them on `ShutdownEvent`, after the application's listeners |
| `SseEventFeedLifecycle` | With `streamrune.sse.enabled=true`: starts the `SseEventFeed` that publishes stored events to the SSE endpoint on `StartupEvent` and stops it when the context closes; independent of `streamrune.runner-lifecycle-enabled` |

## Lifecycle

Background runners auto-start on `StartupEvent` and close on `ShutdownEvent` via
`StreamRuneLifecycle`. Opt out with:

```yaml
streamrune:
  runner-lifecycle-enabled: false
```

The startup line's `Projections: <n> active` then counts no `CONTINUOUS` or `SCHEDULED` projection.
You start the runners yourself; those the framework made are still closed on `ShutdownEvent`, after
your listeners, and their leases are given back.

**Stop what you start.** A subscription, a `SagaTimeoutRunner` or a runner your application builds
is yours: the integration does not stop it. Close it from an
`ApplicationEventListener<ShutdownEvent>`. The context publishes `ShutdownEvent` before it destroys
any bean. The framework stops its sweepers, its runners, the subscription leadership and the command
bus from a listener of the same event at `Ordered.LOWEST_PRECEDENCE`, after yours, also after one
that states no order. So when your listener runs, a saga's subscription, or any subscription built
with the leadership, still holds its lease and can still dispatch commands until its last batch
ends. Every connection pool is still open too, whichever bean closes it, so each lease is given back
and another replica takes over at its next attempt. Do not give a listener that closes subscriptions
`Ordered.LOWEST_PRECEDENCE`: its place next to the framework's is then undefined. A
`SagaTimeoutRunner` follows the lease of its saga's subscription: close it first, in the same
listener. A timeout runner closed while the subscription still leads logs a `WARN` naming the saga
type; during a shutdown that line is expected.

Here the application declares the timeout runner and the subscription as beans, and starts both
itself:

```java
@Context
class OrderSagaShutdown implements ApplicationEventListener<ShutdownEvent> {

  private static final Logger LOG = LoggerFactory.getLogger(OrderSagaShutdown.class);

  private final SagaTimeoutRunner<OrderState> timeouts;
  private final PollingEventSubscription subscription;

  OrderSagaShutdown(SagaTimeoutRunner<OrderState> timeouts, PollingEventSubscription subscription) {
    this.timeouts = timeouts;
    this.subscription = subscription;
  }

  @Override
  public void onApplicationEvent(ShutdownEvent event) {
    close("order saga timeout runner", timeouts);
    close("order saga subscription", subscription);
  }

  // Nothing may leave the listener: the framework's own, which comes later, would not be called.
  private static void close(String name, AutoCloseable component) {
    try {
      component.close();
    } catch (Exception e) {
      LOG.warn("Failed to close the {}", name, e);
    }
  }
}
```

Catch what your closes throw. An exception that leaves a `ShutdownEvent` listener ends the
notification, so the framework's listener is not called, and leases can stay until their TTL. On
Micronaut 5.2 it also ends the context's stop before any bean is destroyed. Make the listener a
`@Context` bean too. Micronaut otherwise creates it only when it publishes `ShutdownEvent`, so a
constructor argument that no bean provides shows up only then, and fails the same way; a `@Context`
bean fails the start instead.

The framework's runners are still running while your listener runs: the outbox poller still
publishes, and the projection runners still read and write. Do not close there what they use, such as
the `OutboxPublisher`'s client, a `DataSource` or the client of a crypto engine. The framework's
compensation-retry sweepers stop later too, after your subscription. A sweeper that is working
through a batch when your subscription gives up the lease goes on with that batch without it until
the framework closes the sweeper, while another replica may already hold the lease. The idempotency
keys the two share and the saga's terminal compare-and-swap make that safe.

Do not leave your own components to a `@PreDestroy` method or to
`@Bean(preDestroy = "close")`. Both run after the leadership and the
command bus are closed: until then your subscription goes on without its lease, while another
replica may already hold it, and the commands it dispatches are refused. The connection pool may be
closed by then too: Micronaut's JDBC module closes its pools in the bean that made them, which no
other bean requires, so it can be destroyed first. Do not leave them to a JVM shutdown hook either:
`Micronaut.run` stops the context from a shutdown hook of its own, and the JVM runs hooks at the
same time, in no order. A refused start publishes no `ShutdownEvent` (below).

**A refused start.** Some startup checks run after the runners started: the saga parallelism check,
at `Ordered.LOWEST_PRECEDENCE`, and a `StartupEvent` listener of your own ordered after the
framework's lifecycles (`getOrder()` above 1100) that throws. Micronaut then leaves the context neither
running nor stoppable: `ApplicationContext.stop()` and `close()` on a context that is not running
publish no `ShutdownEvent` and destroy no bean, so no `@PreDestroy` method runs and the runners
started before the refusal keep running. `Micronaut.run` exits the process on a failed start, so a
deployed application is not affected. A JVM that lives on is: a test with the `test` environment
active, where `Micronaut.run` throws `ApplicationStartupException` instead of exiting, or a test
that calls `ApplicationContext.run` and expects the start to fail. Run such a test in a JVM of its
own (`forkEvery = 1` on its Gradle test task, or a test task of its own), so the threads left
running end with it.

**Projection runner ownership.** The framework starts and stops only the projection runner it
auto-assembles from your `@ProjectionConfig` beans, and only while
`streamrune.projections.auto-discovery.enabled` is `true` (the default). A
`MultiProjectionRunner`/`ScheduledProjectionRunner` bean you define yourself is never started or
stopped by the framework — you own its lifecycle. To supply and fully manage your own runner, set
`streamrune.projections.auto-discovery.enabled=false`; the framework then assembles and starts
nothing. This contract is identical across the Spring, Quarkus, and Micronaut integrations.
With auto-discovery on, your `@ProjectionConfig` declarations are still routed to read-model
stores to place their `ProjectionIndex` beans, even when you own the runner: a declaration the
routing would refuse fails the start.

**Projections and the query cache.** A projection that declares
`@ProjectionConfig(invalidatesQueryCache = true)` notifies the `CacheInvalidator` bean after each
committed batch, so with `streamrune.query-cache.enabled=true` the
cached answers its events invalidate are evicted on the application instance that processed the
batch; other instances serve theirs until the TTL. Without a `CacheInvalidator` bean it runs without
eviction and the start logs one `INFO` line. See
[Query cache](../../docs/guide/advanced/query-cache.md#framework-integration).

**Where each projection checkpoints.** With a `DataSource` bean the module defines the default
read-model store, a `PostgresReadModelStore` named `postgres` (a `ReadModelStore` bean
`@Named("streamRuneDefaultReadModelStore")`): read models in `<name>_view` tables, their checkpoints beside them in
`readmodel_checkpoint`. The injectable `ProjectionRepository` bean is that store's repository. Each
discovered projection is routed on its own: a projection that names a store
(`@ProjectionConfig(readModelStore = "postgres")`, or `ReadModelStore.DEFAULT`, the alias of
the default store) or writes to its repository (a `BaseProjection`
over the injected `ProjectionRepository`) goes to that store, so a `TRANSACTIONAL_LOCAL`
projection's read-model writes and its checkpoint commit in one transaction. An
`AT_LEAST_ONCE_IDEMPOTENT` projection that matches no store checkpoints in the event store's
`subscription_checkpoint` table (the `CheckpointTarget` bean `@Named("streamRuneSubscriptionCheckpoint")`;
with an `OffsetStore` of your own that is not a `PostgresOffsetStore` it saves into that store,
unfenced, which routing refuses while leadership is on). Creating the store applies the read-model
migration series (`db/readmodel-migration`) when `streamrune.read-model.schema.auto-initialize` is
on; unset, it follows `streamrune.event-store.schema.auto-initialize`. The store is created while
the context starts: `StreamRuneLifecycle` resolves the framework's runners on `StartupEvent`, and
their routes collect the stores.

**Several read-model stores.** Every `ReadModelStore` bean you define is a routing target beside
the default store, named by its `name()`. The default store is replaced only by name: a
`ReadModelStore` bean whose `name()` is `postgres` takes its place, and the default store is then
never created, so its database is never touched; a store of any other name is added beside it. The
`ProjectionRepository` bean is the repository of the store named `postgres` — the default one, or
yours — and another store's repository is reached through its `ReadModelStore` bean. Two stores
with the same name, or over the same repository (equal `writeTargetIdentity()`), fail the start
when the stores are collected. Each `ProjectionIndex` bean is declared on the store its projection
is routed to; an index for a projection routed to no store (the subscription checkpoint, an
`INLINE` projection, or none registered) goes to the `ProjectionRepository` bean. The module
collects store beans with `getBeansOfType`, so a store registered as a singleton before the context
starts (`ApplicationContext.builder().singletons(...)`) counts too. The default store's bean is a
placeholder that creates the Postgres store behind it when the stores are selected (or when a part
of the bean is used first), so even a context started with `eagerInitSingletons(true)` never creates
a replaced default store, and a kept one is migrated and validated at startup as in Spring and
Quarkus.

**An `INLINE` projection must not need the command bus when it is created.** The command bus is
built from the `INLINE` projection beans, so an `INLINE` projection that injects `CommandBus`,
directly or through another bean, can be created neither before nor after it, and the start is
refused, naming the projection. Inject `Provider<CommandBus>` (or `BeanProvider<CommandBus>`) and
resolve the bus when the projection dispatches a command. A `CONTINUOUS` or `SCHEDULED` projection
whose bean type shows its `@ProjectionConfig` is not created while the bus is built, so it may
inject the bus.

## Transactional outbox

Declare an `OutboxEventMapper` bean and an `OutboxStore` bean built from the module's
`BackendStores` bean:

```java
@Factory
class OutboxBeans {
  @Singleton
  OutboxStore outboxStore(BackendStores stores) {
    return stores.outboxStore(
        new OutboxOptions(OutboxOptions.DEFAULT_CLAIM_LEASE, OutboxOrderingMode.STRICT_PER_AGGREGATE));
  }
}
```

Every framework consumer (the event store, `OutboxPoller`, `OutboxRetentionSweeper`,
`OutboxFailedReplayer`) injects the `OutboxStore` interface. The event store writes the outbox
entries inside the append transaction, which only the backend's own store can do, so startup fails
when the mapper is paired with an `OutboxStore` of another type, with a message ending in `build it
from this backend's BackendStores`; supply your own `EventStoreFactory` for such a store. With
`streamrune.outbox.enabled=true` the relay and the retention sweeper start too, and startup fails
when no `OutboxStore` bean exists, or when neither an `OutboxPublisher` bean
(`streamrune-kafka-outbox`, `streamrune-rabbitmq-outbox` or an `HttpOutboxPublisher`) nor your own
`OutboxPoller` bean exists.

## Server-Sent Events

With `streamrune.sse.enabled=true` the integration serves
`GET /api/sse/{aggregateType}/{aggregateId}` — the live events of one stream, the registered
aggregate type plus its id as two path segments; an invalid part answers `400`.

- **What it emits** — one frame per domain event of that stream: `id` is the global offset, `data`
  the decrypted event as JSON (the event types must be serializable by the application's JSON
  mapper — with Micronaut Serialization, `@Serdeable`). An event the mapper cannot write ends every
  stream it was published to, other streams go on, and a WARN names the stream, the global
  offset, the event type and the exception class, never the event or the exception's message (the
  same for an `AssertionError`; any other `Error` ends the stream too, and its message and causes
  can be logged). A client that reconnects gets the
  events stored from then on, so its stream ends again at the next event that cannot be written. A
  `Serializer` runs with the context of the request that opened the stream; an application's
  `MessageBodyWriter` is not asked for the event. `: keepalive` comment frames are written
  every `streamrune.sse.keep-alive-interval` (default `30s`), and the server completes a stream
  after `streamrune.sse.timeout` (default `5m`); an `EventSource` reconnects on its own.
- **Opening frame** — as soon as the client is subscribed the endpoint writes one `: keepalive`
  comment frame, whatever the keepalive interval, and with it the status line and the headers: the
  stream is open at once (an `EventSource` fires `onopen`), not with the first event. Nothing of
  the response is written before the client is subscribed, so a client that has received the first
  bytes receives every event of the stream stored from then on, while it stays connected.
- **Who feeds it** — the integration. It runs one `SseEventFeed` per application instance: a
  polling subscription that starts at the head of the global stream when the application starts
  and publishes every event stored from then on to the clients of the event's own stream, every
  `streamrune.sse.polling-interval` (default `1s`, at least `1ms`), or at once when an append
  wakes it: on PostgreSQL through the event store's `NOTIFY` (unless
  `streamrune.subscription.listen-notify.enabled=false`), on SQLite through the database file's
  signal. No stored offset, no replay of history. The feed reads events only while a client is
  subscribed to this instance. With none, a poll, woken or not, is one read of the head of the
  global stream (`SELECT max(global_offset)` on PostgreSQL): no event is read or decrypted. With at least one, on any stream, the instance reads and decrypts
  every event of the global stream. A client that connects to an idle feed misses nothing: every
  event stored after its opening frame reaches it. Do not call `SseEventPublisher.publish`
  yourself for this endpoint — every frame would be written twice. To run a feed of your own,
  declare an `SseEventFeed` bean: it replaces the integration's, and you start and stop it.
- **Authorization** — every stream is denied (`403`) until you provide an `SseAuthorizer` bean:
  `boolean isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId)`. `caller` is
  the request context `StreamRuneContextFilter` built for the request, the one a command from that
  request authorizes against: `caller.userId()` is the caller (`null` when unauthenticated) and
  `caller.authority()` the roles and permissions your `UserRoleResolver` resolved for that user at
  the request edge, so a rule by role needs no request-scoped state of the web framework.
  `caller.authority()` is `null` when nothing was captured — an unauthenticated caller, no
  `UserRoleResolver`, a resolver that does not declare `requiresRequestContext()` (a lookup by
  user id: ask it yourself, `resolver.resolve(caller.userId())`), or a resolver that threw at the
  request edge (asked again it throws again, and the request ends without a stream). `null` means
  the roles are unknown, never "no roles": a rule that reads a role refuses on `null` first,
  whether the role would admit or refuse. Decide by `caller.userId()` and `caller.authority()`
  only: both are established at the request edge. In `caller.baggage()` the `role` entry is the
  forwarded `X-User-Role` header in trusted-gateway mode and absent in every other mode; every
  other entry is the client's own W3C `baggage` header in every identity mode and must not carry
  an access decision. A request that
  carries no request context (the filter replaced by one that stores none) or one that names
  another user than the `RequestIdentityPolicy` resolves is answered `403` and the authorizer is
  not called; the log says which.
  The authorizer is asked once, when the stream opens: a caller whose access ends afterwards keeps
  reading until the stream ends, so `streamrune.sse.timeout` (default `5m`) is also the bound on
  that. Keep it finite where access can change.

  ```java
  @Singleton
  SseAuthorizer sseAuthorizer() {
    return (caller, streamId) -> {
      UserId user = caller.userId();
      if (user == null) {
        return false;
      }
      UserAuthority authority = caller.authority();
      if (authority == null) {
        return false; // roles unknown: refuse before any role is read
      }
      if (authority.hasRole("SUPPORT")) {
        return true;
      }
      return streamId.aggregateType().value().equals("customer")
          && streamId.aggregateId().value().equals(user.value());
    };
  }
  ```
- **Threads** — the controller declares no executor: it calls the `SseAuthorizer` on the thread the
  request filter chain leaves the request on. `StreamRuneContextFilter` runs on the blocking
  executor and proceeds synchronously, so with it the authorizer runs there, inside the filter's
  request context, and may read a database. If you replace that filter, run yours on the blocking
  executor too (`@ExecuteOn(TaskExecutors.BLOCKING)`), or the authorizer runs on a Netty event
  loop — and store the request context yourself, as the request attribute
  `StreamRuneContextFilter.CONTEXT_ATTRIBUTE`, with the user id the `RequestIdentityPolicy` bean
  resolves: that attribute is where the endpoint reads the caller it hands to the authorizer. A
  filter you add behind the framework's that runs on another executor (its own `@ExecuteOn`) can
  take the controller and the authorizer to that executor's thread, where
  `StreamRuneContext.CURRENT` is not bound; whether a given request goes on there or on the
  framework filter's thread depends on timing inside Micronaut. The `caller` the authorizer is
  handed is the same on either thread; an authorizer behind such a filter must not read
  `StreamRuneContext.CURRENT` itself.
- **Delivery guarantee** — live, best-effort, at-most-once. A frame reaches a client only while it
  is connected; nothing is redelivered, and `Last-Event-ID` is not honoured. Events stored before a
  client connected, while it was reconnecting, or while the instance was down are not sent to it.
  One exception: an event of its stream stored in the polling interval or so before the client
  subscribed, which the feed had not passed yet, can still arrive.
  Read the current state from a query after every (re)connect, and use a projection for anything
  that must see every event.
- **Lifecycle** — the feed starts on the startup event and stops when the application context
  closes, which also completes every open stream and releases what it holds. The embedded server
  stops before that, so a connected client sees the server close its connection, not a completed
  stream; an `EventSource` reconnects either way.
- **Health** — the feed is the `sse-event-feed` component of the health indicator: `DOWN` when its
  polling thread has died, `DEGRADED` while its reads fail and are retried. A polling thread dies
  only of a JVM `Error`, and nothing restarts it: the indicator stays `DOWN` until the application
  restarts or calls `start()` on the `SseEventFeed` bean, which begins again at the head of the
  stream.

## Request identity

`StreamRuneContextFilter` binds `RequestContext.userId` — the user every
`CommandAuthorizationPolicy`, `@RequireRole`/`@RequirePermission` and
`Authorization.requireOwner(...)` check trusts, and the user the audit records — and the SSE
endpoint hands that request context to your `SseAuthorizer`. Both resolve the user through one
`RequestIdentityPolicy` bean (the same rule as the Spring and Quarkus integrations), which fails
closed:

| Your setup | Identity | `X-User-Id` header | `X-User-Role` header |
|---|---|---|---|
| Micronaut Security present and enabled (or your own `AuthenticatedUserResolver` bean) | the authenticated principal (`SecurityService`); `null` when unauthenticated | ignored (a header naming another user is logged) | ignored |
| `streamrune.security.trust-user-id-header=true` | the `X-User-Id` header | the identity | baggage `role` |
| neither | none — every request is anonymous | ignored | ignored |

`X-User-Role` is read only in the trusted-gateway mode, where it becomes baggage `role` — recorded
in every event's metadata, so the gateway must forward the caller's role or strip the header. In
the other modes it is ignored and there is no `role` (an authenticated principal's roles are the
captured authority, not baggage), and a W3C `baggage: role=` entry never reaches the key.

`X-Correlation-Id`, `X-Trace-Id` and the allow-listed baggage are caller-supplied in every mode,
the trusted-gateway mode included; nothing may be addressed, authorized or deduplicated by them.
A correlation id is kept exactly as sent, with one exception: the `streamrune:` prefix is reserved
for the correlation ids the framework binds itself. `StreamRuneContextFilter`
answers a correlation id with that prefix, and a correlation id, trace id or user id that is longer
than 255 characters or holds a control character, with status `400 Bad Request`, content type
`text/plain;charset=UTF-8` and the body `The request's correlation id, trace id or user id is not
acceptable` — the answer of the Spring and Quarkus filters, byte for byte. The controller does not
run. Of an `X-Correlation-Id` or `X-Trace-Id` header sent more than once the first
value is the header, as on the other two integrations; a blank first value counts as an absent
header. An authenticated principal the request edge refuses is logged at `WARN` once
per reason (its length, a control character). See
[What a client controls in event metadata](../../docs/guide/production.md#what-a-client-controls-in-event-metadata).

Micronaut Security with `micronaut.security.enabled=false` counts as absent: its beans are not
created, so there is no authenticated principal to resolve.

```yaml
streamrune:
  security:
    # Trusted-gateway mode. Only when a gateway in front of this service authenticates every
    # caller, overwrites X-User-Id with the authenticated id and strips any client-supplied value
    # (and owns X-User-Role the same way), and the service is reachable only through it —
    # otherwise any client can act as any user.
    trust-user-id-header: true
```

`StreamRuneRequestIdentityValidator` logs the mode once at startup (`Request identity: …`, WARN for
the trusted gateway). Startup **fails** when a command bus runs an identity-consuming
authorization interceptor — `AuthorizationCommandInterceptor` (produced for a
`CommandAuthorizationPolicy` bean) or `AnnotationAuthorizationInterceptor` (produced for a
`UserRoleResolver` bean), or either one in the chain of a `VirtualThreadCommandBus` you build
yourself — and the mode is anonymous: add Micronaut Security (or an
`AuthenticatedUserResolver` bean), or set the trusted-gateway flag. The check runs on the
context-level `StartupEvent`, before any background runner starts. It applies wherever
`StreamRuneContextFilter` is a bean, and this module brings the Netty HTTP server, so that is every
application that has not replaced the filter — including a context started without the embedded
server. See
[Authorization](../../docs/guide/advanced/authorization.md#where-the-identity-comes-from-security).

Only allowlisted OpenTelemetry baggage keys (`streamrune.metadata.baggage-allowlist`; none by
default) reach the context, because baggage is written into every event's metadata.

### Denied requests

An `AuthorizationException` that no exception handler of your application matches is answered with
`403 Forbidden`, content type `text/plain;charset=UTF-8` and the body `Forbidden`; the message of the
exception is logged at `DEBUG` and is not in the response. Your own `ExceptionHandler` bean or
`@Error(exception = ...)` method answers instead, for the exception or for a supertype such as
`DomainException` or `RuntimeException`. An `ErrorResponseProcessor` or an `@Error(status = ...)`
method does not see the denial.
`streamrune.web.authorization-exception-mapping.enabled=false` turns the answer off. See
[HTTP status of a denial](../../docs/guide/advanced/authorization.md#http-status-of-a-denial).

## Context Propagation

`StreamRuneContextFilter` runs on the blocking executor, builds the request context, stores it on
the request (the attribute `StreamRuneContextFilter.CONTEXT_ATTRIBUTE`) and binds
`StreamRuneContext.CURRENT` around the rest of the filter chain on its own thread. Whether the
route runs inside that binding depends on Micronaut:

| Route | `micronaut.server.netty.server-type: streamed` (the default) | `full_content` |
|---|---|---|
| plain controller, request without a body or with a body that arrives with the request head | filter's thread, `CURRENT` bound | filter's thread, `CURRENT` bound |
| plain controller, body that arrives after the request head (a slow or chunked client, a body larger than one socket read) | Netty event loop, `CURRENT` **not** bound | filter's thread, `CURRENT` bound |
| controller annotated `@ExecuteOn(...)` | that executor's thread, `CURRENT` **not** bound | that executor's thread, `CURRENT` **not** bound |

The framework's own readers of the caller cover every row, under either server type:

- **Commands.** The `VirtualThreadCommandBus` the module builds has `StreamRuneContextHelper::get`
  as its unbound-request-context source (`VirtualThreadCommandBus.Builder#unboundRequestContext`):
  a command dispatched where `CURRENT` is not bound — `execute`, `execute` with an idempotency key,
  and `executeAsync` at submission — runs under the context the filter stored on the request. The
  authorization interceptors, the command audit and the events' metadata see the request's caller,
  exactly as on the filter's thread.
- **Queries.** The `QueryBus` bean is an `UnboundRequestContextQueryBus` over the composed chain:
  the query audit and the handler (`Authorization.currentUserId()`, `requireOwner`) see the
  caller.
- **Saga replays.** `SagaDeadLetterReplayer` (`replay`, `resumeFaulted`, `compensateFaulted`)
  called from a route records the operator in the replayed commands' events and audit rows: the
  saga dispatch takes its ambient context from the same source when `CURRENT` is not bound. The
  saga's own correlation id, its origin and the saga system principal are bound as always.
- **Server-Sent Events.** The endpoint reads the caller from the request attribute.

A binding that is there is never replaced: on the filter's thread, inside a saga's dispatch or a
replay, the bound context is used. A dispatch with no request current (a background thread, a
scheduled job, a thread you start yourself without Micronaut's propagation) runs without a context;
nothing invents an identity.

The converse holds as well: a task Micronaut propagates the request to — an `@ExecuteOn` or
`@Async` method, a task on a Micronaut executor, a Micronaut-instrumented Reactor pipeline — runs
as the caller of the request that started it, also after the response was sent. A command such a
task dispatches is authorized and audited as that caller. To dispatch as the system from such a
task, start it on a thread of your own, or bind a context yourself.

What the module does not reach, and you handle:

- **Your own code that reads the caller outside a bus dispatch** — in a controller before it
  dispatches, or in a service it calls directly. Read `StreamRuneContextHelper.get()` there:
  `StreamRuneContext.CURRENT`, `StreamRuneContext.capture()` and `Authorization.currentUserId()`
  are unbound on the rows marked **not** above. `get()` answers the context the filter stored on
  the current request, and otherwise the ThreadLocal mirror Micronaut's `PropagatedContext` sets on
  the threads it propagates the filter's context to; it is `null` on a thread that serves no
  request.
- **A bus you build yourself.** An application-defined `VirtualThreadCommandBus` or `QueryBus` bean
  replaces the module's. Build the command bus with
  `.unboundRequestContext(StreamRuneContextHelper::get)` and wrap the query bus in
  `new UnboundRequestContextQueryBus(bus, StreamRuneContextHelper::get)` to keep this behaviour.
  A saga runner reads the caller of a replay through the bus only when its command bus is that
  `VirtualThreadCommandBus` itself; given a wrapper or the `StreamRune` facade, a replay from a
  route marked **not** above records no operator.

The module logs no warning for the `streamed` server type: every framework path above works under
it. The server type still decides where a plain controller blocks. Under `streamed`, a plain
controller whose body arrives after the request head runs on a Netty event loop, so a controller
that blocks (a database call, `bus.execute`) blocks that event loop for its duration. Annotate
controllers that block with `@ExecuteOn(TaskExecutors.BLOCKING)`, or set `full_content`, which
keeps every plain controller on the filter's blocking thread.

## Transactions of the application

Call the command bus, the stores and the operator APIs outside `@Transactional`. A store commits its
own writes on the connection it borrows. A `DataSource` that hands out the connection of the
surrounding transaction makes that commit fail, or commits what the application did on it before,
even when the append itself is refused. Give StreamRune a `DataSource` that hands out connections of
its own. See the [production guide](../../docs/guide/production.md#postgresql-setup).

## Returning framework types

Micronaut Serde writes only types it has a compile-time introspection of. The integration imports
`SubjectExport`, `ForgetResult`, `ForgetResult.PurgeOutcome` and `SubjectId`, and no other type of
the framework: import any other type with `@SerdeImport`, or map it to a type of your own, before a
controller returns it. An object Serde cannot write answers `500`, and Micronaut logs the object's
`toString()`. Types that hold the application's own objects, for example `Page`, `Versioned` and
`EventEnvelope`, render them there.

## Validation

Commands are validated by `BeanValidationInterceptor` using the container's
`jakarta.validation.Validator` (Micronaut Validation). Micronaut's validator is compile-time:
annotate commands with `@Introspected` (or register them via `@Introspected(classes = ...)`) to
enable constraint validation. A command without an introspection and without Jakarta constraints
is not validated, silently: it has nothing to check. A registered command that declares constraints
and has no introspection refuses the start, naming the command; annotate it, declare a
`BeanValidationInterceptor` bean over Hibernate Validator, or set
`streamrune.validation-enabled=false`.

The validator descends into a type argument — a constraint such as `List<@NotBlank String>` or
`Map<String, @Min(1) Integer>`, a cascade such as `List<@Valid Line>` — and sees a constraint a
command inherits from an interface only when `micronaut-validation-processor` compiled the command:

```kotlin
dependencies {
    annotationProcessor("io.micronaut.validation:micronaut-validation-processor")
}
```

The Micronaut Gradle plugin adds it by itself when the build declares a dependency of the group
`io.micronaut.validation`; `streamrune-micronaut` brings `micronaut-validation` at runtime scope,
which does not count. An introspected command with such a constraint compiled without the processor
refuses the start, naming the processor. The validator checks the properties of the introspection
only, so a constrained field without a getter, in a class that is not a record, refuses the start
too; give it a getter or make the command a record.

## Native image

The module ships `META-INF/native-image/org.streamrune/streamrune-micronaut/reflect-config.json`
for the framework's own value types and records. Its `@Requires(condition = ...)` classes hold no
state: Micronaut keeps a condition instance in the compile-time annotation metadata, which the image stores in its heap, and
a framework enum held there failed the build (*An object of type
'org.streamrune.core.ProjectionConfig$Mode' was found in the image heap*); `ArchitectureTest` keeps
it that way.

It also ships `resource-config.json`, which registers the Flyway migration scripts schema
auto-initialization reads by name (`db/streamrune-migration/*.sql`, `db/readmodel-migration/*.sql`, `db/crypto-migration/*.sql`)
and Flyway's own `version.txt` as resources; without them the image cannot initialize the schema.
`META-INF/native-image/org.streamrune/streamrune-micronaut-flyway/reachability-metadata.json`
registers what Flyway reaches reflectively while it does: the no-argument constructor and declared
fields of the configuration extensions it copies field by field (without them the binary stops at
startup with a `MissingReflectionRegistrationError`), and the SLF4J log creator it instantiates
from its class name (`streamrune-postgres` tells Flyway to log through SLF4J). Flyway's plugins
need no entry: native-image registers the providers of a `ServiceLoader` lookup on its own.
`FlywayNativeImageMetadataTest` checks the list against the Flyway on the class path.

The application registers its own records (a `reflect-config.json` of its own, or `@TypeHint` /
`@ReflectiveAccess`). **Sealed command/event interfaces need a `{"type": "…"}` entry in the
application's `META-INF/native-image/<groupId>/<artifactId>/reachability-metadata.json`**:
`@TypeHint` and `@ReflectiveAccess` register a type through `RuntimeReflection.register(Class)`,
which leaves its permitted subclasses unregistered (measured on GraalVM CE 25.0.1), so the image reports the type as sealed with none, and the event type registry's
`registerSealed(Root.class)`, the command bus — which names every command of a registered sealed
root each time it is built, with or without `AnnotationAuthorizationInterceptor` or a dead-letter
runner — the `@Encrypted` startup check when the command bus is built, and the authorization
startup check refuse to start the application (see Quickstart §10). The demo's
`micronaut-app` does exactly this, and its native smoke test replays a dead-lettered command
through its sealed root.

**Build the image with `-H:+SharedArenaSupport`** (an experimental GraalVM option, so between
`-H:+UnlockExperimentalVMOptions` and `-H:-UnlockExperimentalVMOptions`). Micronaut's HTTP server
runs on Netty 4.2, which on Java 25 frees every direct buffer it allocates outside its pool (one
above 1 MiB, and each pooled chunk when an event loop exits) through `Arena.ofShared().close()`.
GraalVM 25 supports that call only with this option. Without it the call throws
`UnsupportedFeatureError: Support for Arena.ofShared is not active` and the memory is never
returned. In the demo's binary (GraalVM CE 25.0.1) a request with a 1.5 MiB body answered 500 and
six event-loop threads threw at shutdown. Quickstart §10 has the Gradle snippet. The demo's `micronaut-app`
sets the option, and its native smoke test serves a 1.5 MiB read model and fails on any
`UnsupportedFeatureError` in the binary's output, shutdown included.
