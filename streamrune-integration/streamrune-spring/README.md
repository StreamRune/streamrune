# StreamRune Spring Boot

Spring Boot 4 auto-configuration for StreamRune. Registers beans, configures `VirtualThreadCommandBus`, and provides an opt-in SSE endpoint.

## Overview

Add the dependency, configure via `application.yml`, register each decider as a
`DeciderRegistration` bean (it names the `AggregateType` the decider's streams carry), declare an
`EventTypeRegistry` bean that names every event the deciders return and every snapshot state, and
inject `CommandBus` (`org.streamrune.core.CommandBus`). The
auto-configuration builds a `VirtualThreadCommandBus`, which implements it, and the event store, both
on that one registry: the bus stores each event under the name the registry gives its class, and the
store reads the name back through it. An application that declares a `DeciderRegistration` bean and
no `EventTypeRegistry` bean does not start: the message names the missing bean. There is no
injectable `StreamRune` bean — the `StreamRune` facade is the programmatic bootstrap API only.

Commands need no registry: the bus stores each command — in the command inbox, the dead-letter
queue and the audit log — under its simple class name, derived from the `DeciderRegistration`
beans. To choose names yourself (a renamed class that keeps its stored name, two commands of one
simple name), declare one `CommandNames` bean, or one explicit `CommandTypeRegistry` bean instead;
the auto-configuration gives it to the command bus and the dead-letter retry runner reads with the
same names. `StreamRuneCommandNamesValidator` checks every `VirtualThreadCommandBus` bean, qualified
or not, and refuses the start for two such beans, one of each, a bean that a bus the application
builds itself was not built with, a bus built with another instance of the bean (the check compares
by instance: a bean in the prototype scope, or a copy a `@Bean` method called directly returns in a
`@Configuration(proxyBeanMethods = false)` — take the bean as a parameter instead), and two buses that name one command differently or give one name
to two classes. See
[Event, command and saga names](../../docs/guide/advanced/type-names.md).

```java
@Bean
CommandNames commandNames() {
    return CommandNames.builder()
        .name("ShipOrder", DispatchOrder.class) // renamed class, stored name kept
        .build();
}
```

```java
static final AggregateType ORDER = AggregateType.of("order");

@Bean
EventTypeRegistry eventTypeRegistry() {
    return SimpleEventTypeRegistry.builder()
        .registerSealed(OrderEvent.class)               // every OrderEvent record, by simple name
        .registerState("OrderState", OrderState.class)  // snapshots
        .build();
}

@Bean
DeciderRegistration<OrderCommand, OrderState, OrderEvent> orderDecider() {
    return new DeciderRegistration<>(
        ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider());
}

@RestController
class OrderController {
    private final CommandBus bus;

    OrderController(CommandBus bus) {
        this.bus = bus;
    }

    @PostMapping("/orders")
    void place(@RequestBody PlaceOrder cmd) {
        bus.execute(cmd);
    }
}
```

## Installation

```groovy
// build.gradle
implementation("org.streamrune:streamrune-spring:1.1.0")
```

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-spring:1.1.0")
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
  retry-initial-delay: 50ms
  retry-backoff-multiplier: 2.0
  polling-interval: 5s
  polling-jitter: 1s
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
```

The event store borrows its connections from your `DataSource` bean as given — Boot's HikariCP pool
— and builds no pool of its own; size `spring.datasource.hikari.maximum-pool-size` for everything
StreamRune runs.

**More than one replica: a database-wide aggregate lock.** The auto-configured `AggregateLocker` is
the in-process `LocalStripedLocker`, which serializes one aggregate's commands within one replica
only. On more than one replica declare `PgAdvisoryLocker.withDedicatedPool(...)` as the
`AggregateLocker` bean; the auto-configured locker is
`@ConditionalOnMissingBean(AggregateLocker.class)` and steps aside:

```java
@Bean(destroyMethod = "close") // the locker owns its pool
AggregateLocker aggregateLocker(
        @Value("${spring.datasource.url}") String url,
        @Value("${spring.datasource.username}") String username,
        @Value("${spring.datasource.password}") String password) {
    return PgAdvisoryLocker.withDedicatedPool(url, username, password, 10);
}
```

A command holds its lock connection for its whole run and borrows a second one from the HikariCP
pool for its load and its append, so size the lock pool for the commands one replica runs at once
and the HikariCP pool for the load and the append alone; the two pools of every replica together
stay below PostgreSQL's `max_connections` (see
[the aggregate lock across replicas](../../docs/guide/production.md#the-aggregate-lock-across-replicas)).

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

## Server-Sent Events

With `streamrune.sse.enabled=true` on a servlet + Spring MVC application the integration serves
`GET /api/sse/{aggregateType}/{aggregateId}` — the live events of one stream, the registered
aggregate type plus its id as two path segments; an invalid part answers `400`.

```yaml
streamrune:
  sse:
    enabled: true            # default false
    polling-interval: 1s     # how often the feed reads the global stream; must be positive
    timeout: 5m              # the server completes a stream after this; 0s disables
    keep-alive-interval: 30s # ": keepalive" comment frames; 0s disables
```

- **What it emits** — one frame per domain event of that stream: `id` is the global offset, `data`
  the decrypted event as JSON (written by the application's `HttpMessageConverter`s). An
  `EventSource` reconnects on its own when the server completes the stream.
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
  the request context `ScopedValueFilter` built for the request, the one a command from that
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
  an access decision. A request with no request context
  bound (the filter registered with URL patterns that leave `/api/sse` out) or with one that names
  another user than the `RequestIdentityPolicy` resolves (the filter registered ahead of the
  Spring Security filter chain) is answered `403` and the authorizer is not called; the log says
  which.
  The authorizer is asked once, when the stream opens: a caller whose access ends afterwards keeps
  reading until the stream ends, so `streamrune.sse.timeout` (default `5m`) is also the bound on
  that. Keep it finite where access can change.

  ```java
  @Bean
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
- **Delivery guarantee** — live, best-effort, at-most-once. A frame reaches a client only while it
  is connected; nothing is redelivered, and `Last-Event-ID` is not honoured. Events stored before a
  client connected, while it was reconnecting, or while the instance was down are not sent to it.
  One exception: an event of its stream stored in the polling interval or so before the client
  subscribed, which the feed had not passed yet, can still arrive.
  Read the current state from a query after every (re)connect, and use a projection for anything
  that must see every event.
- **Lifecycle** — the feed is a `SmartLifecycle`-managed bean: started on context refresh before the
  web server accepts requests (the two start in one lifecycle phase, the feed first), stopped on
  context close. A non-servlet application (a headless
  worker sharing the same configuration) gets neither the endpoint nor the feed.
- **Clients that stall or vanish** — a client that stops reading is disconnected once 256 events
  are queued for it; the feed is not held while its blocked write times out. A client that resets
  its connection before the response is written is unsubscribed at once and its request ended.
- **Health** — the feed is the `sse-event-feed` component of `StreamRuneHealthIndicator`: `DOWN`
  when its polling thread has died, `DEGRADED` while its reads fail and are retried. A polling
  thread dies only of a JVM `Error`, and nothing restarts it: the indicator stays `DOWN` until the
  application restarts or calls `start()` on the `SseEventFeed` bean, which begins again at the
  head of the stream.

## Request identity

`ScopedValueFilter` binds `RequestContext.userId` — the user every `CommandAuthorizationPolicy`,
`@RequireRole`/`@RequirePermission` and `Authorization.requireOwner(...)` check trusts, and the
user the audit records — and the SSE endpoint hands that request context to your `SseAuthorizer`.
Both resolve the user through one `RequestIdentityPolicy` bean, which fails closed:

| Your setup | Identity | `X-User-Id` header | `X-User-Role` header |
|---|---|---|---|
| Spring Security on the classpath (or your own `AuthenticatedUserResolver` bean) | the authenticated principal; `null` when unauthenticated | ignored (a header naming another user is logged) | ignored |
| `streamrune.security.trust-user-id-header=true` | the `X-User-Id` header | the identity | baggage `role` |
| neither | none — every request is anonymous | ignored | ignored |

`X-User-Role` is read only in the trusted-gateway mode, where it becomes baggage `role` — recorded
in every event's metadata, so the gateway must forward the caller's role or strip the header. In
the other modes it is ignored and there is no `role` (an authenticated principal's roles are the
captured authority, not baggage), and a W3C `baggage: role=` entry never reaches the key.

`X-Correlation-Id`, `X-Trace-Id` and the allow-listed baggage are caller-supplied in every mode,
the trusted-gateway mode included; nothing may be addressed, authorized or deduplicated by them.
A correlation id is kept exactly as sent, with one exception: the `streamrune:` prefix is reserved
for the correlation ids the framework binds itself. `ScopedValueFilter` answers
a correlation id with that prefix, and a correlation id, trace id or user id that is longer than 255
characters or holds a control character, with status `400 Bad Request`, content type
`text/plain;charset=UTF-8` and the body `The request's correlation id, trace id or user id is not
acceptable` — the answer of the Quarkus and Micronaut filters, byte for byte. It writes that answer
itself and starts no error dispatch, so your error pages, your `@ControllerAdvice` and the rule
your Spring Security filter chain has for `/error` take no part, and the rest of the filter chain
does not run.

**CORS and the `400`.** The filter sits at order `-90`
(`StreamRuneAutoConfiguration.SCOPED_VALUE_FILTER_ORDER`), and its `400` carries the CORS headers
only of what ran before it. Spring Security's `cors()` runs before it (the security chain sits at
`-100`), and so does a `CorsFilter` you register with an order below `-90`: a page of another
origin reads the `400`. CORS configured in Spring MVC — `WebMvcConfigurer.addCorsMappings`,
`@CrossOrigin` — is applied inside the `DispatcherServlet`, and a `CorsFilter` bean without an
order is registered last: both run behind the filter, the refusal carries no
`Access-Control-Allow-Origin`, and the browser reports a network error to the page instead of the
status. To let a browser client read the refusal, configure CORS in Spring Security or register
the `CorsFilter` through a `FilterRegistrationBean` with an order below `-90`. A preflight carries
no `X-Correlation-Id` value and is never refused.

Of an `X-Correlation-Id` or `X-Trace-Id` header sent more than once the first
value is the header, as on the other two integrations; a blank first value counts as an absent
header. An authenticated principal the request edge refuses is logged at `WARN` once
per reason (its length, a control character). See
[What a client controls in event metadata](../../docs/guide/production.md#what-a-client-controls-in-event-metadata).

```yaml
streamrune:
  security:
    # Trusted-gateway mode. Only when a gateway in front of this service authenticates every
    # caller, overwrites X-User-Id with the authenticated id and strips any client-supplied value
    # (and owns X-User-Role the same way), and the service is reachable only through it —
    # otherwise any client can act as any user.
    trust-user-id-header: true
```

**Off the servlet thread.** `ScopedValueFilter` binds the request context on the servlet thread
and stores it on the request as well: a `Callable` or `WebAsyncTask` a controller returns runs on
the MVC task executor, where the auto-configured command bus and query bus take it from the request
(`RequestAttributeContextSource`), so it dispatches as the request's caller. An `@Async` method, a
`DeferredResult` completed from another thread, a thread the application starts and a WebFlux
handler dispatch anonymously unless the application binds the context
(`ScopedValue.where(StreamRuneContext.CURRENT, ctx)`, or `StreamRuneContext.wrap(task)` on the
request thread). A command bus or query bus you define yourself takes the
`RequestAttributeContextSource` bean: `.unboundRequestContext(source)`, and
`new UnboundRequestContextQueryBus(bus, source)`. Keep `threadContextInheritable` at its default
(`false`) on the `DispatcherServlet` and on any `RequestContextFilter`: with it, a pooled thread
created while one request is handled inherits that request's attributes, and a dispatch from another
request on that thread, while the first is still in its handler, is attributed to the first
request's caller; the source cannot tell the two apart.

The mode is logged once at startup. In a servlet application, startup **fails** when a command bus
runs an identity-consuming authorization interceptor — `AuthorizationCommandInterceptor` (registered
for a `CommandAuthorizationPolicy` bean) or `AnnotationAuthorizationInterceptor` (registered for a
`UserRoleResolver` bean), or either one in the chain of a `VirtualThreadCommandBus` you build
yourself — and the mode is anonymous: add Spring Security (or an `AuthenticatedUserResolver` bean),
or set the trusted-gateway flag. See
[Authorization](../../docs/guide/advanced/authorization.md#where-the-identity-comes-from-security).

### Denied requests

An `AuthorizationException` that no exception handler of your application matches is answered with
`403 Forbidden`, content type `text/plain;charset=UTF-8` and the body `Forbidden`; the message of the
exception is logged at `DEBUG` and is not in the response. Your own `@ExceptionHandler` method or
`HandlerExceptionResolver` answers instead, for the exception or for a supertype such as
`DomainException` or `RuntimeException`. It is an answer of Spring MVC: a WebFlux application does not
get it, and a servlet filter or Spring Boot's error page does not see the denial.
`streamrune.web.authorization-exception-mapping.enabled=false` turns the answer off. See
[HTTP status of a denial](../../docs/guide/advanced/authorization.md#http-status-of-a-denial).

## Key Components

| Component | Description |
|---|---|
| `StreamRuneAutoConfiguration` | Auto-configuration class |
| `StreamRuneProperties` | `@ConfigurationProperties` binding |
| `ScopedValueFilter` | Propagates HTTP request metadata into `StreamRuneContext`; the user comes from `RequestIdentityPolicy` (see [Request identity](#request-identity)); answers `400` to an id the request edge refuses |
| `RequestAttributeContextSource` | The request context `ScopedValueFilter` stored on the request the calling thread serves; the command bus and the query bus take the caller from it for a dispatch off the servlet thread, such as a `Callable` a controller returns (servlet web applications only) |
| `SseController` | `GET /api/sse/{aggregateType}/{aggregateId}` — live event stream of one aggregate; only with `streamrune.sse.enabled=true`, and every stream is denied until you provide an `SseAuthorizer` bean |
| `SseEventFeed` | Publishes every event stored after the application started to the SSE endpoint's clients; registered with `SseController`, started and stopped with the application context |

## Projection runners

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

**Where each projection checkpoints.** With a `DataSource`, the integration registers the default
read-model store, a `PostgresReadModelStore` named `postgres`, after the backend (a `ReadModelStore`
bean `streamRuneDefaultReadModelStore`): read models in `<name>_view` tables, their checkpoints beside
them in `readmodel_checkpoint`. The injectable
`ProjectionRepository` bean is that store's repository. Each discovered projection is routed on its
own: a projection that names a store (`@ProjectionConfig(readModelStore = "postgres")`, or `ReadModelStore.DEFAULT`, the alias of
the default store) or writes to
its repository (a `BaseProjection` over the injected `ProjectionRepository`) goes to that store, so
a `TRANSACTIONAL_LOCAL` projection's read-model writes and its checkpoint commit in one transaction.
An `AT_LEAST_ONCE_IDEMPOTENT` projection that matches no store checkpoints in the event store's
`subscription_checkpoint` table (the `streamRuneSubscriptionCheckpoint` bean). Creating the store
applies the read-model migration series (`db/readmodel-migration`) when
`streamrune.read-model.schema.auto-initialize` is on; unset, it follows
`streamrune.event-store.schema.auto-initialize`. The store is created when the first bean that needs
it is.

**Several read-model stores.** Every `ReadModelStore` bean you define is a routing target beside
the default store, named by its `name()`. The default store is replaced only by name: a
`ReadModelStore` bean whose `name()` is `postgres` takes its place, and the default store is then
never created, so its database is never touched; a store of any other name is added beside it. The
`ProjectionRepository` bean is the repository of the store named `postgres` — the default one, or
yours — and another store's repository is reached through its `ReadModelStore` bean. Two stores
with the same name, or over the same repository (equal `writeTargetIdentity()`), fail the start
when the stores are collected. Each `ProjectionIndex` bean is declared on the store its projection
is routed to; an index for a projection routed to no store (the subscription checkpoint, an
`INLINE` projection, or none registered) goes to the `ProjectionRepository` bean. The stores are
collected into one bean, `streamRuneReadModelStores`, which leaves the default store out by its
bean name until it is needed: inject your own store, not every `ReadModelStore` bean (a
`List<ReadModelStore>` would create a replaced default store too).

**A `BaseProjection` must not be a CGLIB proxy.** When an aspect applies to a projection class
(a class-level `@Transactional`, `@Async` or `@Validated`, a metrics or tracing aspect, a scoped
proxy), the bean in the context is a generated subclass that forwards each overridable method to
the real projection. `BaseProjection.process(List, ProjectionRepository)` is final, so it cannot be
forwarded: a runner's call would run it on the uninitialised proxy and fail on the first batch. The
auto-configuration therefore refuses a `CONTINUOUS` or `SCHEDULED` projection bean that is a CGLIB
proxy of a `BaseProjection` subclass, naming the bean; it does not unwrap the proxy, which would run
the projection without its advice. Move the advice into a bean the projection calls, or implement
`Projection` directly and override both `process` methods and `writesThroughRepository()`. An
`INLINE` projection is not affected: the inline interceptor calls the one-argument `process`.
The check covers the projection beans the auto-configuration discovers. A projection the
application hands to a runner it builds itself (`streamrune.projections.auto-discovery.enabled=false`),
including one wrapped in `TracingProjectionDecorator`, `ValidatingProjectionDecorator` or
`CacheAwareProjection`, is the application's to keep free of such proxies: the decorators forward
the two-argument `process` to what they wrap.

**A projection must not need the bean that runs it.** The command bus is built from the `INLINE`
projection beans, so an `INLINE` projection that injects `CommandBus`, directly or through another
bean, can be built neither before nor after it; the same holds for a `CONTINUOUS` projection that
needs the `MultiProjectionRunner` and a `SCHEDULED` one that needs the `ScheduledProjectionRunner`.
The auto-configuration refuses the start, naming the projection. Inject `ObjectProvider<CommandBus>`
(or a `@Lazy CommandBus`) and resolve the bus when the projection dispatches a command.

`ScopedValueFilter` is registered only in servlet web applications
(`@ConditionalOnWebApplication(SERVLET)`), so a headless worker
(`WebApplicationType.NONE`) boots without a servlet API on the classpath.

## Lifecycle

The framework's runners and its retention and compensation-retry sweepers are started and stopped by
`SmartLifecycle` beans in the phase `RunnerLifecycle.PHASE`. The subscription leadership it creates
closes one phase later, in `RunnerLifecycle.PHASE - 1`, after everything that holds a lease. When
the context closes, Spring stops lifecycle beans from the highest phase down, and all of them before
it destroys any singleton, so the command bus and the `DataSource` are still there while they stop.

**Stop what you start.** A subscription, a `SagaTimeoutRunner` or a runner your application builds
is yours: the integration does not stop it. Stop it from `stop()` of a `SmartLifecycle` bean in a
phase above `RunnerLifecycle.PHASE`. It then stops before the framework does, so a saga's
subscription, or any subscription built with the leadership, still holds its lease and can still
dispatch commands until its last batch ends. `RunnerLifecycle.PHASE + 1` also stops it after the web
server's graceful shutdown, which is in a higher phase; in the default phase of `SmartLifecycle` it
stops while requests are still being served. A `SagaTimeoutRunner` follows the lease of its saga's
subscription: close it first, in the same `stop()`. A timeout runner closed while the subscription
still leads logs a `WARN` naming the saga type; during a shutdown that line is expected.

The framework's runners are still running while your `stop()` runs: the outbox poller still publishes,
and the projection runners still read and write. Do not close there what they use, such as the
`OutboxPublisher`'s client, a `DataSource` or the client of a crypto engine.

The framework's compensation-retry sweepers stop with the framework, after your subscription. A
sweeper that is working through a batch when your subscription gives up the lease goes on with that
batch without it until the framework closes the sweeper, while another replica may already hold the
lease. The idempotency keys the two share and the saga's terminal compare-and-swap make that safe.

```java
@Component
class OrderSagaSubscription implements SmartLifecycle {

  private final EventStore eventStore;
  private final OffsetStore offsetStore;
  private final SagaRunner<OrderState> runner;
  private final SubscriptionHealthContributor health;
  private PollingEventSubscription subscription;

  OrderSagaSubscription(
      EventStore eventStore,
      OffsetStore offsetStore,
      SagaRunner<OrderState> runner,
      SubscriptionHealthContributor health) {
    this.eventStore = eventStore;
    this.offsetStore = offsetStore;
    this.runner = runner;
    this.health = health;
  }

  @Override
  public synchronized void start() {
    // Built here: a closed subscription cannot be started again.
    subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("order-saga"))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .sagaRunner(runner)
            .startAt(StartPosition.BEGINNING) // HEAD for a saga added to a system with history
            .healthContributor(health) // subscription.order-saga in /actuator/health
            .build();
    subscription.start();
  }

  @Override
  public synchronized void stop() {
    if (subscription != null) {
      subscription.close();
      subscription = null;
    }
  }

  @Override
  public synchronized boolean isRunning() {
    return subscription != null;
  }

  @Override
  public int getPhase() {
    return RunnerLifecycle.PHASE + 1;
  }
}
```

Do not stop it from a JVM shutdown hook: Spring Boot closes the context from a shutdown hook of its
own, and the JVM runs hooks at the same time, in no order. A `@PreDestroy` method or a
`destroyMethod` is too late: they run after every lifecycle bean has stopped, the subscription
leadership included. So is the destroy method Spring infers, which calls `close()` on an
`AutoCloseable` `@Bean`: a subscription declared as such a bean still needs the `stop()` above.

## Best Practices

- **Consider virtual request threads** — `CommandBus.execute(...)` runs synchronously on the calling thread and blocks it on aggregate locks and JDBC; with `spring.threads.virtual.enabled=true` that blocking is cheap. `executeAsync(...)` always runs the command on its own virtual thread.
- **Keep deciders stateless** — the command bus holds the one decider instance from each `DeciderRegistration` and uses it for every command; bean scope does not give each command a fresh instance.
- **Let the integration own shutdown** — the runners are `SmartLifecycle` beans stopped when the application context closes, and the command bus is closed with it; do not build or close a `StreamRune` facade next to the auto-configuration.
- **Authorize SSE streams** — provide an `SseAuthorizer` bean that checks per-stream access, by the caller's user id and roles, before enabling the endpoint.
- **Keep `trust-user-id-header` off unless a gateway owns `X-User-Id` and `X-User-Role`** — without Spring Security and without the flag every request is anonymous; with the flag, both headers are believed as-is.

## Known Limitations

- **`@StreamRuneComponent` is a `@Component` stereotype** — annotated classes must live in packages covered by the application's component scan; deciders still need an explicit `DeciderRegistration` bean to reach the command bus.
- **Event appends bypass `@Transactional`** — the PostgreSQL event store manages its own connections; derive read models from events via projections instead of dual writes.
- **SSE is opt-in, live and not durable** — `streamrune.sse.enabled` defaults to `false`; delivery is best-effort and at-most-once (see [Server-Sent Events](#server-sent-events)); a subscriber that cannot keep up is disconnected and must reconnect. On shutdown the controller completes every open stream before the web server's graceful-shutdown drain begins, so a connected client neither holds the shutdown for `spring.lifecycle.timeout-per-shutdown-phase` nor has its connection cut; clients must reconnect — an `EventSource` does so on its own — and a subscription that arrives while the application is stopping receives a stream that is already complete.
