# StreamRune Quarkus

Quarkus integration for StreamRune using ArC (CDI) producers. No Quarkus extension build step is
required: the jar ships a `META-INF/beans.xml` marker **and** a Jandex index
(`META-INF/jandex.idx`), so Quarkus indexes it and discovers the producers, the
`@ConfigMapping` interfaces, the JAX-RS provider, and the lifecycle observers automatically.

## Overview

Configure StreamRune via `application.properties`, inject the buses anywhere, and let
`StreamRuneLifecycle` manage background runners. Each decider reaches the command bus as a
`DeciderRegistration` bean, and an application with deciders declares an `EventTypeRegistry` bean
that names every event they return and every snapshot state: the command bus stores each event
under the name the registry gives its class, and the event store reads the name back through the
same bean. An application that declares a `DeciderRegistration` bean and no `EventTypeRegistry`
bean does not start: the message names the missing bean.

Commands need no registry: the command bus stores each command — in the command inbox, the
dead-letter queue and the audit log — under its simple class name, derived from the
`DeciderRegistration` beans. To choose names yourself, produce one `CommandNames` bean (or one
explicit `CommandTypeRegistry` bean instead), `@Singleton` or `@ApplicationScoped`; the producer
gives it to the command bus, and the dead-letter retry runner reads with the same names.
`StreamRuneCommandNamesValidator` checks every `VirtualThreadCommandBus` bean, whatever its
qualifiers, and refuses the start for two such beans, one of each, a bean that a bus the
application produces itself was not built with, a bean without a scope (`@Dependent`: every
injection point would get an instance of its own, and the check compares by instance, so it is
refused as not a singleton), and two buses that name one command differently or give one name to
two classes. With two command buses keep one `@Default` and give the other a qualifier of its own:
two `@Default` buses refuse the dead-letter retry runner's start. See
[Event, command and saga names](../../docs/guide/advanced/type-names.md).

```java
@Produces
@Singleton
EventTypeRegistry eventTypeRegistry() {
    return SimpleEventTypeRegistry.builder()
        .registerSealed(OrderEvent.class)               // every OrderEvent record, by simple name
        .registerState("OrderState", OrderState.class)  // snapshots
        .build();
}
```

```java
@Inject
CommandBus commandBus;

@POST
public Response placeOrder(PlaceOrderCommand cmd) {
    // Audited, authorized and recorded as the request's caller: see "Request context propagation".
    var result = commandBus.execute(cmd);
    ...
}
```

## Installation

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-quarkus:1.1.1")
```

> A release resolves from `https://maven.streamrune.com`: see
> [Add StreamRune](../../docs/guide/getting-started.md#add-streamrune). The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../../README.md#preview-builds). The [CHANGELOG](../../CHANGELOG.md) says what
> each release contains.

## Configuration

All keys live under the `streamrune.` prefix and bind through `StreamRuneQuarkusProperties` and
`StreamRuneQuarkusCryptoProperties` (`@ConfigMapping`); the
[configuration reference](../../docs/guide/configuration.md) says what each one does. A duration
takes the short form of the reference (`7d`, `1m`, `500ms`) or ISO-8601 (`PT168H`) in a Quarkus
application; a duration without its unit and a switch spelled other than `true` or `false` refuse
the start ([What the integrations refuse](../../docs/guide/configuration.md#what-the-integrations-refuse)).
The listing below sets every key to its default, durations in ISO-8601; a key without a default and the keys of one projection are
commented out. A `.properties` comment must
start its own line — text after a value is part of the value.

```properties
# the storage backend every store is built on: postgres or sqlite
streamrune.backend=postgres

# Commands, locking and retries
streamrune.snapshot-every-n-events=100
streamrune.retry-max-attempts=3
streamrune.retry-initial-delay=PT0.05S
streamrune.retry-backoff-multiplier=2.0
streamrune.lock-timeout=PT5S
streamrune.stripe-count=1024
streamrune.max-in-flight-async-commands=10000
streamrune.circuit-breaker-failure-threshold=5
streamrune.circuit-breaker-cooldown=PT30S
streamrune.validation-enabled=true
streamrune.security.trust-user-id-header=false
streamrune.web.authorization-exception-mapping.enabled=true
# streamrune.metadata.baggage-allowlist=
# true starts on a JVM the startup check refuses (one that runs the Graal JIT, or a GraalVM runtime
# whose options it cannot read), at your own risk; see production.md "Supported JVMs"
streamrune.jvm.allow-graal-jit=false

# Event store, projections and subscriptions
streamrune.event-store.schema.auto-initialize=true
# bound on every event-store statement (per transaction or statement, never on the
# Agroal session); PT0S sets none
streamrune.event-store.statement-timeout=PT30S
# appends in flight at once on one event store (PostgreSQL only); the pool should have at least
# this value plus one connections
streamrune.event-store.max-concurrent-appends=4
# how appends reach the database: single-flight (default), or group-commit, which commits the
# appends that queue while a batch runs as one transaction (PostgreSQL only; SQLite refuses it)
streamrune.event-store.append-mode=single-flight
# the default read-model store's migration series; unset, it follows
# streamrune.event-store.schema.auto-initialize
# streamrune.read-model.schema.auto-initialize=
streamrune.polling-interval=PT5S
streamrune.polling-jitter=PT1S
streamrune.projections.auto-discovery.enabled=true
# streamrune.projections.<name>.enabled=true
# streamrune.projections.<name>.error-strategy=
# unset: the sizes of its @ProjectionConfig, then batches of 50 and pages of 100
# streamrune.projections.<name>.batch-size=
# streamrune.projections.<name>.fetch-size=
# beginning or head; unset: the startAt of its @ProjectionConfig
# streamrune.projections.<name>.start-at=
streamrune.projection-dlq-enabled=false
streamrune.subscription.health.lag-threshold=1000
# unset: true on streamrune.backend=postgres, false on sqlite (true fails the start there)
# streamrune.subscription.single-active-consumer.enabled=
streamrune.subscription.single-active-consumer.lease-ttl=PT15S
# PostgreSQL: wake the subscriptions on the event store's NOTIFY through one LISTEN connection;
# false (behind PgBouncer in transaction or statement mode) leaves them to their polling interval
streamrune.subscription.listen-notify.enabled=true
# the shortest time a woken loop leaves between a read and the next read a NOTIFY brings forward
streamrune.subscription.listen-notify.min-interval=250ms
# how long a stop waits for the work in flight of each background loop: outbox relay, dead-letter
# retry, saga timeouts, compensation retry, retention sweepers; at least 1ms
streamrune.background.stop-timeout=PT30S
streamrune.event-audit-enabled=false
# build-time flag: decides whether the CachingQueryBus bean exists
streamrune.query-cache.enabled=false

# Sagas
streamrune.saga.enabled=true
streamrune.saga.forward-fence=auto
streamrune.saga.parallelism=4
# streamrune.saga.subscriptions.<name>.parallelism=
# saga types another service (or another release) drives over this database; none by default
# streamrune.saga.other-service-types=
streamrune.saga.compensation-retry-enabled=true
streamrune.saga.compensation-retry-interval=PT60S
streamrune.saga.compensation-retry-give-up-after=PT1H
streamrune.saga.dead-letter-retention-max-age=PT168H

# Command inbox and dead letters
streamrune.inbox.retention-max-age=PT168H
streamrune.dead-letter.enabled=true
streamrune.dead-letter.max-retries=5
streamrune.dead-letter.retry-interval=PT60S
streamrune.dead-letter.retention-max-age=PT168H
streamrune.dead-letter.unkeyed-replay=operator-only

# Transactional outbox
streamrune.outbox.enabled=false
streamrune.outbox.batch-size=100
streamrune.outbox.flush-interval=PT5S
streamrune.outbox.retry-max-attempts=10
streamrune.outbox.retry-initial-delay=PT1S
streamrune.outbox.retry-backoff-multiplier=2.0
streamrune.outbox.retention-max-age=PT168H
streamrune.outbox.skipped-retention-max-age=PT720H

# Server-Sent Events
# build-time flag: decides whether SseController and its event feed exist (deny-all
# SseAuthorizer unless you produce your own)
streamrune.sse.enabled=false
streamrune.sse.timeout=PT5M
streamrune.sse.keep-alive-interval=PT30S
# how often the SSE feed reads the global stream: the usual commit-to-frame delay; at least
# PT0.001S
streamrune.sse.polling-interval=PT1S

# Metrics and startup
streamrune.metrics.enabled=true
streamrune.metrics.prefix=streamrune
streamrune.startup-log=true

# Tracing: runtime switches, effective with OpenTelemetry (an OpenTelemetry bean, or the global
# OpenTelemetry the Java agent registers); see production.md "Tracing"
streamrune.tracing.enabled=true
streamrune.tracing.command.enabled=true
streamrune.tracing.subscription.enabled=true
streamrune.tracing.projection.enabled=true
streamrune.tracing.event-store.enabled=true
streamrune.tracing.lock.enabled=true
streamrune.tracing.outbox.enabled=true
streamrune.tracing.saga.enabled=true

# GDPR and encryption
streamrune.gdpr.snapshot-purge=required
streamrune.crypto.cache.enabled=true
streamrune.crypto.cache.maximum-size=10000
streamrune.crypto.cache.expire-after-write=PT5M
# streamrune.crypto.cache.expire-after-access=
# crypto engine selection is fixed at build time (see below)
streamrune.crypto.filesystem.enabled=false
streamrune.crypto.filesystem.key-directory=/var/lib/streamrune/keys
# true refuses the start when the key directory holds no key store
streamrune.crypto.filesystem.require-existing-store=false
streamrune.crypto.postgres.enabled=false
streamrune.crypto.postgres.table-name=encryption_keys
# needs streamrune.backend=sqlite and org.streamrune:streamrune-sqlite-crypto
streamrune.crypto.sqlite.enabled=false
streamrune.crypto.vault.enabled=false
streamrune.crypto.vault.address=http://localhost:8200
# streamrune.crypto.vault.token=
streamrune.crypto.vault.engine-mount=transit
streamrune.crypto.aws.enabled=false
# streamrune.crypto.aws.region=
# streamrune.crypto.aws.kms-key-id=
streamrune.crypto.aws.data-key-cache.maximum-size=1000
streamrune.crypto.aws.data-key-cache.expire-after-write=PT5M
```

**More than one replica: a database-wide aggregate lock.** The produced `AggregateLocker` is the
in-process `LocalStripedLocker`, which serializes one aggregate's commands within one replica only.
On more than one replica produce `PgAdvisoryLocker.withDedicatedPool(...)` as the `AggregateLocker`
bean; the integration's producer is a `@DefaultBean` and steps aside:

```java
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

A command holds its lock connection for its whole run and borrows a second one from the Agroal pool
for its load and its append, so size the lock pool for the commands one replica runs at once and the
Agroal pool for the load and the append alone; the two pools of every replica together stay below
PostgreSQL's `max_connections` (see
[the aggregate lock across replicas](../../docs/guide/production.md#the-aggregate-lock-across-replicas)).

### Server-Sent Events

With `streamrune.sse.enabled=true` the integration serves
`GET /api/sse/{aggregateType}/{aggregateId}` — the live events of one stream, the registered
aggregate type plus its id as two path segments; an invalid part answers `400`.

- **What it emits** — one frame per domain event of that stream: `id` is the global offset, `data`
  the decrypted event as a JSON object, written by your application's JSON extension
  (`quarkus-rest-jackson` or `quarkus-rest-jsonb`). The integration does not bring one: without a
  JSON extension Quarkus REST has only its text writer and `data` carries the event's `toString()`.
  `: keepalive` comment frames are written every `streamrune.sse.keep-alive-interval` (default
  `30s`), and the server completes a stream after `streamrune.sse.timeout` (default `5m`); an
  `EventSource` reconnects on its own.
- **Opening frame** — as soon as the client is subscribed the endpoint writes one `: keepalive`
  comment frame, whatever the keepalive interval. A client that has read it receives every event
  of the stream stored from then on, while it stays connected. Quarkus REST sends the status line
  and the headers just before it subscribes the client, so on Quarkus this frame, not the response
  head (an `EventSource`'s `onopen`), is the signal that the client is subscribed.
- **A client that goes away** — when a client closes its connection, the stream ends as on any
  other end. A frame already on its way to the closed connection fails with a
  `ClosedChannelException` or Vert.x's equivalent (`HttpClosedException`, `StreamResetException`,
  `VertxException` "Connection was closed"), which Quarkus REST's publisher response handler
  (`org.jboss.resteasy.reactive.server.handlers.PublisherResponseHandler`) logs at `ERROR`; the
  integration installs a filter on that logger while the endpoint exists, so the record is logged at
  `DEBUG` by `org.streamrune.quarkus.SseController` instead. Any other failure of a frame keeps its
  `ERROR` line. The filter is on Quarkus REST's logger, so it applies application-wide: a client of
  the application's own streaming endpoint that closes its connection is logged at `DEBUG` as well.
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
  the request context `StreamRuneRequestFilter` built for the request, the one a command from that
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
  an access decision. A request the
  request-scoped `StreamRuneRequestContextHolder` holds no context for (the filter excluded from
  the application) or one whose context names another user than the `RequestIdentityPolicy`
  resolves is answered `403` and the authorizer is not called; the log says which.
  The authorizer is asked once, when the stream opens: a caller whose access ends afterwards keeps
  reading until the stream ends, so `streamrune.sse.timeout` (default `5m`) is also the bound on
  that. Keep it finite where access can change.

  ```java
  @Produces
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
- **Threads** — the resource method is `@Blocking`: Quarkus REST runs the request filter and the
  `SseAuthorizer` on a worker thread, never on a Vert.x event loop, so an authorizer may read a
  database. The CDI request scope is active there: the endpoint reads the request context the
  filter stored in `StreamRuneRequestContextHolder` and hands it to the authorizer. The worker is
  held until the method has returned, not for the life of the stream; Quarkus REST then subscribes
  the client from an event loop, and neither that subscription nor the writing of a frame blocks.
- **Delivery guarantee** — live, best-effort, at-most-once. A frame reaches a client only while it
  is connected; nothing is redelivered, and `Last-Event-ID` is not honoured. Events stored before a
  client connected, while it was reconnecting, or while the instance was down are not sent to it.
  One exception: an event of its stream stored in the polling interval or so before the client
  subscribed, which the feed had not passed yet, can still arrive.
  Read the current state from a query after every (re)connect, and use a projection for anything
  that must see every event.
- **Lifecycle** — `streamrune.sse.enabled` is read at build time (it decides whether the resource
  and the feed exist) and again at runtime: switched off at runtime, the endpoint answers `404` and
  the feed does not start. The feed starts on the startup event and stops on the shutdown event.
- **Shutdown** — Quarkus stops its HTTP server before it fires the shutdown event, so what a
  connected client sees depends on a build-time property of your application.
  Built with `quarkus.shutdown.delay-enabled=true`, the application fires the shutdown-delay event
  at the start of its shutdown: the resource completes every open stream then (an `EventSource`
  sees a normal end and reconnects), answers a stream opened later in the shutdown already
  complete, and the graceful phase has no stream to wait for.
  Built without it (the Quarkus default), the server closes the connections as it stops: a
  connected client sees its connection cut, not a completed stream (an `EventSource` reconnects
  either way), and with `quarkus.shutdown.timeout` set a connected client holds the shutdown for
  that whole timeout, because an open stream is a request the graceful phase waits for. Build
  with `quarkus.shutdown.delay-enabled=true` wherever you set `quarkus.shutdown.timeout`.
- **Health** — the feed is the `sse-event-feed` component of the readiness check: `DOWN` when its
  polling thread has died, `DEGRADED` while its reads fail and are retried. A polling thread dies
  only of a JVM `Error`, and nothing restarts it: the check stays `DOWN` until the application
  restarts. The integration's feed is not a bean; to restart a feed without restarting the
  application, declare your own `SseEventFeed` bean (see "Who feeds it") and call `start()` on it.

Crypto engines bind through `StreamRuneQuarkusCryptoProperties`
(`streamrune.crypto.*`). Engine selection is **fixed at build time** via
`@IfBuildProperty` on the documented keys:

```properties
streamrune.crypto.filesystem.enabled=true
streamrune.crypto.filesystem.key-directory=/var/lib/streamrune/keys
# or
streamrune.crypto.postgres.enabled=true
# or (token required, fails fast when missing)
streamrune.crypto.vault.enabled=true
streamrune.crypto.vault.token=${VAULT_TOKEN}
# or (region and kms-key-id required, fail fast when missing)
streamrune.crypto.aws.enabled=true
streamrune.crypto.aws.region=eu-central-1
streamrune.crypto.aws.kms-key-id=arn:aws:kms:...
# optional: the AWS KMS engine's data-key cache (defaults shown; 0 disables it)
streamrune.crypto.aws.data-key-cache.maximum-size=1000
streamrune.crypto.aws.data-key-cache.expire-after-write=PT5M
```

A `.properties` comment must start its own line — text after a value is part of the value.

The Vault and AWS KMS engines record GDPR tombstones in a `JdbcForgottenSubjectStore` on the
application `DataSource`; without a `DataSource` their engine refuses to build.

On PostgreSQL the produced `AppendSignal` listens for the event store's `NOTIFY` on one more
connection per replica, opened the same way from the Agroal datasource's connection configuration
when the runners start (sessions named `streamrune-events-listen`, after the application name when
the datasource sets one, cut to fit PostgreSQL's 63 bytes), and wakes the projection runners, the
saga subscriptions, the outbox relay and the SSE feed with it;
`streamrune.subscription.listen-notify.enabled=false` turns it off (see [Push
delivery](../../docs/guide/production.md#push-delivery-listennotify)).

With the crypto cache on (`streamrune.crypto.cache.enabled`, the default) and a `DataSource`
present, a subject forgotten on one replica is evicted from every other replica's cache through
PostgreSQL `LISTEN/NOTIFY`. Each replica listens on one extra connection: a separate Agroal pool of
one connection that copies the application datasource's URL, credentials (or credentials provider)
and JDBC properties, so it never takes a slot of the application pool. Its sessions are named
`<application name>-streamrune-crypto-forget-listen` in `pg_stat_activity` (just
`streamrune-crypto-forget-listen` when the application sets no `ApplicationName`). A `DataSource` that is not
Agroal goes through the generic `PostgresCryptoForgetSignal` derivation (see the
[GDPR erasure guide](../../docs/guide/advanced/gdpr-erasure.md)).

## Request identity

`StreamRuneRequestFilter` binds `RequestContext.userId` — the user every
`CommandAuthorizationPolicy`, `@RequireRole`/`@RequirePermission` and
`Authorization.requireOwner(...)` check trusts, and the user the audit records — and the SSE
endpoint hands that request context to your `SseAuthorizer`. Both resolve the user through one
`RequestIdentityPolicy` bean (the same rule as the Spring integration), which fails closed:

| Your setup | Identity | `X-User-Id` header | `X-User-Role` header |
|---|---|---|---|
| Quarkus Security present (or your own `AuthenticatedUserResolver` bean) | the authenticated `SecurityIdentity` principal; `null` when unauthenticated | ignored (a header naming another user is logged) | ignored |
| `streamrune.security.trust-user-id-header=true` | the `X-User-Id` header | the identity | baggage `role` |
| neither | none — every request is anonymous | ignored | ignored |

`X-User-Role` is read only in the trusted-gateway mode, where it becomes baggage `role` — recorded
in every event's metadata, so the gateway must forward the caller's role or strip the header. In
the other modes it is ignored and there is no `role` (an authenticated principal's roles are the
captured authority, not baggage), and a W3C `baggage: role=` entry never reaches the key.

`X-Correlation-Id`, `X-Trace-Id` and the allow-listed baggage are caller-supplied in every mode,
the trusted-gateway mode included; nothing may be addressed, authorized or deduplicated by them.
A correlation id is kept exactly as sent, with one exception: the `streamrune:` prefix is reserved
for the correlation ids the framework binds itself. `StreamRuneRequestFilter`
aborts a request that carries a correlation id with that prefix, or a correlation id, trace id or
user id that is longer than 255 characters or holds a control character, with status `400 Bad
Request`, content type `text/plain;charset=UTF-8` and the body `The request's correlation id, trace
id or user id is not acceptable` — the answer of the Spring and Micronaut filters, byte for byte.
The resource method does not run and `StreamRuneRequestContextHolder` stays empty. Of an `X-Correlation-Id` or `X-Trace-Id` header sent more than once the first
value is the header, as on the other two integrations; a blank first value counts as an absent
header. An authenticated principal the request edge refuses is logged at `WARN` once
per reason (its length, a control character). See
[What a client controls in event metadata](../../docs/guide/production.md#what-a-client-controls-in-event-metadata).

```properties
# Trusted-gateway mode. Only when a gateway in front of this service authenticates every caller,
# overwrites X-User-Id with the authenticated id and strips any client-supplied value (and owns
# X-User-Role the same way), and the service is reachable only through it — otherwise any client
# can act as any user.
streamrune.security.trust-user-id-header=true
```

`StreamRuneRequestIdentityValidator` logs the mode once at startup (`Request identity: …`, WARN for
the trusted gateway). In a Quarkus REST application, startup **fails** when a command bus runs an
identity-consuming authorization interceptor — `AuthorizationCommandInterceptor` (produced for a
`CommandAuthorizationPolicy` bean) or `AnnotationAuthorizationInterceptor` (produced for a
`UserRoleResolver` bean), or either one in the chain of a `VirtualThreadCommandBus` you produce
yourself — and the mode is anonymous: add Quarkus Security (or an `AuthenticatedUserResolver`
bean), or set the trusted-gateway flag. An
application without Quarkus REST derives no identities from HTTP requests and is not checked. See
[Authorization](../../docs/guide/advanced/authorization.md#where-the-identity-comes-from-security).

### Denied requests

An `AuthorizationException` that no exception handler of your application matches is answered with
`403 Forbidden`, content type `text/plain;charset=UTF-8` and the body `Forbidden`; the message of the
exception is logged at `DEBUG` and is not in the response. Your own mapper answers instead, a JAX-RS
`ExceptionMapper` or a `@ServerExceptionMapper` method, for the exception or for a supertype such as
`DomainException` or `RuntimeException`, whatever its priority. It is an answer of Quarkus REST: an
application on RESTEasy Classic (`quarkus-resteasy`) starts and serves its resources without it, and an
unhandled denial is a `500` there. `streamrune.web.authorization-exception-mapping.enabled=false` turns the answer off. See
[HTTP status of a denial](../../docs/guide/advanced/authorization.md#http-status-of-a-denial).

## Command interceptors

The command bus runs the framework's interceptors — audit (for an `AuditStore` bean),
authorization (for a `CommandAuthorizationPolicy` bean), annotation authorization (for a
`UserRoleResolver` bean), Bean Validation and the circuit breaker — together with every
`CommandInterceptor` bean the application declares,
sorted into the canonical chain (audit outside authorization, validation after authorization,
breaker innermost). An application interceptor takes its position with
`@jakarta.annotation.Priority` on its class (lower runs first; `2500` sits between audit and
authorization) and runs innermost without one. The bus reads the annotation from the
interceptor's class, so a `@Priority` on a `@Produces` method does not position it. An application bean of a framework interceptor's type — a
`@Produces AuditCommandInterceptor` — replaces that framework interceptor, as
`@ConditionalOnMissingBean` does on Spring and `@Requires(missingBeans = …)` on Micronaut; the
replacement is logged at startup. The bus adds the tracing interceptor itself, first in the
chain, from the `StreamRuneTracing` bean (see [Tracing](../../docs/guide/production.md#tracing)),
unless the application produces a `TracingCommandInterceptor` of its own.

The beans are collected through the `BeanManager`, not by iterating an
`Instance<CommandInterceptor>`: Arc resolves an `Instance` iteration (and an `@All List`) with
ambiguity resolution, which drops every `@DefaultBean` framework interceptor as soon as the
application declares one interceptor bean of its own. The two startup validators read the chain
back from every command bus bean (`VirtualThreadCommandBus.interceptors()`), so they check exactly
what each bus runs.

Quarkus removes unused beans at build time by default (`quarkus.arc.remove-unused-beans=all`), and
a `BeanManager` lookup is invisible to that analysis. The bus producer therefore also declares an
`@Any Instance<CommandInterceptor>` injection point, which it never reads: it matches every
interceptor bean, so Arc keeps the framework's interceptor producers and every application
interceptor bean, even one nothing else injects. The startup validators inject the command buses,
which keeps the bus producer itself even in an application that injects no `CommandBus`. No
`@Unremovable` is needed on an application interceptor.

## Key Components

| Component | Description |
|---|---|
| `StreamRuneProducers` | CDI producers for the buses, stores, and interceptors |
| `ProjectionProducer` | Discovers `@ProjectionConfig` projections, builds runners |
| `FrameworkRunners` (`@Internal`) | The background runners as beans, one of each type in the application |
| `StreamRuneLifecycle` | Starts/stops projection runners, outbox poller, DLQ retry runner and the retention sweepers on `StartupEvent`/`ShutdownEvent`, and stops them when the container shuts down after a refused start |
| `SseEventFeedLifecycle` | With `streamrune.sse.enabled=true`: starts the `SseEventFeed` that publishes stored events to the SSE endpoint on `StartupEvent` and stops it on `ShutdownEvent`, or when the container shuts down after a refused start |
| `StreamRuneQuarkusProperties` | `@ConfigMapping` for `streamrune.*` properties |
| `StreamRuneRequestFilter` | JAX-RS `@Provider` that builds the `RequestContext`: `X-Trace-Id` / `X-Correlation-Id` (generated when missing), and the user id and `X-User-Role` (baggage `role`, trusted-gateway mode only) as `RequestIdentityPolicy` allows (see [Request identity](#request-identity)); aborts with `400` for an id the request edge refuses |
| `StreamRuneRequestIdentityValidator` | Startup observer: logs the request-identity mode once and refuses startup when a command bus authorizes against the request identity but requests can have no identity |
| `ProjectionIndexDeclarer` (`@Internal`) | Startup observer: declares every `ProjectionIndex` bean on the application's `ProjectionRepository` bean (the default read-model store's repository or its own) before the projection runners start; a refused key or a failed creation fails startup |
| `StreamRuneAuthorizationValidator` | Startup observer: refuses startup when a command bus registers `@RequireRole`/`@RequirePermission` commands without an `AnnotationAuthorizationInterceptor` in its chain |
| `CommandValidationStartupCheck` | Startup observer: with command validation enabled and no Bean Validation provider, refuses startup when a command bus registers a command that declares Jakarta constraints; otherwise logs one `WARN` naming registered interfaces and abstract classes that are not sealed, or one `INFO` line that command validation has nothing to check. With a command validation interceptor, the framework's or the application's, refuses startup when a registered command declares constraints the validator it holds does not know of, as `quarkus-hibernate-validator` does not know those of a class outside Quarkus' index |
| `StreamRuneRequestContextHolder` | Request-scoped holder carrying the parsed `RequestContext`; `ofCurrentRequest()` answers it for the request the calling thread serves, the source the command and query buses dispatch as (see [Request context propagation](#request-context-propagation)) |

## Request context propagation

JAX-RS filters cannot wrap the resource-method invocation, so the filter cannot bind the
`ScopedValue` for you. The filter parses headers into a `RequestContext` (generating a trace id /
correlation id when absent, `X-User-Role` placed into baggage under `role` in the trusted-gateway
mode only) and stores it in
`StreamRuneRequestContextHolder`. A request whose correlation id, trace id or user id the request
edge refuses is aborted with `400` instead, and the holder stays empty (see
[Request identity](#request-identity)). The user id is the identity authorization checks run against, so
it is never taken from the client unless you say so: it comes from the authenticated
`SecurityIdentity` when Quarkus Security is present, from `X-User-Id` only with
`streamrune.security.trust-user-id-header=true`, and is otherwise absent (see
[Request identity](#request-identity)). Only
allowlisted OpenTelemetry baggage keys (`streamrune.metadata.baggage-allowlist`; none by
default) reach the context, because baggage is written into every event's metadata.

**The command bus and the query bus bind it themselves.** The produced `VirtualThreadCommandBus` is
built with `StreamRuneRequestContextHolder::ofCurrentRequest` as its unbound-request-context source
(`VirtualThreadCommandBus.Builder#unboundRequestContext`): it answers the holder's context while a
CDI request context is active on the calling thread. The `QueryBus` bean is an
`UnboundRequestContextQueryBus` (`streamrune-runtime`) over the same source. Quarkus REST
activates a request's CDI request context on every thread it runs the request on — the event loop,
a worker thread, a virtual thread — so a command or a query a resource method dispatches, with
nothing bound around it, is authorized, audited and recorded as the request's caller. So are a command sent through `executeAsync` from the method and the commands of a saga
replay it runs (`SagaDeadLetterReplayer`). A dispatch with `StreamRuneContext.CURRENT` already bound
keeps its binding, and a dispatch with no request context active (a runner, a scheduled job, a
thread the application starts) runs without a context.

Two things stay yours. Code that reads the caller itself, outside a bus dispatch —
`Authorization.currentUserId()` or `StreamRuneContext.capture()` in a resource method before it
dispatches — binds the context with `StreamRuneRequestFilter.withContext(...)` /
`callWithContext(...)`, or reads `StreamRuneRequestContextHolder.context()`. And a bus you produce
yourself takes the same source: a `VirtualThreadCommandBus` is built with
`.unboundRequestContext(StreamRuneRequestContextHolder::ofCurrentRequest)`, and a `QueryBus` is
wrapped in `new UnboundRequestContextQueryBus(bus, StreamRuneRequestContextHolder::ofCurrentRequest)`.

## Lifecycle

`StreamRuneLifecycle` observes `StartupEvent` and starts whichever of these beans exist:
`MultiProjectionRunner`, `ScheduledProjectionRunner`, `OutboxPoller`, the outbox, inbox, saga
dead-letter and command dead-letter retention sweepers, and `DeadLetterRetryRunner`. On
`ShutdownEvent`, after the application's own observers of it (see "Stop order" below), it closes
them in reverse order, closes the subscription leadership and closes the `VirtualThreadCommandBus`
if it was created.

**The injected runner is the running one.** The container holds one framework runner of each type.
Inject it, optionally by name (`@Named("streamRuneMultiProjectionRunner")` and so on), or read it
from `StreamRuneLifecycle` (`multiProjectionRunner()`, `outboxPoller()`, …): both give the object
the framework starts. By name it is `null` when the application declares its own runner of the type.

- An injected runner is `null` when there is nothing for it to run, for example without a
  `CONTINUOUS` projection or with auto-discovery off. An accessor of `StreamRuneLifecycle` is
  `null` then too, and also before the framework's `StartupEvent` observer has run, after the
  shutdown, and when the application declares its own bean of the type.
- `start()` throws `IllegalStateException`, because the framework has started the runner. Called in
  your own `StartupEvent` observer it fails the application's start, also in one that runs before
  the framework's: the framework then refuses the start and names the call to remove.
- `stop()` or `close()` stops what runs. To rebuild a projection, call `stop()`, `reset(name)` and
  `start()` on the runner; `stop()` stops every projection of that runner, not only the one you
  rebuild, and `reset` throws `IllegalStateException` while the runner is started.
- A bean the runner is built with, a projection for example, injects
  `Instance<MultiProjectionRunner>` and calls `get()` when it uses the runner. Injected directly,
  each would need the other to exist first, and the start is refused with a message that says so.

**A refused start stops them too.** Quarkus fires no `ShutdownEvent` after a failed start, for
example when a startup check refuses it after the runners started (the saga parallelism check, or
an observer of your own). It still shuts the container down, and `StreamRuneLifecycle`,
`SseEventFeedLifecycle` and the saga compensation-retry sweepers' lifecycle then stop what they
started when the container fires `@BeforeDestroyed(ApplicationScoped.class)`: before it destroys
any application-scoped bean, the Agroal `DataSource` among them, so the runners stop while the
pool is still open and resign their leases. In production the process exits either way; in dev
mode and in a test JVM nothing the framework started outlives the failed start, and a live reload
does not start a second set.

**Stop order.** CDI notifies the observers of one event in ascending `@Priority`, and an observer
that sets none, a method annotated `@io.quarkus.runtime.Shutdown` among them, has
`Interceptor.Priority.APPLICATION + 500`. The framework's observers of `ShutdownEvent` and of
`@BeforeDestroyed(ApplicationScoped.class)` run in two steps around yours:

| Priority | What stops |
|---|---|
| `Interceptor.Priority.LIBRARY_BEFORE + 100` | The saga compensation-retry sweepers, before your observers: a sweeper of a saga whose subscription holds the lease follows that lease, and stops before your observer stops the subscription and gives the lease up: it ends the re-drive in flight and starts no other. The SSE event feed, which only publishes to the `SseEventPublisher` |
| `Interceptor.Priority.LIBRARY_AFTER + 500` | `StreamRuneLifecycle`, after your observers: its runners in reverse order, then the subscription leadership (the renew heartbeat stops and the held leases are resigned) and the `VirtualThreadCommandBus` |

Stop what you start in an observer at the default priority or at another value between the two: a
saga's subscription, or any subscription built with the leadership, then still holds its lease and
can still dispatch commands through the bus until its last batch ends, on a normal shutdown and
after a refused start alike. An observer at `Interceptor.Priority.LIBRARY_AFTER + 500` runs before
or after the framework's, in no fixed order, and one above it after the leadership and the bus
closed. A `SagaTimeoutRunner` follows the lease of its saga's subscription: stop it before the
subscription, in the same observer or in one at a lower priority, since two observers of one
priority run in no fixed order.

The framework's runners keep running while your observers run: the outbox poller still publishes,
and the projection runners still read and write. Do not close in those observers what the runners
use, such as the `OutboxPublisher`'s client, a `DataSource` or the client of a crypto engine; close
it in its disposer or its `@PreDestroy` method, or in an observer above
`Interceptor.Priority.LIBRARY_AFTER + 500`.

**Stop what you start on `StartupEvent` the same way.** A subscription, a `SagaTimeoutRunner` or a
runner the application builds in a `StartupEvent` observer and stops on `ShutdownEvent` outlives a
refused start in dev mode and in a test JVM, and keeps using the closed container. Stop it as well
from an observer of `@BeforeDestroyed(ApplicationScoped.class)` on an `@ApplicationScoped` bean
(with `notifyObserver = Reception.IF_EXISTS`), as the framework does, at a priority between the two
of the table above. Make the stop idempotent, since after a normal shutdown it runs after the
`ShutdownEvent`, and safe when nothing was started, since a start can be refused before your
`StartupEvent` observer ran. A `@PreDestroy` method is only a fallback: Arc destroys the
application-scoped beans in no fixed order, so it may run after the `DataSource` closed (the lease's resign then fails and
the lease lingers until its TTL), and a `@Singleton` bean's runs after every application-scoped
bean is gone, in an order unspecified against the framework's stores.

**Your own runner replaces the framework's.** When the application declares its own bean of any of
these runner types (a plain `@Produces DeadLetterRetryRunner`, say), the framework neither builds
nor starts its default of that type, and it does not start yours either: you start and stop it
(for example from your own `StartupEvent`/`ShutdownEvent` observers). Spring
(`@ConditionalOnMissingBean`) and Micronaut (`@Requires(missingBeans = ...)`) behave the same. On
Quarkus, stop it on a refused start too, as described above.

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
committed batch, so with `streamrune.query-cache.enabled=true` (read when the application is built) the
cached answers its events invalidate are evicted on the application instance that processed the
batch; other instances serve theirs until the TTL. Without a `CacheInvalidator` bean it runs without
eviction and the start logs one `INFO` line. See
[Query cache](../../docs/guide/advanced/query-cache.md#framework-integration).

**Where each projection checkpoints.** The integration produces the default read-model store, a
`PostgresReadModelStore` named `postgres` (a `ReadModelStore` bean
`@Named("streamRuneDefaultReadModelStore")`) on your `DataSource`: read models in `<name>_view`
tables, their checkpoints beside them in `readmodel_checkpoint`. The injectable
`ProjectionRepository` bean is that store's repository. Each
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
on; unset, it follows `streamrune.event-store.schema.auto-initialize`. Arc creates the store when
the first bean that needs it is created — in an application with projections, the projection
runners' producers on the startup event.

**Several read-model stores.** Every `ReadModelStore` bean you produce is a routing target beside
the default store, named by its `name()`. The default store is replaced only by name: a
`ReadModelStore` bean whose `name()` is `postgres` takes its place, and the default store is then
never created, so its database is never touched; a store of any other name is added beside it. The
`ProjectionRepository` bean is the repository of the store named `postgres` — the default one, or
yours — and another store's repository is reached through its `ReadModelStore` bean. Two stores
with the same name, or over the same repository (equal `writeTargetIdentity()`), fail the start
when the stores are collected. Each `ProjectionIndex` bean is declared on the store its projection
is routed to; an index for a projection routed to no store (the subscription checkpoint, an
`INLINE` projection, or none registered) goes to the `ProjectionRepository` bean. Quarkus always
provides a `DataSource` bean, so the default store exists even in an application that uses no
database: such an application produces its own `ReadModelStore` bean named `postgres` (an
in-memory one, for instance), or the start fails saying so when the default store cannot read the
database's server version.

**An `INLINE` projection must not need the command bus when it is created.** The command bus is
built from the `INLINE` projection beans, so a `@Singleton` or `@Dependent` `INLINE` projection
that injects `CommandBus`, directly or through another bean, can be created neither before nor
after it, and the start is refused, naming the projection. Make the projection `@ApplicationScoped`
(its client proxy creates it when it is first used), or inject `Instance<CommandBus>` and resolve
the bus when the projection dispatches a command. A `CONTINUOUS` or `SCHEDULED` projection whose
class shows its `@ProjectionConfig` is not created while the bus is built, so it may inject the
bus.

## Native image on 1.0.0

With `streamrune-quarkus` `1.0.0` and the Flyway 12.0.0 of the Quarkus 3.40 BOM (`enforcedPlatform`,
or Maven), a native image builds and ends at startup with `Provider
org.flywaydb.core.internal.publishing.PublishingConfigurationExtension not found`. Add this file to
the application as
`src/main/resources/META-INF/native-image/<groupId>/<artifactId>/reachability-metadata.json`, or its
two entries to the `reflection` list of the one you have there:

```json
{
  "reflection": [
    {
      "type": "org.flywaydb.core.internal.publishing.PublishingConfigurationExtension",
      "allDeclaredFields": true,
      "methods": [
        { "name": "<init>", "parameterTypes": [] },
        { "name": "isPublishResult", "parameterTypes": [] },
        { "name": "setPublishResult", "parameterTypes": ["boolean"] },
        { "name": "isCheckDriftOnMigrate", "parameterTypes": [] },
        { "name": "setCheckDriftOnMigrate", "parameterTypes": ["boolean"] }
      ]
    },
    {
      "type": "org.flywaydb.core.internal.jdbc.ErrorOverrideInitializerStub",
      "methods": [{ "name": "<init>", "parameterTypes": [] }]
    }
  ]
}
```

A later version registers both classes itself; remove the entries when you upgrade.

## Known Limitations

- **Requires Quarkus REST** for `SseController` and for the `403` answer to a
  [denied request](#denied-requests). RESTEasy Classic runs `StreamRuneRequestFilter` but maps no
  denial. Without a JAX-RS extension all three are inert.
- **Call StreamRune outside `@Transactional`.** The stores commit their own writes on the
  connection they borrow from the Agroal pool. Inside a JTA transaction Agroal enlists that
  connection and refuses the commit, so a command, an outbox replay or skip, or a dead-letter
  discard called from a `@Transactional` method fails and breaks the surrounding transaction.
  Start the call outside the transaction, or on its own thread.
- **A proxied `BaseProjection` needs `quarkus.arc.transform-unproxyable-classes=true`** (the
  Quarkus default). `BaseProjection.process(List, ProjectionRepository)` is final; a
  `BaseProjection` subclass that is normal-scoped (`@ApplicationScoped`) or carries an interceptor
  binding gets a generated client proxy or interceptor subclass, and Quarkus can generate it only
  by removing that `final` at build time. With the property set to `false` the build fails because
  the proxy cannot be created.
- **Crypto engine selection is build-time** — `streamrune.crypto.filesystem.enabled` and the
  `postgres`, `vault` and `aws` switches are read by `@IfBuildProperty`; overriding one to `false` at
  runtime fails fast at startup.
- **Commands in another module need Quarkus' index** — `quarkus-hibernate-validator` knows the
  constraints of the classes in Quarkus' index only: the application's own, and those of a
  dependency with a Jandex index or a `META-INF/beans.xml`. Index the module that compiles the
  commands (`quarkus.index-dependency.domain.group-id=com.example`,
  `quarkus.index-dependency.domain.artifact-id=domain`), and the module of each supertype that
  declares their constraints; a registered command whose constraints the validator of the command
  validation interceptor (the framework's or the application's) does not know of refuses the start,
  naming the command.
- **Command validation in a native image** — without `quarkus-hibernate-validator`,
  `CommandValidationStartupCheck` reads a command type's constraints by reflection, which in a
  native image sees only what the image registers: a command type whose fields are not registered
  for reflection is treated as declaring no constraint, and the start goes on. Keep the extension,
  or register the command types for reflection.
- **Native image** — `StreamRuneReflectionConfig` registers the framework's own value types
  and records, and the module
  ships `META-INF/native-image/org.streamrune/streamrune-quarkus/reachability-metadata.json` with the
  HikariCP metadata the framework's dedicated LISTEN and lock connections need (the event store
  borrows from your Agroal pool; Quarkus ships no HikariCP metadata; without
  it `new HikariDataSource(config)` copies an empty configuration and startup fails with *Failed to
  initialize pool: null*), and with the Flyway migration scripts schema auto-initialization reads by
  name (`db/streamrune-migration/*.sql`, `db/readmodel-migration/*.sql`, `db/crypto-migration/*.sql`, Flyway's `version.txt`) as
  resources. A second directory, `META-INF/native-image/org.streamrune/streamrune-quarkus-flyway`,
  holds what Flyway reaches by name when it initializes the schema; a Quarkus build registers no
  `ServiceLoader` provider on its own and does not apply the GraalVM reachability-metadata
  repository, so without it the binary fails at startup inside Flyway. Its
  `reachability-metadata.json` registers the `META-INF/services` file Flyway reads its plugins
  from and every plugin that file names (the PostgreSQL database type among them), the declared
  fields of the configuration extensions Flyway copies field by field, and the SLF4J log creator
  Flyway instantiates from its class name (`streamrune-postgres` tells Flyway to log through
  SLF4J). Its `native-image.properties` initializes Flyway's `InsertRowLock` at run time: Quarkus
  initializes classes at image build time, and that class keeps a `java.util.Random` in a static
  field, which native-image refuses in the image heap. `FlywayNativeImageMetadataTest` checks the
  list against the Flyway the framework is built with and against the one the Quarkus BOM manages.
  On `1.0.0` the list lacks two classes of the BOM's Flyway: see
  [Native image on 1.0.0](#native-image-on-100). An application that adds a Flyway module of its own
  (another database type) registers that module's plugins the same way, or sets
  `quarkus.native.auto-service-loader-registration=true`: `ServiceLoader` refuses the lookup when
  a service file names a provider the image cannot load. The module also carries a native-image
  substitution for Flyway's class-path scanner
  (`org.streamrune.quarkus.graal`): Quarkus links every class at build time, and since Flyway 13 a
  `Flyway` instance reaches that scanner, whose JBoss VFS and OSGi branches need optional Flyway
  dependencies (`jboss-vfs`, `org.osgi.core`), so the build failed with *Discovered unresolved
  type during parsing: org.jboss.vfs.VirtualFileFilter*. The substitution leaves out those two
  branches, which a native image's class path can never take, and keeps Flyway's others; nothing
  changes on the JVM. A second substitution in the same package applies only to an image without
  Agroal (an application that produces its own pool, such as a HikariCP pool on SQLite): it replaces
  the methods of `AgroalAccess`, the only way into the code that reads an Agroal datasource's
  configuration, so the image builder never parses an Agroal type the class path does not have.
  For `streamrune.backend=sqlite` the same metadata file registers the two SQLite backend classes
  (loaded by name), the SQLite schema series as resources, the instance guard's four foreign
  downcalls, and the constructor of the driver class `org.sqlite.JDBC`: a Quarkus native image is
  built without GraalVM's service-loader feature, so the application's HikariCP pool names its
  driver class (`setDriverClassName("org.sqlite.JDBC")`), which HikariCP creates by name through
  that constructor. The image of such an application holds the PostgreSQL driver as well, since the
  backend is a run-time setting: a third directory, `streamrune-quarkus-postgresql`, initializes the
  driver's `LazyCleanerImpl` at run time, as `quarkus-jdbc-postgresql` does for an application that
  has it. See the SQLite guide's "Native access and native image". The application registers its own records with
  `@RegisterForReflection`.
  **Sealed command/event interfaces need a `{"type": "…"}` entry in the application's
  `META-INF/native-image/<groupId>/<artifactId>/reachability-metadata.json`**:
  `@RegisterForReflection` on a sealed type writes a legacy `reflect-config.json` entry without its
  permitted subclasses, so the image reports the type as sealed with none, and the event type
  registry's `registerSealed(Root.class)`, the command bus — which names every command of a
  registered sealed root each time it is built, with or without `AnnotationAuthorizationInterceptor`
  or a dead-letter runner — and the `@Encrypted` / authorization startup checks refuse to start the
  application (see Quickstart §10). The demo's `quarkus-app` does exactly this and its
  native smoke test replays a dead-lettered command through its sealed root.
