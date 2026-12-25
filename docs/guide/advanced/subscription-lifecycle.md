# Subscription Lifecycle

## When to use

Use `SubscriptionLifecycle.pause()` / `resume()` when you need controlled back-pressure: during a maintenance window, a downstream flush, or a rate-limit enforcement.

Use `close()` for permanent shutdown — the subscription cannot be resumed after `close()`.

Do **not** pause subscriptions for long periods — accumulated events will be delivered in a burst on `resume()`.

Do **not** use `SubscriptionLifecycle` if you just want to stop permanently — use `EventSubscription.close()` instead.

## How it works

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> RUNNING : start()
    RUNNING --> PAUSED : pause()
    PAUSED --> RUNNING : resume()
    RUNNING --> STOPPED : close()
    PAUSED --> STOPPED : close()
    RUNNING --> STOPPED : unrecoverable Error / read-poison bound / refused start (see Failure handling)
```

`SubscriptionLifecycle` extends `EventSubscription` with `pause()`, `resume()`, and `state()`.

`SubscriptionLifecycleState` values: `CREATED`, `RUNNING`, `PAUSED`, `STOPPED`.

`PollingEventSubscription` implements `SubscriptionLifecycle`. Uses `AtomicReference<SubscriptionLifecycleState>` for thread-safe state transitions.

`pause()` interrupts the polling virtual thread. One extra batch may be delivered after `pause()` returns — callers must tolerate at-least-once delivery.

`pause()` and `close()` interrupt the polling thread to cut its sleep or a read short, never a delivery: the listener call and the checkpoint save that follows it run with the interrupt held back, and it is delivered once the page is done. On a virtual thread an interrupt fails every blocking socket call made while the flag is set, so an interrupt landing in the delivery would fail the listener's own database writes (a projection runner commits its batch there) and the checkpoint save, and the page would be delivered again. `close()` waits for the delivery in flight (up to 30 seconds). `PostgresNotificationSubscription.close()` and `StreamEventSubscription.close()` hold their interrupt back the same way. The projection runners stop the same way: `ContinuousProjectionRunner.close()`, `MultiProjectionRunner.stop()` and `ScheduledProjectionRunner.stop()` let a batch being committed, an error strategy's dead-letter write or checkpoint advance, the takeover epoch stamp and the leadership resign finish before the interrupt reaches the thread, so a batch in flight commits instead of being skipped or dead-lettered and the lease is released at once instead of expiring at its TTL.

`resume()` starts a new virtual thread named `streamrune-poll-{subscriptionName}`.

A saga subscription (built with `.sagaRunner(runner)`) ends a page when its slowest saga ends: the runner steps the sagas of a page in parallel (see [Parallel steps](saga.md#parallel-steps)) and returns only when every one of them ran to its end, so the checkpoint, `pause()` and `close()` wait for the page as they do for any listener. A `close()` called from inside a saga step at a parallelism above 1 runs on a worker thread, which the subscription does not recognise as its listener's thread; it waits for the page's join, up to its 30-second close timeout. Give the subscription a fetch size of at least four times the runner's parallelism.

`close()` uses `AtomicReference.set()` (not CAS) — wins regardless of concurrent `pause()` calls. Transitions to `STOPPED` permanently.

## Where a subscription starts

A subscription that has never run has no checkpoint. Its builder says where it begins:

```java
PollingEventSubscription mails = PollingEventSubscription.builder()
    .subscriptionName(SubscriptionName.of("order-mails"))
    .eventStore(eventStore)
    .offsetStore(offsetStore)
    .listener(events -> sendMails(events))
    .startAt(StartPosition.HEAD)      // only events appended from now on
    .config(SubscriptionConfig.DEFAULT)
    .build();

mails.start();
GlobalOffset begun = mails.awaitBegun(Duration.ofSeconds(30)).orElseThrow();
```

| `startAt(...)` | A subscription that has never begun | One that has begun |
|---|---|---|
| `StartPosition.HEAD` | Delivers only the events appended after its start is recorded | Goes on from its checkpoint |
| `StartPosition.BEGINNING` | Delivers every stored event | Goes on from its checkpoint |
| not called | As `BEGINNING`. A saga's subscription is refused when the event store holds history, see [below](#a-saga-states-its-start) | Goes on from its checkpoint |

`PollingEventSubscription`, `HybridEventSubscription`, `PostgresNotificationSubscription` and `StreamEventSubscription` take the option. A projection takes it at its registration, see [Where a projection starts](../concepts.md#where-a-projection-starts).

**The start is recorded once.** The subscription records the offset it begins after in the column `start_offset` of its checkpoint, before its first read, and every later start of any instance goes by that row. When several instances start together, the first one to record a start decides, whatever the others state. An instance that stops before the start is recorded leaves nothing behind, and the next one takes the head of that later moment. A store that does not answer fails no `start()`: the subscription delivers nothing and tries again with its usual backoff.

**Wait for the start before you accept commands.** The head is read in the poll loop, after `start()` returned. An event appended before that is below the head and is not delivered. `awaitBegun(timeout)` waits until a start is recorded, by this instance or another one, and returns its offset; it is empty after the timeout and when the subscription stopped or runs without a recorded start. Call it before the application opens its web server.

**`HEAD` does not move a subscription that has begun.** One whose checkpoint has no recorded start logs a `WARN` at every start, with the checkpoint it goes on from. One that began at offset `0` logs an `INFO`: that is the first event, or the head of an event store that was empty, and the two cannot be told apart. To begin again at the head on purpose, stop the subscription on every instance, call `offsetStore.discard(ProjectionName.of("order-mails"))` and start it again. `discard` deletes the checkpoint, so the option applies; `reset` moves the checkpoint to the first event and records that as the start, so the subscription replays everything and `HEAD` stays without effect.

**Upgrading from `1.0.0`.** Every checkpoint of the upgraded database counts as begun at the first event. Finish the rollout on every instance before you configure `HEAD` or add a subscription that uses it, and do not reset a checkpoint from a `1.0.0` instance in between: that release records no start, so a checkpoint it leaves at `0` looks like one that never began, and `HEAD` would skip its events.

**A custom `OffsetStore`** has to implement `beginAt`, `startOffset` and `discard` for `HEAD`, and an `OffsetStore` that wraps another one has to forward them. Without `beginAt` a subscription that states `HEAD` and has no checkpoint stops with the message `cannot record a start` and delivers nothing. Every other subscription runs over such a store by its checkpoint alone. An `EventStore` has to implement `lastGlobalOffset()` for `HEAD`.

### A saga states its start

A saga that begins on a store with history handles every past event as if it happened now and sends its commands for each. So a saga's subscription (built with `.sagaRunner(runner)`) that states no position, has no recorded start and no checkpoint above 0 does not start on history. It delivers nothing, logs one `ERROR` that names the two positions, stops, and its health entry reads `DOWN`; `startRefusal()` returns the exception. Only the instance that leads decides this, so a standby waits. A saga that has run before is not affected.

**History is an event recorded before this process started, by more than one hour.** The subscription compares the timestamp of the oldest stored event with the start of the process. Events that the application itself appends while it starts are therefore not history, in whatever order its parts start: the saga handles them from the first one, records its start and logs one `WARN` that asks for a stated start. The hour covers clocks that differ between instances and a job that fills a new system shortly before the application starts; it is not configurable, because `startAt` is the setting. A new saga on a store younger than that hour begins at the first event with the `WARN`. An event with a timestamp in the future is not history; one with a placeholder such as `1970-01-01` is.

- **A new saga in a running system:** `startAt(StartPosition.HEAD)`. An event that correlates to a saga which would have started before the head finds no saga state. It is dropped and counted in `streamrune.saga.event_dropped`.
- **A saga of a new application:** `startAt(StartPosition.BEGINNING)`. It can be left out, and stating it saves the `WARN`. State it when the application starts on events loaded from outside with their old timestamps.
- **During the rollout from `1.0.0`:** deploy a new saga only when no `1.0.0` instance runs. A refused leader gives its lease back, and a `1.0.0` instance that takes it handles the whole history.
- **A restored database without its checkpoints:** see [Restarting after a restore](../production.md#backup-restore-and-disaster-recovery).

The rule covers a subscription built with `.listener(runner.asEventListener())` too. A listener of your own that wraps it is a plain listener: it is not refused and begins at the first event.

## Failure handling

A transient error during a poll — an event-store hiccup, a listener throwing a `RuntimeException` — does **not** stop the subscription. The poll loop is a `ResilientPollLoop`: it logs the failure, sleeps with capped exponential backoff plus jitter, and retries. The subscription stays `RUNNING` throughout; the offset is not advanced past the failed batch, so the retry re-delivers it. Nothing shortens the backoff: an append signal or a LISTEN/NOTIFY notification of a `HybridEventSubscription` ends only the idle wait between two polls that succeeded, and one that arrives during the backoff is served by the retry that ends it, which reads to the head of the stream. `PostgresNotificationSubscription` waits out the same backoff after a failed poll.

A read of the event stream that fails — the store cannot be reached, or one event of the page cannot be read: its type is not registered, its payload does not bind, an upcaster throws — fails the whole page, so the subscription stays at the checkpoint before that page and retries the read. `consecutiveReadFailures()` counts the reads that failed in a row (`0` once a read succeeds, whether or not it found events, and while the subscription stands by for its lease), and a subscription built with `.healthContributor(contributor)` counts them as errors of its health entry, which reads `DEGRADED` until a read succeeds. The first failed read at a checkpoint is logged at `WARN` with that checkpoint. Once a deployment makes the event readable, the subscription goes on from its checkpoint by itself; the production guide describes how to [skip an event that cannot be made readable](../production.md#subscription-resilience-configuration).

A transient poll error never moves the subscription to `STOPPED`, so there is **no** need for an external watchdog that restarts it after a `RuntimeException`. `STOPPED` is entered in exactly four ways:

- **`close()`** — the normal, terminal shutdown.
- **An unrecoverable `java.lang.Error`** escaping the poll loop (an `AssertionError`, a `LinkageError` from a missing dependency, a `StackOverflowError`). It is not retryable, so the subscription logs it at ERROR and stops terminally rather than leaving a dead poll thread that still reports `RUNNING`.
- **The read-poison bound, when enabled.** With `Builder.readPoisonBound(n)` set above `0`, `n` consecutive *deterministic* read failures at the same checkpoint — an event that can never be deserialized, such as an unregistered type or a corrupt payload — stop the subscription, and `readPoisonError()` returns the `ProjectionReadPoisonException` naming the cause. The default is `0`: a standalone `PollingEventSubscription` retries such a read, reporting it as above, until the event can be read. The projection runners opt in (`ContinuousProjectionRunner` passes its own read-poison limit, 5 by default), so a poisoned event halts the projection and turns its health `DOWN`. Keep the default on a leased subscription, a saga's above all: every replica reads the same event, so each one that takes the lease stops at the bound in turn, the health of every replica then reads `DOWN`, and no replica holds the lease — none claims the saga type's deadlines.
- **A start that is refused.** A saga's subscription that has to state its start, or a subscription that states `HEAD` over a store that cannot record it, stops before its first read, and `startRefusal()` returns the reason. See [Where a subscription starts](#where-a-subscription-starts).

`start()` accepts only a `CREATED` subscription, so a `STOPPED` `PollingEventSubscription` cannot be restarted — fix the cause and build a new instance.

The per-stream `StreamEventSubscription` applies the same bound **by default** (`StreamEventSubscription.DEFAULT_READ_POISON_BOUND`, 5; `readPoisonBound(0)` disables it). After a bound stop its `isRunning()` is `false` and `readPoisonError()` reports the cause; unlike `PollingEventSubscription` it may be `start()`ed again once the offending event is repaired (a fresh start resets the poison streak). It is not a `SubscriptionLifecycle`, so it cannot be registered with `SubscriptionHealthContributor` — a standalone `StreamEventSubscription` has no health surface; monitor `isRunning()`, `readPoisonError()` and `consecutiveFailures()` yourself.

To surface a "degraded but still running" status, read `consecutiveFailures()`: it returns the number of consecutive failed poll cycles (`0` when the last cycle succeeded). A sustained non-zero value means the subscription is retrying and downstream events are lagging — alert on it, but do not restart the subscription.

```java
int failures = sub.consecutiveFailures();
if (failures > 0) {
    log.warn("Subscription '{}' degraded: {} consecutive failures (still RUNNING, retrying)",
        "order-projection", failures);
}
```

## Quick example

```java
PollingEventSubscription sub = PollingEventSubscription.builder()
    .subscriptionName(SubscriptionName.of("order-projection"))
    .eventStore(eventStore)
    .offsetStore(offsetStore)
    .listener(events -> process(events))
    .healthContributor(healthContributor)   // the integration's SubscriptionHealthContributor bean
    .config(SubscriptionConfig.DEFAULT)
    .fetchSize(100)
    .build();

sub.start(); // CREATED → RUNNING

sub.pause(); // RUNNING → PAUSED
System.out.println(sub.state()); // SubscriptionLifecycleState.PAUSED

sub.resume(); // PAUSED → RUNNING

sub.close(); // RUNNING → STOPPED
```

## Full example

```java
SubscriptionConfig config = SubscriptionConfig.pollingOnly(Duration.ofSeconds(2));

PollingEventSubscription sub = PollingEventSubscription.builder()
    .subscriptionName(SubscriptionName.of("inventory-saga-subscription"))
    .eventStore(eventStore)
    .offsetStore(offsetStore)
    .sagaRunner(runner)
    .startAt(StartPosition.BEGINNING)       // see "Where a subscription starts"
    .healthContributor(healthContributor)   // listed in the health check, paused or not
    .config(config)
    .fetchSize(50)
    .build();

sub.start();

// In a health-check callback:
if (downstreamUnavailable()) {
    if (sub.state() == SubscriptionLifecycleState.RUNNING) {
        sub.pause();
    }
} else {
    if (sub.state() == SubscriptionLifecycleState.PAUSED) {
        sub.resume();
    }
}

// When the application shuts down (see "Stopping on shutdown" below):
sub.close();
```

## Stopping on shutdown

A subscription your application builds is yours to stop: no integration stops it. The same holds for a `SagaTimeoutRunner` and for a runner you build and start. Until the page in flight ends, a subscription may still need its lease, the command bus and the `DataSource`, so it has to stop while all three are still there.

### With an integration

Stop it from the integration's lifecycle, which says when the framework stops what a subscription uses. Do not use a JVM shutdown hook for this. A deployed application's context is closed from a shutdown hook too, and the JVM runs shutdown hooks at the same time, in no order. A hook of your own can therefore run while the framework is resigning the leases or closing the command bus, or after the pool has closed.

| Integration | Close your subscription from | Details |
|---|---|---|
| Spring | `stop()` of a `SmartLifecycle` bean in a phase above `RunnerLifecycle.PHASE` | [Spring README, "Lifecycle"](../../../streamrune-integration/streamrune-spring/README.md#lifecycle) |
| Quarkus | an observer of `ShutdownEvent`, and for a refused start an observer of `@BeforeDestroyed(ApplicationScoped.class)`, both at a priority between the two steps in which the framework stops | [Quarkus README, "Lifecycle"](../../../streamrune-integration/streamrune-quarkus/README.md#lifecycle), under "Stop order" |
| Micronaut | an `ApplicationEventListener<ShutdownEvent>` | [Micronaut README, "Lifecycle"](../../../streamrune-integration/streamrune-micronaut/README.md#lifecycle) |

A saga's `SagaTimeoutRunner` follows the lease of the saga's subscription: close it first, then the subscription. A timeout runner that is closed while the subscription still leads logs a `WARN` naming the saga type; during a shutdown that line is expected.

The framework's own runners are still running while your application closes its subscriptions there, so do not close in the same place what they use, such as the `OutboxPublisher`'s client, a `DataSource` or the client of a crypto engine. Under Spring and Micronaut the framework's compensation-retry sweepers also stop after your subscription; the two READMEs say what that means.

### Without an integration

An application you wire by hand has to stop everything itself. A JVM shutdown hook is the place for it when nothing else owns the application's lifecycle. Register **one** hook that closes the components one after another; two hooks run at the same time. Close what your application has of this list, from the top:

1. Whatever gives the application new work: the HTTP server, message consumers, your own schedulers.
2. The background drivers of your sagas, every `SagaCompensationRetrySweeper` and `SagaTimeoutRunner`. They follow the lease of the saga's subscription, so they stop while the subscription still holds it. (The `WARN` a timeout runner logs then is expected, as above.)
3. Your subscriptions, then an `SseEventFeed` and its `SseEventPublisher`.
4. The other background runners: `DeadLetterRetryRunner` (it dispatches commands), the retention sweepers, `OutboxPoller` and the projection runners. With the `StreamRune` facade, `streamRune.stopProjections()` stops the facade's projections here.
5. `SubscriptionLeadership`. Closing it resigns the held leases, so it comes after everything that works under one.
6. The `VirtualThreadCommandBus`. It refuses new commands and waits for those in flight. With the facade, `streamRune.close()` takes this place and the next: it closes the facade's command bus, then the event store it created from a factory, and the event store factory when the facade retains a closeable one.
7. The event store, when you built it yourself: `PostgresEventStore.close()`. In group-commit mode it fails the appends still queued, waits for the batch in flight and ends the batcher thread; in single-flight mode it releases nothing. A store a `BackendStores` bundle created is closed with the bundle.
8. A `BackendStores` bundle, if you opened one. It closes every `AutoCloseable` it built and releases what it holds itself, such as the guard on a SQLite file. A leadership that `stores.leadership(...)` gave you is one of those: step 5 has then closed it early, which is harmless.
9. What all of the above used: the outbox publisher's client, a crypto engine, a locker that owns its pool, and last the connection pool behind the `DataSource`.

The hook below closes one component per call. Here `commandBus` is the `VirtualThreadCommandBus` (the `CommandBus` interface has no `close()`), `eventStore` is the `PostgresEventStore` that `PostgresEventStoreFactory.create()` returned (the `EventStore` interface has none either; leave the line out when the bundle created the store), `pool` is the connection pool itself, such as a `HikariDataSource` (`javax.sql.DataSource` has none either), and `httpServer` is the JDK's `HttpServer`:

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    close("HTTP server", () -> httpServer.stop(5));                   // 1
    close("compensation-retry sweeper", compensationSweeper::close);  // 2
    close("saga timeout runner", timeouts::close);                    // 2
    close("saga subscription", sagaSubscription::close);              // 3
    close("dead-letter retry runner", deadLetterRetryRunner::close);  // 4
    close("outbox poller", outboxPoller::close);                      // 4
    close("projections", projectionRunner::close);                    // 4
    close("subscription leadership", leadership::close);              // 5
    close("command bus", commandBus::close);                          // 6
    close("event store", eventStore::close);                          // 7
    close("backend stores", stores::close);                           // 8
    close("connection pool", pool::close);                            // 9
}));
```

```java
private static void close(String name, AutoCloseable component) {
    try {
        component.close();
    } catch (Exception e) { // one failed close must not skip the rest
        log.warn("Failed to close the {}", name, e);
    }
}
```

A `close()` can block. The subscriptions, the runners, the sweepers and the command bus each wait up to 30 seconds for the work in flight (a `MultiProjectionRunner` does so for each of its projection threads), and the command bus throws `IllegalStateException` if commands are still running after that. The hook closes one component after another, so in the worst case those waits add up: give the process a termination grace period that covers them. No hook runs when the process is killed (`kill -9`, a crash, `Runtime.halt`): a lease then stays until its TTL expires, and a page whose checkpoint was not saved is delivered again. A plain Java application on SQLite finds its wiring in [SQLite: Plain Java](../sqlite.md#plain-java).

## Configuration

```java
// Default: LISTEN/NOTIFY enabled, 5s polling, 1s jitter
SubscriptionConfig.DEFAULT

// Polling-only, custom interval
SubscriptionConfig.pollingOnly(Duration.ofSeconds(3))

// Full constructor
new SubscriptionConfig(
    true,                      // listenNotifyEnabled
    Duration.ofSeconds(5),     // pollingInterval
    Duration.ofSeconds(1)      // pollingJitter
)
```

All three integrations bind the **same** keys — `StreamRuneQuarkusProperties`'s class javadoc states this explicitly ("the same keys as the Spring and Micronaut integrations, so configuration is portable across runtimes"). `pollingInterval`/`pollingJitter` are `Duration`s on all three, kebab-cased to `polling-interval`/`polling-jitter`:

Defaults are written as the [configuration reference](../configuration.md#how-defaults-are-written) describes.

| Setting | Spring | Quarkus | Micronaut | Default |
|---|---|---|---|---|
| Polling interval | `streamrune.polling-interval=5s` | `streamrune.polling-interval=5s` | `streamrune.polling-interval: 5s` | 5s |
| Polling jitter | `streamrune.polling-jitter=1s` | `streamrune.polling-jitter=1s` | `streamrune.polling-jitter: 1s` | 1s |
| Health lag threshold (lag at which a running subscription reads `DEGRADED`; lag never reads `DOWN`) | `streamrune.subscription.health.lag-threshold=1000` | `streamrune.subscription.health.lag-threshold=1000` | `streamrune.subscription.health.lag-threshold: 1000` | 1000 |

## Caveats

- At-least-once delivery: one extra batch may be delivered after `pause()` returns. Listeners must be idempotent.
- After `resume()`, there is a brief window where both old and new threads may deliver duplicate events. A leased subscription (below) has no such window: its `resume()` waits for the paused thread to leave its page (up to 30 seconds) before it takes the lease again and starts a new thread. The exception is a `resume()` called from inside the listener: it cannot wait for the page it runs in, so it resigns the lease before that page's checkpoint is saved and takes it again at once.
- A leased subscription's `pause()` hands its lease over after the page in flight: the lease is resigned once the poll thread has saved that page's checkpoint, so a standby on another replica takes over the delivery while this one is paused.
- `close()` is terminal — create a new instance if you need to restart.
- Calling `pause()` when not `RUNNING`, or `resume()` when not `PAUSED`, throws `IllegalStateException`.
- The LISTEN/NOTIFY hybrid mode is the default. Use `SubscriptionConfig.pollingOnly()` only if `pg_notify` is not available (e.g., PgBouncer in transaction pooling mode) — it disables push and falls back to polling. `pollingOnly()` addresses only the push path; there is nothing else to fix here, since single-active-consumer leadership does not depend on a session-stable route to Postgres — it is a DB-clocked lease (not a session-scoped advisory lock) and is correct under any pooling mode, including PgBouncer transaction mode. See the [Multi-replica leadership](#multi-replica-leadership-and-standby) section and the production guide, whose PgBouncer note also covers the pooler settings that are not about leadership (prepared statements, session-level settings, schema migration).
- A `NOTIFY` follows the commit of an append, it is not part of it: the event store sends at most one every 20 ms, with the newest committed offset, after the append gave its connection back (an idle store sends it at once). It is best effort, so the polling interval stays the bound on how late an event can arrive. With more than about nine busy event stores (usually one per application instance) on one database the channel can carry more notifications than its listeners keep up with; push delivery then lags and polling covers it.
- On PostgreSQL, the integrations' `AppendSignal` bean is a `PostgresAppendSignal`: one `LISTEN` connection per application whose `NOTIFY` wake-ups reach the projection runners, the saga subscriptions, the outbox relay and the SSE feed, and a subscription you build with `.appendSignal(signal)` over that bean. A wake-up only ends the idle wait, so a standby for its lease is not woken and a paused subscription stays paused; `streamrune.subscription.listen-notify.enabled=false` makes the bean `NOOP`. See [Push delivery](../production.md#push-delivery-listennotify).
- On SQLite, a subscription built with `.appendSignal(stores.appendSignal())` (the integrations do it) is woken by each committed append of the process and polls on its own thread, at most every 10 ms; the interval stays the bound. On PostgreSQL `BackendStores.appendSignal()` is `NOOP`, and the integrations' `AppendSignal` bean is a `PostgresAppendSignal` that wakes the same subscriptions on the event store's `NOTIFY`, no sooner than `streamrune.subscription.listen-notify.min-interval` (default `250ms`) after a subscription's last read, unless `streamrune.subscription.listen-notify.enabled=false` (see [Push delivery](../production.md#push-delivery-listennotify)). See [SQLite](../sqlite.md#polling-woken-by-each-append).
- A transient poll error keeps the subscription `RUNNING` (logged + retried with backoff), so `state()` alone will not reveal a degraded subscription. Monitor `consecutiveFailures()` for that, or the subscription's health entry, which counts failed pages and failed reads — and `readPoisonError()` if you enabled the read-poison bound.

## Multi-replica: leadership and standby

`PollingEventSubscription`'s `SubscriptionLifecycleState` (above) tracks whether *this instance* is paused, running, or stopped — it says nothing about whether more than one instance is safe to run for the same name. Projection runners (`ContinuousProjectionRunner`/`MultiProjectionRunner`, `ScheduledProjectionRunner`) layer a second, orthogonal state — `ProjectionState` — on top for exactly that: single-active-consumer coordination across replicas.

`ProjectionState` adds `STANDBY` alongside `PENDING`/`CATCHING_UP`/`LIVE`/`ERROR`/`STOPPED`: a runner reports `STANDBY` whenever another instance currently holds the lease for its projection/subscription name, meaning this runner does not read, process, or advance the offset. It periodically retries `SubscriptionLeadership.tryAcquire(name)` at poll-interval cadence and takes over automatically — at most `lease-ttl` after the current leader stops renewing (default 15s; see the production guide). A `STANDBY` runner is still registered with `SubscriptionHealthContributor` (it maps to `RUNNING` for lifecycle purposes, like a `SLEEPING` scheduled projection): its health reflects the **shared** checkpoint lag, so a standby is `UP` while some leader is keeping up and `DEGRADED`, with the lag in its health detail, once the subscription falls behind everywhere — whether it is frozen or its leader is still replaying a backlog. Lag never turns the health check `DOWN` (see [Health checks](../production.md#health-checks)); alert on `streamrune.subscriptions.lag`.

Leadership is acquired and re-checked at multiple points, not just once at startup:

- Before catch-up begins, and again before each catch-up batch commits.
- Before subscribing to live events, and again before each live batch commits.
- Before a SKIP or DLQ error-strategy checkpoint advance — these move the offset *forward*, which the monotonic offset guard (see `production.md`) cannot reject on its own; the epoch fence inside `executeAtomically` is what actually stops a stale leader's commit from landing, so a superseded leader is not allowed to advance past events the new leader never saw.

If any of these re-checks finds leadership lost, the runner abandons the in-flight batch **without committing** and drops to `STANDBY` — the next leader re-reads from the last committed checkpoint, safe under the framework's at-least-once contract. With the default `SubscriptionLeadership.NOOP` (single-instance deployments, or `streamrune.subscription.single-active-consumer.enabled=false`), every leadership check trivially succeeds, so this adds no behavior change for a single instance.

See [Multi-replica deployment](../production.md#multi-replica-deployment) in the production guide for the DB-clocked lease and epoch-fencing mechanics, the `lease-ttl` failover bound, and how to disable it.

### Leased event subscriptions

`PollingEventSubscription`, `HybridEventSubscription` and `PostgresNotificationSubscription` take a lease of their own on their builders, so a plain event subscription can be single-active-consumer too:

- `.lease(SubscriptionLease)` — the lease the subscription delivers under (`SubscriptionLease.of(leadership, name)`);
- `.leadership(SubscriptionLeadership)` — the same as `.lease(SubscriptionLease.of(leadership, subscriptionName))`;
- `.sagaRunner(runner)` — delivers to `runner.asEventListener()` under `runner.lease()`, the saga type's lease (see [Saga leadership](saga.md#saga-leadership)).

`build()` refuses two of them that name one thing (`.sagaRunner` with `.listener`, `.lease` or `.leadership`; `.lease` with `.leadership`) with an `IllegalArgumentException` naming both. Without any of them the subscription takes no lease and delivers on every replica that runs it.

A leased subscription opens the lease's anchor on `start()` and asks for the lease at the top of every drain, **before it reads its checkpoint**. A standby reads neither the checkpoint nor the stream and saves nothing, except that a stated [start](#where-a-subscription-starts) is recorded once by whichever instance comes first, a standby too; its poll loop sees an ordinary empty cycle. It asks at most once per polling interval, and no notification wakes it (for a `HybridEventSubscription` that is its fallback polling interval, so keep it short on a leased subscription). A lease lost during a drain ends the drain after the page in flight. The anchor writes one `INFO` line (logger `org.streamrune.runtime.SubscriptionLease`, naming the lease) when this process takes the lease and one when a check finds it gone; a standby's polls, a leader's steady polls and a `pause()` or `close()` write none. The lease is resigned only after the poll thread has left its page — on `pause()`, on `close()` and on a terminal exit.

The gate sits in the subscription and not in the listener for a reason: the checkpoint is shared by every replica. A listener that returned without processing on a standby would let the subscription save the checkpoint past events no replica processed, and those events would be lost; a listener that threw instead would put every standby into error backoff, which would then delay the takeover.

**Health and the role.** `PollingEventSubscription` and `HybridEventSubscription` implement `LeaseRoleAware`, so the health view reports their `role` under the lease: `UNGATED` without a lease, `LEADING` while this replica holds it, `STANDBY` otherwise. The projection runners report the role they play under their own lease the same way, from their first tick: the live subscription a `ContinuousProjectionRunner` builds takes no lease of its own (the runner holds it), and its health entry carries the runner's role. A scheduled projection takes its lease at its first fire and reads `STANDBY` until then. A subscription you build yourself is not discovered by the integrations; register it with `.healthContributor(contributor)` on its builder (the `SubscriptionHealthContributor` bean of your integration, or one you build), and it appears in the health details from `start()` until `close()` — a paused subscription stays listed. A hybrid subscription registers itself, so a dead push path still reads `DEGRADED`. The subscription records each page its listener throws on as a delivery error (`errorCount`, and the status `DEGRADED` while it is above zero) and clears the count when a page is delivered, the way a `HealthTrackingEventListener` around the listener would; it wraps the listener itself, so do not add that wrapper (a listener that already is a `HealthTrackingEventListener` for the same contributor and name is counted once, but one hidden inside another decorator would count twice). Both also implement `ReadFailureAware`: the reads of the event stream that failed in a row count in `errorCount` too, until a read succeeds (see [Failure handling](#failure-handling)). A standby is `RUNNING`, has no delivery errors and no failed reads, and shares the leader's lag (see [Health checks](../production.md#health-checks)).

Unlike a projection runner, a leased event subscription fences nothing by epoch: its listener's own idempotency carries the overlap of a handover, when a deposed leader may finish a page the new leader redelivers. A deposed leader's checkpoint save is either a no-op (the monotonic guard) or an offset whose events it fully processed.

## Related guides

| Guide | What it covers |
|---|---|
| [retry-and-resilience.md](retry-and-resilience.md) | `RetryPolicy`, circuit breaker, and the command dead-letter queue |
| [saga.md](saga.md) | Sagas — a common driver of an event subscription |
| [outbox.md](outbox.md) | Transactional outbox and its own resilient poll loop |
| [../production.md](../production.md#multi-replica-deployment) | Multi-replica deployment: single-active-consumer leadership, offset-reset path, outbox-FAILED runbook |
