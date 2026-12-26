# Where a saga, a subscription or a projection starts

A consumer of the event stream that has never run has no checkpoint. Unless you say otherwise, it
begins at the first event. That is right for a read model, which is built from history. It is wrong
for a new consumer that sends mail or commands in a system with years of events. This page says how
to state the start, for all three kinds of consumer.

| Consumer | Where the start is stated | Not stated |
|---|---|---|
| Event subscription | `.startAt(...)` on its builder | Begins at the first event |
| Saga | `.startAt(...)` on the builder of its subscription | Refused on history |
| Projection with `@ProjectionConfig` | `startAt` in the annotation, or `streamrune.projections.<name>.start-at` | Begins at the first event; an `EXTERNAL_EFFECT` one is refused on history |
| Projection on a runner you build | `ProjectionOptions.DEFAULT.startAt(...)` at its registration | Same |
| `INLINE` projection | Has no checkpoint and no start; one stated for it is refused | Handles the events of each command |

| Position | One that has never begun | One that has begun |
|---|---|---|
| `HEAD` | Handles only the events appended after its start is recorded | Goes on from its checkpoint |
| `BEGINNING` | Handles every stored event | Goes on from its checkpoint |

## Sagas and event subscriptions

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
mails.awaitBegun(Duration.ofSeconds(30)).orElseThrow(); // then accept commands
```

`PollingEventSubscription`, `HybridEventSubscription`, `PostgresNotificationSubscription` and
`StreamEventSubscription` take the option. The last three are deprecated: use
`PollingEventSubscription`, on PostgreSQL with a `PostgresAppendSignal`.

The Spring Boot, Quarkus and Micronaut integrations create no subscription for a saga or for a
listener of yours. The application builds it, with an integration too, and states the start on its
builder: there is no annotation and no property for it. The one subscription the integrations build
themselves, the feed of the Server-Sent Events endpoint, begins at the head at every start of the
application and keeps no checkpoint.

## Projections

With an integration, state it in the annotation:

```java
@ProjectionConfig(
    name = "order_mails",
    deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT,
    startAt = ProjectionConfig.Start.HEAD)
```

```properties
# wins over the annotation: beginning or head, in any case
streamrune.projections.<name>.start-at=beginning
```

Another value of the property refuses the start of the application, and so does a start stated for
an `INLINE` projection. Neither is read for a projection that is disabled.

On a runner you build, state it at the registration, as in
[Where a projection starts](../concepts.md#where-a-projection-starts).

**A read model that begins at the head lacks the events before it.** Its runner logs one `WARN` with
the offset. An event about an order placed earlier finds no row, so the projection has to handle
that. To add the earlier events, reset the projection.

## The start is recorded once

The offset a consumer begins after is written to the column `start_offset` of its checkpoint, before
its first read, and every later start of any instance goes by that row. A subscription's checkpoint
is in `subscription_checkpoint`; a projection's is in the table it commits to, `readmodel_checkpoint`
for one that lives in a read-model store. When several instances start together, the first one to
record a start decides, whatever the others state. An instance that stops before the start is
recorded leaves nothing behind, and the next one takes the head of that later moment. A store that
does not answer fails no `start()`: nothing is handled, and the consumer tries again with its usual
backoff.

**Wait for the start before you accept commands.** The head is read after `start()` returned. An
event appended before that is below the head and is not handled. `awaitBegun(timeout)` of a
subscription, and `awaitBegun(name, timeout)` of a runner that is started, wait until a start is
recorded, by this instance or another one. They return an `AwaitedStart` with one of four answers:

| `status()` | Meaning | `orElseThrow()` |
|---|---|---|
| `BEGUN` | The start is recorded; `offset()` holds it | Returns |
| `RUNS_WITHOUT_RECORD` | The consumer runs from a checkpoint without a recorded start, for example one saved with `saveOffset` | Returns |
| `NOT_YET` | Nothing is recorded yet: the time is up, the waiting thread was interrupted, or a `MultiProjectionRunner` or `ScheduledProjectionRunner` is not started or was stopped, which it answers at once | Throws `IllegalStateException` |
| `ENDED` | The consumer has stopped without a start | Throws `IllegalStateException` |

A runner records a stated
start when it starts, on a standby too, and a scheduled one does not wait for its first fire.
`PollingProjectionRunner` (deprecated) records it in its first `run`, which returns after that. With an
integration, the runners start before the web server on Spring Boot; to be sure that the head is
recorded, inject the runner and wait for it.

**`HEAD` does not move a consumer that has begun.** One whose checkpoint has no recorded start logs
a `WARN` at every start, with the checkpoint it goes on from. One that began at offset `0` logs an
`INFO`: that is the first event, or the head of an event store that was empty, and the two cannot be
told apart.

**To begin again at the head**, stop the consumer on every instance, delete its checkpoint with
`discard(name)` on the store that keeps it (`offsetStore`, or `store.checkpoints()` for a projection
of a read-model store), and start it. **To begin again at the first event**, use `reset(name)`. It
records the first event as the start, so `HEAD` stays without effect and all of history is handled;
an `EXTERNAL_EFFECT` projection then repeats its effects. A runner logs one `WARN` when it resets a
projection that began at a head.

**A custom `OffsetStore`** has to implement `beginAt`, `startOffset` and `discard` for `HEAD`, and
an `OffsetStore` that wraps another one has to forward them. Without `beginAt`, a consumer that
states `HEAD` and has no checkpoint stops with the message `cannot record a start` and handles
nothing. Every other one runs over such a store by its checkpoint alone. An `EventStore` has to
implement `lastGlobalOffset()` for `HEAD`.

## A saga and an external effect state their start

A saga that begins on a store with history handles every past event as if it happened now and sends
its commands for each. An `EXTERNAL_EFFECT` projection repeats its effects. So one that states no
start, has no recorded start and no checkpoint above 0 does not begin on history. One that has run
before is not affected.

**History is an event recorded more than one hour before the application built the consumer.** The
oldest stored event is compared with the moment the subscription, or the runner of the projection, was
built, on the clock of its builder. Events that the application itself appends
while it starts are therefore not history, in whatever order its parts start: they are handled from
the first one, and one `WARN` asks for a stated start. The hour covers clocks that differ between
instances and a job that fills a new system shortly before the application starts; it is not
configurable, because `startAt` is the setting. A new consumer on a store younger than that hour
begins at the first event with the `WARN`. An event with a timestamp in the future is not history;
one with a placeholder such as `1970-01-01` is.

A consumer that the application builds later, for example when a saga is switched on in a process that
has run for days, is measured from that moment: the events of those days are history for it. A saga is
refused too when its replica cannot read the oldest event five times in a row, because the type is not registered or the
payload does not fit its class: how old it is, is then not known. An event store that does not answer
is asked again, and the subscription's health entry counts each attempt as a failed read.

- **New in a running system:** `HEAD`. An event that correlates to a saga which would have started
  before the head finds no saga state. It is dropped and counted in `streamrune.saga.event_dropped`.
- **Part of a new application:** `BEGINNING`. It can be left out, and stating it saves the `WARN`.
  State it when the application starts on events loaded from outside with their old timestamps.
- **A restored database without its checkpoints:** see
  [Restarting after a restore](../production.md#backup-restore-and-disaster-recovery).

The rule covers a subscription built with `.listener(runner.asEventListener())` too, a `StreamEventSubscription`
included. A listener of
your own that wraps it is a plain listener: it is not refused and begins at the first event.

### What a refusal looks like

| Consumer | On a refusal |
|---|---|
| Projection an integration registers | The application does not start. The exception, `SubscriptionStartRefusedException`, names the projection, its annotation and its property; when several of one runner are refused, all of them |
| Projection on a runner you build | The runner processes nothing for it, logs one `ERROR` with the same text and stops it. Its health entry reads `DOWN`; the runner's other projections go on |
| Saga | Its subscription delivers nothing, logs one `ERROR` and stops. Its health entry, when it has a `healthContributor`, reads `DOWN`, and `startRefusal()` returns the exception. Only the instance that leads decides this, so a standby waits |

An application that does not start stops a rolling deployment at its first instance, while the
others go on. The check asks the event store before the first runner starts and waits at most five
seconds for each runner. When the stores do not answer, the application starts, and the projection's
runner decides as in the second row once they do.

## Upgrading from 1.0.0

- **Nothing changes for a consumer that has a checkpoint above 0.** It goes on from there. A row at
  `0` counts as begun at the first event, because the migration `V002` records that for every row.
- **An `EXTERNAL_EFFECT` projection without a row in the checkpoint table counts as new**: a
  scheduled one that has not fired, a disabled one that you switch on, or one that failed at every
  attempt on `1.0.0` without a lease. On history it does not begin, and an application that
  registers it with an integration does not start until its start is stated. The property
  `streamrune.projections.<name>.start-at`, set to `head` or `beginning`, is enough: it needs no
  change of the code and no new build. A saga whose subscription has no row is new in the same way.
- **Look for the row before you upgrade.** The table is the one the consumer commits to:
  `readmodel_checkpoint` for a projection in a read-model store, `subscription_checkpoint` for any
  other projection and for a saga. `SELECT projection_name, last_offset FROM
  subscription_checkpoint` lists the names. One with a row at `0` has begun, for example one that
  failed at every attempt under a lease: it handles the whole history, and a stated `HEAD` does not
  change that.
- **Finish the rollout first.** Deploy a new saga, a new `EXTERNAL_EFFECT` projection or a stated
  `HEAD` only when no `1.0.0` instance runs. That release knows no start: an instance of it that
  takes the lease handles the whole history. Do not reset a checkpoint from a `1.0.0` instance in
  between either: it records no start, so a checkpoint it leaves at `0` looks like one that never
  began, and `HEAD` would skip its events.
- **Remove the workaround.** A checkpoint saved at the head before the first start, with
  `saveOffset`, does what `HEAD` does. It can stay; the consumer goes on from it. With `HEAD` stated
  as well, it logs a `WARN` at every start, because no start is recorded for it.
