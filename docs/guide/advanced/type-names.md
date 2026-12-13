# Event, command and saga names

StreamRune stores names, not classes: every row that holds an event, a snapshot, a command or a
saga carries a string that a later release reads back. This page lists what is stored under a name,
and what each component does when a name and a class do not match.

## What is stored under a name

| Stored name | Where | Written from | Read by | When the class is moved to another package | When the class is renamed |
|---|---|---|---|---|---|
| Event type | `event_stream.event_type` | `EventTypeRegistry#eventTypeOf` of the event's class: the name passed to `registerEvent`, the simple class name by default | every load, subscription page and projection, through `EventTypeRegistry#resolveEventType` | nothing changes | the default name changes with the class: register the stored name explicitly, or the new name as canonical and the stored one with `registerEventAlias` |
| Snapshot state type | `snapshot_store.state_type` | `EventTypeRegistry#stateTypeOf` of the state's class: the name passed to `registerState`, the simple class name by default | the load of an aggregate, through `EventTypeRegistry#resolveStateType` | nothing changes | as for an event type; a snapshot whose stored name does not resolve is discarded and the stream rebuilt from its events |
| Command type | `command_inbox.command_type`, `dead_letter_queue.command_type` | the command bus: the command's fully qualified class name | the idempotency-key binding of the inbox and the bus, and `DeadLetterRetryRunner` | the name changes: a re-sent key is refused, and a dead-letter entry under the old name does not replay | the name changes, as for a move |
| Audited command type | `audit_log.command_type` | `CommandInterceptor.CommandContext#commandType`: the simple class name | `CommandAuditQuery`, the compliance reports | nothing changes | the history splits under two names: a query names both |
| Saga type | `saga_state.saga_type`, `saga_dead_letters.saga_type`, the `sagaOrigin` of every event a saga's command stores | `SagaType.fromClass` of the saga's state class | every saga store read, the runners, the replies routed by origin | the name changes: rows under the old name are not found | as for a move |

An event or snapshot name is a registration: the registry is the one source of it, and the stores
refuse to write a name the registry would not read back as the class of the event. Renaming an
event shipped in two releases is described in the production guide
([Rolling out an event-schema change](../production.md#rolling-out-an-event-schema-change),
procedure 2b).

The `command.type` metric tag and the `command/<name>` span carry the simple class name of the
command, as the audited command type does, and the `saga.type` metric tag carries the saga type,
so a dashboard or an alert written against them follows a rename.

Names this page does not cover: the name of a projection's read-model table and checkpoint (the
name given to its constructor, see [Read-model stores](../read-model-stores.md)), subscription
names (`SubscriptionName`, see [Subscription lifecycle](subscription-lifecycle.md)), and aggregate
types (`AggregateType`, see [Concepts](../concepts.md)), which the application writes out in full.

## Troubleshooting: a name the running release cannot match

A naming or registration mistake of the running release — an event class nobody registered, a
registry that cannot name a class, a command bus and an event store built with different
registries, a stored name this release does not resolve — is refused before the command's events
and its inbox row are written. Nothing about the command is wrong, and the same command succeeds
once a deployment registers the class or the name. Each component therefore keeps the command for a
replay instead of undoing anything:

| Failure | Request command | Saga forward command | Saga compensation command | What the operator sees | Remedy |
|---|---|---|---|---|---|
| `UnregisteredEventClassException`: the registry has no name for an event class a decider returned, or the event store's registry reads the name back as another class | **dead-lettered**, not counted by the circuit breaker | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | a request: a dead-letter entry whose error type is `org.streamrune.core.UnregisteredEventClassException`. A saga: the `ERROR` line below, a `FAULTED` saga, and a saga dead-letter entry with that error type | register the class (`SimpleEventTypeRegistry.Builder#registerEvent`), deploy, then replay |
| `UnregisteredEventClassException` caused by `UnsupportedOperationException`: the registry cannot name the event class | **dead-lettered**, not counted by the circuit breaker | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | as above; the message names the registry and the class | implement `EventTypeRegistry#eventTypeOf` for the class, deploy, then replay |
| `UnknownEventTypeException`: a stored event of the command's aggregate carries a name this release does not resolve (a missing alias, a removed name, a type a newer release wrote), or the event store's registry does not know the name the command bus gave an event | **dead-lettered**, not counted by the circuit breaker | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | as above, with the error type `org.streamrune.core.UnknownEventTypeException`; the message names the name | register the name (`SimpleEventTypeRegistry.Builder#registerEventAlias` for a former name), or build the command bus and the event store with the same registry; deploy, then replay |

The error type of the entry is the class of the failure the command bus raised: the refusal itself,
unless a decorator of the bus wraps it in another exception, whose class and message the entry then
carries. The saga is quarantined either way: the classifier reads the whole cause chain.

A request's command is replayed from the dead-letter queue by `DeadLetterRetryRunner` once the fix
is deployed.

A saga's forward command is never dead-lettered. The saga is quarantined instead, through the same
path as an orchestrator that throws: its triggering event becomes a saga dead-letter entry, the saga
is `FAULTED`, its later events are held behind the entry, and the subscription goes on. Nothing is
compensated, the other sagas of the type keep running, and the timeout runner does not claim a
`FAULTED` saga. The step logs at `ERROR`:

```text
Saga <saga id> of type <saga type>: forward command <command> (index <index>) of the event at offset <offset> was refused for a type name or a registration: an event or command class has no registered name, a command class has no decider, or a stored name is not known to the registry that reads it. <count> command(s) of the step ran before it in this delivery. Nothing is compensated: the event is quarantined as a saga dead-letter entry and the saga is FAULTED; the other sagas go on. Register the class or the name (a renamed command keeps its stored name as a pin or an alias), deploy, then run SagaDeadLetterReplayer.replayAll for the saga: the step runs again under the same keys and the commands already stored answer from the command inbox.
```

After the fix, `SagaDeadLetterReplayer.replayAll(sagaId)` feeds the event again: the saga evolves it
from the state it had before the event, dispatches the same commands under the same idempotency
keys — the ones that ran before the refusal answer from the command inbox and run no second time —
and drains the events held behind it in their order. The write that takes the saga out of `FAULTED`
restarts its forward deadline: time spent quarantined does not count against `timeout()`, and the
replayed saga gets its whole timeout again from the replay. A replay on a release that still has the
mistake answers `STILL_POISON` and keeps the entry. An operator who gives up on the step instead
removes the saga's entries with `SagaDeadLetterReplayer.discard` and compensates it from its stored
state with `SagaDeadLetterReplayer.compensateFaulted`.

**Past the inbox window.** The commands that ran before the refusal are recorded in the command
inbox, which prunes a row once it is older than `streamrune.inbox.retention-max-age` (7 days by
default). The dead-letter entry of such a quarantine is anchored at the time of the triggering
event (or the instant it was recorded, if earlier), no earlier than which those commands ran, and the anchor stays when a later replay poisons the entry for
another reason. Past the window from the anchor a replay answers `STALE_REDRIVE_BLOCKED` and
dispatches nothing, because a command whose inbox row is gone would run again. First check which of
the step's commands stored their events (the events carry the saga's id in their `sagaOrigin`).
Then either replay with force set (`replayAll(sagaId, true)`): each such command whose inbox row
was pruned runs again (the others answer from the inbox), and each either repeats its effect or is
rejected by its decider — a rejection compensates the saga, so
the step may not complete; or give up with `discard` and `compensateFaulted`. A
quarantine met while a subscription catches up on a backlog older than the window is in that
position at once.

A saga's compensation command that meets one of these failures leaves the episode `COMPENSATING`,
and the re-drive counts as an attempt, logged at `ERROR` with the remedy: the undo is never
abandoned as `FAILED`. A mistake that persists is faulted for an operator once
`streamrune.saga.compensation-retry-give-up-after` (1 hour by default) has passed, and
`SagaDeadLetterReplayer.resumeFaulted(sagaId)` completes the episode after the fix. Two bounds
apply: the horizon needs `SagaCompensationRetrySweeper`'s re-drive — with compensation retry
switched off the bound is the timeout runner's dwell or the key-age guard; and a mistake that meets
more sagas at once than one sweeper batch may keep them `COMPENSATING` past the horizon, in which
case the sweeper completes them by itself after the fix.

The messages of the failures, with the class in place of the placeholders:

```text
No event type name is registered for <class>: register the class in the EventTypeRegistry (SimpleEventTypeRegistry.Builder#registerEvent) before it is stored
The event type registry <class> cannot name <class>: EventTypeRegistry#eventTypeOf(Class) threw UnsupportedOperationException. Implement eventTypeOf(Class) for every event class the registry resolves
```

An `UnknownEventTypeException` met while a saga's subscription reads its page of events is not one
of these: the subscription stops at its checkpoint and retries the page until a release that
registers the name reads it.

Deploy the readers of a new event type before any writer emits it (production guide, procedure 2):
a rollout that follows the rule never meets a stored name a replica does not resolve.
