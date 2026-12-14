# Event, command and saga names

StreamRune stores names, not classes: every row that holds an event, a snapshot, a command or a
saga carries a string that a later release reads back. This page lists what is stored under a name,
and what each component does when a name and a class do not match.

## What is stored under a name

| Stored name | Where | Written from | Read by | When the class is moved to another package | When the class is renamed |
|---|---|---|---|---|---|
| Event type | `event_stream.event_type` | `EventTypeRegistry#eventTypeOf` of the event's class: the name passed to `registerEvent`, the simple class name by default | every load, subscription page and projection, through `EventTypeRegistry#resolveEventType` | nothing changes | the default name changes with the class: register the stored name explicitly, or the new name as canonical and the stored one with `registerEventAlias` |
| Snapshot state type | `snapshot_store.state_type` | `EventTypeRegistry#stateTypeOf` of the state's class: the name passed to `registerState`, the simple class name by default | the load of an aggregate, through `EventTypeRegistry#resolveStateType` | nothing changes | as for an event type; a snapshot whose stored name does not resolve is discarded and the stream rebuilt from its events |
| Command type | `command_inbox.command_type`, `dead_letter_queue.command_type`, `audit_log.command_type` | `CommandTypeRegistry#commandTypeOf` of the command's class, once per dispatch: the simple class name by default, or the name `CommandNames` or an explicit registry gives it | the idempotency-key binding of the inbox and the bus (`CommandTypeRegistry#answersTo`), `DeadLetterRetryRunner` (`CommandTypeRegistry#resolveCommandType`), `CommandAuditQuery` and the compliance reports | nothing changes | the default name changes with the class: pin the stored name, or keep it as an alias ([Renaming or moving a class](#renaming-or-moving-a-class)) |
| Saga type | `saga_state.saga_type`, `saga_dead_letters.saga_type`, the `sagaOrigin` of every event a saga's command stores | `SagaType.fromClass` of the saga's state class | every saga store read, the runners, the replies routed by origin | the name changes: rows under the old name are not found | as for a move |

An event, snapshot or command name is a registration: the registry is the one source of it. The
event stores refuse to write an event name the registry would not read back as the class of the
event, and the command bus refuses to dispatch a command its registry has no name for. Renaming an
event shipped in two releases is described in the production guide
([Rolling out an event-schema change](../production.md#rolling-out-an-event-schema-change),
procedure 2b).

One command has one name wherever an operator looks: the inbox row, the dead-letter entry, the
audit row, `CommandInterceptor.CommandContext#commandType`, the `command.type` metric tag, the
`command/<name>` span and the thread an asynchronous command runs on. A dashboard or an alert
written against the tag or the span follows a name change. `audit_log.command_type` keeps the name
of its time: aliases do not apply to `CommandAuditQuery#findByCommandType` or to the compliance
report, so a history that crosses a name change is read under both names. The `saga.type` metric
tag carries the saga type, so a dashboard written against it follows a rename too.

Names this page does not cover: the name of a projection's read-model table and checkpoint (the
name given to its constructor, see [Read-model stores](../read-model-stores.md)), subscription
names (`SubscriptionName`, see [Subscription lifecycle](subscription-lifecycle.md)), and aggregate
types (`AggregateType`, see [Concepts](../concepts.md)), which the application writes out in full.

## Defaults and startup refusals

**The default rule.** A command class is stored under its simple class name: PlaceOrder for a
class com.shop.PlaceOrder, Create for a record com.shop.OrderCommand.Create. The command bus
derives its registry from its decider registrations (`DerivedCommandTypes`): every concrete class of a registered sealed root,
through every sealed level, and every registered concrete root. Nothing has to be listed twice, and
the names cannot drift from the deciders. A name starts with a character that can start a Java
identifier; every other character is one that can follow it in a Java identifier, or a full stop,
a hyphen or a colon, and no character is an invisible one (a control, format or other default-ignorable character);
a name is at most 255 characters long. Every simple class name without such invisible characters
passes, non-ASCII letters included. The prefix GDPR_ (in any case) is reserved for the
framework's audit rows.

**Choosing names.** `CommandNames` holds the names an application chooses itself, applied to the
derived registry: `CommandNames.Builder#name` pins one class, `CommandNames.Builder#naming` gives a
naming function to every leaf of one sealed root, and `CommandNames.Builder#alias` keeps a former
name that is read and never written. A `name` wins over the `naming` of its root, which wins over
the default rule. Give the names to the bus with `VirtualThreadCommandBus.Builder#commandNames`, to
the facade with `StreamRune.Builder#commandNames`, or declare one `CommandNames` bean, a singleton: the Spring,
Quarkus and Micronaut integrations hand it to the command bus they build and to its dead-letter
runner.

```java
CommandNames names =
    CommandNames.builder()
        .name("PlaceOrder", PlaceOrderV2.class) // renamed class, stored name kept
        .naming(BillingCommand.class, leaf -> "billing." + leaf.getSimpleName())
        .alias("CancelOrder", AbandonOrder.class) // a former name, read only
        .build();
```

**The names in use.** When the bus is built it logs at `INFO` the name of every command it
derived, where each came from, and the roots whose implementations it cannot list:

```text
Command names in use: <class> -> <name> (CommandNames.name), <class> -> <name> (default rule). Refused at dispatch unless named with CommandNames.name: implementations of <class>
```

**What is refused at startup.** Each refusal names the classes and the fix.

Two classes that derive one name — two packages with a class named Cancel, or two sealed roots
with a nested record named Create — are refused when the bus is built (see the next section for which class takes the
override):

```text
Command name '<name>' is derived for both <class> and <class>. Give the explicit name to the class that has never been stored under '<name>' (normally the one you are adding), e.g. CommandNames.name("<name>", <class>). Giving it to the other hands the stored inbox rows and dead-letter entries named '<name>' to the newcomer, and no alias can take them back.
```

An override for a class no decider registration of the bus covers is refused, because it is
written against a class literal and so cannot be a typo: the decider it was written for is not
registered in this deployable, and the pin the application relies on would silently not be in
force. A deployable with fewer
deciders builds its own `CommandNames` (deployables can share the helper methods that add
entries):

```text
<override> covers <class>, which no decider registration of this command bus routes: no registered command root is that class or a supertype of it. An override that covers nothing is refused, so that a stored name the application pinned is never silently out of force: remove the override, or build the CommandNames of this deployable without it. Registered command roots: <roots>
```

An explicit registry that does not name every command the bus routes and can list is refused
([An explicit registry](#an-explicit-registry-non-sealed-and-non-final-roots)):

```text
The command type registry <registry> names no command for <classes>, which the command bus routes to a decider: every command a decider is registered for is named by the registry the bus is built with. Register each with registerCommand("<name>", <class>), or its sealed root with registerSealed, or build the bus without commandTypeRegistry(...) so that it derives the names from its decider registrations
```

The integrations refuse the start for what they would otherwise leave silently unused or
ambiguous. Two `CommandNames` beans, or two `CommandTypeRegistry` beans:

```text
<count> CommandNames beans are declared. The command bus takes one: which names it stored would depend on the order the container lists the beans in. Declare one CommandNames bean with every name, naming and alias (CommandNames.builder().name(...).alias(...).build()).
<count> CommandTypeRegistry beans are declared. The command bus names every command through one registry: which one it took would depend on the order the container lists the beans in. Declare one CommandTypeRegistry bean that names every command.
```

A `CommandNames` bean beside a `CommandTypeRegistry` bean:

```text
A CommandNames bean and a CommandTypeRegistry bean are declared. CommandNames apply to the registry the command bus derives from its decider registrations, and an explicit registry names every command itself, so the bus takes one or the other. Give the names to the registry (registerCommand, registerCommandAlias) and remove the CommandNames bean, or remove the registry bean.
```

A `CommandNames` or `CommandTypeRegistry` bean that a command bus of the application was not built
with. A bus the application builds itself takes the place of the integration's, and only its own
builder can give it the names:

```text
A CommandNames bean is declared, and the VirtualThreadCommandBus bean was not built with it, so the names stored through that bus are not the names the bean gives. A command bus the application builds itself takes the place of the integration's: give the bean to every such bus (VirtualThreadCommandBus.builder().commandNames(commandNames)), or remove the bean. A CommandNames bean serves buses with the same command roots only, since a name for a class a bus does not register is refused on that bus: for buses with other roots, give each its own CommandNames, with no bean, or declare one CommandTypeRegistry bean that names the commands of every bus and build every bus with it.
A CommandTypeRegistry bean is declared, and 1 of the 2 VirtualThreadCommandBus beans was not built with it, so the names stored through that bus are not the names the bean gives. A command bus the application builds itself takes the place of the integration's: give the bean to every such bus (VirtualThreadCommandBus.builder().commandTypeRegistry(registry)), or remove the bean.
```

The check compares the bean a bus was built with by instance, so that a bus built with other names
is never taken for one built with the bean. A bus built with another instance with the same names is
refused with a message of its own. Either the bean is not a singleton and gives every injection
point an instance of its own — a producer without a scope on Quarkus (the dependent scope, refused
before anything else is checked), a bean method without a scope on Micronaut, a prototype bean on
Spring — or the method that builds the bus called the bean's method directly, which returns a new
instance where nothing intercepts the call (a Spring configuration class with proxyBeanMethods set
to false, a Micronaut factory): take the bean as a parameter and pass that.

```text
A VirtualThreadCommandBus bean was built with another instance of the <bean> bean, with the same names. The start-up check compares the bean each bus was built with by instance, so that a bus built with other names is never taken for one built with the bean. Either the bean is not a singleton, and every injection point gets an instance of its own (a producer without a scope on Quarkus, which is @Dependent; a @Bean without a scope on Micronaut; a prototype bean on Spring): declare it @Singleton, or @ApplicationScoped on Quarkus, or the default scope on Spring. Or the bus's builder was given a copy: a @Bean method called directly returns a new instance (Spring @Configuration(proxyBeanMethods = false), a Micronaut @Factory): inject the bean into the method that builds the bus and pass it, instead of calling its method.
```

A `CommandNames` bean in an application without a `VirtualThreadCommandBus` bean applies to
nothing:

```text
A CommandNames bean is declared and the application has no VirtualThreadCommandBus bean, so nothing applies the names: only a command bus does. Expose the bus the application builds as a VirtualThreadCommandBus bean, or give the names to the bus directly (VirtualThreadCommandBus.builder().commandNames(commandNames)) and remove the bean.
```

Two command buses — a request bus and a saga bus, say — share the inbox, the dead-letter queue
and the audit log, so they must name every command alike, and read every name as one class. Every
bus is checked, whatever its qualifiers:

```text
Two VirtualThreadCommandBus beans name <class> differently: '<name>' and '<name>'. Buses that share a command inbox, a dead-letter queue or an audit log must store one name per command: a key one bus stored is refused by the other, and a dead-letter entry one bus stored is unknown to a runner that reads with the other's names. Build every bus with the same CommandNames, or the same CommandTypeRegistry.
Two VirtualThreadCommandBus beans give the name '<name>' to two classes: one to <class>, the other to <class>. Buses that share a command inbox, a dead-letter queue or an audit log must read every name as one class: a dead-letter entry one bus stored would be replayed as the other class, and the audit log would hold two commands under one name. Give one of the classes another name: on the bus that registers it, with a CommandNames of that bus (CommandNames.name) and no CommandNames bean, or in one CommandTypeRegistry bean that names the commands of every bus, with every bus built with it.
```

The second one meets two bounded contexts that each register a command of one simple name on a bus
of their own: a name a bus gives a class — the canonical name it writes, or an alias its
`CommandNames` keeps — must not be another class's name or alias on the other bus. An explicit
`SimpleCommandTypeRegistry` lists no aliases, so the aliases of a bus built with one are compared
only where the other bus gives the same name. Its fix is a name for one of the classes that only
its own bus applies: a `CommandNames` bean serves buses with the same command roots only, because a
name for a class a bus does not register is refused on that bus as an override that covers nothing.
Give the bus that registers the class a `CommandNames` of its own, with no bean, or declare one
`CommandTypeRegistry` bean that names the commands of every bus — an explicit registry may name
classes a bus does not route — and build every bus with it. With two buses, keep one of them the container's default and give the other a
qualifier of its own: on Quarkus, two default command buses refuse the start of the dead-letter
retry runner, which could not choose the bus to replay on.

The dead-letter retry runner reads stored names with the registry of the bus it replays on. Over a
bus it cannot read the registry from — a `CommandBus` bean that decorates the
`VirtualThreadCommandBus` — the integration gives it the `CommandTypeRegistry` bean, else the
registry of the one `VirtualThreadCommandBus` bean, and refuses the start when it has neither, or
several buses and no registry bean:

```text
The dead-letter retry runner replays on the CommandBus bean <class>, which is not a VirtualThreadCommandBus, so it cannot read from it the names the bus stores commands under, and the application has no VirtualThreadCommandBus bean and no CommandTypeRegistry bean to read them from. Declare the registry the bus names commands with as a CommandTypeRegistry bean, expose the VirtualThreadCommandBus behind the bean as a bean of its own, declare a DeadLetterRetryRunner bean of your own, or set streamrune.dead-letter.enabled=false.
The dead-letter retry runner replays on the CommandBus bean <class>, which is not a VirtualThreadCommandBus, and the application has <count> VirtualThreadCommandBus beans: the runner cannot tell which one names the commands it replays, and a name only another of them registers would stay unknown to it. Declare the registry the commands are named with as a CommandTypeRegistry bean and build every bus with it, or declare a DeadLetterRetryRunner bean of your own.
```

**Native image.** The derivation walks the sealed command roots every time a bus is built. A
GraalVM native image lists the permitted subclasses only of a sealed type registered for
reflection; for any other it reports none, and the bus build is refused with "Sealed type
(the root) reports no permitted subclasses, so command type derivation cannot see the types it
permits". Register every sealed command root, and every nested sealed level, for reflection
(the Quarkus and Micronaut READMEs say how).

## Same simple name twice

Two command classes with one simple name collide under the default rule. The common cases are two
packages and two sealed roots with nested records of one name:

```java
package orders;  public record Cancel(String orderId) implements OrderCommand {}
package billing; public record Cancel(String invoiceId) implements BillingCommand {}

sealed interface OrderCommand   { record Create(...) implements OrderCommand {} }
sealed interface ProductCommand { record Create(...) implements ProductCommand {} }
```

The bus refuses to build with the collision message of the previous section. Give the explicit
name to the class that has **never been stored** under the colliding name, normally the one being
added, with `CommandNames.Builder#name` (see the example below). The other keeps the name its
inbox rows and dead-letter entries are stored under. Giving the override to the class already in
production instead hands those rows to the newcomer: a keyed re-send of an old command is answered
as the newcomer's, and an old dead-letter entry replays as the newcomer. An alias cannot repair
it, because an alias of one class cannot be the canonical name of another.

On an explicit registry the same fix is a name for the newcomer: `registerCommand` with its name
for a class registered on its own, and a naming function for a leaf of `registerSealed` — the
message gives the line with the classes filled in:

```java
CommandNames.builder().name("BillingCancel", billing.Cancel.class)          // derived registry
SimpleCommandTypeRegistry.builder().registerCommand("BillingCancel", billing.Cancel.class)
SimpleCommandTypeRegistry.builder()                                        // a sealed leaf
    .registerSealed(Root.class, leaf -> leaf == Y.class ? "X" : leaf.getSimpleName())
```

A `naming(root, ...)` function changes the name of every leaf of the root. Introduced on a root
whose commands are already stored, it renames all of them: keep the stored names for the window of
[Changing a stored name](#changing-a-stored-name) with one `alias` per leaf (there is no alias form
of `naming`). A new class whose derived name equals an alias already registered for another class
is refused as a duplicate name: give the new class another name.

## An explicit registry, non-sealed and non-final roots

`SimpleCommandTypeRegistry` built by hand (`registerCommand`, `registerCommandAlias`,
`registerSealed`) and given with `VirtualThreadCommandBus.Builder#commandTypeRegistry` (or a
`CommandTypeRegistry` bean) replaces the derived registry: it names every command itself, so it
cannot be combined with `CommandNames`, and the bus refuses a registry that leaves out a command it
routes and can list. Choose it when the names are kept in one place for several deployables, or
when a custom registry computes them. A registry that answers `CommandTypeRegistry#commandTypeOf`
with `UnsupportedOperationException` for a class is read as having no name for it.

A non-sealed interface or an abstract class registered as a decider's root — or a sealed root's
non-sealed or abstract leaf — cannot be listed: the derivation names nothing below it and logs it in
the line of names in use. Name each implementation with `CommandNames.Builder#name` (on an explicit
registry, `registerCommand`). A registered concrete class that is not final is named, and a subclass
of it is not. An instance nothing names is refused at dispatch, before an interceptor, the inbox or
the decider sees it, with `UnregisteredCommandClassException`:

```text
No command name is registered for <class>, so it cannot be dispatched: name it with CommandNames.name("<name>", <class>), or register it with registerCommand("<name>", <class>) on an explicit CommandTypeRegistry
```

A request's command refused this way is rejected, not dead-lettered: it has no name to be stored
under. A saga's command is quarantined (section [Troubleshooting](#troubleshooting-a-name-the-running-release-cannot-match)).

## Renaming or moving a class

Moving a command class to another package changes nothing stored. Renaming it changes its default
name, so a rename without a pin **is** a name change. Pin the name **as stored**: the old simple
name, or what a `naming` function returned for the old class (order.ShipOrder, say), never the old
class name:

```java
CommandNames.builder().name("ShipOrder", DispatchOrder.class) // class renamed, name kept
```

or `registerCommand("ShipOrder", DispatchOrder.class)` on an explicit registry. The test kit's
`StoredNamesAssertion` compares the names a bus writes with a names file the application commits
and fails with the pin or alias line that fixes a forgotten one. In production the dead-letter
runner names, at `ERROR` when it starts, every stored name no registered command answers to.

## Changing a stored name

A command name changes over two releases, as an event name does. Release N registers the new name
as an alias and still writes the old one; release N+1 writes the new name and keeps the old one as
an alias:

```java
// release N:   writes "ShipOrder", reads "order.Ship" too
CommandNames.builder().alias("order.Ship", ShipOrder.class)
// release N+1: writes "order.Ship", reads "ShipOrder" too
CommandNames.builder().name("order.Ship", ShipOrder.class).alias("ShipOrder", ShipOrder.class)
```

Keep the old name as an alias at least for the inbox retention window
(`streamrune.inbox.retention-max-age`, 7 days by default) and while a dead-letter entry is stored
under it. An alias removed too early shows as a keyed re-send refused with an
`IdempotencyKeyConflictException` stamped `UNKNOWN` (in a saga: a quarantine), and as dead-letter
entries the runner reports as an unknown command type. Do not give a former name to another class in the release that renames: a key recorded under it is
then the other class's name (`KNOWN`), a keyed re-send of the old command is refused as a reuse, and
in a saga the step compensates instead of being quarantined. Metrics tagged by `command.type` split
at a name change, so a ratio such as exhausted over published for one command reads both names until
the old entries are gone. Entries under a name no command answers to are met again on every pass of
the runner, each poll reading past them a page at a time, so pin or alias the name rather than let
them wait. **Removing a command type:** replay or
discard its dead-letter entries first; an entry whose decider was removed has no class to answer
for it, and no alias can name one.

## Troubleshooting: a name the running release cannot match

A naming or registration mistake of the running release — an event or command class nobody
named, a registry that cannot name a class, a command bus and an event store built with different
registries, a stored name this release does not resolve, a renamed command whose stored name was not
kept — is refused before the command's events and its inbox row are written. Nothing about the
command is wrong, and the same command succeeds once a deployment registers the class or the name.
Each component therefore keeps the command for a replay instead of undoing anything. The last row is
the contrast: a key bound to another command is a caller's or a saga's own error, not a naming
mistake.

| Failure | Request command | Saga forward command | Saga compensation command | What the operator sees | Remedy |
|---|---|---|---|---|---|
| `UnregisteredEventClassException`: the registry has no name for an event class a decider returned, or the event store's registry reads the name back as another class | **dead-lettered**, not counted by the circuit breaker | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | a request: a dead-letter entry whose error type is `org.streamrune.core.UnregisteredEventClassException`. A saga: the `ERROR` line below, a `FAULTED` saga, and a saga dead-letter entry with that error type | register the class (`SimpleEventTypeRegistry.Builder#registerEvent`), deploy, then replay |
| `UnregisteredEventClassException` caused by `UnsupportedOperationException`: the registry cannot name the event class | **dead-lettered**, not counted by the circuit breaker | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | as above; the message names the registry and the class | implement `EventTypeRegistry#eventTypeOf` for the class, deploy, then replay |
| `UnknownEventTypeException`: a stored event of the command's aggregate carries a name this release does not resolve (a missing alias, a removed name, a type a newer release wrote), or the event store's registry does not know the name the command bus gave an event | **dead-lettered**, not counted by the circuit breaker | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | as above, with the error type `org.streamrune.core.UnknownEventTypeException`; the message names the name | register the name (`SimpleEventTypeRegistry.Builder#registerEventAlias` for a former name), or build the command bus and the event store with the same registry; deploy, then replay |
| `UnregisteredCommandClassException`: the command bus has no name for the command's class (an implementation of a non-sealed root nobody named, a registry that cannot name the class) | **rejected** before anything is written, not counted by the circuit breaker: nothing is dead-lettered, as it has no name to be stored under | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | a request: the exception, with the message of [An explicit registry](#an-explicit-registry-non-sealed-and-non-final-roots). A saga: the `ERROR` line below, a `FAULTED` saga, and a saga dead-letter entry with that error type | name the class (`CommandNames.Builder#name`, or `registerCommand` on an explicit registry), deploy, then replay |
| `NoDeciderException`: no decider is registered for the command's class | **rejected**, not counted by the circuit breaker | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | as above, with the error type `org.streamrune.core.NoDeciderException` | register the decider, deploy, then replay |
| `IdempotencyKeyConflictException` stamped `UNKNOWN`: the key is recorded on the command's own stream under a name no command class of this release answers to (a renamed command without a pin or an alias, an alias removed too early) | **rejected**, not counted by the circuit breaker: the caller sees an `IllegalArgumentException` | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | the message names the key, both names and both streams, and says no command class answers to the recorded name | pin the stored name or keep it as an alias ([Renaming or moving a class](#renaming-or-moving-a-class)), deploy, then replay |
| `IdempotencyKeyConflictException` on another stream, or stamped `KNOWN` or `UNSTAMPED`: the key is recorded for another command — another stream, or a name of another registered class (a saga whose `handle` returns other commands for the same event than it did) | **rejected**, not counted by the circuit breaker | **compensated** | **failed**: the compensation is abandoned | a request: the exception. A saga: a `COMPENSATED` saga (forward) or a `FAILED` one (compensation) | not a naming mistake: a key is reused for another command. Fix the caller, or make the saga's `handle` return the same commands for the same event |

The error type of the entry is the class of the failure the command bus raised: the refusal itself,
unless a decorator of the bus wraps it in another exception, whose class and message the entry then
carries. The saga is quarantined either way: the classifier reads the whole cause chain.

A request's command is replayed from the dead-letter queue by `DeadLetterRetryRunner` once the fix
is deployed. A request's command refused for its own name or key is not dead-lettered: the caller
sends it again after the fix.

**Unknown command type in the dead-letter queue.** The first symptom of a missing pin or alias in
production is usually the dead-letter runner: when it starts, it logs at `ERROR` every stored
command type no registered command answers to; on every poll that meets such an entry it counts
`streamrune.dlq.unknown_command_type`, tagged by the stored name, and logs one `WARN` naming the
unknown names. The entry counts no attempt: it is never exhausted, and never dropped under
`discardAfterMaxRetries`, for a failure that is not the command's — a missing pin, a rollback to an
older release, an older replica holding the runner's lease during a rolling deployment. Pin the
name or add the alias; the entry then replays under its key, and the inbox deduplicates a replay
two replicas race on. A replay runs only on the stream the entry was stored for: a command the
current release routes to another stream is refused, and the refusal is counted as a failed
attempt.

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
