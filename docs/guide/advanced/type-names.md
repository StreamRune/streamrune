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
| Saga type | `saga_state.saga_type`, `saga_dead_letters.saga_type`, the `sagaOrigin` and the correlation id of every event a saga's command stores, the saga's idempotency keys in `command_inbox.idempotency_key` | `SagaOrchestrator#sagaType` (or `SagaDecider#sagaType`): the name the saga declares | every saga store read, the runners, the replies routed by origin, the saga's lease | nothing changes | nothing changes: the name is not derived from a class. Changing the name itself is a drain-and-switch ([Changing a stored name](#changing-a-stored-name)) |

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
report, so a history that crosses a name change is read under both names. The column also holds
the simple class names of audited queries, which follow none of these rules: a renamed query class
splits its audit history, a query class may start with "GDPR_", and
`CommandAuditQuery#findByCommandType` returns a command and a query of one name together (a query's
row has no `audit_log.command_id`). The `saga.type` metric
tag carries the saga type, so a dashboard written against it follows a rename too.

One saga has one name wherever it is stored or shown: its rows and its saga dead-letter entries,
the `sagaOrigin` of the events its commands produce, its correlation id
(`streamrune:saga:<saga type>:<saga id>`, also in the audit log and log lines, and in an outbox
message whose mapper copies the event's correlation id), its idempotency keys (`saga:<saga type>:<saga id>:<offset>:<index>`
forward, `saga:<saga type>:<saga id>:episode:<version>:comp:<index>` for a compensation), its lease
(`saga:<saga type>`), the `saga.type` metric tag and its health components. The origin, the
correlation id and the keys are written once and never rewritten, which is why a saga's name is
changed only after its sagas have ended.

Names this page does not cover: the name of a projection's read-model table and checkpoint (the
name given to the constructor of a `BaseProjection`, see [Read-model stores](../read-model-stores.md):
no name is derived from the class, so renaming or moving a projection class leaves its read models
where they are), subscription names (`SubscriptionName`, see
[Subscription lifecycle](subscription-lifecycle.md)), and aggregate types (`AggregateType`, see
[Concepts](../concepts.md)), which the application writes out in full.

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
retry runner, which could not choose the bus to replay on. The integration's runner replays what
its own bus routes: an entry the other bus dead-lettered is replayed by it without counting an
attempt (`NOT_ROUTED`, or `UNKNOWN_COMMAND_TYPE` when the buses keep names of their
own), so an application whose second bus dead-letters builds a `DeadLetterRetryRunner` for that bus,
with the application's `SubscriptionLeadership` bean: every runner leads the one lease name
`dead-letter-retry` (see the retry guide, [Commands another bus routes](retry-and-resilience.md#commands-another-bus-routes)).

The dead-letter retry runner reads stored names with the registry of the bus it replays on. Over a
bus it cannot read the registry from — a `CommandBus` bean that decorates the
`VirtualThreadCommandBus` — the integration gives it the `CommandTypeRegistry` bean, else the
registry of the one `VirtualThreadCommandBus` bean, and refuses the start when it has neither, or
several buses and no registry bean:

```text
The dead-letter retry runner replays on the CommandBus bean <class>, which is not a VirtualThreadCommandBus, so it cannot read from it the names the bus stores commands under, and the application has no VirtualThreadCommandBus bean and no CommandTypeRegistry bean to read them from. Declare the registry the bus names commands with as a CommandTypeRegistry bean, expose the VirtualThreadCommandBus behind the bean as a bean of its own, declare a DeadLetterRetryRunner bean of your own, or set streamrune.dead-letter.enabled=false.
The dead-letter retry runner replays on the CommandBus bean <class>, which is not a VirtualThreadCommandBus, and the application has <count> VirtualThreadCommandBus beans: the runner cannot tell which one names the commands it replays, and a name only another of them registers would stay unknown to it. Declare the registry the commands are named with as a CommandTypeRegistry bean and build every bus with it, or declare a DeadLetterRetryRunner bean of your own.
```

**Saga names.** A saga declares its name: `SagaOrchestrator#sagaType` and `SagaDecider#sagaType`
are abstract, so a saga without a name does not compile. Return a constant; each runner reads it
once, when it is built, and a saga that returns null or throws is refused there. The name is
independent of the saga's classes: rename or move the state class, the orchestrator or the decider
freely. A saga name is unique per database: every process on the database reads one name as one
saga, its rows, its lease `saga:<name>` and its deadlines. Two services that share a database
prefix their names ("billing.order", "shipping.order"; the syntax allows the dot).

```java
public final class OrderFulfillmentSaga implements SagaOrchestrator<FulfillmentState> {
  public static final SagaType TYPE = SagaType.of("order-fulfillment");

  @Override
  public SagaType sagaType() {
    return TYPE;
  }
  // ...
}
```

A saga name is a lowercase ASCII letter followed by lowercase ASCII letters, digits, dots,
underscores or hyphens, at most 100 characters (`^[a-z][a-z0-9._-]{0,99}$`). `SagaType` applies the rule wherever a
name is made — a saga's declaration, an origin read from event metadata, a row read from a store —
and both schema baselines hold `saga_state.saga_type` and `saga_dead_letters.saga_type` to it with a CHECK constraint:

```text
SagaType value must match ^[a-z][a-z0-9._-]{0,99}$ (a lowercase ASCII letter, then lowercase ASCII letters, digits, '.', '_' or '-', at most 100 characters)
```

A timeout runner claims the sagas of the name its decider declares. Built with
`SagaTimeoutRunner.Builder#sagaRunner`, it is refused unless the runner's saga declares the same
name over the same store and the same state class; at startup the integrations refuse a
`SagaTimeoutRunner` bean whose name a `SagaRunner` bean, or another timeout runner, declares over
another state class, log at `WARN` a `SagaTimeoutRunner` bean whose name no `SagaRunner` bean has,
and at `INFO` the names of a process that runs timeout runners only.

Two runners that declare one name over two state classes are two sagas claiming one identity —
its rows, its lease, its metric series — and are refused at startup whatever their stores:

```text
Two SagaRunner instances declare the saga type <name> over two state classes: one is built from <logic> (state <class>), the other from <logic> (state <class>). A saga type name belongs to one saga: it names its rows, its lease, its metric series and its health components. Give each saga a name of its own in sagaType().
```

**Sagas of a type nothing drives.** At startup the integrations read the saga types the saga store
and the saga dead-letter store hold rows of (`SagaStore#storedSagaTypes`,
`SagaDeadLetterStore#storedSagaTypes`), count the sagas of each type nothing drives that are not
over (`SagaStore#countByStatus`), and refuse the start while a saga that is not over (`STARTED`,
`RUNNING`, `COMPENSATING` or `FAULTED`), or a saga dead-letter entry, is stored under a type that no
`SagaRunner` of the application drives — in a process with no `SagaRunner`, a `SagaTimeoutRunner`
built with `stepLock(...)` drives its type. No runner in such a process delivers the replies of
those sagas, compensates them or replays their entries: a saga renamed without draining, a runner
left out of a deployment, a rollback across a release that added a saga type. The refusal names
each type, its sagas per status that are not over and its dead letters, says that no other process
holds the type's lease live (or that no leadership is configured), and prints the line that lifts
it, merged with the property's current value:

```text
The saga stores hold sagas that are not over, or saga dead letters, of saga types no SagaRunner of this application drives over the store that holds them:
  <type>: <status>=<count>; saga dead letters
No other process holds the lease saga:<type> of these types live. No SagaRunner of this application delivers their replies, compensates them or replays their dead letters. If a saga was renamed or removed, drain it first with the release that drives it: see the section "Changing a stored name" of docs/guide/advanced/type-names.md. In a rollback across a rename of a saga of this application, first restore the saga's subscription name of the release rolled back to (the rename renames the subscription with the saga): on the other release's subscription this application would read past the replies of their sagas. When the release of the new name returns after such a rollback, do not list the old name: discard the collision entries the old release wrote under it (error type org.streamrune.core.saga.SagaTypeCollisionException). If another service, another release during a rollout, or a rollback on its own subscription drives these types over the same database, list them; add this line to the configuration:
  streamrune.saga.other-service-types=<types>
(a hand-wired application passes [<types>] as otherServiceTypes to SagaTypeOwnership.requireNoUnclaimedRows).
```

Three things let a start go on: the type is listed in `streamrune.saga.other-service-types` (a
saga another service drives over a shared database); another process holds the type's lease
`saga:<type>` live (a replica of another release that drives the type, during a rollout —
`SubscriptionLeadership#heldByAnother`; logged at `WARN`); or the type's sagas have all ended
(logged at `WARN`, with this page). Without leadership — a single node, SQLite — no lease is held
by another process, and only the property lifts the refusal.

The live lease lets a start go on; it does not make the type driven once that process stops. With
leadership on (the PostgreSQL default), a release that renames or removes a saga, or a rollback,
deployed as a rolling update starts every replica with the `WARN` while a replica of the other
release still leads the type. When the last of those stops, nothing drives the type's sagas: they
wait, and nothing delivers or times them out. The integrations register a watch over the same rows
as the health component `saga-types` (`SagaTypeWatch`). It is computed when the health is read, at
most once a minute, so a process whose health endpoint nobody reads reports nothing. A type is
reported once two reads in a row find its sagas that are not over, or its saga dead letters,
waiting under a type no runner of the process drives, no other process leads and the property does
not list: the component reads `DEGRADED`, its detail `strandedSagaTypes` names the types, and an
`ERROR` names them when they change. One read in the gap of a lease hand-over between two replicas
of the other release reports nothing; a read that finds nothing stranded clears the component.
`DEGRADED` does not change the overall health status. The next start of any replica is then
refused. A start can also be refused once in the gap of a lease hand-over between two replicas of
the other release; the next attempt starts.

Who else the check refuses: any process that keeps the saga stores and drives none of a stored
type while a saga of it is in flight — a second service on the database, a role of the same
application that runs no `SagaRunner` (an API-only replica), and test contexts that share one
database with different saga beans. Each lists the types, or (the tests) cleans `saga_state` and
`saga_dead_letters` between contexts. With `streamrune.saga.enabled=false`
the application keeps no sagas and runs no check. The check runs after the schema migration: the
integrations obtain the event store first, whose creation applies the migration of the selected
backend, so a first start on a fresh database reads empty tables and logs nothing. A store whose
saga types cannot be read — an unreachable database, a schema that does not exist — refuses the
start: the check cannot tell such a store from one that holds no saga of a type nothing drives. A
store that does not report its saga types at all (an application's own `SagaStore` without
`SagaStore#storedSagaTypes`) skips the check with a `WARN`. The check reads every saga store and
saga dead-letter store the application has — each bean, and each store a runner was built with —
once: an application with two saga stores is checked over both, whichever is the default bean.

Which timeout runners the integrations see: Spring and Quarkus every `SagaTimeoutRunner` bean.
Micronaut sees the `SagaTimeoutRunner` beans it can inject into a list — a singleton class or a
method of a factory — but not a runtime singleton registered with the application context's
registerSingleton method: such a runner is neither reported nor counted as the driver of
its type in a process without a `SagaRunner`. Declare the runner in a factory to make it
visible. A hand-wired application calls
`SagaTypeOwnership.requireNoUnclaimedRows` itself, after `SagaTypeOwnership.requireOneRunnerPerSagaType`.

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
as the newcomer's, and an old dead-letter entry replays as the newcomer — and, under a resolver that
needs a request, it replays under the dead-letter replay's system principal without the newcomer's role
check, although only the old command passed authorization when it was submitted. An alias cannot repair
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
runner names, at `ERROR` when it starts, every name stored in the dead-letter queue that no
registered command answers to; it does not read the command inbox, so a forgotten pin whose
commands are only in the inbox is named by nothing at start.

The pin is the repair only in the release that renames. Once a release has run without the pin, it
has stored inbox rows and dead-letter entries under the new default name, and a pin would make
those unknown in turn. Then keep the new name and add the stored one as an alias
(`CommandNames.Builder#alias`): both answer. Or pin the stored
name **and** add the interim name as an alias. A pin alone leaves the rows of the release that ran
without it unanswered; an alias alone leaves none.

Renaming or moving a saga's state class, its orchestrator or its decider changes nothing stored:
the saga's name is what it returns from `sagaType()`, and a saga in flight across the rename
completes. Give `StoredNamesAssertion` the sagas too (`StoredNamesAssertion#sagas` for the
orchestrators, `StoredNamesAssertion#sagaDeciders` for the deciders), so that a changed
`sagaType()` fails a test.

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

### Changing a saga's name: drain and switch

A saga's name has no alias. Its origins in event metadata, its correlation ids and its idempotency
keys are written once under the name, so a saga changes its name only once no saga of the old name
is in flight. **Rename the saga's subscription with the saga**: each name then reads its replies
behind a checkpoint of its own. A release that ran the subscription under the other saga name would
route the replies of the other name's sagas nowhere (their origin names another saga type) and move
the checkpoint past them: those sagas never receive them, and their deadline compensates them
although every step succeeded.

With every replica stopped (step 1) and their leases gone — a clean stop ends a replica's lease, a
killed replica's lease lives for `streamrune.subscription.single-active-consumer.lease-ttl` (15
seconds by default) — the startup check refuses a release that skips a step: the release that
drives the new name finds sagas of the old name that are not over, and no runner of it. A start
inside a killed replica's lease passes with a `WARN`, and the strand is the watch's to report.
Deployed as a rolling update instead, the new release starts on the old release's live lease and
the sagas of the old name are stranded once the old release stops: the health component
`saga-types` reports it, and the next start is refused. On a subscription the two names share, the
new release has also read past the replies of the old name's sagas; starting the old release again
does not complete them, it times them out.

0. Stop the saga's start events — a release that does not start it, or the producer held — and
   let the release that drives the old name drain it: in-flight sagas end only while a runner of
   their name runs. Quarantined ones need `SagaDeadLetterReplayer.replayAll`, or
   `SagaDeadLetterReplayer.discard` and `SagaDeadLetterReplayer.compensateFaulted`.
1. Stop every replica.
2. Check that no saga of the old name is `STARTED`, `RUNNING`, `COMPENSATING` or `FAULTED`, and
   that no saga dead-letter entry of the old name is left:

```sql
SELECT status, count(*) FROM saga_state WHERE saga_type = 'old-name' GROUP BY status;
SELECT count(*) FROM saga_dead_letters WHERE saga_type = 'old-name';
```

3. Retype the ended sagas of the old name, so that a start event of an ended saga meets a row of
   its own name. A deleted row meets nothing: a start event read again (step 4 skipped, or a
   replay) starts that saga again under the new name, whose idempotency keys the command inbox has
   never seen, so its commands run again. Delete only the rows of sagas whose start events will not
   be read again:

```sql
UPDATE saga_state SET saga_type = 'new-name' WHERE saga_type = 'old-name';
UPDATE saga_dead_letters SET saga_type = 'new-name' WHERE saga_type = 'old-name';
```

4. Give the saga's subscription its new name, and move its checkpoint to the head of the event
   stream: a saga's subscription of a new name that states no start is refused, and one that starts
   at the first event reads every old start event. With
   every replica stopped, write the subscription's row of the checkpoint table with the event
   store's last global offset:

```sql
INSERT INTO subscription_checkpoint (projection_name, last_offset, start_offset)
SELECT 'new-subscription', COALESCE(MAX(global_offset), 0), COALESCE(MAX(global_offset), 0)
FROM event_stream WHERE true
ON CONFLICT (projection_name) DO UPDATE
SET last_offset = EXCLUDED.last_offset, start_offset = EXCLUDED.start_offset;
```

5. Start the release that drives the new name.

Never change the name in the release that fixes a quarantined naming mistake: its `FAULTED` sagas
are not over under the old name, and the startup check refuses exactly that.

**Rolling back a name change.** A rollback to the release of the old name is a drain-and-switch in
the other direction, done with the release of the new name: drain the new name's sagas, then
retype. If that release cannot run, roll back with the saga's subscription under the old name, at
its own checkpoint — the rename renamed it, so the old release reads where it stopped — and add the
line the startup refusal prints for the new name: the new name's sagas then wait behind their own
subscription's checkpoint, untouched. The old release quarantines each start event of the new
name's sagas that it meets as a collision with their row, which runs nothing, as a saga dead-letter
entry of its own type with the saga id as its target — so retention keeps it. Before the new
release returns, discard those entries with the old release
(`SagaDeadLetterReplayer.discard(null, offset)`; their error type is
`org.streamrune.core.saga.SagaTypeCollisionException`), or delete them once it has stopped; do not
list the old name for the new release, which would keep them for good. The new release then starts
and completes the new name's sagas. Never run the old release on the new name's subscription: it
would read past the replies of the new name's sagas, and they would be compensated at their
deadline on the new release's return.

**Adding a saga type.** Release N+1 adds the saga "refund". During the rollout a replica of N that
restarts starts, because a replica of N+1 holds the lease `saga:refund` live. Without leadership,
and for a rollback after N+1's replicas have stopped and its lease has expired, N refuses to start while a "refund" saga is in
flight or has a dead-letter entry. Add the line the refusal prints to N's configuration —
`streamrune.saga.other-service-types=refund` — before N+1 rolls out, or make it the first step of a
rollback. The "refund" sagas then wait, untouched, for N+1's return; N cannot drain them, as it has
no runner and no replayer for the type.

**Removing a saga type.** Release N+1 drops the saga "refund": drain it as in steps 0–2 above, then
remove it; its ended sagas may stay (each start logs them at `WARN`) or be deleted. Or list
"refund" in N+1's `streamrune.saga.other-service-types` and leave its sagas to an operator. While a
replica of N still leads the type during the rollout, N+1 starts on the live lease with a `WARN`;
once the last replica of N stops, "refund" sagas that are not over are stranded: the health
component `saga-types` reads `DEGRADED` and the next start of N+1 is refused. A rollback to N
deployed while N+1 runs starts the same way and strands the type N+1 added when N+1 stops.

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
| `IdempotencyKeyConflictException` stamped `UNKNOWN`: the key is recorded on the command's own stream under a name no command class of this release answers to (a renamed command without a pin or an alias, an alias removed too early) | **rejected**, not counted by the circuit breaker: the caller sees an `IllegalArgumentException` | **quarantined**: the saga is `FAULTED`, the event a saga dead-letter entry | **retried**, counted toward the give-up horizon | the message names the key, both names and both streams, and says no command class answers to the recorded name | in the release that renames, pin the stored name; once a release has stored the new name, add the stored one as an alias ([Renaming or moving a class](#renaming-or-moving-a-class)); deploy, then replay |
| `IdempotencyKeyConflictException` on another stream, or stamped `KNOWN` or `UNSTAMPED`: the key is recorded for another command — another stream, or a name of another registered class (a saga whose `handle` returns other commands for the same event than it did) | **rejected**, not counted by the circuit breaker | **compensated** | **failed**: the compensation is abandoned | a request: the exception. A saga: a `COMPENSATED` saga (forward) or a `FAILED` one (compensation) | not a naming mistake: a key is reused for another command. Fix the caller, or make the saga's `handle` return the same commands for the same event |

The error type of the entry is the class of the failure the command bus raised: the refusal itself,
unless a decorator of the bus wraps it in another exception, whose class and message the entry then
carries. The saga is quarantined either way: the classifier reads the whole cause chain.

A request's command is replayed from the dead-letter queue by `DeadLetterRetryRunner`. Each replay
that fails with `UnregisteredEventClassException` or `UnknownEventTypeException` before the fix is
deployed counts an attempt, so an entry can be exhausted by the ladder (five attempts, about a
quarter of an hour by default) and dropped under `discardAfterMaxRetries`; after that it takes an
operator's `DeadLetterRetryRunner#retry`. A request's command refused for its own name or key is
not dead-lettered: the caller sends it again after the fix.

**Unknown command type in the dead-letter queue.** The first symptom of a missing pin or alias in
production is usually the dead-letter runner: when it starts, it logs at `ERROR` every stored
command type no registered command answers to; on every poll that meets such an entry it counts
`streamrune.dlq.unknown_command_type`, tagged by the stored name, and logs one `WARN` naming the
unknown names. The entry counts no attempt: it is never exhausted, and never dropped under
`discardAfterMaxRetries`, for a failure that is not the command's — a missing pin, a rollback to an
older release, an older replica holding the runner's lease during a rolling deployment; the
dead-letter retention sweep still deletes it by its age (`streamrune.dead-letter.retention-max-age`,
seven days by default). Pin the name in the release that renames, or add the stored name as an
alias once a release has stored the new one; the entry then replays under its key, and the inbox deduplicates a replay
two replicas race on. A replay runs only on the stream the entry was stored for: a command the
current release routes to another stream is refused, and the refusal is counted as a failed
attempt.

A saga's forward command is never dead-lettered. The saga is quarantined instead, through the same
path as an orchestrator that throws: its triggering event becomes a saga dead-letter entry, the saga
is `FAULTED`, its later events are held behind the entry, and the subscription goes on. Nothing is
compensated, the other sagas of the type keep running, and the timeout runner does not claim a
`FAULTED` saga. The step logs at `ERROR`:

```text
Saga <saga id> of type <saga type>: forward command <command> (index <index>) of the event at offset <offset> was refused for a type name or a registration: an event or command class has no registered name, a command class has no decider, or a stored name is not known to the registry that reads it. <count> command(s) of the step ran before it in this delivery. Nothing is compensated: the event is quarantined as a saga dead-letter entry and the saga is FAULTED; the other sagas go on. Register the class or the name (a command renamed in this release pins its stored name; once a release has stored its new name, it keeps that name and adds the stored one as an alias), deploy, then run SagaDeadLetterReplayer.replayAll for the saga: the step runs again under the same keys and the commands already stored answer from the command inbox.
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

**A saga id held by another saga type.** The saga store keeps one row per saga id. A start event
whose saga id is held by a row of another saga type — a saga that ended under a former name and was
not retyped (step 3 of the drain-and-switch), or two saga types that derive one saga id — would be
refused by the store on every delivery. It is quarantined instead as a saga dead-letter entry with
no saga id, of the starting saga's type, at the event's offset, with the error type
`org.streamrune.core.saga.SagaTypeCollisionException` and the saga id as its target; the
subscription goes on and nothing is written for the saga. The target keeps the entry from the saga
dead-letter retention and counts it in the `streamrune.saga.faulted_backlog` gauge, and
`SagaDeadLetterReplayer.replayAll(sagaId)` folds it in. A redelivery of the event finds the entry
and writes no second one. The step logs at `ERROR`:

```text
Saga id collision: '<saga id>' is already owned by saga type '<type>', but saga type '<type>' tried to start/claim the same id. Two distinct saga types must not derive the same SagaId — give each type a distinct id prefix (e.g. "fulfillment-" + orderId vs "refund-" + orderId). The start event is quarantined as a null-saga dead-letter entry of the saga type <type>, with the saga id as its target, so retention keeps it and the faulted backlog gauge counts it, and the subscription goes on. Retype or delete the other saga type's row (the drain-and-switch of the type names guide page), or give the two sagas distinct saga ids, then replay the entry with SagaDeadLetterReplayer.replay(null, offset).
```

A replay before the repair answers `STILL_POISON` and keeps the entry; once the row is retyped, the
replay finds the ended saga of its own type and discards the entry as moot. Two saga types that
derive one saga id need distinct ids (a prefix per type) and are replayed after that fix. A replay
later than the command-inbox retention after its first attempt answers `STALE_REDRIVE_BLOCKED`;
nothing of a start that met another type's row was ever dispatched, so `replay(..., force=true)` is
safe there. A start
event that is poison before its saga's row exists (its `evolve` throws) over such a row keeps its
entry under its saga id and stays without a row, logged at `ERROR`; a replay of that entry while
the other row is still there records the collision on the same entry.

An `UnknownEventTypeException` met while a saga's subscription reads its page of events is not one
of these: the subscription stops at its checkpoint and retries the page until a release that
registers the name reads it.

Deploy the readers of a new event type before any writer emits it (production guide, procedure 2):
a rollout that follows the rule never meets a stored name a replica does not resolve.
