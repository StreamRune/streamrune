# Getting Started with StreamRune

This guide walks you from an empty Gradle project to a running event-sourced application
with a projection and a command bus. By the end you will have a working `OrderDecider`,
an in-memory event store, and a simple read model — all tested without a database.

---

## Prerequisites

| Requirement | Minimum | Check |
|---|---|---|
| Java | 25.0.3 | `java -version`. On an earlier update of Java 25 a virtual thread can wake late from a timed wait, and StreamRune logs a warning. On GraalVM, start the JVM with `-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler`: the Graal JIT is not supported (see [Supported JVMs](production.md#supported-jvms)) |
| Gradle | 9.1 | `gradle --version`. 9.1 is the first Gradle release that runs on Java 25; StreamRune itself is built and tested with Gradle 9.9.4 (its wrapper) |
| PostgreSQL | 17 | Only required for production; unit tests use `InMemoryEventStore`. Tested on 17 and 18; an older server is refused at startup. A single-instance service can run on one SQLite file instead: see [SQLite backend](sqlite.md) |

---

## Add StreamRune

StreamRune's modules all share the `org.streamrune` group and one version. Releases from `1.1.0` on
are in StreamRune's own Maven repository, `https://maven.streamrune.com`; `1.0.0` is on Maven
Central. Add the repository to your build beside Maven Central, which serves the libraries
StreamRune needs. There is no local build step, and each module pulls in the rest of the framework
it needs transitively.

Gradle (Kotlin DSL), in `build.gradle.kts`, or inside `dependencyResolutionManagement` in
`settings.gradle.kts` when your build declares its repositories there:

```kotlin
repositories {
    mavenCentral()
    maven("https://maven.streamrune.com") {
        content { includeGroup("org.streamrune") }
    }
}
```

The same in the Groovy DSL, for `build.gradle` or `settings.gradle`:

```groovy
repositories {
    mavenCentral()
    maven {
        url = 'https://maven.streamrune.com'
        content { includeGroup 'org.streamrune' }
    }
}
```

Maven, in `pom.xml`:

```xml
<repositories>
  <repository>
    <id>central</id>
    <url>https://repo.maven.apache.org/maven2</url>
    <snapshots><enabled>false</enabled></snapshots>
  </repository>
  <repository>
    <id>streamrune</id>
    <url>https://maven.streamrune.com</url>
    <releases><enabled>true</enabled></releases>
    <snapshots><enabled>false</enabled></snapshots>
  </repository>
</repositories>
```

`central` stands first because Maven asks the repositories in the order of the POM, for every
dependency: without that entry it asks `https://maven.streamrune.com` for all other libraries too.

**Behind a repository proxy.** If your builds reach the internet only through a repository manager,
such as Artifactory or Nexus, add `https://maven.streamrune.com` there as a remote (proxy) Maven
repository for the group `org.streamrune`.

**Checking a signature.** Every file of a release has a signature beside it, the file name with
`.asc` added. The signing key is the subkey `DD5FB919F9840BAC98C2A75BBFCD57F788AF7AA9` of the primary
key `21A592D07E39676CC2A9094A58B38729D260BCA4`. To check a file, here the jar of `streamrune-core`:

```bash
url=https://maven.streamrune.com/org/streamrune/streamrune-core/1.1.0/streamrune-core-1.1.0.jar
curl -fO "$url" -fO "$url.asc"
gpg --keyserver hkps://keyserver.ubuntu.com --recv-keys 21A592D07E39676CC2A9094A58B38729D260BCA4
gpg --verify streamrune-core-1.1.0.jar.asc streamrune-core-1.1.0.jar
```

`gpg` reports a good signature and prints both fingerprints; compare them with the two above. It adds
a warning that the key is not certified, because you have not signed the key yourself. The files of
`1.0.0` on Maven Central are signed with the same key.

The next section shows a complete `build.gradle.kts` for `1.1.0`, the latest release (the
[CHANGELOG](../../CHANGELOG.md) says what it contains). The unsigned preview of the next
release, its version and the Maven Central snapshot repository it needs are in
[Preview builds](../../README.md#preview-builds).

---

## Gradle Dependencies

Create a new Gradle project. A minimal `build.gradle.kts` that pulls in all required
modules looks like this:

```kotlin
plugins {
    java
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
    maven("https://maven.streamrune.com") {
        content { includeGroup("org.streamrune") }
    }
}

dependencies {
    // Core abstractions: Decider, EventStore, DomainEvent, AggregateState
    implementation("org.streamrune:streamrune-core:1.1.0")

    // Runtime: StreamRune facade, VirtualThreadCommandBus, MultiProjectionRunner
    implementation("org.streamrune:streamrune-runtime:1.1.0")

    // Testing: InMemoryEventStore, EventStoreFixture
    testImplementation("org.streamrune:streamrune-test:1.1.0")

    // JUnit: the test kit runs on JUnit Jupiter 5.12.2 or newer and leaves the version to you
    testImplementation("org.junit.jupiter:junit-jupiter:6.1.3")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}
```

> Every `org.streamrune` coordinate is at version `1.1.0`, resolved from `https://maven.streamrune.com`. Gradle
> pulls in each module's own framework dependencies (e.g. `streamrune-crypto-api`) transitively, so
> you only declare the modules you use directly.

For production persistence add the PostgreSQL module:

```kotlin
// PostgreSQL-backed event store
implementation("org.streamrune:streamrune-postgres:1.1.0")
```

or, for a small service that runs as one instance, the SQLite module (see
[SQLite backend](sqlite.md)):

```kotlin
// SQLite-backed event store and every other store, on one file
implementation("org.streamrune:streamrune-sqlite:1.1.0")
```

---

## Define Domain Events as a Sealed Interface

Events are immutable facts. Use a sealed interface so the compiler warns when a switch is
missing a variant.

```java
package com.example.order;

import org.streamrune.core.DomainEvent;

public sealed interface OrderEvent extends DomainEvent
    permits OrderEvent.OrderCreated,
            OrderEvent.OrderConfirmed,
            OrderEvent.OrderCancelled {

  /** Emitted when an order is first placed. */
  record OrderCreated(String orderId, String customerId) implements OrderEvent {}

  /** Emitted when an order is confirmed for fulfilment. */
  record OrderConfirmed(String orderId) implements OrderEvent {}

  /** Emitted when an order is cancelled, preserving the reason for audit. */
  record OrderCancelled(String orderId, String reason) implements OrderEvent {}
}
```

---

## Define Aggregate State

State is derived from events. It is never stored directly in the event store (unless you
enable snapshots for performance). Use a record for immutability and provide a no-arg
constructor that represents the initial state before any events have been applied.

```java
package com.example.order;

import org.streamrune.core.AggregateState;

public record OrderState(String orderId, String customerId, OrderStatus status)
    implements AggregateState {

  /** Initial state — no fields populated, stream version is 0. */
  public OrderState() {
    this(null, null, OrderStatus.NEW);
  }

  public OrderState withStatus(OrderStatus newStatus) {
    return new OrderState(orderId, customerId, newStatus);
  }
}
```

```java
package com.example.order;

public enum OrderStatus { NEW, CONFIRMED, CANCELLED }
```

---

## Implement a Decider

Commands go in a sealed interface, then the `OrderDecider` handles each variant:

Every command type must implement the `org.streamrune.core.Command` marker interface — the
builder's `register(...)` is bounded `<C extends Command>`, so a command that does not extend
`Command` will not compile. `Command` is a pure marker, and commands are transient input: the
framework never writes one to the event store. The one exception is the dead letter queue. When
you configure a `DeadLetterQueue`, a command that fails on an infrastructure error after its
retries is stored as JSON (written with the bus's `ObjectMapper`) and rebuilt from that JSON on
every replay, so its type has to round-trip through Jackson. Records do by default; a plain class
needs a default constructor or a `@JsonCreator`. Nothing checks this at registration; see
[Retry and resilience › Dead-letter queue](advanced/retry-and-resilience.md#dead-letter-queue).

```java
package com.example.order;

import org.streamrune.core.Command;

public sealed interface OrderCommand extends Command
    permits OrderCommand.CreateOrder,
            OrderCommand.ConfirmOrder,
            OrderCommand.CancelOrder {

  record CreateOrder(String orderId, String customerId) implements OrderCommand {}
  record ConfirmOrder(String orderId) implements OrderCommand {}
  record CancelOrder(String orderId, String reason) implements OrderCommand {}
}
```

```java
package com.example.order;

import java.util.List;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainException;

public class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {

  @Override
  public OrderState initialState() {
    return new OrderState();
  }

  @Override
  public List<OrderEvent> decide(OrderCommand cmd, OrderState state) {
    return switch (cmd) {

      case OrderCommand.CreateOrder c -> {
        if (state.orderId() != null)
          throw new DomainException("Order " + c.orderId() + " already exists");
        yield List.of(new OrderEvent.OrderCreated(c.orderId(), c.customerId()));
      }

      case OrderCommand.ConfirmOrder c -> {
        if (state.orderId() == null)
          throw new DomainException("Order " + c.orderId() + " does not exist");
        if (state.status() != OrderStatus.NEW)
          throw new DomainException(
              "Cannot confirm an order with status " + state.status());
        yield List.of(new OrderEvent.OrderConfirmed(c.orderId()));
      }

      case OrderCommand.CancelOrder c -> {
        if (state.orderId() == null)
          throw new DomainException("Order " + c.orderId() + " does not exist");
        if (state.status() == OrderStatus.CANCELLED)
          throw new DomainException("Order is already cancelled");
        yield List.of(new OrderEvent.OrderCancelled(c.orderId(), c.reason()));
      }
    };
  }

  @Override
  public OrderState evolve(OrderState state, OrderEvent evt) {
    return switch (evt) {
      case OrderEvent.OrderCreated e  ->
          new OrderState(e.orderId(), e.customerId(), OrderStatus.NEW);
      case OrderEvent.OrderConfirmed e -> state.withStatus(OrderStatus.CONFIRMED);
      case OrderEvent.OrderCancelled e -> state.withStatus(OrderStatus.CANCELLED);
    };
  }
}
```

`decide` and `evolve` have no dependencies — no constructor injection required. The
business rules live here, and here alone.

`CreateOrder` first checks that the order does not exist yet, and `ConfirmOrder` and `CancelOrder`
check that it does. The bus runs `decide` for any command whose id it can extract, whether or not
that stream already has events, so without these checks a second `CreateOrder` for the same id
would append another `OrderCreated` and `evolve` would reset a confirmed order to `NEW`, and a
`ConfirmOrder` for an id nobody created would append an `OrderConfirmed` to an empty stream.

Every command the state does not allow is rejected by throwing `DomainException`: the caller of
`execute(...)` gets the exception, nothing is appended, and the command is never dead-lettered or
counted by the circuit breaker. Do not answer an invalid command with an empty list. An empty list
means the command succeeded and had nothing to record, so a `default -> List.of()` branch reports
every invalid command as a success. The switch above has no `default`: it covers every command the
sealed `OrderCommand` permits, so a new command without a case of its own does not compile.

---

## Wire with StreamRune.builder()

Start with the `InMemoryEventStore` so nothing needs a database to run. Like the PostgreSQL store,
it stores each event as JSON and reads it back through an `EventTypeRegistry`, so register every
event type — and the state type, for snapshots — the way production will. Give the same registry
to the facade: the command bus stores each event under the name the registry gives its class, and
fails a command whose event class has no name there with `UnregisteredEventClassException` before
anything is written:

```java
import java.util.function.Function;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.StreamRune;
import org.streamrune.test.InMemoryEventStore;

var typeRegistry = SimpleEventTypeRegistry.builder()
    .registerEvent(OrderEvent.OrderCreated.class)
    .registerEvent(OrderEvent.OrderConfirmed.class)
    .registerEvent(OrderEvent.OrderCancelled.class)
    .registerState("OrderState", OrderState.class)
    .build();
var eventStore = new InMemoryEventStore(typeRegistry);


// The aggregate type names the aggregate; every stream is "<type>:<id>".
static final AggregateType ORDER = AggregateType.of("order");

// The id extractor returns a typed AggregateId (not a raw String):
// register(...) expects Function<C, AggregateId>. Each variant carries its
// own orderId, so match over the sealed command to pull it out.
Function<OrderCommand, AggregateId> orderId = cmd -> switch (cmd) {
  case OrderCommand.CreateOrder c  -> AggregateId.of(c.orderId());
  case OrderCommand.ConfirmOrder c -> AggregateId.of(c.orderId());
  case OrderCommand.CancelOrder c  -> AggregateId.of(c.orderId());
};

var streamRune = StreamRune.builder()
    .eventStore(eventStore)
    // The registry the store reads with: the bus names every event through it.
    .eventTypeRegistry(typeRegistry)
    // Register the aggregate type with the command type, the id extractor and the decider.
    // One registration for the whole sealed OrderCommand hierarchy.
    .register(ORDER, OrderCommand.class, orderId, new OrderDecider())
    .build();
```

### Aggregate types

The `AggregateType` is the name an aggregate's streams carry: `order` plus the id `ord-1` is the
stream `order:ord-1`. Two aggregates may therefore use the same id value without sharing a stream.

- **Syntax:** a lowercase letter, then lowercase letters, digits and underscores, at most 32
  characters (`[a-z][a-z0-9_]{0,31}`). `AggregateType.of(...)` refuses anything else.
- **It is permanent.** The type is part of every stored stream key, so renaming it renames the
  streams.
- **One constant per aggregate**, kept beside the aggregate's state in the domain module
  (`Order.TYPE`), and used by every registration and every `StreamId.of(...)` for that aggregate.
- **One registration per command type.** `register(...)` refuses a command type that is already
  registered.
- **Overlapping command roots share a type.** If one registered command type is assignable to
  another (a supertype and its subtype), both must be registered under the same aggregate type.
  Unrelated command roots may share a type too.
- **One decider instance belongs to one type.** Registering the same decider object under two
  types is refused.

Key builder methods:

| Method | Purpose |
|---|---|
| `.eventStore(EventStore)` | Sets the persistence backend |
| `.eventTypeRegistry(EventTypeRegistry)` | The registry the command bus names every event through; required with `.eventStore(...)`, where it is the registry that store reads with |
| `.register(aggregateType, commandType, idExtractor, decider)` | Maps a command class to its decider under an aggregate type; `idExtractor` is `Function<C, AggregateId>` and locates the aggregate stream. Build the id with `AggregateId.of(...)`: it refuses a blank value, one longer than 255 characters, or one containing a control character (see below) |
| `.registerProjection(...)`, `.projectionRunner(...)`, `.projectionRunnerFactory(...)`, `.subscriptionConfig(...)` | Deprecated: build a `MultiProjectionRunner` beside the facade (see [Add a projection](#add-a-projection)) |
| `.build()` | Constructs and validates the facade |

`AggregateId.of(...)` is the *ingress* factory for a client-supplied id. It throws `IllegalArgumentException` for a blank value, one longer than 255 characters, or one containing a control character — C0 (`U+0000`–`U+001F`, which includes CR, LF, TAB and NUL), DEL (`U+007F`) or C1 (`U+0080`–`U+009F`) — without echoing the value. An aggregate id is stored verbatim in the `aggregate_id` column of `event_stream` (beside its `aggregate_type`) and of the audit and dead-letter tables — no table holds a composed id; `order:ord-1` is only how Java and JSON show the pair — so a CR/LF there forges a line for every reader and a NUL makes the PostgreSQL write fail. The `aggregate_id` columns are `VARCHAR(255)`, so without the length check a longer id would fail the append with an SQL error instead of a client error; a stream id built from a longer id is refused before any interceptor runs. The length is counted in UTF-16 code units (`String.length()`): a character outside the Basic Multilingual Plane, such as an emoji, counts as two, so the check is slightly stricter than the column and every id it accepts fits. Called in the id extractor, `of` fails the command inside the bus before any interceptor runs: nothing is audited, appended or dead-lettered. An id that holds half of a surrogate pair (`"\ud83d"` alone in a JSON string) is refused too, by `of` and by the constructor: UTF-8 cannot write it, and a store would keep it as `?`, under the id of another stream. Map the exception to a `400`, as you would for a blank id. Bind the client value as a `String`, not as an `AggregateId` field: Jackson builds the record through its canonical constructor, which is the *decode* path and checks neither the length nor control characters, because the framework rebuilds stored ids through it. Use the constructor yourself only for an id derived from data already stored, such as a saga's state (see [Sagas](advanced/saga.md)).

### Text and numbers the event store refuses

Every shipped event store refuses, before anything is written, an append whose events hold a value
one of its backends cannot store or the store cannot read back, and refuses it the same on
PostgreSQL, on SQLite and in memory:

- a string or a property name holding U+0000 (`"\u0000"` in a request body is valid JSON, and
  Jackson binds it to a NUL character; PostgreSQL's `jsonb` cannot store it);
- half of a surrogate pair written as an escape (`"\ud83d"` without its other half in the JSON the
  event is stored as), in a string or a property name. Only a serializer of your own that writes raw
  JSON (`@JsonRawValue`, `writeRaw`) puts one there; the framework's mapper writes the character,
  which is stored as `?` (below);
- a number PostgreSQL's `numeric` cannot hold: a written exponent beyond ±1073741823 (even on a
  zero), more than 131072 digits before the decimal point or 16383 after it (`{"amount": 1e200000}`
  binds to a `BigDecimal`);
- a value longer or deeper than the store's `ObjectMapper` reads back (its `StreamReadConstraints`):
  a number with more digits as it is read back than `maxNumberLength` (PostgreSQL returns a number
  in plain notation, so `1E+1000` reads back as 1001 digits, one more than Jackson's default), a
  string beyond `maxStringLength`, a property name beyond `maxNameLength`, a nesting beyond
  `maxNestingDepth`.

The plaintext of an `@Encrypted` field is held to the same rules, and so is the length of its stored
text, checked against `maxStringLength` before anything is encrypted: the ciphertext in Base64,
computed from the engine's bound of its ciphertext (`CryptoEngine.maxCiphertextLength`). That is 4/3
of the plaintext's UTF-8 bytes and the overhead (a nonce, a tag, a header) with the key-store
engines and AWS KMS, and about 16/9 with Vault transit, whose ciphertext is itself Base64 text. With
Jackson's default of 20,000,000 characters, an ASCII plaintext of about 15 million characters is the
most an encrypted field holds with the key-store engines and AWS KMS, and about 11 million with
Vault transit. Every event of the append is checked before the first one is encrypted, so a refused
append creates no subject key. A snapshot save applies the same rules to the state. The refusal is
an `UnstorableValueException`, an `IllegalArgumentException`: the command bus neither retries it,
nor dead-letters it, nor counts it toward the circuit breaker. Map it to a `400`, as you would for
an invalid id. Its message names the event of the append and the place of the value as a JSON
Pointer (`The payload of event 1 of 1 for stream 'order:o-1' cannot be stored: the string at
/customer/name holds U+0000, …`) and carries none of the client's data: only the property names your
classes declare appear in the pointer, a map key is shown as `*`, and a refused key is not shown at
all. The six characters `\u0000` written as text are a string like any other and are stored.

**Text with half of a surrogate pair is stored with `?` in its place, not refused.** A Java string
can hold half of a character that UTF-16 writes as a pair, such as an emoji: a request body with
`"\ud83d"` alone in a string, or text a client cut at a fixed length. UTF-8 cannot write it, so
PostgreSQL, SQLite and the in-memory store keep `?` for each half, in events, metadata, snapshots
and `@Encrypted` fields. The state rebuilt from the log then holds `?` where `decide` saw the half,
so do not compare, hash or sign such text before it is stored. The same half
written as an escape into the stored JSON is refused, as listed above. If your application must keep
client text exactly, refuse it where it enters (`StandardCharsets.UTF_8.newEncoder().canEncode(text)`).
Identifiers are held to a stricter rule: they [refuse such text](production.md#security-checklist).

---

## Execute Commands and Inspect Results

`StreamRune.execute(command)` loads the aggregate history, runs `decide`, appends the
resulting events, and returns a `CommandResult`:

```java
import org.streamrune.core.CommandBus.CommandResult;

// Create an order
CommandResult result = streamRune.execute(
    new OrderCommand.CreateOrder("ord-1", "cust-42"));

System.out.println(result.events());         // [OrderCreated[orderId=ord-1, ...]]
System.out.println(result.streamId());       // order:ord-1
System.out.println(result.finalVersion());   // Version[value=1]
System.out.println(result.globalOffsets());  // [GlobalOffset{1}]

// Confirm the same order
streamRune.execute(new OrderCommand.ConfirmOrder("ord-1"));

// Attempt a duplicate confirmation — throws DomainException
try {
    streamRune.execute(new OrderCommand.ConfirmOrder("ord-1"));
} catch (DomainException e) {
    System.out.println("Rejected: " + e.getMessage());
}
```

`CommandResult` fields:

| Field | Type | Description |
|---|---|---|
| `events()` | `List<? extends DomainEvent>` | Events produced by this command |
| `streamId()` | `StreamId` | The aggregate stream that was updated |
| `finalVersion()` | `Version` | Stream version after the append |
| `globalOffsets()` | `List<GlobalOffset>` | Position of each event in the global log |
| `envelopes()` | `List<EventEnvelope>` | The appended events with their metadata |
| `reason()` | `ShortCircuitReason` | `NONE` (executed), `VETOED` (rejected — no events), or `IDEMPOTENT_REPLAY` (a prior keyed execution's events — a success, not a rejection). See [API reference §2.3](../reference/api.md#23-commandbus) and [Idempotency](advanced/idempotency.md) |

---

## Add a Projection

A projection implements `Projection.process(List<EventEnvelope>)` and builds a read
model. Here is a simple in-memory order registry:

```java
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.Projection;

public class OrderRegistry implements Projection {

  private final Map<String, String> statusByOrderId = new ConcurrentHashMap<>();

  @Override
  public void process(List<EventEnvelope> batch) {
    for (var envelope : batch) {
      switch (envelope.event()) {
        case OrderEvent.OrderCreated e   -> statusByOrderId.put(e.orderId(), "NEW");
        case OrderEvent.OrderConfirmed e -> statusByOrderId.put(e.orderId(), "CONFIRMED");
        case OrderEvent.OrderCancelled e -> statusByOrderId.put(e.orderId(), "CANCELLED");
        default -> {} // ignore unrelated events
      }
    }
  }

  public String statusFor(String orderId) {
    return statusByOrderId.get(orderId);
  }
}
```

> **Note:** `OrderRegistry` is registered `AT_LEAST_ONCE_IDEMPOTENT` — a `ConcurrentHashMap.put`
> of the same status is idempotent, so a redelivered batch leaves the registry as it was. The runner
> hands an `AT_LEAST_ONCE_IDEMPOTENT` projection no transaction-scoped repository, so the one-arg
> `process(List)` above is all it needs. In a framework integration the same bean declares
> `@ProjectionConfig(name = "order_registry", deliveryMode = AT_LEAST_ONCE_IDEMPOTENT)`
> (`org.streamrune.core.ProjectionConfig`); for a
> PostgreSQL read model extend `org.streamrune.core.projection.BaseProjection` over the
> `ProjectionRepository` bean (the default read-model store's `JdbcProjectionRepository`) and declare
> `TRANSACTIONAL_LOCAL` — its `save()`/`findById()`/`delete()` helpers then work in the same
> transaction as its checkpoint in `readmodel_checkpoint`. See
> [Delivery modes](concepts.md#delivery-modes--what-a-projection-promises).

A **projection runner** feeds the projections. `MultiProjectionRunner` takes one registration or
many, and `start()` runs each one on its own virtual thread.

Each registration names where its checkpoint lives — a `CheckpointTarget`: an `OffsetStore` that
remembers how far it has read, paired with the `AtomicBatchProcessor` that says whether a batch's
read-model writes and its checkpoint commit together. A `ReadModelStore` (such as
`PostgresReadModelStore`) is one, for projections whose read models live in it. The framework ships
a PostgreSQL-backed `PostgresOffsetStore`; for a database-free example use
`org.streamrune.test.InMemoryOffsetStore` from `streamrune-test` (test scope, or write the twelve
lines yourself — `OffsetStore` is a small interface). `OrderRegistry` writes to its own map, so it
is registered on `offsetStore.subscriptionCheckpoint()`, which pairs the store with
`AtomicBatchProcessor.nonAtomicAtLeastOnce()`: `process`, then the checkpoint save, two commits.

The runner stands beside the facade and reads the event store the facade writes to. The complete
wiring, with `typeRegistry`, `ORDER` and `orderId` from
[above](#wire-with-streamrunebuilder):

```java
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.StreamRune;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

var eventStore = new InMemoryEventStore(typeRegistry);
var streamRune = StreamRune.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(typeRegistry)
    .register(ORDER, OrderCommand.class, orderId, new OrderDecider())
    .build();

var registry = new OrderRegistry();
var offsetStore = new InMemoryOffsetStore();

var projections = MultiProjectionRunner.builder()
    .eventStore(eventStore)
    .register(ProjectionName.of("order_registry"), registry, ProjectionErrorStrategy.HALT,
        ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT, offsetStore.subscriptionCheckpoint())
    .build();

projections.start();

streamRune.execute(new OrderCommand.CreateOrder("ord-1", "cust-42"));
// The runner applies the event a moment later: registry.statusFor("ord-1") is then "NEW".

// On shutdown: the runner first, then the facade.
projections.stop();
streamRune.close();
```

Once the runner has read the stream to its end, it reads again every 5 seconds.
`.subscriptionConfig(...)` sets another interval, and `.appendSignal(...)` wakes it after each
append, on PostgreSQL with a `PostgresAppendSignal`.

---

## Framework Integration (Brief)

StreamRune integrates with Spring Boot, Quarkus, and Micronaut through dedicated modules
that auto-configure the event store, command bus, and projections from application
properties. Add the appropriate starter and the integration wires everything up — no manual
`builder()` call required.

The injectable command sender is **`org.streamrune.core.CommandBus`** (each integration produces
a `VirtualThreadCommandBus` that implements it). There is no injectable `StreamRune` bean — the
`StreamRune` facade is the programmatic bootstrap API only. Inject `CommandBus` and call
`bus.execute(command)`:

```java
// Spring
@RestController
@RequestMapping("/orders")
class OrderController {
  private final org.streamrune.core.CommandBus bus;
  OrderController(org.streamrune.core.CommandBus bus) { this.bus = bus; }

  @PostMapping
  String place(@RequestBody OrderCommand.CreateOrder cmd) {
    return bus.execute(cmd).streamId().toString();
  }
}
```

The same `CommandBus` injection works in Quarkus (`@jakarta.inject.Inject`) and Micronaut
(constructor injection).

| Framework | Starter module |
|---|---|
| Spring Boot | `streamrune-spring` |
| Quarkus | `streamrune-quarkus` |
| Micronaut | `streamrune-micronaut` |

[Spring Boot, Quarkus and Micronaut](frameworks.md) shows the build file, the configuration, the
beans, a read model and the health check of each, and the
[configuration reference](configuration.md) lists every property. The
[ecommerce demo](https://github.com/StreamRune/streamrune-ecommerce-demo) — a separate repository —
shows all three frameworks wired end to end.

---

## Shutdown

`StreamRune` implements `AutoCloseable`. Use try-with-resources or call `close()` on
shutdown:

```java
streamRune.close();   // stops projections, closes the command bus and the event store it created
```

The facade closes the event store it created from a factory (a PostgreSQL store in group-commit
mode holds a thread until then), but not one you passed it with `eventStore(...)`: close that
yourself after the facade.

This applies to the programmatic facade. When you use one of the framework integrations you do
not build or close `StreamRune` yourself — the integration owns the lifecycle of the command bus
and projections and shuts them down with the application context.

---

## What Next?

| Guide | Description |
|---|---|
| [concepts.md](concepts.md) | Deep-dive on CQRS/ES theory |
| [testing.md](testing.md) | Unit, integration, and fixture-based tests |
| [read-model-stores.md](read-model-stores.md) | Where read models and their checkpoints live, routing, several stores in one application |
| [advanced/idempotency.md](advanced/idempotency.md) | Effectively-once command execution with `IdempotencyKey` |
| [advanced/gdpr-erasure.md](advanced/gdpr-erasure.md) | Crypto-shredding and GDPR right-to-erasure |
| [migrating-from-axon.md](migrating-from-axon.md) | Moving an Axon Framework application: concepts, code, event history, cutover |
| [advanced/type-names.md](advanced/type-names.md) | What is stored under an event, command or saga name, and what each component does with a name the running release cannot match |
| [../QUICKSTART.md](../QUICKSTART.md) | Five-minute copy-paste bootstrap |
| [streamrune-ecommerce-demo](https://github.com/StreamRune/streamrune-ecommerce-demo) | Full demo with Spring, Quarkus, and Micronaut (separate repository) |
