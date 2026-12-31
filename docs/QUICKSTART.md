# StreamRune Quick Start

Step-by-step guide to building your first event-sourced application with StreamRune.

## Prerequisites

- **Java 25**, update 25.0.3 or later — StreamRune uses virtual threads and modern APIs, and on an
  earlier update a virtual thread can wake late from a timed wait. On GraalVM, start every JVM that
  runs StreamRune (the application's, and the test JVMs of your build) with
  `-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler`: the Graal JIT is not supported on
  JDK 25, and StreamRune refuses to start on it (see
  [Supported JVMs](guide/production.md#supported-jvms)). In a Gradle build:
  `tasks.withType<Test>().configureEach { jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler") }`,
  and the same for `JavaExec` tasks such as `bootRun` and `run`
- **Gradle 9.1 or newer** — the first Gradle release that runs on Java 25. StreamRune itself is
  built and tested with Gradle 9.9.4 (its wrapper). A new project gets a wrapper with
  `gradle wrapper --gradle-version 9.9.4`, run once its `settings.gradle.kts` exists (section 2);
  then build with `./gradlew`
- **PostgreSQL 17 or newer** (only if using `streamrune-postgres`; the test module works without it) —
  tested on 17 and 18; an older server is refused at startup. A small single-instance service can
  run on one SQLite file instead (`streamrune-sqlite`): this guide uses PostgreSQL, and the
  [SQLite guide](guide/sqlite.md) shows the same wiring on SQLite
- **Spring Boot 4.2, Quarkus 3.40 or Micronaut 5.2**, if you run StreamRune in one of them — the
  integrations are built and tested against Spring Boot 4.2.0, Quarkus 3.40.2.1 and Micronaut 5.2
  (compiled against micronaut-core 5.2.27; a later 5.2 patch works). They are tested on
  Quarkus 4.0.2.1 and micronaut-core 5.3.3 as well. Section 8 runs the service on Spring Boot;
  [Spring Boot, Quarkus and Micronaut](guide/frameworks.md) runs it on the other two

---

## 1. Add StreamRune

StreamRune's modules all share the `org.streamrune` group and one version. Releases from `1.1.0` on
are in StreamRune's own Maven repository, `https://maven.streamrune.com`, which your build names
beside Maven Central; `1.0.0` is on Maven Central. There is no local build step, and each module
pulls in the rest of the framework it needs transitively. For a build behind a repository proxy see
[Add StreamRune](guide/getting-started.md#add-streamrune) in the getting-started guide.

With Gradle, the next section shows a complete `build.gradle.kts`. With Maven, add this to `pom.xml`:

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

The coordinates of this guide name `1.1.0`, the latest release (the
[CHANGELOG](https://github.com/StreamRune/streamrune/blob/main/CHANGELOG.md) says what it contains). The unsigned
preview of the next release, its version and the Maven Central snapshot repository it needs are in
[Preview builds](https://github.com/StreamRune/streamrune/blob/main/README.md#preview-builds).

---

## 2. Create a New Project

```kotlin
// settings.gradle.kts
rootProject.name = "orders"
```

```kotlin
// build.gradle.kts
plugins {
    `java-library`
}

java {
    toolchain { languageVersion = JavaLanguageVersion.of(25) }
}

repositories {
    mavenCentral()
    maven("https://maven.streamrune.com") {
        content { includeGroup("org.streamrune") }
    }
}

dependencies {
    implementation("org.streamrune:streamrune-core:1.1.0")
    implementation("org.streamrune:streamrune-runtime:1.1.0")
    implementation("org.streamrune:streamrune-postgres:1.1.0")
    // InMemoryEventStore (section 5) and the test fixtures of the testing guide.
    testImplementation("org.streamrune:streamrune-test:1.1.0")
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}
```

> These three coordinates are enough: `streamrune-runtime` and `streamrune-postgres` pull in
> `streamrune-crypto-api` (and anything else they need) transitively from the same repositories, so you do
> not have to declare the framework's internal modules yourself.

---

## 3. Define a Domain Event

Domain events implement the `org.streamrune.core.DomainEvent` marker interface and must be
Jackson-serializable (records are ideal). A sealed interface plus one record per variant keeps the
`switch` exhaustive. The snippets of this guide show several types together: put each public type
in a file of its own (`OrderEvent.java`, `OrderPlaced.java`, ...), or nest the records in the sealed
interface.

```java
package com.example;

import org.streamrune.core.DomainEvent;

public sealed interface OrderEvent extends DomainEvent
        permits OrderPlaced, OrderConfirmed, OrderCancelled {
    String orderId();
}

public record OrderPlaced(String orderId, String productId, int quantity) implements OrderEvent {}
public record OrderConfirmed(String orderId) implements OrderEvent {}
public record OrderCancelled(String orderId, String reason) implements OrderEvent {}
```

---

## 4. Define a Command and Decider

Commands implement the `org.streamrune.core.Command` marker interface — it is required on every
command type. A `Decider` is a pure function with three explicit methods: `initialState()` seeds a
fresh aggregate, `decide(command, state)` returns the events to append or throws a
`DomainException` to reject the command, and `evolve(state, event)` folds each event into the next
state. `decide` never returns `null`. There is no `CommandResult` return type here; deciders return
`List<E>` and the runtime builds the result.

```java
import java.util.List;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainException;

// Commands
public sealed interface OrderCommand extends Command
        permits PlaceOrder, ConfirmOrder, CancelOrder {
    String orderId();
}

public record PlaceOrder(String orderId, String productId, int quantity) implements OrderCommand {}
public record ConfirmOrder(String orderId) implements OrderCommand {}
public record CancelOrder(String orderId, String reason) implements OrderCommand {}

// State (an AggregateState; cumulative, built by evolve())
public record OrderState(String orderId, boolean placed, boolean confirmed, boolean cancelled)
        implements AggregateState {
    public static final OrderState EMPTY = new OrderState(null, false, false, false);
}

// Decider (pure function: initialState + decide + evolve)
public final class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {

    @Override
    public OrderState initialState() {
        return OrderState.EMPTY;
    }

    @Override
    public List<OrderEvent> decide(OrderCommand command, OrderState state) {
        return switch (command) {
            case PlaceOrder cmd -> {
                if (state.placed()) {
                    throw new DomainException("Order " + cmd.orderId() + " already exists");
                }
                yield List.of(new OrderPlaced(cmd.orderId(), cmd.productId(), cmd.quantity()));
            }
            case ConfirmOrder cmd -> {
                if (!state.placed()) {
                    throw new DomainException("Order " + cmd.orderId() + " does not exist");
                }
                if (state.cancelled()) {
                    throw new DomainException("Order " + cmd.orderId() + " is cancelled");
                }
                if (state.confirmed()) {
                    throw new DomainException("Order " + cmd.orderId() + " is already confirmed");
                }
                yield List.of(new OrderConfirmed(cmd.orderId()));
            }
            case CancelOrder cmd -> {
                if (!state.placed()) {
                    throw new DomainException("Order " + cmd.orderId() + " does not exist");
                }
                if (state.cancelled()) {
                    throw new DomainException("Order " + cmd.orderId() + " is already cancelled");
                }
                yield List.of(new OrderCancelled(cmd.orderId(), cmd.reason()));
            }
        };
    }

    @Override
    public OrderState evolve(OrderState state, OrderEvent event) {
        return switch (event) {
            case OrderPlaced e -> new OrderState(e.orderId(), true, false, false);
            case OrderConfirmed e -> new OrderState(state.orderId(), true, true, state.cancelled());
            case OrderCancelled e -> new OrderState(state.orderId(), true, state.confirmed(), true);
        };
    }
}
```

Every command the state does not allow is rejected by throwing `DomainException`, never answered
with an empty list. The bus runs `decide` for any command whose id it can extract, whether or not
the stream has events, so `ConfirmOrder` for an order that was never placed reaches the decider
with `initialState()`; without the check it would append an `OrderConfirmed` to an empty stream. A
`DomainException` reaches the caller of `execute(...)` (map it to a `409` or `422`), nothing is
appended, the command is never dead-lettered, and the circuit breaker does not count it.
An empty list means the opposite: the command succeeded and had nothing to record. Return one only
when your domain defines a repeat as success (an idempotent "ensure"-style command); a `default ->
List.of()` branch would report every invalid command as a success. The switch has no `default` at
all: it covers every command the sealed `OrderCommand` permits, so a command added to it without a
case of its own does not compile.

---

## 5. Set Up the Event Store

```java
import java.util.List;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.postgres.PostgresEventStore;

// Map event-type names to your event classes: the command bus stores each event under its name,
// and the store reads the name back to the class.
EventTypeRegistry typeRegistry = SimpleEventTypeRegistry.builder()
    .registerEvent("OrderPlaced", OrderPlaced.class)
    .registerEvent("OrderConfirmed", OrderConfirmed.class)
    .registerEvent("OrderCancelled", OrderCancelled.class)
    .build();

// PostgreSQL-backed EventStore. create() auto-configures the ObjectMapper (incl. JavaTimeModule);
// pass a CryptoEngine for encryption at rest and upcasters for schema evolution, or null/empty.
// With a null CryptoEngine, create() refuses a registered type that has an @Encrypted field.
PostgresEventStore eventStore = PostgresEventStore.create(
    dataSource, typeRegistry, /* cryptoEngine */ null, /* upcasters */ List.of());
```

`dataSource` is your application's connection pool (a HikariCP `HikariDataSource`, for example):
the store borrows one connection per operation, builds no pool of its own, and bounds each of its
statements at 30 seconds without changing the connection's session (`PostgresEventStore.builder()`
and `PostgresEventStoreFactory` take a different `statementTimeout`).

`PostgresEventStore.create(...)` does not create the tables — it expects the StreamRune schema to
exist. Provision it first with
`new PostgresEventStoreFactory(dataSource, typeRegistry).initializeSchema()`, which applies the
framework's Flyway baseline on its own history table (so it never collides with your application's
migrations), or build the store through `PostgresEventStoreFactory.create()`, which initializes and
validates the schema by default. The Spring, Quarkus and Micronaut integrations build the store
through the factory, so they provision the schema at startup unless
`streamrune.event-store.schema.auto-initialize=false` (see the production guide's Flyway section).
All three — `PostgresEventStore.create(...)`, `initializeSchema()` and the factory's `create()` —
refuse a server older than PostgreSQL 17 with `UnsupportedServerVersionException` before they
write anything. They apply the event-store series only. Read models kept in PostgreSQL have a
series of their own (`db/readmodel-migration`, with `readmodel_checkpoint`, where those projections
keep their checkpoints): `PostgresReadModelStore.create("postgres", dataSource,
JdbcProjectionRepository.createObjectMapper(null), true, true)` applies and validates it and returns
the read-model store. `new PostgresEventStoreFactory(...).createReadModelStore()` builds the same
store with the factory's crypto engine; it applies the series when the factory's
`autoInitializeSchema` is on and always validates it, whatever `validateSchema` says.

For testing, use the in-memory store. It needs no database, but it stores events the way
PostgreSQL does — as JSON, read back through the same registry — so an event type you forgot to
register, or one Jackson cannot serialize, fails the unit test instead of production:

```java
import org.streamrune.test.InMemoryEventStore;   // streamrune-test

InMemoryEventStore eventStore = new InMemoryEventStore(typeRegistry);
```


---

## 6. Build and Execute Commands

Register the command type under its **aggregate type** — the name the aggregate's streams carry
(`[a-z][a-z0-9_]{0,31}`; here `order`) — together with a decider and an **id extractor**. The
command type is the sealed root, `OrderCommand.class`: one registration covers every command it
permits, and one `OrderDecider` instance handles all three. `register(...)` takes the command class
of the decider's own command type, so registering a permitted subtype (`PlaceOrder.class`) with an
`OrderDecider` does not compile. The extractor returns a typed `AggregateId` (not a raw String), so
its body calls `AggregateId.of(...)`, which refuses a blank id, one longer than 255 characters, one
containing a control character or one holding half of a surrogate pair with
`IllegalArgumentException` (map it to a `400`).

Give the facade the registry of section 5 as well, with `eventTypeRegistry(...)`: the command bus
stores every event under the name the registry gives its class, so the store reads it back as that
class. An event whose class the registry has no name for fails the command with
`UnregisteredEventClassException` before anything is written. A store built by the facade from
`eventStoreFactoryProvider(...)` receives the same registry in its settings (see section 9).

Commands are named too, without a registry to write: the command bus stores each command — in the
command inbox, the dead-letter queue and the audit log — under its simple class name (`PlaceOrder`),
derived from the registrations, so moving a command class to another package changes nothing
stored. Two commands of one simple name are refused when the bus is built, and a renamed class
keeps its stored name with `commandNames(CommandNames.builder().name("PlaceOrder",
SubmitOrder.class).build())` (see [Event, command and saga names](guide/advanced/type-names.md)).

```java
import org.streamrune.core.CommandBus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.AggregateHistory;
import org.streamrune.runtime.StreamRune;

static final AggregateType ORDER = AggregateType.of("order");

StreamRune streamRune = StreamRune.builder()
    .eventStore(eventStore)
    // The registry the store reads with: the bus names every event through it.
    .eventTypeRegistry(typeRegistry)
    // One registration for the whole sealed OrderCommand hierarchy.
    .register(ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider())
    .build();

// Execute a command — execute(...) returns a CommandBus.CommandResult built by the runtime.
CommandBus.CommandResult result = streamRune.execute(
    new PlaceOrder("order-42", "product-7", 3)
);
StreamId stream = result.streamId();       // where the events landed: order:order-42

// Reload the aggregate's event history from the store.
AggregateHistory history = eventStore.load(StreamId.of(ORDER, AggregateId.of("order-42")));
System.out.println(history.events());      // the persisted EventEnvelopes
System.out.println(history.version());     // current stream version

// Clean up on shutdown
streamRune.close();
```

---

## 7. Add a Projection (Read Model)

A `Projection` is an interface with a single abstract method — `void process(List<EventEnvelope> batch)` —
that a **projection runner** drives. Every registration declares a `ProjectionDeliveryMode`, with no
default. The projection below writes to its own store with upsert semantics, so it is
`AT_LEAST_ONCE_IDEMPOTENT`: a redelivered batch is applied again and must leave the same rows, and it
is registered on the event store's subscription checkpoint (`offsetStore.subscriptionCheckpoint()`) —
process, then commit the checkpoint, two commits. For a read model whose writes must commit in one
transaction with the checkpoint, build a `PostgresReadModelStore` (above), extend `BaseProjection`
over `store.repository()`, declare `TRANSACTIONAL_LOCAL`, and register it on the store —
`register(name, projection, ProjectionErrorStrategy.HALT, ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
store.checkpointTarget())`: that projection checkpoints in the store's `readmodel_checkpoint`, never in the `PostgresOffsetStore`
below — see [Delivery modes](guide/concepts.md#delivery-modes--what-a-projection-promises). A
`MultiProjectionRunner` runs the projections: register each one, call `start()`, and `stop()` it
before you close the facade.

```java
import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.postgres.PostgresOffsetStore;
import org.streamrune.runtime.MultiProjectionRunner;

// Your own read-model write target: an interface of your application, implemented with a table
// upsert, a key-value store, an in-memory map, ... (here it only prints).
interface OrderSummaryRepository {
    void upsert(String orderId, String productId, int quantity);
}

OrderSummaryRepository orderSummaryRepository = (orderId, productId, quantity) ->
    System.out.println(orderId + ": " + quantity + " x " + productId);

Projection orderSummary = batch -> {
    for (EventEnvelope envelope : batch) {
        if (envelope.event() instanceof OrderPlaced e) {
            orderSummaryRepository.upsert(e.orderId(), e.productId(), e.quantity());
        }
    }
};

var offsetStore = new PostgresOffsetStore(dataSource);   // the event store's subscription checkpoint

MultiProjectionRunner projections = MultiProjectionRunner.builder()
    .eventStore(eventStore)
    // The registration names where its checkpoint lives: an at-least-once projection that writes
    // to its own store keeps its position in the event store's subscription checkpoint.
    .register(ProjectionName.of("order_summary"), orderSummary, ProjectionErrorStrategy.HALT,
        ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT, offsetStore.subscriptionCheckpoint())
    .build();

projections.start();   // each registered projection on a thread of its own
// ... later, on shutdown:
projections.stop();
```

Query the read model from wherever the projection wrote it (here, `orderSummaryRepository`) — the
runner does not expose a generic projection accessor. The runner applies an event after the command
that appended it has returned, so a read right after a command may not see it yet (see
[Reading your own write](#reading-your-own-write)).

This is the plain-Java wiring. In a Spring Boot, Quarkus or Micronaut application you build no
runner and no offset store: the integration starts every projection bean annotated `@ProjectionConfig`,
and section 8 shows one ([A read model](#a-read-model)).

---

## 8. Run with Spring Boot

This section runs the order service as a Spring Boot application. The same service on Quarkus and
on Micronaut is in [Spring Boot, Quarkus and Micronaut](guide/frameworks.md).

```kotlin
// build.gradle.kts
import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    java
    id("org.springframework.boot") version "4.2.0"
}

java {
    toolchain { languageVersion = JavaLanguageVersion.of(25) }
}

repositories {
    mavenCentral()
    maven("https://maven.streamrune.com") {
        content { includeGroup("org.streamrune") }
    }
}

dependencies {
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))   // Spring Boot's managed versions
    implementation("org.streamrune:streamrune-spring:1.1.0")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")       // the DataSource bean
    implementation("org.springframework.boot:spring-boot-starter-actuator")   // /actuator/health
    testImplementation("org.streamrune:streamrune-test:1.1.0")
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}
```

```java
package com.example;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderApplication.class, args);
    }
}
```

> `streamrune-spring` brings the rest of the framework with it from the same repositories (see
> [Step 1](#1-add-streamrune)): core, runtime, the crypto backends and the PostgreSQL event store on
> the compile classpath, and the PostgreSQL JDBC driver at **runtime** scope. That is enough for the
> application below and for code that names a type of `org.streamrune.postgres` —
> `PostgresOffsetStore`, `JdbcProjectionRepository`, `PostgresEventStoreFactory`.

```yaml
# application.yml
spring:
  datasource:
    # socketTimeout (seconds) ends a read on a dead connection; it must be above the event store's
    # statement timeout (30s) plus one second, and above the longest statement on this pool.
    url: jdbc:postgresql://localhost:5432/orders?socketTimeout=32
    username: orders
    password: ${DB_PASSWORD}

streamrune:
  snapshot-every-n-events: 100
  retry-max-attempts: 3
  lock-timeout: 5s
  stripe-count: 1024
```

The auto-configuration builds the event store and the command bus from the beans it finds. The
application supplies three things:

- **A `DataSource` bean** — here Spring Boot's own, from `spring-boot-starter-jdbc` and
  `spring.datasource.*`. The event store is built only when one exists; without it the application
  context does not start, because nothing provides the `EventStore` the command bus needs. At
  startup the store applies the StreamRune schema to that database (see
  [Step 5](#5-set-up-the-event-store)).
- **An `EventTypeRegistry` bean** naming every event type, and the aggregate's state type for
  snapshots. The command bus stores each event under the name the registry gives its class, and the
  event store reads that name back through the same bean. An application that declares a
  `DeciderRegistration` bean and no `EventTypeRegistry` bean does not start, and a command whose
  decider returns an event class the registry has no name for fails with
  `UnregisteredEventClassException` before anything is written.
- **One `DeciderRegistration` bean per aggregate.** The command bus is built from these beans and
  nothing else: no annotation or classpath scan finds a decider. Without the bean the first
  `execute` throws `NoDeciderException`.

```java
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.DeciderRegistration;

@Configuration
public class OrderConfiguration {

    static final AggregateType ORDER = AggregateType.of("order");

    @Bean
    public EventTypeRegistry eventTypeRegistry() {
        return SimpleEventTypeRegistry.builder()
            .registerEvent("OrderPlaced", OrderPlaced.class)
            .registerEvent("OrderConfirmed", OrderConfirmed.class)
            .registerEvent("OrderCancelled", OrderCancelled.class)
            // Snapshots (streamrune.snapshot-every-n-events) store the state under this name.
            .registerState("OrderState", OrderState.class)
            .build();
    }

    // The sealed root, as in step 6: one registration for every OrderCommand.
    @Bean
    public DeciderRegistration<OrderCommand, OrderState, OrderEvent> orderRegistration() {
        return new DeciderRegistration<>(
            ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider());
    }
}
```

Inject the framework-agnostic `org.streamrune.core.CommandBus`. The Spring integration produces a
`VirtualThreadCommandBus` (which implements `CommandBus`) as a bean — it does **not** expose the
`StreamRune` facade as an injectable bean, so inject `CommandBus`, not `StreamRune`.

```java
package com.example;

import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.streamrune.core.CommandBus;

@RestController
@RequestMapping("/orders")
public class OrderController {
    private final CommandBus commandBus;

    public OrderController(CommandBus commandBus) {
        this.commandBus = commandBus;
    }

    @PostMapping
    public String placeOrder(@RequestBody PlaceOrder command) {
        CommandBus.CommandResult result = commandBus.execute(command);
        return result.streamId().toString();
    }

    @PostMapping("/{id}/confirm")
    public String confirmOrder(@PathVariable String id) {
        return commandBus.execute(new ConfirmOrder(id)).streamId().toString();
    }
}
```

A command the
decider rejects — a second `confirm` of the same order — throws `DomainException` out of
`execute`; without a handler Spring answers `500`. Map it to `409 Conflict`:

```java
package com.example;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.streamrune.core.DomainException;

@RestControllerAdvice
public class DomainExceptionAdvice {

    @ExceptionHandler(DomainException.class)
    public ResponseEntity<String> conflict(DomainException exception) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(exception.getMessage());
    }
}
```

The `application.yml` above expects PostgreSQL 17 or newer on `localhost:5432` with a database and
a user named `orders`, and reads the password from `DB_PASSWORD`. For a local try:

```bash
docker run -d --name orders-db -p 5432:5432 \
  -e POSTGRES_DB=orders -e POSTGRES_USER=orders -e POSTGRES_PASSWORD=orders postgres:17
export DB_PASSWORD=orders
```

Run it with `./gradlew bootRun` (on GraalVM with the JVM flags of the
[Prerequisites](#prerequisites)). A decider sees only its own stream: a command that must check
another aggregate (is the product on sale?) is checked by the controller against a read model before
it is sent, or becomes a step of a [saga](guide/advanced/saga.md).

### A read model

The integration creates the default read-model store on the `DataSource` (its tables come with the
schema, under `streamrune.read-model.schema.auto-initialize`) and exposes its
`ProjectionRepository` as a bean. A bean annotated `@ProjectionConfig` is a projection: the
integration finds it and starts it, with no runner or offset store to build. Extend `BaseProjection`
over the `ProjectionRepository` bean and declare `TRANSACTIONAL_LOCAL`: every row the projection
writes with `save(...)` commits in one transaction with its checkpoint, so a redelivered batch never
applies twice.

```java
package com.example;

public record OrderSummary(String orderId, String productId, int quantity, String status) {}
```

```java
package com.example;

import java.util.List;
import org.springframework.stereotype.Component;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;

@Component
@ProjectionConfig(name = OrderSummaryProjection.NAME,
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class OrderSummaryProjection extends BaseProjection {

    public static final String NAME = "order_summary";

    public OrderSummaryProjection(ProjectionRepository repository) {
        super(repository, NAME);
    }

    @Override
    public void process(List<EventEnvelope> batch) {
        for (EventEnvelope envelope : batch) {
            switch (envelope.event()) {
                case OrderPlaced e -> save(e.orderId(),
                    new OrderSummary(e.orderId(), e.productId(), e.quantity(), "PLACED"));
                case OrderConfirmed e -> changeStatus(e.orderId(), "CONFIRMED");
                case OrderCancelled e -> changeStatus(e.orderId(), "CANCELLED");
                default -> { }   // events of other aggregates
            }
        }
    }

    private void changeStatus(String orderId, String status) {
        findById(orderId, OrderSummary.class).ifPresent(s ->
            save(orderId, new OrderSummary(s.orderId(), s.productId(), s.quantity(), status)));
    }
}
```

`@ProjectionConfig` is `org.streamrune.core.ProjectionConfig`; the delivery modes, and an
`AT_LEAST_ONCE_IDEMPOTENT` projection that writes somewhere else, are in
[Delivery modes](guide/concepts.md#delivery-modes--what-a-projection-promises), and several stores
in one application in [Read-model stores](guide/read-model-stores.md).

Read the row back through the same `ProjectionRepository` bean:

```java
package com.example;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;

@RestController
@RequestMapping("/orders")
public class OrderQueryController {
    private final ProjectionRepository readModels;

    public OrderQueryController(ProjectionRepository readModels) {
        this.readModels = readModels;
    }

    @GetMapping("/{id}")
    public ResponseEntity<OrderSummary> summary(@PathVariable String id) {
        return readModels
            .findById(ProjectionName.of(OrderSummaryProjection.NAME), id, OrderSummary.class)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }
}
```

To answer reads through a query bus instead — for cached answers or audited reads — inject the
`QueryBus` bean the integration provides, register a `QueryHandler` for each `Query<R>` record once
at startup (`queryBus.register(GetOrderSummary.class, query -> ...)`, in the constructor of a bean),
and dispatch with `queryBus.dispatch(query)`; see [Query result caching](guide/advanced/query-cache.md).

### Reading your own write

Projections run after the command: the command commits its events, and the projection's
subscription applies them in a batch of its own. A read sent right after the command can therefore
miss its effect for a moment — the `GET /orders/{id}` above can answer `404` just after the
`POST /orders` that created the order. A client that must see its own write polls or retries the
read. The append wakes the projection, which then usually reads within milliseconds.
`streamrune.polling-interval` (default `5s`, plus a random `streamrune.polling-jitter` of up to
`1s`) bounds the wait when a wake-up is lost or switched off. See
[A read model trails the write](guide/concepts.md#cqrs-command-side-vs-query-side) for what a
request handler can do.

### Health and validation

With `spring-boot-starter-actuator` and `management.endpoint.health.show-details: always`,
`GET /actuator/health` lists a `streamRune` component: the state and lag of every projection
subscription. Without that property Spring Boot answers only the overall status, `{"status":"UP"}`,
and lists no component (`show-components: always` lists them without their details); see
[Health checks](guide/production.md#health-checks).

The integration also registers a command-validation interceptor (`streamrune.validation-enabled`,
default `true`), which needs a Bean Validation provider: add `spring-boot-starter-validation` to
validate commands annotated with Jakarta constraints. Without a provider, an application whose
commands declare no constraint starts and logs one `INFO` line that command validation has nothing
to check, as this one does. A registered command that declares a constraint refuses the start,
naming the command and why no provider could be bootstrapped: add the provider, or set
`streamrune.validation-enabled: false` to run it without its constraints checked.

---

## 9. Encryption-at-Rest (Crypto Engine)

StreamRune supports encrypting event payload data at rest per subject: the in-memory, filesystem,
PostgreSQL and SQLite engines keep one AES-256-GCM key per subject, Vault uses one transit key per subject,
and AWS KMS encrypts each value under a data key wrapped by a single shared CMK. Six engine implementations are
available:

| Engine | Module | Best for |
|---|---|---|
| In-Memory | `streamrune-test` | Unit tests only |
| FileSystem | `streamrune-filesystem-crypto` | Single-node deployments |
| PostgreSQL | `streamrune-postgres-crypto` | Shared key store, HA |
| SQLite | `streamrune-sqlite-crypto` | Keys in the application's SQLite file (`streamrune.backend=sqlite`) |
| HashiCorp Vault | `streamrune-vault-crypto` | Enterprise key management |
| AWS KMS | `streamrune-aws-kms-crypto` | AWS-native key management |

Each engine implements the `CryptoEngine` interface from `streamrune-core`.

#### Engine Comparison

| Engine | Key deletion | Caching | Setup |
|---|---|---|---|
| InMemory | `deleteKey` (test utility) | No | None |
| FileSystem | `deleteKey`: tombstone file, key file removed | Optional (via CachedCryptoEngine) | Directory |
| Postgres | `deleteKey`: key row deleted, tombstone row recorded | Recommended (CachedCryptoEngine) | the `db/crypto-migration` tables |
| SQLite | `deleteKey`: key row deleted, tombstone row recorded | Optional (via CachedCryptoEngine) | the `db/sqlite-crypto-migration` tables |
| Vault | `deleteKey`: tombstone recorded, transit key deleted | Recommended (CachedCryptoEngine) | Vault Transit engine |
| AWS KMS | `deleteKey`: tombstone only (shared CMK) | Recommended (CachedCryptoEngine) | KMS CMK |

#### Usage

```java
import java.nio.file.Path;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.filesystem.FileSystemCryptoEngine;  // or other engine
import org.streamrune.postgres.PostgresEventStoreFactory;

CryptoEngine crypto = FileSystemCryptoEngine.builder()
    .keyDirectory(Path.of("keys"))   // a directory the application may write to
    .build();

// The facade only threads a CryptoEngine into event stores it CONSTRUCTS. You must therefore let it
// build the store via eventStoreFactoryProvider(...) — combining a pre-built .eventStore(...) with
// .cryptoEngine(...) throws IllegalStateException at build(). The provider's lambda returns the
// FACTORY (not .create()'d); the facade calls create() on it.
StreamRune streamRune = StreamRune.builder()
    .eventStoreFactoryProvider(settings ->                // ConfiguredEventStoreFactoryProvider
        new PostgresEventStoreFactory(dataSource, settings.typeRegistry())
            .cryptoEngine(settings.cryptoEngine()))       // engine reaches the store here
    .cryptoEngine(crypto)                                 // collected into EventStoreSettings
    .registerEventType("OrderPlaced", OrderPlaced.class)  // every event the decider returns
    .registerEventType("OrderConfirmed", OrderConfirmed.class)
    .registerEventType("OrderCancelled", OrderCancelled.class)
    .register(ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider())
    .build();
```

#### Key Deletion (GDPR)

**Key deletion is part of the `CryptoEngine` interface and is terminal.** `deleteKey(subjectId)` is
the GDPR Article 17 operation, and every engine in the table above implements it. It is typically
triggered by a GDPR "right to be forgotten" request workflow — `ForgetSubjectService` (in
`streamrune-runtime`) deletes the key and then runs the registered read-model purgers and the
snapshot purger it requires (see `docs/guide/advanced/gdpr-erasure.md`) — or by a
scheduled compliance job. Once `deleteKey` returns, `encrypt` for that subject throws
`SubjectForgottenException`, and decrypting its existing ciphertext throws `KeyNotFoundException`,
which the crypto-shredding module reads back as `[REDACTED]`. What each engine removes:

- **FileSystem** — writes a tombstone file, then deletes the subject's key file.
- **PostgreSQL** — deletes the `encryption_keys` row and records a `forgotten_subjects` tombstone in
  one transaction.
- **Vault** — records a tombstone in its forgotten-subject store, then sets `deletion_allowed=true`
  on the subject's transit key and deletes it. The Vault token needs `update` on
  `<mount>/keys/+/config` and `delete` on `<mount>/keys/+`; the
  [Vault module README](https://github.com/StreamRune/streamrune/blob/main/streamrune-crypto/streamrune-vault-crypto/README.md) lists the full policy.
- **AWS KMS** — records a tombstone only: one shared CMK encrypts every subject, so there is no
  per-subject key to delete.

Deleting a key directly in the provider's console records no tombstone: Vault's transit engine
re-creates a deleted key on the next encrypt, and the AWS KMS CMK is shared by every subject.
`reinstate(subjectId)` lifts a tombstone for a legitimate re-registration; what the subject's
pre-erasure ciphertext reads as afterwards differs per engine (see the `CryptoEngine.reinstate`
javadoc). Call it through `ForgetSubjectService.reinstate(subjectId, requester)`, which records the
reinstate in the audit log as `GDPR_REINSTATE`; the engine method alone writes no audit record.

Concurrent-safe: key creation (`loadOrCreateKey`) and deletion are mutually exclusive per subject
(PostgreSQL: a per-subject advisory lock; filesystem: a per-subject lock within one JVM, and across
processes the tombstone is written before the key file is deleted and re-checked after every mint),
so a subject forgotten mid-request cannot have its key resurrected by a racing encrypt. On a
filesystem shared across NFS clients the cross-process re-check narrows that race but cannot close
it — see `docs/guide/advanced/gdpr-erasure.md`.

#### GDPR crypto-shredding coverage and hardening

`@Encrypted` fields are encrypted on every path that persists the record carrying them — not just
domain events — as long as that path serializes with the `CryptoEngine`:

- **Events, saga state, and dead-lettered commands.** `PostgresSagaStore` and the command DLQ
  (`dead_letter_queue` table) serialize through the same crypto-shredding Jackson module as the
  event store, so `@Encrypted` fields on `SagaState` and on a dead-lettered command are ciphertext
  at rest and unreadable after `deleteKey`. For the DLQ this holds only when the command bus
  serializes with `DeadLetterRetryRunner.createObjectMapper(cryptoEngine)`: the Spring, Quarkus and
  Micronaut buses always do, and a bus you build yourself needs it passed to `.objectMapper(...)`.
  The payload is the command record, so only the command's own `@Encrypted` components are
  encrypted (if serializing the command fails, the payload is a JSON `null`). The rest of the row
  is never encrypted: the command type, stream and aggregate ids, user, correlation and trace ids,
  idempotency key, and the failure's exception type and message. `deleteKey` does not reach those
  columns; they go only with the row — a successful replay, a discard, or the retention sweeper
  below. An entry whose subject is forgotten while it waits is never re-executed: its `@Encrypted`
  fields decrypt to `[REDACTED]`, so the replay is refused and counted as a failed attempt (the
  scan recurses into nested `@Encrypted` records, so a redacted field nested inside another record
  is still caught), and the row stays until the retention sweeper deletes it (or, with a retry
  policy that discards after its last retry, until the retries are used up).
- **A dead-lettered command is protected only by its own `@Encrypted` components.** The DLQ stores
  the command record, not the events it would have produced, so annotate the personal data on every
  command that carries it, exactly as on its events. A command without `@Encrypted` is stored in
  `dead_letter_queue.payload` as plaintext and stays readable after `deleteKey` until the retention
  sweeper deletes the row. A command bus you build yourself must serialize dead letters with
  `DeadLetterRetryRunner.createObjectMapper(cryptoEngine)`, and a retry runner you build must read
  them with the same kind of mapper (the auto-configured bus and runner already do).
- **Building the event store fails fast on misconfiguration.** If an event or state type registered
  with the event store has an `@Encrypted` field (directly or in a nested record) and no
  `CryptoEngine` is configured, `PostgresEventStore.create(...)`,
  `PostgresEventStore.builder().build()` and `PostgresEventStoreFactory.create()` throw
  `IllegalStateException` naming each such field (`EncryptedTypeGuard`) before they open a
  connection, instead of silently persisting plaintext PII. A custom `EventTypeRegistry` that does
  not implement `registeredTypes()` is refused too, because it cannot be checked. The Spring, Quarkus
  and Micronaut integrations build the store through the factory and also check the registered
  command types at startup. Not checked: command types registered with the plain-Java `StreamRune`
  builder. Configure a `CryptoEngine` — see [Usage](#usage) above — before registering any
  `@Encrypted` type.
- **OTel baggage is allowlisted, not persisted verbatim.** `EventMetadata#baggage()` is immutable
  and cannot be crypto-shredded (a `Map` field can't carry `@Encrypted`), yet OTel baggage is
  populated from the client-supplied, unauthenticated W3C `baggage:` header — without filtering, a
  caller could smuggle arbitrary PII permanently into the event log. Each framework's request
  filter allowlists baggage before it reaches request context or event metadata. The default
  allowlist is empty: no baggage entry of a request reaches event metadata until you list its key in
  `streamrune.metadata.baggage-allowlist`. A baggage entry is data you asked to keep and nothing
  more — no entry sets an event's `causationId` or `sagaOrigin`, which the command bus alone
  writes. Baggage `role` is
  never taken from the `baggage:` header, even if you list it: it is the `X-User-Role` header, and
  only in the trusted-gateway identity mode (see
  [Authorization](guide/advanced/authorization.md#where-the-identity-comes-from-security)).
- **Allowlisted baggage values are bounded, not just allowlisted keys.** The allowlist is
  key-scoped — so an unauthenticated caller could send `baggage: <allowlisted key>=<8 KB of a
  victim's PII>` (or an `X-User-Role` header, which the request filters add *after* the allowlist
  runs) and have it copied verbatim into the immutable `event_stream.metadata`. A value policy applies to every retained entry, enforced both in
  `BaggageAllowlist.filter` and in `StreamRuneContext.RequestContext` (the boundary every path
  crosses, so the header merge cannot bypass it): values longer than 256 characters are **dropped**
  (not truncated — a truncated PII string is still PII), control characters are stripped, and an
  entry left blank is dropped. `X-Correlation-Id`, `X-Trace-Id` and the user id (the resolved principal, or
  the `X-User-Id` header in the trusted-gateway mode) are bounded on the **ingress door** —
  `StreamRuneContext.RequestContext.fromRequest(...)`, which every request filter calls with the
  values it just read off the wire: at most 255 characters (matching the `VARCHAR(255)` columns
  they land in) and no control characters. An over-long or control-bearing id is
  **rejected**, because a truncated identifier is a wrong identifier. The same door refuses a
  correlation id that starts with `streamrune:`: that prefix is reserved for the correlation ids
  the framework binds itself, and every other value is kept exactly as sent (of a header sent more
  than once, the first value). The three request filters answer each of these refusals with the
  same `400 Bad Request` — a `text/plain` body, written by the filter itself — before any command
  runs;
  [What a client controls in event metadata](guide/production.md#what-a-client-controls-in-event-metadata)
  lists every metadata field and who can set it. *If you write your own edge
  filter, call `fromRequest` — not the constructor.* The bound is deliberately *not* enforced in
  `CorrelationId`/`TraceId` themselves: those constructors also run on the **read** path — Jackson
  rebuilds `EventMetadata` on every aggregate load, projection page and subscription delivery — so a
  bound there would turn any over-long id already at rest into a permanently unloadable aggregate
  and halt projections at that offset, while preventing no write at all. For the same reason it is
  not in the `RequestContext` *constructor* either: that is also the **reconstruction** path — the
  DLQ retry runner rebuilds a context from the persisted `dead_letter_queue` columns and saga
  dispatch rebuilds one from a `saga_id` read out of `saga_state`, and rejecting there would burn a
  DLQ entry's whole retry ladder and terminally fail an in-flight saga. Ids already in the log, the
  DLQ or the saga store are read back verbatim.
- **DLQ retention is bounded.** The `streamrune.dead-letter.retention-max-age` property (default 7
  days) prunes `dead_letter_queue` rows older than the window for any `DeadLetterQueue` bean you
  declare — even with `streamrune.dead-letter.enabled=false`, which turns off only the automatic
  retry runner — mirroring `streamrune.saga.dead-letter-retention-max-age` (see
  `docs/guide/production.md`'s "Retention and GDPR" section). Like the saga window it must not
  exceed `streamrune.inbox.retention-max-age` when a command inbox is configured, so a retried
  keyed entry always finds its inbox row; zero or negative means unbounded retention, which with
  the default inbox window makes the application refuse to start. See production.md's retention
  table for the details.
- **Unkeyed dead-lettered commands wait for an operator.** The automatic retry replays an entry
  only when its command ran under an idempotency key: an unkeyed command's caller may already have
  retried it successfully, and a replay would apply it twice. An operator's `retry(commandId)` of
  such an entry is refused too (`NOT_DEDUPLICATED`) until it is forced with `retry(commandId, true)`,
  and `streamrune.dlq.awaiting_operator` counts the entries waiting. Dispatch commands a caller may
  retry with `execute(command, key)`; `streamrune.dead-letter.unkeyed-replay=automatic` restores automatic
  replay for applications whose commands are all idempotent by construction (see
  `docs/guide/advanced/retry-and-resilience.md`).
- **Snapshots resume after forget.** Snapshotting a forgotten subject's state writes `[REDACTED]`
  instead of throwing, so snapshot cadence resumes rather than forcing full replay from genesis on
  every load. New PII for an already-forgotten subject (not merely re-persisting redacted state)
  still throws `SubjectForgottenException`.
- **`CachedCryptoEngine` has a mandatory default TTL.** Decrypted plaintext held in the cache is
  bounded by a default 5-minute `expireAfterWrite` even if you don't configure one explicitly —
  defense-in-depth against PII lingering in heap (and heap dumps). Set `expireAfterWrite` /
  `expireAfterAccess` explicitly to override. A per-subject striped lock also closes a race where a
  decrypt in flight for a subject could re-populate the cache just after a concurrent `deleteKey`
  invalidated it.
- **A missing key is not a forgotten subject.** An engine answers `KeyNotFoundException` (read as
  `[REDACTED]`) only when it holds a record of the erasure. A key that is missing without one (an
  unmounted volume, a wrong database, a restore without its keys) is a `CryptoOperationException`,
  and readers wait until the key is back. See
  [A lost key is not an erased one](guide/advanced/gdpr-erasure.md#a-lost-key-is-not-an-erased-one).

#### Auto-Configuration

Each framework integration auto-configures crypto engines from `streamrune.crypto.*` properties:

**Spring Boot:**
```yaml
streamrune:
  crypto:
    filesystem:
      enabled: true
      key-directory: ./keys   # a directory the application may write to
    cache:
      maximum-size: 10000
      expire-after-write: 5m
```

**Quarkus:**
```properties
streamrune.crypto.postgres.enabled=true
streamrune.crypto.cache.expire-after-write=5m
```

**Micronaut:**
```yaml
streamrune:
  crypto:
    aws:
      enabled: true
      region: eu-central-1
      kms-key-id: arn:aws:kms:...
```

The AWS KMS engine records erasure tombstones in PostgreSQL (the crypto baseline's
`forgotten_subjects` table), so it needs a `DataSource` bean: without one, the engine refuses to
build and startup fails, rather than keeping tombstones in memory where a restart would lose them.

The file-system engine creates the key directory and its subdirectories (owner-only) when it writes
the first key, so the directory need not exist; the process must be allowed to create it. A
relative directory (`./keys`) is resolved against the working directory, which suits a local try.
The engine logs a `WARN` when it starts a new key store in an empty directory. That is expected once;
on an application that has run before, it means that the volume is not mounted or the path is wrong.
`streamrune.crypto.filesystem.require-existing-store=true` refuses such a start; set it once
the directory holds its first key.
In production keep the keys in a directory of their own; `key-directory` defaults to
`/var/lib/streamrune/keys`.

**An enabled engine also needs a `SnapshotPurger` bean.** With a crypto engine, the integration
builds a `ForgetSubjectService` (the GDPR erasure of
[gdpr-erasure.md](guide/advanced/gdpr-erasure.md)), and that service must also purge the aggregate
snapshots, which store a state's fields in the clear. Until the application declares a
`SnapshotPurger` bean, the application does not start, and the message names the bean to declare.
Build it from the integration's `BackendStores` bean, with a function that returns the streams whose
state holds the subject's personal data:

```java
package com.example;

import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.gdpr.SnapshotPurger;

@Configuration
public class GdprConfiguration {

    // OrderState holds no personal data, so no stream's snapshot has to go: the mapping returns
    // an empty list.
    @Bean
    public SnapshotPurger snapshotPurger(BackendStores stores) {
        return stores.snapshotPurger(subjectId -> List.of());
    }
}
```

The Quarkus producer and the Micronaut factory method are in
[Encryption at rest](guide/frameworks.md#encryption-at-rest).

An aggregate whose state copies a subject's data returns that aggregate's streams — for a customer
aggregate keyed by the subject id,
`subjectId -> List.of(StreamId.of(CUSTOMER, AggregateId.of(subjectId.value())))`. When the subject
is not the aggregate id (orders that carry a customer id), look the streams up: an index your
application keeps, or a read model that has a `customer_id` column, with the caveat that a read
model which lags behind the event store can miss the newest stream. See
[Aggregate snapshots](guide/advanced/gdpr-erasure.md#aggregate-snapshots-a-forget-needs-a-snapshot-purger).
Setting `streamrune.gdpr.snapshot-purge=none` instead is only for an application that has never
stored a snapshot; the integrations snapshot every `streamrune.snapshot-every-n-events` (100) events
by default.

#### Quick Start with Encryption

```java
import java.nio.file.Path;
import java.time.Duration;
import org.streamrune.core.Command;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.filesystem.FileSystemCryptoEngine;
import org.streamrune.postgres.PostgresEventStoreFactory;
import org.streamrune.runtime.StreamRune;

// 1. Choose an engine
Path keyDir = Path.of("keys");   // a directory the application may write to
CryptoEngine crypto = new CachedCryptoEngine.Builder()
    .delegate(FileSystemCryptoEngine.builder().keyDirectory(keyDir).build())
    .maximumSize(5_000)
    .expireAfterWrite(Duration.ofMinutes(10))
    .build();

// 2. Let the facade construct the store so it can thread the engine into it
//    (eventStoreFactoryProvider — see the Usage section above for why).
static final AggregateType CUSTOMER = AggregateType.of("customer");

StreamRune streamRune = StreamRune.builder()
    .eventStoreFactoryProvider(settings ->
        new PostgresEventStoreFactory(dataSource, settings.typeRegistry())
            .cryptoEngine(settings.cryptoEngine()))
    .cryptoEngine(crypto)
    .registerEventType("CustomerRegistered", CustomerRegistered.class)
    .register(CUSTOMER, RegisterCustomer.class, cmd -> AggregateId.of(cmd.customerId()), new CustomerDecider())
    .build();

// 3. Use @Encrypted on a String event field; subjectId names the sibling component
//    that holds the subject id used to derive the per-subject key.
public record CustomerRegistered(
    String customerId,
    @Encrypted(subjectId = "customerId") String email  // ← encrypted at rest
) implements DomainEvent {}

// 4. Annotate the command that carries the same data too: a failed command is stored in the
//    dead-letter queue, and only its own @Encrypted components are encrypted there.
public record RegisterCustomer(
    String customerId,
    @Encrypted(subjectId = "customerId") String email
) implements Command {}
```

`CustomerDecider` decides `RegisterCustomer` into `CustomerRegistered` as `OrderDecider` does in
section 4. In an integration, set the engine's `streamrune.crypto.*` properties
([Auto-Configuration](#auto-configuration)) instead of building it, and add the `SnapshotPurger`
bean shown there.

---

## 10. GraalVM Native Image

StreamRune runs as a GraalVM native image. The framework ships reachability metadata for its
**own** types, but **your application must register its own serialisable types** — domain events,
snapshot state records, and any value objects nested in them.

Why: StreamRune serialises every event through Jackson, and its crypto-shredding module inspects
each record via `Class.getRecordComponents()` to find `@Encrypted` components. That call throws
`UnsupportedFeatureError` in a native image unless the record's accessor methods were registered at
build time. Spring Boot AOT auto-registers types reachable from `@RestController` signatures, but
your events are reached only dynamically through the event store — so AOT cannot see them, and the
binary builds fine but crashes on the first event append.

Register them with a `RuntimeHintsRegistrar` that calls the framework helper, wired via
`@ImportRuntimeHints`:

```java
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.streamrune.spring.StreamRuneRuntimeHints;

public class MyAppNativeHints implements RuntimeHintsRegistrar {
    @Override
    public void registerHints(RuntimeHints hints, ClassLoader classLoader) {
        // Option A — scan your domain packages (new events are covered automatically):
        StreamRuneRuntimeHints.registerDomainPackages(hints, classLoader, "com.example.shop.domain");

        // Option B — list the types explicitly, for full control:
        // StreamRuneRuntimeHints.registerSerializableTypes(hints, List.of(OrderPlaced.class));
    }
}

@Configuration
@ImportRuntimeHints(MyAppNativeHints.class)
class NativeHintsConfig {}
```

`registerDomainPackages` scans the named packages at build time and registers every concrete type
(records, enums, value objects) with the reflection categories Jackson and the crypto module need,
plus every sealed interface and sealed abstract class (see below). `registerSerializableTypes` does
the same for an explicit list. Over-registering a never-serialised type is harmless.

**Sealed hierarchies must be registered at the sealed type itself.** StreamRune walks sealed
hierarchies through `Class.getPermittedSubclasses()`: `SimpleEventTypeRegistry.Builder.registerSealed(OrderEvent.class)`
names every event the root permits (the name each event is stored under),
every command bus names every command a registered sealed command root permits (the name the inbox,
the dead-letter queue and the audit log store) each time it is built, and the authorization and
`@Encrypted` startup checks inspect every permitted subtype. A GraalVM
native image answers that call only for a sealed type that is registered for reflection; for any
other it reports the type as sealed with **no** permitted subclasses (measured on GraalVM CE
25.0.1 — registering only the subclasses does not help, and every nested sealed level needs its own
registration). StreamRune does not treat such a type as a leaf: the walk refuses it with an
`IllegalStateException` naming the type, so the application fails at startup instead of losing the
hierarchy silently. `registerDomainPackages` registers the sealed types of the scanned packages for
you; with `registerSerializableTypes`, list the sealed roots and their nested sealed levels too. (An
image built with `--exact-reachability-metadata` throws GraalVM's own
`MissingReflectionRegistrationError` from the same call instead.)

**Schema auto-initialization.** The factory looks up each Flyway migration script it ships by its
exact name rather than letting Flyway list the migration directory: Flyway cannot list a directory
in a native image, so it would find no migration and startup would then refuse every framework
table as missing. The scripts must therefore be in the image. The Spring, Quarkus and Micronaut
integrations register `db/streamrune-migration/*.sql`, `db/crypto-migration/*.sql` and Flyway's
own `org/flywaydb/core/internal/version.txt` as resources, and `streamrune-postgres` adds the build
argument `--enable-url-protocols=https`, without which Flyway cannot construct itself in a native
image (it builds its help links as `https` URLs; nothing is downloaded). Flyway also reaches
parts of itself by name at run time: it finds its plugins with `ServiceLoader`, copies its
configuration extensions field by field, and instantiates its log creator from a class name (the
factory tells it to log through SLF4J, so the back end does not depend on what the image registers).
The Quarkus and Micronaut integrations ship the reachability metadata for that
(`META-INF/native-image/org.streamrune/streamrune-quarkus-flyway` and `streamrune-micronaut-flyway`);
a Spring Boot build takes it from the GraalVM reachability-metadata repository, which
native-build-tools applies. A plain-Java native application registers the resources in its own
`reachability-metadata.json`:

```json
{
  "resources": [
    { "glob": "db/streamrune-migration/*.sql" },
    { "glob": "db/crypto-migration/*.sql" },
    { "glob": "org/flywaydb/core/internal/version.txt" }
  ]
}
```

A script missing from the image fails `initializeSchema()` and `create()` with an
`IllegalStateException` that names it, before anything is written. Your application's own Flyway
migrations are yours to register.

**Projections that declare `process(List, ProjectionRepository)` themselves.** The runner asks
`Projection#writesThroughRepository()` whether a projection writes through the handed repository,
and that answer is a declaration the projection makes, not a reflective lookup, so it needs no
registration in the image. A projection that overrides the two-argument overload without extending
`BaseProjection` also overrides `writesThroughRepository()` to return `true`.

**Quarkus.** Register your records with `@RegisterForReflection(targets = {...})` on a class of
your application; `StreamRuneReflectionConfig` and the HikariCP metadata the Quarkus integration
ships cover the framework's own types. Sealed interfaces are the exception: `@RegisterForReflection`
on a sealed type does **not** make the image list its permitted subclasses (Quarkus writes a legacy
`reflect-config.json` entry for it without `allPermittedSubclasses`, and a binary built that way
refused the root). List each sealed root, and each nested sealed level, in your own
`src/main/resources/META-INF/native-image/<groupId>/<artifactId>/reachability-metadata.json`:

```json
{
  "reflection": [
    { "type": "com.example.shop.domain.OrderCommand" },
    { "type": "com.example.shop.domain.OrderEvent" }
  ]
}
```

**Micronaut.** Register your records in a `reflect-config.json` of your own (or with `@TypeHint` /
`@ReflectiveAccess`); the `reflect-config.json` the Micronaut integration ships covers the
framework's own types. Sealed interfaces need the same `reachability-metadata.json` entries as on
Quarkus: `@TypeHint` and `@ReflectiveAccess` register a type through
`RuntimeReflection.register(Class)`, which leaves its permitted subclasses unregistered (measured on
GraalVM CE 25.0.1: with all ten demo roots named in an `@TypeHint` the binary refused the root at
startup).

**Micronaut: build the image with `-H:+SharedArenaSupport`.** Micronaut 5.2's HTTP server runs on
Netty 4.2, which on Java 25 frees each direct buffer it allocates outside its pool through
`Arena.ofShared().close()`: a buffer above 1 MiB (a large request or response body) as soon as it is
released, and every pooled chunk when an event loop exits at shutdown. A GraalVM 25 native image
supports shared arenas only when built with `-H:+SharedArenaSupport`, an experimental option that is
off by default. Without it each such free throws `UnsupportedFeatureError: Support for
Arena.ofShared is not active` on the event loop, and the memory is never returned. Measured with the
demo's Micronaut app on GraalVM CE 25.0.1: a request with a 1.5 MiB body answered 500, and six
event-loop threads threw at shutdown. Netty's own fallback does not apply in an image, because `netty-common`
initializes the class that probes for shared-arena support (`CleanerJava25`) at image build time,
so the probe runs on the build JVM, which supports shared arenas. Add the option to the native
build (native-build-tools, Gradle):

```kotlin
graalvmNative {
    binaries {
        named("main") {
            buildArgs.addAll(
                "-H:+UnlockExperimentalVMOptions",
                "-H:+SharedArenaSupport",
                "-H:-UnlockExperimentalVMOptions",
            )
        }
    }
}
```

StreamRune itself allocates no shared arena. The requirement comes with Netty 4.2 on Java 25 in any
native image, not with Micronaut as such. The demo's Spring app (Tomcat) and Quarkus app (Netty 4.1)
do not take this path.

> One more native-build note for Spring Boot: do **not** disable the `jar` task. Spring Boot's AOT
> puts your module's classes on the native-image classpath via the plain `-plain.jar` artifact, so
> disabling `jar` makes `nativeCompile` fail with *"Main entry point class … neither found"*.

---

## Next Steps

| Topic | Where to learn more |
|---|---|
| Architecture & concepts | [guide/concepts.md](guide/concepts.md) |
| Step-by-step tutorial | [guide/getting-started.md](guide/getting-started.md) |
| Spring / Quarkus / Micronaut | [guide/frameworks.md](guide/frameworks.md) |
| Every configuration property | [guide/configuration.md](guide/configuration.md) |
| Testing | [guide/testing.md](guide/testing.md) |
| Read models and their stores | [guide/read-model-stores.md](guide/read-model-stores.md) |
| Encryption and erasure (GDPR) | [guide/advanced/gdpr-erasure.md](guide/advanced/gdpr-erasure.md) |
| Running in production | [guide/production.md](guide/production.md) |
| SQLite backend | [guide/sqlite.md](guide/sqlite.md) |
| API reference | [reference/api.md](reference/api.md) |
| Full CQRS/ES demo | [streamrune-ecommerce-demo](https://github.com/StreamRune/streamrune-ecommerce-demo) (separate repository) |
