# StreamRune vs Axon Framework

If you already run an Axon application, [Migrating from Axon Framework](../guide/migrating-from-axon.md)
covers the decision, the code, the event history and the switch.

This page compares StreamRune with Axon Framework 4 and links to its version 4.13. Axon Framework 5
changes several of the points below, see [Axon Framework 5](#axon-framework-5).

## At a Glance

- StreamRune domain code implements plain Java interfaces (`Decider`, `Projection`, `QueryHandler`) and is registered in code, or as beans with Spring Boot, Quarkus and Micronaut. Axon finds handlers through annotations (`@CommandHandler`, `@EventSourcingHandler`, `@EventHandler`). Axon [supports Spring and does not require it](https://docs.axoniq.io/axon-framework-reference/4.13/spring-boot-integration/).
- By default Axon connects to [Axon Server](https://docs.axoniq.io/axon-framework-reference/4.13/events/infrastructure/#_axon_server_as_an_event_store), a separate server that stores events and routes messages. Axon can also run on a JPA or JDBC event store. StreamRune stores events in PostgreSQL, or in one SQLite file for a service with a single instance.
- StreamRune's `Decider` is a set of pure functions (`decide(command, state) → events`, `evolve(state, event) → state`). An Axon aggregate is an object whose fields hold the state.
- Axon can route commands and queries between application instances and process one event handler group in parallel. StreamRune does neither.
- StreamRune requires Java 25, update 25.0.3 or later. Axon Framework 4.13 [requires Java 17](https://docs.axoniq.io/axon-framework-reference/4.13/release-notes/major-releases/).
- StreamRune is published under BSL 1.1. It is [free for an organization with an annual gross revenue of up to USD 5 million](../../README.md#license), and larger ones need a commercial license. Each version converts to Apache 2.0 after four years. Axon Framework is Apache 2.0. Axon Server has [a license of its own](https://docs.axoniq.io/axon-server-reference/v2026.2/axon-server/administration/licensing/).

## Concept Mapping

| Axon Framework 4 | StreamRune | Notes |
|---|---|---|
| Aggregate class | `Decider<C,S,E>` + `AggregateState` record | An Axon aggregate holds its state and its rules. StreamRune separates the two |
| `@CommandHandler` method | `Decider.decide(command, state)` | Axon finds the method by its annotation. StreamRune registers a decider with `register(...)` on a builder, or as a `DeciderRegistration` bean |
| `@EventSourcingHandler` method | `Decider.evolve(state, event)` | Axon calls the matching method on the aggregate. StreamRune folds the events with `evolve()` |
| `@QueryHandler` | `QueryBus.register(queryType, handler)` | StreamRune's query bus runs in one process, with one handler per query type. Axon also has [scatter-gather, subscription and streaming queries](https://docs.axoniq.io/axon-framework-reference/4.13/queries/query-dispatchers/) |
| Event processor with [segments](https://docs.axoniq.io/axon-framework-reference/4.13/events/event-processors/streaming/#parallel-processing) | `Projection` with a runner | Axon can split the work of one processor over threads and instances. StreamRune runs one active consumer per projection |
| Axon Server, or a JPA or JDBC event store | `PostgresEventStore` or `SqliteEventStore` | Axon Server also routes messages. StreamRune's stores only store |
| `@Saga` / `@SagaEventHandler` | `SagaDecider` or `SagaOrchestrator`, run by `SagaRunner` | Axon finds a saga through association values. In StreamRune a saga has one id, and an event is routed to it by the command that caused the event or by the event's data. StreamRune's saga has a method for compensation |
| Deadline manager, event scheduler | `SagaDecider.timeout()` | [Axon's deadlines](https://docs.axoniq.io/axon-framework-reference/4.13/deadlines/deadline-managers/) can be set from aggregates and sagas, any number of them. StreamRune has one timeout per saga type |
| `SnapshotTriggerDefinition` | `SnapshotPolicy.everyNEvents(n)` | Axon can trigger by the number of events or by the time a load takes, or by a definition of your own. StreamRune triggers by the number of events |
| Upcaster | `EventUpcaster` | An [Axon upcaster](https://docs.axoniq.io/axon-framework-reference/4.13/events/event-versioning/#event-upcasting) can turn one event into several. StreamRune's maps one payload to one payload |

## Key Differences

```mermaid
graph LR
    subgraph Axon
        AC["@Aggregate class\n(mutable state fields)"]
        CH["@CommandHandler method"]
        ESH["@EventSourcingHandler method"]
        AC --> CH
        AC --> ESH
    end
    subgraph StreamRune
        D["Decider&lt;C,S,E&gt;\n(pure functions)"]
        S["AggregateState\n(immutable record)"]
        S --> |"decide(cmd, state) → events"| D
        D --> |"evolve(state, event) → state"| S
    end
```

**1. Annotations vs. registration.**
In Axon you annotate handler methods, and the framework finds and calls them. With Spring Boot, aggregates, event handlers and sagas are discovered. Without Spring you register the classes through Axon's `Configurer`. In StreamRune you register each decider, once for all commands of its sealed type:

```java
CommandBus commandBus = VirtualThreadCommandBus.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(typeRegistry)
    .register(ORDER, OrderCommand.class,
        cmd -> AggregateId.of(cmd.orderId()), new OrderDecider())
    .build();
```

Registration takes more lines. In return the compiler checks that a decider covers every command of a sealed type. StreamRune has annotations too, such as `@ProjectionConfig`, `@Encrypted` and `@Cacheable`, but none of them decides which method handles a command or an event.

**2. Aggregate model: object vs. functions.**
An Axon aggregate is an object. Its `@EventSourcingHandler` methods change its fields when events are replayed, and its command handlers call `apply(...)`. A StreamRune `Decider` has no fields that change: `decide()` returns the new events, and `evolve()` returns the new state as a value.

**3. Infrastructure.**
Axon's default setup uses Axon Server for command routing, event storage and event distribution. That is a server to deploy and monitor. Without it, Axon runs on a JPA or JDBC event store. Its commands then stay in one process, unless you add an extension that distributes them. StreamRune needs a database and nothing else: PostgreSQL, or one SQLite file when the service runs as a single instance. Kafka and RabbitMQ are optional, for publishing events through the outbox. In exchange StreamRune has no message routing between instances.

**4. Threads.**
Axon's [`SimpleCommandBus`](https://docs.axoniq.io/axon-framework-reference/4.13/axon-framework-commands/infrastructure/#SimpleCommandBus) handles a command on the thread that dispatches it, and its [`AsynchronousCommandBus`](https://docs.axoniq.io/axon-framework-reference/4.13/axon-framework-commands/infrastructure/#AsynchronousCommandBus) hands it to a thread pool. Streaming event processors have threads of their own. Subscribing processors run on the thread that publishes the event. The [Reactor extension](https://docs.axoniq.io/reactor-extension-reference/4.12/) adds reactive gateways. StreamRune's `execute()` also runs on the calling thread, and `executeAsync()` runs the command on a new virtual thread and returns a `CompletableFuture`. StreamRune has no reactive API.

**5. Testability.**
Both can test domain logic with given events, a command and expected events, without Spring and without a database. Axon does it with [`AggregateTestFixture`](https://docs.axoniq.io/axon-framework-reference/4.13/testing/commands-events/) and [`SagaTestFixture`](https://docs.axoniq.io/axon-framework-reference/4.13/testing/sagas-1/). StreamRune has `DeciderFixture` and `SagaFixture` in `streamrune-test`. A decider can also be tested without any fixture, because it is an object with functions: `decider.decide(new PlaceOrder(...), OrderState.empty())` returns a list to assert on. See the [testing guide](../guide/testing.md).

## Code Comparison

### Defining an aggregate

**Axon:**
```java
@Aggregate
public class Order {
    @AggregateIdentifier
    private String orderId;
    private OrderStatus status;

    protected Order() {} // Axon creates the instance before it replays the events

    @CommandHandler
    public Order(PlaceOrderCommand command) {
        apply(new OrderPlaced(command.orderId(), command.customerId()));
    }

    @EventSourcingHandler
    public void on(OrderPlaced event) {
        this.orderId = event.orderId();
        this.status = OrderStatus.PLACED;
    }
}
```

**StreamRune:**
```java
public sealed interface OrderEvent extends DomainEvent permits OrderPlaced, OrderShipped {}
public record OrderPlaced(String orderId, String customerId) implements OrderEvent {}
public record OrderShipped(String orderId) implements OrderEvent {}

public record OrderState(String orderId, OrderStatus status) implements AggregateState {
    public static OrderState empty() { return new OrderState(null, null); }
    public OrderState withStatus(OrderStatus status) { return new OrderState(orderId, status); }
}

public class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {
    public OrderState initialState() { return OrderState.empty(); }

    public List<OrderEvent> decide(OrderCommand cmd, OrderState state) {
        return switch (cmd) {
            case PlaceOrder c -> {
                if (state.orderId() != null)
                    throw new DomainException("Order " + c.orderId() + " already exists");
                yield List.of(new OrderPlaced(c.orderId(), c.customerId()));
            }
            case ShipOrder c -> {
                if (state.orderId() == null)
                    throw new DomainException("Order " + c.orderId() + " does not exist");
                yield List.of(new OrderShipped(c.orderId()));
            }
        };
    }

    public OrderState evolve(OrderState state, OrderEvent event) {
        return switch (event) {
            case OrderPlaced e  -> new OrderState(e.orderId(), OrderStatus.PLACED);
            case OrderShipped e -> state.withStatus(OrderStatus.SHIPPED);
        };
    }
}
```

### Registering a projection

**Axon:**
```java
@ProcessingGroup("order-summary")
@Component
public class OrderSummaryProjection {
    @EventHandler
    public void on(OrderPlaced event, @Timestamp Instant timestamp) {
        repository.save(new OrderSummary(event.orderId(), "PLACED", timestamp));
    }
}
```

**StreamRune:**
```java
public class OrderSummaryProjection extends BaseProjection {
    public OrderSummaryProjection(ProjectionRepository repo) {
        super(repo, "order_summary"); // the name of its read models, kept when the class is renamed
    }

    @Override
    public void process(List<EventEnvelope> batch) {
        for (EventEnvelope envelope : batch) {
            if (envelope.event() instanceof OrderPlaced e) {
                save(e.orderId(), new OrderSummary(e.orderId(), "PLACED", envelope.metadata().timestamp()));
            }
        }
    }
}
```

In plain Java you pass the projection to `register(...)` of a `MultiProjectionRunner` with a name and a delivery mode. With Spring Boot, Quarkus and Micronaut you put both into a `@ProjectionConfig` annotation on the class. A projection bean without it is not started.

### Unit testing

**Axon:**
```java
private final FixtureConfiguration<Order> fixture = new AggregateTestFixture<>(Order.class);

@Test
void placeOrder() {
    fixture.givenNoPriorActivity()
           .when(new PlaceOrderCommand("order-1", "customer-1"))
           .expectEvents(new OrderPlaced("order-1", "customer-1"));
}
```

**StreamRune:**
```java
@Test
void placeOrder() {
    DeciderFixture.of(new OrderDecider())
        .given()
        .when(new PlaceOrder("order-1", "customer-1"))
        .expectEvents(new OrderPlaced("order-1", "customer-1"));
}
```

## Axon Framework 5

[Axon Framework 5](https://docs.axoniq.io/axon-framework-reference/5.4/framework-comparison/) is a new major version with a different API. These differences from version 4 change the comparison. They describe version 5.4:

- Aggregates become [event-sourced entities](https://docs.axoniq.io/axon-framework-reference/5.4/migration/paths/aggregates/). Handlers append events through an `EventAppender` parameter.
- With Axon Server or the PostgreSQL event storage, the event store supports [dynamic consistency boundaries](https://docs.axoniq.io/axon-framework-reference/5.4/migration/paths/event-store/): a decision can read events selected by tags. The JPA event store keeps the aggregate-based approach. In StreamRune a decision reads one stream.
- The core has [no saga construct](https://docs.axoniq.io/axon-framework-reference/5.4/migration/paths/sagas/). Workflows, and a module that runs existing sagas, belong to the [commercial Axoniq Framework](https://docs.axoniq.io/axon-framework-reference/5.4/framework-comparison/).
- Axon Framework stays Apache 2.0. The connection to Axon Server, the PostgreSQL event storage and the sequenced dead-letter queue are [modules of Axoniq Framework](https://docs.axoniq.io/axon-framework-reference/5.4/framework-comparison/), which needs a license for production use.

## When to Choose StreamRune

- You want domain logic as pure functions over immutable state.
- You want command handling registered explicitly in code.
- PostgreSQL is already in your stack and you do not want to operate a separate event store or message router.
- You run on Spring Boot, Quarkus or Micronaut, and can use Java 25.
- One active consumer per projection, and commands handled by the instance that receives them, are enough for your load.

## When to Choose Axon

- Your team knows Axon and has aggregates, sagas and projections that work.
- You need commands or queries routed between instances or services, or one event processor running in parallel on several instances.
- You need subscription or streaming queries, scatter-gather queries, or deadlines on single aggregates.
- You want a console to manage event processors and dead letters. [Axoniq Platform](https://docs.axoniq.io/axoniq-platform-reference/) offers one.
- You want handlers found by annotation, with less registration code.
- You need reactive gateways, or you cannot move to Java 25.
- You need software with a long record. Axon's first releases on Maven Central [date from 2010](https://repo1.maven.org/maven2/org/axonframework/axon-core/). StreamRune's first release is 1.0.0.
