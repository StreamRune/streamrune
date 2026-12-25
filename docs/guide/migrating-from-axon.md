# Migrating from Axon Framework

This guide is for a team that runs an application on Axon Framework 4 and wants to know whether,
and how, to move it to StreamRune. It covers the decision, the mapping of concepts, the code, the
event history and the switch itself. For a comparison of the two designs, read
[StreamRune vs Axon Framework](../comparison/axon.md) first.

What this page says about Axon describes version 4.13 and links to that version of its
documentation. Notes marked **Axon 5** describe version 5.4.

- The decision: [Before you start](#before-you-start) and
  [Parts without an equivalent](#parts-without-an-equivalent)
- The plan: [Three ways](#three-ways) to move, [the switch](#the-switch) in seven steps,
  [verification](#how-to-verify) and [rollback](#rollback)
- The code: the [concept map](#concept-map) and [the code, side by side](#the-code-side-by-side)
- The data: [Moving the event history](#moving-the-event-history)

> **The dangerous step.** If you import the event history, state that your sagas start at the head,
> and save the checkpoints of external effects, before StreamRune starts for the first time.
> Otherwise a saga that starts at the first event runs again for every old order, and every old mail
> is sent again. See [Say where sagas start](#say-where-sagas-start).

## Before you start

A migration is a rewrite of the command side, a new set of read models and, if you keep the
history, a copy of every event. The domain rules and the events carry over. The framework code
around them does not.

Moving can make sense when:

- you want the event store in the PostgreSQL you already operate, with no other server (Axon can do
  this too, with its JPA or JDBC event store)
- you want the domain logic as plain functions and the wiring in code
- you run, or want to run, on Quarkus or Micronaut as well as Spring Boot
- you can use Java 25.0.3 or newer
- your aggregates are independent streams and a command changes one of them

Stay with Axon when your application cannot do without one of the following. StreamRune does not have
it. [Parts without an equivalent](#parts-without-an-equivalent) lists what you can do instead.

| You rely on | In Axon | In StreamRune |
|---|---|---|
| One projection processed in parallel | A streaming processor splits its work into [segments](https://docs.axoniq.io/axon-framework-reference/4.13/events/event-processors/streaming/#parallel-processing), across threads and nodes | One active consumer per projection name. The other replicas stand by. Different projections do run at the same time |
| Commands routed between instances | The [distributed command bus](https://docs.axoniq.io/axon-framework-reference/4.13/axon-framework-commands/infrastructure/#the-command-bus-distributed) sends the commands of one aggregate to one instance | Each instance executes the commands it receives |
| Queries across services, or queries that push updates | [Scatter-gather, subscription and streaming queries](https://docs.axoniq.io/axon-framework-reference/4.13/queries/query-dispatchers/) | An in-process `QueryBus` with one handler per query class |
| Timers for single aggregates or messages | [Deadline managers](https://docs.axoniq.io/axon-framework-reference/4.13/deadlines/deadline-managers/) and [event schedulers](https://docs.axoniq.io/axon-framework-reference/4.13/deadlines/event-schedulers/) | One timeout per saga type |
| A console for processors and dead letters | [Axoniq Platform](https://docs.axoniq.io/axoniq-platform-reference/) can start, stop, reset and scale event processors and retry dead letters | Health checks, metrics, Java API and runbooks. There is no user interface |

Two more points to settle early:

- **Write throughput.** Every append takes one global write lane, so more application instances do
  not raise the append rate of one event store. Read
  [Write capacity](production.md#write-capacity-one-global-write-lane) and measure with your own
  load before you commit to the move.
- **License.** Axon Framework is Apache 2.0. StreamRune is published under BSL 1.1, which is free for
  an organization with an annual gross revenue of up to USD 5 million, affiliates included. Above
  that you need a commercial license. The [README](../../README.md#license) states the terms.

**Axon 5.** Moving from Axon 4 to Axon 5 is a migration too, so compare both paths.
Aggregates become
[event-sourced entities](https://docs.axoniq.io/axon-framework-reference/5.4/migration/paths/aggregates/).
The core has [no saga construct](https://docs.axoniq.io/axon-framework-reference/5.4/migration/paths/sagas/),
but a legacy module keeps existing sagas running until they end. That module, the PostgreSQL event
storage and the Axon Server connection belong to the
[commercial Axoniq Framework](https://docs.axoniq.io/axon-framework-reference/5.4/framework-comparison/).
Axon 5 can keep reading an existing
[Axon Server or JPA event store](https://docs.axoniq.io/axon-framework-reference/5.4/migration/paths/event-store/).
A move to StreamRune copies the events or leaves them behind.

## Concept map

| Axon Framework 4 | StreamRune | The difference that matters |
|---|---|---|
| Aggregate class | `Decider<C, S, E>` and an `AggregateState` record | State is a value handed to you. There is no `apply(...)`: a decision returns its events |
| `@CommandHandler` | `Decider.decide(command, state)` | Runs for an empty stream too, so "does it exist" is a check you write |
| `@EventSourcingHandler` | `Decider.evolve(state, event)` | Returns a new state |
| `@TargetAggregateIdentifier` | The id function given at registration | A plain function from command to `AggregateId` |
| Aggregate identifier | `StreamId`, the pair of `AggregateType` and `AggregateId` | Axon needs [identifiers that are unique across all types](https://docs.axoniq.io/axon-framework-reference/4.13/axon-framework-commands/modeling/aggregate/#_aggregate_identifiers). StreamRune needs them unique within one type |
| Sequence number | `Version` | The first event is sequence 0 in Axon and version 1 in StreamRune |
| Payload type and `@Revision` | `EventType` and a schema version | The stored name is one you register, not the class name. The version is a number the event store sets |
| `CommandGateway`, `CommandBus` | `CommandBus` | In-process. `execute` returns the stored events and the version |
| Event processor, `@ProcessingGroup` | One `Projection` with a name, a checkpoint and a delivery mode | The delivery mode has no default |
| Tracking token | A global offset in a checkpoint table | One number, not a token per segment |
| `@QueryHandler`, `QueryGateway` | `QueryHandler`, `QueryBus` | Point-to-point queries only |
| `@Saga` | `SagaOrchestrator` or `SagaDecider` with a `SagaRunner` | One saga id per event instead of association values. Compensation is part of the interface |
| Upcaster | `EventUpcaster` | One payload in, one payload out |
| `SnapshotTriggerDefinition` | `SnapshotPolicy` | By number of events. One policy per command bus |
| Dead-letter queue of a processing group | Projection dead-letter store | Holds an offset range. Later events of the same aggregate [are not held back](advanced/retry-and-resilience.md#projection-dead-letter-replay) |
| `MetaData` | `EventMetadata` | Typed fields, and a string map called baggage |
| `AggregateTestFixture`, `SagaTestFixture` | `DeciderFixture`, `SagaFixture` | In `streamrune-test` |

One pair of names is easy to mix up. In Axon the
[correlation data](https://docs.axoniq.io/axon-framework-reference/4.13/messaging-concepts/message-correlation/)
of a message is `traceId`, the message that started the whole chain, and `correlationId`, the message
that directly caused this one. In StreamRune the `correlationId` identifies the whole chain. Axon's
`traceId` therefore becomes StreamRune's `correlationId`.

## The code, side by side

The example is a gift card. It is issued with an amount and pays for orders. Imports are left out
where the type name is enough to find them.

- [Aggregate to decider](#aggregate-to-decider)
- [Command gateway to command bus](#command-gateway-to-command-bus)
- [Event handlers to projections](#event-handlers-to-projections)
- [Query handlers](#query-handlers)
- [Saga](#saga)
- [Upcasters](#upcasters) and [snapshots](#snapshots)
- [Uniqueness across aggregates](#uniqueness-across-aggregates)
- [Tests](#tests)

### Aggregate to decider

An Axon aggregate keeps its state in fields, and its command handlers apply events:

```java
@Aggregate
public class GiftCard {

    @AggregateIdentifier
    private String cardId;
    private int balance;

    protected GiftCard() {}

    @CommandHandler
    public GiftCard(IssueCardCommand command) {
        if (command.amount() <= 0) {
            throw new IllegalArgumentException("amount must be positive");
        }
        AggregateLifecycle.apply(new CardIssuedEvent(command.cardId(), command.amount()));
    }

    @CommandHandler
    public void handle(RedeemCardCommand command) {
        if (command.amount() > balance) {
            throw new IllegalStateException("balance is too low");
        }
        AggregateLifecycle.apply(
            new CardRedeemedEvent(cardId, command.orderId(), command.amount()));
    }

    @EventSourcingHandler
    public void on(CardIssuedEvent event) {
        cardId = event.cardId();
        balance = event.amount();
    }

    @EventSourcingHandler
    public void on(CardRedeemedEvent event) {
        balance -= event.amount();
    }
}
```

In StreamRune the messages are records under two sealed interfaces, and the state is a record of
its own:

```java
public sealed interface GiftCardCommand extends Command {
    String cardId();

    record IssueCard(String cardId, int amount) implements GiftCardCommand {}
    record RedeemCard(String cardId, String orderId, int amount) implements GiftCardCommand {}
    record RefundCard(String cardId, String orderId) implements GiftCardCommand {}
}

public sealed interface GiftCardEvent extends DomainEvent {
    String cardId();

    record CardIssued(String cardId, int amount) implements GiftCardEvent {}
    record CardRedeemed(String cardId, String orderId, int amount) implements GiftCardEvent {}
    record CardRefunded(String cardId, String orderId, int amount) implements GiftCardEvent {}
}

public record GiftCard(boolean issued, int balance, Map<String, Integer> paidByOrder)
        implements AggregateState {

    public static final GiftCard EMPTY = new GiftCard(false, 0, Map.of());

    GiftCard redeem(String orderId, int amount) {
        var paid = new HashMap<>(paidByOrder);
        paid.put(orderId, amount);
        return new GiftCard(issued, balance - amount, Map.copyOf(paid));
    }

    GiftCard refund(String orderId, int amount) {
        var paid = new HashMap<>(paidByOrder);
        paid.remove(orderId);
        return new GiftCard(issued, balance + amount, Map.copyOf(paid));
    }
}
```

The decider holds the rules:

```java
public final class GiftCardDecider implements Decider<GiftCardCommand, GiftCard, GiftCardEvent> {

    @Override
    public GiftCard initialState() {
        return GiftCard.EMPTY;
    }

    @Override
    public List<GiftCardEvent> decide(GiftCardCommand command, GiftCard card) {
        return switch (command) {
            case IssueCard c -> {
                if (card.issued()) throw new DomainException("card is already issued");
                if (c.amount() <= 0) throw new DomainException("amount must be positive");
                yield List.of(new CardIssued(c.cardId(), c.amount()));
            }
            case RedeemCard c -> {
                if (!card.issued()) throw new DomainException("card does not exist");
                if (card.paidByOrder().containsKey(c.orderId())) {
                    throw new DomainException("order is already paid with this card");
                }
                if (c.amount() <= 0) throw new DomainException("amount must be positive");
                if (c.amount() > card.balance()) throw new DomainException("balance is too low");
                yield List.of(new CardRedeemed(c.cardId(), c.orderId(), c.amount()));
            }
            case RefundCard c -> {
                Integer paid = card.paidByOrder().get(c.orderId());
                // Nothing to refund: the command succeeds and stores no event.
                yield paid == null
                    ? List.of()
                    : List.of(new CardRefunded(c.cardId(), c.orderId(), paid));
            }
        };
    }

    @Override
    public GiftCard evolve(GiftCard card, GiftCardEvent event) {
        return switch (event) {
            case CardIssued e -> new GiftCard(true, e.amount(), Map.of());
            case CardRedeemed e -> card.redeem(e.orderId(), e.amount());
            case CardRefunded e -> card.refund(e.orderId(), e.amount());
        };
    }
}
```

What to look for while you port an aggregate:

- **Existence.** Axon creates the aggregate through a constructor handler. `decide` runs in both
  cases, so issue and redeem each check `issued()`.
- **Side effects.** `decide` must be a pure function of the command and the state. An Axon handler
  that receives a repository, a client or a clock as a
  [parameter](https://docs.axoniq.io/axon-framework-reference/4.13/messaging-concepts/supported-parameters-annotated-handlers/)
  has to change: look the value up before you dispatch, and put it in the command.
- **Several aggregates.** A command appends to one stream. If one Axon command handler changes two
  aggregates in a single unit of work, make them one aggregate or write a [saga](#saga).
- **Entities inside an aggregate.** `@AggregateMember` entities become values inside the state
  record.

**Axon 5.** An event-sourced entity handles commands without a creation constructor and appends
through an `EventAppender`. The mapping to a decider stays the same. An entity whose
[consistency boundary](https://docs.axoniq.io/axon-framework-reference/5.4/migration/paths/event-store/)
spans several event tags has no direct counterpart: a StreamRune command reads and writes one
stream.

### Command gateway to command bus

```java
commandGateway.sendAndWait(new RedeemCardCommand("card-1", "order-7", 40));
```

StreamRune is wired in one place. This is the plain Java form:

```java
EventTypeRegistry eventTypes = SimpleEventTypeRegistry.builder()
    .registerEvent("CardIssued", CardIssued.class)
    .registerEvent("CardRedeemed", CardRedeemed.class)
    .registerEvent("CardRefunded", CardRefunded.class)
    .registerState("GiftCard", GiftCard.class)
    .build();

EventStore eventStore = new PostgresEventStoreFactory(dataSource, eventTypes)
    .initializeSchema()
    .create();

StreamRune streamRune = StreamRune.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(eventTypes)
    .snapshotPolicy(SnapshotPolicy.everyNEvents(100))
    .register(AggregateType.of("gift_card"), GiftCardCommand.class,
        command -> AggregateId.of(command.cardId()), new GiftCardDecider())
    .build();

CommandBus.CommandResult result = streamRune.execute(new RedeemCard("card-1", "order-7", 40));
Version version = result.finalVersion();
```

With Spring Boot, Quarkus or Micronaut you declare the registry and one `DeciderRegistration` per
aggregate as beans and inject `CommandBus`. See [Spring Boot, Quarkus and Micronaut](frameworks.md).

- An Axon command handler can return any value. `execute` returns a `CommandResult` with the events,
  the stream id and the new version.
- A rejected command throws the `DomainException` of the decider to the caller.
- The aggregate lock is local to the process by default. With several replicas the version check of
  the event store catches a conflict and the bus retries. A database lock is available when one
  aggregate is contended, see
  [The aggregate lock across replicas](production.md#the-aggregate-lock-across-replicas).
- Dispatch and handler interceptors become a `CommandInterceptor`. For a command that may arrive
  twice, pass an [idempotency key](advanced/idempotency.md).

### Event handlers to projections

```java
@Component
@ProcessingGroup("card-summary")
public class CardSummaryHandler {

    private final CardSummaryRepository repository;

    public CardSummaryHandler(CardSummaryRepository repository) {
        this.repository = repository;
    }

    @EventHandler
    public void on(CardIssuedEvent event) {
        repository.save(new CardSummary(event.cardId(), event.amount(), event.amount()));
    }

    @EventHandler
    public void on(CardRedeemedEvent event) {
        repository.redeem(event.cardId(), event.amount());
    }
}
```

A StreamRune projection receives a batch of envelopes in global order. `BaseProjection` stores read
models as documents through a repository:

```java
public record CardSummary(String cardId, int initialAmount, int balance) {
    CardSummary withBalance(int newBalance) {
        return new CardSummary(cardId, initialAmount, newBalance);
    }
}

@ProjectionConfig(
    name = "card_summary",
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class CardSummaryProjection extends BaseProjection {

    public CardSummaryProjection(ProjectionRepository repository) {
        super(repository, "card_summary");
    }

    @Override
    public void process(List<EventEnvelope> batch) {
        for (EventEnvelope envelope : batch) {
            switch (envelope.event()) {
                case CardIssued e ->
                    save(e.cardId(), new CardSummary(e.cardId(), e.amount(), e.amount()));
                case CardRedeemed e -> change(e.cardId(), -e.amount());
                case CardRefunded e -> change(e.cardId(), e.amount());
                default -> { }
            }
        }
    }

    private void change(String cardId, int difference) {
        CardSummary card = findById(cardId, CardSummary.class).orElseThrow();
        save(cardId, card.withBalance(card.balance() + difference));
    }
}
```

The integrations read `@ProjectionConfig` and start the projection. In plain Java you name the same
two values in `registerProjection(...)`, as [Getting Started](getting-started.md#add-a-projection)
shows.

Choose the delivery mode by what the handler does today:

| The Axon handler | Delivery mode |
|---|---|
| Writes a read model in the application's database | `TRANSACTIONAL_LOCAL`: the read model and the checkpoint commit together |
| Writes to a search index, a cache or another store | `AT_LEAST_ONCE_IDEMPOTENT`: a batch can arrive again, so the write must tolerate it |
| Sends mail, calls a service, publishes a message | `EXTERNAL_EFFECT`: write a row that a relay of yours sends. For messages to a broker, see the [outbox](advanced/outbox.md) |

[Delivery modes](concepts.md#delivery-modes--what-a-projection-promises) has the full rules. Four
habits from Axon to check:

- **Subscribing processors.** A
  [subscribing processor](https://docs.axoniq.io/axon-framework-reference/4.13/events/event-processors/subscribing/)
  runs on the thread that publishes the event. The nearest mode is `INLINE`, which also runs on the
  thread of the command, but after the append has committed. A failing projection cannot undo the
  command. `INLINE` has no checkpoint: a failure is logged and the events are not tried again.
- **Errors.** By default Axon
  [logs an exception of an event handler and continues](https://docs.axoniq.io/axon-framework-reference/4.13/events/event-processors/#error-handling).
  The default in StreamRune is `HALT`: the projection retries the batch and stops when it keeps
  failing. `SKIP` and `DLQ`, a dead-letter store, are the other choices.
- **Several handlers in one group.** Axon runs the handlers of one processing group in one processor.
  In StreamRune every projection has its own name, checkpoint and thread. If two handlers depend on
  each other's order, make them one projection.
- **Replay.** `resetTokens()` becomes a [reset of the checkpoint](concepts.md#when-to-rebuild).
  There is no `@ResetHandler` or `@DisallowReplay`. You empty the read model yourself, and a
  projection must not cause external effects outside `EXTERNAL_EFFECT`.

### Query handlers

```java
@QueryHandler
public Optional<CardSummary> handle(FindCardQuery query) {
    return repository.findById(query.cardId());
}
```

The query names its result type, and the handler is registered by class:

```java
public record FindCard(String cardId) implements Query<Optional<CardSummary>> {}

public final class FindCardHandler implements QueryHandler<FindCard, Optional<CardSummary>> {

    private final ProjectionRepository repository;

    public FindCardHandler(ProjectionRepository repository) {
        this.repository = repository;
    }

    @Override
    public Optional<CardSummary> handle(FindCard query) {
        return repository.findById(
            ProjectionName.of("card_summary"), query.cardId(), CardSummary.class);
    }
}
```

```java
QueryBus queries = new SimpleQueryBus();
queries.register(FindCard.class, new FindCardHandler(repository));
Optional<CardSummary> card = queries.dispatch(new FindCard("card-1"));
```

A query bus is optional. A controller may read the repository directly.

### Saga

The saga pays an order with a gift card. In Axon it finds its instance through an association value:

```java
@Saga
public class OrderPaymentSaga {

    @Autowired
    private transient CommandGateway commandGateway;

    @StartSaga
    @SagaEventHandler(associationProperty = "orderId")
    public void on(OrderPlacedEvent event) {
        commandGateway.send(
            new RedeemCardCommand(event.cardId(), event.orderId(), event.total()));
    }

    @SagaEventHandler(associationProperty = "orderId")
    public void on(CardRedeemedEvent event) {
        commandGateway.send(new ConfirmOrderCommand(event.orderId()));
    }

    @EndSaga
    @SagaEventHandler(associationProperty = "orderId")
    public void on(OrderConfirmedEvent event) {}
}
```

The StreamRune version uses these messages of an order aggregate, which needs a decider like the one
above:

```java
public sealed interface OrderCommand extends Command {
    String orderId();

    record ConfirmOrder(String orderId) implements OrderCommand {}
    record CancelOrder(String orderId) implements OrderCommand {}
}

public sealed interface OrderEvent extends DomainEvent {
    String orderId();

    record OrderPlaced(String orderId, String cardId, int total) implements OrderEvent {}
    record OrderConfirmed(String orderId) implements OrderEvent {}
    record OrderCancelled(String orderId) implements OrderEvent {}
}
```

The saga is a set of functions over its own state:

```java
public final class OrderPaymentSaga implements SagaOrchestrator<OrderPaymentSaga.State> {

    public record State(SagaStatus status, String orderId, String cardId) implements SagaState {}

    @Override
    public SagaType sagaType() {
        return SagaType.of("order-payment");
    }

    @Override
    public Class<State> stateType() {
        return State.class;
    }

    @Override
    public State initialState(SagaId sagaId) {
        return new State(SagaStatus.STARTED, null, null);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
        return event.event() instanceof OrderPlaced e && sagaOf(e.orderId()).isPresent();
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
        return sagaOf(((OrderPlaced) event.event()).orderId()).orElseThrow();
    }

    // An id that cannot be part of a saga id names no saga.
    static Optional<SagaId> sagaOf(String orderId) {
        if (orderId == null || orderId.isBlank()) {
            return Optional.empty();
        }
        String id = "order-payment-" + orderId;
        return id.length() > SagaId.MAX_LENGTH ? Optional.empty() : Optional.of(SagaId.of(id));
    }

    @Override
    public State evolve(State state, EventEnvelope event) {
        return switch (event.event()) {
            case OrderPlaced e -> new State(SagaStatus.RUNNING, e.orderId(), e.cardId());
            case OrderConfirmed e -> new State(SagaStatus.COMPLETED, state.orderId(), state.cardId());
            default -> state;
        };
    }

    @Override
    public List<SagaCommand> handle(State state, EventEnvelope event) {
        return switch (event.event()) {
            case OrderPlaced e -> List.of(
                SagaCommand.of(
                    new RedeemCard(e.cardId(), e.orderId(), e.total()),
                    new AggregateId(e.cardId())));
            case CardRedeemed e -> List.of(
                SagaCommand.of(
                    new ConfirmOrder(state.orderId()), new AggregateId(state.orderId())));
            default -> List.of();
        };
    }

    // A rejected command ends up here: a card with too little money, for example.
    @Override
    public List<SagaCommand> compensate(State state, Throwable failure, SagaCommand failed) {
        return List.of(
            SagaCommand.of(
                new RefundCard(state.cardId(), state.orderId()), new AggregateId(state.cardId())),
            SagaCommand.of(
                new CancelOrder(state.orderId()), new AggregateId(state.orderId())));
    }
}
```

- **Routing.** An event caused by a command of the saga returns to that saga without any code. For
  events that someone else caused, implement `correlateByEventData`. It returns at most one saga id,
  while an Axon association can match several sagas.
- **Failures.** In Axon the saga reacts to a failed command through the result of `send`. In
  StreamRune a business rejection calls `compensate`, and the runner dispatches the commands it
  returns.
- **Time.** A `SagaDecider` can return one `timeout()` for the whole saga. When it passes, the
  timeout runner starts the compensation.
- **Ending.** The saga ends when `evolve` returns a terminal status. There is no `end()` call.
- **Start position.** An Axon saga processor
  [starts at the head of the stream](https://docs.axoniq.io/axon-framework-reference/4.13/events/event-processors/streaming/#_initial_tracking_token)
  by default. A StreamRune saga subscription states it: `startAt(StartPosition.HEAD)`. Without it the
  subscription is refused on an event store with history, see
  [Say where sagas start](#say-where-sagas-start).

The [saga guide](advanced/saga.md) shows how to wire the `SagaRunner` and explains its failure
handling.

### Upcasters

An Axon upcaster works on a
[stream of intermediate representations](https://docs.axoniq.io/axon-framework-reference/4.13/events/event-versioning/#event-upcasting).
It can turn one event into several, and it can use context from earlier events. A StreamRune
`EventUpcaster` turns the stored payload of one event type into the current shape of the same type:

```java
/** Version 1 of CardIssued called the amount "value". */
public final class CardIssuedUpcaster implements EventUpcaster {

    @Override
    public EventType eventType() {
        return EventType.of("CardIssued");
    }

    @Override
    public int currentVersion() {
        return 2;
    }

    @Override
    public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
        var upcasted = new HashMap<>(eventData);
        if (fromVersion == 1) {
            upcasted.put("amount", upcasted.remove("value"));
        }
        return upcasted;
    }
}
```

If you import the history through Axon, your existing upcasters run one last time during the import
and StreamRune stores the current shape. You do not port them. New shape changes after the move
need an `EventUpcaster`. A renamed event class needs no upcaster at all, because the stored name is
registered separately, see [Event, command and saga names](advanced/type-names.md).

### Snapshots

`EventCountSnapshotTriggerDefinition` becomes the `SnapshotPolicy.everyNEvents(100)` in the wiring
above, or `streamrune.snapshot-every-n-events` in an integration. The policy applies to every
aggregate of the command bus. A
[revision-based filter](https://docs.axoniq.io/axon-framework-reference/4.13/tuning/event-snapshots/)
becomes a snapshot version, see [Snapshot Versioning](advanced/snapshot-versioning.md).

Do not move snapshots. StreamRune builds new ones from the events.

### Uniqueness across aggregates

"No two cards share a printed code" cannot be checked in a decider, because it sees one stream. Two
approaches work:

- Make the unique value the id of a small aggregate. `card_code:ABC-123` is a stream that can be
  claimed once: the decider rejects a second claim, and the version check settles a race. A saga, or
  the caller, claims the code before it issues the card.
- Check a read model before you dispatch, and accept that it lags. This catches mistakes of a user,
  not a race.

If an Axon command handler of yours checks a lookup table, decide per rule which of the two it needs.
Do not use an e-mail address or other personal data as the id: ids are stored in clear text.

### Tests

```java
class GiftCardAxonTest {

    private final FixtureConfiguration<GiftCard> fixture =
        new AggregateTestFixture<>(GiftCard.class);

    @Test
    void redeems() {
        fixture.given(new CardIssuedEvent("card-1", 100))
            .when(new RedeemCardCommand("card-1", "order-7", 40))
            .expectEvents(new CardRedeemedEvent("card-1", "order-7", 40));
    }
}
```

The given, when and then steps carry over almost line by line:

```java
class GiftCardTest {

    @Test
    void redeems() {
        DeciderFixture.of(new GiftCardDecider())
            .given(new CardIssued("card-1", 100))
            .when(new RedeemCard("card-1", "order-7", 40))
            .expectEvents(new CardRedeemed("card-1", "order-7", 40))
            .expectState(card -> assertEquals(60, card.balance()));
    }

    @Test
    void refusesMoreThanTheBalance() {
        DeciderFixture.of(new GiftCardDecider())
            .given(new CardIssued("card-1", 10))
            .when(new RedeemCard("card-1", "order-7", 40))
            .expectFailedWith(DomainException.class, "balance is too low");
    }

    @Test
    void confirmsAPaidOrder() {
        SagaFixture<OrderPaymentSaga.State> saga = SagaFixture.of(
            OrderPaymentSaga.State.class, builder -> builder.orchestrator(new OrderPaymentSaga()));
        StreamId order = StreamId.of(AggregateType.of("order"), AggregateId.of("order-7"));
        SagaId payment = OrderPaymentSaga.sagaOf("order-7").orElseThrow();

        saga.when(order, new OrderPlaced("order-7", "card-1", 40))
            .expectCommands(new RedeemCard("card-1", "order-7", 40))
            .replyingTo(payment, new CardRedeemed("card-1", "order-7", 40))
            .expectCommands(new ConfirmOrder("order-7"))
            .replyingTo(payment, new OrderConfirmed("order-7"))
            .expectCompleted(payment);
    }
}
```

Port the tests of an aggregate before its code. They describe the behaviour both versions must have.
The [testing guide](testing.md) covers projections and integration tests too.

## Moving the event history

First decide whether you need the history. If you do not, append one opening event per aggregate,
for example a card issued with its current balance. The old events then stay in the Axon store, and
questions about the past are answered there.

If you need it, you write an importer. StreamRune has no import tool, but `EventStore.append` accepts
envelopes you build yourself, with your event id and your timestamp. The importer is a small program
that reads events with Axon and appends them with StreamRune.

Do not write to StreamRune's tables with SQL. The append assigns versions and global offsets, checks
event names and encrypts fields. A row written past it can break the readers in ways that show up
later.

### What is preserved

| In Axon | In StreamRune | Preserved |
|---|---|---|
| Aggregate identifier | `AggregateId` | Yes, up to 255 characters |
| Aggregate type, by default the simple class name | `AggregateType` | Mapped. Lowercase letters, digits and underscores, at most 32 characters |
| Sequence number, from 0 | `Version`, from 1 | Yes, as sequence plus one, if the stream has no gaps. The event store counts and does not take a version from you |
| Payload type, a class name | `EventType` | Mapped to the name you register |
| Payload revision | Schema version | No. The event store sets it from its own upcasters, or 1 |
| Event identifier | `EventMetadata.eventId` | Yes |
| Timestamp | `EventMetadata.timestamp` | Yes. The column `created_at` holds the time of the import |
| `traceId`, `correlationId` in the metadata | `correlationId`, `commandId` | Yes, if the correlation provider was active |
| Other metadata | `baggage` | As strings |
| Global order | `GlobalOffset` | The order, if one writer appends the events one by one in the order Axon streams them. The numbers are new |
| Snapshots, tokens, saga instances, scheduled deadlines | | No |

Decide what happens to three kinds of events before you write the importer:

- **Events without an aggregate.** Axon can store an event that no aggregate published. In a
  JPA or JDBC store it reads back [with a null type](https://github.com/AxonFramework/AxonFramework/blob/axon-4.13.2/eventsourcing/src/main/java/org/axonframework/eventsourcing/eventstore/jpa/JpaEventStorageEngine.java).
  StreamRune stores events only in streams, so pick an aggregate for it or leave it out.
- **Streams with gaps.** If an Axon upcaster drops an event or splits one, the sequence numbers of
  what you read do not run 0, 1, 2. The importer below stops when it meets such a stream. If you have
  them, count the versions per stream in your importer instead of using the sequence number.
- **Metadata you do not want.** Copy only the keys you need. Events are immutable, and so is their
  metadata.

### An importer

This importer is written against the Axon 4 API. It takes a stream opened with
`axonEventStore.openStream(null)`, which starts at the first event and applies the configured
upcasters. Axon's snapshots do not shorten this stream.

```java
public final class AxonImporter {

    private final EventStore target;
    private final EventTypeRegistry eventTypes;
    private final Map<String, AggregateType> aggregateTypes;
    private final Function<Object, DomainEvent> payloads;
    private String previousId;

    /**
     * @param aggregateTypes from Axon's type to StreamRune's, "GiftCard" to gift_card
     * @param payloads from an Axon payload to a StreamRune event, throws for an unknown class
     */
    public AxonImporter(
            EventStore target,
            EventTypeRegistry eventTypes,
            Map<String, AggregateType> aggregateTypes,
            Function<Object, DomainEvent> payloads) {
        this.target = target;
        this.eventTypes = eventTypes;
        this.aggregateTypes = Map.copyOf(aggregateTypes);
        this.payloads = payloads;
    }

    /** Imports until the source has had no new event for the given time. */
    public long importUntilIdle(BlockingStream<TrackedEventMessage<?>> source, int idleSeconds)
            throws InterruptedException {
        previousId = null;
        long read = 0;
        while (source.hasNextAvailable(idleSeconds, TimeUnit.SECONDS)) {
            importOne(source.nextAvailable());
            read++;
        }
        return read;
    }

    private void importOne(EventMessage<?> message) {
        if (!(message instanceof DomainEventMessage<?> source) || source.getType() == null) {
            throw new IllegalStateException("no aggregate: event " + message.getIdentifier());
        }
        // The parts of a split event share one identifier and one sequence number.
        if (source.getIdentifier().equals(previousId)) {
            throw new IllegalStateException("an upcaster split event " + previousId);
        }
        previousId = source.getIdentifier();
        AggregateType type = aggregateTypes.get(source.getType());
        if (type == null) {
            throw new IllegalStateException("no aggregate type for " + source.getType());
        }
        StreamId stream = StreamId.of(type, AggregateId.of(source.getAggregateIdentifier()));
        // Axon's sequence n is the event after n others: the version the stream must have now.
        Version expected = new Version(source.getSequenceNumber());

        List<EventEnvelope> stored = target.readStream(stream, expected, 1);
        if (!stored.isEmpty()) {
            String storedId = stored.getFirst().metadata().eventId().value();
            if (!storedId.equals(source.getIdentifier())) {
                throw new IllegalStateException("another event is stored at " + stream);
            }
            return; // imported by an earlier run
        }

        DomainEvent event = payloads.apply(source.getPayload());
        target.append(
            stream,
            List.of(
                new EventEnvelope(
                    GlobalOffset.initial(), // the event store assigns offset and version
                    stream,
                    expected,
                    eventTypes.eventTypeOf(event.getClass()),
                    event,
                    metadataOf(source))),
            expected);
    }

    private static EventMetadata metadataOf(DomainEventMessage<?> source) {
        MetaData metadata = source.getMetaData();
        String id = source.getIdentifier();
        String user = text(metadata, "userId", null); // the key your application uses, if any
        return new EventMetadata(
            new EventId(id),
            new CommandId(text(metadata, "correlationId", id)),
            null,
            new CorrelationId(text(metadata, "traceId", id)),
            null,
            user == null ? null : new UserId(user),
            source.getTimestamp(),
            Map.of());
    }

    private static String text(MetaData metadata, String key, String fallback) {
        Object value = metadata.get(key);
        return value == null ? fallback : value.toString();
    }
}
```

The payload function is a `switch` over the event classes. A class it does not know fails the import
instead of being skipped:

```java
Function<Object, DomainEvent> payloads = payload -> switch (payload) {
    case CardIssuedEvent e -> new CardIssued(e.cardId(), e.amount());
    case CardRedeemedEvent e -> new CardRedeemed(e.cardId(), e.orderId(), e.amount());
    default -> throw new IllegalStateException("unmapped event " + payload.getClass());
};

EventStore target = new PostgresEventStoreFactory(dataSource, eventTypes)
    .initializeSchema()
    .create();
var importer = new AxonImporter(
    target, eventTypes, Map.of("GiftCard", AggregateType.of("gift_card")), payloads);

try (BlockingStream<TrackedEventMessage<?>> source = axonEventStore.openStream(null)) {
    long read = importer.importUntilIdle(source, 30);
    // The stream is still open. A second call reads only what Axon has stored in the meantime.
    long late = importer.importUntilIdle(source, 30);
}
```

Rules for running it:

- **One importer, one thread.** The order of the appends is the global order. Run a single instance,
  and execute no command on an imported stream until the import is complete.
- **No side effects.** Build the event store for the import without an outbox mapper and without an
  event audit store. With a mapper, every historic event would be sent to your consumers.
- **Same upcasters as the application.** If the application's event store has upcasters, give them to
  the importing store too. They set the schema version of what is stored.
- **It can be repeated.** An event that is already stored is recognised by its position and its id, and
  skipped. If the import stops in the middle, by an error or because its process is killed, the
  events up to that point are stored and complete. Start it again without cleaning up. A new process
  reads the Axon store from the first event and looks up every event it finds, so a repeated run is
  not a short one.
- **Not after the switch.** Once StreamRune has added an event to an imported stream, an Axon event
  for the same position stops the importer with "another event is stored".
- **Rehearse.** Run it on a copy of the production data and measure the time. The import reads and
  appends one event at a time, so it is slow on a large store.
- **Starts and checkpoints.** Before the first start of the application,
  [state the start](#say-where-sagas-start) of every saga, and save the checkpoints of external
  effects after the import.

### Reading old events on Java 25

The importer needs both libraries in one process on Java 25. Axon 4.13 is
[built for Java 17](https://docs.axoniq.io/axon-framework-reference/4.13/release-notes/major-releases/),
so test early that it reads your events there. Two problems are known if you use XStream:

- **JDK types.** Start the importer with the `--add-opens` options your Axon application runs with.
  Without `--add-opens=java.base/java.util=ALL-UNNAMED`, for example, XStream cannot read an event
  that holds a `List.of(...)`.
- **Events that are Java records.** XStream 1.4.21, which Axon 4.13.2 uses by default, writes a record
  without an error and cannot read it back. On Java 25 the read ends with "can't get field offset on
  a record class", and `--add-opens` does not change that. If your store holds such events, register
  an XStream `Converter` for records in the serializer of the importer. The stored XML has one element
  per record component. Axon's `JacksonSerializer` reads the records it has written.

### Encrypted and personal data

Read the events decrypted. Whatever encrypts fields in your Axon application must be active in the
importer, or StreamRune stores ciphertext it has no key for. Mark the fields with `@Encrypted` in the
StreamRune event and give the importing event store your `CryptoEngine`. The append then encrypts
them with StreamRune's keys. `@Encrypted` works on `String` fields.

- Data whose key is already deleted cannot come back. Check what your Axon side returns for such an
  event, and that the new record accepts it.
- Metadata and ids are not encrypted. An e-mail address in Axon's metadata or in an aggregate
  identifier would stay readable after a subject is forgotten. Drop it or replace it in the importer.
- Until the Axon store is deleted, personal data lives in two places, and in every rehearsal copy. A
  request for erasure has to reach all of them.

[GDPR Erasure](advanced/gdpr-erasure.md) describes what StreamRune erases and what it leaves.

## Cutting over

### Three ways

| | How it works | Fits | Main risk |
|---|---|---|---|
| **New aggregates only** | StreamRune handles every aggregate created after a date. Axon finishes the old ones | Aggregates that end: orders, claims, bookings | Two systems for as long as the oldest aggregate lives. Lists and reports read both |
| **One bounded context at a time** | One context moves, the others stay on Axon. They exchange messages | Several contexts with a clear interface | The interface between the two systems is new code |
| **Import and switch** | Copy the history, stop writes, copy the rest, start StreamRune | One context, history needed, a short stop is acceptable | The switch is one event with a point of no return |

For most applications we recommend one context at a time, with import and switch inside each context.
It keeps every step small enough to rehearse. Start with a context that has few sagas.

One rule holds for all three: an aggregate has exactly one writer. Never let both systems accept
commands for the same aggregate. Nothing merges the two histories.

Between contexts, let the systems talk through messages, not through each other's event store. From
StreamRune, the [outbox](advanced/outbox.md) publishes events to Kafka, RabbitMQ or HTTP. Towards
StreamRune, a consumer of your broker calls the command bus with an idempotency key built from the
message id, so a redelivery has no effect:

```java
commandBus.execute(
    new IssueCard(message.cardId(), message.amount()),
    IdempotencyKey.scopedTo("sales-context", message.id()));
```

### Say where sagas start

A new consumer in StreamRune has no checkpoint and starts at the first event. Axon's tokens do not
carry over, because the offsets in StreamRune are new.

For **sagas** this is dangerous after an import. A saga that starts at the first event reads the history, starts again for every
order ever placed and dispatches commands for each. A decider that refuses the repeated command does
not save you, because a refused command makes the saga compensate. In the gift card example the card
rejects the second payment of an old order. The saga then refunds the card and cancels an order that
was confirmed long ago.

An **`EXTERNAL_EFFECT` projection** has the same problem. It would send every old mail again.

State the start on the builder of each saga's subscription, and on every other subscription of its
own that must not see the history:

```java
PollingEventSubscription orderPayment = PollingEventSubscription.builder()
    .subscriptionName(SubscriptionName.of("order-payment"))
    .eventStore(eventStore)
    .offsetStore(offsetStore)
    .sagaRunner(runner)
    .startAt(StartPosition.HEAD)
    .config(SubscriptionConfig.DEFAULT)
    .build();
```

Finish the import, then start the application. The head is the last event stored when the
subscription first runs, and it is recorded once: an event imported after that is delivered to the
saga, and an event a command appends before that is not. So wait for
`orderPayment.awaitBegun(timeout)` before you accept commands. A saga that states no start is refused
on the imported history, so a forgotten one sends nothing. See
[Where a subscription starts](advanced/subscription-lifecycle.md#where-a-subscription-starts).

An `EXTERNAL_EFFECT` projection takes the same option at its registration on a runner you build
yourself, `ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD)`, and is refused on the imported
history without it. See [Where a projection starts](concepts.md#where-a-projection-starts). With
`@ProjectionConfig`, keep the application stopped after the import and move the projection's
checkpoint to the end of the imported history:

```java
// An EXTERNAL_EFFECT projection keeps its checkpoint in its read-model store.
readModelStore.checkpoints()
    .saveOffset(ProjectionName.of("card_mail"), eventStore.lastGlobalOffset());
```

Start the application only when all of these are saved. A checkpoint only moves forward, and saving
it later does not undo what a consumer already did. Save the checkpoint of a saga's subscription in
the same way, in the event store's `OffsetStore`, when it must begin at a known offset that is not the
head.

For all other **projections** the start at the first event is what you want. They build their read
models from the imported history. Plan the time this takes. It is also the best test of the import.

### Sagas in flight

An open Axon saga is a serialized object with association values. StreamRune cannot read it. There
are three ways to deal with the open ones:

- **Drain.** Stop creating new sagas, and let Axon finish the open ones before the switch. This is the
  simplest way if they end within the time you can wait.
- **Leave.** Under "new aggregates only", the open sagas finish in Axon together with their
  aggregates.
- **Restart by hand.** List the open sagas and work out for each one which command is still missing.
  Send those commands after the switch. This is safe only if repeating a command is harmless.

Deadlines scheduled in Axon belong to the same list. They fire in Axon or not at all.

### The switch

For an import and switch, in this order:

1. Start the import while Axon still serves traffic. It copies the history and then follows the new
   events. If traffic pauses for longer than the idle time, the call returns: call it again on the open
   stream, or choose a longer idle time.
2. Stop accepting new commands on the Axon side. Let its processors reach the head and its open
   [sagas](#sagas-in-flight) finish.
3. Wait until the import has copied the last event and ends because the source is idle.
4. Verify, as described below.
5. **Check that every saga [states its start](#say-where-sagas-start) at the head, and save the
   checkpoints of external effects there.** Do not start StreamRune before this is done.
6. Start StreamRune without accepting commands, and wait until the sagas have begun and the
   projections have caught up. Compare
   the read models.
7. Accept commands in StreamRune.

### How to verify

- **Counts.** The offsets of a StreamRune event store have no gaps. If the store was empty before the
  import, `lastGlobalOffset()` equals the number of imported events. Compare it with the number of
  events in the Axon store, less the ones you left out on purpose. Compare the counts per event type
  too.
- **Versions.** For a sample of aggregates, and for the longest ones, compare the last sequence number
  plus one with the version of the stream.
- **State.** Load the same aggregates with the decider and compare the state with the Axon aggregate.
- **Read models.** Build them from the imported events and compare them with the ones Axon maintains:
  row counts first, then sums such as the total balance, then row by row. A difference points to a
  mistake in the mapping or in the projection.
- **Reading everything.** One pass with `readGlobalStream` from start to end proves that every payload
  binds to its class.

### Rollback

Until step 7 the rollback is simple: start the Axon commands again and throw the StreamRune database
away. Axon was only read.

After the first accepted command there is no supported way back. New events exist only in StreamRune,
and there is no export to Axon. Decide beforehand how long you watch the new system with limited
traffic, who decides, and what happens to commands accepted in that time. Keep the Axon store
read-only until you are sure, and as long as your retention rules ask for it.

## Parts without an equivalent

| Axon feature | What to do |
|---|---|
| Parallel segments of one projection | Split the read model into several projections with their own names. Batch the writes. If one projection must be parallel to keep up, do not move it |
| Sequenced dead letters | Use `HALT` when the order within an aggregate matters. Choose the dead-letter store when a projection tolerates a hole until you [replay the range](advanced/retry-and-resilience.md#projection-dead-letter-replay) |
| Distributed command bus | Put a load balancer in front of the replicas. For one contended aggregate, use the [database lock](production.md#the-aggregate-lock-across-replicas) |
| Scatter-gather queries | Call the services over HTTP or gRPC and combine the answers, or build one read model from the events of both |
| Subscription and streaming queries | The integrations can push the events of a stream to a browser over [server-sent events](../reference/api.md). Delivery is live and best effort, so read the model once, then refresh it when an event arrives |
| Deadlines and scheduled events | Use a saga timeout where the wait belongs to a process. Otherwise store the due time in a read model, and let the scheduler of your framework send a command. The decider checks whether it still applies |
| State-stored aggregates | Turn them into event-sourced ones with an opening event, or keep them as plain tables outside StreamRune |
| Conflict resolution by [`@TargetAggregateVersion`](https://docs.axoniq.io/axon-framework-reference/4.13/axon-framework-commands/modeling/conflict-resolution/) | Put the version the user saw, or the values it depended on, into the command, keep what you need in the state, and let the decider compare |
| Upcasters that split events or use context | Run them in Axon during the import. For a split, the importer has to [count the versions itself](#what-is-preserved). For new changes, introduce a new event type and keep `evolve` able to read the old one |
| [Multitenancy extension](https://docs.axoniq.io/multitenancy-extension-reference/4.12/) | Run one event store per tenant, with its own `DataSource`, and choose the store in your code |
| Reactive gateways | Commands run on virtual threads and calls block. `executeAsync` of `VirtualThreadCommandBus` returns a future |
| Axon Server and Axoniq Platform tooling | Build dashboards on the [metrics and health checks](production.md), and use the runbooks there for faulted sagas and dead letters |

If a row describes something your application cannot do without, that is a good reason to stay with
Axon for that context. Both can run side by side.

## Next Steps

- [Concepts](concepts.md): the model behind commands, events and projections
- [Getting Started](getting-started.md): a first aggregate in a new project
- [Production](production.md): PostgreSQL setup, replicas and operations
