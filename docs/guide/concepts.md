# Concepts: CQRS and Event Sourcing in StreamRune

Before writing any code, this guide explains the model StreamRune is built on. Read it
top to bottom if you are new to event sourcing — it lays the vocabulary used throughout
every other guide. If you are evaluating StreamRune and already know ES/CQRS, skip ahead
to [The Decider Pattern](#the-decider-pattern).

---

## Why Event Sourcing?

**Auditability.** Traditional databases store the current state of a row. When the row
changes, the previous value is gone. Event sourcing stores every state change as an
immutable fact — an event — appended to a log that never shrinks. Any past state can be
reconstructed by replaying the log up to a chosen point in time.

**Temporal queries.** Because the full history is preserved, questions like "What did
order `ord-42` look like at 14:00 last Tuesday?" are straightforward: replay the event
stream for `ord-42` and stop at the chosen timestamp. Answering the same question from a
CRUD store usually requires either audit triggers, log mining, or accepting that the
answer is gone forever.

**Decoupling.** Projections subscribe to the global event stream independently of the
write model. A new reporting view, a search index, or a real-time dashboard can be added
without touching the domain code. Because projections are rebuilt from the same immutable
stream, they can be torn down, fixed, and caught up at any time.

**Contrast with CRUD.** A CRUD system issues `UPDATE orders SET status = 'CONFIRMED' WHERE
id = 'ord-42'`, discarding all trace of the previous status. An event-sourced system
appends `OrderConfirmed(orderId="ord-42")` to the stream, preserving the entire
transition history alongside the new fact.

StreamRune gives you these properties without ceremony — a `Decider` is three method
overrides.

---

## Core Concepts: Commands, Events, and Aggregates

### Commands

A command is an expression of intent — something a user or system *wants* to happen. It
can be rejected. Commands are named in the imperative: `CreateOrder`, `ConfirmOrder`,
`CancelOrder`. The `decide` method receives a command and either produces events (success)
or throws a `DomainException` (business rule violation).

Every command type must implement the marker interface `org.streamrune.core.Command`. It
is a pure marker with no methods — the framework uses it to bound the type parameters on
`Decider` and the command bus. The idiomatic shape is a sealed interface that extends
`Command`, with one record per variant.

### Events

An event is a fact that *already happened* — it is immutable and recorded forever. Events
are named in the past tense: `OrderCreated`, `OrderConfirmed`, `OrderCancelled`. Once
written to the event store, events are never updated or deleted.

### Aggregates

An aggregate is the consistency boundary around a stream of events that share a single
`StreamId`. All reads and writes for one order go through the stream `order:ord-42`: the
aggregate type you register (`order`) plus the id your extractor returns (`ord-42`). Two
aggregate types may use the same id value — `product:p-1` and `inventory:p-1` are two streams,
with their own version counters, locks and snapshots. There is no shared locking between
different aggregates — two orders can be updated concurrently without interfering with each other.

A `StreamId` is the typed pair `(AggregateType, AggregateId)`; read the parts with
`aggregateType()` and `aggregateId()`. `order:ord-42` is how Java, JSON and logs show the pair;
the database stores the two parts as two columns (`aggregate_type`, `aggregate_id`) and no table
stores the text `order:ord-42`.

### Example types

```java
// Command hierarchy: intent — can be rejected. The sealed interface extends the
// org.streamrune.core.Command marker so the framework can bound its type parameters.
sealed interface OrderCommand extends org.streamrune.core.Command
    permits CreateOrder, ConfirmOrder, CancelOrder {}

record CreateOrder(String orderId, String customerId, int itemCount)
    implements OrderCommand {}

// Event: what happened, recorded forever, named in the past tense
record OrderCreated(String orderId, String customerId, int itemCount)
    implements OrderEvent {}

// State: derived from events — never stored directly in the event store
record OrderState(String orderId, OrderStatus status) implements AggregateState {}
```

The sealed interface pattern — `sealed interface OrderEvent permits OrderCreated,
OrderConfirmed, OrderCancelled` — means the Java compiler warns when a switch on events
has a missing variant. This is one of the reasons StreamRune recommends sealed interfaces
for both command and event hierarchies.

---

## The Decider Pattern

Domain logic in StreamRune lives in a `Decider`. It is a pure function: no database calls,
no HTTP requests, no static mutable state, no `Thread.sleep`. Given a command and a state
it produces events. Given a state and an event it produces the next state. That is all.

### The `Decider` interface

```java
public interface Decider<C extends Command, S extends AggregateState, E extends DomainEvent> {

  /** Returns the initial state before any events have been applied. */
  S initialState();

  /** Evaluates a command against the current state, producing zero or more events. */
  List<E> decide(C command, S state);

  /** Applies a single event to the current state, returning the new state. */
  S evolve(S state, E event);

  /** Authorization hook, called after state is loaded and before decide. Permits by default. */
  default void guard(C command, S state) {}
}
```

Three methods to implement:

| Method | Signature | Purpose |
|---|---|---|
| `initialState` | `() → S` | Provides the zero-event baseline state |
| `decide` | `(C, S) → List<E>` | Business logic: validate + emit events |
| `evolve` | `(S, E) → S` | State machine: fold one event into the state |

### A complete `OrderDecider`

```java
public class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {

  @Override
  public OrderState initialState() {
    return new OrderState(null, OrderStatus.NEW);   // no order yet: no id
  }

  @Override
  public List<OrderEvent> decide(OrderCommand cmd, OrderState state) {
    return switch (cmd) {
      case OrderCommand.CreateOrder c -> {
        if (state.orderId() != null)
          throw new DomainException("Order " + c.orderId() + " already exists");
        yield List.of(new OrderEvent.OrderCreated(c.orderId(), c.customerId(), c.itemCount()));
      }

      case OrderCommand.ConfirmOrder c -> {
        if (state.orderId() == null)
          throw new DomainException("Order " + c.orderId() + " does not exist");
        if (state.status() != OrderStatus.NEW)
          throw new DomainException(
              "Can only confirm NEW orders; current: " + state.status());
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
      case OrderEvent.OrderCreated e  -> new OrderState(e.orderId(), OrderStatus.NEW);
      case OrderEvent.OrderConfirmed e -> state.withStatus(OrderStatus.CONFIRMED);
      case OrderEvent.OrderCancelled e -> state.withStatus(OrderStatus.CANCELLED);
    };
  }
}
```

`CreateOrder` first checks that the order does not exist yet, and `ConfirmOrder` and `CancelOrder`
check that it does: the bus runs `decide` whether or not the stream already has events, so without
the checks a second `CreateOrder` for the same id would append another `OrderCreated` and reset the
order, and a `ConfirmOrder` for an id nobody created would append an `OrderConfirmed`. A command
the state does not allow is rejected with `DomainException`, never answered with an empty list: an
empty list means the command succeeded with nothing to record.

The optional `guard(command, state)` hook runs on the loaded state before `decide` — override it
for ownership checks (see [Authorization](advanced/authorization.md#ownership-checks-in-deciderguard)).
It also runs for the command that creates the aggregate, where `state` is still `initialState()`, so
branch on the creation command rather than requiring an owner unconditionally. And it runs for
commands a saga dispatches, which carry no user: `Authorization.requireOwner` denies those, so use
`Authorization.requireOwnerOrSaga` for every command a saga sends to the aggregate.

Because `decide` and `evolve` are plain Java methods with no dependencies, you can test
them with a single `new OrderDecider().decide(cmd, state)` call — no Spring context, no
database, tests start in milliseconds.

---

## Read Models and Projections

A projection consumes a sequence of events and builds a query-optimized view — a table,
a document, or an in-memory map. Projections are independent of the write model and can
be rebuilt at any time by replaying the event stream from the beginning.

### The `Projection` interface

```java
public interface Projection {

  /** Processes a batch of events. Must be idempotent. */
  void process(List<EventEnvelope> batch);
}
```

The baseline contract requirement is **idempotency**: processing the same event twice must
produce the same result. Use upsert semantics in projection repositories rather than plain
inserts so that a redelivered event does not create a duplicate row. A `TRANSACTIONAL_LOCAL`
projection is protected from applying a redelivered batch twice by its checkpoint transaction, but a
[dead-letter replay](advanced/retry-and-resilience.md#projection-dead-letter-replay) re-applies a
range under every [delivery mode](#delivery-modes--what-a-projection-promises), so idempotency stays
the baseline.

Idempotency covers re-application, not concurrency. Two writers that each read a row, change it and
save it lose one of the two changes even when neither applies anything twice. The framework keeps
that from happening to a projection: every batch and every dead-letter replay of one projection
name runs under that projection's checkpoint lock in the runner's `AtomicBatchProcessor`, so they
never interleave. A projection therefore needs no locking of its own for its own rows, as long as
nothing but its runner and the replayer writes them.

**Two `process` overloads.** `Projection` also declares `process(List<EventEnvelope>,
ProjectionRepository)`, whose default ignores the repository and calls the one-arg `process` above.
A runner always calls the two-argument form: for a `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT`
registration it hands the processor's transaction-scoped repository, for an
`AT_LEAST_ONCE_IDEMPOTENT` registration it hands `null`. `org.streamrune.core.projection.BaseProjection`
overrides it and routes its `save()`/`findById()`/`delete()` helpers, and the bulk helpers
`saveAll()`/`findAllById()`/`deleteAllById()`, through the handed repository,
or through the repository it was constructed with when it is handed `null`. Which of the two a
registration gets is its [delivery mode](#delivery-modes--what-a-projection-promises).

A projection declares that it writes through the handed repository with
`Projection.writesThroughRepository()`: `false` by default, `true` in `BaseProjection`. **A
projection that overrides the two-argument `process` itself, without extending `BaseProjection`,
must also override `writesThroughRepository()` to return `true`.** The runner takes that answer at
its word: it is not read back from the class, because the object a container hands the runner can be
a generated subclass of the bean (an interceptor subclass in Quarkus or Micronaut) whose class
declares the two-argument `process` whether or not the projection does. A `TRANSACTIONAL_LOCAL` or
`EXTERNAL_EFFECT` projection that does not declare it is refused at startup.

Inside `process`, call the helpers on the thread that runs it, because the handed repository belongs
to that thread's transaction, and write only through them: the `repository` field is the repository
the projection was constructed with, outside the checkpoint transaction, so a
`repository.delete(...)` there misses a row the same batch inserted and, on JDBC, can wait forever
on a row lock the batch holds.

**Many rows in one call.** `findAllById(ids, type)`, `saveAll(readModelsById)` and
`deleteAllById(ids)` are helpers of `BaseProjection` and, with the projection name in front, methods
of `ProjectionRepository`:

```java
Map<String, OrderView> orders = new HashMap<>(findAllById(orderIds, OrderView.class));
// ... apply the batch's events to the map, in order ...
saveAll(orders);
```

`loadRows`, `loadMore` and `writeRows` do the same with a `ReadModelRows`, which keeps track of what
the batch changed and removed.
[Reading and writing a batch at once](read-model-stores.md#reading-and-writing-a-batch-at-once)
shows a whole projection in each form.

- `findAllById` returns an unmodifiable map in the order in which the ids first occur in the
  argument. An id without a row is absent, and a repeated id counts once.
- `saveAll` is one save of each row: `version` is 0 for a row it inserts and one higher for a row it
  updates, however many events the new value takes in. `version` counts saves, not events.
- `deleteAllById` skips an id without a row.
- Every method, a single-row one too, refuses an id that holds half of a surrogate pair with an
  `IllegalArgumentException`: UTF-8 cannot write it, and a database would keep the row under the id
  with `?` in its place.
- A `null` argument, id or read model, a blank id and a map that holds one id twice are refused with
  an `IllegalArgumentException` before the first read or write, and empty input does nothing. The
  PostgreSQL and SQLite repositories refuse an illegal projection name with empty input too. A read
  model the store cannot write fails the call as it fails `save`, possibly after other rows were
  written.
- In a `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` batch the writes commit or roll back with the
  batch, as those of `save` do. Outside a transaction, an `AT_LEAST_ONCE_IDEMPOTENT` batch included,
  a call that fails may have written some of its rows; the same call made again converges.
  `JdbcProjectionRepository`, `SqliteProjectionRepository` and `InMemoryProjectionRepository` apply
  all rows of a call or none.
- `JdbcProjectionRepository` runs one statement per 1,000 rows; a `saveAll` also starts another
  statement when the ids and the JSON of one exceed 8 MB. The statements of one `saveAll` or
  `deleteAllById` are one transaction and lock their rows in ascending id order, so two such calls on
  the same rows wait for each other and do not deadlock. A transaction that makes several calls, a
  batch included, holds the locks of all of them: the order holds within each call only.
- `SqliteProjectionRepository` reads all ids of a `findAllById` with one statement, so from one
  snapshot. A write runs one statement per row, the same ones `save` and `delete` run. A `saveAll`
  or `deleteAllById` outside a batch is one write transaction, so one commit, and holds the file's
  write lock until its last row is written.
- An `@Encrypted` component costs one call of the crypto engine per value, in a bulk call as in
  `save` and `findById`: with a remote key service, one round trip per value that no cache answers.
  The PostgreSQL key store reads the key of each value too, see
  [What a store is](read-model-stores.md#what-a-store-is).

A repository decorator that does not override the three methods inherits them: they call its own
`findById`, `save` and `delete` once per row, so whatever it adds there applies to every row. A proxy
that forwards every method (`java.lang.reflect.Proxy`, an interceptor on `save`) forwards the bulk
methods too, so what it adds to `save` does not apply to the rows of a `saveAll`.

**Projection names under `JdbcProjectionRepository`.** Each name is stored in its own table,
`<name>_view`, created by the first read or write of that name through the repository, by
`declareIndex` (see [Reading read models](#reading-read-models-pages-filters-and-indexes)), or by the
runner before the first batch of a `TRANSACTIONAL_LOCAL` / `EXTERNAL_EFFECT` registration; replicas
that create it at once all succeed. An
`AT_LEAST_ONCE_IDEMPOTENT` registration that keeps its read models elsewhere gets no table: the
processor only commits its checkpoint. A name must match `[a-z_][a-z0-9_]{0,57}`: lower-case ASCII letters, digits and
underscores, starting with a letter or an underscore, at most 58 characters. The name is used
exactly as given, never rewritten, so no two projection names share a table — `order-summary` or
`OrderSummary` is rejected with an `IllegalArgumentException`, not mapped onto `order_summary_view`.
The runners check the name a projection is registered under through
`AtomicBatchProcessor.checkProjectionName` when they are built (`MultiProjectionRunner`,
`ScheduledProjectionRunner`) or when `run()` starts (`ContinuousProjectionRunner`,
`PollingProjectionRunner`), so a bad name fails at startup, in the three integrations too. Through
the deprecated projections of the `StreamRune` facade, `startProjections()` runs each
`ContinuousProjectionRunner` on a thread of its own, so there a bad name is logged at ERROR when
that thread starts (still before any event is read) and `startProjections()` itself returns
normally. The name a `BaseProjection` saves under is the one given to its constructor
(`super(repository, "orders")`), checked on its first write; it is never derived from the class, so
renaming or moving a projection class leaves its read models where they are. The runner builders and
the integrations refuse a name registered twice within one runner or one application context. As
long as each projection saves under the name it is registered under, that also refuses two
projections that would write one table; a projection that saves under another name, or two runners
in one JVM, are not covered.

**Wrapping a projection.** A decorator around another projection (tracing, validation, cache
invalidation) must forward more than `process`: it must also override `writesThroughRepository()`,
`writeTarget()` and `processDeadLetterReplay(List, ProjectionRepository)` and return its delegate's
answer. Inherited,
each answers for the wrapper instead of the projection it wraps — the default
`writesThroughRepository()` is `false`, so a wrapper that forwards the two-arg `process` reads as
not writing through even around a projection that does; the default
`writeTarget()` is empty, so the startup check cannot verify that the delegate writes to the
runner's processor; and the default `processDeadLetterReplay`
reports "applied" for a dead-lettered range a self-fencing delegate ignored, so the
[dead-letter replayer](advanced/retry-and-resilience.md#projection-dead-letter-replay) discards the
range's only record. The shipped decorators (`TracingProjectionDecorator`,
`ValidatingProjectionDecorator`, `CacheAwareProjection`) forward all of them. An integration applies
`CacheAwareProjection` itself to a projection that declares
`@ProjectionConfig(invalidatesQueryCache = true)`, see
[Query cache](advanced/query-cache.md#framework-integration).

### Reading read models: pages, filters and indexes

A query handler reads a projection's rows through its `ProjectionRepository`: one row by id
(`findById`), the rows of several ids (`findAllById`), every row (`findAll(name, type)`), one page
of every row in a sort order (`findAll(name, type, pageRequest)`), or one page
of the rows whose top-level field holds a value (`findAllBy(name, type, filter, pageRequest)`):

```java
import org.streamrune.core.Page;
import org.streamrune.core.PageRequest;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.projection.FieldEquals;

Sort newestFirst = Sort.by("createdAt", SortDirection.DESC);
Page<OrderView> mine =
    repository.findAllBy(
        ORDERS, OrderView.class, FieldEquals.of("customerId", customerId),
        PageRequest.of(page, 20, newestFirst));
```

What both paged reads promise, on `JdbcProjectionRepository` and on the in-memory repository of the
test kit alike (`ProjectionRepositoryQueryContract` runs against both):

- **The filter compares text.** `FieldEquals.of("customerId", id)` selects the rows whose field, as
  its stored JSON renders it as text (`data->>'customerId'`), equals the value character by
  character: the number `42` matches `"42"`, not `"042"`; a decimal is the text PostgreSQL prints
  for `numeric`, without an exponent and with the scale as written (`BigDecimal` 19.90 is `"19.90"`,
  the `double` 1.2345678E7 is `"12345678"`); a missing or `null` field matches no value. Filter on a
  scalar field. One field per read: a second condition, a range or a nested path is not offered.
- **The order is code-point text order, with the id last.** A sort order names a top-level field
  or one of the columns `id`, `version`, `updated_at`. A field sorts by its JSON text compared by
  Unicode code point — PostgreSQL's `COLLATE "C"`, whatever the database's collation is — so `"B"`
  sorts before `"a"` and the number `10` before `9`, and an ISO-8601 instant whose printed fraction
  is the beginning of another's sorts after it, though it is earlier (`…00.123Z` after
  `…00.123456Z`, `…00Z` after `…00.500Z`); a missing field sorts last ascending and first
  descending. The id breaks every tie (it is appended ascending unless the sort names it), so the
  order is total and a row of an unchanged table is on exactly one page. An unsorted read orders by
  id; the `id` column is created `COLLATE "C"`, so its primary key serves that order.
- **Three reserved names.** Every row has the columns `id` (the row id), `version` (the number of
  saves after the first) and `updated_at` (the time of the last save; on PostgreSQL the start of the
  saving transaction, so the rows of one transaction tie). A sort or index key of one of those names
  orders by the column, and a filter on one is refused, so a read-model field named `id`,
  `version` or `updated_at` can be neither sorted, filtered nor indexed.
- **One snapshot.** The page and its `totalElements` come from one statement: a write committed
  meanwhile changes both or neither. A page beyond the last is empty and carries the total, and
  `Page.hasNext()` is computed in `long`, so it is `false` there, also at `page ==
  Integer.MAX_VALUE`; `PageRequest.offset()` is a `long`.
- **Refused with an `IllegalArgumentException`:** a field outside `[A-Za-z0-9_]+` (`customer.id`,
  a quote), and a filter or sort on an `@Encrypted` record component of the read-model type: its
  stored text is ciphertext under a crypto-aware mapper, so keep a separate, non-sensitive field for
  the query.

Offset paging has its costs and its limits:

- A page reads every row before its offset: a deep page costs its depth (tens of milliseconds a
  hundred thousand rows deep), so an endpoint should bound the page index. A page beyond the last
  reads only the count.
- The total of an unfiltered read counts the whole table on every page (milliseconds per hundred
  thousand rows), index or not; a filtered total counts only the matches, through the index.
- Under concurrent writes a row inserted before the page you are on shifts the next page by one, so
  a client reading on can see a row twice; and a save that changes a sort or filter field (a
  status, `updated_at`, `version`) moves its row across the page boundary, so a client reading on
  can miss it.

**Declare the indexes the reads need.** Without an index, PostgreSQL reads the whole table for
every filtered or field-sorted page and for a filtered count — tens of milliseconds at a hundred
thousand rows, growing with the table. A `ProjectionIndex` declares one, built for the read it
serves, through `ProjectionRepository.declareIndex`:

```java
import org.streamrune.core.projection.ProjectionIndex;

// findAllBy(ORDERS, …, FieldEquals.of("customerId", …), PageRequest.of(p, n, newestFirst))
ProjectionIndex byCustomerNewestFirst = ProjectionIndex.forFilter(ORDERS, "customerId", newestFirst);
// findAll(ORDERS, …, PageRequest.of(p, n, newestFirst))
ProjectionIndex newestFirstIndex = ProjectionIndex.forSort(ORDERS, newestFirst);

projectionRepository.declareIndex(byCustomerNewestFirst);
projectionRepository.declareIndex(newestFirstIndex);
```

On `JdbcProjectionRepository`, `declareIndex` creates the projection's table if needed and then
the index, `CREATE INDEX IF NOT EXISTS <index name> ON <projection>_view ((data->>'customerId')
COLLATE "C", (data->>'createdAt') COLLATE "C" DESC, id COLLATE "C")` — the expressions the reads
compare, so the planner uses the index for the filter, the order and the count; the id is always
the last key. An index also serves the exactly reversed order: `(createdAt DESC, id)` serves
`[createdAt ASC, id DESC]`. Call it at
wiring, before the application serves reads. In the Spring, Quarkus and Micronaut integrations,
define each index as a `ProjectionIndex` bean: at startup, before the projection runners start and
before the first request, every one is declared on the application's `ProjectionRepository` bean —
the framework's or one the application defines itself; index beans without a repository bean, a
refused key or a failed creation fail the start. It is idempotent and safe on several replicas at
once: a valid index of that name is left alone without locking the table, and a replica that loses
the creation race finds the winner's index.

- **Name.** `<projection>_<keys>_ix_<hash>`, cut to PostgreSQL's 63-byte limit, the hash taken over
  the exact column list. `JdbcProjectionRepository.createIndexSql(index)` returns the statement
  (`System.out.println(JdbcProjectionRepository.createIndexSql(byCustomerNewestFirst))`), and it is
  logged in full at INFO when the index is created.
- **Not `CONCURRENTLY`.** The build holds a `SHARE` lock on the table: reads continue, the
  projection's writes wait until the build commits — milliseconds on a new or small table, longer
  on a large one, and the session's `statement_timeout` bounds it (a build that takes longer fails
  every start). `CREATE INDEX CONCURRENTLY` cannot run in a transaction and leaves an `INVALID`
  index behind when it fails. For a large existing table, run `createIndexSql(index)`'s statement
  with `CONCURRENTLY` inserted after `INDEX` by hand before the deploy that declares the index;
  `declareIndex` then finds it and does nothing. An `INVALID` index of that name (a failed or still
  running manual build) is not taken for the index: `declareIndex` fails, naming the `DROP INDEX`
  to run once no build is running.
- **Index short scalar fields.** A B-tree entry holds at most 2704 bytes: once an index exists, a
  save whose indexed text is longer fails, and its projection batch with it.
- **Cost.** Each index is written on every save of the projection.
- **In memory**, `InMemoryProjectionRepository.declareIndex` checks the keys and records the index
  (`declaredIndexes()`), creating nothing; a transaction-scoped repository refuses `declareIndex`.

### Delivery modes — what a projection promises

Every projection registration declares a `ProjectionDeliveryMode`: on a runner's `register(...)`,
on `ContinuousProjectionRunner.run(name, projection, mode)` and as the required `@ProjectionConfig(deliveryMode =
…)` attribute in the Spring, Quarkus and Micronaut integrations. There is no default: which value is
right depends on where the projection writes, never on which beans exist.

| mode | what the framework guarantees | what the projection promises | typical write target |
|---|---|---|---|
| `TRANSACTIONAL_LOCAL` | the batch's read-model writes and the checkpoint are all-or-nothing; a redelivered or split-brain batch is rejected before any write | writes only through the handed repository during `process` | `JdbcProjectionRepository` (`<name>_view` tables) in the framework's database |
| `AT_LEAST_ONCE_IDEMPOTENT` | the checkpoint advances only after `process` returned; a crash or a rejected checkpoint redelivers the batch from the last checkpoint; the projection is never handed a transaction-scoped repository | applying the same event twice yields the same read model | anything: another `DataSource`, JPA, Redis, memory — or the framework's own `JdbcProjectionRepository`, written autocommit through the projection's captured reference |
| `EXTERNAL_EFFECT` | as `TRANSACTIONAL_LOCAL`, for the outbox row | no external call in `process`; the receiver dedups by event id | an outbox row through the handed repository, relayed later by the application's relay |

**Choosing a mode:**

| the projection… | mode |
|---|---|
| extends `BaseProjection` over the `JdbcProjectionRepository` the app passes as the processor | `TRANSACTIONAL_LOCAL` |
| extends `BaseProjection` over any *other* repository (another database, an in-memory repository, a second `JdbcProjectionRepository` with another `ObjectMapper`) | `AT_LEAST_ONCE_IDEMPOTENT` — the runner hands it nothing; it writes to its own store; it must upsert/dedup/version-guard. It may share a runner with `TRANSACTIONAL_LOCAL` siblings. Declaring it `TRANSACTIONAL_LOCAL` is refused (identity) |
| writes to JPA, Redis, a file, or memory without `BaseProjection` | `AT_LEAST_ONCE_IDEMPOTENT` — and it must upsert/dedup/version-guard |
| exists to call an HTTP API, produce to Kafka, send an e-mail | `EXTERNAL_EFFECT` — write an outbox row through the handed repository; relay it with a relay you provide; the receiver dedups by `eventId` |
| is a lambda or a plain `implements Projection` in a test | `AT_LEAST_ONCE_IDEMPOTENT` with `nonAtomicAtLeastOnce()` |
| is `@ProjectionConfig(mode = INLINE)` | `AT_LEAST_ONCE_IDEMPOTENT` — the only legal value; INLINE has no checkpoint |
| needs unit tests of a `TRANSACTIONAL_LOCAL` path without Docker | the same projection over `InMemoryProjectionRepository`, which is also the processor (see [Testing](testing.md#unit-testing-a-transactional_local-projection-without-postgresql)) |

**Hand-built runner recipe:**

```java
// The read-model store: read models in <name>_view tables, their checkpoints in readmodel_checkpoint,
// and the JdbcProjectionRepository that commits both in one transaction, all on one DataSource.
// create(...) applies and validates the read-model schema (migrate = true, validate = true).
PostgresReadModelStore store = PostgresReadModelStore.create(
    "postgres", dataSource, JdbcProjectionRepository.createObjectMapper(cryptoEngine), true, true);
ProjectionRepository jdbcRepo = store.repository();

MultiProjectionRunner.builder()
    .eventStore(eventStore)
    .register(ProjectionName.of("orders"), new OrderProjection(jdbcRepo),
        ProjectionErrorStrategy.HALT, ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
        store.checkpointTarget())                     // readmodel_checkpoint + the JDBC processor
    .register(ProjectionName.of("audit"), auditProjection,
        ProjectionErrorStrategy.HALT, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
        offsetStore.subscriptionCheckpoint())         // offsetStore: a PostgresOffsetStore
    .build();
```

The same repository object as the projection's store and as the processor of
`store.checkpointTarget()` is what the startup check verifies; `auditProjection` is handed no
repository and writes to its own store. (`OrderProjection` extends `BaseProjection` and saves under
the name it is registered under.) Each registration reads its checkpoint from the store its
processor commits to: `store.checkpointTarget()` pairs the `JdbcProjectionRepository` with
`PostgresReadModelCheckpoints` over `readmodel_checkpoint`, and `PostgresOffsetStore#subscriptionCheckpoint()`
pairs a `PostgresOffsetStore` with the fencing `PostgresSubscriptionCheckpointProcessor` over the
event store's `subscription_checkpoint`. Never pair a `JdbcProjectionRepository` with a
`PostgresOffsetStore`: the runner would read a table the processor never writes (see
[a processor and an offset store that disagree](#a-processor-and-an-offset-store-that-disagree)).
A runner-wide `offsetStore(...)` + `atomicProcessor(...)` pair still serves registrations given no
target; set both from one pair (`store.checkpoints()` + `store.processor()`) or neither. The
projection methods of the `StreamRune` facade are deprecated: build a `MultiProjectionRunner` beside
it, as above.

**Integration recipe:** with a `DataSource`, the integrations create the default read-model store
`postgres` (a `PostgresReadModelStore` on the primary `DataSource`, which applies the read-model
series under `streamrune.read-model.schema.auto-initialize`), and the injectable
`ProjectionRepository` bean is its repository. Annotate
`@ProjectionConfig(name = "orders", deliveryMode = TRANSACTIONAL_LOCAL)` (`org.streamrune.core.ProjectionConfig`)
and construct the projection over that bean (identity survives proxies; on Quarkus a projection
that extends `BaseProjection` is `@Singleton`, because a normal-scoped bean needs a no-argument
constructor to be proxied and `BaseProjection` has none): routing sends it to the
store whose repository it writes to, and its checkpoint lives in that store's `readmodel_checkpoint`.
An `AT_LEAST_ONCE_IDEMPOTENT` projection that writes elsewhere checkpoints in the event store's
`subscription_checkpoint`. Startup refuses anything else. The routing rules, several stores in
one application and the leadership requirements are in [Read-model stores](read-model-stores.md).

#### A processor and an offset store that disagree

A processor whose checkpoint table the runner's offset store does not read — a
`JdbcProjectionRepository` (`readmodel_checkpoint`) with a `PostgresOffsetStore`
(`subscription_checkpoint`), or the two on different `DataSource`s — advances a checkpoint the
runner never reads.
The first batch commits there; the runner reads its own `OffsetStore`, still at the old checkpoint,
reads the same batch again, and the processor rejects it as an overlap before any write. The runner
tolerates one such rejection — a commit whose acknowledgement was lost is rejected when it is
retried, and the re-read that follows starts after the moved checkpoint. A second consecutive
overlap or monotonic rejection while the checkpoint the runner reads has not moved **halts the
projection**: `ContinuousProjectionRunner` ends in `ProjectionState.ERROR`, `ScheduledProjectionRunner`
puts the registration in `ERROR`, the health contributor reports the subscription `DOWN`, and
`lastError` carries a `ProjectionCheckpointDivergedException` message naming the two likely causes:

- the `AtomicBatchProcessor` and the `OffsetStore` are not over the same checkpoint table;
- two runners are registered under one projection name and commit through one processor while
  reading their checkpoint from different offset stores.

`ContinuousProjectionRunner.run()` throws that exception when the projection was catching up, and
returns when it was live.

The read model is not written twice: every rejected batch rolls back before its first write. Give
the runner a matching pair — `PostgresReadModelStore#checkpointTarget()` for a
`JdbcProjectionRepository`, `PostgresOffsetStore#subscriptionCheckpoint()` for the subscription
checkpoint — register the name once, and restart the projection; it resumes from the checkpoint.

A rejection by the **epoch fence** is a different signal and never halts: it means a newer leader
holds the lease, and the superseded runner stands by.

An at-least-once projection is never handed the checkpoint transaction: the runner passes `null` to
`process(batch, repository)` under every processor, so its writes go where it sends them. A
transaction with the checkpoint makes the *local write* exactly-once; an HTTP call, a Kafka produce
or an e-mail inside `process` is at-least-once under every mode and belongs behind an outbox.

A runner without an `AtomicBatchProcessor` does not build — `AtomicBatchProcessor.nonAtomicAtLeastOnce()`
is the named non-transactional choice for a runner of `AT_LEAST_ONCE_IDEMPOTENT` projections without
leadership. It runs `process(batch, null)` and then saves the checkpoint: two commits. When that
save fails after `process` succeeded, the runner retries the batch from the unchanged checkpoint —
with backoff, and within the same fire for `ScheduledProjectionRunner` — under every error strategy;
the range is never skipped and never dead-lettered.

**When a batch fails.** The runner's `ProjectionErrorStrategy` decides. `HALT` retries the batch
from the checkpoint and stops the runner with an error once the same batch keeps failing: after 50
failures in a row, about 45 minutes. It counts an outage of the database as well, so an outage of
that length halts the projection, its health entry reads `DOWN`, and it goes on after a restart,
with nothing lost. `DLQ` records the batch's offset range in the dead-letter store and moves the
checkpoint past it; the [replayer](advanced/retry-and-resilience.md#projection-dead-letter-replay)
applies the range later. `SKIP` moves the checkpoint past the batch and records nothing: one WARN
names the batch's first and last offset and its number of events, and
`streamrune.projections.skipped` counts it.

`SKIP` and `DLQ` first ask the runner's `ProjectionErrorClassifier`. A `TRANSIENT` failure (a
deadlock, a serialization failure, a lock timeout, an optimistic-lock conflict) is retried from the
checkpoint with capped exponential backoff, and the batch is given up only when it has failed 50
times in a row; a `POISON` failure gives it up at once. The waits add up to about 45 minutes at most
(more with a polling interval above one minute), and the projection processes nothing else
meanwhile: its lag grows, its health entry reads `DEGRADED` and every attempt counts in
`streamrune.projections.failed`.

**An outage never gives a batch up.** A `TRANSIENT` failure that says that the database or the key
store serves nobody does not count towards the 50, and the batch is retried for as long as the outage
lasts, without a limit. For the database that is:

- SQLSTATE class `08` (a refused, lost or reset connection, and the `08P01` with which PgBouncer
  reports that the server behind it is down), `28` (a refused login),
  `53` without `53200` and `53400` (no disk space, too many connections), `57` without `57014` (the
  server shuts down, recovers or ends the session), `58` (a system error) and `25006` (a primary that
  became a replica);
- a pool without a connection to give, when it says so by JDBC's type, as HikariCP does, or is
  Agroal; the timeouts of DBCP2, Tomcat JDBC and c3p0 count;
- an SQLite file or disk that cannot be used.

For the key store it is a connection that is refused, reset or times out, or an unknown host, below
the `CryptoOperationException`. **A connection of the projection's own counts:** a refused call to
another service says nothing about the next batch, so it is given up after 50 failures. A statement
or lock timeout, a deadlock, `53200` and `53400` count as well, because a projection can
cause them itself on every attempt.

A batch can also cause what looks like an outage, on every attempt: one statement that runs longer
than the driver's `socketTimeout` (`08006`) or PgBouncer's `query_timeout` (`08P01`, off by default),
or a transaction that a watchdog or a pooler ends (`57P01`, `08006`, or `08P01` from PgBouncer's
`idle_transaction_timeout`). Such a batch is retried without a limit. You recognise it by the WARN
of the retry: the same projection and SQLSTATE each time, while other projections on the same
database go on. Raise the limit above the longest statement, or give the projection a smaller
`batchSize`. To give the batch up instead, answer `POISON` for the code in a
`ProjectionErrorClassifier`, until the batch is through.

A projection that waits an outage out raises neither `streamrune.projections.skipped` nor
`streamrune.projections.dead_lettered`. Alert on a rate of `streamrune.projections.failed` that stays
above zero, and on `streamrune.subscriptions.lag`, which does not grow while nobody appends. The
attempts come up to a minute apart, 60 to 80 in an hour. When the failure comes after the effect of
an `EXTERNAL_EFFECT` projection outside the database, each attempt repeats the effect, for as long as
the outage lasts.

The count is kept in memory, so a restart, a new leader or a runner that lost its lease and got it
back starts it again, from the same checkpoint.
A classifier that throws is logged at ERROR, and the failure is treated as `POISON`. A retry runs
`process` again: under `TRANSACTIONAL_LOCAL` and `EXTERNAL_EFFECT` the failed attempt has rolled
back, and an `AT_LEAST_ONCE_IDEMPOTENT` projection applies the same events again, as after a crash.

What a skipped or dead-lettered batch leaves behind depends on the delivery mode: under
`TRANSACTIONAL_LOCAL` and `EXTERNAL_EFFECT` the failed batch's writes roll back, so the whole batch
is missing from the read model; under `AT_LEAST_ONCE_IDEMPOTENT` the writes the projection made
before it threw stand, so the batch may be **partially applied**. Prefer `DLQ` to `SKIP` for an
at-least-once projection: the entry records the range, and the replay applies all of it again, which
an idempotent projection completes.

**Which failures are retried.** The default classifier separates a failure of the database from a
row the database refuses:

- An `SQLException` whose SQLSTATE class is `22` (a value too long, out of range or malformed),
  `23` (a unique, foreign key, not-null or check constraint) or `44` (a view's `WITH CHECK OPTION`),
  or whose type is `SQLDataException` or `SQLIntegrityConstraintViolationException`, is `POISON`:
  the same row is refused again. So are `54001`, `54011` and `54023`: the statement is too complex,
  or has too many columns or arguments.
- Any other `SQLException` is `TRANSIENT`: a deadlock, a serialization failure, a lock or statement
  timeout, a lost connection, a full disk, and also a missing table or privilege, which a migration
  or a `GRANT` heals. So is one without an SQLSTATE. Two codes of class `22` are about the database
  and not the row, and are `TRANSIENT` as well: `2200H`, a sequence at its limit, and `22P07`, a
  stored composite value whose row type was altered.
- JSON that does not parse, or does not bind to its class, is `POISON`: an event the projection
  parses itself, or a stored read model it reads back. A property, a type id or an enum constant the
  class does not have is `TRANSIENT` instead, because a newer release may have written it. So is a
  Jackson exception caused by an `IOException` of the source it read from. Any other change of a
  property both releases know, such as another type, is `POISON` for the older one: deploy the
  readers of the new form before its writers.
- An optimistic-lock conflict, a key store that does not answer and an `IOException` are
  `TRANSIENT`; an event of a forgotten subject, a payload that cannot be read, a read model the
  `ObjectMapper` cannot write (`ReadModelSerializationException`) and any exception the classifier
  does not know, such as a `NullPointerException` of the projection, are `POISON`.

A failed statement on the repository a `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` projection is
handed fails the batch even when the projection catches the exception, and it is classified as if it
had propagated: the `25P02` that PostgreSQL answers afterwards is judged by the first failure of the
transaction, which the driver attaches as its cause. A `25P02` without a cause is `TRANSIENT`.

Some failures that a retry does not clear stay `TRANSIENT` and wait all of the retries out: the
`P0001` a trigger raises, for example, and the `54000` of a value too large for its index. PostgreSQL
answers `54000` also to every writing statement while it refuses new transaction ids, until an
operator has vacuumed, so it does not give a batch up at once. A violation of class `23` is `POISON`
even when a race with another writer caused it and a retry would succeed. An application that knows
better replaces the classifier, with a `ProjectionErrorClassifier` bean or `classifier(...)` on a
runner's builder, and leaves the rest to the default. This one keeps a unique violation transient:

```java
ProjectionErrorClassifier classifier =
    error -> {
      for (Throwable t = error; t != null; t = t.getCause()) {
        if (t instanceof SQLException sql && "23505".equals(sql.getSQLState())) {
          return ProjectionErrorClass.TRANSIENT;
        }
      }
      return ProjectionErrorClassifier.DEFAULT.classify(error);
    };
```

A projection that writes to a store without JDBC (`EXTERNAL_EFFECT`) needs a classifier of its own
that names its client's timeout and unavailability exceptions as `TRANSIENT`: the default knows only
JDBC, `java.io` and the framework's exceptions, and calls the others `POISON`.

**What startup refuses.** Every runner checks each registration before it reads an event — at
`build()` (`MultiProjectionRunner`, `ScheduledProjectionRunner`) or when `run()` starts
(`ContinuousProjectionRunner`, `PollingProjectionRunner`) — and throws an `IllegalArgumentException`
naming the runner, the projection, the mode, the processor and the fix when a `TRANSACTIONAL_LOCAL`
or `EXTERNAL_EFFECT` registration:

- runs under a processor whose `transactional()` is `false`, such as `nonAtomicAtLeastOnce()` —
  it cannot put the read-model write and the checkpoint in one transaction;
- does not write through the handed repository — `writesThroughRepository()` answers `false`, so its
  `process(List, ProjectionRepository)` is taken to be the inherited default, which ignores the
  repository and falls back to `process(List)`. Extend `BaseProjection`, or override the
  two-argument `process`, write through the repository it is given and override
  `writesThroughRepository()` to return `true`;
- exposes a `Projection.writeTarget()` (a `BaseProjection` returns the repository it was constructed
  with) that is not the processor's store. The two are compared through
  `ProjectionRepository.writeTargetIdentity()`, which a bean proxy forwards, so a proxied bean on
  either side still verifies. A `JdbcProjectionRepository`'s identity is its `(DataSource,
  ObjectMapper)` pair: a second repository over the same `DataSource` with another `ObjectMapper`
  (one without the crypto module, say) is a different store, because the processor's mapper would
  serialise the projection's rows.

Through the `StreamRune` facade, as with a bad name, a refusal from `run()` is logged at ERROR when
the projection's thread starts and `startProjections()` returns normally; the projection does not
run. An `AT_LEAST_ONCE_IDEMPOTENT` registration is accepted under every processor. Each executing runner
logs one INFO line per registration when it starts — `Projection '<name>' delivery mode <MODE> on
<processor> — <verdict>` — where the verdict says whether the write target was verified, only
declared (the projection exposes no `writeTarget()`), or at-least-once; for an at-least-once
projection that already writes to the processor's own store it adds that `TRANSACTIONAL_LOCAL` is
available at no cost. Independently of the modes, a runner under single-active-consumer leadership
needs a processor that fences (see
[Single-active-consumer leadership](production.md#single-active-consumer-leadership)).

### Execution modes

Every projection runs under one of three modes (`ProjectionConfig.Mode`):

| Mode | Runs on | Ordering | Recovery |
|---|---|---|---|
| `CONTINUOUS` | `MultiProjectionRunner`, polling the global stream | durable checkpoint; catches up after a crash | yes — offset replay |
| `SCHEDULED` | `ScheduledProjectionRunner`, cron-triggered drain (the cron is read in UTC) | durable checkpoint; catches up after a crash | yes — offset replay |
| `INLINE` | the command's own thread (`InlineProjectionInterceptor`), immediately after its events commit | per-aggregate only, same JVM (see below) | **none** |

**INLINE's contract, explicitly:** post-commit (events are durable before a projection ever
runs), same-JVM (no cross-process coordination), and ordered per aggregate — the command bus
holds the target aggregate's lock for the whole inline projection call, so two commands
committed against the *same* aggregate apply their inline updates in commit order. Commands on
*different* aggregates give no ordering guarantee relative to each other. There is **no recovery
path**: a throwing `process()` is logged and swallowed, and the command still reports success —
the event log, not the projection, is the source of truth. Treat INLINE as a low-latency,
best-effort head start only. An INLINE registration therefore declares
`deliveryMode = AT_LEAST_ONCE_IDEMPOTENT`; `TRANSACTIONAL_LOCAL` and `EXTERNAL_EFFECT` are refused at
discovery, because INLINE runs with no checkpoint and no transaction of its own. For a read model
that must stay correct after a transient failure — an **authoritative** read model — register the
same projection logic under CONTINUOUS or SCHEDULED, declared `TRANSACTIONAL_LOCAL` over the
`JdbcProjectionRepository`; that runner's offset replay reconciles
whatever INLINE missed (see the [dead-letter runbook](production.md#operations-runbook-projection-dead-letters),
which covers CONTINUOUS/SCHEDULED only — INLINE has nothing equivalent).

**An INLINE projection that dispatches commands** — a process manager that reacts to an event
with a follow-up command — runs inside the command bus, so it cannot have the `CommandBus` injected
when it is created (by constructor, field or setter), directly or through another bean: the bus is
built from its inline projections, and neither could be built first. Resolve the bus when the projection
dispatches, not when it is built: `ObjectProvider<CommandBus>` or a `@Lazy CommandBus` on Spring,
an `@ApplicationScoped` projection (whose client proxy creates it when it is first used) or
`Instance<CommandBus>` on Quarkus, `Provider<CommandBus>` or `BeanProvider<CommandBus>` on
Micronaut. The integrations refuse to start on an INLINE projection that needs the bus any other
way, and name it.

### Batch size and fetch size

A runner hands a projection its events in batches of at most `batchSize` (50 by default). While the
projection catches up, and on each tick of a `SCHEDULED` one, the runner reads a page of at most
`fetchSize` events (100 by default) and cuts it into batches, so a batch holds at most the smaller
of the two. Once a `CONTINUOUS` projection is live, only `batchSize` counts. An `INLINE` projection
has neither: its batch is the events of one command, and a size written for it logs one `WARN`.

With the Spring Boot, Quarkus and Micronaut integrations, set them per projection:

```java
@ProjectionConfig(name = "orders", deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
    batchSize = 200)
```

```properties
streamrune.projections.<name>.batch-size=500
streamrune.projections.<name>.fetch-size=1000
```

A property wins over the annotation, and the annotation over the default. Given a batch size alone,
the fetch size is 100 or the batch size, whichever is larger; given a fetch size alone, the batch
size is 50 or the fetch size, whichever is smaller. When both are given and the batch size is the
larger, the application does not start: no batch could reach that size during catch-up. A value below
`1` or one that is no whole number fails the start too. There is no upper limit, but a page is held
in memory.

A runner you build yourself takes `batchSize(int)` and `fetchSize(int)`, and
`MultiProjectionRunner` and `ScheduledProjectionRunner` also the sizes of one registration, as
`ProjectionOptions.DEFAULT.batching(new ProjectionBatching(200, 1000))`. A batch size above the fetch size logs one `WARN` there and runs.

**The batch is the unit of `SKIP` and `DLQ`.** An event that the strategy gives up takes its
whole batch with it, and a retry before that runs the whole batch again. With a batch size of 500,
`SKIP` leaves up to 500 events out of the read model, and `DLQ` records a range of up to 500 to
replay. A larger batch also holds the projection's checkpoint row for longer.

### Where a projection starts

A projection that has never run begins at the first event of the store. That is right for a read
model, which is built from history. It is wrong for a new projection that sends mail in a system with
years of events. With an integration, state the start in the annotation, or with the property
`streamrune.projections.<name>.start-at`, which wins:

```java
@ProjectionConfig(
    name = "order_mails",
    deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT,
    startAt = ProjectionConfig.Start.HEAD)
```

On a runner you build, state it at the registration:

```java
MultiProjectionRunner runner = MultiProjectionRunner.builder()
    .eventStore(eventStore)
    .offsetStore(offsetStore)
    .atomicProcessor(store.processor())
    .register(
        ProjectionName.of("order_mails"),
        orderMails,
        ProjectionErrorStrategy.HALT,
        ProjectionDeliveryMode.EXTERNAL_EFFECT,
        store.checkpointTarget(),
        ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD))
    .build();

runner.start();
runner.awaitBegun(ProjectionName.of("order_mails"), Duration.ofSeconds(30)).orElseThrow();
```

`ProjectionOptions` holds the settings of one projection that have a default: its start and its
sizes. `ScheduledProjectionRunner.Builder.register` takes them too.

`HEAD` applies once, to a projection that has never begun; every later start goes on from the
checkpoint. An `EXTERNAL_EFFECT` projection that states no start is refused on an event store with
history, and with an integration the application then does not start. A read model that begins at the
head lacks the events before it. A reset goes to the first event, not to the head.
[Where a saga, a subscription or a projection starts](advanced/start-positions.md) explains all of
these.

### When to rebuild

Because the source of truth is the event log, a projection can always be reconstructed.
Drop the projection table, reset the checkpoint offset to zero, and let the runner replay
all events. This makes schema migrations for read models a non-event: just rebuild.

Rewind the checkpoint with a reset — not `saveOffset`. The PostgreSQL/JDBC offset stores reject
any `saveOffset` that would move a checkpoint backward (a defense-in-depth guard against a stale
replica regressing another instance's progress; see
[Multi-replica deployment](production.md#multi-replica-deployment)), so an intentional rewind
needs `reset`'s distinct, unguarded code path instead.

Reset it where the projection keeps it. A projection committed with its read models checkpoints in
its [read-model store](read-model-stores.md)'s `readmodel_checkpoint`, in that store's database;
only an at-least-once projection that writes outside every store checkpoints in the event store's
`subscription_checkpoint`, the table the integrations' `OffsetStore` bean resets. So reset through
the runner that holds the registration, once stopped (`runner.reset(name)`), on its target
(`runner.reset(name, store.checkpointTarget())`), or through the store's checkpoints
(`store.checkpoints().reset(name)`); the runner's startup line names each projection's
`checkpoint target`, and its health entry the same `store`. See
[Offset reset / rebuild path](production.md#offset-reset--rebuild-path).

Running more than one instance of the same projection is safe: single-active-consumer
leadership (also covered in the production guide) ensures only one instance processes and
advances a given projection's offset at a time, and the others sit in standby.

---

## CQRS: Command Side vs Query Side

Command Query Responsibility Segregation (CQRS) separates the paths through which
commands are written and queries are read.

**Command path:**
`StreamRune.execute(command)` → load event history → run `Decider.decide` → append events → done.

**Query path:**
HTTP request → read from projection table → return view. The event store is never touched
by a query.

```
 Client
   │
   ├─── Command ──► StreamRune.execute() ──► EventStore (append)
   │                      │
   │                 Decider.decide()
   │
   └─── Query   ──► ProjectionRepository.findById() ──► Projection table
```

**A read model trails the write.** A command returns when its events are stored; the projection
applies them afterwards. With push delivery that usually takes well under a second, without it up to
one polling interval, and longer while the projection catches up or retries a failure. Nothing in the
framework waits until a projection has reached an offset. So a request that writes and then reads
should not depend on the read model:

- answer from what the command returned and what the request carried, or answer `202` with the id;
- let the client show its own change until the read model has it, or read again after a moment;
- check a rule in the decider, against the aggregate's state, never against a read model.

The CQRS split is optional for simple domains. If a system has very few read patterns a
single `Decider` plus an in-memory query over recent events may suffice. The separation
pays off as query patterns diversify — each projection can be optimised independently
without touching the write model.

---

## Common Misconceptions

**ES is not event-driven messaging.** Domain events in the event store are internal to the
service. Publishing events to other services — for example via Kafka — is a separate
concern handled by the Outbox pattern. The event store is a durable log, not a message
broker.

**Aggregates are not database rows.** An aggregate stream has no shared locking with any
other stream. You cannot perform a single atomic transaction that touches two different
stream IDs. Cross-aggregate coordination uses Sagas or process managers.

**Events are immutable.** If a fact was recorded incorrectly, you append a correcting
event — for example `OrderLineQuantityAdjusted` — rather than modifying the original
event. History is never rewritten.

**`decide` and `evolve` must be pure.** Any I/O in these methods — database reads,
network calls, `Instant.now()` — breaks testability and reproducibility. Timestamps and
external identifiers should be passed in through the command, not fetched inside `decide`.

---

## What Next?

| Guide | Description |
|---|---|
| [getting-started.md](getting-started.md) | Build a running application from scratch |
| [testing.md](testing.md) | Unit, integration, and fixture-based testing |
| [advanced/idempotency.md](advanced/idempotency.md) | Effectively-once command execution with an idempotency key |
| [advanced/query-cache.md](advanced/query-cache.md) | Caching read-side queries with `@Cacheable` |
| [advanced/gdpr-erasure.md](advanced/gdpr-erasure.md) | Crypto-shredding and GDPR subject erasure |
| [migrating-from-axon.md](migrating-from-axon.md) | Moving an Axon Framework application: concepts, code, event history, cutover |
| [advanced/type-names.md](advanced/type-names.md) | What is stored under an event, command or saga name, and what each component does with a name the running release cannot match |
| [../QUICKSTART.md](../QUICKSTART.md) | Five-minute copy-paste bootstrap |
| [streamrune-ecommerce-demo](https://github.com/StreamRune/streamrune-ecommerce-demo) (separate repository) | Full CQRS/ES demo with Spring, Quarkus, and Micronaut |
