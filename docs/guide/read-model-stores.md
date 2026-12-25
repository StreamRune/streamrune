# Read-model stores

A projection builds a read model: a set of rows that queries read. Where those rows live, and where
the projection records how far it has read, is decided by a **read-model store**. This guide
explains what a store is, which store each projection uses, and how to run more than one store in
an application.

Most applications never need this page: with a `DataSource`, the integrations create one store,
named after the backend (`postgres`, or `sqlite` on the [SQLite backend](sqlite.md)), and every projection that writes to it checkpoints there. Read on when a projection
writes somewhere else, when you want a read model in a second database, when startup refuses a
projection and names a store, or when a projection is too slow
([Reading and writing a batch at once](#reading-and-writing-a-batch-at-once)).

- [What a store is](#what-a-store-is)
- [The checkpoint lives with the read model](#the-checkpoint-lives-with-the-read-model)
- [The two checkpoint tables](#the-two-checkpoint-tables)
- [How a projection finds its store](#how-a-projection-finds-its-store)
- [Leadership needs a fencing store](#leadership-needs-a-fencing-store)
- [Reading and writing a batch at once](#reading-and-writing-a-batch-at-once)
- [Several stores in one application](#several-stores-in-one-application)
- [Replacing the default store](#replacing-the-default-store)
- [Without a container](#without-a-container)
- [Dead-letter replay per store](#dead-letter-replay-per-store)
- [Health](#health)
- [On SQLite](#on-sqlite)
- [What is next](#what-is-next)

## What a store is

A `ReadModelStore` (`org.streamrune.core.projection`) is one read-model backend. It bundles four
things:

| Member | What it is |
|---|---|
| `name()` | A stable, user-visible name (`"postgres"`, `"search"`) used in logs, health, errors and explicit routing. |
| `repository()` | The `ProjectionRepository` that projections routed here write to. Its `writeTargetIdentity()` identifies the store. |
| `checkpoints()` | The `OffsetStore` that holds the checkpoints of the projections routed here. |
| `processor()` | The `AtomicBatchProcessor` that commits a batch. Its capabilities decide which projections the store may take. |

`checkpointTarget()` returns the last three as a `CheckpointTarget`, the pair a runner registration
reads and commits through.

A repository's `afterCommit(action)` runs `action` once the repository's writes are visible to other
readers; a query cache evicts through it. The default runs the action at once, which is right for a
repository whose writes are visible when the write call returns. A repository bound to a
transaction runs it after the commit, and one whose writes become visible later (a search index
after its refresh) runs it then.

The PostgreSQL implementation is `PostgresReadModelStore` (`streamrune-postgres`): read models in
`<name>_view` tables, checkpoints in `readmodel_checkpoint`, and a `JdbcProjectionRepository` that
is both the repository and the processor. It has its own migration series
(`classpath:db/readmodel-migration`, history table `flyway_schema_history_readmodel`), separate from
the event store's, because a store can live on a database that has no event tables.

Its bulk methods (`findAllById`, `saveAll`, `deleteAllById`, see
[Many rows in one call](concepts.md#the-projection-interface)) save statements on the rows, not on
the encryption keys. With the PostgreSQL key store, every `@Encrypted` value a `saveAll` writes runs
a transaction of its own on the key table, and every value a `findAllById` returns reads its key,
unless the decrypt cache (`CachedCryptoEngine`) still holds the value. `save` and `findById` cost
the same per value.

```java
PostgresReadModelStore store = PostgresReadModelStore.create(
    "postgres", dataSource, JdbcProjectionRepository.createObjectMapper(cryptoEngine),
    true,   // migrate the read-model series
    true);  // validate it
```

`PostgresEventStoreFactory#createReadModelStore()` does the same on the event store's own
`DataSource`, under the same schema switch, and names the store `postgres`.

The repository creates a `<name>_view` table on first use, and only when it is missing; creating it
needs `CREATE` on the schema. A role without that privilege needs the tables ahead of time: run
`JdbcProjectionRepository.createTableSql(ProjectionName)` (and `createIndexSql` for each declared
index) with the migration role, then grant the runtime role `SELECT`, `INSERT`, `UPDATE` and `DELETE`
on them (see [Production](production.md)). The migration role also applies the read-model series
(`classpath:db/readmodel-migration`) when `streamrune.read-model.schema.auto-initialize=false`.

The SQLite implementation is `SqliteReadModelStore` (`streamrune-sqlite`), with the same parts on
one SQLite file: `<name>_view` tables, checkpoints in `readmodel_checkpoint`, and a
`SqliteProjectionRepository` that is both the repository and the processor, with its own series
(`db/sqlite-readmodel-migration`). With `streamrune.backend=sqlite` it is the default store, named
`sqlite`. See [On SQLite](#on-sqlite).

The event store itself is not a read-model store. It holds what must commit with the event log or
coordinate its consumers: events, snapshots, subscriptions, leases, sagas, the outbox, the inbox,
the dead-letter stores. There is exactly one per application.

## The checkpoint lives with the read model

A projection's checkpoint is stored in the same place as the read model it advances. That is the
rule the rest of this page follows from.

- **One transaction.** For a `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` projection the batch's
  writes and the checkpoint commit together, or not at all. That is only possible when both are in
  one database.
- **One truth.** If the read model is rebuilt, restored from a backup or dropped, its checkpoint
  goes with it, and the projection replays what the restored read model is missing. A checkpoint in
  another database would keep claiming progress over rows the restored read model does not hold.
- **A store can move.** A read model in a second database brings its own checkpoint. Nothing in the
  event store knows it exists.

The runner enforces it: for every registration, the `OffsetStore` it reads and the processor that
commits come from the same pair. Pairing a processor with an offset store over another table is
refused or halts the projection (see
[a processor and an offset store that disagree](concepts.md#a-processor-and-an-offset-store-that-disagree)).

## The two checkpoint tables

| Table | In | Holds | Written by |
|---|---|---|---|
| `readmodel_checkpoint` | the read-model schema (`db/readmodel-migration`) | checkpoints of `TRANSACTIONAL_LOCAL` and `EXTERNAL_EFFECT` projections routed to a store | `JdbcProjectionRepository`, in the batch's transaction (`PostgresReadModelCheckpoints` reads it) |
| `subscription_checkpoint` | the event-store schema (`db/streamrune-migration`) | positions of event listeners and the SSE feed, and of `AT_LEAST_ONCE_IDEMPOTENT` projections routed to no store | `PostgresOffsetStore`, and `PostgresSubscriptionCheckpointProcessor` for projections |

`PostgresSubscriptionCheckpointProcessor` is the fencing at-least-once processor: under the
checkpoint row's lock it checks the epoch, runs the projection (which writes wherever it writes),
then saves the checkpoint. It is not transactional with the projection's writes, which is what
`AT_LEAST_ONCE_IDEMPOTENT` promises. `PostgresOffsetStore#subscriptionCheckpoint()` returns it
paired with the `PostgresOffsetStore`.

A `JdbcProjectionRepository` pairs only with `PostgresReadModelCheckpoints`, never with a
`PostgresOffsetStore`.

## How a projection finds its store

Routing runs once per registration at startup. The first rule that matches wins; a registration no
rule accepts is a startup error naming the projection and the stores it could have used.

`@ProjectionConfig` is `org.streamrune.core.ProjectionConfig`; `BaseProjection`, `Projection`,
`ProjectionDeliveryMode` and `ProjectionRepository` are in `org.streamrune.core.projection`.

**1. An explicit declaration.** `@ProjectionConfig(readModelStore = "search")` names the store.
An unknown name is an error, and so is a declaration that contradicts the projection's own
`writeTarget()`.

```java
@ProjectionConfig(name = "product_search",
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
    readModelStore = "search")
public class ProductSearchProjection extends BaseProjection { /* ... */ }
```

`ReadModelStore.DEFAULT` (the text `default`) is the alias of the default store:
`@ProjectionConfig(readModelStore = ReadModelStore.DEFAULT)` routes to the default store whatever
the backend names it (`postgres` with the PostgreSQL backend, `sqlite` with the SQLite one), so the
declaration survives a switch of backend. The alias is reserved: a store whose
`name()` is `default` fails the start.

Use it when routing cannot decide alone: several transactional stores. A `writeTarget()` that no store
owns is refused in two cases: for a transactional mode (rule 3), and whenever a `readModelStore`
declaration is given. Define a `ReadModelStore` over that repository, or make the projection write
to `store.repository()`. An at-least-once projection without a declaration is accepted (rule 4).

**2. The projection's `writeTarget()` matches a store.** A `BaseProjection` exposes the repository
it was built with; the store whose `repository().writeTargetIdentity()` equals it is the store. This
is how a projection over the injected `ProjectionRepository` reaches the default store with no
annotation, and it survives bean proxies.

```java
@ProjectionConfig(name = "orders", deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class OrderProjection extends BaseProjection {
  public OrderProjection(ProjectionRepository repository) { super(repository, "orders"); }
}
```

**3. Exactly one transactional store.** A `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` projection
that exposes no `writeTarget()` and matches nothing goes to the one store whose processor is
`transactional()`. With two transactional stores, use rule 1. A `writeTarget()` that matches no store is refused:
define a `ReadModelStore` over that repository, or write through `store.repository()`.

**4. At-least-once, nothing matched.** An `AT_LEAST_ONCE_IDEMPOTENT` projection with no
`writeTarget()`, or one that belongs to no store (JPA, Redis, a file, another database you manage
yourself), checkpoints in the event store's `subscription_checkpoint`. A projection that
writes elsewhere is therefore never a startup error.

```java
// Writes to Redis through its own client; hands the runner nothing to commit with.
@ProjectionConfig(name = "recent_orders", deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
public class RecentOrdersProjection implements Projection { /* ... */ }
```

After routing, each registration is checked once more: a transactional mode needs a store whose
processor is `transactional()` and that the projection writes to, and real leadership needs a
processor that fences its checkpoint.

## Leadership needs a fencing store

With more than one replica, a lease elects one runner per projection and each acquisition carries
a strictly increasing epoch. The epoch protects the read model only if the processor that commits
the batch rejects a superseded epoch before it runs the projection, and makes the checkpoint write
conditional on it. A processor declares that with `fencesCheckpoint()`.

| Capability | Meaning |
|---|---|
| `transactional()` | The projection's writes through the handed repository and the checkpoint commit in one transaction. Required by `TRANSACTIONAL_LOCAL` and `EXTERNAL_EFFECT`. |
| `fencesCheckpoint()` | The epoch is stored durably, a stale epoch is rejected before the projection runs, and the checkpoint write is conditional on the epoch. Required by **every** registration under real leadership. |

`JdbcProjectionRepository`, `SqliteProjectionRepository` and `PostgresSubscriptionCheckpointProcessor` fence; `AtomicBatchProcessor.nonAtomicAtLeastOnce()` does not, and is legal only with
`SubscriptionLeadership.NOOP` (one instance per projection). A store whose processor cannot fence
fails startup under real leadership, and the message names the store.

The fence orders batches against the takeover; it does not wait for a batch already running. These
three hold a lock across the batch (the checkpoint row's, or SQLite's write lock), so the takeover
waits for it. A processor
that cannot hold a lock across the batch (a search index, for example) checks the epoch and then
writes: it rejects every batch that starts after the takeover and never moves the checkpoint for a
superseded epoch, but a batch that passed the check before the takeover may still land its writes.
Such a store keeps each document monotonic on its own, with a per-document version for example. A
non-transactional processor whose checkpoint write loses to a takeover after the projection ran
reports it as `ProjectionCommitFencedException` (`EPOCH_FENCE`); one whose checkpoint write fails
reports `ProjectionCheckpointSaveException`. The runner stands by on the first, and backs off and
re-reads on the second.

The lease lives in the event store whatever store a projection uses. The epoch is just a number
handed to each registration's processor, so a read-model store in a different database is fenced
exactly like a local one.

## Reading and writing a batch at once

This section is about how a projection reads and writes its rows. It applies to every store.

A projection receives its events in batches. The simple form handles one event after the other and
reads and writes the row of each:

```java
sealed interface OrderEvent extends DomainEvent {
  String orderId();
}

record OrderPlaced(String orderId) implements OrderEvent {}

record OrderConfirmed(String orderId) implements OrderEvent {}

record OrderPurged(String orderId) implements OrderEvent {}

record OrderView(String orderId, String status) {}

static class OrdersPerEvent extends BaseProjection {

  OrdersPerEvent(ProjectionRepository repository) {
    super(repository, "orders");
  }

  @Override
  public void process(List<EventEnvelope> batch) {
    for (var envelope : batch) {
      switch (envelope.event()) {
        case OrderPlaced e -> save(e.orderId(), new OrderView(e.orderId(), "PLACED"));
        case OrderConfirmed e -> {
          if (findById(e.orderId(), OrderView.class).isPresent()) {
            save(e.orderId(), new OrderView(e.orderId(), "CONFIRMED"));
          }
        }
        case OrderPurged e -> delete(e.orderId());
        default -> {}
      }
    }
  }
}
```

On a database, every `findById`, `save` and `delete` is a round trip. For most projections that is
fast enough, and this form is the one to start with. When a projection cannot keep up, or a rebuild
takes too long, write it so that each batch reads its rows once and writes them once. The same
projection with `ReadModelRows`:

```java
static class OrdersPerBatch extends BaseProjection {

  OrdersPerBatch(ProjectionRepository repository) {
    super(repository, "orders");
  }

  @Override
  public void process(List<EventEnvelope> batch) {
    // 1. Which rows does the batch touch?
    var ids = new LinkedHashSet<String>();
    for (var envelope : batch) {
      if (envelope.event() instanceof OrderEvent e) {
        ids.add(e.orderId());
      }
    }
    // 2. Read them in one call.
    ReadModelRows<OrderView> orders = loadRows(ids, OrderView.class);
    // 3. Apply the events in order, in memory.
    for (var envelope : batch) {
      switch (envelope.event()) {
        case OrderPlaced e -> orders.put(e.orderId(), new OrderView(e.orderId(), "PLACED"));
        case OrderConfirmed e -> {
          if (orders.get(e.orderId()).isPresent()) {
            orders.put(e.orderId(), new OrderView(e.orderId(), "CONFIRMED"));
          }
        }
        case OrderPurged e -> orders.remove(e.orderId());
        default -> {}
      }
    }
    // 4. Write the result: one saveAll, one deleteAllById.
    writeRows(orders);
  }
}
```

`ReadModelRows` (`org.streamrune.core.projection`) holds the rows of one batch in memory. Its
methods never call the store; the three helpers of `BaseProjection` do:

| Call | What it does |
|---|---|
| `loadRows(ids, type)` | One `findAllById`. An id without a row counts as loaded. |
| `rows.get(id)` | The row as the batch has left it so far, or empty. Throws an `IllegalStateException` for an id that was not loaded, put or removed. |
| `rows.put(id, value)` | Sets the row and marks it for saving. The id need not be loaded. `null` is refused. |
| `rows.remove(id)` | Removes the row and marks it for deletion. The id need not be loaded. |
| `loadMore(rows, ids)` | One more `findAllById`, for ids that only the first rows reveal. An id the batch already loaded, put or removed is not read again and keeps its state. |
| `writeRows(rows)` | One `saveAll` of the rows whose last operation was `put`, then one `deleteAllById` of those whose last operation was `remove`. Throws an `IllegalStateException` for rows that were written. |

`loadMore` is for ids that only a loaded row reveals, here the parents of some categories. A `null`
id is refused, so a root category, which has no parent, is left out:

```java
ReadModelRows<CategoryView> categories = loadRows(ids, CategoryView.class);
var parents = new LinkedHashSet<String>();
for (String id : ids) {
  categories.get(id).map(CategoryView::parentId).ifPresent(parents::add);
}
loadMore(categories, parents);
```

One `ReadModelRows` holds rows of one read-model type. For rows of another type, call `loadRows`
again and write each of the two with its own `writeRows`.

`ReadModelRows` is bookkeeping only. The same projection with a map and two sets:

```java
static class OrdersWithAMap extends BaseProjection {

  OrdersWithAMap(ProjectionRepository repository) {
    super(repository, "orders");
  }

  @Override
  public void process(List<EventEnvelope> batch) {
    var ids = new LinkedHashSet<String>();
    for (var envelope : batch) {
      if (envelope.event() instanceof OrderEvent e) {
        ids.add(e.orderId());
      }
    }
    Map<String, OrderView> orders = new HashMap<>(findAllById(ids, OrderView.class));
    var changed = new HashSet<String>();
    var removed = new HashSet<String>();
    for (var envelope : batch) {
      switch (envelope.event()) {
        case OrderPlaced e -> {
          orders.put(e.orderId(), new OrderView(e.orderId(), "PLACED"));
          changed.add(e.orderId());
          removed.remove(e.orderId());
        }
        case OrderConfirmed e -> {
          if (orders.containsKey(e.orderId())) {
            orders.put(e.orderId(), new OrderView(e.orderId(), "CONFIRMED"));
            changed.add(e.orderId());
          }
        }
        case OrderPurged e -> {
          orders.remove(e.orderId());
          changed.remove(e.orderId());
          removed.add(e.orderId());
        }
        default -> {}
      }
    }
    orders.keySet().retainAll(changed);
    saveAll(orders);
    deleteAllById(removed);
  }
}
```

What the three bulk calls promise, and what they cost on each store, is in
[The `Projection` interface](concepts.md#the-projection-interface).

**What to watch for**

- **Several events of one row.** The second event must see the result of the first. Read the row with
  `rows.get`: a `findById` in the loop returns the row as it was before the batch.
- **Delete and create again.** The last operation of an id decides, so a row that is removed and then
  put is saved, and one that is put and then removed is deleted.
- **One style per projection.** `writeRows` overwrites what a `save` in the same loop wrote. For the
  same reason, load an id into one `ReadModelRows` only.
- **Mutable read models.** `get` returns the object itself, not a copy. A change made to it in place
  is saved only when the object is `put` again. A test on `InMemoryProjectionRepository` does not
  catch this: it stores the object itself. Records avoid the question.
- **One `ReadModelRows` per batch.** Create it in `process` and call `writeRows` once, at the end. A
  second call throws.
- **`version` counts writes.** A row that ten events of one batch change is saved once, and its
  `version` grows by one. After a rebuild it is lower than after a row-by-row history. Do not use
  `version` as a count of events.
- **`AT_LEAST_ONCE_IDEMPOTENT`.** No transaction joins the writes and the checkpoint, so after a
  crash the whole batch is delivered again, and a crash between the two calls of `writeRows` leaves
  the saves without the deletes until then. A projection that counts or appends must recognize an
  event it has applied, as it must with `save`: store the event's `globalOffset()` in the row and
  leave out an event at or below it.
- **Dead-letter replay.** A replay hands the recorded events to `process` again, after later events
  have already changed the rows. A projection with the guard above then ignores the replayed events
  for those rows. If its rows count or sum events, they stay wrong: rebuild the read model.
- **`INLINE` projections.** Their batch is the events of one command. Stay with `findById` and
  `save`.

**Testing.** Run `process` with a batch against `InMemoryProjectionRepository` and assert the rows.
Run it once more with the same events cut into two batches: a mistake with several events of one row
shows only when the events share a batch.

**Batch size.** A batch holds at most 50 events by default. A larger one helps a projection that
uses `loadRows` and `writeRows`, and does little for one that works row by row. It also keeps the
projection's checkpoint row locked for longer. Start with 200 to 500 and measure: the projection's
lag, and how long a batch holds its transaction. With the Spring Boot, Quarkus and Micronaut
integrations, set `batchSize` in `@ProjectionConfig` or
`streamrune.projections.<name>.batch-size`; a runner you build yourself takes `batchSize(int)` and
`fetchSize(int)`, and there raise both. See
[Batch size and fetch size](concepts.md#batch-size-and-fetch-size).

**The batch is the unit of `SKIP` and `DLQ`.** An event that the strategy gives up takes its whole
batch with it: with a `batchSize` of 500, up to 500 events are missing from the read model.
Prefer `DLQ` for large batches, because it records the range for a
[replay](advanced/retry-and-resilience.md#projection-dead-letter-replay); `SKIP` records nothing. A
transient failure is retried first, and each retry runs the whole batch again.

## Several stores in one application

Every `ReadModelStore` bean you define is a routing target beside the default store (`postgres`
or `sqlite`), named by its `name()`. A second PostgreSQL database is the common case: define its `DataSource`
and a store over it, then point a projection at it with `readModelStore`.

The default store and the event store use the primary `DataSource`, so with a second one you must
declare the primary explicitly (see the Spring snippet). Two stores with the same name, or over the same repository, fail startup. Each store applies
its own read-model migration series on its own database under
`streamrune.read-model.schema.auto-initialize` (the `migrate` argument of `create`).

**Spring Boot**

```java
@Configuration
class SearchStoreConfig {

  // Boot's DataSource auto-configuration backs off once any DataSource bean exists, so declare the
  // primary one too: the event store and the default "postgres" store use it.
  @Bean
  @Primary
  @ConfigurationProperties("spring.datasource")
  DataSourceProperties primaryDataSourceProperties() { return new DataSourceProperties(); }

  // .type(HikariDataSource.class) + @ConfigurationProperties binds spring.datasource.hikari.*
  // (pool size, timeouts, connection-init-sql) onto the pool, as Boot's own auto-configuration does.
  @Bean
  @Primary
  @ConfigurationProperties("spring.datasource.hikari")
  HikariDataSource dataSource(
      @Qualifier("primaryDataSourceProperties") DataSourceProperties props) {
    return props.initializeDataSourceBuilder().type(HikariDataSource.class).build();
  }

  @Bean
  @ConfigurationProperties("search.datasource")
  DataSourceProperties searchDataSourceProperties() { return new DataSourceProperties(); }

  @Bean
  @ConfigurationProperties("search.datasource.hikari")
  HikariDataSource searchDataSource(
      @Qualifier("searchDataSourceProperties") DataSourceProperties props) {
    return props.initializeDataSourceBuilder().type(HikariDataSource.class).build();
  }

  @Bean
  ReadModelStore searchStore(@Qualifier("searchDataSource") DataSource searchDataSource,
                             Optional<CryptoEngine> cryptoEngine) {
    return PostgresReadModelStore.create("search", searchDataSource,
        JdbcProjectionRepository.createObjectMapper(cryptoEngine.orElse(null)), true, true);
  }
}

@Component
@ProjectionConfig(name = "product_search",
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, readModelStore = "search")
class ProductSearchProjection extends BaseProjection {
  ProductSearchProjection(@Qualifier("searchStore") ReadModelStore search) {
    super(search.repository(), "product_search");
  }
}
```

Without the `@Primary` pair, Boot would create no primary `DataSource`, and the event store, the
leases and the default store would bind to the search database without any error. Set
`spring.datasource.*` for the primary database and `search.datasource.*` for the second; the pool
settings stay where Boot reads them, `spring.datasource.hikari.*` and `search.datasource.hikari.*`.
Without `.type(HikariDataSource.class)` and the `@ConfigurationProperties` on the pool bean, the
rebuilt primary pool would silently drop `spring.datasource.hikari.*` — its size, its timeouts and
any `connection-init-sql`, such as a session `statement_timeout` (see the
[production guide](production.md)).

**Quarkus**

```java
@ApplicationScoped
class SearchStoreProducer {

  @Produces
  @Singleton
  @Named("search")
  ReadModelStore searchStore(@io.quarkus.agroal.DataSource("search") AgroalDataSource ds,
                             Instance<CryptoEngine> cryptoEngine) {
    return PostgresReadModelStore.create("search", ds,
        JdbcProjectionRepository.createObjectMapper(
            cryptoEngine.isResolvable() ? cryptoEngine.get() : null), true, true);
  }
}

@Singleton
@ProjectionConfig(name = "product_search",
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, readModelStore = "search")
class ProductSearchProjection extends BaseProjection {
  @Inject
  ProductSearchProjection(@Named("search") ReadModelStore search) {
    super(search.repository(), "product_search");
  }
}
```

```properties
quarkus.datasource."search".db-kind=postgresql
quarkus.datasource."search".jdbc.url=jdbc:postgresql://search-db:5432/search
quarkus.datasource."search".username=search
quarkus.datasource."search".password=${SEARCH_DB_PASSWORD}
```

The producer is `@Named("search")` so the projection can inject this store by name beside the
default one.

The projection is `@Singleton`, not `@ApplicationScoped`: Quarkus reaches a normal-scoped bean
through a client proxy, and it can only proxy a class with a no-argument constructor, which
`BaseProjection` does not have. An `@ApplicationScoped` subclass of `BaseProjection` fails the build
with "It's not possible to automatically add a synthetic no-args constructor to an unproxyable bean
class".

**Micronaut**

```java
@Factory
class SearchStoreFactory {

  @Singleton
  @Named("search")
  ReadModelStore searchStore(@Named("search") DataSource ds, Optional<CryptoEngine> cryptoEngine) {
    return PostgresReadModelStore.create("search", ds,
        JdbcProjectionRepository.createObjectMapper(cryptoEngine.orElse(null)), true, true);
  }
}

@Singleton
@ProjectionConfig(name = "product_search",
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, readModelStore = "search")
class ProductSearchProjection extends BaseProjection {
  ProductSearchProjection(@Named("search") ReadModelStore search) {
    super(search.repository(), "product_search");
  }
}
```

Declare the second pool under `datasources.search.*`. The module collects store beans with
`getBeansOfType`, so a store you register as a singleton before the context starts counts as well.

In all three, inject your own store rather than every `ReadModelStore` bean, and reach another
store's repository through `store.repository()`. The injectable `ProjectionRepository` bean stays
the repository of the store named after the backend (`postgres` or `sqlite`), so a single-store
application needs nothing else. A
`ProjectionIndex` is declared on the store of its projection; an index for a projection routed to
no store goes to the `ProjectionRepository` bean. See each integration's README for the bean names
and the exact collection rules.

## Replacing the default store

The default store is replaced by name, and only by name. Its name is the backend's, `postgres` or
`sqlite`; its
bean is the `ReadModelStore` named `streamRuneDefaultReadModelStore`, declared with that interface
type. Define a `ReadModelStore` whose `name()` is the backend's name and it takes the default's place: the default is never created, so its database is never
touched. A store with any other name is added beside the default and never removes it. This is the
way to put the `postgres` store on another database, or to give an application that uses no
database a store of its own (Quarkus always provides a `DataSource` bean, so such an application
must define its own `postgres` store).

The property that switches the default store's migration is
`streamrune.read-model.schema.auto-initialize`. Unset, it follows
`streamrune.event-store.schema.auto-initialize`. See [Configuration](configuration.md).

## Without a container

Outside an integration, hand the store to the registration yourself.

```java
PostgresReadModelStore store = eventStoreFactory.createReadModelStore();

StreamRune streamRune = StreamRune.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(typeRegistry)
    .registerProjection(ProjectionName.of("orders"), new OrderProjection(store.repository()),
        ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, store)           // a ReadModelStore
    .registerProjection(ProjectionName.of("audit"), auditProjection,
        ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
        offsetStore.subscriptionCheckpoint())                        // a CheckpointTarget
    /* runner configuration */
    .build();
```

`ProjectionRunner.run(name, projection, mode, target)` takes the same `CheckpointTarget`, and a
runner that cannot route to it refuses the registration instead of running the projection on its
own pair.

To rebuild a projection, reset it on the target it checkpoints in:

```java
runner.reset(ProjectionName.of("orders"), store.checkpointTarget());
```

`reset(name)` without a target rewinds the checkpoint the runner itself holds; `reset(name,
target)` rewinds the one in that target, whether or not this runner instance has run the
projection. `store.checkpoints().reset(name)` does the same without a runner. In a Spring, Quarkus or
Micronaut application the `OffsetStore` bean is the event store's `subscription_checkpoint`: reset
through it only a projection whose `checkpoint target` (startup INFO line) or `store` health detail
is `subscription_checkpoint`; the framework's `MultiProjectionRunner` / `ScheduledProjectionRunner`
beans, which are the running runners, reset each registration on its own target, once stopped. See
[Offset reset / rebuild path](production.md#offset-reset--rebuild-path).

## Dead-letter replay per store

A dead-lettered range has to be replayed on the processor of the store the projection commits to,
not on another store's. `ProjectionDeadLetterReplayer` takes a `Function<ProjectionName,
CheckpointTarget>` so one replayer serves projections of several stores:

```java
Map<ProjectionName, CheckpointTarget> targets = Map.of(
    ProjectionName.of("orders"), store.checkpointTarget(),
    ProjectionName.of("audit"), offsetStore.subscriptionCheckpoint()); // writes outside every store

var replayer = new ProjectionDeadLetterReplayer(eventStore, projectionDeadLetterStore, targets::get);
replayer.replay(ProjectionName.of("orders"), ordersProjection,
    ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, 100);
```

A projection the function returns `null` for is refused before any entry is read. The dead-letter
entries themselves stay in the event store whichever store the projection uses. Details are in
[Projection dead-letter replay](advanced/retry-and-resilience.md#per-store-replay).

**Build the map from the routes, not from the mode — a wrong map fails silently.** Nothing checks
the function against the runner's routing (an integration keeps the routed targets to itself), so
read each projection's target from the runner's startup INFO line (`… (checkpoint target
'<target>') …`) or its `store` health detail. The trap is an `AT_LEAST_ONCE_IDEMPOTENT`
`BaseProjection` over the injected `ProjectionRepository`: that repository is the `postgres`
store's, so rule 2 routes the projection to the `postgres` store, and it checkpoints in
`readmodel_checkpoint`, not on the subscription checkpoint. Mapped to
`offsetStore.subscriptionCheckpoint()`, its replay locks the `subscription_checkpoint` row (seeding
a stray one) while its live batches lock `readmodel_checkpoint`: replay and live batches do not
exclude each other, and a read-modify-write update can be lost — exactly what the replayer's lock
exists to prevent. Only an at-least-once projection that writes outside every store belongs on the
subscription checkpoint. A transactional projection mapped to the wrong store has its range written
into that store's database instead of its own.

## Health

The health contributor of each projection reports a `store` detail: the read-model store it is
routed to (`postgres`, `search`), or `subscription_checkpoint` when it is routed to the event
store's subscription checkpoint. Quarkus reports it as the flat key
`subscription.<name>.store`. Lag is computed against each projection's **own** checkpoint, in
`readmodel_checkpoint` or `subscription_checkpoint`, so a projection on a second database shows the
lag of that database's checkpoint. The store name also labels the processor in metrics. See
[Production](production.md#health-checks) for the details and thresholds.

## On SQLite

With `streamrune.backend=sqlite` the default store is a `SqliteReadModelStore` named `sqlite`, on the
application's SQLite file; `ReadModelStore.DEFAULT` routes to it, and a store of your own named
`sqlite` replaces it. Its queries return the rows, in the order, that PostgreSQL returns for the
same data, and it fences its checkpoint as the PostgreSQL store does, with the epoch always `0`
because SQLite has no leadership.

One thing differs: **SQLite has one write lock for the whole file**, not one per projection. A
batch or a dead-letter replay holds it from its `BEGIN IMMEDIATE` to its `COMMIT`, so a replay of
one projection waits for an open batch of any other projection on the same file, and the other way
round. It succeeds once that batch commits within the connection's `busy_timeout` and fails with
the write-lock message otherwise, so `busy_timeout` must exceed the longest batch or replay the
file runs. A read does not wait, except the first read of a read model whose table does not exist
yet, which creates it.

A read-model store on a second SQLite file opens its own `SqliteDatabase` handle on that file, which
takes that file's instance guard, and is built with `SqliteReadModelStore.create(name, database,
mapper, migrate, validate)`; the [SQLite guide](sqlite.md#plain-java) shows it. Everything else
SQLite does differently is in that guide.

## What is next

The store interface is the seam for more backends. An Elasticsearch read-model store and an evitaDB
one are planned; they would be non-transactional stores that fence their checkpoint. Neither is
shipped, and this page will describe each when it is.
