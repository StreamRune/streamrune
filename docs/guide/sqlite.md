# SQLite backend

StreamRune runs on one SQLite database file as well as on PostgreSQL. The programming model is the
same: aggregates and deciders, the command inbox, projections and read models, sagas, the outbox,
the dead-letter queues, audit and GDPR crypto-shredding. Application code switches with one
property, `streamrune.backend=sqlite`, and a `DataSource` on a SQLite file.

This page says when SQLite fits, how to configure it on Spring Boot, Quarkus, Micronaut and plain
Java, and every place where it behaves differently from PostgreSQL.

- [When to choose SQLite](#when-to-choose-sqlite)
- [Modules](#modules)
- [Connection settings](#connection-settings)
- [One instance per database file](#one-instance-per-database-file)
- [Application transactions are never joined](#application-transactions-are-never-joined)
- [What differs from PostgreSQL](#what-differs-from-postgresql)
- [Crypto and GDPR erasure](#crypto-and-gdpr-erasure)
- [Startup and shutdown](#startup-and-shutdown)
- [Plain Java](#plain-java)
- [Backup and restore](#backup-and-restore)
- [Native access and native image](#native-access-and-native-image)
- [Performance](#performance)
- [Operations](#operations)

## When to choose SQLite

Choose SQLite for a service that runs as **one instance**, in one process, with no database server
to run. Everything StreamRune stores lives in one file next to the application. On a developer's
machine, in a container whose virtual disk acknowledged a flush in 0.1 to 0.3 ms, one file took
about 2 000 appends a second with the command inbox, the outbox and the event audit on, and several
thousand with them off. Those figures hold for a disk that flushes that fast and are an upper bound
on any slower one: every commit waits for one flush, so a disk whose flush takes 2 ms allows at most
about 500 commits a second, and a Mac with `fullfsync` on, which makes the drive write its cache
out, allowed about 180 (see [Performance](#performance)). Appends queue behind one write lock, so
more threads do not add to that. Measure on your own disk.

Choose PostgreSQL when the service runs as more than one instance or must stay available when one
fails (SQLite has no subscription leadership and refuses a second process on the file), when other
processes or hosts reach the database over the network (a network file system included), when
writes must not queue behind each other, or when the data grows large: the file lives on one disk,
and with a million events in it the appends measured above, with the same fast flush, fell from
about 2 000 to about 1 400 a second.

SQLite is not a test substitute for the in-memory stores of `streamrune-test`: use those in unit
tests.

## Modules

| Module (`org.streamrune:`) | What it holds |
|---|---|
| `streamrune-sqlite` | `SqliteBackend`, the `SqliteDatabase` handle with its instance guard, the three schema series, and every store: event store and snapshots, offsets, sagas and saga dead letters, outbox, command inbox, dead-letter queues, audit stores and queries, `SqliteReadModelStore`. It brings the `org.xerial:sqlite-jdbc` driver, which bundles the SQLite library. |
| `streamrune-sqlite-crypto` | `SqliteCryptoBackend`, `SqliteCryptoEngine` (keys in the SQLite file), `SqliteForgottenSubjectStore` and the in-process forget signal. Needed only with a crypto engine. |

The integrations do not depend on either module: an application that selects SQLite adds them.

```kotlin
dependencies {
    implementation("org.streamrune:streamrune-sqlite:1.1.0")
    implementation("org.streamrune:streamrune-sqlite-crypto:1.1.0") // with a crypto engine
    implementation("com.zaxxer:HikariCP:6.2.1")                      // when nothing else brings a pool
}
```

`streamrune.backend=sqlite` without `streamrune-sqlite` on the class path fails the start naming the
module; with a crypto engine enabled and no `streamrune-sqlite-crypto`, the start fails naming that
module.

The SQLite library must be 3.45.0 or newer; the driver StreamRune is built with bundles 3.54.1.
`SqliteDatabase` reads the version at startup and refuses an older library.

## Connection settings

The application owns the connection pool, as on PostgreSQL. Its connections must carry six
settings, which `SqliteDatabase` reads back from a borrowed connection at startup; a wrong value
fails the start with a message that names the setting, its value and the value required:

| Setting | Required value | Why |
|---|---|---|
| `journal_mode` | `WAL` | Readers run while the one writer writes. |
| `synchronous` | `FULL` (`EXTRA` is accepted too) | A committed append survives a power loss. |
| `foreign_keys` | `true` | Required on every connection of the file, so a foreign key of an application's own tables is enforced; the framework's schemas declare none. |
| `busy_timeout` | above 0; 5000 ms is the documented value | How long a writer waits for the write lock before it fails. |
| `transaction_mode` | `IMMEDIATE` | A transaction the application starts on the same `DataSource` takes the write lock up front instead of failing on a read-to-write upgrade. |
| `secure_delete` | `ON` (`secure_delete=true` in the URL; `FAST` is refused) | SQLite overwrites with zeros what it deletes and the pages a delete frees, so an erased subject's key or a purged read-model row does not stay in its page (see [Backup and restore](#backup-and-restore) for what can remain). The key erasure reads it back on its own connection too. Its cost, measured: none for appends, +1.9 % written bytes for batched deletes, +36 % for updates of 10 KB rows (whose freed overflow pages are zeroed); wall time within noise. |

The pool must hand out connections in **autocommit mode** (HikariCP's default, `autoCommit=true`).
With `transaction_mode=IMMEDIATE` the driver begins a write transaction as soon as a connection
leaves autocommit, so a pool of `autoCommit=false` connections would hold the write lock with every
idle connection; `SqliteDatabase` refuses such a pool at startup. StreamRune's own stores run each
write transaction with explicit `BEGIN IMMEDIATE`, `COMMIT` and `ROLLBACK` statements on an
autocommit connection, and never change the connection's autocommit flag.

The pool must allow **one connection per open `SqliteDatabase` handle, plus at least one for the
reads**: two for the usual single handle. The Spring, Quarkus and Micronaut integrations refuse a
pool whose maximum is below two at startup (see [Pool size](#pool-size)). A handle borrows one
connection from the pool on its first store write and holds it until the handle is closed: every
store write of the handle runs on that connection, one write of the file at a time, and reads
borrow the pool's other connections. On a pool with no connection left beside the held ones, every
read fails with the pool's timeout exception. The SQLite crypto products
(`SqliteCryptoBackend`) write on the same connection when they are built on the same `DataSource`.
Between writes the connection idles in autocommit and holds no lock.

How pools treat a connection held for the handle's lifetime:

- HikariCP: `leakDetectionThreshold`, when it is set, reports the connection once as a possible leak
  after the threshold; the report is expected and needs no action. `maxLifetime` does not retire a
  connection that is in use, and a connection to a local SQLite file does not go stale.
- Agroal (Quarkus): its leak detection reports the connection on every run of its leak check, and
  its extended leak report keeps one entry per call on the connection until it is returned, so leave
  the extended report off.
- A pool that reclaims "abandoned" connections (Tomcat JDBC `removeAbandoned`, DBCP2
  `removeAbandonedOnBorrow`/`OnMaintenance`) closes the held connection after its timeout; the
  handle replaces it on the next write. Set the timeout above the application's lifetime or turn the
  reclaim off.

Also refused at startup:

- an in-memory or temporary database (`jdbc:sqlite::memory:`, `mode=memory`, an empty file name):
  each pooled connection would get a private database, and nothing would survive a restart;
- a connection with other databases attached (`ATTACH DATABASE`, for example in the pool's
  connection initialization SQL): their files would be written outside the instance guard;
- a database file whose text encoding is not UTF-8. The encoding is fixed when the file is created,
  and UTF-8 is SQLite's default, so this only concerns a file created elsewhere with UTF-16.

The settings go into the JDBC URL as parameters. Every example below uses this URL, with the
database file at `/var/lib/app/app.db`:

```
jdbc:sqlite:file:/var/lib/app/app.db?journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000&transaction_mode=IMMEDIATE&secure_delete=true
```

**macOS and power loss.** `synchronous=FULL` makes SQLite sync the WAL on each commit. On macOS that
sync hands the data to the drive but does not make the drive write its cache out, unless SQLite's
`fullfsync` pragma is on, and it is off by default. After a power loss the most recent commits can
then be missing, and a drive that wrote a checkpoint's pages out of order can leave the file damaged
(SQLite's documentation: [How to corrupt](https://www.sqlite.org/howtocorrupt.html)); a crash of the
process alone loses nothing. Where that matters, let the pool run `PRAGMA fullfsync = ON` on each
new connection, for example HikariCP's `connectionInitSql` (`spring.datasource.hikari.connection-init-sql`);
it covers checkpoints too. Neither a `fullfsync` parameter in the JDBC URL nor the driver's own
`fullsync` property does anything: the driver ignores both without a message. The flush is the
price: on a developer's Mac a single writer went from thousands of transactions per second to about
180, and SQLite's own documentation calls the pragma's use not recommended for that reason
([Atomic Commit](https://www.sqlite.org/atomiccommit.html), section 9.2). SQLite uses the pragma on
macOS only ([PRAGMA fullfsync](https://www.sqlite.org/pragma.html#pragma_fullfsync)),
so it changes nothing on Linux.

The directory of the database file must be writable: SQLite creates its `-wal` and `-shm` files
there, and StreamRune its lock file.

### Spring Boot

Spring Boot's HikariCP pool, from `spring-boot-starter-jdbc`:

```properties
spring.datasource.url=jdbc:sqlite:file:/var/lib/app/app.db?journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000&transaction_mode=IMMEDIATE&secure_delete=true
spring.datasource.driver-class-name=org.sqlite.JDBC
# autoCommit=true is HikariCP's default; leave it so
spring.datasource.hikari.auto-commit=true

streamrune.backend=sqlite
```

The integrations reference the PostgreSQL backend directly, so `streamrune-postgres` stays on the
class path (the starter `streamrune-spring-boot-starter` brings it); add `streamrune-sqlite` beside
it. `streamrune.backend` decides which backend opens the stores, never the class path.

### Quarkus

Produce the HikariCP pool as the application's `DataSource` bean, with no `quarkus.datasource`
configured: a produced `DataSource` bean, as the framework's Quarkus tests use (they produce a plain
`SQLiteDataSource`). An Agroal datasource on the SQLite driver is not tested.

```java
@ApplicationScoped
public class SqliteDataSourceProducer {

  @Produces
  @Singleton
  DataSource dataSource() {
    HikariConfig config = new HikariConfig();
    config.setDriverClassName("org.sqlite.JDBC");
    config.setJdbcUrl(
        "jdbc:sqlite:file:/var/lib/app/app.db?journal_mode=WAL&synchronous=FULL"
            + "&foreign_keys=true&busy_timeout=5000&transaction_mode=IMMEDIATE&secure_delete=true");
    return new HikariDataSource(config);
  }

  void close(@Disposes DataSource dataSource) {
    ((HikariDataSource) dataSource).close();
  }
}
```

```properties
streamrune.backend=sqlite
```

The pool names its driver class, as the Spring Boot and Micronaut settings do. A Quarkus native
image is built without GraalVM's service-loader feature, so the driver is not discovered for it;
HikariCP creates a named driver by its class name, through the constructor the Quarkus integration
registers for the native image. No Agroal is needed: the integration reads an Agroal pool's size
only when the application's `DataSource` is one, and a native image without Agroal leaves that
code out.

### Micronaut

Micronaut's HikariCP pool, from `io.micronaut.sql:micronaut-jdbc-hikari`:

```yaml
datasources:
  default:
    url: "jdbc:sqlite:file:/var/lib/app/app.db?journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000&transaction_mode=IMMEDIATE&secure_delete=true"
    driver-class-name: org.sqlite.JDBC

streamrune:
  backend: sqlite
```

### Plain Java: the connection pool

```java
HikariConfig config = new HikariConfig();
config.setDriverClassName("org.sqlite.JDBC");
config.setJdbcUrl(
    "jdbc:sqlite:file:/var/lib/app/app.db?journal_mode=WAL&synchronous=FULL"
        + "&foreign_keys=true&busy_timeout=5000&transaction_mode=IMMEDIATE&secure_delete=true");
HikariDataSource pool = new HikariDataSource(config);
```

The rest of the wiring is under [Plain Java](#plain-java).

### Pool size

Reads run concurrently in WAL mode on the pool's connections. Store writes run one at a time on the
handle's write connection, and a store writer that waits for another holds no connection of the
pool. So a read never waits for a connection because writers queue, and a store write never waits
for a connection a read holds. A large pool buys nothing for the writes; it serves the reads.
HikariCP's default of 10 connections is a sound start, and two is the least that works: the stores
pass their contract suites on a pool of two connections.

The Spring, Quarkus and Micronaut integrations refuse to start on `streamrune.backend=sqlite` when
the pool's maximum size is below two, before the store bundle opens. With a crypto engine on SQLite
the engine checks the database first, on a connection it returns, so the pool has started by then;
the refusal holds no connection and no instance guard. The message names where to raise the
maximum; for the framework's default datasource that is:

| Integration | Pool | Setting (default datasource) |
|---|---|---|
| Spring Boot | HikariCP | `spring.datasource.hikari.maximum-pool-size` |
| Micronaut | HikariCP | `datasources.default.maximum-pool-size` |
| Quarkus | Agroal | `quarkus.datasource.jdbc.max-size` |
| Quarkus | HikariCP the application produces | `maximumPoolSize` of that pool |

They read the maximum from a HikariCP pool (or a `DataSource` that unwraps to one) and, on Quarkus,
from an Agroal pool. Any other `DataSource`, a plain `SQLiteDataSource` among them, is not checked:
the start goes on and logs one INFO line that names its class and the minimum of two.

The write connection is borrowed by the first store write, and again by the first write after the
handle returned a broken one (see [Operations](#operations)). That borrow waits for a free connection
at most HikariCP's `connectionTimeout`, and the store writers queued behind it spend their own
`busy_timeout` meanwhile. Any other caller of the pool waits for a free connection as usual, and
fails with the pool's exception after `connectionTimeout`.

A `SagaRunner` steps the sagas of a page in parallel (`streamrune.saga.parallelism`, 4 by default;
see [Saga parallelism](advanced/saga.md#saga-parallelism)). On SQLite the steps read and decide at
the same time and their writes queue for the write lock, first come first served. A step's read
holds one connection of the pool while it runs; its writes hold none while they wait for the write
lock, so a page runs to its end on a pool of any size StreamRune supports. The startup check of the
integrations counts as on PostgreSQL: one connection per step in flight, and a WARN when the saga
runners can hold more than half the pool. The default in-process aggregate lock holds no
connection, so the refusal for locks that can take the whole pool does not arise.

## One instance per database file

A SQLite database serves **exactly one application instance**. A second instance on the same file
would apply projections twice and deliver outbox entries twice, so StreamRune prevents it with an
**instance guard**: an exclusive operating-system lock on a side file, `<database-file>.lock` (for
`/var/lib/app/app.db`, `/var/lib/app/app.db.lock`).

- The guard is taken when the backend's stores are opened, at startup, and held until they are
  closed at shutdown. A second process that opens the same file fails at once with
  `SqliteGuardException`, whose message says the database is in use by another process.
- Inside one JVM every handle on the file shares the one lock, so the backend's stores, the crypto
  engine and a read-model store on the same file all work under it.
- The operating system releases the lock when the process ends, so a crashed instance never blocks
  its restart.
- On Linux and macOS the lock is a `flock(2)`, taken through the Java Foreign Function and Memory
  API, so other code that opens and closes the lock file does not release it. On Windows it is an
  exclusive `FileChannel` lock. Any other operating system is refused with a message naming it. The
  project's tests run on Linux and macOS; Windows is not covered by them.
- StreamRune never deletes the lock file; a restart finds it and locks it again.

The guard identifies the database by the path it is opened under, so it cannot see through these
setups, which therefore must not be used:

- **Deleting or replacing the lock file while an instance runs.** A second instance would lock a
  new file of that name. The running JVM refuses to open the database again once it notices, and
  asks for every instance to be stopped and one restarted.
- **Renaming or moving the database file while an instance runs.** The running instance keeps
  writing the file under its new name, while a second instance opened under the new name takes the
  lock file of the new name: two holders on one database.
- **Hard links.** A second name of the database file would get a lock file of its own. A database
  file with more than one link is refused on Linux and macOS.
- **Mounting the database file on its own** into two containers (a single-file bind mount). Each
  container creates its own lock file next to its mount point. Mount the directory that holds the
  database instead. This cannot be detected.
- **Attached databases.** Refused at startup (see above); open each database file as its own
  `SqliteDatabase` instead.
- **A network file system** (NFS, SMB/CIFS). Operating-system locks there are unreliable, as SQLite
  itself documents, and so are SQLite's own locks: keep the database on a local disk.

A rolling deployment that starts the new instance while the old one still holds the file fails the
new instance's start. Stop the old instance first (on Kubernetes, `strategy: Recreate`).

## Application transactions are never joined

**Do not call StreamRune inside a transaction your application or framework holds on the same
SQLite file.** StreamRune's stores never join an application's transaction: each runs its own
`BEGIN IMMEDIATE` ... `COMMIT` on the handle's write connection.

SQLite has one write lock per file, and with `transaction_mode=IMMEDIATE` a framework transaction
takes it when it begins, before it writes anything, even one that only reads: a Spring
`@Transactional` method on the same `DataSource`, a JPA or Hibernate transaction, a Quarkus or
Micronaut `@Transactional` method. While it is open:

- a store write waits `busy_timeout` and then fails, storing nothing; the
  event store's message says that an application transaction on the same file is the likely cause;
- the SQLite crypto engine cannot mint a key, with the same wait and failure;
- a `DataSource` proxy that hands out the transaction's own connection (Spring's
  `TransactionAwareDataSourceProxy`, a JTA-enlisting pool) gives a store write that borrows (the
  handle's first write, the write after a broken connection was replaced, a write on a closed or
  released handle) a connection in manual-commit mode, which the store refuses at once, naming that
  cause. A write on the connection the handle already holds, borrowed outside any transaction,
  does not see the application's transaction. It waits for the write lock that transaction holds
  and fails after `busy_timeout`, as above. A pool that refuses a connection not enlisted in the
  active transaction (Agroal with a transaction manager) fails the write with a storage failure. A
  transaction that has not taken the file's write lock yet lets the write commit on its own,
  outside it. None of these is safe, which is why the stores are called outside such
  transactions.

So keep StreamRune calls outside such transactions: write the application's own tables in short
transactions of their own, before or after the command, or keep the application's tables in another
database. A store or the command bus called outside every transaction works as on PostgreSQL.

## What differs from PostgreSQL

### One write lock for the whole file

SQLite allows one writer at a time per database file. Every StreamRune write transaction holds the
write lock from its `BEGIN IMMEDIATE` to its `COMMIT`, so writes of every kind (appends, saga steps,
outbox claims, projection batches, retention sweeps) run one after another. A writer waits for the
lock at most the connection's `busy_timeout` for the file's queue and, while a writer outside the
stores (an application transaction, a migration) holds SQLite's lock, up to `busy_timeout` again
inside the driver, then fails with a `StoreBusyException` (an
`EventStoreException`, caused by SQLite's `SQLITE_BUSY`) saying the write lock was not granted.

The stores' writers of one process queue for the lock in arrival order, and they wait in Java, not
inside the driver, holding no connection of the pool: a waiting writer on a virtual thread parks
and frees its carrier, and the writer at the head of the queue writes on the handle's write
connection. So on a machine
with one or two processors a transaction that is itself waiting for something (a projection updater
making a blocking call) is not starved by the writers behind it. A writer outside the stores, an
application transaction or a schema migration, holds SQLite's lock without joining that queue; the
store writer at the head of the queue then waits for it inside the driver, as any SQLite writer
does.

A read does not wait: in WAL mode it sees the last committed state. The one read that does is the
first read of a projection whose read-model table does not exist yet: it creates the table, which is
a write. A table that exists is found without the lock, so after a restart the first read of each
projection's read model does not wait either.

The consequences:

- **Size `busy_timeout` above the longest write transaction the file runs.** The longest are
  usually projection batches and dead-letter replays, which hold the lock while the projection's
  updater runs. A `saveAll` or `deleteAllById` of many rows outside a batch is one write transaction
  too: it serialises the read models before it takes the lock and holds it for all its rows. A
  caller that must let other writers in between splits its rows over several calls.
- **A replay waits behind an open batch of any projection.** On PostgreSQL a projection's batch and
  replay take a lock on that projection's checkpoint row only; on SQLite a dead-letter replay of one
  projection waits for an open batch of any other projection, and the other way round. It succeeds
  once the batch commits within `busy_timeout`, and fails with the write-lock message otherwise.
- **An updater writes through the repository it is handed, or through the store's own repository.**
  A call the updater makes on the `ProjectionRepository` of a SQLite store of the same file (the
  injected one, for example), on the updater's own thread, joins the batch's transaction: it runs
  on the batch's connection, sees the batch's uncommitted writes, and commits or rolls back with
  the checkpoint; a statement that fails there aborts the batch. So a lookup of another
  projection's read model from an updater works, and an `AT_LEAST_ONCE_IDEMPOTENT` projection
  routed to a SQLite store, which the runner hands no repository, is applied in one transaction
  with its checkpoint, a stronger promise than the mode makes on PostgreSQL. Everything else does
  not join: a write through the event store or any other store of the same file, made on the
  updater's own thread, cannot run before the batch ends, so it is refused at once with an
  `IllegalStateException` that says the thread's own batch holds the write lock: a misuse no retry
  heals; made on a thread the updater started, it waits for the batch and fails after
  `busy_timeout`.
- **A write-lock timeout inside a batch is a failed batch, and the projection's error strategy
  decides what follows.** A batch that does not get the write lock within `busy_timeout`, or whose
  updater makes a write that does not, fails like any other batch. `HALT` retries it from the
  checkpoint with backoff and stops the runner once it has failed a bounded number of times in a
  row. `SKIP` and `DLQ` treat it as transient: they retry from the checkpoint with backoff and give
  the batch up only when the retries are used up. (A full disk or a file that cannot be opened or
  read is an outage, which they wait out.) `DLQ` then dead-letters the range, and
  `ProjectionDeadLetterReplayer` applies it later; `SKIP` logs one WARN and records nothing, so the
  batch's events are missing from the read model. Do not use `SKIP` for a projection whose read
  model must be complete; use `DLQ` or `HALT`.
- **A row SQLite refuses is not transient, when the write goes through the repository.** The driver
  reports no SQLSTATE, so the repository passes a violated constraint (a trigger's `RAISE` included)
  on as an `SQLIntegrityConstraintViolationException` and a value too big or of the wrong type as an
  `SQLDataException`, with the driver's exception as the cause: the default
  `ProjectionErrorClassifier` calls both `POISON`, as on PostgreSQL (see
  [Delivery modes](concepts.md#delivery-modes--what-a-projection-promises)). A document the
  repository refuses before the write is an `SQLDataException` too. A constraint that SQLite checks
  at commit (a `DEFERRABLE INITIALLY DEFERRED` foreign key) is reported by the commit and stays
  `TRANSIENT`. SQL that a projection
  runs on a connection of its own fails with the driver's exception, which the default takes for
  transient whatever it says. A classifier that reads the result code tells them apart:

  ```java
  ProjectionErrorClassifier classifier =
      error -> {
        for (Throwable t = error; t != null; t = t.getCause()) {
          if (t instanceof SQLException sql
              && sql.getSQLState() == null
              && sql.getErrorCode() == 19) { // SQLITE_CONSTRAINT
            return ProjectionErrorClass.POISON;
          }
        }
        return ProjectionErrorClassifier.DEFAULT.classify(error);
      };
  ```
- **Global offsets stay gap-free and appear in commit order**, as on PostgreSQL: the event store
  keeps a one-row counter that each append advances inside its own transaction.
- **Saga fencing uses the write lock.** The forward fence reads the saga row inside the append's own
  write transaction, so the write lock is the fence; there is no separate lock as on PostgreSQL.
- **A forget's `-wal` truncation holds the lock briefly.** With the SQLite key store, the last step
  of a forget truncates the `-wal` file (see
  [What an erasure leaves behind](advanced/gdpr-erasure.md#what-an-erasure-leaves-behind)): it waits
  about 200 ms for readers and holds the write lock for that wait plus the checkpoint's copy, so the
  other writers wait that long. When readers keep the file, it gives up with a WARN.

### No subscription leadership

SQLite serves one process, so it needs no lease. `streamrune.subscription.single-active-consumer.enabled`
means `false` on SQLite when it is not set, and an explicit `true` fails the start with a message
saying SQLite is single-instance. Without an integration, `BackendStores.leadership(ttl)` returns
`SubscriptionLeadership.NOOP`. The saga forward fence's `auto` setting
(`streamrune.saga.forward-fence`) follows the leadership switch, so it is off on SQLite unless set
to `on`; `on` works on SQLite.

### Polling, woken by each append

Projections and sagas read new events by polling (`PollingEventSubscription`), and the SSE feed
polls the global stream. SQLite has no `LISTEN`/`NOTIFY`, and needs none: every append to the file
is made in this process, so the event store itself wakes the subscriptions. After its commit, and
after it released the write lock, an append signals the file's `AppendSignal`
(`BackendStores.appendSignal()`), and an idle subscription polls at once instead of at the end of
its interval. New events reach a projection within a few milliseconds (see
[Performance](#performance)).

- The appending thread only wakes the waiting poll threads: it runs no listener and no read. A
  thread it cannot wake (an exception, or no memory) is logged and reads at its interval; the
  append, already committed, does not fail for it.
- The interval (`streamrune.polling-interval` and its jitter, `streamrune.sse.polling-interval`)
  stays as the safety net. A signal carries no events: a woken subscription reads the global stream
  from its own position, so a lost signal costs at most one interval, and a start of the process
  reads whatever was stored before it.
- A subscription that has caught up polls at most once every 10 ms, however many appends are
  signalled, so a steady stream of appends is read in batches instead of in one checkpoint write per
  event. A subscription that is behind reads page after page, without that pause.
- A signal ends the idle wait only. It does not shorten the backoff after a failed poll, and it does
  not start a paused or closed subscription; a resumed one reads first.
- The integrations wire it for the projections, the saga subscriptions and the SSE feed. They expose
  it as an `AppendSignal` bean; an application bean that is `AppendSignal.NOOP` leaves the
  subscriptions to their interval, which costs fewer projection commits on a disk with a slow flush
  (see [Performance](#performance)). A saga subscription built with `.sagaRunner(runner)` takes the
  signal through its runner. Give it to any other subscription the application builds:
  `.appendSignal(signal)`.
- Every handle on one database file in the process shares one signal while one of them is open.
  Once the last one closes, a handle opened later gets a new signal: an event store kept from the
  closed handles signals the old one, which the subscriptions built on the new handle do not wait
  on, so they read its appends at their interval.
- The outbox relay is woken the same way: see [The outbox relay](#the-outbox-relay).
- `StreamEventSubscription` (one stream) polls on its interval alone.

#### The outbox relay

The integrations hand the same signal to the outbox relay they build
(`OutboxPoller.Builder.appendSignal`). A relay that delivered everything it could claim starts its
next cycle when an append is signalled, at least 10 ms after the last one, instead of at the end of
`streamrune.outbox.flush-interval`, which stays as the safety net: an entry that no signal
announced, written with `OutboxStore.save` or returned to `PENDING` by a replay, waits for it.

- A signal ends the idle wait only. It never shortens the backoff after a failed cycle, nor an
  entry's retry delay (`next_retry_at`): a woken claim takes only what is due.
- After a cycle that ended on a failure (a transport failure, an in-flight or interrupted hand-off, a
  publish cut short by its deadline, a batch that delivered nothing, a retry due at once, a batch
  whose publish or outcome threw) the relay waits whole intervals until a cycle delivers again, so
  appends never drive it against a failing broker. A claim that failed is the store's failure, not
  the broker's: after its backoff, the first cycle that finds nothing to claim lets appends wake the
  relay again.
- The pause after a cycle that used its drain budget of ten intervals is not shortened either.
- The relay samples its gauges at most once per interval while appends keep waking it.

### No statement timeout

SQLite has no statement timeout: the driver's query timeout only shortens `busy_timeout` for a while
and does not stop a statement that is computing. `streamrune.event-store.statement-timeout` is
ignored on SQLite, and when it is set the integrations log one WARN at startup saying so and asking
to remove the property. Waiting for the write lock stays bounded by `busy_timeout`.

`streamrune.event-store.max-concurrent-appends` is ignored too: SQLite runs one
write at a time, so there is no number of appends in flight to cap. When it is set, the integrations
log one WARN at startup and ask to remove the property.

`streamrune.event-store.append-mode=group-commit` fails the start: SQLite has one writer, and
[group commit](production.md#group-commit-opt-in) needs a PostgreSQL event store. `single-flight`,
the default, is accepted. Without an integration, the event store factory of `SqliteBackend`
refuses `AppendMode.GROUP_COMMIT` with a `BackendOptionException` whose option is `appendMode`.

### No in-memory databases

In-memory and temporary databases are refused at startup (see
[Connection settings](#connection-settings)).

### Read models: PostgreSQL's query results, PostgreSQL's limits

The SQLite read-model store returns the rows, in the order, that PostgreSQL returns for the same
data: filters and sorting compare a field's JSON value as text, as PostgreSQL's `data->>'field'`
does, ids compare byte-wise as PostgreSQL's `COLLATE "C"` does, and declared indexes are expression
indexes on exactly that text. The one exception is an object or array field, whose text is compact
JSON on SQLite and PostgreSQL's `jsonb` layout there.

A read model's JSON is stored as PostgreSQL's `jsonb` stores it: numbers in plain decimal notation
with their scale (`19.90` stays `19.90`, `1.0E-4` reads back as `0.00010`), and of two equal keys
the last one kept. What `jsonb` refuses is refused before anything is written:

- text that is not JSON;
- a string or a key holding U+0000;
- [half of a surrogate pair](#half-of-a-surrogate-pair-in-stored-json) written as an escape;
- a number whose written exponent is beyond ±1073741823 (even a zero);
- a number with more than 131072 digits before the decimal point or 16383 after it.

One limit is SQLite's own: its JSON functions nest at most **1000 levels** deep, so a deeper
document is refused too. Inside a projection batch each of these refusals aborts the batch, as the
failed insert does on PostgreSQL.

The event store refuses the same strings and numbers at the append, as it does on PostgreSQL (see
[Getting started](getting-started.md#text-and-numbers-the-event-store-refuses)), although a SQLite
text column could hold them: an event in the log can be copied whole into a read model, and a
projection never meets a client's U+0000 or `1e200000` there.

### Half of a surrogate pair in stored JSON

PostgreSQL's `jsonb` refuses JSON that holds half of a surrogate pair as an escape (`"x\ud83d"`
without the other half). The SQLite stores refuse it too, although a text column could hold it: an
id that holds such a half is refused when it is read back. Only a serializer of the application's
that writes raw JSON, or an `ObjectMapper` that escapes non-ASCII text (`ESCAPE_NON_ASCII`), writes
it. The framework's mappers write the character, which is stored as `?`
([Getting started](getting-started.md#text-and-numbers-the-event-store-refuses)).

| Written | What happens |
|---|---|
| an event, a snapshot, an outbox entry | `UnstorableValueException`, nothing is stored |
| saga state | `SagaStateSerializationException`; the saga runner treats it as poison and quarantines the event |
| a command the bus dead-letters | the entry is stored without the payload, with a WARN ([metadata-only](advanced/retry-and-resilience.md#dead-letter-queue)) |
| a payload handed to the dead-letter queue directly | `UnstorableValueException`, nothing is stored |
| a read model | `EventStoreException`, nothing is stored; the default `ProjectionErrorClassifier` calls it `POISON` |

**Rows `1.0.0` stored.** `1.0.0` keeps such an escape on SQLite, except in a read model, where it
stores `?`. The row reads back with the half, as in `1.0.0`, unless the half is inside a field of an
id type (`AggregateId`, `UserId` and the others): the id refuses it, so the event does not
deserialize, the saga does not load or the command cannot be replayed. The same holds for a half in
a property name on a Jackson version that refuses one there, such as 2.21.8. An outbox entry goes to
the broker as it is stored. This statement lists the events that hold one:

```sql
SELECT DISTINCT e.global_offset
FROM event_stream e, json_tree(e.payload) v
WHERE e.payload GLOB '*\u[dD][89a-fA-F]*'
  AND (v.key GLOB '*' || char(65533) || '*'
       OR v.atom GLOB '*' || char(65533) || '*')
ORDER BY e.global_offset;
```

SQLite reads a half as U+FFFD when it compares text, so the statement also lists a row that holds a
whole pair as an escape and a real U+FFFD. For the other tables, put in the table, its key and its
JSON column: `snapshot_store` (`aggregate_type`, `aggregate_id`, `state_payload`), `saga_state`
(`saga_id`, `state_json`), `dead_letter_queue` (`command_id`, `payload`) and `outbox_events` (`seq`,
`payload`).

To repair a row, stop the application, back the file up, and put `?` in the place of the escape,
which is what the id columns hold:

```sql
UPDATE event_stream SET payload = replace(payload, '\ud83d', '?') WHERE global_offset = 42;
```

`replace` matches the exact spelling, and every occurrence. Where the same escape is also part of a
whole pair (`\ud83d\ude00`) in that row, or follows a backslash, write the corrected JSON instead.

### Saga state no store holds

A saga's state follows the rules of an event: U+0000 in a string or a property name, a number
PostgreSQL's `numeric` refuses, or a value the store's `ObjectMapper` cannot read back is refused
with `SagaStateSerializationException` before anything is written, on SQLite as on PostgreSQL. The
saga runner quarantines the event and the saga is `FAULTED`
([State-conversion failures](advanced/saga.md)). A payload handed to the dead-letter queue directly
is refused with `UnstorableValueException`.

**Rows `1.0.0` stored.** `1.0.0` keeps such state on SQLite. The row loads, and a write whose state
still holds the value is refused: the saga is faulted at its next event, at its timeout, or when its
compensation is resumed. The fault leaves the stored state as it is. This statement lists the rows
with U+0000:

```sql
SELECT saga_id, saga_type FROM saga_state WHERE state_json GLOB '*\u0000*';
```

It also lists a row with a backslash followed by the text `u0000` (`\\u0000` in the JSON); write the
corrected JSON for a row that holds both. To repair any other row, stop the application, back the
file up, and take the escape out:

```sql
UPDATE saga_state SET state_json = replace(state_json, '\u0000', '')
WHERE saga_id = 'order-42' AND saga_type = 'order-fulfillment';
```

Then go on with a saga that is `FAULTED`: `SagaDeadLetterReplayer.replayAll(sagaId)` when it has
dead-letter entries, `compensateFaulted(sagaId)` after a timeout, `resumeFaulted(sagaId)` when it was
faulted while it compensated. The WARN of the fault names the call.

A projection name may not start with `sqlite_`, the prefix SQLite reserves for its own tables; such
a projection is refused when it is registered with a runner over the SQLite store. The other
projection-name rules are PostgreSQL's: `[a-z_][a-z0-9_]{0,57}`.

### Timestamps

The SQLite schema stores every instant as an `INTEGER` of microseconds since the epoch, stamped
with the application's `Clock`: with one process there is no database clock to agree with.
Instants round-trip at microsecond precision, as on PostgreSQL.

### Schema

Three schema series, each with its own Flyway history table, as on PostgreSQL. Several series and
the application's own tables can share the file, as long as no application table takes a
StreamRune table's name.

| Series | Location | History table | Applied by |
|---|---|---|---|
| Event store | `db/sqlite-migration` | `flyway_schema_history_streamrune` | the event store factory, under `streamrune.event-store.schema.auto-initialize` |
| Read models | `db/sqlite-readmodel-migration` | `flyway_schema_history_readmodel` | the default read-model store, under `streamrune.read-model.schema.auto-initialize` |
| Crypto | `db/sqlite-crypto-migration` | `flyway_schema_history_crypto` | the event store factory, when the crypto engine reports crypto tables |

A file created by `1.0.0` with schema auto-initialization off needs `V002` of the event-store and
read-model series before this version starts: see "Rolling from `1.0.0`" in
[Flyway in production](production.md#flyway-in-production), with the locations above. Startup
validation checks the history of both series on SQLite.

## Crypto and GDPR erasure

Crypto-shredding works on SQLite with every crypto engine. The **SQLite key-store engine**
(`streamrune.crypto.sqlite.enabled=true`, module `streamrune-sqlite-crypto`) keeps one AES-256 key
per subject in the `encryption_keys` table of the application's SQLite file, with the semantics of
the PostgreSQL engine: a terminal `deleteKey`, key generations that keep pre-erasure ciphertext
reading `[REDACTED]` after a reinstate, verified encryption. The filesystem, Vault and AWS KMS
engines work on SQLite too. The integrations take the forget signal of every engine, and the
forgotten-subject store of Vault and AWS KMS, from the selected backend: on SQLite the tombstones of
Vault and AWS KMS are kept in the SQLite file, and the forget signal is an in-process one (one
instance has no peer to tell).
`streamrune.crypto.postgres.enabled=true` with `streamrune.backend=sqlite` fails the start, as
`streamrune.crypto.sqlite.enabled=true` does with `postgres`.

With the SQLite key-store engine, the keys live in the same file as the ciphertext: protect the
file, and its backups, as you protect a key store.

Where to erase, and what a projection batch does, is specific to SQLite:

- **Never erase inside a projection batch.** `deleteKey`, `reinstate` and the forgotten-subject
  store's `forget` and `reinstate` refuse at once with an `IllegalStateException` when the current
  thread runs a projection batch or replay on the same file: an erasure that committed or rolled
  back with the batch would not be durable when it returns. Run `ForgetSubjectService.forget` from a
  command handler, a saga step or other application code.
- **A key minted inside a batch joins the batch.** When a projection writes an `@Encrypted` field of
  a subject that has no key yet, the engine mints the key on the batch's own connection, inside the
  batch's transaction, so the key commits or rolls back with the read models encrypted under it. A
  batch that rolls back after such a mint leaves, in a `CachedCryptoEngine`, plaintext cached under
  a ciphertext that no row holds; it is unreachable and expires with the cache's write TTL. Until
  the batch commits, `isKeyAvailable` read on another connection does not see the key: treat it as
  advisory.
- **A `saveAll` outside a batch mints its keys first.** Each subject that has no key yet costs one
  write transaction of its own; then the rows are written in one. When the rows fail, the keys stay,
  as after a `save` that fails, and the repeated call uses them.
- **An application transaction on the same file cannot mint a key**: see
  [Application transactions are never joined](#application-transactions-are-never-joined).
- **A cache miss waits a bounded time.** `CachedCryptoEngine` serializes a cache-miss decrypt and an
  erasure of the same subject on a lock stripe. An erasure on SQLite waits for the write lock, which
  a projection batch holds while its updater decrypts; so a cache-miss decrypt waits at most 250 ms
  for its stripe, then decrypts without caching the result. An erasure called inside a batch (which
  the engine refuses) can still wait for the stripe while another thread's erasure of a subject on
  the same stripe holds it: that erasure then fails after `busy_timeout`.

See [GDPR erasure](advanced/gdpr-erasure.md) for the forget service, purgers and audit trail, which
are the same on both backends.

## Startup and shutdown

**At startup** each integration opens the backend's stores when the application starts, not when
the first command arrives: Spring creates the `BackendStores` bean with the other singletons,
Quarkus opens it in a startup observer that runs after its startup validators, and Micronaut in a
startup listener that runs after its validators. Opening first verifies the `DataSource`: a
database that is not SQLite fails the start naming the `sqlite` backend and the database's product
and version (the other way round, `postgres` on a SQLite `DataSource` fails its PostgreSQL version
check when its stores first reach the database, which need not be at startup). Then it checks every setting above, and then takes the instance guard, so another process
on the file fails the start. Before the stores open, a pool whose maximum is below two fails the
start (see [Pool size](#pool-size)).
Verification alone takes no guard: only opening finds another holder.

**At shutdown** the bundle closes last, after every user of its stores, because a store that kept
running after the bundle released the guard would write without it while a second process may
already hold the file:

- the framework's runners, sweepers and pollers stop first, in the shutdown phase of each
  integration;
- a retention sweeper's `close()` waits up to its stop timeout for a sweep in flight, 30 seconds
  unless `streamrune.background.stop-timeout` says otherwise. The store's
  retention delete consults the sweeper's `StopSignal` before every batch, so a purge stops after
  its current batch, and `close()` returns once that batch commits; after the stop timeout, or when the
  closing thread is interrupted, it logs a WARN and returns while the sweep may still run. The
  sweeper then still reads as started, and `start()` throws until another `close()` finds the sweep
  ended;
- Spring destroys the store beans, and every bean that injects them, before the bundle; Micronaut
  closes the bundle after every user of its stores; on Quarkus an `@ApplicationScoped` bean's
  `@PreDestroy` runs before the bundle closes, while the order among `@Singleton` beans is
  unspecified, so an application `@Singleton` must not write through a store in its `@PreDestroy`:
  it observes the shutdown event instead.

## Plain Java

Without a container, the application wires what an integration would. The framework's own
end-to-end test (`SqliteEndToEndIT`) runs this wiring, and every store comes from the bundle: no
SQLite store class is constructed by hand.

```java
HikariDataSource pool = new HikariDataSource(config); // the URL under "Connection settings"

// 1. The crypto engine first: the bundle takes it in its context.
//    The call checks the file and its guard, and holds neither.
CryptoEngine engine = new SqliteCryptoBackend()
    .keyStoreEngine(pool, new CryptoBackend.KeyStoreEngineSettings(null, StreamRuneMetrics.NOOP));

// 2. The bundle: one handle on the file; the instance guard is held until stores.close().
BackendStores stores = new SqliteBackend().open(new BackendContext(
    pool, engine, Clock.systemUTC(), StreamRuneMetrics.NOOP, StreamRuneTracing.NOOP,
    true,    // migrate the event-store (and crypto) series
    true,    // migrate the read-model series
    true));  // validate the schema

ReadModelStore readModels = stores.defaultReadModelStore();
OutboxStore outbox = stores.outboxStore(
    new OutboxOptions(OutboxOptions.DEFAULT_CLAIM_LEASE, OutboxOrderingMode.STRICT_PER_AGGREGATE));
CommandInbox inbox = stores.commandInbox();

// 3. The event store: the outbox, its mapper and the inbox are written in each append.
EventStore eventStore = stores.eventStoreFactory(new EventStoreOptions(
        typeRegistry, List.of(), List.of(), outbox, outboxEventMapper, inbox,
        null,     // no event audit store
        null,     // statement timeout: ignored on SQLite
        null,     // appends in flight: ignored on SQLite
        null))    // append mode: single flight; SQLite refuses group commit
    .create();

// 4. The command bus takes the same inbox.
VirtualThreadCommandBus commandBus = VirtualThreadCommandBus.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(typeRegistry)
    .commandInbox(inbox)
    .register(/* deciders */)
    .build();

// 5. A projection over the default store checkpoints in that store.
SubscriptionConfig polling = SubscriptionConfig.pollingOnly(Duration.ofSeconds(5));   // the safety net
// The health of the projection and the saga's subscription; a health endpoint reads health().
SubscriptionHealthContributor health =
    new SubscriptionHealthContributor(eventStore, stores.offsetStore());
MultiProjectionRunner projections = MultiProjectionRunner.builder()
    .eventStore(eventStore)
    .healthContributor(health)
    .subscriptionConfig(polling)
    .appendSignal(stores.appendSignal())                     // an append wakes the runner
    .leadership(stores.leadership(Duration.ofSeconds(30)))   // NOOP on SQLite
    .register(ProjectionName.of("customer_summary"), projection, ProjectionErrorStrategy.HALT,
        ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, readModels.checkpointTarget())
    .build();

// 6. A saga on the bundle's saga stores, fed by a polling subscription on its offset store.
SagaRunner<WelcomeSagaState> sagaRunner = SagaRunner.<WelcomeSagaState>builder()
    .orchestrator(new WelcomeSaga())
    .sagaStore(stores.sagaStore())
    .sagaDeadLetterStore(stores.sagaDeadLetterStore())
    .commandBus(commandBus)
    .build();
PollingEventSubscription sagas = PollingEventSubscription.builder()
    .subscriptionName(SubscriptionName.of("welcome-saga"))
    .eventStore(eventStore)
    .offsetStore(stores.offsetStore())
    .startAt(StartPosition.BEGINNING)   // where a new saga begins
    .sagaRunner(sagaRunner)   // the runner's listener and its lease (ungated: SQLite has no leadership)
    .healthContributor(health)   // its entry in health(), from start() until close()
    .config(polling)
    .appendSignal(stores.appendSignal())
    .fetchSize(50)
    .build();

projections.start();
sagas.start();
```

What the wiring has to get right:

- **The engine before the bundle, on the same pool.** `BackendContext` carries the crypto engine,
  so build the engine first. `SqliteCryptoBackend.keyStoreEngine` opens a handle for the call only:
  it checks the file and that no other process holds its guard, and releases its reference before
  it returns. The bundle then takes the guard for the run. Pass `null` as the engine for an
  application without `@Encrypted` fields.
- **One command inbox, given twice.** `stores.commandInbox()` goes into `EventStoreOptions`, where
  the event store claims the key inside its append, and into the command bus builder, where the bus
  short-circuits a repeated key. Without it on the bus, `SagaRunner.build()` refuses the bus; without
  it in the options, the event store refuses every keyed append with an
  `UnsupportedOperationException`.
- **The append signal.** `stores.appendSignal()` goes to every subscription and runner over the
  bundle's event store. Without it a subscription reads new events at its polling interval only.
- **One health contributor, given to each.** A runner and a subscription built without
  `healthContributor(...)` have no health entry. `health.health()` lists both with their lag, their
  failed pages and failed reads (`errorCount`) and their status, and
  `SubscriptionHealthContributor.overallStatus(...)` folds them into one: `DOWN` when an entry is
  `DOWN`, otherwise `DEGRADED` when one is, otherwise `UP`. The integrations' health checks turn
  `DOWN` on `DOWN` alone; `DEGRADED` is a detail to alert on, not a reason to take the process out
  of service.
- **The outbox claim lease.** `OutboxOptions` takes the lease and the ordering mode explicitly;
  `OutboxOptions.DEFAULT_CLAIM_LEASE` (4 minutes) is the value the integrations use.
- **The projection's checkpoint target.** Register a projection that writes to the default store
  with `readModels.checkpointTarget()`, so its checkpoint commits with its read models. The runner
  needs no runner-wide offset store or batch processor of its own.
- **The forget service's snapshot decision.** `ForgetSubjectService` insists on one: give it
  `stores.snapshotPurger(subject -> streamsOf(subject))` among its purgers, or call
  `withoutSnapshotPurge()` when the application never stores snapshots. Give it
  `stores.auditStore()` for the audit trail, and call it from application code, never from inside a
  projection's updater.
- **Close in order, and on every path.** Stop the runners and subscriptions, then the command bus,
  then close the bundle (which returns the write connection to the pool and releases the guard),
  then the pool. Where the pool may close before the bundle, call `stores.releaseConnections()`
  once the runners have stopped: it returns the write connection and keeps the guard, and a store
  write after it borrows a connection for itself. The Quarkus integration does this on shutdown,
  since Arc may destroy the `DataSource` before the bundle; Spring and Micronaut close the bundle
  before the pool. A store still in use after
  `stores.close()` keeps writing the file without the guard. Wrap the start in `try`/`finally` (or
  try-with-resources) so a failure half-way through closes what was already opened: an open bundle
  keeps holding the guard until the process ends. The order for every component is in
  [Stopping on shutdown](advanced/subscription-lifecycle.md#stopping-on-shutdown).

  ```java
  sagas.close();
  projections.close();
  commandBus.close();
  stores.close();
  pool.close();
  ```

- **The JVM option** `--enable-native-access=ALL-UNNAMED` (see below).

A read-model store on a second SQLite file opens its own `SqliteDatabase` handle, so that file has
its own guard:

```java
SqliteDatabase searchFile = SqliteDatabase.open(searchPool);
SqliteReadModelStore search = SqliteReadModelStore.create(
    "search", searchFile, SqliteProjectionRepository.createObjectMapper(engine, metrics),
    true,   // migrate the read-model series
    true);  // validate it
// ... and searchFile.close() after every user of the store has stopped
```

## Backup and restore

Back up a running database with SQLite's own tools, which take a consistent copy while the
application writes:

- `VACUUM INTO '/backup/app-2026-11-24.db'`, an SQL statement run on any connection of the file; it
  writes a compacted, self-contained copy that holds no deleted row. Use it for backups that must
  not carry what erasures deleted;
- the SQLite online backup API, for example the `sqlite3` shell's
  `.backup '/backup/app-2026-11-24.db'`. It copies the pages as they are, so a rare stale copy of
  an erased row (below) goes with them.

**Never copy the database file alone while the application runs.** In WAL mode committed
transactions live in the `-wal` file until a checkpoint moves them into the database file, so a copy
of the database file without its `-wal` file loses commits or is unreadable. A file-system copy is
consistent only with the application stopped, or as a snapshot of the volume that holds all three
files at one instant.

To restore, stop the application, replace the database file with the backup, delete the old `-wal`
and `-shm` files of the replaced database, and start the application. The backup holds every
StreamRune table at one point in time, which is what the tables need (see
[Backup, restore and disaster recovery](production.md#backup-restore-and-disaster-recovery)). With
the SQLite key-store engine the backup holds the keys too: a subject forgotten after the backup was
taken can be read again from the backup, so keep backups only as long as your erasure policy
allows, and re-run the erasures recorded since the backup after a restore.

After an erasure, `secure_delete=ON` has overwritten the key's row with zeros, and the forget's last
step truncates, best effort, the `-wal` file that held its earlier page images. One rare copy can remain: a page
that SQLite rebuilt earlier can keep an old copy of a row in its unused space, which the later
delete does not overwrite. A `VACUUM INTO` backup never holds it; an online backup holds it until a
`VACUUM` has rewritten the file. See
[What an erasure leaves behind](advanced/gdpr-erasure.md#what-an-erasure-leaves-behind), also for a
read that holds the `-wal` file and for read-model rows a purger deletes. A copy of the volume still
holds what the file system has not overwritten: put the database on an encrypted volume.

## Native access and native image

**JVM.** The instance guard calls `flock(2)` through the Foreign Function and Memory API, and the
sqlite-jdbc driver loads a native library; both are restricted operations. Start the JVM with
`--enable-native-access=ALL-UNNAMED` (or put `Enable-Native-Access: ALL-UNNAMED` in the manifest of
an executable JAR). Without it, Java 25 prints a warning about restricted methods on first use.
Under `--illegal-native-access=deny` the start fails at the application's first SQLite connection,
and nothing falls back to a weaker lock:

- When StreamRune makes that connection (Spring Boot's pool, which connects on first use, or a
  `DataSource` that connects on demand), the start fails with a `SqliteGuardException` that names
  the option, whether the driver is denied its library first (the usual case, with both on the
  class path) or the guard its `flock`. A later connection after the driver failed to load its
  library in this JVM fails the same way.
- A pool that connects when it is built (`new HikariDataSource(config)` as in the Quarkus and plain
  Java examples above, Micronaut's pool) fails there first, with HikariCP's
  `PoolInitializationException` "Failed to initialize pool: Error opening connection", caused by
  `IllegalCallerException: Illegal native access from an unnamed module (…sqlite-jdbc…)`.

Either way, start the JVM with `--enable-native-access=ALL-UNNAMED`.

**Native image.** Each integration registers what a native image of a SQLite application needs:

- the two backend classes, `org.streamrune.sqlite.SqliteBackend` and
  `org.streamrune.crypto.sqlite.SqliteCryptoBackend`, for reflection (they are loaded by name);
- the scripts of the three SQLite schema series as resources;
- the four foreign downcalls of the instance guard (`open`, `flock`, `close`, `strerror`);
- on Quarkus, the constructor of the driver class `org.sqlite.JDBC`, which a HikariCP pool that
  names its driver creates by name (see [Quarkus](#quarkus)).

The sqlite-jdbc driver ships its own native-image metadata for its JNI calls and its native
library. Pass `--enable-native-access=ALL-UNNAMED` to `native-image` as well. The integrations'
tests check each registration. The metadata registers the downcalls without a condition, because
GraalVM CE 25.0.1 refuses a condition on a foreign call, so every native image of an integration
holds the four stubs, SQLite or not. A native image of a whole Quarkus application on SQLite (the
Quarkus wiring above: a HikariCP pool that names its driver, and no Agroal) was built with GraalVM
CE 25.0.1 and run: it creates the file and its schema, writes, reads its rows back after a restart,
and a second instance on the same file is refused by the guard. It was built and run again with
GraalVM CE 25.5. Of Spring Boot and Micronaut a small application each (one
command, one projection) was built with GraalVM CE 25.5 (JDK 25.0.5) and run on macOS: it creates
the file, writes, and reads its row back after a restart.

Keep the PostgreSQL driver on the class path: the integrations bring it, and their classes for
PostgreSQL are part of an image on SQLite too. An image that excludes it is not supported.

## Performance

Measured on a developer's machine, in a Linux container with 4 CPUs (a Docker virtual machine). Its
virtual disk acknowledged a flush in 0.1 to 0.3 ms (a commit of plain SQLite took about 0.1 ms,
a 4 KB append with a forced write 0.27 ms), probably without the drive writing its cache out. With
`synchronous=FULL` every commit waits for one flush, and the file has one writer, so it takes at
most about one commit per flush time: appends per second stay below about 1 divided by the flush
time. Every figure below that commits is therefore what a flush that fast allows, and an upper bound
wherever a flush takes longer. Server SSDs with power-loss protection complete a flush in tens of
microseconds; consumer SSDs and network or cloud block volumes commonly take 0.5 to 5 ms, which
allows 200 to 2 000 commits a second. On a developer's Mac with `fullfsync` on, a real flush of the
laptop disk's cache, one writer reached about 180 commits a second
(see [Connection settings](#connection-settings)). Measure on your own disk.

| Appends (one commit each) | Plain event store | Inbox, outbox and event audit on |
|---|---|---|
| 1 thread, 1 event | 5 900/s, p99 0.4 ms | 2 000/s, p99 10 ms |
| 16 threads, 1 event | 4 600/s, p99 10 ms | 2 000/s, p99 16 ms |
| 1 thread, 10 events | 3 600/s (36 000 events/s), p99 0.7 ms | 540/s (5 400 events/s), p99 20 ms |
| 16 threads, 10 events | 3 000/s (30 000 events/s), p99 14 ms | 525/s (5 300 events/s), p99 37 ms |

More threads do not append faster: the file has one write lock.

- **Reads.** Loading a stream takes 0.05 ms for 10 events, 0.3 ms for 100 and 2.8 ms for 1000; the
  global stream reads at about 350 000 events/s. Reads run beside the writer.
- **A large file.** With a million events in the file (1.1 GB), 16 threads with everything on append
  1 400/s instead of 2 000/s, p99 53 ms instead of 16 ms, with the same fast flush.
- **From commit to subscriber.** Half of the events reach an idle subscription within 0.6 ms, 99 %
  within 15 ms. With three projections and 1000 appends/s an event is projected after 4 ms, 99 %
  within 11 ms.
- **From commit to outbox publish.** With the outbox relay at its default flush interval of 5 s
  and a publisher in the process, at 200 appends/s an entry was published 5 ms after its append,
  99 % within 13 ms; a relay that waited for its interval took 2.5 s, 99 % within 5 s. At the limit
  of the file, appends with an outbox ran at 3 100/s with the relay woken and 2 700/s with it
  draining every 5 s, on 1 thread and on 16.
- **Projections share the write lock.** At the limit of the file, 16 threads appending one event
  without pause, one transactional projection takes the appends from 4 700/s to 4 300/s, three take
  them to 3 300/s.
- **Woken projections commit more often.** A transactional projection commits once per batch it
  reads, and a woken one reads as soon as events arrive: three of them at 1 000 appends/s committed
  about 750 times a second together (about 250 each), against 45 for all three with the wake-up off
  and a 5 s interval. Each of those commits waits for a flush too, so on a disk with a slow flush
  they take flush time from the appends. An application bean that is `AppendSignal.NOOP` turns the
  wake-up off and trades the latency back
  (see [Polling, woken by each append](#polling-woken-by-each-append)).

## Operations

- **`busy_timeout` and the longest batch.** A write that fails with the write-lock message waited
  `busy_timeout` for the lock. Look first for an application transaction on the same file, then for
  a projection batch or replay that runs longer than `busy_timeout`, then for a schema migration.
- **After a failed `ROLLBACK`.** When a store's `ROLLBACK` fails, it closes the physical connection,
  so SQLite rolls back and releases the write lock. The handle returns that write connection to the
  pool and borrows another for its next write. HikariCP does not learn of the close when the
  connection is returned: it hands that connection out again until it validates it on borrow (it
  does so only when the connection was idle longer than its 500 ms alive-bypass window), validates
  it in its keepalive check, or retires it at `maxLifetime`. Until then each call on it fails
  cleanly with an exception, and it holds no lock.
- **Disk full.** SQLite may roll a transaction back on its own when the disk fills (`SQLITE_FULL`);
  the stores handle both outcomes. A projection batch that meets it fails as a whole, and its rerun starts from the committed
  checkpoint.
- **WAL growth.** SQLite moves the `-wal` file's pages into the database file at checkpoints, which
  a long-running read can hold back; a `-wal` file that keeps growing points at a read that does not
  end. A WAL-shipping replicator (Litestream, for example) is such a reader on purpose: it keeps a
  read transaction open so that it can ship the frames, and a forget's `-wal` truncation then gives
  up until the replicator lets go.
- **Log lines after an erasure.** Every read of a forgotten subject's `@Encrypted` field logs a WARN
  that the decrypt fell back to `[REDACTED]`, and counts `streamrune.crypto.subject_redacted`. An
  application that lists read models of forgotten subjects logs one line per such field read; watch
  the metric, and lower the level of that logger if the lines are noise for you.
- **Polling interval.** An append wakes the subscriptions and the outbox relay (see
  [Polling, woken by each append](#polling-woken-by-each-append)), so neither the default
  `streamrune.polling-interval` nor `streamrune.outbox.flush-interval` needs lowering.
- **Multi-replica guidance does not apply.** The aggregate lock across replicas, single-active
  consumer leadership and connection-pooling proxies in [Production](production.md) concern
  PostgreSQL. An aggregate's commands serialize on the in-process `LocalStripedLocker`, the
  integrations' default.
