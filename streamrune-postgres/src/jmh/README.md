# PostgreSQL event store benchmarks

`PostgresEventStoreBenchmark` measures `PostgresEventStore` against a real PostgreSQL. Every store is
built by `PostgresEventStoreFactory` on the schema the framework's Flyway migrations create, behind a
HikariCP pool of two connections, so each operation runs the production path end to end: on append
the Jackson serialization of payload and metadata, the global-offset reservation, the insert and the
commit; on load the query, the deserialization and the upcasting. One thread, so the numbers are
the latency of one operation, not the throughput of the single-writer append lane under contention;
`PostgresAppendContentionBenchmark` (below) measures that.

| Benchmark | Parameter | What one operation is |
| --- | --- | --- |
| `appendToNewStream` | `batchSize` 1, 10 | an append of a batch to a stream that does not exist yet |
| `appendToExistingStream` | `batchSize` 1, 10 | an append of a batch at the head of a stream that has events |
| `load` | `streamLength` 10, 100 | a load of a stream, no snapshot |
| `loadWithUpcasting` | `upcastSteps` 1, 2 | a load of 100 events stored at schema version 1, each upcast through a chain of one or two steps |

`loadWithUpcasting` is the event read path with upcasting: the 100 events are written by a store
without upcasters, which stamps them version 1, and read by a store whose upcaster expects version 2
(`amount` renamed) or 3 (a `currency` added). Its difference from `load` at a length of 100 is the cost
of the upcasting on the production path, behind a database round trip whose variance hides a single
step; `EventSerializationBenchmark` in `streamrune-runtime/src/jmh` measures the same Jackson and
upcaster-chain mechanism without a database, the low-noise signal to read first.

## Concurrent appends

`PostgresAppendContentionBenchmark` measures appends per second (throughput mode) while 1, 4, 16 or
32 threads append at once. Every append takes its global offsets under the lock of the single row of
`global_offset_lock` and holds that lock until it commits (see the class javadoc of
`PostgresEventStore`), so appends to unrelated streams serialize and the append rate has a ceiling
that more threads do not raise.

An append is one multi-statement batch that ends with its own `COMMIT`. The lock is held from the
call of `streamrune_take_offsets` that takes it to the end of that `COMMIT`, with no client round
trip between them: it spans the read of the highest offset, the rest of one statement, which writes
the events and the outbox and audit rows, and the commit's WAL flush. The key's lock and the inbox
claim of a keyed append come before it, without the lane's lock.

| `appendWrites` | What runs under the lock |
| --- | --- |
| `plain` | the rest of the statement that takes the lock (the events), the commit |
| `withKey` | the same (the inbox claim is outside the lock) |
| `outbox` | the same, with one `outbox_events` row per event |
| `audit` | the same, with one `event_audit_log` row per event |
| `all` | the same, with both |

The ceiling is about one append per (execution of that statement + the WAL flush, which
`synchronous_commit=off` takes out of the lock). It moves with the server's CPU and disk, not with
the number of appending threads. The appends in flight reach it only while they keep the lane
busy. A permit is held for an append's whole round trip, so the four of the default limit keep the
row busy while that round trip is shorter than about three times the time the lock is held. With a
longer round trip (a distant client) or a shorter hold (a fast disk, `synchronousCommit=off`) the
limit sets the rate, at about four appends per (round trip + hold): that rate moves with the
network, and a higher limit raises it. One thread alone adds a round trip to every append, so its
rate always depends on the network.

The store admits `maxConcurrentAppends` appends at a time (4 by default); with more threads than
that, the others wait for a permit, without a connection. At the default limit, 16 and 32 threads
therefore commit at about the rate of four: the surplus threads queue for permits in the JVM instead
of on the lane. That wait shows in the time per append, which throughput mode does not
report. With a limit at or above the thread count no thread waits for a permit; all of them queue on
the lane, which is no faster once the row is busy.

Each operation appends to a new stream of its own thread (`writer-<thread>-<n>`), so no two threads
touch the same stream and no append fails its optimistic-concurrency check: a loss of scaling is the
appends queueing on the lane and for permits, not stream contention. The pool has one
connection per thread, and never fewer than `maxConcurrentAppends` plus one: an admitted append
holds one, and the `NOTIFY` of committed appends borrows one more (at most every 20 ms), so neither
waits for the other. The rest of the pool stays idle. The trial setup fails when the pool cannot
open all its connections.

| Benchmark | Threads | What one operation is |
| --- | --- | --- |
| `appendThreads01` | 1 | an append of a batch to a new stream |
| `appendThreads04` | 4 | the same, four threads at once |
| `appendThreads16` | 16 | the same, sixteen threads at once |
| `appendThreads32` | 32 | the same, thirty-two threads at once |
| `probeSelectOne` | 1 | one `SELECT 1` on a pooled connection: the round-trip time, in µs/op |
| `probeCommit` | 1 | one single-row `UPDATE` in auto-commit: a round trip, the update and, with `synchronousCommit=on`, the commit's WAL flush, in µs/op |

The probes run in the same results file as the appends, so every run records what its append
numbers depend on: `probeSelectOne` is the round-trip time, and `probeCommit` with
`synchronousCommit=on` minus `probeCommit` with `off` is the commit's WAL flush (none for the `off`
rows). That flush is the floor of the time an append holds the lock; what remains between it and the
measured ceiling is statement execution, as long as the lane is the limit: when
`probeSelectOne` times the four-thread rate (seconds times appends per second) comes near 3, the
permits are, and the remainder holds a share of the round trip. `probeSelectOne` plus the flush is the floor of one append
on one thread.

| Parameter | Values | Meaning |
| --- | --- | --- |
| `synchronousCommit` | `on`, `off` | `synchronous_commit` of every pooled connection (set with HikariCP's `connectionInitSql`), not of the server; appends and probes |
| `batchSize` | 1, 10 | events per append; events per second are operations per second times the batch |
| `appendWrites` | `plain`, `withKey`, `outbox`, `audit`, `all` | what the append writes in its transaction: the events only; `appendWithKey`, which also claims the idempotency key in `command_inbox`; a store with the transactional outbox (one `outbox_events` row per event); a store with the event audit (one `event_audit_log` row per event); the three together, keyed |
| `maxConcurrentAppends` | `4` | the store's limit on appends in flight at once, passed to the store in the event store options; the pool is the thread count, or the limit plus one when that is larger. Ignored when `appendMode` is `group-commit`: that store is given no limit, so the store does not warn that the limit is ignored, and the parameter only sizes the pool |
| `appendMode` | `single-flight` (the other value, `group-commit`, with `-p`) | how the store commits appends, passed in the event store options: `single-flight` takes turns on the lane; `group-commit` hands appends to one batcher that commits many in one transaction |

The store is built through the PostgreSQL backend as an integration builds it: `PostgresBackend`
opens the store bundle on the pool, its own inbox, outbox (default claim lease, per-aggregate
ordering) and audit stores go into the event store options, and the backend's event store factory
creates the store. The outbox mapper turns every event into one JSON message ordered on its stream.

### Reading the two append modes

Run the same threads and parameters in both modes and read the rows side by side:

```bash
java -jar streamrune-postgres-<version>-jmh.jar 'PostgresAppendContentionBenchmark.appendThreads(16|32)' \
  -p appendMode=single-flight,group-commit -p appendWrites=plain -p synchronousCommit=on \
  -foe true -rf json -rff results.json
```

`appendMode` lists only `single-flight`, so a run that does not set it, and the nightly subset,
measure that mode; `-p appendMode=group-commit` measures group commit alone. The jar and its
environment are described below.

In `single-flight` mode the rate has a ceiling that more threads do not raise: appends take turns,
each holding the lane for its statement and its WAL flush. In `group-commit` mode the
appends that arrive while a batch commits wait for it and then commit together, so one lock hold and
one flush serve many appends. With one thread there is nothing to share. Look for where the two
curves separate as the thread count grows past the limit of four, at 16 and 32 threads. How far
they separate depends on the flush: read your own ratio against `probeCommit`, which a run of
`'PostgresAppendContentionBenchmark.(appendThreads(16|32)|probe)'` records in the same file. The
guide's "Group commit (opt-in)" section lists local measurements of both modes against flush times,
and one in a public cloud.

### Where the numbers mean something

On Docker Desktop (macOS, Windows) the container's published port goes through a proxy whose round
trip is several times a server's, and the VM's disk flush is not a server's either: a run there is
dominated by the proxy, `synchronousCommit` on and off differ little, and the numbers do not
transfer to a server. Numbers to decide on come from a Linux host, through `STREAMRUNE_BENCH_JDBC_URL`,
best at two round-trip times: the client on the database host (loopback) and on a separate host.
On the database host, PostgreSQL runs installed on the host or in a container with host networking
(`--network host`): a port published with `-p` goes through Docker's userland proxy there too.

The server needs the pool's connections, the thread count or the limit plus one when that is
larger: at the default limit, 32 for `appendThreads32`, 16 for `appendThreads16` and 5 for
`appendThreads04` and `appendThreads01` (the connection that recreates the schema closes before the
pool opens). PostgreSQL's default `max_connections` of 100 is enough; a server or role with a lower
limit fails the trial setup with a message saying so.

## The database

With the environment variable `STREAMRUNE_BENCH_JDBC_URL` set, the benchmarks connect to that server
as `STREAMRUNE_BENCH_JDBC_USER` with `STREAMRUNE_BENCH_JDBC_PASSWORD`; the nightly workflow points
them at its PostgreSQL service this way. Without it, each JMH fork starts a Testcontainers
PostgreSQL container from `PostgresTestImage.container()` (Docker required), the one the
module's tests use, but with `fsync` on: Testcontainers starts PostgreSQL with `fsync=off` unless
told otherwise, as the module's tests run it, and a commit that never waits for its WAL flush would hide what an
append costs. Every trial refuses a server with `fsync` off, the container and a configured server
alike, and prints one line with the server version, `fsync`, `wal_sync_method`, the pool's
`synchronous_commit` and the pool size.

Every trial drops and recreates the schema `streamrune_bench` and migrates it, and writes nowhere
else, so a trial never sees the rows of another; point the URL at a database where that schema may
be dropped. The append states also empty the tables an append writes (the event stream, the outbox,
the command inbox and the event audit) before every iteration, so the offsets start at 1 again.
Without that, each iteration would append to tables and indexes grown by all the iterations before
it, and the last iterations of a trial would measure bigger tables than the first; with it, an
iteration appends to tables that hold at most what that iteration wrote. The load states write their
streams once per trial and only read them afterwards.

## Running

```bash
./gradlew :streamrune-postgres:jmh
./gradlew :streamrune-postgres:jmh -PjmhIncludes=loadWithUpcasting
./gradlew :streamrune-postgres:jmh -PjmhIncludes=PostgresAppendContentionBenchmark
STREAMRUNE_BENCH_JDBC_URL=jdbc:postgresql://localhost:5432/bench \
  STREAMRUNE_BENCH_JDBC_USER=bench STREAMRUNE_BENCH_JDBC_PASSWORD=bench \
  ./gradlew :streamrune-postgres:jmh -PbenchCi
```

The first line runs every benchmark of the module with its own annotations, the contention matrix
included, which alone takes about 50 minutes. The third line runs that matrix and nothing else: the
four thread counts times every parameter combination, 80 trials, and the two probes with each
`synchronousCommit`, 4 trials, each trial two 3-second warmup and five 5-second measurement
iterations in one fork. Like every `jmh` run it writes its results as JSON to
`streamrune-postgres/build/results/jmh/results.json` (the next run overwrites the file) and prints
the table at the end. Run it on an otherwise idle machine; with `STREAMRUNE_BENCH_JDBC_URL` unset
every fork starts its own container.

On a host without the sources, such as a load generator next to the database server, the
benchmarks run from one self-contained jar. `./gradlew :streamrune-postgres:jmhJar` writes
`streamrune-postgres/build/libs/streamrune-postgres-<version>-jmh.jar`; its `META-INF/services` files
hold the providers of every library in it, so the PostgreSQL driver and Flyway's database support
load from it. On that host, with a JDK 25 and the three variables set, JMH's own options pick the
benchmarks and parameters, `-p` included, and `-foe true` makes a failed trial end the run with a
non-zero exit code, as the Gradle `jmh` task does:

```bash
java -jar streamrune-postgres-<version>-jmh.jar 'PostgresAppendContentionBenchmark.appendThreads16' \
  -p maxConcurrentAppends=1,4,16 -p appendWrites=plain -p synchronousCommit=on \
  -foe true -rf json -rff results.json
```

`-PjmhIncludes` is a regular expression over the benchmark names, so it also picks thread counts of
the contention benchmark, for example only its one- and sixteen-thread methods and the probes:

```bash
./gradlew :streamrune-postgres:jmh '-PjmhIncludes=PostgresAppendContentionBenchmark.(appendThreads(01|16)|probe)'
```

`-PjmhIncludes` cannot set a parameter. For another limit, run the jar with `-p maxConcurrentAppends`
as above, or change the `@Param` of `maxConcurrentAppends` in `PostgresAppendContentionBenchmark` for
that Gradle run.

`-PbenchCi`, the nightly settings and the results file are described in
`streamrune-runtime/src/jmh/README.md`. Under `-PbenchCi` the contention benchmark reports average
time per operation like every other benchmark (on N threads, the latency of one append while N
threads append) and runs a subset sized for the nightly: `appendThreads01` and `appendThreads04`
with `appendWrites` `plain` and `all` and `synchronousCommit=on`. The probes are left out: no
framework code runs on their path, so the nightly would judge the runner's network and disk.
`PostgresEventStoreBenchmarkSmokeTest` runs every method twice outside the harness in
`jmhSmokeTest`, part of `check`, against a Testcontainers PostgreSQL;
`PostgresAppendContentionBenchmarkSmokeTest` runs every `appendWrites` mode in each of the two `appendMode` values (`single-flight` and
`group-commit`) with four writer threads, on the pool the benchmark opens for four threads. It checks the rows each mode writes, that the store runs the append path the mode names,
`fsync` and the pool size, and that the `maxConcurrentAppends` parameter reaches the store as its
permits. It also checks that each `appendThreadsNN` method runs on NN threads, and calls each probe.
