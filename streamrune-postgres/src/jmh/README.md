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
32 threads append at once. Every append reserves its global offsets from the single row of
`global_offset_sequence` and holds that row's lock until it commits (see the class javadoc of
`PostgresEventStore`), so appends to unrelated streams serialize and the append rate has a ceiling
that more threads do not raise. Each operation appends to a new stream of its own thread
(`writer-<thread>-<n>`), so no two threads touch the same stream and no append fails its
optimistic-concurrency check: a loss of scaling is the shared reservation, not stream contention.
The pool has one connection per thread, so it is never the bottleneck.

| Benchmark | Threads | What one operation is |
| --- | --- | --- |
| `appendThreads01` | 1 | an append of a batch to a new stream |
| `appendThreads04` | 4 | the same, four threads at once |
| `appendThreads16` | 16 | the same, sixteen threads at once |
| `appendThreads32` | 32 | the same, thirty-two threads at once |

| Parameter | Values | Meaning |
| --- | --- | --- |
| `synchronousCommit` | `on`, `off` | `synchronous_commit` of every pooled connection (set with HikariCP's `connectionInitSql`), not of the server |
| `batchSize` | 1, 10 | events per append; events per second are operations per second times the batch |
| `mode` | `plain`, `withKey`, `outbox`, `audit`, `all` | what the append writes in its transaction: the events only; `appendWithKey`, which also claims the idempotency key in `command_inbox`; a store with the transactional outbox (one `outbox_events` row per event); a store with the event audit (one `event_audit_log` row per event); the three together, keyed |

The inbox, outbox and audit stores are the ones the PostgreSQL backend builds for an application, on
the `DataSource` alone and configured on `PostgresEventStoreFactory` with the same setters; the
outbox mapper turns every event into one JSON message ordered on its stream.

## The database

With the environment variable `STREAMRUNE_BENCH_JDBC_URL` set, the benchmarks connect to that server
as `STREAMRUNE_BENCH_JDBC_USER` with `STREAMRUNE_BENCH_JDBC_PASSWORD`; the nightly workflow points
them at its PostgreSQL service this way. Without it, each JMH fork starts a Testcontainers
`PostgreSQLContainer` on `PostgresTestImage.NAME` (Docker required), as the module's tests do.

Every trial drops and recreates the schema `streamrune_bench` and migrates it, and writes nowhere
else, so a trial never sees the rows of another; point the URL at a database where that schema may
be dropped. The append states also empty the tables an append writes (the event stream, the outbox,
the command inbox and the event audit) and rewind the global-offset counter before every iteration.
Without that, each iteration would append to tables and indexes grown by all the iterations before
it, and the last iterations of a trial would measure bigger tables than the first; with it, an
iteration appends to tables that hold at most what that iteration wrote.
The load states write their streams once per trial and only read them afterwards.

## Running

```bash
./gradlew :streamrune-postgres:jmh
./gradlew :streamrune-postgres:jmh -PjmhIncludes=loadWithUpcasting
./gradlew :streamrune-postgres:jmh -PjmhIncludes=PostgresAppendContentionBenchmark
STREAMRUNE_BENCH_JDBC_URL=jdbc:postgresql://localhost:5432/bench \
  STREAMRUNE_BENCH_JDBC_USER=bench STREAMRUNE_BENCH_JDBC_PASSWORD=bench \
  ./gradlew :streamrune-postgres:jmh -PbenchCi
```

The third line runs the contention benchmark's whole matrix with its own annotations: the four thread
counts times every parameter combination, 80 trials of two 3-second warmup and three 5-second
measurement iterations in one fork each, about 35 minutes. Like every `jmh` run it writes its results
as JSON to `streamrune-postgres/build/results/jmh/results.json` (the next run overwrites the file) and
prints the table at the end. Run it on an otherwise idle machine; with `STREAMRUNE_BENCH_JDBC_URL`
unset every fork starts its own container.

`-PjmhIncludes` is a regular expression over the benchmark names, so it also picks thread counts of
the contention benchmark, for example only its one- and sixteen-thread methods:

```bash
./gradlew :streamrune-postgres:jmh '-PjmhIncludes=PostgresAppendContentionBenchmark.appendThreads(01|16)'
```

`-PbenchCi`, the nightly settings and the results file are described in
`streamrune-runtime/src/jmh/README.md`. Under `-PbenchCi` the contention benchmark reports average
time per operation like every other benchmark (on N threads, the latency of one append while N
threads append) and runs a subset sized for the nightly: `appendThreads01` and `appendThreads04`,
with `synchronousCommit=on` and the modes `plain` and `all`. `PostgresEventStoreBenchmarkSmokeTest`
runs every method twice outside the harness in `jmhSmokeTest`, part of `check`, against a
Testcontainers PostgreSQL; `PostgresAppendContentionBenchmarkSmokeTest` runs every mode with two
writer threads there and checks the rows each mode writes.
