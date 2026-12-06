package org.streamrune.postgres;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.ThreadParams;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.EventStoreOptions;
import org.streamrune.core.backend.OutboxOptions;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.postgres.PostgresEventStoreBenchmark.OrderPlaced;

/**
 * Concurrent appends to {@link PostgresEventStore} against a real PostgreSQL: how many appends per
 * second the store commits when 1, 4, 16 or 32 threads append at once, each to streams of its own,
 * next to two probes of the connection the numbers depend on.
 *
 * <p><b>What it measures.</b> Every append reserves its global offsets from the single row of
 * {@code global_offset_sequence} and holds that row's lock until its transaction commits (see the
 * class javadoc of {@link PostgresEventStore}), so two appends to unrelated streams serialize, and
 * the store's append rate has a ceiling that more threads do not raise. An append is one
 * multi-statement batch that ends with its own {@code COMMIT}: the lock is held from the reserving
 * {@code UPDATE} to the end of that {@code COMMIT}, with no client round trip between them. It
 * spans the rest of one statement, which writes the events and the outbox and audit rows, and the
 * commit's WAL flush; a keyed append takes its key's lock and claims its inbox row before it,
 * without the counter's lock.
 *
 * <p>The ceiling is therefore about one append per (execution of that statement + the WAL flush,
 * which {@code synchronous_commit=off} takes out of the lock). It moves with the server's CPU and
 * disk, not with the number of appending threads. The appends in flight reach it only while they
 * keep the counter row busy: a permit is held for an append's whole round trip, so the four of the
 * default limit keep the row busy while that round trip is shorter than about three times the time
 * the lock is held. With a longer round trip (a distant client) or a shorter hold (a fast disk,
 * {@code synchronousCommit=off}) the limit sets the rate, at about four appends per (round trip +
 * hold): that rate moves with the network, and a higher limit raises it. One thread alone adds a
 * round trip to every append, so its rate always depends on the network. The store admits {@code
 * maxConcurrentAppends} appends at a time (4 by default); with more threads than that, the others
 * wait for a permit, without a connection. {@link PostgresEventStoreBenchmark} times one append on
 * one thread and cannot show it; this benchmark runs the same append on several threads in
 * throughput mode, so the operations per second of the four methods, read side by side, are the
 * store's scaling curve, and the probes give the round-trip time and the commit latency to read
 * them against.
 *
 * <p><b>Why every thread has streams of its own.</b> Each operation appends to a new stream whose
 * aggregate id names the thread ({@code writer-<thread>-<n>}), so no two threads ever append to the
 * same stream and no append fails its optimistic-concurrency check. The threads share nothing but
 * the store, the pool and the database; a loss of scaling between one thread and many is the
 * appends queueing on the counter row and for permits, not contention on a stream. The pool has one
 * connection per thread, and never fewer than {@code maxConcurrentAppends} plus one ({@link
 * AppendState#poolSize(int, int)}), so a thread never waits for a connection.
 *
 * <p><b>Parameters.</b>
 *
 * <ul>
 *   <li>{@code synchronousCommit} {@code on} / {@code off}: the {@code synchronous_commit} every
 *       connection of the pool sets, not the server's. With {@code on} the lock is held through the
 *       WAL flush of the commit; with {@code off} the commit returns before the flush.
 *   <li>{@code batchSize} 1 / 10: the events of one append. One reservation covers the batch, so
 *       events per second are the operations per second times the batch.
 *   <li>{@code appendWrites}: what the append writes in its transaction besides its events, the
 *       store built through the PostgreSQL backend as an integration builds it: {@code plain} (the
 *       events only), {@code withKey} ({@code appendWithKey}, which also claims the command's
 *       idempotency key in {@code command_inbox}), {@code outbox} (a store with the transactional
 *       outbox, which also writes one {@code outbox_events} row per event), {@code audit} (a store
 *       with the event audit, which also writes one {@code event_audit_log} row per event) and
 *       {@code all} (the three together, keyed).
 *   <li>{@code appendMode} {@code single-flight} / {@code group-commit}: how the store commits
 *       appends, handed to it through the event store options. {@code single-flight} is the default
 *       mode, where appends take turns on the counter row; {@code group-commit} hands the appends
 *       to one batcher that commits many of them in one transaction, so concurrent appends share a
 *       lock hold and a WAL flush. Read the two modes side by side at 16 and 32 threads.
 *   <li>{@code maxConcurrentAppends} (4): the store's limit on appends in flight at once, in {@code
 *       single-flight} mode only (the group-commit store is given none, as it would log it as
 *       ignored; the value then only sizes the pool), handed to the store through the event store
 *       options. With the default limit, 16 and 32 threads commit at about the rate of four: the
 *       surplus threads queue for permits in the JVM instead of on the counter row, and that wait
 *       shows in the time per append, which throughput mode does not report. With a limit at or
 *       above the thread count no thread waits for a permit; all of them queue on the counter row,
 *       which is no faster once the row is busy.
 * </ul>
 *
 * <p><b>The probes.</b> {@code probeSelectOne} is one {@code SELECT 1} on a pooled connection: the
 * round-trip time. {@code probeCommit} is one single-row {@code UPDATE} in auto-commit: a round
 * trip, the update and, with {@code synchronousCommit=on}, the commit's WAL flush. {@code
 * probeCommit} with {@code synchronousCommit=on} minus {@code probeCommit} with {@code off} is the
 * flush (none for the {@code off} rows). That flush is the floor of the time an append holds the
 * lock, and what remains between it and the measured ceiling is statement execution, as long as the
 * counter row is the limit: when {@code probeSelectOne} times the four-thread rate (seconds times
 * appends per second) comes near 3, the permits are, and the remainder holds a share of the round
 * trip. {@code probeSelectOne} plus the flush is the floor of one append on one thread. Both run on
 * one thread and report microseconds per operation, in the same results file as the appends.
 *
 * <p><b>Where numbers mean something.</b> The database is described in {@link BenchmarkDatabase}:
 * the server {@code STREAMRUNE_BENCH_JDBC_URL} names, or a Testcontainers container when it is not
 * set. On Docker Desktop (macOS, Windows) the container's published port goes through a proxy whose
 * round trip is several times a server's, and the VM's disk flush is not a server's either, so such
 * a run is dominated by the proxy and its numbers do not transfer. Numbers to decide on come from a
 * Linux host through {@code STREAMRUNE_BENCH_JDBC_URL}, best at two round-trip times: the client on
 * the database host (loopback) and on a separate host. On the database host, PostgreSQL runs
 * installed on the host or in a container with host networking ({@code --network host}): a port
 * published with {@code -p} goes through Docker's userland proxy there too.
 *
 * <p>Each trial gets a fresh schema, and the iteration setup empties the tables the append writes
 * (events, outbox, inbox, audit) and rewinds the counter, so an iteration appends to tables that
 * hold at most what the iteration itself wrote.
 *
 * <p><b>Running it locally.</b> The thread count is part of the method, so one run gives the whole
 * curve and the probes:
 *
 * <pre>{@code
 * ./gradlew :streamrune-postgres:jmh -PjmhIncludes=PostgresAppendContentionBenchmark
 * }</pre>
 *
 * <p>{@code -PjmhIncludes} is a regular expression over the benchmark names, so it also picks
 * thread counts, for example only the one- and sixteen-thread methods and the probes:
 *
 * <pre>{@code
 * ./gradlew :streamrune-postgres:jmh '-PjmhIncludes=PostgresAppendContentionBenchmark.(appendThreads(01|16)|probe)'
 * }</pre>
 *
 * <p>The annotations give a local run its settings. The nightly run ({@code -PbenchCi}, root build)
 * measures average time per operation instead, which on N threads is the latency of one append
 * while N threads append; it runs the one- and four-thread methods with {@code appendWrites} {@code
 * plain} and {@code all} and {@code synchronousCommit} {@code on}, to keep the nightly short, and
 * leaves out the probes, whose path runs no framework code. {@code
 * PostgresAppendContentionBenchmarkSmokeTest} runs every mode and both probes outside the harness,
 * as part of {@code check}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 2, time = 3)
@Measurement(iterations = 5, time = 5)
@Fork(1)
public class PostgresAppendContentionBenchmark {

  /** The command type the keyed modes record in {@code command_inbox}. */
  static final String COMMAND_TYPE = "PlaceOrder";

  /** What an append writes in its transaction besides its events: {@code appendWrites}. */
  enum Writes {
    PLAIN("plain", false, false, false),
    WITH_KEY("withKey", true, false, false),
    OUTBOX("outbox", false, true, false),
    AUDIT("audit", false, false, true),
    ALL("all", true, true, true);

    /** The value of the {@code appendWrites} parameter. */
    final String param;

    final boolean keyed;
    final boolean outbox;
    final boolean audit;

    Writes(String param, boolean keyed, boolean outbox, boolean audit) {
      this.param = param;
      this.keyed = keyed;
      this.outbox = outbox;
      this.audit = audit;
    }

    static Writes of(String param) {
      for (Writes writes : values()) {
        if (writes.param.equals(param)) {
          return writes;
        }
      }
      throw new IllegalArgumentException("Unknown appendWrites " + param);
    }
  }

  /** The store and its database, shared by every thread of a trial. */
  @State(Scope.Benchmark)
  public static class AppendState {

    @Param({"on", "off"})
    public String synchronousCommit;

    @Param({"1", "10"})
    public int batchSize;

    @Param({"plain", "withKey", "outbox", "audit", "all"})
    public String appendWrites;

    @Param({"4"})
    public int maxConcurrentAppends;

    @Param({"single-flight", "group-commit"})
    public String appendMode = "single-flight";

    Writes writes;
    AppendMode mode;
    BenchmarkDatabase database;
    BackendStores stores;
    EventStore store;

    @Setup(Level.Trial)
    public void openDatabase(BenchmarkParams params) {
      openDatabase(params.getThreads());
    }

    /**
     * Opens the database with a pool of {@link #poolSize(int, int)} connections and builds the
     * store through the PostgreSQL backend, as an integration does: the backend's own inbox, outbox
     * and audit stores (the outbox with the default claim lease and per-aggregate ordering) and
     * {@code maxConcurrentAppends} in the event store options, and the store from the backend's
     * event store factory.
     */
    void openDatabase(int writers) {
      writes = Writes.of(appendWrites);
      mode = AppendMode.parse(appendMode);
      database = BenchmarkDatabase.open(poolSize(writers, maxConcurrentAppends), synchronousCommit);
      stores =
          new PostgresBackend()
              .open(
                  new BackendContext(
                      database.dataSource(),
                      null,
                      Clock.systemUTC(),
                      StreamRuneMetrics.NOOP,
                      StreamRuneTracing.NOOP,
                      true,
                      false,
                      true));
      var options =
          new EventStoreOptions(
              SimpleEventTypeRegistry.builder().registerEvent(OrderPlaced.class).build(),
              List.of(),
              List.of(),
              writes.outbox
                  ? stores.outboxStore(
                      new OutboxOptions(
                          OutboxOptions.DEFAULT_CLAIM_LEASE,
                          OutboxOrderingMode.STRICT_PER_AGGREGATE))
                  : null,
              writes.outbox ? new OrderOutboxMapper() : null,
              writes.keyed ? stores.commandInbox() : null,
              writes.audit ? stores.eventAuditStore() : null,
              null,
              mode == AppendMode.GROUP_COMMIT ? null : maxConcurrentAppends,
              mode);
      store = stores.eventStoreFactory(options).create();
    }

    /**
     * The pool for {@code writers} threads and a limit of {@code permits} appends at a time: one
     * connection per thread, and never fewer than the permits plus one: an admitted append holds
     * one, and the {@code NOTIFY} of committed appends borrows one more (at most every 20 ms), so
     * neither waits for the other. The rest of the pool stays idle.
     */
    static int poolSize(int writers, int permits) {
      return Math.max(writers, permits + 1);
    }

    @Setup(Level.Iteration)
    public void startIteration() {
      database.clearEvents();
    }

    @TearDown(Level.Trial)
    public void closeDatabase() {
      if (store instanceof AutoCloseable closeable) {
        try {
          closeable.close();
        } catch (Exception e) {
          throw new IllegalStateException("Cannot close the event store", e);
        }
      }
      stores.close();
      database.close();
    }
  }

  /** The streams of one thread: every operation appends to the next one. */
  @State(Scope.Thread)
  public static class WriterState {

    String prefix;
    long next;

    @Setup(Level.Trial)
    public void name(ThreadParams params) {
      name(params.getThreadIndex());
    }

    void name(int threadIndex) {
      prefix = "writer-" + threadIndex + "-";
    }

    /** The aggregate id of this thread's next stream, also the key of a keyed append. */
    String nextAggregateId() {
      return prefix + next++;
    }
  }

  /** The database of the probes: a pool and a table of one row. */
  @State(Scope.Benchmark)
  public static class ProbeState {

    @Param({"on", "off"})
    public String synchronousCommit;

    BenchmarkDatabase database;

    @Setup(Level.Trial)
    public void openDatabase() throws SQLException {
      database = BenchmarkDatabase.open(1, synchronousCommit);
      try (var connection = database.dataSource().getConnection();
          var statement = connection.createStatement()) {
        statement.execute("CREATE TABLE bench_probe (id int PRIMARY KEY, n bigint NOT NULL)");
        statement.execute("INSERT INTO bench_probe VALUES (1, 0)");
      }
    }

    @TearDown(Level.Trial)
    public void closeDatabase() {
      database.close();
    }
  }

  /** Appends {@code batchSize} events to a new stream, one thread. */
  @Benchmark
  @Threads(1)
  public Object appendThreads01(AppendState state, WriterState writer) {
    return append(state, writer);
  }

  /** Appends {@code batchSize} events to a new stream, four threads at once. */
  @Benchmark
  @Threads(4)
  public Object appendThreads04(AppendState state, WriterState writer) {
    return append(state, writer);
  }

  /** Appends {@code batchSize} events to a new stream, sixteen threads at once. */
  @Benchmark
  @Threads(16)
  public Object appendThreads16(AppendState state, WriterState writer) {
    return append(state, writer);
  }

  /** Appends {@code batchSize} events to a new stream, thirty-two threads at once. */
  @Benchmark
  @Threads(32)
  public Object appendThreads32(AppendState state, WriterState writer) {
    return append(state, writer);
  }

  /** One {@code SELECT 1} on a pooled connection: the round-trip time. */
  @Benchmark
  @Threads(1)
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public int probeSelectOne(ProbeState state) throws SQLException {
    try (var connection = state.database.dataSource().getConnection();
        var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT 1")) {
      rows.next();
      return rows.getInt(1);
    }
  }

  /** One single-row {@code UPDATE} in auto-commit: a round trip, the update and the commit. */
  @Benchmark
  @Threads(1)
  @BenchmarkMode(Mode.AverageTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public int probeCommit(ProbeState state) throws SQLException {
    try (var connection = state.database.dataSource().getConnection();
        var statement = connection.createStatement()) {
      return statement.executeUpdate("UPDATE bench_probe SET n = n + 1 WHERE id = 1");
    }
  }

  /**
   * One append of {@code batchSize} events to the writer's next stream: {@code appendWithKey} with
   * the aggregate id as idempotency key in the keyed modes, {@code append} otherwise.
   */
  static Object append(AppendState state, WriterState writer) {
    String aggregateId = writer.nextAggregateId();
    StreamId stream = StreamId.of(PostgresEventStoreBenchmark.TYPE, AggregateId.of(aggregateId));
    List<EventEnvelope> events = PostgresEventStoreBenchmark.orderEvents(stream, state.batchSize);
    if (state.writes.keyed) {
      return state.store.appendWithKey(
          stream, events, Version.initial(), IdempotencyKey.of(aggregateId), COMMAND_TYPE);
    }
    return state.store.append(stream, events, Version.initial());
  }

  /**
   * An application's outbox mapping: every event becomes one message, its payload the event as
   * JSON, keyed by the event id and ordered on its stream.
   */
  static final class OrderOutboxMapper implements OutboxEventMapper {

    private final ObjectMapper json = new ObjectMapper();

    @Override
    public List<OutboxEntry> toOutbox(EventEnvelope event) {
      try {
        return List.of(
            OutboxEntry.pending(
                OutboxEntryId.of(event.metadata().eventId().value()),
                json.writeValueAsString(event.event()),
                event.eventType().value(),
                event.streamId()));
      } catch (JsonProcessingException e) {
        throw new IllegalStateException("Cannot map " + event.eventType().value(), e);
      }
    }
  }
}
