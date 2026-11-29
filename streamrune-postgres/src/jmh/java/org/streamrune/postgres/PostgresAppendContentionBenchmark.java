package org.streamrune.postgres;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.postgres.PostgresEventStoreBenchmark.OrderPlaced;

/**
 * Concurrent appends to {@link PostgresEventStore} against a real PostgreSQL: how many appends per
 * second the store commits when 1, 4, 16 or 32 threads append at once, each to streams of its own.
 *
 * <p><b>What it measures.</b> Every append reserves its global offsets from the single row of
 * {@code global_offset_sequence} inside its transaction and holds that row's lock until it commits
 * (see the class javadoc of {@link PostgresEventStore}), so two appends to unrelated streams
 * serialize on the reservation, and the store's append rate has a ceiling that more threads do not
 * raise. {@link PostgresEventStoreBenchmark} times one append on one thread and cannot show it;
 * this benchmark runs the same append on several threads in throughput mode, so the operations per
 * second of the four methods, read side by side, are the store's scaling curve.
 *
 * <p><b>Why every thread has streams of its own.</b> Each operation appends to a new stream whose
 * aggregate id names the thread ({@code writer-<thread>-<n>}), so no two threads ever append to the
 * same stream and no append fails its optimistic-concurrency check. The threads share nothing but
 * the store, the pool and the database; any loss of scaling between one thread and many is the
 * shared offset reservation and the commit it waits for, not contention on a stream. The pool has
 * one connection per thread ({@link BenchmarkDatabase#open(int, String)}), so a thread never waits
 * for a connection.
 *
 * <p><b>Parameters.</b>
 *
 * <ul>
 *   <li>{@code synchronousCommit} {@code on} / {@code off}: the {@code synchronous_commit} every
 *       connection of the pool sets, not the server's. With {@code on} the lock is held through the
 *       WAL flush of the commit; with {@code off} the commit returns before the flush, which shows
 *       how much of the ceiling is the flush and how much the statements inside the lock.
 *   <li>{@code batchSize} 1 / 10: the events of one append. One reservation covers the batch, so
 *       events per second are the operations per second times the batch.
 *   <li>{@code mode}: what the append writes in its transaction besides its events, the store
 *       configured as an application configures it, with the stores the PostgreSQL backend builds
 *       on the {@code DataSource}: {@code plain} (the events only), {@code withKey} ({@code
 *       appendWithKey}, which also claims the command's idempotency key in {@code command_inbox}),
 *       {@code outbox} (a store with the transactional outbox, which also writes one {@code
 *       outbox_events} row per event), {@code audit} (a store with the event audit, which also
 *       writes one {@code event_audit_log} row per event) and {@code all} (the three together,
 *       keyed).
 * </ul>
 *
 * <p>The database is described in {@link BenchmarkDatabase}: the server {@code
 * STREAMRUNE_BENCH_JDBC_URL} names, or a Testcontainers container when it is not set. Each trial
 * gets a fresh schema, and the iteration setup empties the tables the append writes (events,
 * outbox, inbox, audit) and rewinds the counter, so an iteration appends to tables that hold at
 * most what the iteration itself wrote.
 *
 * <p><b>Running it locally.</b> The thread count is part of the method, so one run gives the whole
 * curve:
 *
 * <pre>{@code
 * ./gradlew :streamrune-postgres:jmh -PjmhIncludes=PostgresAppendContentionBenchmark
 * }</pre>
 *
 * <p>{@code -PjmhIncludes} is a regular expression over the benchmark names, so it also picks
 * thread counts, for example only the one- and sixteen-thread methods:
 *
 * <pre>{@code
 * ./gradlew :streamrune-postgres:jmh '-PjmhIncludes=PostgresAppendContentionBenchmark.appendThreads(01|16)'
 * }</pre>
 *
 * <p>The annotations give a local run its settings. The nightly run ({@code -PbenchCi}, root build)
 * measures average time per operation instead, which on N threads is the latency of one append
 * while N threads append; it runs the one- and four-thread methods with {@code synchronousCommit}
 * {@code on} and the modes {@code plain} and {@code all}, to keep the nightly short. {@code
 * PostgresAppendContentionBenchmarkSmokeTest} runs every mode outside the harness, as part of
 * {@code check}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 2, time = 3)
@Measurement(iterations = 3, time = 5)
@Fork(1)
public class PostgresAppendContentionBenchmark {

  /** The command type the keyed modes record in {@code command_inbox}. */
  static final String COMMAND_TYPE = "PlaceOrder";

  /** What an append writes in its transaction besides its events: the {@code mode} parameter. */
  enum Writes {
    PLAIN("plain", false, false, false),
    WITH_KEY("withKey", true, false, false),
    OUTBOX("outbox", false, true, false),
    AUDIT("audit", false, false, true),
    ALL("all", true, true, true);

    final String name;
    final boolean keyed;
    final boolean outbox;
    final boolean audit;

    Writes(String name, boolean keyed, boolean outbox, boolean audit) {
      this.name = name;
      this.keyed = keyed;
      this.outbox = outbox;
      this.audit = audit;
    }

    static Writes of(String name) {
      for (Writes writes : values()) {
        if (writes.name.equals(name)) {
          return writes;
        }
      }
      throw new IllegalArgumentException("Unknown mode " + name);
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
    public String mode;

    Writes writes;
    BenchmarkDatabase database;
    EventStore store;

    @Setup(Level.Trial)
    public void openDatabase(BenchmarkParams params) {
      openDatabase(params.getThreads());
    }

    /** Opens the database with one connection per writer thread and builds the store. */
    void openDatabase(int writers) {
      writes = Writes.of(mode);
      database = BenchmarkDatabase.open(writers, synchronousCommit);
      // The inbox, outbox and audit stores as the PostgreSQL backend builds them for an
      // application: each on the DataSource alone, the outbox with its default claim lease and
      // ordering; the factory setters are the ones the backend's event store factory calls.
      var dataSource = database.dataSource();
      PostgresEventStoreFactory factory =
          database.factory(
              SimpleEventTypeRegistry.builder().registerEvent(OrderPlaced.class).build());
      if (writes.keyed) {
        factory.commandInbox(new PostgresCommandInbox(dataSource));
      }
      if (writes.outbox) {
        factory
            .outboxStore(new PostgresOutboxStore(dataSource))
            .outboxEventMapper(new OrderOutboxMapper());
      }
      if (writes.audit) {
        factory.eventAuditStore(new PostgresEventAuditStore(dataSource));
      }
      store = factory.create();
    }

    @Setup(Level.Iteration)
    public void startIteration() {
      database.clearEvents();
    }

    @TearDown(Level.Trial)
    public void closeDatabase() {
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
