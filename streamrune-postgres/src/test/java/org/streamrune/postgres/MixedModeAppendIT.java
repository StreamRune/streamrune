package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Four store instances ("replicas") on one PostgreSQL, two in single-flight mode and two in
 * group-commit mode, sharing the global write lane, each with a command inbox, an outbox and an
 * event audit store, appending concurrently (own streams, hot streams, keyed appends whose key is
 * presented on two replicas at once) while readers page the global stream.
 *
 * <p>Checked: dense, commit-ordered offsets (no reader ever sees an offset without every lower
 * one), per-stream versions, each acknowledged append at exactly its offsets, nothing stored for a
 * refused append, one inbox row per key and one answer per key, outbox {@code seq} in offset order,
 * one audit row and one outbox row per event. The second test also ends random backends and then
 * checks that each append is stored whole, with its inbox, outbox and audit rows, or not at all.
 */
@Testcontainers
@Timeout(900)
class MixedModeAppendIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("mixed_mode_append");

  public record Mark(String value) implements DomainEvent {}

  private static final EventType MARK = EventType.of("Mark");
  private static final AggregateType TYPE = AggregateType.of("mixed");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(MARK, Mark.class).build();
  private static final String APP = "mixed-mode-replica";

  static PGSimpleDataSource real;
  static HikariDataSource helper;

  record Replica(int id, AppendMode mode, HikariDataSource pool, PostgresEventStore store) {}

  enum Kind {
    STORED,
    REPLAY,
    CONFLICT,
    UNKNOWN
  }

  record Attempt(
      Kind kind,
      int replica,
      StreamId stream,
      long expected,
      List<String> eventIds,
      List<Long> offsets,
      long finalVersion,
      String key) {}

  private final List<Replica> replicas = new ArrayList<>();
  private final Queue<Attempt> attempts = new ConcurrentLinkedQueue<>();
  private final Queue<Throwable> unexpected = new ConcurrentLinkedQueue<>();
  private final Queue<String> readerViolations = new ConcurrentLinkedQueue<>();
  private final AtomicBoolean writersDone = new AtomicBoolean();
  private final AtomicLong readerSeen = new AtomicLong();
  private ExecutorService threads;

  @BeforeAll
  static void schema() {
    real = new PGSimpleDataSource();
    real.setUrl(PG.getJdbcUrl());
    real.setUser(PG.getUsername());
    real.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(real, TYPES).create();
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(16);
    config.setConnectionTimeout(30_000);
    helper = new HikariDataSource(config);
  }

  @BeforeEach
  void fresh() throws SQLException {
    execute(
        "TRUNCATE event_stream, command_inbox, outbox_events, event_audit_log",
        "ALTER SEQUENCE outbox_events_seq_seq RESTART");
    AppendMode[] modes = {
      AppendMode.SINGLE_FLIGHT,
      AppendMode.GROUP_COMMIT,
      AppendMode.SINGLE_FLIGHT,
      AppendMode.GROUP_COMMIT
    };
    for (int i = 0; i < modes.length; i++) {
      HikariDataSource pool = pool(12);
      replicas.add(new Replica(i, modes[i], pool, store(pool, modes[i])));
    }
    threads = Executors.newVirtualThreadPerTaskExecutor();
  }

  @AfterEach
  void close() {
    threads.shutdownNow();
    for (Replica replica : replicas) {
      replica.store().close();
      replica.pool().close();
    }
  }

  @Test
  void mixedModes_fourReplicas_offsetsVersionsKeysOutboxAudit() throws Exception {
    run(false);
  }

  @Test
  void mixedModes_fourReplicas_backendsKilled_eachAppendWholeOrNotAtAll() throws Exception {
    run(true);
  }

  /** The same with a kill every 20 ms and three times the load, four times over. */
  @org.junit.jupiter.api.RepeatedTest(4)
  void mixedModes_fourReplicas_backendsKilledOften_eachAppendWholeOrNotAtAll() throws Exception {
    killIntervalMillis = 20;
    scale = 3;
    run(true);
  }

  private long killIntervalMillis = 150;
  private int scale = 1;

  private void run(boolean kill) throws Exception {
    int ownWriters = 3;
    int hotWriters = 3;
    int ownAppends = (kill ? 120 : 200) * scale;
    int hotAppends = (kill ? 60 : 100) * scale;
    int keysPerPair = (kill ? 60 : 120) * scale;
    List<Future<?>> writers = new ArrayList<>();
    for (Replica replica : replicas) {
      for (int w = 0; w < ownWriters; w++) {
        StreamId own = stream("own-" + replica.id() + "-" + w);
        writers.add(threads.submit(() -> ownStream(replica, own, ownAppends, kill)));
      }
      for (int w = 0; w < hotWriters; w++) {
        StreamId hot = stream("hot-" + w % 2);
        writers.add(threads.submit(() -> hotStream(replica, hot, hotAppends, kill)));
      }
    }
    // Keyed pairs: the two threads of a pair present the same keys, on two replicas, at once.
    for (int p = 0; p < replicas.size(); p++) {
      Replica a = replicas.get(p);
      Replica b = replicas.get((p + 1) % replicas.size());
      CyclicBarrier together = new CyclicBarrier(2);
      int pair = p;
      writers.add(threads.submit(() -> keyed(a, pair, keysPerPair, together, kill)));
      writers.add(threads.submit(() -> keyed(b, pair, keysPerPair, together, kill)));
    }
    Future<?> storeReader = threads.submit(() -> storeReader(replicas.get(0), kill));
    Future<?> sqlReader = threads.submit(this::sqlReader);
    Future<?> killer = kill ? threads.submit(this::killer) : null;

    for (Future<?> writer : writers) {
      writer.get(600, TimeUnit.SECONDS);
    }
    writersDone.set(true);
    if (killer != null) {
      killer.get(30, TimeUnit.SECONDS);
    }
    storeReader.get(120, TimeUnit.SECONDS);
    sqlReader.get(120, TimeUnit.SECONDS);

    assertThat(unexpected).as("unexpected failures").isEmpty();
    assertThat(readerViolations).as("a reader saw an offset without every lower one").isEmpty();
    verify(kill);
  }

  // ---------------------------------------------------------------- writers

  private Void ownStream(Replica replica, StreamId stream, int appends, boolean kill) {
    long head = 0;
    for (int i = 0; i < appends; i++) {
      int count = 1 + ThreadLocalRandom.current().nextInt(3);
      List<EventEnvelope> events = events(stream, head, count);
      try {
        AppendResult result = replica.store().append(stream, events, new Version(head));
        attempts.add(stored(replica, stream, head, events, result.globalOffsets(), null));
        head += count;
      } catch (OptimisticLockException conflict) {
        // Only after an unknown outcome that was in fact stored: the head moved without us.
        if (!kill) {
          unexpected.add(conflict);
        }
        attempts.add(attempt(Kind.CONFLICT, replica, stream, head, events, null));
        head = headOf(stream);
      } catch (RuntimeException failure) {
        failed(failure, replica, stream, head, events, null, kill);
        head = headOf(stream);
      }
    }
    return null;
  }

  private Void hotStream(Replica replica, StreamId stream, int appends, boolean kill) {
    for (int i = 0; i < appends; ) {
      long head = headOf(stream);
      List<EventEnvelope> events = events(stream, head, 1);
      try {
        AppendResult result = replica.store().append(stream, events, new Version(head));
        attempts.add(stored(replica, stream, head, events, result.globalOffsets(), null));
        i++;
      } catch (OptimisticLockException conflict) {
        attempts.add(attempt(Kind.CONFLICT, replica, stream, head, events, null));
      } catch (RuntimeException failure) {
        failed(failure, replica, stream, head, events, null, kill);
        i++;
      }
    }
    return null;
  }

  private Void keyed(Replica replica, int pair, int keys, CyclicBarrier together, boolean kill) {
    for (int i = 0; i < keys; i++) {
      String key = "key-" + pair + "-" + i;
      StreamId stream = stream("keyed-" + pair + "-" + i % 7);
      try {
        together.await(20, TimeUnit.SECONDS);
      } catch (InterruptedException | BrokenBarrierException | TimeoutException e) {
        together.reset();
      }
      for (int tries = 0; tries < 200; tries++) {
        long head = headOf(stream);
        int count = 1 + ThreadLocalRandom.current().nextInt(2);
        List<EventEnvelope> events = events(stream, head, count);
        try {
          IdempotentAppendResult result =
              replica
                  .store()
                  .appendWithKey(stream, events, new Version(head), IdempotencyKey.of(key), "Cmd");
          List<Long> offsets = result.globalOffsets().stream().map(GlobalOffset::value).toList();
          attempts.add(
              new Attempt(
                  result.alreadyApplied() ? Kind.REPLAY : Kind.STORED,
                  replica.id(),
                  stream,
                  head,
                  ids(events),
                  offsets,
                  result.finalVersion().value(),
                  key));
          break;
        } catch (OptimisticLockException conflict) {
          attempts.add(attempt(Kind.CONFLICT, replica, stream, head, events, key));
        } catch (RuntimeException failure) {
          failed(failure, replica, stream, head, events, key, kill);
          // Sent again under the same key: answered from the claim, or stored now.
        }
      }
    }
    return null;
  }

  private void failed(
      RuntimeException failure,
      Replica replica,
      StreamId stream,
      long head,
      List<EventEnvelope> events,
      String key,
      boolean kill) {
    if (!kill || !(failure instanceof EventStoreException)) {
      unexpected.add(failure);
    }
    attempts.add(attempt(Kind.UNKNOWN, replica, stream, head, events, key));
  }

  // ---------------------------------------------------------------- readers and the killer

  /** Pages the global stream through a store; each page must continue exactly where it left off. */
  private Void storeReader(Replica replica, boolean kill) {
    long after = 0;
    long idleSince = -1;
    while (true) {
      List<EventEnvelope> page;
      try {
        page = replica.store().readGlobalStream(GlobalOffset.of(after), 200);
      } catch (EventStoreException e) {
        if (!kill) {
          unexpected.add(e);
          return null;
        }
        continue;
      }
      for (EventEnvelope event : page) {
        long offset = event.globalOffset().value();
        if (offset != after + 1) {
          readerViolations.add("store reader: after " + after + " came " + offset);
        }
        after = offset;
      }
      readerSeen.set(after);
      if (page.isEmpty() && writersDone.get()) {
        if (idleSince < 0) {
          idleSince = System.nanoTime();
        } else if (System.nanoTime() - idleSince > TimeUnit.SECONDS.toNanos(2)) {
          return null;
        }
      } else {
        idleSince = -1;
      }
    }
  }

  /** One statement: the committed offsets above a mark are always a dense run from mark + 1. */
  private Void sqlReader() {
    long after = 0;
    try (Connection conn = real.getConnection()) {
      while (true) {
        boolean done = writersDone.get();
        try (var ps =
            conn.prepareStatement(
                "SELECT count(*), coalesce(min(global_offset), 0), coalesce(max(global_offset), 0)"
                    + " FROM event_stream WHERE global_offset > ?")) {
          ps.setLong(1, after);
          try (ResultSet rs = ps.executeQuery()) {
            rs.next();
            long count = rs.getLong(1);
            long min = rs.getLong(2);
            long max = rs.getLong(3);
            if (count > 0) {
              if (min != after + 1 || max != after + count) {
                readerViolations.add(
                    "sql reader: above "
                        + after
                        + " count="
                        + count
                        + " min="
                        + min
                        + " max="
                        + max);
              }
              after = max;
            }
          }
        }
        if (done) {
          return null;
        }
      }
    } catch (SQLException e) {
      unexpected.add(e);
      return null;
    }
  }

  /** Ends one active backend of the replicas' pools every 150 ms until the writers are done. */
  private Void killer() {
    int killed = 0;
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement()) {
      while (!writersDone.get()) {
        try (ResultSet rs =
            st.executeQuery(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                    + " WHERE application_name = '"
                    + APP
                    + "' AND state <> 'idle' AND pid <> pg_backend_pid()"
                    + " ORDER BY random() LIMIT 1")) {
          if (rs.next()) {
            killed++;
          }
        }
        Thread.sleep(killIntervalMillis);
      }
    } catch (SQLException e) {
      unexpected.add(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    System.out.println("mixed modes: killed backends: " + killed);
    return null;
  }

  // ---------------------------------------------------------------- verification

  record Row(long offset, String stream, long version, String eventId) {}

  private void verify(boolean kill) throws SQLException {
    List<Row> rows = new ArrayList<>();
    Map<String, Row> byEventId = new HashMap<>();
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT global_offset, aggregate_id, version, metadata->>'eventId'"
                    + " FROM event_stream ORDER BY global_offset")) {
      while (rs.next()) {
        Row row = new Row(rs.getLong(1), rs.getString(2), rs.getLong(3), rs.getString(4));
        rows.add(row);
        assertThat(row.eventId()).as("event id of offset %s", row.offset()).isNotNull();
        assertThat(byEventId.put(row.eventId(), row)).as("event id stored once").isNull();
      }
    }
    int total = rows.size();
    assertThat(total).isPositive();
    // 1. dense offsets
    for (int i = 0; i < total; i++) {
      assertThat(rows.get(i).offset()).as("offset at position %s", i).isEqualTo(i + 1L);
    }
    assertThat(scalar("SELECT max(global_offset) FROM event_stream")).isEqualTo(total);
    assertThat(readerSeen.get()).as("the store reader read to the end").isEqualTo(total);
    // 2. per-stream versions 1..n
    assertThat(
            column(
                "SELECT aggregate_id FROM event_stream GROUP BY aggregate_type, aggregate_id"
                    + " HAVING max(version) <> count(*) OR min(version) <> 1"))
        .isEmpty();

    // 3./4. attempts
    Set<String> accounted = new HashSet<>();
    Map<String, List<Attempt>> byKey = new HashMap<>();
    int stored = 0;
    int unknown = 0;
    int unknownStored = 0;
    for (Attempt attempt : attempts) {
      if (attempt.key() != null) {
        byKey.computeIfAbsent(attempt.key(), k -> new ArrayList<>()).add(attempt);
      }
      switch (attempt.kind()) {
        case STORED -> {
          stored++;
          assertThat(attempt.offsets()).hasSize(attempt.eventIds().size());
          for (int i = 0; i < attempt.eventIds().size(); i++) {
            Row row = byEventId.get(attempt.eventIds().get(i));
            assertThat(row).as("acknowledged event %s", attempt).isNotNull();
            assertThat(row.offset())
                .as("offset of %s", attempt)
                .isEqualTo(attempt.offsets().get(i));
            assertThat(row.version()).isEqualTo(attempt.expected() + 1 + i);
            assertThat(row.stream()).isEqualTo(attempt.stream().aggregateId().value());
            accounted.add(row.eventId());
          }
          assertThat(attempt.finalVersion())
              .isEqualTo(attempt.expected() + attempt.eventIds().size());
        }
        case CONFLICT, REPLAY -> {
          for (String id : attempt.eventIds()) {
            assertThat(byEventId).as("nothing of %s is stored", attempt).doesNotContainKey(id);
          }
        }
        case UNKNOWN -> {
          unknown++;
          long found = attempt.eventIds().stream().filter(byEventId::containsKey).count();
          assertThat(found)
              .as("unknown %s: whole or not at all", attempt)
              .isIn(0L, (long) attempt.eventIds().size());
          if (found > 0) {
            unknownStored++;
            for (int i = 0; i < attempt.eventIds().size(); i++) {
              Row row = byEventId.get(attempt.eventIds().get(i));
              assertThat(row.version()).isEqualTo(attempt.expected() + 1 + i);
              assertThat(row.offset())
                  .isEqualTo(byEventId.get(attempt.eventIds().get(0)).offset() + i);
              accounted.add(row.eventId());
            }
          }
        }
      }
    }
    assertThat(byEventId.keySet()).as("every stored event is an attempt's").isEqualTo(accounted);
    if (!kill) {
      assertThat(unknown).isZero();
    }

    // 5. keys: one row per key, one stored attempt per key, every replay answers with its offsets
    Map<String, long[]> inbox = new HashMap<>();
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT idempotency_key, final_version, event_count, aggregate_id"
                    + " FROM command_inbox")) {
      while (rs.next()) {
        inbox.put(rs.getString(1), new long[] {rs.getLong(2), rs.getLong(3)});
      }
    }
    CommandInbox finder = new PostgresCommandInbox(real);
    for (Map.Entry<String, List<Attempt>> entry : byKey.entrySet()) {
      String key = entry.getKey();
      List<Attempt> of = entry.getValue();
      List<Attempt> winners =
          of.stream()
              .filter(
                  a ->
                      a.kind() == Kind.STORED
                          || (a.kind() == Kind.UNKNOWN
                              && !a.eventIds().isEmpty()
                              && byEventId.containsKey(a.eventIds().get(0))))
              .toList();
      assertThat(winners).as("exactly one append stored under %s: %s", key, of).hasSize(1);
      Attempt winner = winners.get(0);
      List<Long> winnerOffsets =
          winner.eventIds().stream().map(id -> byEventId.get(id).offset()).toList();
      long[] row = inbox.get(key);
      assertThat(row).as("inbox row of %s", key).isNotNull();
      assertThat(row[0]).isEqualTo(winner.expected() + winner.eventIds().size());
      assertThat(row[1]).isEqualTo(winner.eventIds().size());
      for (Attempt a : of) {
        if (a.kind() == Kind.REPLAY) {
          assertThat(a.offsets()).as("replay of %s", key).isEqualTo(winnerOffsets);
          assertThat(a.finalVersion()).isEqualTo(row[0]);
        }
      }
      var found = finder.find(IdempotencyKey.of(key)).orElseThrow();
      assertThat(found.globalOffsets().stream().map(GlobalOffset::value).toList())
          .as("offsets the inbox derives from the stream for %s", key)
          .isEqualTo(winnerOffsets);
    }
    assertThat(inbox.keySet()).as("every claim is a presented key's").isEqualTo(byKey.keySet());

    // 6. outbox: one row per event, seq in offset order
    assertThat(scalar("SELECT count(*) FROM outbox_events")).isEqualTo(total);
    List<Long> seqs =
        longs(
            "SELECT o.seq FROM event_stream e JOIN outbox_events o"
                + " ON o.entry_id = 'ob-' || (e.metadata->>'eventId') ORDER BY e.global_offset");
    assertThat(seqs).hasSize(total);
    for (int i = 1; i < seqs.size(); i++) {
      assertThat(seqs.get(i)).as("outbox seq at offset %s", i + 1).isGreaterThan(seqs.get(i - 1));
    }
    // 7. audit: one row per event, mirroring it
    assertThat(scalar("SELECT count(*) FROM event_audit_log")).isEqualTo(total);
    assertThat(
            scalar(
                "SELECT count(*) FROM event_audit_log a JOIN event_stream e"
                    + " ON a.event_id = e.metadata->>'eventId' AND a.version = e.version"
                    + " AND a.aggregate_id = e.aggregate_id AND a.aggregate_type = e.aggregate_type"))
        .isEqualTo(total);
    System.out.printf(
        "mixed modes: kill=%s events=%d attempts=%d stored=%d unknown=%d unknownStored=%d keys=%d%n",
        kill, total, attempts.size(), stored, unknown, unknownStored, byKey.size());
  }

  // ---------------------------------------------------------------- helpers

  private Attempt stored(
      Replica replica,
      StreamId stream,
      long head,
      List<EventEnvelope> events,
      List<GlobalOffset> offsets,
      String key) {
    return new Attempt(
        Kind.STORED,
        replica.id(),
        stream,
        head,
        ids(events),
        offsets.stream().map(GlobalOffset::value).toList(),
        head + events.size(),
        key);
  }

  private static Attempt attempt(
      Kind kind,
      Replica replica,
      StreamId stream,
      long head,
      List<EventEnvelope> events,
      String key) {
    return new Attempt(kind, replica.id(), stream, head, ids(events), List.of(), -1, key);
  }

  private static List<String> ids(List<EventEnvelope> events) {
    return events.stream().map(e -> e.metadata().eventId().value()).toList();
  }

  private static StreamId stream(String id) {
    return StreamId.of(TYPE, new AggregateId(id));
  }

  private static List<EventEnvelope> events(StreamId stream, long head, int count) {
    List<EventEnvelope> events = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      events.add(
          new EventEnvelope(
              GlobalOffset.initial(),
              stream,
              new Version(head + 1 + i),
              MARK,
              new Mark("m"),
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  CorrelationId.of(UUID.randomUUID().toString()),
                  null,
                  null,
                  Instant.now())));
    }
    return events;
  }

  private static PostgresEventStore store(HikariDataSource pool, AppendMode mode) {
    return PostgresEventStore.builder()
        .dataSource(pool)
        .typeRegistry(TYPES)
        .commandInbox(new PostgresCommandInbox(pool))
        .outboxStore(new PostgresOutboxStore(pool))
        .outboxEventMapper(
            event ->
                List.of(
                    OutboxEntry.pending(
                        OutboxEntryId.of("ob-" + event.metadata().eventId().value()),
                        "{\"e\":1}",
                        "Mark",
                        event.streamId())))
        .eventAuditStore(new PostgresEventAuditStore(pool))
        .statementTimeout(Duration.ofSeconds(20))
        .appendMode(mode)
        .build();
  }

  private static HikariDataSource pool(int size) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(size);
    config.setConnectionTimeout(20_000);
    config.addDataSourceProperty("ApplicationName", APP);
    return new HikariDataSource(config);
  }

  private long headOf(StreamId stream) {
    while (true) {
      try (Connection conn = helper.getConnection();
          var ps =
              conn.prepareStatement(
                  "SELECT coalesce(max(version), 0) FROM event_stream"
                      + " WHERE aggregate_type = ? AND aggregate_id = ?")) {
        ps.setString(1, stream.aggregateType().value());
        ps.setString(2, stream.aggregateId().value());
        try (ResultSet rs = ps.executeQuery()) {
          rs.next();
          return rs.getLong(1);
        }
      } catch (SQLException e) {
        unexpected.add(e);
        throw new IllegalStateException(e);
      }
    }
  }

  private static long scalar(String sql) throws SQLException {
    return longs(sql).get(0);
  }

  private static List<Long> longs(String sql) throws SQLException {
    List<Long> values = new ArrayList<>();
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      while (rs.next()) {
        values.add(rs.getLong(1));
      }
    }
    return values;
  }

  private static List<String> column(String sql) throws SQLException {
    List<String> values = new ArrayList<>();
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      while (rs.next()) {
        values.add(rs.getString(1));
      }
    }
    return values;
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement()) {
      for (String sql : statements) {
        st.execute(sql);
      }
    }
  }
}
