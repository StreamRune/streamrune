package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class PostgresEventStoreAppendWithKeyTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("appendwithkey_test");

  static PGSimpleDataSource dataSource;
  static ObjectMapper objectMapper;
  static EventTypeRegistry typeRegistry;

  PostgresCommandInbox commandInbox;
  PostgresEventStore store;
  private final RecordingStreamRuneMetrics metrics = new RecordingStreamRuneMetrics();

  record TestEvent(String value) implements DomainEvent {}

  @BeforeAll
  static void setUpSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    objectMapper = new ObjectMapper();
    objectMapper.registerModule(new JavaTimeModule());
    typeRegistry =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return TestEvent.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return null;
          }
        };
    Flyway.configure()
        .dataSource(dataSource)
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .load()
        .migrate();
  }

  @BeforeEach
  void setUp() throws Exception {
    commandInbox = new PostgresCommandInbox(dataSource);
    store =
        PostgresEventStore.builder()
            .dataSource(dataSource)
            .objectMapper(objectMapper)
            .typeRegistry(typeRegistry)
            .commandInbox(commandInbox)
            .metrics(metrics)
            .buildAfterCryptoCheck();
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM event_stream");
      stmt.execute("DELETE FROM command_inbox");
    }
  }

  private EventEnvelope envelope(StreamId streamId, long version) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        streamId,
        new Version(version),
        new EventType("TestEvent"),
        new TestEvent("v" + version),
        new EventMetadata(
            EventId.of("evt-v" + version),
            CommandId.of("cmd-v" + version),
            null,
            CorrelationId.of("corr-1"),
            null,
            null,
            Instant.now()));
  }

  @Test
  void multiEventConflict_throwsOptimisticLock_andBurnsNoOffset() throws Exception {
    // Same as the unkeyed path: a real aggregate emits 2+ events. With a DIFFERENT idempotency
    // key (so the inbox claim succeeds) but a conflicting (stale) expectedVersion, appendWithKey
    // must map the conflict to OptimisticLockException (retryable) NOT EventStoreException
    // (dead-lettered → an unkeyed DLQ replay re-appends duplicate events), and burn no global
    // offset. The head check refuses the expected version before an event is inserted.
    StreamId streamId = TestStreams.stream("keyed-multi-conflict");
    // Seed to version 1 under key-seed (records the offset it took).
    IdempotentAppendResult seed =
        store.appendWithKey(
            streamId,
            List.of(envelope(streamId, 1)),
            Version.initial(),
            IdempotencyKey.of("key-seed"),
            "TestCommand");
    long seedOffset = seed.globalOffsets().getFirst().value();

    // A 3-event batch at the SAME expectedVersion=initial under a NEW key: the claim succeeds, then
    // the head check refuses the batch.
    assertThrows(
        OptimisticLockException.class,
        () ->
            store.appendWithKey(
                streamId,
                List.of(envelope(streamId, 1), envelope(streamId, 2), envelope(streamId, 3)),
                Version.initial(),
                IdempotencyKey.of("key-conflict"),
                "TestCommand"),
        "a multi-event keyed batch conflict must map to OptimisticLockException, not"
            + " EventStoreException");

    // The failed batch reserved 3 offsets then rolled back; they must be reused, so the next append
    // takes exactly seedOffset+1 — the conflict burned no global offset.
    IdempotentAppendResult next =
        store.appendWithKey(
            streamId,
            List.of(envelope(streamId, 2)),
            new Version(1),
            IdempotencyKey.of("key-next"),
            "TestCommand");
    assertEquals(
        seedOffset + 1,
        next.globalOffsets().getFirst().value(),
        "the conflicting keyed batch must burn no global offset");

    // The rolled-back claim must not persist either: exactly the two committed events for this
    // stream.
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT COUNT(*) FROM event_stream WHERE aggregate_type = ? AND aggregate_id = ?")) {
      ps.setString(1, streamId.aggregateType().value());
      ps.setString(2, streamId.aggregateId().value());
      try (var rs = ps.executeQuery()) {
        rs.next();
        assertEquals(
            2,
            rs.getLong(1),
            "only the two successful appends committed; the conflict rolled back");
      }
    }
  }

  @Test
  @Timeout(60)
  void concurrentAppendsWithSameKey_appendOnce_loserReturnsWinnersOffsets() throws Exception {
    // The headline exactly-once idempotency guarantee, RACED for real against Postgres (every other
    // appendWithKey test drives the loser branch with a PRE-COMMITTED inbox row — sequential, never
    // two concurrent appendWithKey calls). Two threads released simultaneously by a latch call
    // appendWithKey with the SAME key/stream/event. The production semantics (PostgresEventStore
    // .appendWithKey: the loser's flight is refused while the winner holds the key's lock and is
    // sent
    // again, then it finds the key claimed and reads back the winner's durable offsets on a fresh
    // connection) must yield: EXACTLY ONE winner
    // (alreadyApplied==false with real offsets), EXACTLY ONE loser (alreadyApplied==true carrying
    // the SAME globalOffsets()/finalVersion() as the winner), one stream row, and no exception.
    StreamId streamId = TestStreams.stream("stream-race");
    IdempotencyKey key = IdempotencyKey.of("cmd-race-1");
    int threads = 2;

    var startLatch = new CountDownLatch(1);
    var readyLatch = new CountDownLatch(threads);
    var results = new ConcurrentLinkedQueue<IdempotentAppendResult>();
    var errors = new ConcurrentLinkedQueue<Throwable>();
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int i = 0; i < threads; i++) {
        pool.submit(
            () -> {
              readyLatch.countDown();
              try {
                startLatch.await();
                results.add(
                    store.appendWithKey(
                        streamId,
                        List.of(envelope(streamId, 1)),
                        Version.initial(),
                        key,
                        "TestCommand"));
              } catch (Throwable t) {
                errors.add(t);
              }
            });
      }
      assertTrue(readyLatch.await(10, TimeUnit.SECONDS), "both threads should be ready");
      startLatch.countDown(); // release both into the appendWithKey race simultaneously
      pool.shutdown();
      assertTrue(
          pool.awaitTermination(30, TimeUnit.SECONDS), "both appendWithKey calls must finish");
    } finally {
      pool.shutdownNow();
    }

    assertTrue(
        errors.isEmpty(), () -> "no exception expected from a same-key race, got: " + errors);
    assertEquals(threads, results.size());

    List<IdempotentAppendResult> winners =
        results.stream().filter(r -> !r.alreadyApplied()).toList();
    List<IdempotentAppendResult> losers =
        results.stream().filter(IdempotentAppendResult::alreadyApplied).toList();
    assertEquals(1, winners.size(), "exactly one thread must win the key (alreadyApplied==false)");
    assertEquals(1, losers.size(), "exactly one thread must lose the key (alreadyApplied==true)");

    IdempotentAppendResult winner = winners.getFirst();
    IdempotentAppendResult loser = losers.getFirst();
    assertEquals(1, winner.globalOffsets().size(), "the winner appended exactly one event");
    assertEquals(new Version(1), winner.finalVersion());
    assertEquals(
        winner.globalOffsets(),
        loser.globalOffsets(),
        "the loser must return the winner's durable global offsets, read on a fresh connection");
    assertEquals(
        winner.finalVersion(), loser.finalVersion(), "the loser must return the winner's version");

    assertEquals(
        1, streamRowCount(streamId), "exactly one stream row — the event was appended once");
  }

  @Test
  @Timeout(60)
  void concurrentAppendsSameKey_winnerRollsBack_loserWins() throws Exception {
    // The inverse branch: a winner claims the key but its transaction ABORTS (e.g. its event insert
    // hits a 23505, rolling the inbox claim back with it), so the waiting loser must then claim the
    // key and append — an uncommitted-then-rolled-back claim leaves the key acquirable, and the
    // loser never hits the "Inbox conflict but no row found" dead-end.
    //
    // The winner is a manually-controlled transaction with what a keyed append holds: the key's
    // lock
    // and the uncommitted inbox row. The loser's flight is refused and sent again until the winner
    // rolls back — exactly the DB state a 23505-aborted appendWithKey leaves behind.
    StreamId streamId = TestStreams.stream("stream-rollback-race");
    IdempotencyKey key = IdempotencyKey.of("cmd-rollback-race-1");

    try (Connection winnerConn = dataSource.getConnection()) {
      winnerConn.setAutoCommit(false);
      claimUncommitted(winnerConn, key, streamId);

      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<IdempotentAppendResult> loser =
            pool.submit(
                () ->
                    store.appendWithKey(
                        streamId,
                        List.of(envelope(streamId, 1)),
                        Version.initial(),
                        key,
                        "TestCommand"));

        Awaitility.await()
            .atMost(Duration.ofSeconds(15))
            .until(() -> metrics.total(MetricNames.EVENTS_APPEND_RETRIES) >= 2);

        // Winner aborts: its whole tx (including the claim) rolls back — the 23505-rollback case.
        winnerConn.rollback();

        // The loser's next flight claims the key and appends via the winner branch — NOT the
        // claim-lost path.
        IdempotentAppendResult loserResult = loser.get(15, TimeUnit.SECONDS);
        assertFalse(
            loserResult.alreadyApplied(), "the loser wins the key after the winner rolled back");
        assertEquals(1, loserResult.globalOffsets().size(), "the loser appended exactly one event");
        assertEquals(new Version(1), loserResult.finalVersion());
      } finally {
        pool.shutdownNow();
      }
    }

    // The key is NOT permanently blocked: a subsequent append with the same key is now deduped
    // against the loser's now-committed result (alreadyApplied==true, carrying its offsets).
    IdempotentAppendResult dedup =
        store.appendWithKey(
            streamId, List.of(envelope(streamId, 1)), Version.initial(), key, "TestCommand");
    assertTrue(dedup.alreadyApplied(), "the committed key must dedup a later same-key append");
    assertFalse(dedup.globalOffsets().isEmpty(), "dedup returns the loser's committed offsets");

    assertEquals(1, streamRowCount(streamId), "exactly one stream row — the loser appended once");
  }

  @Test
  void appendWithKeyForcedConflictReturnsAlreadyApplied() throws Exception {
    StreamId streamId = TestStreams.stream("stream-conflict");
    IdempotencyKey key = IdempotencyKey.of("cmd-conflict-1");

    // Pre-insert the key directly (simulates the winner finishing first)
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "INSERT INTO command_inbox"
                    + " (idempotency_key, command_type, aggregate_type, aggregate_id, final_version,"
                    + " event_count) VALUES (?, 'TestCommand', ?, ?, 1, 0)")) {
      ps.setString(1, key.value());
      ps.setString(2, streamId.aggregateType().value());
      ps.setString(3, streamId.aggregateId().value());
      ps.executeUpdate();
    }

    IdempotentAppendResult result =
        store.appendWithKey(
            streamId, List.of(envelope(streamId, 1)), Version.initial(), key, "TestCommand");

    assertTrue(result.alreadyApplied());
    assertTrue(result.globalOffsets().isEmpty());

    // No events appended
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT COUNT(*) FROM event_stream WHERE aggregate_type = ? AND aggregate_id = ?")) {
      ps.setString(1, streamId.aggregateType().value());
      ps.setString(2, streamId.aggregateId().value());
      try (var rs = ps.executeQuery()) {
        rs.next();
        assertEquals(0, rs.getLong(1));
      }
    }
  }

  @Test
  void claimLoser_releasesAppendConnection_beforeInboxLookup() throws Exception {
    StreamId streamId = TestStreams.stream("stream-conflict-pool-starve");
    IdempotencyKey key = IdempotencyKey.of("cmd-conflict-pool-starve-1");

    // Pre-insert the key directly (simulates the winner finishing first) — forces
    // appendWithKey down the claim-loser path, mirroring
    // appendWithKeyForcedConflictReturnsAlreadyApplied.
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "INSERT INTO command_inbox"
                    + " (idempotency_key, command_type, aggregate_type, aggregate_id, final_version,"
                    + " event_count) VALUES (?, 'TestCommand', ?, ?, 1, 0)")) {
      ps.setString(1, key.value());
      ps.setString(2, streamId.aggregateType().value());
      ps.setString(3, streamId.aggregateId().value());
      ps.executeUpdate();
    }

    // A single-connection pool: if appendWithKey still held the append connection while
    // commandInbox.find() (which grabs its own connection from the SAME pool) ran, the pool
    // would have zero connections left and find() would block until connectionTimeout, then
    // throw. With the fix, the loser releases its connection before find() runs, so a pool of
    // size 1 is enough for both to complete.
    var hikariConfig = new HikariConfig();
    hikariConfig.setJdbcUrl(PG.getJdbcUrl());
    hikariConfig.setUsername(PG.getUsername());
    hikariConfig.setPassword(PG.getPassword());
    hikariConfig.setMaximumPoolSize(1);
    hikariConfig.setMinimumIdle(1);
    hikariConfig.setConnectionTimeout(2_000);
    hikariConfig.setPoolName("starve-test-" + System.nanoTime());

    try (HikariDataSource smallPool = new HikariDataSource(hikariConfig)) {
      PostgresCommandInbox smallPoolInbox = new PostgresCommandInbox(smallPool);
      PostgresEventStore smallPoolStore =
          PostgresEventStore.builder()
              .dataSource(smallPool)
              .objectMapper(objectMapper)
              .typeRegistry(typeRegistry)
              .commandInbox(smallPoolInbox)
              .buildAfterCryptoCheck();

      IdempotentAppendResult result =
          smallPoolStore.appendWithKey(
              streamId, List.of(envelope(streamId, 1)), Version.initial(), key, "TestCommand");

      assertTrue(result.alreadyApplied());
      assertTrue(result.globalOffsets().isEmpty());
    }
  }

  @Test
  void appendWithKeyWithoutCommandInboxThrows() {
    PostgresEventStore storeNoInbox =
        PostgresEventStore.builder()
            .dataSource(dataSource)
            .objectMapper(objectMapper)
            .typeRegistry(typeRegistry)
            .buildAfterCryptoCheck();
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            storeNoInbox.appendWithKey(
                TestStreams.stream("s"),
                List.of(),
                Version.initial(),
                IdempotencyKey.of("k"),
                "T"));
  }

  /**
   * A RACED key collision across two command types must fail closed, exactly as the sequential path
   * already does.
   *
   * <p>Two threads present the SAME key with DIFFERENT command types and are released together, so
   * both miss any pre-check and both claim the key. One wins and commits; the other finds the key
   * claimed. It must not be answered with the winner's offsets and version: the caller would be
   * told its command succeeded while its events were never appended. The sequential presentation of
   * the same two inputs throws {@code IllegalArgumentException}
   * (VirtualThreadCommandBus.buildReplayResult), so the outcome must not depend on timing.
   */
  @Test
  @Timeout(60)
  void concurrentAppendsSameKey_differentCommandTypes_loserIsRejected() throws Exception {
    StreamId streamId = TestStreams.stream("stream-race-type-mismatch");
    IdempotencyKey key = IdempotencyKey.of("cmd-race-type-mismatch-1");
    List<String> commandTypes = List.of("com.example.CancelOrder", "com.example.RefundPayment");

    var startLatch = new CountDownLatch(1);
    var readyLatch = new CountDownLatch(commandTypes.size());
    var results = new ConcurrentLinkedQueue<IdempotentAppendResult>();
    var errors = new ConcurrentLinkedQueue<Throwable>();
    ExecutorService pool = Executors.newFixedThreadPool(commandTypes.size());
    try {
      for (String commandType : commandTypes) {
        pool.submit(
            () -> {
              readyLatch.countDown();
              try {
                startLatch.await();
                results.add(
                    store.appendWithKey(
                        streamId,
                        List.of(envelope(streamId, 1)),
                        Version.initial(),
                        key,
                        commandType));
              } catch (Throwable t) {
                errors.add(t);
              }
            });
      }
      assertTrue(readyLatch.await(10, TimeUnit.SECONDS), "both threads should be ready");
      startLatch.countDown();
      pool.shutdown();
      assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS), "both calls must finish");
    } finally {
      pool.shutdownNow();
    }

    assertEquals(
        1,
        results.size(),
        () -> "exactly one thread may succeed on a colliding key, got results: " + results);
    IdempotentAppendResult winner = results.peek();
    assertFalse(winner.alreadyApplied(), "the sole surviving call is the claim winner");
    assertEquals(1, winner.globalOffsets().size(), "the winner appended exactly one event");

    assertEquals(1, errors.size(), () -> "the claim loser must be rejected, got: " + errors);
    Throwable loserFailure = errors.peek();
    assertInstanceOf(
        IllegalArgumentException.class,
        loserFailure,
        "the racing loser must fail the same way the sequential path does");
    String message = loserFailure.getMessage();
    assertTrue(message.contains(key.value()), "message must name the key, got: " + message);
    assertTrue(
        message.contains("CancelOrder") && message.contains("RefundPayment"),
        "message must name both the stored and the presented command type, got: " + message);

    assertEquals(1, streamRowCount(streamId), "only the winner's event may be committed");
  }

  /**
   * The same race with the same command type on DIFFERENT streams. The claim-lost branch returned
   * the winner's offsets and final version for a completely different aggregate, leaking one
   * stream's identity into the other caller's result while silently dropping its command.
   */
  @Test
  @Timeout(60)
  void concurrentAppendsSameKey_differentStreams_loserIsRejected() throws Exception {
    List<StreamId> streams =
        List.of(TestStreams.stream("stream-race-alice"), TestStreams.stream("stream-race-bob"));
    IdempotencyKey key = IdempotencyKey.of("cmd-race-stream-mismatch-1");

    var startLatch = new CountDownLatch(1);
    var readyLatch = new CountDownLatch(streams.size());
    var results = new ConcurrentLinkedQueue<IdempotentAppendResult>();
    var errors = new ConcurrentLinkedQueue<Throwable>();
    ExecutorService pool = Executors.newFixedThreadPool(streams.size());
    try {
      for (StreamId streamId : streams) {
        pool.submit(
            () -> {
              readyLatch.countDown();
              try {
                startLatch.await();
                results.add(
                    store.appendWithKey(
                        streamId,
                        List.of(envelope(streamId, 1)),
                        Version.initial(),
                        key,
                        "TestCommand"));
              } catch (Throwable t) {
                errors.add(t);
              }
            });
      }
      assertTrue(readyLatch.await(10, TimeUnit.SECONDS), "both threads should be ready");
      startLatch.countDown();
      pool.shutdown();
      assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS), "both calls must finish");
    } finally {
      pool.shutdownNow();
    }

    assertEquals(
        1,
        results.size(),
        () -> "exactly one thread may succeed on a colliding key, got results: " + results);
    assertFalse(results.peek().alreadyApplied(), "the sole surviving call is the claim winner");

    assertEquals(1, errors.size(), () -> "the claim loser must be rejected, got: " + errors);
    Throwable loserFailure = errors.peek();
    assertInstanceOf(IllegalArgumentException.class, loserFailure);
    String message = loserFailure.getMessage();
    assertTrue(message.contains(key.value()), "message must name the key, got: " + message);
    assertTrue(
        message.contains("stream-race-alice") && message.contains("stream-race-bob"),
        "message must name both the stored and the presented stream, got: " + message);

    long total = streamRowCount(streams.getFirst()) + streamRowCount(streams.get(1));
    assertEquals(1, total, "only the winner's stream may hold an event");
  }

  private long streamRowCount(StreamId streamId) throws Exception {
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT COUNT(*) FROM event_stream WHERE aggregate_type = ? AND aggregate_id = ?")) {
      ps.setString(1, streamId.aggregateType().value());
      ps.setString(2, streamId.aggregateId().value());
      try (var rs = ps.executeQuery()) {
        rs.next();
        return rs.getLong(1);
      }
    }
  }

  /** What a keyed append holds before its commit: the key's lock and the inbox row. */
  private static void claimUncommitted(Connection conn, IdempotencyKey key, StreamId streamId)
      throws SQLException {
    try (var lock = conn.prepareStatement("SELECT pg_advisory_xact_lock(?, ?)")) {
      lock.setInt(1, SagaFenceLock.INBOX_CLASS_ID);
      lock.setInt(2, SagaFenceLock.objectId(key));
      lock.execute();
    }
    try (var claim =
        conn.prepareStatement(
            "INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type,"
                + " aggregate_id, final_version, event_count) VALUES (?, 'TestCommand', ?, ?, 1,"
                + " 1)")) {
      claim.setString(1, key.value());
      claim.setString(2, streamId.aggregateType().value());
      claim.setString(3, streamId.aggregateId().value());
      claim.executeUpdate();
    }
  }
}
