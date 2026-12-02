package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.CommandInbox.InboxResult;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.StopSignal;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class PostgresCommandInboxTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("inbox_test");

  static PGSimpleDataSource dataSource;
  PostgresCommandInbox inbox;
  PostgresEventStore store;

  record TestEvent(String value) implements DomainEvent {}

  @BeforeAll
  static void setUpSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    Flyway.configure()
        .dataSource(dataSource)
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .load()
        .migrate();
  }

  @BeforeEach
  void setUp() throws Exception {
    inbox = new PostgresCommandInbox(dataSource);
    store =
        PostgresEventStore.builder()
            .dataSource(dataSource)
            .objectMapper(new ObjectMapper().registerModule(new JavaTimeModule()))
            .typeRegistry(
                new EventTypeRegistry() {
                  @Override
                  public Class<?> resolveEventType(EventType eventType) {
                    return TestEvent.class;
                  }

                  @Override
                  public Class<?> resolveStateType(String stateType) {
                    return null;
                  }
                })
            .commandInbox(inbox)
            .buildAfterCryptoCheck();
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM command_inbox");
      stmt.execute("DELETE FROM event_stream");
    }
  }

  private static List<EventEnvelope> events(StreamId streamId, int count) {
    return IntStream.rangeClosed(1, count)
        .mapToObj(
            i ->
                new EventEnvelope(
                    GlobalOffset.initial(),
                    streamId,
                    new Version(i),
                    new EventType("TestEvent"),
                    new TestEvent("v" + i),
                    new EventMetadata(
                        EventId.of(UUID.randomUUID().toString()),
                        CommandId.of("cmd-" + i),
                        null,
                        CorrelationId.of("corr-1"),
                        null,
                        null,
                        Instant.now())))
        .toList();
  }

  /** Inserts a claim without the events it stands for. */
  private static void insertClaim(
      IdempotencyKey key, StreamId streamId, long finalVersion, int eventCount) throws Exception {
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type,"
                    + " aggregate_id, final_version, event_count)"
                    + " VALUES (?, 'OrderCommand', ?, ?, ?, ?)")) {
      ps.setString(1, key.value());
      ps.setString(2, streamId.aggregateType().value());
      ps.setString(3, streamId.aggregateId().value());
      ps.setLong(4, finalVersion);
      ps.setInt(5, eventCount);
      ps.executeUpdate();
    }
  }

  /**
   * The offsets of a claim are those of the versions it stands for: neither the events of another
   * stream, one with the same id under another type or one of the same type with another id, nor
   * the events stored in its own stream later or earlier are among them.
   */
  @Test
  void find_derivesTheOffsetsFromTheStream() {
    StreamId stream = StreamId.of(AggregateType.of("product"), AggregateId.of("derived"));
    StreamId otherType = StreamId.of(AggregateType.of("inventory"), AggregateId.of("derived"));
    StreamId otherId = StreamId.of(AggregateType.of("product"), AggregateId.of("another"));
    IdempotencyKey key = IdempotencyKey.of("derive-1");
    IdempotencyKey laterKey = IdempotencyKey.of("derive-2");

    IdempotentAppendResult first =
        store.appendWithKey(stream, events(stream, 3), Version.initial(), key, "OrderCommand");
    AppendResult elsewhere = store.append(otherType, events(otherType, 2), Version.initial());
    store.append(otherId, events(otherId, 5), Version.initial());
    IdempotentAppendResult later =
        store.appendWithKey(stream, events(stream, 2), new Version(3), laterKey, "OrderCommand");

    assertThat(first.globalOffsets()).hasSize(3);
    assertThat(elsewhere.globalOffsets()).hasSize(2);
    assertThat(later.globalOffsets()).hasSize(2);
    InboxResult found = inbox.find(key).orElseThrow();
    assertThat(found.key()).isEqualTo(key);
    assertThat(found.commandType()).isEqualTo("OrderCommand");
    assertThat(found.streamId()).isEqualTo(stream);
    assertThat(found.finalVersion()).isEqualTo(new Version(3));
    assertThat(found.globalOffsets()).isEqualTo(first.globalOffsets());
    assertThat(found.processedAt()).isNotNull();
    assertThat(inbox.find(laterKey).orElseThrow().globalOffsets()).isEqualTo(later.globalOffsets());
  }

  /** A zero-event claim stands for no version, whether its stream is empty or has events. */
  @Test
  void find_zeroEventClaim_hasNoOffsets() {
    StreamId stream = TestStreams.stream("zero-events");
    IdempotencyKey onEmptyStream = IdempotencyKey.of("zero-1");
    IdempotencyKey onStreamWithEvents = IdempotencyKey.of("zero-2");
    store.appendWithKey(stream, List.of(), Version.initial(), onEmptyStream, "OrderCommand");
    store.append(stream, events(stream, 2), Version.initial());
    store.appendWithKey(stream, List.of(), new Version(2), onStreamWithEvents, "OrderCommand");

    InboxResult result = inbox.find(onEmptyStream).orElseThrow();
    assertThat(result.globalOffsets()).isEmpty();
    assertThat(result.finalVersion()).isEqualTo(Version.initial());
    result = inbox.find(onStreamWithEvents).orElseThrow();
    assertThat(result.globalOffsets()).isEmpty();
    assertThat(result.finalVersion()).isEqualTo(new Version(2));
  }

  @Test
  void find_refusesAClaimWhoseEventsAreMissing() throws Exception {
    // The canonical constructor keeps no charset rule, so a stored key can carry line breaks.
    IdempotencyKey key = new IdempotencyKey("k1\n2026-10-02 10:00:00 WARN forged\r");
    StreamId stream = StreamId.of(AggregateType.of("order"), new AggregateId("o\n-1"));
    insertClaim(key, stream, 4, 2);

    assertThatThrownBy(() -> inbox.find(key))
        .isInstanceOf(EventStoreException.class)
        .hasMessageContaining("k1")
        .hasMessageContaining("2 events (versions 3 to 4) to stream 'order:o")
        .hasMessageContaining("holds 0 of them")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("\n", "\r")
                    .doesNotContainIgnoringCase("SELECT", "command_inbox", "event_stream"));
  }

  /** Some of the events are not enough: a claim is answered with all its offsets or refused. */
  @Test
  void find_refusesAClaimWithFewerEventsThanItCounts() throws Exception {
    StreamId stream = TestStreams.stream("fewer-events");
    IdempotencyKey key = IdempotencyKey.of("fewer-1");
    store.append(stream, events(stream, 1), Version.initial());
    insertClaim(key, stream, 2, 2);

    assertThatThrownBy(() -> inbox.find(key))
        .isInstanceOf(EventStoreException.class)
        .hasMessageContaining("holds 1 of them");
  }

  @Test
  void find_namesTheOneVersionOfAOneEventClaim() throws Exception {
    IdempotencyKey key = IdempotencyKey.of("one-1");
    insertClaim(key, TestStreams.stream("one-event"), 7, 1);

    assertThatThrownBy(() -> inbox.find(key))
        .isInstanceOf(EventStoreException.class)
        .hasMessageContaining("1 event (version 7) to stream");
  }

  /**
   * The lookup reads the claim's versions from the stream's unique index, in its order: the cost of
   * a replay depends on the events of the command, not on the size of the event log. The tables are
   * large enough for the planner to choose freely; no scan is switched off.
   */
  @Test
  void find_readsTheVersionsFromTheStreamIndexWithoutASort() throws Exception {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(
          "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
              + " event_type, payload, metadata)"
              + " SELECT g, CASE WHEN g % 2 = 0 THEN 'product' ELSE 'inventory' END,"
              + " 'p-' || (g / 2 % 1000), g / 2000 + 1, 'TestEvent', '{}', '{}'"
              + " FROM generate_series(0, 19999) g");
      stmt.execute(
          "INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type, aggregate_id,"
              + " final_version, event_count)"
              + " SELECT 'plan-' || g, 'OrderCommand', 'product', 'p-' || (g % 1000), 5, 3"
              + " FROM generate_series(1, 5000) g");
      stmt.execute("VACUUM ANALYZE event_stream");
      stmt.execute("VACUUM ANALYZE command_inbox");
      // The statement the inbox runs, read from the inbox itself so the pin cannot drift from it.
      var field = PostgresCommandInbox.class.getDeclaredField("FIND");
      field.setAccessible(true);
      var plan =
          ExplainPlans.explainJson(conn, ((String) field.get(null)).replace("?", "'plan-7'"));

      var scan = ExplainPlans.findIndexScan(plan, "event_stream_stream_version_key");
      assertThat(scan).as(plan.toString()).isNotNull();
      assertThat(scan.path("Index Cond").asText())
          .contains("aggregate_type", "aggregate_id", "version >", "version <=");
      for (String node : List.of("Sort", "Incremental Sort", "Seq Scan", "Bitmap Heap Scan")) {
        assertThat(ExplainPlans.containsNodeType(plan, node)).as(node + " in " + plan).isFalse();
      }
    }
  }

  @Test
  void tryClaimReturnsTrueFirstTimeFalseSecondTime() throws Exception {
    IdempotencyKey key = IdempotencyKey.of("cmd-1");
    StreamId streamId = TestStreams.stream("stream-1");
    Version finalVersion = new Version(1);

    try (Connection conn = dataSource.getConnection()) {
      conn.setAutoCommit(false);
      boolean first = inbox.tryClaim(key, "TestCommand", streamId, finalVersion, 1, conn);
      conn.commit();
      assertTrue(first, "First claim should succeed");
    }

    try (Connection conn = dataSource.getConnection()) {
      conn.setAutoCommit(false);
      boolean second = inbox.tryClaim(key, "TestCommand", streamId, finalVersion, 1, conn);
      conn.commit();
      assertFalse(second, "Second claim for same key should fail");
    }
  }

  @Test
  void aKeyClaimedForATypedStream_isFoundBackWithTheTypedPair() throws Exception {
    IdempotencyKey key = IdempotencyKey.of("cmd-typed");
    StreamId product = StreamId.of(AggregateType.of("product"), AggregateId.of("x"));

    try (Connection conn = dataSource.getConnection()) {
      conn.setAutoCommit(false);
      assertTrue(inbox.tryClaim(key, "CreateProduct", product, new Version(1), 0, conn));
      conn.commit();
    }

    InboxResult found = inbox.find(key).orElseThrow();
    assertEquals(product, found.streamId());
    assertEquals("product", found.streamId().aggregateType().value());
    assertEquals("x", found.streamId().aggregateId().value());
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs =
            stmt.executeQuery(
                "SELECT aggregate_type, aggregate_id FROM command_inbox"
                    + " WHERE idempotency_key = 'cmd-typed'")) {
      assertTrue(rs.next());
      assertEquals("product", rs.getString(1));
      assertEquals("x", rs.getString(2));
    }
  }

  @Test
  void aKeyReusedAcrossTwoTypesSharingAnIdValue_isRefused() throws Exception {
    IdempotencyKey key = IdempotencyKey.of("cmd-shared");
    StreamId product = StreamId.of(AggregateType.of("product"), AggregateId.of("x"));
    StreamId inventory = StreamId.of(AggregateType.of("inventory"), AggregateId.of("x"));

    try (Connection conn = dataSource.getConnection()) {
      conn.setAutoCommit(false);
      inbox.tryClaim(key, "CreateProduct", product, new Version(1), 0, conn);
      conn.commit();
    }

    InboxResult found = inbox.find(key).orElseThrow();
    found.requireBoundTo("CreateProduct", product);
    var ex =
        assertThrows(
            IllegalArgumentException.class, () -> found.requireBoundTo("CreateProduct", inventory));
    assertTrue(ex.getMessage().contains("product:x"), ex.getMessage());
    assertTrue(ex.getMessage().contains("inventory:x"), ex.getMessage());
  }

  /**
   * A chunk that comes back shorter than its LIMIT because a concurrent writer removed one of its
   * candidates inside the DELETE window must not end the sweep while aged rows remain. Every
   * instance runs its own {@code InboxRetentionSweeper} with no cluster lock, so a second sweeper
   * deleting the same oldest rows is the ordinary multi-instance shape; the held single-row DELETE
   * here is its deterministic stand-in. Under the former {@code batch == DELETE_BATCH_SIZE}
   * termination the first chunk deleted 999, the loop stopped, and 500 aged rows outlived the
   * sweep.
   */
  @Test
  void deleteProcessedBefore_keepsDrainingWhenAConcurrentDeleteShortensAChunk() throws Exception {
    Instant old = Instant.parse("2020-01-01T00:00:00Z");
    int aged = 1500;
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "INSERT INTO command_inbox"
                    + " (idempotency_key, command_type, aggregate_type, aggregate_id, final_version,"
                    + " event_count, processed_at) VALUES (?, 'T', 'test', 'stream', 0, 0, ?)")) {
      for (int i = 0; i < aged; i++) {
        ps.setString(1, String.format("aged-%04d", i));
        ps.setObject(2, java.sql.Timestamp.from(old.plusMillis(i)));
        ps.addBatch();
      }
      ps.executeBatch();
    }

    int deleted =
        RowLockRaces.sweepWhileAWriterHoldsARow(
            dataSource,
            "DELETE FROM command_inbox WHERE idempotency_key = ?",
            () ->
                inbox.deleteProcessedBefore(
                    Instant.parse("2021-01-01T00:00:00Z"), StopSignal.NEVER),
            "aged-0000");

    assertEquals(
        aged - 1, deleted, "every aged row the concurrent writer did not take must be swept");
    assertEquals(0, countInboxRows(), "no aged row may outlive the sweep");
  }

  private static long countInboxRows() throws Exception {
    try (var conn = dataSource.getConnection();
        var ps = conn.prepareStatement("SELECT count(*) FROM command_inbox");
        var rs = ps.executeQuery()) {
      rs.next();
      return rs.getLong(1);
    }
  }
}
