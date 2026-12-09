package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.backend.AppendMode;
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

/**
 * {@code event_stream} carries TWO unique constraints and only one of them is an
 * optimistic-concurrency conflict. {@code UNIQUE (aggregate_type, aggregate_id, version)} is the
 * version conflict a retry of the command resolves; {@code event_stream_pkey} on the
 * explicitly-assigned {@code global_offset} is no version conflict at all. An append numbers its
 * events after the highest offset it reads under the global write lane, so it collides only with a
 * row written outside the store's appends: a transaction that inserted into {@code event_stream}
 * without {@code streamrune_take_offsets} holds a row at an offset of the append's block, the
 * append's insert waits for it, and fails once it commits.
 *
 * <p>Such a collision fails the append with an {@link EventStoreException} that names its causes,
 * never with an {@code OptimisticLockException} on a stream that has no conflict, and stores
 * nothing of it; the same append sent again takes the offsets after the foreign row.
 */
@Testcontainers
class PostgresEventStoreGlobalOffsetCollisionIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("offset_collision");

  static PGSimpleDataSource dataSource;
  static ObjectMapper objectMapper;
  static EventTypeRegistry typeRegistry;

  PostgresEventStore store;
  PostgresCommandInbox commandInbox;

  record TestEvent(String value) implements DomainEvent {}

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    typeRegistry =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return TestEvent.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return TestEvent.class;
          }

          @Override
          public java.util.Collection<Class<?>> registeredTypes() {
            return List.of(TestEvent.class);
          }
        };
    new PostgresEventStoreFactory(dataSource, typeRegistry).create();
  }

  @BeforeEach
  void setUp() throws Exception {
    store = store(AppendMode.SINGLE_FLIGHT);
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM event_stream");
      stmt.execute("DELETE FROM command_inbox");
    }
  }

  private PostgresEventStore store(AppendMode mode) {
    commandInbox = new PostgresCommandInbox(dataSource);
    return PostgresEventStore.builder()
        .dataSource(dataSource)
        .objectMapper(objectMapper)
        .typeRegistry(typeRegistry)
        .commandInbox(commandInbox)
        .appendMode(mode)
        .buildAfterCryptoCheck();
  }

  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void append_meetingARowWrittenOutsideTheLane_failsWithTheCollisionDiagnosis(AppendMode mode)
      throws Exception {
    try (PostgresEventStore modal = store(mode)) {
      StreamId seeded = TestStreams.stream("collision-seed");
      modal.append(seeded, List.of(envelope(seeded, 1)), Version.initial()); // global_offset 1

      StreamId fresh =
          TestStreams.stream("collision-fresh"); // brand new stream — no version conflict possible
      RuntimeException thrown =
          collide(() -> modal.append(fresh, List.of(envelope(fresh, 1)), Version.initial()));

      assertFalse(
          thrown instanceof OptimisticLockException,
          "a global_offset PRIMARY KEY collision is not an optimistic-concurrency conflict on the"
              + " stream");
      assertInstanceOf(EventStoreException.class, thrown);
      assertEquals(
          PostgresEventStore.globalOffsetCollisionMessage("test:collision-fresh"),
          thrown.getMessage());
      assertTrue(PostgresEventStore.isGlobalOffsetCollision((SQLException) thrown.getCause()));
      assertEquals(List.of(1L, 2L), offsets(), "nothing of the append was stored");

      var again = modal.append(fresh, List.of(envelope(fresh, 1)), Version.initial());
      assertEquals(
          List.of(GlobalOffset.of(3)),
          again.globalOffsets(),
          "sent again, the append takes the offset after the foreign row");
    }
  }

  @Test
  void appendWithKey_meetingARowWrittenOutsideTheLane_failsTheSameWay_andLeavesNoClaim()
      throws Exception {
    // The claim and the events share one transaction: a failed append must not leave the key
    // claimed, or the client's retry would replay against a row whose events were never written.
    StreamId seeded = TestStreams.stream("collision-keyed-seed");
    store.append(seeded, List.of(envelope(seeded, 1)), Version.initial());

    StreamId fresh = TestStreams.stream("collision-keyed-fresh");
    RuntimeException thrown =
        collide(
            () ->
                store.appendWithKey(
                    fresh,
                    List.of(envelope(fresh, 1)),
                    Version.initial(),
                    IdempotencyKey.of("collision-key-1"),
                    "TestCommand"));

    assertFalse(
        thrown instanceof OptimisticLockException,
        "the keyed append path must reach the same verdict as the unkeyed one");
    assertInstanceOf(EventStoreException.class, thrown);
    assertEquals(
        PostgresEventStore.globalOffsetCollisionMessage("test:collision-keyed-fresh"),
        thrown.getMessage());
    assertTrue(
        commandInbox.find(IdempotencyKey.of("collision-key-1")).isEmpty(),
        "the rolled-back claim must not survive the failed append");

    var again =
        store.appendWithKey(
            fresh,
            List.of(envelope(fresh, 1)),
            Version.initial(),
            IdempotencyKey.of("collision-key-1"),
            "TestCommand");
    assertEquals(List.of(GlobalOffset.of(3)), again.globalOffsets());
    assertFalse(again.alreadyApplied());
  }

  @Test
  void genuineVersionConflict_isStillARetryableOptimisticLockException() throws Exception {
    StreamId streamId = TestStreams.stream("real-conflict");
    store.append(streamId, List.of(envelope(streamId, 1)), Version.initial());

    assertThrows(
        OptimisticLockException.class,
        () -> store.append(streamId, List.of(envelope(streamId, 1)), Version.initial()),
        "UNIQUE (aggregate_type, aggregate_id, version) is the optimistic-concurrency check and stays retryable — "
            + "misclassifying it would dead-letter routine conflicts, and an unkeyed DLQ replay "
            + "would re-append duplicate domain events");
  }

  /**
   * Runs {@code append} while another transaction holds an uncommitted row at the next offset,
   * written without the lane; commits that row once the append waits for it, and returns what the
   * append threw.
   */
  private RuntimeException collide(Callable<?> append) throws Exception {
    ExecutorService thread = Executors.newSingleThreadExecutor();
    try (Connection foreign = dataSource.getConnection()) {
      foreign.setAutoCommit(false);
      try (var insert =
          foreign.prepareStatement(
              "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
                  + " event_type, payload, metadata)"
                  + " SELECT COALESCE(max(global_offset), 0) + 1, 'test', 'outside-the-lane', 1,"
                  + " 'TestEvent', '{}', '{}' FROM event_stream")) {
        insert.executeUpdate();
      }
      Future<?> appended = thread.submit(append);
      Awaitility.await()
          .atMost(Duration.ofSeconds(20))
          .until(
              () -> {
                try (var conn = dataSource.getConnection();
                    var st = conn.createStatement();
                    var rs =
                        st.executeQuery(
                            "SELECT count(*) FROM pg_stat_activity"
                                + " WHERE wait_event = 'transactionid'")) {
                  rs.next();
                  return rs.getLong(1) == 1;
                }
              });
      foreign.commit();
      try {
        appended.get(20, TimeUnit.SECONDS);
      } catch (ExecutionException e) {
        return (RuntimeException) e.getCause();
      }
      throw new AssertionError("the append met the foreign row and stored nonetheless");
    } finally {
      thread.shutdownNow();
    }
  }

  private static List<Long> offsets() throws SQLException {
    try (var conn = dataSource.getConnection();
        var st = conn.createStatement();
        var rs = st.executeQuery("SELECT global_offset FROM event_stream ORDER BY 1")) {
      List<Long> offsets = new java.util.ArrayList<>();
      while (rs.next()) {
        offsets.add(rs.getLong(1));
      }
      return offsets;
    }
  }

  // --- classifier unit cases: the discrimination itself, without a database ---

  @Test
  void classifier_recognisesTheEventStreamPrimaryKeyThroughABatchUpdateException() {
    // pgjdbc links the failing sub-statement's PSQLException via getNextException(); the
    // BatchUpdateException's own SQLState may be null. A multi-event append always batches.
    BatchUpdateException batch =
        new BatchUpdateException("batch failed", null, new int[] {Statement.EXECUTE_FAILED});
    batch.setNextException(
        new SQLException(
            "ERROR: duplicate key value violates unique constraint \"event_stream_pkey\"",
            "23505"));
    assertTrue(PostgresEventStore.isGlobalOffsetCollision(batch));
  }

  @Test
  void classifier_ignoresTheVersionUniqueConstraint() {
    SQLException versionConflict =
        new SQLException(
            "ERROR: duplicate key value violates unique constraint"
                + " \"event_stream_stream_version_key\"",
            "23505");
    assertFalse(
        PostgresEventStore.isGlobalOffsetCollision(versionConflict),
        "the version conflict must keep its retryable classification");
    assertTrue(PostgresEventStore.isRetryableConflict(versionConflict));
  }

  @Test
  void classifier_ignoresAnUnidentifiable23505() {
    // Fail SAFE: when the constraint cannot be identified, the 23505 keeps today's retryable
    // classification. Calling it permanent would dead-letter a routine version conflict, and an
    // unkeyed DLQ replay of that would re-append duplicate domain events.
    assertFalse(PostgresEventStore.isGlobalOffsetCollision(new SQLException("dup", "23505")));
    assertTrue(PostgresEventStore.isRetryableConflict(new SQLException("dup", "23505")));
  }

  @Test
  void classifier_ignoresANonUniqueViolationMentioningTheConstraintName() {
    assertFalse(
        PostgresEventStore.isGlobalOffsetCollision(
            new SQLException("relation \"event_stream_pkey\" does not exist", "42P01")));
  }

  private EventEnvelope envelope(StreamId streamId, long version) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        streamId,
        new Version(version),
        new EventType("TestEvent"),
        new TestEvent("v" + version),
        new EventMetadata(
            EventId.of("evt-" + streamId.value() + "-" + version),
            CommandId.of("cmd-" + streamId.value() + "-" + version),
            null,
            CorrelationId.of("corr-1"),
            null,
            null,
            Instant.now()));
  }
}
