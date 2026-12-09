package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.postgres.GroupCommitFlight.Decision.FENCE_BUSY;
import static org.streamrune.postgres.GroupCommitFlight.Decision.KEY_BUSY;
import static org.streamrune.postgres.GroupCommitFlight.Decision.KEY_CLAIMED;
import static org.streamrune.postgres.GroupCommitFlight.Decision.NOT_FORWARD;
import static org.streamrune.postgres.GroupCommitFlight.Decision.STORED;
import static org.streamrune.postgres.GroupCommitFlight.Decision.VERSION_CONFLICT;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.TransactionState;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.jdbc.PreferQueryMode;
import org.postgresql.util.PSQLException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.postgres.AppendFlight.Claim;
import org.streamrune.postgres.AppendFlight.Input;
import org.streamrune.postgres.GroupCommitFlight.Decided;
import org.streamrune.postgres.GroupCommitFlight.Decision;
import org.streamrune.postgres.GroupCommitFlight.Sent;
import org.streamrune.runtime.jdbc.EventAppendSupport.EventRow;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A batch of appends as one multi-statement text that ends with its own {@code COMMIT}: each append
 * keeps its own values, offsets and outcome; a refusal of the server aborts the whole batch and
 * leaves the session usable; the client waits for the server once.
 */
@Testcontainers
class GroupCommitFlightIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("group_commit_flight");

  private static final List<String> TABLES =
      List.of(
          "global_offset_lock",
          "event_stream",
          "outbox_events",
          "event_audit_log",
          "command_inbox");

  private static final StatementTimeout BOUND = StatementTimeout.of(Duration.ofSeconds(30));

  /** The hand-over of a flight whose test does not look at it. */
  private static final Runnable NO_HAND_OVER = () -> {};

  private static final AppendFlight.Shape EVENTS_ONLY =
      new AppendFlight.Shape(false, false, true, false, false);

  private static final SagaType SAGA_TYPE = SagaType.of("batch.Saga");

  private static final ObjectMapper JSON = new ObjectMapper();

  private static PGSimpleDataSource dataSource;

  private final PostgresEventAuditStore auditStore = new PostgresEventAuditStore(dataSource);
  private final PostgresOutboxStore outboxStore =
      new PostgresOutboxStore(
          dataSource,
          PostgresOutboxStore.DEFAULT_CLAIM_LEASE,
          OutboxOrderingMode.AVAILABILITY_FIRST);

  @BeforeAll
  static void createSchema() {
    dataSource = dataSource(PG.getJdbcUrl());
    new PostgresEventStoreFactory(dataSource, SimpleEventTypeRegistry.builder().build())
        .initializeSchema();
  }

  @BeforeEach
  void emptyTables() throws SQLException {
    execute(
        "TRUNCATE event_stream, outbox_events, event_audit_log, command_inbox, saga_state",
        "DELETE FROM global_offset_lock",
        "INSERT INTO global_offset_lock (id) VALUES (1)");
  }

  // ---------------------------------------------------------------- outcomes

  @Test
  void mixedBatch_eachItemKeepsItsValuesAndOutcome() throws Exception {
    String id = UUID.randomUUID().toString();
    StreamId conflicted = TestStreams.stream("conflicted-" + id);
    IdempotencyKey taken = IdempotencyKey.of("taken-" + id);
    SagaOrigin forward = SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("forward-" + id));
    SagaOrigin terminal = SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("terminal-" + id));
    runningSaga(forward);
    saga(terminal.sagaId(), SAGA_TYPE.value(), "COMPLETED", false);

    List<Input> items =
        List.of(
            plain(TestStreams.stream("one-" + id), 0, rows(0, 2)),
            withParts(plain(conflicted, 1, rows(1, 2)), true, true),
            withParts(keyed(TestStreams.stream("three-" + id), "three-" + id, 2), false, true),
            keyed(TestStreams.stream("four-" + id), "four-" + id, 0),
            withParts(
                new Input(
                    TestStreams.stream("five-" + id),
                    new Version(0),
                    rows(0, 1),
                    new Claim(taken, "PlaceOrder"),
                    null,
                    List.of(),
                    List.of()),
                true,
                true),
            withParts(fenced(TestStreams.stream("six-" + id), forward), true, false),
            withParts(fenced(TestStreams.stream("seven-" + id), terminal), true, true),
            withParts(plain(TestStreams.stream("eight-" + id), 0, rows(0, 2)), true, true));

    Sent sent;
    try (Connection conn = connect()) {
      AppendFlight.of(EVENTS_ONLY, BOUND)
          .send(conn, plain(conflicted, 0, rows(0, 3)), new AppendInterrupts());
      Input claim =
          new Input(
              TestStreams.stream("claimed-" + id),
              new Version(0),
              List.of(),
              new Claim(taken, "PlaceOrder"),
              null,
              List.of(),
              List.of());
      AppendFlight.of(claim.shape(), BOUND).send(conn, claim, new AppendInterrupts());
      execute(conn, "SET track_functions = 'pl'");
      flushStats(conn);
      long calls = laneCalls();

      sent = send(conn, items);
      assertIdle(conn);

      flushStats(conn);
      assertEquals(calls + 1, laneCalls(), "one call of streamrune_take_offsets");
    }

    assertThat(sent.items())
        .extracting(Decided::decision)
        .containsExactly(
            STORED, VERSION_CONFLICT, STORED, STORED, KEY_CLAIMED, STORED, NOT_FORWARD, STORED);
    assertEquals(3L, sent.items().get(1).head());
    assertEquals(OptionalLong.of(11), sent.last());
    assertThat(sent.offsetsOf(0, items)).containsExactly(GlobalOffset.of(4), GlobalOffset.of(5));
    assertThat(sent.offsetsOf(2, items)).containsExactly(GlobalOffset.of(6), GlobalOffset.of(7));
    assertThat(sent.offsetsOf(3, items)).isEmpty();
    assertThat(sent.offsetsOf(5, items)).containsExactly(GlobalOffset.of(8), GlobalOffset.of(9));
    assertThat(sent.offsetsOf(7, items)).containsExactly(GlobalOffset.of(10), GlobalOffset.of(11));
    assertThrows(IllegalArgumentException.class, () -> sent.offsetsOf(1, items));
    assertThrows(IllegalArgumentException.class, () -> sent.offsetsOf(0, items.subList(0, 1)));

    List<Map<String, Object>> expectedEvents = new ArrayList<>();
    long offset = 4;
    for (int stored : List.of(0, 2, 5, 7)) {
      for (EventRow row : items.get(stored).rows()) {
        expectedEvents.add(storedEvent(offset++, items.get(stored).stream(), row));
      }
    }
    assertThat(
            query(
                "SELECT global_offset, aggregate_type, aggregate_id, version, event_type,"
                    + " payload::text AS payload, metadata::text AS metadata, schema_version"
                    + " FROM event_stream WHERE global_offset > 3 ORDER BY global_offset"))
        .isEqualTo(expectedEvents);
    assertThat(column("SELECT COALESCE(max(global_offset), 0) FROM event_stream"))
        .containsExactly(11L);

    assertThat(
            query(
                "SELECT idempotency_key, command_type, aggregate_id, final_version, event_count"
                    + " FROM command_inbox ORDER BY final_version DESC, idempotency_key"))
        .containsExactly(
            inboxRow("three-" + id, "three-" + id, 2, 2),
            inboxRow("four-" + id, "four-" + id, 0, 0),
            inboxRow(taken.value(), "claimed-" + id, 0, 0));

    // Only the stored items' entries, in queue order, with the values the stores themselves write.
    List<Map<String, Object>> outbox = outboxRows();
    List<Map<String, Object>> audit = auditRows();
    List<OutboxEntry> storedOutbox = new ArrayList<>(items.get(5).outbox());
    storedOutbox.addAll(items.get(7).outbox());
    List<EventAuditEntry> storedAudit = new ArrayList<>(items.get(2).audit());
    storedAudit.addAll(items.get(7).audit());
    assertThat(outbox)
        .extracting(row -> row.get("entry_id"))
        .containsExactlyElementsOf(storedOutbox.stream().map(e -> e.id().value()).toList());
    assertThat(audit)
        .extracting(row -> row.get("event_id"))
        .containsExactlyElementsOf(storedAudit.stream().map(e -> e.eventId().value()).toList());

    execute("TRUNCATE outbox_events, event_audit_log");
    storedOutbox.forEach(outboxStore::save);
    auditStore.saveAll(storedAudit);
    assertEquals(outboxRows(), outbox);
    assertEquals(auditRows(), audit);
  }

  /** As with a single-flight append: a command without events does not consult the head. */
  @Test
  void anAppendWithoutEvents_doesNotConsultTheHead() throws SQLException {
    String id = UUID.randomUUID().toString();
    StreamId stream = TestStreams.stream("eventless-" + id);
    List<Input> items =
        List.of(
            new Input(
                stream,
                new Version(5),
                List.of(),
                new Claim(IdempotencyKey.of("eventless-" + id), "PlaceOrder"),
                null,
                List.of(),
                List.of()),
            plain(TestStreams.stream("beside-" + id), 3, rows(3, 1)));
    try (Connection conn = connect()) {
      Sent sent = send(conn, items);
      assertIdle(conn);

      assertThat(sent.items())
          .containsExactly(new Decided(STORED, 0), new Decided(VERSION_CONFLICT, 0));
      assertThat(sent.offsetsOf(0, items)).isEmpty();
      assertEquals(OptionalLong.empty(), sent.last());
    }
    assertThat(
            query(
                "SELECT idempotency_key, command_type, aggregate_id, final_version, event_count"
                    + " FROM command_inbox"))
        .containsExactly(inboxRow("eventless-" + id, "eventless-" + id, 5, 0));
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(0L);
  }

  @Test
  void heldKeyAndFence_areBusy_andStoreNothing() throws SQLException {
    String id = UUID.randomUUID().toString();
    SagaOrigin saga = SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("held-" + id));
    runningSaga(saga);
    Input keyed = withParts(keyed(TestStreams.stream("keyed-" + id), "held-" + id, 2), true, true);
    Input fenced = withParts(fenced(TestStreams.stream("fenced-" + id), saga), true, true);
    List<Input> items =
        List.of(
            plain(TestStreams.stream("first-" + id), 0, rows(0, 2)),
            keyed,
            fenced,
            plain(TestStreams.stream("last-" + id), 0, rows(0, 2)));

    try (Connection holder = connect();
        Connection conn = connect()) {
      lockKey(holder, keyed.claim().key());
      SagaFenceLock.lockExclusive(
          holder, saga.sagaType(), saga.sagaId(), StatementTimeout.DISABLED);

      Sent sent = send(conn, items);
      assertIdle(conn);
      holder.rollback();

      assertThat(sent.items())
          .extracting(Decided::decision)
          .containsExactly(STORED, KEY_BUSY, FENCE_BUSY, STORED);
      assertEquals(OptionalLong.of(4), sent.last());
      assertThat(sent.offsetsOf(0, items)).containsExactly(GlobalOffset.of(1), GlobalOffset.of(2));
      assertThat(sent.offsetsOf(3, items)).containsExactly(GlobalOffset.of(3), GlobalOffset.of(4));
    }
    assertThat(column("SELECT DISTINCT aggregate_id FROM event_stream ORDER BY 1"))
        .containsExactly("first-" + id, "last-" + id);
    assertThat(column("SELECT count(*) FROM command_inbox")).containsExactly(0L);
    assertThat(column("SELECT count(*) FROM outbox_events")).containsExactly(0L);
    assertThat(column("SELECT count(*) FROM event_audit_log")).containsExactly(0L);
  }

  private static List<String> driverSettings() {
    return List.of(
        "ApplicationName=default",
        "preferQueryMode=simple",
        "preferQueryMode=extendedForPrepared",
        "preferQueryMode=extendedCacheEverything",
        "prepareThreshold=0",
        "prepareThreshold=1",
        "prepareThreshold=-1",
        "autosave=always",
        "autosave=conservative",
        "stringtype=unspecified",
        "defaultRowFetchSize=1");
  }

  @ParameterizedTest
  @MethodSource("driverSettings")
  void specialCharacters_areStoredByteForByte(String driverSetting) throws Exception {
    List<String> texts =
        List.of(
            "{a,b}",
            "{ } \" \\ ,",
            "\"q\"",
            "\\\\",
            "\\",
            "NULL",
            "null",
            "a\nb\r\tc",
            "😀",
            "",
            " ",
            "'",
            "{}",
            "?",
            "$1",
            ";",
            "--",
            "č,ř");
    try (Connection conn = connect(dataSource(PG.getJdbcUrl() + "&" + driverSetting))) {
      // More often than the driver needs to switch to a server-prepared statement.
      for (int round = 0; round < 7; round++) {
        List<Input> items = new ArrayList<>();
        for (int i = 0; i < texts.size(); i++) {
          StreamId stream = TestStreams.stream("special-" + UUID.randomUUID());
          String json = JSON.writeValueAsString(Map.of("v", texts.get(i)));
          String user = texts.get(i).isBlank() ? null : texts.get(i);
          items.add(
              new Input(
                  stream,
                  new Version(0),
                  List.of(new EventRow(1, "Happened", json, json, 1)),
                  null,
                  null,
                  List.of(entry(stream.aggregateId().value(), json, stream)),
                  List.of(audit(stream, 1, Instant.EPOCH, user, user))));
        }
        execute("TRUNCATE event_stream, outbox_events, event_audit_log");
        Sent sent = send(conn, items);
        assertIdle(conn);
        assertThat(sent.items()).extracting(Decided::decision).containsOnly(STORED);

        assertEquals(
            texts, column("SELECT payload->>'v' FROM event_stream ORDER BY global_offset"));
        assertEquals(
            texts, column("SELECT metadata->>'v' FROM event_stream ORDER BY global_offset"));
        assertEquals(texts, column("SELECT payload->>'v' FROM outbox_events ORDER BY seq"));
        List<String> users = texts.stream().map(text -> text.isBlank() ? null : text).toList();
        assertEquals(users, column("SELECT user_id FROM event_audit_log ORDER BY id"));
        assertEquals(users, column("SELECT causation_id FROM event_audit_log ORDER BY id"));
      }
    }
  }

  /**
   * A keyed batch and a keyed and fenced batch, each more often than the driver needs to switch to
   * a server-prepared statement: every append keeps its decision, and the transaction-local
   * settings of the batch end with it.
   */
  @ParameterizedTest
  @MethodSource("driverSettings")
  void keyedAndFencedBatches_underEveryDriverSetting(String driverSetting) throws SQLException {
    try (Connection conn = connect(dataSource(PG.getJdbcUrl() + "&" + driverSetting))) {
      keyedAndFencedBatchesSevenTimes(conn, conn);
    }
  }

  /** Tools and proxies ask a statement for its metadata before they execute it. */
  @ParameterizedTest
  @ValueSource(strings = {"getMetaData", "getParameterMetaData"})
  void keyedAndFencedBatches_describedBeforeTheyAreExecuted(String description) throws Exception {
    var describe = PreparedStatement.class.getMethod(description);
    try (Connection conn = connect()) {
      List<Object> described = new ArrayList<>();
      keyedAndFencedBatchesSevenTimes(conn, describing(conn, describe, described));
      assertThat(described).hasSize(2 * 7);
    }
  }

  /**
   * Sends a keyed batch (stored, claimed key, version conflict) and a keyed and fenced batch
   * (stored, claimed key, saga not forward) seven times each through {@code through}, a view of
   * {@code conn}.
   */
  private static void keyedAndFencedBatchesSevenTimes(Connection conn, Connection through)
      throws SQLException {
    String claimed = "claimed-" + UUID.randomUUID();
    try (Connection other = connect()) {
      claimKeys(other, claimed, 1);
    }
    long stored = 0;
    for (int round = 0; round < 7; round++) {
      String id = UUID.randomUUID().toString();
      List<Input> keyed =
          List.of(
              keyed(TestStreams.stream("keyed-" + id), "keyed-" + id, 1),
              keyed(TestStreams.stream("claimed-" + id), claimed + "-1", 1),
              plain(TestStreams.stream("conflict-" + id), 1, rows(1, 1)));
      Sent sent = send(through, keyed);
      stored += 1;
      assertThat(sent.items())
          .extracting(Decided::decision)
          .containsExactly(STORED, KEY_CLAIMED, VERSION_CONFLICT);
      assertEquals(OptionalLong.of(stored), sent.last());
      assertBatchEnded(conn);

      SagaOrigin running = SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("running-" + id));
      runningSaga(running);
      List<Input> fenced =
          List.of(
              new Input(
                  TestStreams.stream("fenced-" + id),
                  new Version(0),
                  rows(0, 2),
                  new Claim(IdempotencyKey.of("fenced-" + id), "PlaceOrder"),
                  running,
                  List.of(),
                  List.of()),
              keyed(TestStreams.stream("fenced-claimed-" + id), claimed + "-1", 1),
              fenced(
                  TestStreams.stream("no-saga-" + id),
                  SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("no-saga-" + id))));
      sent = send(through, fenced);
      stored += 2;
      assertThat(sent.items())
          .extracting(Decided::decision)
          .containsExactly(STORED, KEY_CLAIMED, NOT_FORWARD);
      assertEquals(OptionalLong.of(stored), sent.last());
      assertBatchEnded(conn);
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(stored);
  }

  /** The connection is idle, and the planner settings of the batch ended with its transaction. */
  private static void assertBatchEnded(Connection conn) throws SQLException {
    assertIdle(conn);
    assertThat(
            query(
                    conn,
                    "SELECT current_setting('enable_seqscan') AS seqscan,"
                        + " current_setting('plan_cache_mode') AS plans")
                .getFirst())
        .containsEntry("seqscan", "on")
        .containsEntry("plans", "auto");
    conn.commit();
  }

  @Test
  void allItemsLost_takesNoCounterAndCommits() throws SQLException {
    String id = UUID.randomUUID().toString();
    StreamId first = TestStreams.stream("lost-a-" + id);
    StreamId second = TestStreams.stream("lost-b-" + id);
    try (Connection conn = connect()) {
      AppendFlight flight = AppendFlight.of(EVENTS_ONLY, BOUND);
      flight.send(conn, plain(first, 0, rows(0, 2)), new AppendInterrupts());
      flight.send(conn, plain(second, 0, rows(0, 1)), new AppendInterrupts());
      execute(conn, "SET track_functions = 'pl'");
      flushStats(conn);
      long calls = laneCalls();

      List<Input> items =
          List.of(
              withParts(plain(first, 0, rows(0, 1)), true, true),
              withParts(plain(second, 5, rows(5, 1)), true, true));
      Sent sent = send(conn, items);
      assertIdle(conn);

      assertThat(sent.items())
          .containsExactly(new Decided(VERSION_CONFLICT, 2), new Decided(VERSION_CONFLICT, 1));
      assertEquals(OptionalLong.empty(), sent.last());
      flushStats(conn);
      assertEquals(calls, laneCalls(), "no call of streamrune_take_offsets");
    }
    assertThat(column("SELECT COALESCE(max(global_offset), 0) FROM event_stream"))
        .containsExactly(3L);
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(3L);
    assertThat(column("SELECT count(*) FROM outbox_events")).containsExactly(0L);
    assertThat(column("SELECT count(*) FROM event_audit_log")).containsExactly(0L);
  }

  @Test
  void laneRowMissing_raisesSR414() throws SQLException {
    execute("DELETE FROM global_offset_lock");
    String id = UUID.randomUUID().toString();
    List<Input> items =
        List.of(
            keyed(TestStreams.stream("claim-" + id), "claim-" + id, 0),
            withParts(keyed(TestStreams.stream("missing-" + id), "missing-" + id, 2), true, true));
    try (Connection conn = connect()) {
      SQLException refusal = refused(conn, items);
      assertEquals(AppendFlight.LANE_MISSING, refusal.getSQLState());
      assertFalse(PostgresConnectionFailures.outcomeUnknown(refusal));

      // Without stored events the lane is not needed.
      List<Input> claimOnly = items.subList(0, 1);
      Sent sent = send(conn, claimOnly);
      assertThat(sent.items()).extracting(Decided::decision).containsExactly(STORED);
      assertEquals(OptionalLong.empty(), sent.last());
      assertThat(sent.offsetsOf(0, claimOnly)).isEmpty();
    }
    assertThat(column("SELECT idempotency_key FROM command_inbox")).containsExactly("claim-" + id);
  }

  @Test
  void refusedData_abortsTheWholeBatch_sessionAlive() throws SQLException {
    String id = UUID.randomUUID().toString();
    StreamId other = TestStreams.stream("other-" + id);
    auditStore.save(audit(other, 1, Instant.EPOCH, null, null));
    StreamId duplicate = TestStreams.stream("duplicate-" + id);
    List<Input> items =
        List.of(
            withParts(plain(TestStreams.stream("fine-" + id), 0, rows(0, 2)), true, true),
            new Input(
                duplicate,
                new Version(0),
                rows(0, 1),
                null,
                null,
                List.of(),
                List.of(
                    new EventAuditEntry(
                        EventId.of(other.value() + "@1"),
                        EventType.of("Happened"),
                        duplicate,
                        new Version(1),
                        CommandId.of("command"),
                        CorrelationId.of("correlation"),
                        null,
                        null,
                        Instant.EPOCH))));
    try (Connection conn = connect()) {
      SQLException refusal = refused(conn, items);
      assertEquals(PostgresAppendFailures.UNIQUE_VIOLATION, refusal.getSQLState());
      assertFalse(PostgresConnectionFailures.outcomeUnknown(refusal));
    }
  }

  // ---------------------------------------------------------------- the protocol

  @Test
  void oneSyncPerBatch() throws SQLException {
    Logger driver = Logger.getLogger("org.postgresql");
    Level level = driver.getLevel();
    SyncCounter syncs = new SyncCounter(Thread.currentThread().threadId());
    driver.addHandler(syncs);
    driver.setLevel(Level.FINEST);
    try (Connection conn = connect()) {
      // prepareThreshold is 5: the first sends are unnamed, the later ones server-prepared.
      for (int send = 0; send < 7; send++) {
        List<Input> items = new ArrayList<>();
        List<SagaOrigin> sagas = new ArrayList<>();
        for (int item = 0; item < 128; item++) {
          String id = UUID.randomUUID().toString();
          SagaOrigin saga = SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("saga-" + id));
          sagas.add(saga);
          items.add(
              withParts(
                  new Input(
                      TestStreams.stream("sync-" + id),
                      new Version(0),
                      rows(0, 5),
                      new Claim(IdempotencyKey.of("key-" + id), "PlaceOrder"),
                      saga,
                      List.of(),
                      List.of()),
                  true,
                  true));
        }
        runningSagas(sagas);
        GroupCommitFlight flight = GroupCommitFlight.of(GroupCommitFlight.Shape.of(items), BOUND);
        long before = syncs.count();
        Sent sent = flight.send(conn, items, NO_HAND_OVER);
        assertEquals(1, syncs.count() - before, "send " + send);
        assertIdle(conn);
        assertThat(sent.items()).extracting(Decided::decision).containsOnly(STORED);
        assertEquals(OptionalLong.of(640L * (send + 1)), sent.last());
      }
      // The counter does count: a statement and its commit are two round trips.
      long before = syncs.count();
      try (var ps = conn.prepareStatement("SELECT ?")) {
        ps.setInt(1, 1);
        ps.execute();
      }
      conn.commit();
      assertEquals(2, syncs.count() - before);
    } finally {
      driver.removeHandler(syncs);
      driver.setLevel(level);
    }
  }

  /** Counts the driver's {@code Sync} messages sent by one thread. */
  private static final class SyncCounter extends Handler {
    private final long thread;
    private final AtomicLong count = new AtomicLong();

    SyncCounter(long thread) {
      this.thread = thread;
      setLevel(Level.ALL);
    }

    long count() {
      return count.get();
    }

    @Override
    public void publish(LogRecord record) {
      if (record.getLongThreadID() == thread
          && record.getMessage() != null
          && record.getMessage().contains("FE=> Sync")) {
        count.incrementAndGet();
      }
    }

    @Override
    public void flush() {
      // Nothing is buffered.
    }

    @Override
    public void close() {
      // Nothing is held.
    }
  }

  @Test
  void withoutABoundTheBatchSetsNone() throws SQLException {
    List<Input> items = List.of(plain(TestStreams.stream("unbounded"), 0, rows(0, 1)));
    try (Connection conn = connect()) {
      Sent sent =
          GroupCommitFlight.of(GroupCommitFlight.Shape.of(items), StatementTimeout.DISABLED)
              .send(conn, items, NO_HAND_OVER);
      assertEquals(OptionalLong.of(1), sent.last());
      assertIdle(conn);
    }
  }

  @Test
  void theGuardsRefuseBeforeAnythingIsSent() throws SQLException {
    Input keyed = keyed(TestStreams.stream("guard"), "guard", 1);
    Input fenced =
        fenced(TestStreams.stream("guard-f"), SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("g")));
    Input plain = plain(TestStreams.stream("guard-p"), 0, rows(0, 1));
    GroupCommitFlight plainFlight =
        GroupCommitFlight.of(new GroupCommitFlight.Shape(false, false, false, false), BOUND);
    try (Connection conn = connect()) {
      assertThrows(
          IllegalArgumentException.class, () -> plainFlight.send(conn, List.of(), NO_HAND_OVER));
      for (Input outside :
          List.of(keyed, fenced, withParts(plain, true, false), withParts(plain, false, true))) {
        assertThrows(
            IllegalArgumentException.class,
            () -> plainFlight.send(conn, List.of(outside), NO_HAND_OVER));
      }
      assertIdle(conn);
    }
    try (Connection conn = dataSource.getConnection()) {
      assertThrows(
          IllegalStateException.class, () -> plainFlight.send(conn, List.of(plain), NO_HAND_OVER));
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(0L);
  }

  @Test
  void theShapeIsTheUnionOfTheItems() {
    String id = UUID.randomUUID().toString();
    Input plain = plain(TestStreams.stream("p-" + id), 0, rows(0, 1));
    Input keyed = keyed(TestStreams.stream("k-" + id), "k-" + id, 0);
    Input fenced =
        fenced(
            TestStreams.stream("f-" + id),
            SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("s-" + id)));
    assertEquals(
        new GroupCommitFlight.Shape(false, false, false, false),
        GroupCommitFlight.Shape.of(List.of(plain)));
    assertEquals(
        new GroupCommitFlight.Shape(true, true, false, false),
        GroupCommitFlight.Shape.of(List.of(plain, keyed, fenced)));
    assertEquals(
        new GroupCommitFlight.Shape(false, false, true, false),
        GroupCommitFlight.Shape.of(List.of(withParts(plain, true, false))));
    assertEquals(
        new GroupCommitFlight.Shape(false, false, false, true),
        GroupCommitFlight.Shape.of(List.of(withParts(plain, false, true))));
  }

  @Test
  void theDecisionsHaveTheirWireCodes() {
    assertThat(Decision.values())
        .containsExactly(STORED, KEY_BUSY, KEY_CLAIMED, FENCE_BUSY, NOT_FORWARD, VERSION_CONFLICT);
  }

  /** The order of the writes is the data dependency, not what today's executor happens to do. */
  @Test
  void theOutboxReadsTheCounterAndTheAuditReadsTheWrittenEvents() {
    assertThat(PostgresOutboxStore.batchFragment()).contains(" FROM c, unnest(");
    assertThat(PostgresEventAuditStore.batchFragment())
        .contains(" FROM n, unnest(")
        .contains(" WHERE n.written > 0 ");
  }

  @Test
  void aFailingCloseOfTheStatementAfterTheCommitKeepsTheResult() throws SQLException {
    Callable<Object> failingClose =
        () -> {
          throw new SQLException("close failed");
        };
    try (Connection conn = connect()) {
      List<Input> items = List.of(plain(TestStreams.stream("close"), 0, rows(0, 1)));
      GroupCommitFlight flight = GroupCommitFlight.of(GroupCommitFlight.Shape.of(items), BOUND);
      assertEquals(
          OptionalLong.of(1),
          flight.send(proxied(conn, Map.of("ps.close", failingClose)), items, NO_HAND_OVER).last());

      Connection lost =
          proxied(
              conn,
              Map.of(
                  "ps.close",
                  failingClose,
                  "ps.execute",
                  () -> {
                    throw new SQLException("execute failed", "08006");
                  }));
      List<Input> next = List.of(plain(TestStreams.stream("close-2"), 0, rows(0, 1)));
      SQLException failed =
          assertThrows(SQLException.class, () -> flight.send(lost, next, NO_HAND_OVER));
      assertEquals("08006", failed.getSQLState());
      assertThat(failed.getSuppressed()).hasSize(1);
      assertTrue(PostgresConnectionFailures.outcomeUnknown(failed));
      conn.rollback();
    }
  }

  /**
   * The batch is handed over once it is bound and the connection's {@code commit()} check passed,
   * right before its text is executed; a refusal before that leaves it not handed over.
   */
  @Test
  void theBatchIsHandedOverJustBeforeItsTextIsExecuted() throws SQLException {
    try (Connection conn = connect()) {
      List<String> steps = new ArrayList<>();
      List<Input> items = List.of(plain(TestStreams.stream("hand-over"), 0, rows(0, 1)));
      GroupCommitFlight flight = GroupCommitFlight.of(GroupCommitFlight.Shape.of(items), BOUND);
      Connection watched =
          proxied(
              conn,
              Map.of(
                  "ps.execute",
                  () -> {
                    steps.add("execute");
                    throw new SQLException("execute failed", "08006");
                  }));
      assertThatThrownBy(() -> flight.send(watched, items, () -> steps.add("hand-over")))
          .hasMessage("execute failed");
      assertThat(steps).containsExactly("hand-over", "execute");
      conn.rollback();

      steps.clear();
      Connection refusing =
          proxied(
              conn,
              Map.of(
                  "commit",
                  () -> {
                    throw new SQLException("commit refused", "08003");
                  }));
      assertThatThrownBy(() -> flight.send(refusing, items, () -> steps.add("hand-over")))
          .isInstanceOf(SQLException.class)
          .hasMessage("commit refused");
      assertThat(steps).isEmpty();
      conn.rollback();
    }
  }

  @Test
  void withoutTheResultOfTheCommitTheBatchIsNotReportedAsStored() throws SQLException {
    try (Connection conn = connect()) {
      List<Input> first = List.of(plain(TestStreams.stream("cut"), 0, rows(0, 1)));
      GroupCommitFlight flight = GroupCommitFlight.of(GroupCommitFlight.Shape.of(first), BOUND);
      Connection noCommitResult = proxied(conn, Map.of("ps.getUpdateCount", () -> -1));
      assertThatThrownBy(() -> flight.send(noCommitResult, first, NO_HAND_OVER))
          .isInstanceOf(SQLException.class)
          .hasMessageContaining("COMMIT")
          .satisfies(e -> assertTrue(PostgresConnectionFailures.outcomeUnknown((SQLException) e)));
      List<Input> second = List.of(plain(TestStreams.stream("cut-2"), 0, rows(0, 1)));
      Connection noDecisions = proxied(conn, Map.of("ps.getMoreResults", () -> false));
      assertThatThrownBy(() -> flight.send(noDecisions, second, NO_HAND_OVER))
          .isInstanceOf(SQLException.class)
          .hasMessageContaining("decisions");
      conn.rollback();
    }
  }

  // ---------------------------------------------------------------- one stream, one key

  /** Two appends of one stream would be decided on one head: the batch is refused unsent. */
  @Test
  void sameStreamTwice_isRefusedBeforeAnythingIsSent() throws SQLException {
    StreamId stream = TestStreams.stream("twice-" + UUID.randomUUID());
    List<Input> items = List.of(plain(stream, 0, rows(0, 1)), plain(stream, 1, rows(1, 1)));
    try (Connection conn = connect()) {
      assertThatThrownBy(() -> send(conn, items))
          .isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessage("the appends of a batch name distinct streams; append 2 repeats one");
      assertIdle(conn);
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(0L);
  }

  /** Two appends of one key would both be decided as unclaimed: the batch is refused unsent. */
  @Test
  void sameKeyTwice_isRefusedBeforeAnythingIsSent() throws SQLException {
    String id = UUID.randomUUID().toString();
    List<Input> items =
        List.of(
            keyed(TestStreams.stream("a-" + id), "key-" + id, 1),
            keyed(TestStreams.stream("b-" + id), "other-" + id, 0),
            keyed(TestStreams.stream("c-" + id), "key-" + id, 0));
    try (Connection conn = connect()) {
      assertThatThrownBy(() -> send(conn, items))
          .isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessage("the appends of a batch name distinct keys; append 3 repeats one");
      assertIdle(conn);
    }
    assertThat(column("SELECT count(*) FROM command_inbox")).containsExactly(0L);
  }

  // ---------------------------------------------------------------- other writers

  /** The batch waits for the lane like any append, and commits once it is free. */
  @Test
  void aForeignTransactionHoldingTheLane_theBatchWaitsThenCommits() throws Exception {
    String id = UUID.randomUUID().toString();
    List<Input> items =
        List.of(
            plain(TestStreams.stream("a-" + id), 0, rows(0, 2)),
            plain(TestStreams.stream("b-" + id), 0, rows(0, 1)));
    try (Connection holder = connect();
        Connection conn = connect();
        var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      execute(holder, "SELECT 1 FROM global_offset_lock WHERE id = 1 FOR UPDATE");
      var sent = executor.submit(() -> send(conn, items));
      awaitALockWait();
      assertFalse(sent.isDone());

      holder.commit();

      Sent result = sent.get(10, java.util.concurrent.TimeUnit.SECONDS);
      assertEquals(List.of(new Decided(STORED, 0), new Decided(STORED, 0)), result.items());
      assertEquals(OptionalLong.of(3), result.last());
      assertIdle(conn);
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(3L);
  }

  /**
   * A foreign append of one of the batch's streams commits after the batch decided and before it
   * inserts: the stream's unique key refuses the batch as a whole, and nothing of it is stored.
   */
  @Test
  void aForeignAppendBetweenDecisionAndInsert_abortsTheBatchOnTheStreamVersionKey()
      throws Exception {
    String id = UUID.randomUUID().toString();
    StreamId raced = TestStreams.stream("raced-" + id);
    List<Input> items =
        List.of(
            plain(TestStreams.stream("before-" + id), 0, rows(0, 1)),
            plain(raced, 0, rows(0, 1)),
            plain(TestStreams.stream("after-" + id), 0, rows(0, 2)));
    try (Connection foreign = connect();
        Connection conn = connect();
        var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      foreignAppend(foreign, raced);
      var sent = executor.submit(() -> send(conn, items));
      awaitALockWait();

      foreign.commit();

      var thrown =
          assertThrows(
              java.util.concurrent.ExecutionException.class,
              () -> sent.get(10, java.util.concurrent.TimeUnit.SECONDS));
      SQLException refusal = (SQLException) thrown.getCause();
      assertEquals(PostgresAppendFailures.UNIQUE_VIOLATION, refusal.getSQLState());
      assertEquals(
          PostgresAppendFailures.STREAM_VERSION_KEY, PostgresAppendFailures.constraintOf(refusal));
      assertFalse(PostgresConnectionFailures.outcomeUnknown(refusal));
      conn.rollback();
      assertIdle(conn);
    }
    assertThat(column("SELECT aggregate_id FROM event_stream"))
        .containsExactly(raced.aggregateId().value());
    assertThat(column("SELECT COALESCE(max(global_offset), 0) FROM event_stream"))
        .containsExactly(1L);
  }

  /**
   * Writes one event of {@code stream} at version 1 in {@code conn}'s open transaction, holding the
   * global write lane, as an append does.
   */
  static void foreignAppend(Connection conn, StreamId stream) throws SQLException {
    try (var ps =
        conn.prepareStatement(
            "WITH c AS (SELECT streamrune_take_offsets(1) AS next_value)"
                + " INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
                + " event_type, payload, metadata, schema_version)"
                + " SELECT c.next_value, ?, ?, 1, 'Foreign', '{}', '{}', 1 FROM c")) {
      ps.setString(1, stream.aggregateType().value());
      ps.setString(2, stream.aggregateId().value());
      ps.executeUpdate();
    }
  }

  /** Waits until a statement waits for a lock another transaction holds. */
  private static void awaitALockWait() {
    org.awaitility.Awaitility.await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> !column("SELECT 1 FROM pg_locks WHERE NOT granted").isEmpty());
  }

  // ---------------------------------------------------------------- the inbox lookup

  /**
   * The appends of fresh keys in a batch of {@link #keyedBatch}: enough that reading the whole
   * inbox once costs the planner less than looking every key up.
   */
  private static final int FRESH_KEYS = 15;

  /**
   * A keyed batch looks each key up by the primary key of {@code command_inbox} and never reads the
   * table, whatever the planner's statistics say about the inbox: never analyzed and thousands of
   * rows long, or analyzed while it was nearly empty and grown since. The batches run on one
   * connection, often enough for the driver to prepare the text on the server and for the server to
   * keep one plan for the later batches; with an inbox analyzed nearly empty, that plan is made
   * before the inbox grows and serves the batches after it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void keyedBatch_looksEachKeyUpByTheInboxIndex(boolean analyzedNearlyEmpty) throws SQLException {
    String id = UUID.randomUUID().toString();
    // Autovacuum must not analyze the inbox while the plans are made and used.
    execute("ALTER TABLE command_inbox SET (autovacuum_enabled = false)");
    try (Connection conn = connect()) {
      if (analyzedNearlyEmpty) {
        claimKeys(conn, "early-" + id, 1);
        execute(conn, "ANALYZE command_inbox");
        conn.commit();
        for (int batch = 0; batch < 16; batch++) {
          keyedBatch(conn, "warm-" + id + "-" + batch, null);
        }
      }
      claimKeys(conn, "seed-" + id, 3_000);
      flushStats(conn);
      long seqScans = inboxScans("seq_scan");
      long indexScans = inboxScans("idx_scan");
      int batches = 16;
      for (int batch = 0; batch < batches; batch++) {
        keyedBatch(conn, "probe-" + id + "-" + batch, "seed-" + id + "-" + (batch + 1));
      }
      flushStats(conn);
      assertEquals(seqScans, inboxScans("seq_scan"), "reads of the whole inbox");
      assertThat(inboxScans("idx_scan") - indexScans)
          .isGreaterThanOrEqualTo(batches * (FRESH_KEYS + 1L));
    } finally {
      execute("ALTER TABLE command_inbox RESET (autovacuum_enabled)");
    }
  }

  /**
   * Sends {@value #FRESH_KEYS} appends of fresh keys and, when {@code claimed} is given, one of
   * that claimed key, and checks their decisions.
   */
  private static void keyedBatch(Connection conn, String prefix, String claimed)
      throws SQLException {
    List<Input> items = new ArrayList<>();
    for (int i = 0; i < FRESH_KEYS; i++) {
      items.add(keyed(TestStreams.stream(prefix + "-" + i), prefix + "-" + i, 1));
    }
    if (claimed != null) {
      items.add(keyed(TestStreams.stream(prefix + "-claimed"), claimed, 1));
    }
    Sent sent = send(conn, items);
    List<Decision> expected = new ArrayList<>(Collections.nCopies(FRESH_KEYS, STORED));
    if (claimed != null) {
      expected.add(KEY_CLAIMED);
    }
    assertThat(sent.items()).extracting(Decided::decision).containsExactlyElementsOf(expected);
  }

  /** Claims the keys {@code prefix}-1 to {@code prefix}-{@code count}, and commits. */
  private static void claimKeys(Connection conn, String prefix, int count) throws SQLException {
    try (var ps =
        conn.prepareStatement(
            "INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type,"
                + " aggregate_id, final_version, event_count)"
                + " SELECT ? || '-' || g, 'PlaceOrder', ?, ?, 1, 1 FROM generate_series(1, ?) g")) {
      ps.setString(1, prefix);
      ps.setString(2, TestStreams.TYPE.value());
      ps.setString(3, prefix);
      ps.setInt(4, count);
      ps.executeUpdate();
    }
    conn.commit();
  }

  /** A scan counter of {@code command_inbox}, as the server's statistics count it. */
  private static long inboxScans(String counter) throws SQLException {
    return (Long)
        column(
                "SELECT "
                    + counter
                    + " FROM pg_stat_user_tables WHERE relid = 'command_inbox'::regclass")
            .getFirst();
  }

  // ---------------------------------------------------------------- the stream-head lookup

  /** The appends of one batch of {@link #plainBatch}. */
  private static final int PLAIN_APPENDS = 16;

  /**
   * A batch without a key or a saga looks each stream's head up by the index of {@code
   * event_stream} and never reads the table, whatever the planner's statistics say: never analyzed,
   * or analyzed while it held a few events and grown since. The batches run on one connection,
   * often enough for the driver to prepare the text on the server and for the server to keep one
   * plan for the later batches; with a table analyzed nearly empty, that plan is made before the
   * table grows and serves the batches after it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void plainBatch_looksEachHeadUpByTheStreamIndex(boolean analyzedNearlyEmpty) throws SQLException {
    String id = UUID.randomUUID().toString();
    // Autovacuum must not analyze the table while the plans are made and used.
    execute("ALTER TABLE event_stream SET (autovacuum_enabled = false)");
    try (Connection conn = connect()) {
      if (analyzedNearlyEmpty) {
        seedEvents(conn, "early-" + id, 30);
        execute(conn, "ANALYZE event_stream");
        conn.commit();
        for (int batch = 0; batch < 8; batch++) {
          plainBatch(conn, "warm-" + id + "-" + batch, 1);
        }
      }
      seedEvents(conn, "seed-" + id, 20_000);
      flushStats(conn);
      long seqScans = streamScans("seq_scan");
      long indexScans = streamScans("idx_scan");
      int batches = 8;
      for (int batch = 0; batch < batches; batch++) {
        plainBatch(conn, "probe-" + id + "-" + batch, PLAIN_APPENDS);
      }
      flushStats(conn);
      assertEquals(seqScans, streamScans("seq_scan"), "reads of the whole event_stream");
      assertThat(streamScans("idx_scan") - indexScans)
          .isGreaterThanOrEqualTo((long) batches * PLAIN_APPENDS);
    } finally {
      execute("ALTER TABLE event_stream RESET (autovacuum_enabled)");
    }
  }

  /** Sends {@code appends} plain appends of one event to fresh streams, each stored. */
  private static void plainBatch(Connection conn, String prefix, int appends) throws SQLException {
    List<Input> items = new ArrayList<>();
    for (int i = 0; i < appends; i++) {
      items.add(plain(TestStreams.stream(prefix + "-" + i), 0, rows(0, 1)));
    }
    assertThat(send(conn, items).items()).extracting(Decided::decision).containsOnly(STORED);
  }

  /** Writes {@code count} events, one per stream, and commits. */
  private static void seedEvents(Connection conn, String prefix, int count) throws SQLException {
    try (var ps =
        conn.prepareStatement(
            "WITH c AS (SELECT streamrune_take_offsets(?) AS next_value)"
                + " INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
                + " event_type, payload, metadata, schema_version)"
                + " SELECT c.next_value - ? + g, ?, ? || '-' || g, 1, 'Seed', '{}', '{}', 1"
                + " FROM c, generate_series(1, ?) g")) {
      ps.setInt(1, count);
      ps.setInt(2, count);
      ps.setString(3, TestStreams.TYPE.value());
      ps.setString(4, prefix);
      ps.setInt(5, count);
      ps.executeUpdate();
    }
    conn.commit();
  }

  /** A scan counter of {@code event_stream}, as the server's statistics count it. */
  private static long streamScans(String counter) throws SQLException {
    return (Long)
        column(
                "SELECT "
                    + counter
                    + " FROM pg_stat_user_tables WHERE relid = 'event_stream'::regclass")
            .getFirst();
  }

  // ---------------------------------------------------------------- the count of the written
  // events

  /**
   * The count of a batch's written events is a plan of its own, run once for the batch: the audit
   * entries read it once each, and a count inlined into their reads would count the events again
   * for every entry. Read from the generic plan the server keeps for the batches.
   */
  @Test
  void theWrittenEventsAreCountedOncePerBatch() throws Exception {
    Input plain = plain(TestStreams.stream("count-" + UUID.randomUUID()), 0, rows(0, 1));
    GroupCommitFlight flight =
        GroupCommitFlight.of(
            GroupCommitFlight.Shape.of(List.of(withParts(plain, false, true))), BOUND);
    String deciding =
        Arrays.stream(flight.text().split(";\n"))
            .filter(statement -> statement.startsWith("WITH it AS MATERIALIZED"))
            .findFirst()
            .orElseThrow();
    StringBuilder numbered = new StringBuilder();
    int parameter = 0;
    for (char ch : deciding.toCharArray()) {
      if (ch == '?') {
        numbered.append('$').append(++parameter);
      } else {
        numbered.append(ch);
      }
    }
    String plan;
    // The simple protocol: the statement goes as it is, its parameters unbound.
    PGSimpleDataSource simple = dataSource(PG.getJdbcUrl());
    simple.setPreferQueryMode(PreferQueryMode.SIMPLE);
    try (Connection conn = connect(simple)) {
      plan =
          query(conn, "EXPLAIN (GENERIC_PLAN, FORMAT JSON) " + numbered)
              .getFirst()
              .values()
              .iterator()
              .next()
              .toString();
      conn.rollback();
    }
    List<String> subplans = new ArrayList<>();
    JSON.readTree(plan).findValues("Subplan Name").forEach(name -> subplans.add(name.asText()));
    assertThat(subplans).containsOnlyOnce("CTE n");
  }

  // ---------------------------------------------------------------- the plan of the deciding
  // statement

  /**
   * The server plans the statement that decides a batch once for the batches that follow: a plan
   * made for one batch's values serves every later batch of the shape, and planning the statement
   * again for each batch would cost about as much as running it.
   */
  @Test
  void batches_keepOnePlanOfTheDecidingStatement() throws SQLException {
    try (Connection conn = connect()) {
      for (int batch = 0; batch < 16; batch++) {
        List<Input> items = new ArrayList<>();
        List<SagaOrigin> sagas = new ArrayList<>();
        for (int item = 0; item < 4; item++) {
          String id = UUID.randomUUID().toString();
          SagaOrigin saga = SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("saga-" + id));
          sagas.add(saga);
          items.add(
              new Input(
                  TestStreams.stream("plan-" + id),
                  new Version(0),
                  rows(0, 1),
                  new Claim(IdempotencyKey.of("key-" + id), "PlaceOrder"),
                  saga,
                  List.of(),
                  List.of()));
        }
        runningSagas(sagas);
        assertThat(send(conn, items).items()).extracting(Decided::decision).containsOnly(STORED);
      }
      // The driver prepares the text on the server from its fifth send on.
      List<Map<String, Object>> statements =
          query(
              conn,
              "SELECT generic_plans, custom_plans FROM pg_prepared_statements"
                  + " WHERE statement LIKE '%WITH it AS MATERIALIZED%'");
      conn.commit();
      assertThat(statements).as("the prepared deciding statement").hasSize(1);
      Map<String, Object> plans = statements.getFirst();
      assertThat((Long) plans.get("generic_plans")).isGreaterThanOrEqualTo(10);
      assertEquals(0L, plans.get("custom_plans"));
    }
  }

  // ---------------------------------------------------------------- inputs

  private static Input plain(StreamId stream, long expected, List<EventRow> rows) {
    return new Input(stream, new Version(expected), rows, null, null, List.of(), List.of());
  }

  private static Input keyed(StreamId stream, String key, int events) {
    return new Input(
        stream,
        new Version(0),
        rows(0, events),
        new Claim(IdempotencyKey.of(key), "PlaceOrder"),
        null,
        List.of(),
        List.of());
  }

  private static Input fenced(StreamId stream, SagaOrigin saga) {
    return new Input(stream, new Version(0), rows(0, 2), null, saga, List.of(), List.of());
  }

  /** {@code in} with an outbox entry and an audit entry per event, as asked. */
  private static Input withParts(Input in, boolean outbox, boolean audit) {
    List<OutboxEntry> entries = new ArrayList<>();
    List<EventAuditEntry> audits = new ArrayList<>();
    for (EventRow row : in.rows()) {
      boolean even = row.version() % 2 == 0;
      entries.add(
          entry(
                  in.stream().aggregateId().value() + "#" + row.version(),
                  "{\"n\":" + row.version() + "}",
                  even ? null : in.stream())
              .withTraceLink(
                  SpanLink.ofW3c("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331")));
      audits.add(
          audit(
              in.stream(),
              row.version(),
              Instant.parse("2026-12-02T10:15:30.123456789Z"),
              even ? "user-1" : null,
              even ? null : "cause-1"));
    }
    return new Input(
        in.stream(),
        in.expected(),
        in.rows(),
        in.claim(),
        in.forwardOf(),
        outbox ? entries : List.of(),
        audit ? audits : List.of());
  }

  private static List<EventRow> rows(long after, int count) {
    List<EventRow> rows = new ArrayList<>();
    for (int i = 1; i <= count; i++) {
      long version = after + i;
      rows.add(
          new EventRow(
              version, "Type" + i, "{\"v\": " + version + "}", "{\"m\": " + version + "}", i));
    }
    return rows;
  }

  private static OutboxEntry entry(String id, String payload, StreamId stream) {
    return OutboxEntry.pending(OutboxEntryId.of(id), payload, "Happened", stream);
  }

  private static EventAuditEntry audit(
      StreamId stream, long version, Instant occurredAt, String user, String causation) {
    return new EventAuditEntry(
        EventId.of(stream.value() + "@" + version),
        EventType.of("Happened"),
        stream,
        new Version(version),
        CommandId.of("command"),
        CorrelationId.of("correlation"),
        causation == null ? null : new CausationId(causation),
        user == null ? null : new UserId(user),
        occurredAt);
  }

  private static void runningSaga(SagaOrigin saga) throws SQLException {
    saga(saga.sagaId(), saga.sagaType().value(), "RUNNING", false);
  }

  private static void runningSagas(List<SagaOrigin> sagas) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "INSERT INTO saga_state (saga_id, saga_type, status, state_json)"
                    + " SELECT s, ?, 'RUNNING', '{}' FROM unnest(?::text[]) AS s")) {
      ps.setString(1, SAGA_TYPE.value());
      ps.setArray(
          2, conn.createArrayOf("text", sagas.stream().map(s -> s.sagaId().value()).toArray()));
      ps.executeUpdate();
    }
  }

  private static void saga(SagaId id, String type, String status, boolean episode)
      throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "INSERT INTO saga_state (saga_id, saga_type, status, state_json, episode_version,"
                    + " episode_claimed_at) VALUES (?, ?, ?, '{}', CASE WHEN ? THEN 1 END,"
                    + " CASE WHEN ? THEN now() END)")) {
      ps.setString(1, id.value());
      ps.setString(2, type);
      ps.setString(3, status);
      ps.setBoolean(4, episode);
      ps.setBoolean(5, episode);
      ps.executeUpdate();
    }
  }

  private static void lockKey(Connection conn, IdempotencyKey key) throws SQLException {
    try (var ps = conn.prepareStatement("SELECT pg_advisory_xact_lock(?, ?)")) {
      ps.setInt(1, SagaFenceLock.INBOX_CLASS_ID);
      ps.setInt(2, SagaFenceLock.objectId(key));
      ps.execute();
    }
  }

  // ---------------------------------------------------------------- sending

  private static Sent send(Connection conn, List<Input> items) throws SQLException {
    return GroupCommitFlight.of(GroupCommitFlight.Shape.of(items), BOUND)
        .send(conn, items, NO_HAND_OVER);
  }

  /**
   * Sends {@code items}, which must be refused; then one rollback leaves the connection usable and
   * every table as it was. The streams, keys and sagas of the items are named nowhere in the error
   * but in the server's own DETAIL of a unique violation, which shows the duplicated value.
   */
  private static SQLException refused(Connection conn, List<Input> items) throws SQLException {
    Map<String, Object> before = tables();
    SQLException refusal = assertThrows(SQLException.class, () -> send(conn, items));
    conn.rollback();
    assertIdle(conn);
    assertEquals(before, tables());
    try (var st = conn.createStatement();
        var rs = st.executeQuery("SELECT 1")) {
      assertTrue(rs.next());
    }
    conn.rollback();
    String shown = ((PSQLException) refusal).getServerErrorMessage().getMessage();
    if (!PostgresAppendFailures.UNIQUE_VIOLATION.equals(refusal.getSQLState())) {
      shown += " " + ((PSQLException) refusal).getServerErrorMessage().getDetail();
    }
    for (Input in : items) {
      assertThat(shown).doesNotContain(in.stream().aggregateId().value());
      if (in.claim() != null) {
        assertThat(shown).doesNotContain(in.claim().key().value());
      }
      if (in.forwardOf() != null) {
        assertThat(shown).doesNotContain(in.forwardOf().sagaId().value());
      }
    }
    return refusal;
  }

  private static void assertIdle(Connection conn) throws SQLException {
    assertEquals(TransactionState.IDLE, conn.unwrap(BaseConnection.class).getTransactionState());
  }

  /**
   * Makes the backend of {@code conn} publish its pending statistics: it does so when it goes idle
   * after the next transaction, before it answers.
   */
  private static void flushStats(Connection conn) throws SQLException {
    execute(conn, "SELECT pg_stat_force_next_flush()");
    conn.commit();
  }

  /**
   * The calls of {@code streamrune_take_offsets}, as the server's statistics count them for the
   * sessions with {@code track_functions} on.
   */
  private static long laneCalls() throws SQLException {
    return (Long)
        column(
                "SELECT COALESCE((SELECT calls FROM pg_stat_user_functions"
                    + " WHERE funcname = 'streamrune_take_offsets'), 0)")
            .getFirst();
  }

  // ---------------------------------------------------------------- connections

  private static PGSimpleDataSource dataSource(String url) {
    var ds = new PGSimpleDataSource();
    ds.setUrl(url);
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    return ds;
  }

  private static Connection connect() throws SQLException {
    return connect(dataSource);
  }

  private static Connection connect(PGSimpleDataSource ds) throws SQLException {
    Connection conn = ds.getConnection();
    conn.setAutoCommit(false);
    return conn;
  }

  /**
   * A connection whose methods named in {@code replaced} do that instead; {@code ps.} names a
   * method of its prepared statements.
   */
  private static Connection proxied(Connection target, Map<String, Callable<Object>> replaced) {
    return proxy(
        Connection.class,
        target,
        "",
        replaced,
        result ->
            result instanceof PreparedStatement ps
                ? proxy(PreparedStatement.class, ps, "ps.", replaced, same -> same)
                : result);
  }

  /**
   * A view of {@code target} whose prepared statements call {@code describe} on themselves right
   * before they execute, and keep what it returned in {@code described}.
   */
  private static Connection describing(Connection target, Method describe, List<Object> described) {
    return proxy(
        Connection.class,
        target,
        "",
        Map.of(),
        result ->
            result instanceof PreparedStatement ps
                ? PreparedStatement.class.cast(
                    Proxy.newProxyInstance(
                        PreparedStatement.class.getClassLoader(),
                        new Class<?>[] {PreparedStatement.class},
                        (_, method, args) -> {
                          try {
                            if (method.getName().equals("execute")) {
                              described.add(describe.invoke(ps));
                            }
                            return method.invoke(ps, args);
                          } catch (InvocationTargetException e) {
                            throw e.getCause();
                          }
                        }))
                : result);
  }

  private static <T> T proxy(
      Class<T> type,
      T target,
      String prefix,
      Map<String, Callable<Object>> replaced,
      java.util.function.UnaryOperator<Object> result) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (_, method, args) -> {
              Callable<Object> replacement = replaced.get(prefix + method.getName());
              if (replacement != null) {
                return replacement.call();
              }
              try {
                return result.apply(method.invoke(target, args));
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            }));
  }

  // ---------------------------------------------------------------- reading back

  private static Map<String, Object> storedEvent(long offset, StreamId stream, EventRow row) {
    Map<String, Object> stored = new LinkedHashMap<>();
    stored.put("global_offset", offset);
    stored.put("aggregate_type", stream.aggregateType().value());
    stored.put("aggregate_id", stream.aggregateId().value());
    stored.put("version", row.version());
    stored.put("event_type", row.eventType());
    stored.put("payload", row.payloadJson());
    stored.put("metadata", row.metadataJson());
    stored.put("schema_version", row.schemaVersion());
    return stored;
  }

  private static Map<String, Object> inboxRow(
      String key, String aggregateId, long finalVersion, int eventCount) {
    Map<String, Object> row = new LinkedHashMap<>();
    row.put("idempotency_key", key);
    row.put("command_type", "PlaceOrder");
    row.put("aggregate_id", aggregateId);
    row.put("final_version", finalVersion);
    row.put("event_count", eventCount);
    return row;
  }

  /** Every column but the two the database numbers and stamps. */
  private static List<Map<String, Object>> outboxRows() throws SQLException {
    return query(
        "SELECT entry_id, payload::text AS payload, payload_type, status, attempts, last_error,"
            + " processed_at, next_retry_at, aggregate_type, aggregate_id, claimed_at, claimed_by,"
            + " skipped_at, skipped_by, skip_reason, trace_id, span_id FROM outbox_events"
            + " ORDER BY seq");
  }

  /** Every column but the id; {@code occurred_at} as epoch microseconds. */
  private static List<Map<String, Object>> auditRows() throws SQLException {
    return query(
        "SELECT event_id, event_type, aggregate_type, aggregate_id, version, command_id,"
            + " correlation_id, causation_id, user_id,"
            + " trunc(extract(epoch FROM occurred_at) * 1000000)::text AS occurred_at"
            + " FROM event_audit_log ORDER BY id");
  }

  /** The whole content of every table an append writes. */
  private static Map<String, Object> tables() throws SQLException {
    Map<String, Object> content = new HashMap<>();
    for (String table : TABLES) {
      content.put(table, column("SELECT t::text FROM " + table + " t ORDER BY 1"));
    }
    return content;
  }

  private static List<Object> column(String sql) throws SQLException {
    List<Object> values = new ArrayList<>();
    for (Map<String, Object> row : query(sql)) {
      values.add(row.values().iterator().next());
    }
    return values;
  }

  private static List<Map<String, Object>> query(String sql) throws SQLException {
    try (Connection conn = dataSource.getConnection()) {
      return query(conn, sql);
    }
  }

  private static List<Map<String, Object>> query(Connection conn, String sql) throws SQLException {
    try (var st = conn.createStatement();
        var rs = st.executeQuery(sql)) {
      List<Map<String, Object>> rows = new ArrayList<>();
      var meta = rs.getMetaData();
      while (rs.next()) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 1; i <= meta.getColumnCount(); i++) {
          row.put(meta.getColumnLabel(i), rs.getObject(i));
        }
        rows.add(row);
      }
      return rows;
    }
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection conn = dataSource.getConnection()) {
      execute(conn, statements);
    }
  }

  private static void execute(Connection conn, String... statements) throws SQLException {
    try (var st = conn.createStatement()) {
      for (String statement : statements) {
        st.execute(statement);
      }
    }
  }
}
