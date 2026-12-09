package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.TransactionState;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.util.PSQLException;
import org.streamrune.core.CommandInbox.InboxResult;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxOrderingViolationException;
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
import org.streamrune.core.types.SpanId;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.TraceId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.postgres.AppendFlight.Claim;
import org.streamrune.postgres.AppendFlight.Input;
import org.streamrune.postgres.AppendFlight.Shape;
import org.streamrune.runtime.jdbc.EventAppendSupport.EventRow;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * One append as one multi-statement text that ends with its own {@code COMMIT}: what it stores,
 * what each refusal looks like and leaves behind, and that the client waits for the server once.
 */
@Testcontainers
class AppendFlightIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("append_flight");

  private static final List<String> TABLES =
      List.of(
          "global_offset_lock",
          "event_stream",
          "outbox_events",
          "event_audit_log",
          "command_inbox");

  private static final StatementTimeout BOUND = StatementTimeout.of(Duration.ofSeconds(30));

  private static final Shape PLAIN = new Shape(false, false, true, false, false);
  private static final Shape ALL = new Shape(true, true, true, true, true);

  private static final SagaType SAGA_TYPE = SagaType.of("flight.Saga");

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

  // ---------------------------------------------------------------- what is stored

  @Test
  void plain_storesEventsAndReturnsTheLastOffset() throws SQLException {
    StreamId stream = TestStreams.stream("plain");
    List<EventRow> rows = rows(0, 3);
    try (Connection conn = connect()) {
      assertEquals(OptionalLong.of(3), send(conn, plain(stream, 0, rows)));
      assertEquals(OptionalLong.of(5), send(conn, plain(stream, 3, rows(3, 2))));
      assertIdle(conn);
    }

    assertThat(
            query(
                "SELECT global_offset, aggregate_type, aggregate_id, version, event_type,"
                    + " payload::text AS payload, metadata::text AS metadata, schema_version"
                    + " FROM event_stream ORDER BY global_offset LIMIT 3"))
        .containsExactly(
            storedEvent(1, stream, rows.get(0)),
            storedEvent(2, stream, rows.get(1)),
            storedEvent(3, stream, rows.get(2)));
    assertThat(column("SELECT version FROM event_stream ORDER BY global_offset"))
        .containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(column("SELECT COALESCE(max(global_offset), 0) FROM event_stream"))
        .containsExactly(5L);
  }

  @Test
  void all_storesEventsOutboxAudit() throws SQLException {
    Input in = input(ALL);
    runningSaga(in.forwardOf());
    try (Connection conn = connect()) {
      assertEquals(OptionalLong.of(2), send(conn, in));
      assertIdle(conn);
    }

    assertThat(column("SELECT version FROM event_stream ORDER BY global_offset"))
        .containsExactly(1L, 2L);
    List<Map<String, Object>> outbox = outboxRows();
    List<Map<String, Object>> audit = auditRows();
    assertThat(outbox).hasSize(2);
    assertThat(audit).hasSize(2);

    execute("TRUNCATE outbox_events, event_audit_log");
    in.outbox().forEach(outboxStore::save);
    auditStore.saveAll(in.audit());
    assertEquals(outboxRows(), outbox);
    assertEquals(auditRows(), audit);

    InboxResult claim = new PostgresCommandInbox(dataSource).find(in.claim().key()).orElseThrow();
    assertEquals(in.claim().commandType(), claim.commandType());
    assertEquals(in.stream(), claim.streamId());
    assertEquals(new Version(2), claim.finalVersion());
    assertThat(claim.globalOffsets()).containsExactly(GlobalOffset.of(1), GlobalOffset.of(2));
  }

  @Test
  void keyedWithoutEvents_storesTheClaimOnly() throws SQLException {
    Input in = input(new Shape(true, false, false, false, false));
    try (Connection conn = connect()) {
      assertEquals(OptionalLong.empty(), send(conn, in));
      assertIdle(conn);
    }

    InboxResult claim = new PostgresCommandInbox(dataSource).find(in.claim().key()).orElseThrow();
    assertEquals(new Version(0), claim.finalVersion());
    assertThat(claim.globalOffsets()).isEmpty();
    assertThat(column("SELECT COALESCE(max(global_offset), 0) FROM event_stream"))
        .containsExactly(0L);
  }

  @Test
  void outboxSeqFollowsOffsets_under32Threads() throws Exception {
    int threads = 32;
    int appends = 2_000;
    try (var pool = Executors.newFixedThreadPool(threads)) {
      List<Future<?>> done = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        int thread = t;
        done.add(
            pool.submit(
                () -> {
                  try (Connection conn = connect()) {
                    for (int i = thread; i < appends; i += threads) {
                      send(conn, withOutboxPerEvent(TestStreams.stream("seq-" + i), 1 + i % 3));
                    }
                  }
                  return null;
                }));
      }
      for (Future<?> each : done) {
        each.get(120, TimeUnit.SECONDS);
      }
    }

    List<Object> offsets =
        column(
            "SELECT e.global_offset FROM outbox_events o LEFT JOIN event_stream e"
                + " ON o.entry_id = e.aggregate_id || '#' || e.version ORDER BY o.seq");
    long events = (long) column("SELECT count(*) FROM event_stream").getFirst();
    assertThat(column("SELECT count(DISTINCT aggregate_id) FROM event_stream"))
        .containsExactly((long) appends);
    assertThat(offsets).hasSize((int) events).doesNotContainNull();
    long previous = 0;
    for (Object offset : offsets) {
      assertThat((long) offset).as("offset at the next seq").isGreaterThan(previous);
      previous = (long) offset;
    }
    assertEquals(events, previous, "offsets are dense");
  }

  @Test
  void outboxEntriesKeepTheirOwnStreamAndTraceLink() throws SQLException {
    StreamId own = TestStreams.stream("own");
    String trace = "0af7651916cd43dd8448eb211c80319c";
    String span = "b7ad6b7169203331";
    List<OutboxEntry> entries =
        List.of(
            entry("o-1", "{\"n\":1}", TestStreams.stream("other")),
            entry("o-2", "{\"n\":2}", null),
            entry("o-3", "{\"n\":3}", own).withTraceLink(SpanLink.ofW3c(trace, span)),
            entry("o-4", "{\"n\":4}", own)
                .withTraceLink(new SpanLink(TraceId.of("not-w3c"), SpanId.of("not-w3c"))));
    try (Connection conn = connect()) {
      send(conn, new Input(own, new Version(0), rows(0, 1), null, null, entries, List.of()));
    }

    List<Map<String, Object>> stored = outboxRows();
    assertThat(stored)
        .extracting(
            r -> r.get("entry_id"),
            r -> r.get("aggregate_type"),
            r -> r.get("aggregate_id"),
            r -> r.get("trace_id"),
            r -> r.get("span_id"))
        .containsExactly(
            tuple("o-1", "test", "other", null, null),
            tuple("o-2", null, null, null, null),
            tuple("o-3", "test", "own", trace, span),
            tuple("o-4", "test", "own", null, null));

    execute("TRUNCATE outbox_events");
    entries.forEach(outboxStore::save);
    assertEquals(outboxRows(), stored);
  }

  @Test
  void anOutboxEntryThatIsAlreadyStoredIsKept() throws SQLException {
    StreamId stream = TestStreams.stream("again");
    outboxStore.save(entry("dup", "{\"first\":true}", stream));
    List<OutboxEntry> entries =
        List.of(
            entry("dup", "{\"first\":false}", stream),
            entry("new", "{\"n\":1}", stream),
            entry("new", "{\"n\":2}", stream));
    try (Connection conn = connect()) {
      send(conn, new Input(stream, new Version(0), rows(0, 1), null, null, entries, List.of()));
    }

    assertThat(column("SELECT payload::text FROM outbox_events ORDER BY seq"))
        .containsExactly("{\"first\": true}", "{\"n\": 1}");
  }

  @Test
  void auditOccurredAt_keepsMicroseconds() throws SQLException {
    StreamId stream = TestStreams.stream("instants");
    List<Instant> instants =
        List.of(
            Instant.parse("2026-12-02T10:15:30.123456789Z"),
            Instant.parse("2026-12-02T10:15:30.123456499Z"),
            Instant.parse("2026-12-02T10:15:30.123456500Z"),
            Instant.parse("2026-12-02T10:15:30.999999999Z"),
            Instant.parse("1969-12-31T23:59:59.999999999Z"),
            Instant.parse("1960-02-29T01:02:03.000000501Z"),
            Instant.parse("2400-07-01T00:00:00.000001Z"),
            Instant.parse("9999-12-31T23:59:59.123457Z"));
    List<EventAuditEntry> entries = new ArrayList<>();
    for (int i = 0; i < instants.size(); i++) {
      entries.add(audit(stream, i + 1, instants.get(i), null, null));
    }
    try (Connection conn = connect()) {
      send(
          conn,
          new Input(
              stream, new Version(0), rows(0, instants.size()), null, null, List.of(), entries));
    }
    List<Map<String, Object>> stored = auditRows();

    execute("TRUNCATE event_audit_log");
    auditStore.saveAll(entries);
    assertEquals(auditRows(), stored);
    assertThat(stored.getFirst().get("occurred_at")).isEqualTo("1796206530123457");
  }

  /** Connection parameters the driver may be configured with; {@code -1} forces binary transfer. */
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
  void textIsStoredVerbatim(String driverSetting) throws Exception {
    List<String> texts =
        List.of(
            "{a,b}",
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
    StreamId stream = TestStreams.stream("verbatim");
    List<EventRow> rows = new ArrayList<>();
    List<OutboxEntry> outbox = new ArrayList<>();
    List<EventAuditEntry> audit = new ArrayList<>();
    for (int i = 0; i < texts.size(); i++) {
      String json = JSON.writeValueAsString(Map.of("v", texts.get(i)));
      rows.add(new EventRow(i + 1, "Happened", json, json, 1));
      outbox.add(entry("text-" + i, json, stream));
      String user = texts.get(i).isBlank() ? null : texts.get(i);
      audit.add(audit(stream, i + 1, Instant.EPOCH, user, user));
    }
    var ds = dataSource(PG.getJdbcUrl() + "&" + driverSetting);
    try (Connection conn = connect(ds)) {
      send(conn, new Input(stream, new Version(0), rows, null, null, outbox, audit));
      assertIdle(conn);
    }

    assertEquals(texts, column("SELECT payload->>'v' FROM event_stream ORDER BY global_offset"));
    assertEquals(texts, column("SELECT metadata->>'v' FROM event_stream ORDER BY global_offset"));
    assertEquals(texts, column("SELECT payload->>'v' FROM outbox_events ORDER BY seq"));
    List<String> users = texts.stream().map(text -> text.isBlank() ? null : text).toList();
    assertEquals(users, column("SELECT user_id FROM event_audit_log ORDER BY id"));
    assertEquals(users, column("SELECT causation_id FROM event_audit_log ORDER BY id"));
  }

  /** Every shape, more often than the driver needs to switch to a named statement. */
  @ParameterizedTest
  @MethodSource("driverSettings")
  void everyShapeUnderEveryDriverSetting(String driverSetting) throws SQLException {
    try (Connection conn = connect(dataSource(PG.getJdbcUrl() + "&" + driverSetting))) {
      everyShapeSevenTimes(conn, conn);
      theGuardsRefuse(conn);
    }
  }

  /** Tools and proxies ask a statement for its metadata before they execute it. */
  @ParameterizedTest
  @ValueSource(strings = {"getMetaData", "getParameterMetaData"})
  void aStatementThatIsDescribedBeforeItIsExecuted(String description) throws Exception {
    var describe = PreparedStatement.class.getMethod(description);
    try (Connection conn = connect()) {
      List<Object> described = new ArrayList<>();
      everyShapeSevenTimes(conn, preparing(conn, ps -> described.add(describe.invoke(ps))));
      assertThat(described).hasSize(7 * shapes().size());
    }
  }

  /**
   * A description takes a snapshot, after which the server refuses to change the isolation level:
   * such a session needs READ COMMITTED as its default. Nothing is stored.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aDescribedAppendOfASessionWithAnotherDefaultIsolation(boolean described)
      throws SQLException {
    String url =
        PG.getJdbcUrl()
            + "&options=-c%20default_transaction_isolation=serializable"
            + (described ? "&prepareThreshold=-1" : "");
    for (Shape shape : List.of(PLAIN, ALL)) {
      Input in = input(shape);
      if (shape.fenced()) {
        runningSaga(in.forwardOf());
      }
      try (Connection conn = connect(dataSource(url))) {
        if (described) {
          refused(conn, in, "25001");
        } else {
          send(conn, in);
          assertIdle(conn);
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"always", "conservative"})
  void theDriversAutosaveSendsNoSavepoint(String autosave) throws Exception {
    try (var proxy = new SyncCountingProxy(PG.getHost(), PG.getMappedPort(5432))) {
      var ds = dataSource(proxy.jdbcUrl(PG.getDatabaseName()) + "&autosave=" + autosave);
      try (Connection conn = connect(ds)) {
        Input first = input(ALL);
        runningSaga(first.forwardOf());
        send(conn, first);
        long parses = proxy.parses();
        for (int i = 0; i < 7; i++) {
          Input in = input(ALL);
          runningSaga(in.forwardOf());
          send(conn, in);
        }
        assertThat(proxy.savepoints()).isZero();
        assertThat(proxy.parses()).isGreaterThan(parses);

        // The control: an ordinary statement of the same connection does get its savepoint.
        try (var ps = conn.prepareStatement("SELECT 1")) {
          for (int i = 0; i < 7; i++) {
            ps.executeQuery().close();
          }
        }
        conn.rollback();
        assertThat(proxy.savepoints()).isPositive();
      }
    }
  }

  /** Sends each shape seven times through {@code through}, a view of {@code conn}. */
  private static void everyShapeSevenTimes(Connection conn, Connection through)
      throws SQLException {
    long stored = 0;
    for (Shape shape : shapes()) {
      for (int i = 0; i < 7; i++) {
        Input in = input(shape);
        if (shape.fenced()) {
          runningSaga(in.forwardOf());
        }
        OptionalLong last = send(through, in);
        stored += in.rows().size();
        assertEquals(
            shape.events() ? OptionalLong.of(stored) : OptionalLong.empty(),
            last,
            shape.toString());
        assertIdle(conn);
      }
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(stored);
    assertThat(column("SELECT count(*) FROM command_inbox"))
        .containsExactly(7 * shapes().stream().filter(Shape::keyed).count());
  }

  private static void theGuardsRefuse(Connection conn) throws SQLException {
    Input stored = input(ALL);
    runningSaga(stored.forwardOf());
    send(conn, stored);
    refused(conn, stored, "SR410");
    Input stale = input(ALL);
    runningSaga(stale.forwardOf());
    assertEquals(
        "2",
        refused(
            conn,
            new Input(
                stored.stream(),
                new Version(1),
                stale.rows(),
                stale.claim(),
                stale.forwardOf(),
                stale.outbox(),
                stale.audit()),
            "SR409"));
    refused(conn, input(ALL), "SR411");
    Input busy = input(ALL);
    runningSaga(busy.forwardOf());
    try (Connection holder = connect()) {
      lockKey(holder, busy.claim().key());
      refused(conn, busy, "SR412");
      holder.rollback();
      SagaOrigin saga = busy.forwardOf();
      SagaFenceLock.lockExclusive(
          holder, saga.sagaType(), saga.sagaId(), StatementTimeout.DISABLED);
      refused(conn, busy, "SR413");
      holder.rollback();
    }
    send(conn, busy);
  }

  @Test
  void twoThousandEvents() throws SQLException {
    StreamId stream = TestStreams.stream("many");
    int count = 2_000;
    List<OutboxEntry> outbox = new ArrayList<>();
    List<EventAuditEntry> audit = new ArrayList<>();
    for (int version = 1; version <= count; version++) {
      outbox.add(entry("many#" + version, "{\"v\":" + version + "}", stream));
      audit.add(audit(stream, version, Instant.EPOCH, "user", null));
    }
    try (Connection conn = connect()) {
      assertEquals(
          OptionalLong.of(count),
          send(conn, new Input(stream, new Version(0), rows(0, count), null, null, outbox, audit)));
    }

    assertThat(
            column(
                "SELECT count(*) FROM event_stream WHERE global_offset = version"
                    + " AND payload = jsonb_build_object('v', version)"))
        .containsExactly((long) count);
    assertThat(
            column(
                "SELECT (payload->>'v')::bigint - row_number() OVER (ORDER BY seq)"
                    + " FROM outbox_events"))
        .hasSize(count)
        .containsOnly(0L);
    assertThat(column("SELECT version - row_number() OVER (ORDER BY id) FROM event_audit_log"))
        .hasSize(count)
        .containsOnly(0L);
  }

  @Test
  void twoMegabyteEvent() throws SQLException {
    StreamId stream = TestStreams.stream("large");
    String text = "x\"\\😀".repeat(350_000);
    String json = JSON.valueToTree(Map.of("v", text)).toString();
    assertThat(json.length()).isGreaterThan(2 * 1024 * 1024);
    try (Connection conn = connect()) {
      send(conn, plain(stream, 0, List.of(new EventRow(1, "Large", json, "{}", 1))));
    }

    assertThat(column("SELECT payload->>'v' FROM event_stream")).containsExactly(text);
  }

  @Test
  void aStrictChannelRefusesAnEntryWithoutAStreamBeforeAConnectionIsNeeded() {
    List<OutboxEntry> entries =
        List.of(entry("s-1", "{}", TestStreams.stream("s")), entry("s-2", "{}", null));
    assertThatThrownBy(() -> new PostgresOutboxStore(dataSource).requireStrictStreams(entries))
        .isInstanceOf(OutboxOrderingViolationException.class);
    outboxStore.requireStrictStreams(entries);
  }

  // ---------------------------------------------------------------- refusals

  @ParameterizedTest
  @ValueSource(longs = {0, 2, 7})
  void versionMismatch_isRefusedWithTheHead(long expected) throws SQLException {
    StreamId stream = TestStreams.stream("occ");
    try (Connection conn = connect()) {
      send(conn, plain(stream, 0, rows(0, 1)));
      for (Shape shape : shapes()) {
        if (!shape.events()) {
          continue;
        }
        Input like = input(shape);
        if (shape.fenced()) {
          runningSaga(like.forwardOf());
        }
        Input in =
            new Input(
                stream,
                new Version(expected),
                like.rows(),
                like.claim(),
                like.forwardOf(),
                like.outbox(),
                like.audit());
        assertEquals("1", refused(conn, in, "SR409"), shape.toString());
      }
    }
  }

  @Test
  void staleVersion() throws SQLException {
    StreamId stream = TestStreams.stream("stale");
    try (Connection conn = connect()) {
      send(conn, plain(stream, 0, rows(0, 3)));
      assertEquals("3", refused(conn, plain(stream, 1, rows(1, 1)), "SR409"));
    }
  }

  @Test
  void futureVersion() throws SQLException {
    try (Connection conn = connect()) {
      assertEquals("0", refused(conn, plain(TestStreams.stream("future"), 1, rows(1, 1)), "SR409"));
    }
  }

  @Test
  void duplicateKey() throws SQLException {
    Input first = input(ALL);
    runningSaga(first.forwardOf());
    try (Connection conn = connect()) {
      send(conn, first);
      // The claim is checked before the saga, the version and the event ids.
      refused(conn, first, "SR410");
      Input empty =
          new Input(
              first.stream(), new Version(2), List.of(), first.claim(), null, List.of(), List.of());
      refused(conn, empty, "SR410");
    }
  }

  @ParameterizedTest
  @CsvSource({
    "COMPLETED, false, flight.Saga",
    "COMPENSATED, false, flight.Saga",
    "FAILED, false, flight.Saga",
    "COMPENSATING, true, flight.Saga",
    "RUNNING, true, flight.Saga",
    "RUNNING, false, flight.Other"
  })
  void sagaNotForward(String status, boolean episode, String type) throws SQLException {
    Input in = input(ALL);
    saga(in.forwardOf().sagaId(), type, status, episode);
    try (Connection conn = connect()) {
      refused(conn, in, "SR411");
    }
  }

  @Test
  void sagaMissing() throws SQLException {
    try (Connection conn = connect()) {
      refused(conn, input(ALL), "SR411");
    }
  }

  @Test
  void keyHeld() throws SQLException {
    Input in = input(ALL);
    runningSaga(in.forwardOf());
    try (Connection holder = connect();
        Connection conn = connect()) {
      lockKey(holder, in.claim().key());
      refused(conn, in, "SR412");

      holder.rollback();
      assertEquals(OptionalLong.of(2), send(conn, in));
    }
  }

  @Test
  void fenceHeldExclusively() throws SQLException {
    Input in = input(ALL);
    runningSaga(in.forwardOf());
    try (Connection holder = connect();
        Connection conn = connect()) {
      SagaFenceLock.lockExclusive(
          holder, in.forwardOf().sagaType(), in.forwardOf().sagaId(), StatementTimeout.DISABLED);
      refused(conn, in, "SR413");

      holder.rollback();
      assertEquals(OptionalLong.of(2), send(conn, in));
    }
  }

  @Test
  void exclusiveWaiterQueued() throws Exception {
    Input in = input(ALL);
    SagaOrigin saga = in.forwardOf();
    runningSaga(saga);
    try (Connection sharedHolder = connect();
        Connection waiter = connect();
        Connection conn = connect();
        var pool = Executors.newSingleThreadExecutor()) {
      lockFenceShared(sharedHolder, saga);
      Future<?> exclusive =
          pool.submit(
              () -> {
                SagaFenceLock.lockExclusive(
                    waiter, saga.sagaType(), saga.sagaId(), StatementTimeout.DISABLED);
                return null;
              });
      Awaitility.await()
          .until(
              () ->
                  column("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")
                          .size()
                      == 1);

      refused(conn, in, "SR413");

      sharedHolder.rollback();
      exclusive.get(10, TimeUnit.SECONDS);
      waiter.rollback();
      assertEquals(OptionalLong.of(2), send(conn, in));
    }
  }

  @Test
  void fenceSharedByOthers_isGranted() throws SQLException {
    Input in = input(ALL);
    runningSaga(in.forwardOf());
    try (Connection other = connect();
        Connection conn = connect()) {
      lockFenceShared(other, in.forwardOf());
      assertEquals(OptionalLong.of(2), send(conn, in));
      other.rollback();
    }
  }

  @Test
  void theFenceReadsTheSagaAsItIsAfterTheClaim() throws Exception {
    // A trigger holds the flight on the server inside its claim; the saga leaves its forward phase
    // meanwhile. A snapshot older than the fence's own statements would still read it as forward.
    Input in = input(ALL);
    SagaOrigin saga = in.forwardOf();
    runningSaga(saga);
    execute(
        "CREATE FUNCTION hold_claim() RETURNS trigger LANGUAGE plpgsql AS"
            + " 'BEGIN PERFORM pg_advisory_xact_lock(42); RETURN NEW; END'",
        "CREATE TRIGGER hold_claim BEFORE INSERT ON command_inbox"
            + " FOR EACH ROW EXECUTE FUNCTION hold_claim()");
    try (Connection gate = connect();
        Connection conn = connect();
        var pool = Executors.newSingleThreadExecutor()) {
      try (var st = gate.createStatement()) {
        st.execute("SELECT pg_advisory_xact_lock(42)");
      }
      Future<OptionalLong> flight = pool.submit(() -> send(conn, in));
      Awaitility.await()
          .until(
              () ->
                  column("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")
                          .size()
                      == 1);
      execute(
          "UPDATE saga_state SET status = 'COMPENSATING', episode_version = 1,"
              + " episode_claimed_at = now()");
      gate.rollback();

      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> flight.get(10, TimeUnit.SECONDS));
      assertEquals("SR411", ((SQLException) failure.getCause()).getSQLState());
      conn.rollback();
    } finally {
      execute("DROP TRIGGER hold_claim ON command_inbox", "DROP FUNCTION hold_claim()");
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(0L);
    assertThat(column("SELECT count(*) FROM command_inbox")).containsExactly(0L);
  }

  @Test
  void theFenceReadsTheSagaAsItIsAfterItsLock() throws Exception {
    // A function of the lock's name, found first on the flight's search path, holds the flight
    // between the start of the lock's statement and the lock; the saga leaves its forward phase
    // meanwhile. A read in the lock's own statement would use a snapshot from before that.
    Input in = input(ALL);
    SagaOrigin saga = in.forwardOf();
    runningSaga(saga);
    execute(
        "CREATE SCHEMA hooks",
        "CREATE FUNCTION hooks.pg_try_advisory_xact_lock_shared(int, int) RETURNS boolean"
            + " LANGUAGE plpgsql AS 'BEGIN PERFORM pg_catalog.pg_advisory_xact_lock(42);"
            + " RETURN pg_catalog.pg_try_advisory_xact_lock_shared($1, $2); END'");
    try (Connection gate = connect();
        Connection writer = connect();
        Connection conn = connect();
        var pool = Executors.newSingleThreadExecutor()) {
      try (var st = conn.createStatement()) {
        st.execute("SET search_path = hooks, pg_catalog, public");
      }
      conn.commit();
      try (var st = gate.createStatement()) {
        st.execute("SELECT pg_advisory_xact_lock(42)");
      }
      Future<OptionalLong> flight = pool.submit(() -> send(conn, in));
      Awaitility.await()
          .until(
              () ->
                  column("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")
                          .size()
                      == 1);
      SagaFenceLock.lockExclusive(
          writer, saga.sagaType(), saga.sagaId(), StatementTimeout.DISABLED);
      try (var st = writer.createStatement()) {
        st.execute(
            "UPDATE saga_state SET status = 'COMPENSATING', episode_version = 1,"
                + " episode_claimed_at = now()");
      }
      writer.commit();
      gate.rollback();

      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> flight.get(10, TimeUnit.SECONDS));
      assertEquals("SR411", ((SQLException) failure.getCause()).getSQLState());
      conn.rollback();
    } finally {
      execute("DROP SCHEMA hooks CASCADE");
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(0L);
    assertThat(column("SELECT count(*) FROM command_inbox")).containsExactly(0L);
  }

  @Test
  void laneRowMissing() throws SQLException {
    execute("DELETE FROM global_offset_lock");
    try (Connection conn = connect()) {
      for (Shape shape : shapes()) {
        if (!shape.events()) {
          continue;
        }
        Input in = input(shape);
        if (shape.fenced()) {
          runningSaga(in.forwardOf());
        }
        refused(conn, in, "SR414");
        for (String table : TABLES) {
          assertThat(column("SELECT count(*) FROM " + table)).as(table).containsExactly(0L);
        }
      }
    }
  }

  /** A broken event after the insert of the first: the next flight takes the same offsets. */
  @Test
  void theBlockOfARefusedFlightIsTakenByTheNext() throws SQLException {
    StreamId stream = TestStreams.stream("reused");
    try (Connection conn = connect()) {
      send(conn, plain(stream, 0, rows(0, 1)));
      Input broken =
          new Input(
              TestStreams.stream("broken-block"),
              new Version(0),
              List.of(
                  new EventRow(1, "Fine", "{}", "{}", 1), new EventRow(2, "Broken", "{", "{}", 1)),
              null,
              null,
              List.of(),
              List.of());
      refused(conn, broken, "22P02");
      try (Connection holder = connect();
          var st = holder.createStatement()) {
        st.execute(
            "WITH c AS (SELECT streamrune_take_offsets(3) AS last)"
                + " INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
                + " event_type, payload, metadata)"
                + " SELECT c.last - 3 + g, 'test', 'rolled-back', g, 'Gone', '{}', '{}'"
                + " FROM c, generate_series(1, 3) g");
        holder.rollback();
      }

      assertEquals(OptionalLong.of(3), send(conn, plain(stream, 1, rows(1, 2))));
    }
    assertThat(column("SELECT global_offset FROM event_stream ORDER BY 1"))
        .containsExactly(1L, 2L, 3L);
  }

  /**
   * Rows below offset 1, which only a hand-written insert can leave, do not lower the next block.
   */
  @Test
  void offsetsStartAt1AboveRowsBelowIt() throws SQLException {
    execute(
        "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
            + " event_type, payload, metadata) VALUES (-5, 'test', 'below', 1, 'Old', '{}', '{}'),"
            + " (0, 'test', 'below', 2, 'Old', '{}', '{}')");
    try (Connection conn = connect()) {
      assertEquals(
          OptionalLong.of(2), send(conn, plain(TestStreams.stream("above"), 0, rows(0, 2))));
    }
    assertThat(column("SELECT global_offset FROM event_stream ORDER BY 1"))
        .containsExactly(-5L, 0L, 1L, 2L);
  }

  /** The function refuses a count below one and any isolation level but READ COMMITTED. */
  @ParameterizedTest
  @CsvSource({
    "'SELECT streamrune_take_offsets(0)', read committed",
    "'SELECT streamrune_take_offsets(NULL)', read committed",
    "'SELECT streamrune_take_offsets(-1)', read committed",
    "'SELECT streamrune_take_offsets(1)', repeatable read",
    "'SELECT streamrune_take_offsets(1)', serializable"
  })
  void theLaneRefusesACallAgainstItsPreconditions(String call, String isolation)
      throws SQLException {
    try (Connection conn = connect();
        var st = conn.createStatement()) {
      st.execute("SET TRANSACTION ISOLATION LEVEL " + isolation);
      SQLException refusal = assertThrows(SQLException.class, () -> st.execute(call));
      assertEquals(AppendFlight.LANE_MISUSED, refusal.getSQLState(), refusal.getMessage());
      assertThat(
              column(
                  "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation"
                      + " WHERE c.relname = 'global_offset_lock'"))
          .as("refused before the lane was taken")
          .containsExactly(0L);
      conn.rollback();
    }
  }

  @Test
  void repeatedAppendWithSameEventIds_isAVersionConflict() throws SQLException {
    Input in = input(new Shape(false, false, true, true, true));
    try (Connection conn = connect()) {
      send(conn, in);
      assertEquals("2", refused(conn, in, "SR409"));
    }
  }

  @Test
  void concurrentSameStream_oneWins() throws Exception {
    // The foreign hold of the lane stops both flights after their head check, so the loser is
    // refused by the event insert.
    StreamId stream = TestStreams.stream("raced");
    int raced = 0;
    for (int round = 0; round < 10; round++) {
      Version expected = new Version(round);
      try (Connection holder = connect();
          Connection a = connect();
          Connection b = connect();
          var pool = Executors.newFixedThreadPool(2)) {
        try (var st = holder.createStatement()) {
          st.execute("SELECT 1 FROM global_offset_lock FOR UPDATE");
        }
        List<EventRow> rows = rows(round, 1);
        List<Callable<String>> flights = new ArrayList<>();
        for (Connection conn : List.of(a, b)) {
          String id = UUID.randomUUID().toString();
          Input in =
              new Input(
                  stream,
                  expected,
                  rows,
                  null,
                  null,
                  List.of(entry(id, "{}", stream)),
                  List.of(audit(stream, round + 1, Instant.EPOCH, null, null)));
          flights.add(() -> outcome(conn, in));
        }
        List<Future<String>> outcomes = flights.stream().map(pool::submit).toList();
        Awaitility.await()
            .until(() -> column("SELECT 1 FROM pg_locks WHERE NOT granted").size() >= 2);
        holder.rollback();

        List<String> got = new ArrayList<>();
        for (Future<String> each : outcomes) {
          got.add(each.get(10, TimeUnit.SECONDS));
        }
        assertThat(got).containsOnlyOnce("stored");
        got.remove("stored");
        assertThat(got.getFirst()).isIn("SR409", "23505 event_stream_stream_version_key");
        raced += got.getFirst().startsWith("23505") ? 1 : 0;
        assertThat(column("SELECT count(*) FROM event_stream")).containsExactly((long) (round + 1));
        assertThat(column("SELECT COALESCE(max(global_offset), 0) FROM event_stream"))
            .containsExactly((long) (round + 1));
        assertThat(column("SELECT count(*) FROM outbox_events"))
            .containsExactly((long) (round + 1));
        assertThat(column("SELECT count(*) FROM event_audit_log"))
            .containsExactly((long) (round + 1));
      }
    }
    assertEquals(10, raced, "the insert refuses the loser that passed the head check");
  }

  @Test
  void concurrentSameStream_freeRunning() throws Exception {
    StreamId stream = TestStreams.stream("free");
    try (Connection a = connect();
        Connection b = connect();
        var pool = Executors.newFixedThreadPool(2)) {
      for (int round = 0; round < 100; round++) {
        Version expected = new Version(round);
        List<EventRow> rows = rows(round, 1);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<String>> outcomes = new ArrayList<>();
        for (Connection conn : List.of(a, b)) {
          Input in = new Input(stream, expected, rows, null, null, List.of(), List.of());
          outcomes.add(
              pool.submit(
                  () -> {
                    start.await();
                    return outcome(conn, in);
                  }));
        }
        start.countDown();
        List<String> got = new ArrayList<>();
        for (Future<String> each : outcomes) {
          got.add(each.get(10, TimeUnit.SECONDS));
        }
        assertThat(got).containsOnlyOnce("stored");
        got.remove("stored");
        assertThat(got.getFirst()).isIn("SR409", "23505 event_stream_stream_version_key");
      }
    }
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(100L);
    assertThat(column("SELECT COALESCE(max(global_offset), 0) FROM event_stream"))
        .containsExactly(100L);
  }

  // ---------------------------------------------------------------- the transaction

  @Test
  void theTransactionSettingsEndWithTheTransaction() throws SQLException {
    execute(
        "CREATE TABLE seen_settings (name text, value text)",
        "CREATE FUNCTION see_settings() RETURNS trigger LANGUAGE plpgsql AS"
            + " 'BEGIN INSERT INTO seen_settings SELECT s, current_setting(s) FROM unnest(ARRAY["
            + " ''transaction_isolation'', ''statement_timeout'', ''transaction_timeout'',"
            + " ''idle_in_transaction_session_timeout'']) AS s; RETURN NEW; END'",
        "CREATE TRIGGER see_settings BEFORE INSERT ON event_stream"
            + " FOR EACH ROW EXECUTE FUNCTION see_settings()");
    try (Connection conn = connect()) {
      try (var st = conn.createStatement()) {
        st.execute("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE");
        st.execute("SET statement_timeout = '77s'");
        conn.commit();
      }
      send(conn, plain(TestStreams.stream("settings"), 0, rows(0, 1)));
      assertEquals(
          Map.of(
              "transaction_isolation", "read committed",
              "statement_timeout", "30s",
              "transaction_timeout", "31s",
              "idle_in_transaction_session_timeout", "0"),
          seenSettings());
      assertEquals("serializable", show(conn, "transaction_isolation"));
      assertEquals("77s", show(conn, "statement_timeout"));
      assertEquals("0", show(conn, "transaction_timeout"));
      conn.rollback();

      execute("TRUNCATE seen_settings");
      AppendFlight unbounded = AppendFlight.of(PLAIN, StatementTimeout.DISABLED);
      unbounded.send(
          conn, plain(TestStreams.stream("unbounded"), 0, rows(0, 1)), new AppendInterrupts());
      assertEquals(
          Map.of(
              "transaction_isolation", "read committed",
              "statement_timeout", "77s",
              "transaction_timeout", "0",
              "idle_in_transaction_session_timeout", "0"),
          seenSettings());
    } finally {
      execute(
          "DROP TRIGGER see_settings ON event_stream",
          "DROP FUNCTION see_settings()",
          "DROP TABLE seen_settings");
    }
  }

  @Test
  void theStatementBoundEndsAWaitForTheLane() throws SQLException {
    AppendFlight flight = AppendFlight.of(ALL, StatementTimeout.of(Duration.ofMillis(300)));
    Input in = input(ALL);
    runningSaga(in.forwardOf());
    try (Connection holder = connect();
        Connection conn = connect()) {
      try (var st = holder.createStatement()) {
        st.execute("SELECT 1 FROM global_offset_lock FOR UPDATE");
      }
      refused(conn, flight, in, "57014");
      holder.rollback();
      assertEquals(OptionalLong.of(2), send(conn, in));
    }
  }

  @Test
  void theTransactionBoundHoldsOverTheSessionsLongerOne() throws SQLException {
    // Every statement stays under its 3 s; together they pass the 4 s of the transaction.
    try (var doze = new Doze("2.0", "2.0", "2.5");
        Connection conn = connect()) {
      sessionTransactionTimeout(conn, "60s");
      Map<String, Object> before = tables();
      AppendFlight flight =
          AppendFlight.of(doze.shape(), StatementTimeout.of(Duration.ofSeconds(3)));
      SQLException ended =
          assertThrows(
              SQLException.class,
              () -> flight.send(conn, input(doze.shape()), new AppendInterrupts()));
      assertEquals("25P04", ended.getSQLState(), ended.getMessage());
      assertEquals(before, tables());
    }
  }

  @Test
  void theTransactionBoundHoldsOverTheSessionsShorterOne() throws SQLException {
    try (var doze = new Doze("1.5", "0", "0");
        Connection conn = connect()) {
      sessionTransactionTimeout(conn, "1s");
      assertEquals(OptionalLong.of(2), send(conn, input(doze.shape())));
      assertIdle(conn);
      assertEquals("1s", show(conn, "transaction_timeout"));
      conn.rollback();
    }
  }

  private static void sessionTransactionTimeout(Connection conn, String value) throws SQLException {
    try (var st = conn.createStatement()) {
      st.execute("SET transaction_timeout = '" + value + "'");
    }
    conn.commit();
  }

  /** While open, the server sleeps in the claim, in the event statement and in the commit. */
  private static final class Doze implements AutoCloseable {

    Doze(String claim, String events, String commit) throws SQLException {
      execute(
          "CREATE FUNCTION doze() RETURNS trigger LANGUAGE plpgsql AS"
              + " 'BEGIN PERFORM pg_sleep(TG_ARGV[0]::float8); RETURN NEW; END'",
          "CREATE TRIGGER doze BEFORE INSERT ON command_inbox"
              + " FOR EACH ROW EXECUTE FUNCTION doze('"
              + claim
              + "')",
          "CREATE TRIGGER doze BEFORE INSERT ON event_stream"
              + " FOR EACH STATEMENT EXECUTE FUNCTION doze('"
              + events
              + "')",
          "CREATE CONSTRAINT TRIGGER doze_commit AFTER INSERT ON command_inbox"
              + " DEFERRABLE INITIALLY DEFERRED"
              + " FOR EACH ROW EXECUTE FUNCTION doze('"
              + commit
              + "')");
    }

    Shape shape() {
      return new Shape(true, false, true, false, false);
    }

    @Override
    public void close() throws SQLException {
      execute("DROP FUNCTION doze() CASCADE");
    }
  }

  @Test
  void aConnectionInAutoCommitIsRefusedBeforeAnythingIsSent() throws SQLException {
    Input in = input(new Shape(true, false, true, true, true));
    for (String mode : List.of("extended", "simple")) {
      try (Connection conn =
          dataSource(PG.getJdbcUrl() + "&preferQueryMode=" + mode).getConnection()) {
        assertThatThrownBy(() -> send(conn, in))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("autoCommit");
      }
    }
    assertThat(column("SELECT count(*) FROM command_inbox")).containsExactly(0L);
    assertThat(column("SELECT count(*) FROM event_stream")).containsExactly(0L);
  }

  @Test
  void aBrokenEventLeavesNothing() throws SQLException {
    Input in =
        new Input(
            TestStreams.stream("broken"),
            new Version(0),
            List.of(
                new EventRow(1, "Fine", "{}", "{}", 1), new EventRow(2, "Broken", "{", "{}", 1)),
            new Claim(IdempotencyKey.of("broken"), "Break"),
            null,
            List.of(),
            List.of());
    try (Connection conn = connect()) {
      refused(conn, in, "22P02");
    }
  }

  // ---------------------------------------------------------------- the protocol

  @Test
  void oneSyncPerAppend() throws Exception {
    try (var proxy = new SyncCountingProxy(PG.getHost(), PG.getMappedPort(5432))) {
      var ds = dataSource(proxy.jdbcUrl(PG.getDatabaseName()));
      for (Shape shape : shapes()) {
        AppendFlight flight = AppendFlight.of(shape, BOUND);
        try (Connection conn = connect(ds)) {
          // prepareThreshold is 5: the first sends are unnamed, the later ones server-prepared.
          List<Long> parses = new ArrayList<>();
          for (int i = 0; i < 12; i++) {
            Input in = input(shape);
            if (shape.fenced()) {
              runningSaga(in.forwardOf());
            }
            long syncs = proxy.syncs();
            int queries = proxy.queries().size();
            long parsed = proxy.parses();
            long described = proxy.statementDescribes();
            proxy.holdAnswersUntilSync();
            flight.send(conn, in, new AppendInterrupts());
            String what = shape + ", send " + i;
            assertEquals(1, proxy.syncs() - syncs, what);
            // The driver's own BEGIN, sent in front of the text without waiting for its answer.
            assertEquals(
                List.of("BEGIN"), proxy.queries().subList(queries, proxy.queries().size()), what);
            assertEquals(0, proxy.statementDescribes() - described, what);
            parses.add(proxy.parses() - parsed);
            assertIdle(conn);
          }
          assertThat(parses.getFirst()).as(shape.toString()).isPositive();
          assertThat(parses.getLast()).as("the later sends are prepared").isZero();
        }
      }
      assertEquals(0, proxy.gaveWay(), "no send waits for the server before its Sync");
      // The counter does count: a statement and its commit are two round trips.
      try (Connection conn = connect(ds)) {
        long syncs = proxy.syncs();
        try (var ps = conn.prepareStatement("SELECT ?")) {
          ps.setInt(1, 1);
          ps.execute();
        }
        conn.commit();
        assertEquals(2, proxy.syncs() - syncs);
      }
    }
  }

  @Test
  void aLargeAppendIsOneSyncToo() throws Exception {
    try (var proxy = new SyncCountingProxy(PG.getHost(), PG.getMappedPort(5432));
        Connection conn = connect(dataSource(proxy.jdbcUrl(PG.getDatabaseName())))) {
      for (int i = 0; i < 12; i++) {
        long syncs = proxy.syncs();
        proxy.holdAnswersUntilSync();
        send(conn, withOutboxPerEvent(TestStreams.stream("batch-" + i), 500));
        assertEquals(1, proxy.syncs() - syncs, "send " + i);
      }
      assertEquals(0, proxy.gaveWay());
    }
  }

  @Test
  void theProxyNoticesAClientThatWaitsWithoutASync() throws Exception {
    try (var proxy = new SyncCountingProxy(PG.getHost(), PG.getMappedPort(5432));
        Connection conn =
            connect(dataSource(proxy.jdbcUrl(PG.getDatabaseName()) + "&preferQueryMode=simple"))) {
      proxy.holdAnswersUntilSync();
      try (var st = conn.createStatement()) {
        st.execute("SELECT 1");
      }
      assertEquals(1, proxy.gaveWay());
      conn.rollback();
    }
  }

  @Test
  void aDriverBehindAProxyThatHidesItIsEnough() throws SQLException {
    Input in = input(ALL);
    runningSaga(in.forwardOf());
    try (Connection conn = connect()) {
      Connection hidden =
          proxied(
              conn,
              Map.of(
                  "unwrap", forbidden(),
                  "isWrapperFor", forbidden(),
                  "getMetaData", forbidden(),
                  "rollback", forbidden(),
                  "ps.unwrap", forbidden(),
                  "ps.isWrapperFor", forbidden(),
                  "ps.getMetaData", forbidden(),
                  "ps.getParameterMetaData", forbidden()));
      assertEquals(
          OptionalLong.of(2), AppendFlight.of(ALL, BOUND).send(hidden, in, new AppendInterrupts()));
      assertIdle(conn);
    }
  }

  @Test
  void aFailingCloseOfTheStatementAfterTheCommitKeepsTheResult() throws SQLException {
    StreamId stream = TestStreams.stream("close");
    try (Connection conn = connect()) {
      Connection broken =
          proxied(
              conn,
              Map.of(
                  "ps.close",
                  () -> {
                    throw new SQLException("close failed");
                  }));
      AppendFlight flight = AppendFlight.of(PLAIN, BOUND);
      assertEquals(
          OptionalLong.of(1),
          flight.send(broken, plain(stream, 0, rows(0, 1)), new AppendInterrupts()));

      SQLException refused =
          assertThrows(
              SQLException.class,
              () -> flight.send(broken, plain(stream, 0, rows(0, 1)), new AppendInterrupts()));
      assertEquals("SR409", refused.getSQLState());
      assertThat(refused.getSuppressed()).hasSize(1);
      conn.rollback();
    }
  }

  @Test
  void withoutTheResultOfTheCommitTheAppendIsNotReportedAsStored() throws SQLException {
    try (Connection conn = connect()) {
      Connection noCommitResult = proxied(conn, Map.of("ps.getUpdateCount", () -> -1));
      assertThatThrownBy(
              () ->
                  AppendFlight.of(PLAIN, BOUND)
                      .send(
                          noCommitResult,
                          plain(TestStreams.stream("cut"), 0, rows(0, 1)),
                          new AppendInterrupts()))
          .isInstanceOf(SQLException.class)
          .hasMessageContaining("COMMIT");
      Connection noOffset = proxied(conn, Map.of("ps.getMoreResults", () -> false));
      assertThatThrownBy(
              () ->
                  AppendFlight.of(PLAIN, BOUND)
                      .send(
                          noOffset,
                          plain(TestStreams.stream("cut-2"), 0, rows(0, 1)),
                          new AppendInterrupts()))
          .isInstanceOf(SQLException.class)
          .hasMessageContaining("last offset");
    }
  }

  // ---------------------------------------------------------------- shapes

  /** The order of the writes is the data dependency, not what today's executor happens to do. */
  @Test
  void theOutboxReadsTheCounterAndTheAuditReadsTheWrittenEvents() {
    assertThat(PostgresOutboxStore.flightFragment()).contains(" FROM c, unnest(");
    assertThat(PostgresEventAuditStore.flightFragment())
        .contains(" FROM n, unnest(")
        .contains(" WHERE n.written > 0 ");
  }

  @Test
  void aShapeWithoutEventsWritesNeitherOutboxNorAudit() {
    assertThrows(IllegalArgumentException.class, () -> new Shape(true, false, false, true, false));
    assertThrows(IllegalArgumentException.class, () -> new Shape(true, false, false, false, true));
  }

  @Test
  void anInputOfAnotherShapeIsRefusedBeforeAnythingIsSent() throws SQLException {
    try (Connection conn = connect()) {
      assertThrows(
          IllegalArgumentException.class,
          () -> AppendFlight.of(PLAIN, BOUND).send(conn, input(ALL), new AppendInterrupts()));
      assertIdle(conn);
    }
  }

  // ---------------------------------------------------------------- inputs

  private static List<Shape> shapes() {
    List<Shape> shapes = new ArrayList<>();
    for (int bits = 0; bits < 32; bits++) {
      boolean events = (bits & 4) != 0;
      boolean outbox = (bits & 8) != 0;
      boolean audit = (bits & 16) != 0;
      if (events || !(outbox || audit)) {
        shapes.add(new Shape((bits & 1) != 0, (bits & 2) != 0, events, outbox, audit));
      }
    }
    return shapes;
  }

  /** An append of {@code shape} to a new stream, under a key and a saga of its own. */
  private static Input input(Shape shape) {
    String id = UUID.randomUUID().toString();
    StreamId stream = TestStreams.stream("stream-" + id);
    List<OutboxEntry> outbox =
        List.of(
            entry("ob-" + id + "-1", "{\"n\":1}", stream)
                .withTraceLink(
                    SpanLink.ofW3c("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331")),
            entry("ob-" + id + "-2", "{\"n\":2}", null));
    List<EventAuditEntry> audit =
        List.of(
            audit(stream, 1, Instant.parse("2026-12-02T10:15:30.123456789Z"), "user-1", null),
            audit(stream, 2, Instant.parse("2026-12-02T10:15:31Z"), null, "cause-1"));
    return new Input(
        stream,
        new Version(0),
        shape.events() ? rows(0, 2) : List.of(),
        shape.keyed() ? new Claim(IdempotencyKey.of("key-" + id), "PlaceOrder") : null,
        shape.fenced() ? SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("saga-" + id)) : null,
        shape.outbox() ? outbox : List.of(),
        shape.audit() ? audit : List.of());
  }

  private static Input plain(StreamId stream, long expected, List<EventRow> rows) {
    return new Input(stream, new Version(expected), rows, null, null, List.of(), List.of());
  }

  private static Input withOutboxPerEvent(StreamId stream, int events) {
    List<OutboxEntry> outbox = new ArrayList<>();
    for (int version = 1; version <= events; version++) {
      outbox.add(entry(stream.aggregateId().value() + "#" + version, "{}", stream));
    }
    return new Input(stream, new Version(0), rows(0, events), null, null, outbox, List.of());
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

  private static void lockFenceShared(Connection conn, SagaOrigin saga) throws SQLException {
    try (var ps = conn.prepareStatement("SELECT pg_advisory_xact_lock_shared(?, ?)")) {
      ps.setInt(1, SagaFenceLock.CLASS_ID);
      ps.setInt(2, SagaFenceLock.objectId(saga.sagaType(), saga.sagaId()));
      ps.execute();
    }
  }

  // ---------------------------------------------------------------- sending

  private static OptionalLong send(Connection conn, Input in) throws SQLException {
    return AppendFlight.of(in.shape(), BOUND).send(conn, in, new AppendInterrupts());
  }

  private static String refused(Connection conn, Input in, String state) throws SQLException {
    return refused(conn, AppendFlight.of(in.shape(), BOUND), in, state);
  }

  /**
   * Sends {@code in}, which must be refused with {@code state}; then one rollback leaves the
   * connection usable and every table as it was. Returns the server's DETAIL.
   */
  private static String refused(Connection conn, AppendFlight flight, Input in, String state)
      throws SQLException {
    Map<String, Object> before = tables();
    SQLException refusal =
        assertThrows(SQLException.class, () -> flight.send(conn, in, new AppendInterrupts()));
    assertEquals(state, refusal.getSQLState(), refusal.getMessage());
    conn.rollback();
    assertIdle(conn);
    assertEquals(before, tables());
    try (var st = conn.createStatement();
        var rs = st.executeQuery("SELECT 1")) {
      assertTrue(rs.next());
    }
    conn.rollback();
    String shown = refusal.getMessage();
    assertThat(shown).doesNotContain(in.stream().aggregateId().value());
    if (in.claim() != null) {
      assertThat(shown).doesNotContain(in.claim().key().value());
    }
    if (in.forwardOf() != null) {
      assertThat(shown).doesNotContain(in.forwardOf().sagaId().value());
    }
    return ((PSQLException) refusal).getServerErrorMessage().getDetail();
  }

  /** {@code "stored"}, or the SQLState and the constraint it names; rolls back once. */
  private static String outcome(Connection conn, Input in) throws SQLException {
    try {
      send(conn, in);
      return "stored";
    } catch (PSQLException e) {
      conn.rollback();
      String constraint = e.getServerErrorMessage().getConstraint();
      return constraint == null ? e.getSQLState() : e.getSQLState() + " " + constraint;
    }
  }

  private static void assertIdle(Connection conn) throws SQLException {
    assertEquals(TransactionState.IDLE, conn.unwrap(BaseConnection.class).getTransactionState());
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

  private static Callable<Object> forbidden() {
    return () -> {
      throw new AssertionError("the flight must not call this");
    };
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

  private interface BeforeExecute {
    void run(PreparedStatement ps) throws Exception;
  }

  /** A view of {@code target} that runs {@code before} on each statement about to be executed. */
  private static Connection preparing(Connection target, BeforeExecute before) {
    return proxy(
        Connection.class,
        target,
        "",
        Map.of(),
        result -> result instanceof PreparedStatement ps ? executing(ps, before) : result);
  }

  private static PreparedStatement executing(PreparedStatement target, BeforeExecute before) {
    return PreparedStatement.class.cast(
        Proxy.newProxyInstance(
            PreparedStatement.class.getClassLoader(),
            new Class<?>[] {PreparedStatement.class},
            (_, method, args) -> {
              try {
                if (method.getName().equals("execute")) {
                  before.run(target);
                }
                return method.invoke(target, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            }));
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

  private static Map<String, Object> seenSettings() throws SQLException {
    Map<String, Object> seen = new HashMap<>();
    for (Map<String, Object> row : query("SELECT name, value FROM seen_settings")) {
      seen.put((String) row.get("name"), row.get("value"));
    }
    return seen;
  }

  private static String show(Connection conn, String setting) throws SQLException {
    try (var st = conn.createStatement();
        var rs = st.executeQuery("SHOW " + setting)) {
      rs.next();
      return rs.getString(1);
    }
  }

  private static List<Object> column(String sql) throws SQLException {
    List<Object> values = new ArrayList<>();
    for (Map<String, Object> row : query(sql)) {
      values.add(row.values().iterator().next());
    }
    return values;
  }

  private static List<Map<String, Object>> query(String sql) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var st = conn.createStatement();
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
