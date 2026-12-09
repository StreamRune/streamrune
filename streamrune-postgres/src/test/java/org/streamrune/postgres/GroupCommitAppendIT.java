package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.test.SagaForwardFenceContract;
import org.streamrune.test.SagaForwardFenceContract.FenceEvent;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A store built in group-commit mode, against PostgreSQL: each append gets the outcome it would get
 * from a single-flight append, while one batcher commits the appends that queued together.
 */
@Testcontainers
@Timeout(120)
class GroupCommitAppendIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("group_commit_append");

  private static final Duration BOUND = Duration.ofSeconds(5);
  private static final String BATCHER_THREAD = "streamrune-append-batcher-";
  private static final SagaType SAGA_TYPE = SagaType.of("batch.Saga");
  private static final Pattern ACTUAL_HEAD = Pattern.compile("but actual head is (\\d+)$");

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(SagaForwardFenceContract.EVENT_TYPE, FenceEvent.class)
          .build();

  static PGSimpleDataSource real;

  private HikariDataSource pool;
  private RecordingDataSource recorder;
  private RecordingStreamRuneMetrics metrics;
  private PostgresEventStore store;
  private ExecutorService threads;
  private final List<PostgresEventStore> stores = new ArrayList<>();

  @BeforeAll
  static void schema() {
    real = new PGSimpleDataSource();
    real.setUrl(PG.getJdbcUrl());
    real.setUser(PG.getUsername());
    real.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(real, TYPES).create();
  }

  @BeforeEach
  void fresh() throws SQLException {
    execute(
        "TRUNCATE event_stream, command_inbox, saga_state",
        "UPDATE global_offset_sequence SET next_value = 0");
    pool = pool(10, Duration.ofSeconds(30));
    recorder = new RecordingDataSource(pool);
    metrics = new RecordingStreamRuneMetrics();
    store = groupCommit(recorder);
    threads = Executors.newVirtualThreadPerTaskExecutor();
  }

  @AfterEach
  void nothingIsLeft() {
    threads.close();
    stores.forEach(PostgresEventStore::close);
    assertThat(batcherThreadsOf(stores)).isEmpty();
    assertThat(recorder.openConnections()).isZero();
    pool.close();
  }

  // ---------------------------------------------------------------- many appends

  @Test
  void concurrentAppends_offsetsDenseAndCommitOrdered() throws Exception {
    int writers = 32;
    int appends = 200;
    CyclicBarrier start = new CyclicBarrier(writers);
    List<Future<List<GlobalOffset>>> results = new ArrayList<>();
    for (int w = 0; w < writers; w++) {
      StreamId stream = TestStreams.stream("writer-" + w);
      results.add(
          threads.submit(
              () -> {
                start.await();
                List<GlobalOffset> offsets = new ArrayList<>();
                for (int v = 0; v < appends; v++) {
                  offsets.addAll(append(store, stream, v).globalOffsets());
                }
                return offsets;
              }));
    }
    Map<Long, Long> offsetToVersion = new HashMap<>();
    for (Future<List<GlobalOffset>> result : results) {
      List<GlobalOffset> offsets = result.get(60, TimeUnit.SECONDS);
      assertThat(offsets)
          .hasSize(appends)
          .isSortedAccordingTo(java.util.Comparator.comparingLong(GlobalOffset::value));
      for (int v = 0; v < appends; v++) {
        offsetToVersion.put(offsets.get(v).value(), (long) v + 1);
      }
    }

    int total = writers * appends;
    assertThat(offsetToVersion).hasSize(total);
    assertThat(rows("SELECT count(*), min(global_offset), max(global_offset) FROM event_stream"))
        .containsExactly(total + "," + 1 + "," + total);
    for (String row : rows("SELECT global_offset || ',' || version FROM event_stream")) {
      String[] parts = row.split(",");
      assertThat(offsetToVersion.get(Long.parseLong(parts[0]))).isEqualTo(Long.parseLong(parts[1]));
    }
    assertThat(recorder.connectionsOpened()).as("appends were batched").isLessThan(total);
    assertThat(metrics.total(MetricNames.EVENTS_APPEND_BATCH_SIZE))
        .as("every append is counted in the batch that committed it")
        .isEqualTo(total);
    assertThat(metrics.count(MetricNames.EVENTS_APPEND_BATCH_SIZE)).isLessThan(total);
    assertThat(metrics.count(MetricNames.EVENTS_APPEND_OUTCOME_UNKNOWN)).isZero();
  }

  @Test
  void hotStream_conflictsCarryTheActualHead() throws Exception {
    StreamId hot = TestStreams.stream("hot");
    int writers = 8;
    int each = 25;
    AtomicInteger conflicts = new AtomicInteger();
    List<Future<?>> done = new ArrayList<>();
    for (int w = 0; w < writers; w++) {
      done.add(
          threads.submit(
              () -> {
                long expected = 0;
                for (int stored = 0; stored < each; ) {
                  try {
                    append(store, hot, expected);
                    expected++;
                    stored++;
                  } catch (OptimisticLockException conflict) {
                    Matcher m = ACTUAL_HEAD.matcher(conflict.getMessage());
                    assertThat(m.find()).as(conflict.getMessage()).isTrue();
                    long head = Long.parseLong(m.group(1));
                    assertThat(head).isGreaterThan(expected);
                    expected = head;
                    conflicts.incrementAndGet();
                  }
                }
                return null;
              }));
    }
    for (Future<?> future : done) {
      future.get(60, TimeUnit.SECONDS);
    }

    assertThat(conflicts.get()).isPositive();
    int total = writers * each;
    assertThat(rows("SELECT count(*), max(version) FROM event_stream"))
        .containsExactly(total + "," + total);
  }

  /**
   * Many writers on few streams, two events per append: every append's outcome is one a sequential
   * execution in commit order gives. Each success has its offsets, each conflict reports a head the
   * stream had, and per stream the stored appends follow one another without a gap.
   */
  @Test
  void hotStreams_resultsEqualSequentialExecution() throws Exception {
    int streams = 5;
    int writers = 32;
    int each = 8;
    record Success(long expected, List<GlobalOffset> offsets) {}
    record Conflict(long expected, long head) {}
    Map<StreamId, List<Success>> successes = new ConcurrentHashMap<>();
    Map<StreamId, List<Conflict>> conflicts = new ConcurrentHashMap<>();
    CyclicBarrier start = new CyclicBarrier(writers);
    List<Future<?>> done = new ArrayList<>();
    for (int w = 0; w < writers; w++) {
      StreamId stream = TestStreams.stream("hot-" + (w % streams));
      successes.putIfAbsent(stream, new CopyOnWriteArrayList<>());
      conflicts.putIfAbsent(stream, new CopyOnWriteArrayList<>());
      done.add(
          threads.submit(
              () -> {
                start.await();
                long expected = 0;
                for (int stored = 0; stored < each; ) {
                  try {
                    AppendResult result =
                        store.append(
                            stream,
                            List.of(event(stream, expected + 1), event(stream, expected + 2)),
                            new Version(expected));
                    successes.get(stream).add(new Success(expected, result.globalOffsets()));
                    expected += 2;
                    stored++;
                  } catch (OptimisticLockException conflict) {
                    Matcher m = ACTUAL_HEAD.matcher(conflict.getMessage());
                    assertThat(m.find()).as(conflict.getMessage()).isTrue();
                    long head = Long.parseLong(m.group(1));
                    conflicts.get(stream).add(new Conflict(expected, head));
                    expected = head;
                  }
                }
                return null;
              }));
    }
    for (Future<?> future : done) {
      future.get(90, TimeUnit.SECONDS);
    }

    Map<Long, String> stored = new HashMap<>();
    for (String row :
        rows("SELECT global_offset || ',' || aggregate_id || ',' || version FROM event_stream")) {
      String[] parts = row.split(",", 2);
      stored.put(Long.parseLong(parts[0]), parts[1]);
    }
    int total = 0;
    for (Map.Entry<StreamId, List<Success>> entry : successes.entrySet()) {
      StreamId stream = entry.getKey();
      String id = stream.aggregateId().value();
      // In commit order, each stored append expected the head the one before it left.
      List<Success> inCommitOrder =
          entry.getValue().stream()
              .sorted(Comparator.comparingLong(s -> s.offsets().getFirst().value()))
              .toList();
      Set<Long> heads = new HashSet<>();
      for (int i = 0; i < inCommitOrder.size(); i++) {
        Success success = inCommitOrder.get(i);
        assertThat(success.expected()).isEqualTo(2L * i);
        assertThat(success.offsets()).hasSize(2);
        for (int e = 0; e < 2; e++) {
          assertThat(stored.get(success.offsets().get(e).value()))
              .isEqualTo(id + "," + (success.expected() + e + 1));
        }
        heads.add(success.expected() + 2);
      }
      for (Conflict conflict : conflicts.get(stream)) {
        assertThat(conflict.head()).isGreaterThan(conflict.expected()).isIn(heads);
      }
      assertThat(head(stream)).isEqualTo(2L * inCommitOrder.size());
      total += inCommitOrder.size() * 2;
    }
    assertThat(stored).hasSize(total);
    assertThat(total).isEqualTo(writers * each * 2);
    long attempts =
        successes.values().stream().mapToLong(List::size).sum()
            + conflicts.values().stream().mapToLong(List::size).sum();
    assertThat(metrics.total(MetricNames.EVENTS_APPEND_BATCH_SIZE))
        .as("appends sent: fewer than the attempts, since followers are answered unsent")
        .isLessThan(attempts);
  }

  // ---------------------------------------------------------------- keys and fences

  @Test
  void keyedRetry_replaysAfterCommit() throws Exception {
    int racing = 8;
    for (int round = 0; round < 20; round++) {
      StreamId stream = TestStreams.stream("raced-" + round);
      IdempotencyKey key = IdempotencyKey.of("raced-" + round);
      CyclicBarrier start = new CyclicBarrier(racing);
      List<Future<IdempotentAppendResult>> appends = new ArrayList<>();
      for (int i = 0; i < racing; i++) {
        appends.add(
            threads.submit(
                () -> {
                  start.await();
                  return keyed(store, stream, key, null);
                }));
      }
      List<IdempotentAppendResult> results = new ArrayList<>();
      for (Future<IdempotentAppendResult> append : appends) {
        results.add(append.get(30, TimeUnit.SECONDS));
      }
      assertThat(results).filteredOn(result -> !result.alreadyApplied()).hasSize(1);
      assertThat(results)
          .extracting(IdempotentAppendResult::globalOffsets)
          .containsOnly(List.of(GlobalOffset.of(round + 1)));
      assertThat(results)
          .extracting(IdempotentAppendResult::finalVersion)
          .containsOnly(new Version(1));
    }
    assertThat(rows("SELECT count(*) FROM event_stream")).containsExactly("20");
    assertThat(rows("SELECT count(*) FROM command_inbox")).containsExactly("20");
  }

  @Test
  void heldKey_backsOffAndSucceeds() throws Exception {
    StreamId stream = TestStreams.stream("held");
    IdempotencyKey key = IdempotencyKey.of("held");
    Future<IdempotentAppendResult> append;
    try (Connection holder = real.getConnection()) {
      holder.setAutoCommit(false);
      execute(
          holder,
          "SELECT pg_advisory_xact_lock("
              + SagaFenceLock.INBOX_CLASS_ID
              + ", "
              + SagaFenceLock.objectId(key)
              + ")");
      append = threads.submit(() -> keyed(store, stream, key, null));
      await()
          .atMost(Duration.ofSeconds(10))
          .until(
              () ->
                  metrics.count(MetricNames.EVENTS_APPEND_RETRIES, MetricNames.TAG_REASON, "key")
                      >= 3);
      assertThat(append.isDone()).isFalse();
      assertThat(rows("SELECT count(*) FROM event_stream")).containsExactly("0");
      holder.commit();
    }

    IdempotentAppendResult result = append.get(10, TimeUnit.SECONDS);
    assertThat(result.alreadyApplied()).isFalse();
    assertThat(result.globalOffsets()).containsExactly(GlobalOffset.of(1));
  }

  @Test
  void fenceClosed_throwsSagaForwardFencedException() throws SQLException {
    SagaOrigin saga = SagaOrigin.dispatchedBy(SAGA_TYPE, SagaId.of("done"));
    execute(
        "INSERT INTO saga_state (saga_id, saga_type, status, state_json)"
            + " VALUES ('done', 'batch.Saga', 'COMPLETED', '{}')");

    assertThatThrownBy(
            () -> keyed(store, TestStreams.stream("fenced"), IdempotencyKey.of("fenced"), saga))
        .isInstanceOfSatisfying(
            SagaForwardFencedException.class, e -> assertThat(e.sagaId()).isEqualTo(saga.sagaId()));
    assertThat(rows("SELECT count(*) FROM event_stream")).containsExactly("0");
    assertThat(rows("SELECT count(*) FROM command_inbox")).containsExactly("0");
  }

  // ---------------------------------------------------------------- other writers

  @Test
  void twoStores_sameDatabase_raceIsRedecided() throws Exception {
    PostgresEventStore other = groupCommit(recorder);
    List<StreamId> shared = List.of(TestStreams.stream("shared-0"), TestStreams.stream("shared-1"));
    int writers = 16;
    int each = 30;
    AtomicInteger stored = new AtomicInteger();
    List<Future<?>> done = new ArrayList<>();
    for (int w = 0; w < writers; w++) {
      PostgresEventStore mine = w % 2 == 0 ? store : other;
      StreamId own = TestStreams.stream("own-" + w);
      StreamId hot = shared.get(w % shared.size());
      done.add(
          threads.submit(
              () -> {
                long ownVersion = 0;
                for (int i = 0; i < each; i++) {
                  append(mine, own, ownVersion++);
                  stored.incrementAndGet();
                  while (true) {
                    try {
                      append(mine, hot, head(hot));
                      stored.incrementAndGet();
                      break;
                    } catch (OptimisticLockException conflict) {
                      // Read the head again and send again.
                    }
                  }
                }
                return null;
              }));
    }
    for (Future<?> future : done) {
      future.get(90, TimeUnit.SECONDS);
    }

    assertThat(rows("SELECT count(*), min(global_offset), max(global_offset) FROM event_stream"))
        .containsExactly(stored.get() + ",1," + stored.get());
    assertThat(
            rows(
                "SELECT aggregate_id FROM event_stream GROUP BY aggregate_id"
                    + " HAVING count(*) <> max(version) OR min(version) <> 1"))
        .isEmpty();
    assertThat(rows("SELECT count(*) FROM event_stream WHERE aggregate_id LIKE 'shared-%'"))
        .containsExactly(Integer.toString(writers * each));
  }

  /**
   * A foreign append of the stream commits after the batch decided and before it inserts: the batch
   * is refused, decided again on a new snapshot, and the append gets the true head.
   */
  @Test
  void aForeignAppendBetweenDecisionAndInsert_isRedecided() throws Exception {
    StreamId raced = TestStreams.stream("raced");
    Future<AppendResult> append;
    try (Connection foreign = real.getConnection()) {
      foreign.setAutoCommit(false);
      GroupCommitFlightIT.foreignAppend(foreign, raced);
      append = threads.submit(() -> append(store, raced, 0));
      awaitALockWait();
      foreign.commit();
    }

    Throwable thrown = catchThrowable(() -> append.get(10, TimeUnit.SECONDS));

    assertThat(thrown.getCause())
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage(
            "Version conflict on stream 'test:raced': expected version 0 but actual head is 1")
        .hasNoCause();
    assertThat(rows("SELECT event_type FROM event_stream")).containsExactly("Foreign");
    assertThat(recorder.connectionsOpened()).isEqualTo(2);
  }

  // ---------------------------------------------------------------- close and pool

  @Test
  void closeUnderLoad() throws Exception {
    Future<AppendResult> inFlight;
    List<Future<AppendResult>> queued = new ArrayList<>();
    Thread closing;
    try (Connection holder = real.getConnection()) {
      holder.setAutoCommit(false);
      execute(holder, "SELECT 1 FROM global_offset_sequence FOR UPDATE");
      inFlight = threads.submit(() -> append(store, TestStreams.stream("flying"), 0));
      awaitALockWait();
      for (int i = 0; i < 3; i++) {
        StreamId stream = TestStreams.stream("queued-" + i);
        queued.add(threads.submit(() -> append(store, stream, 0)));
      }
      await().until(() -> batcherOf(store).queued() == 3);
      closing = Thread.ofPlatform().start(store::close);

      for (Future<AppendResult> future : queued) {
        assertThat(catchThrowable(() -> future.get(10, TimeUnit.SECONDS)).getCause())
            .isExactlyInstanceOf(EventStoreException.class)
            .hasMessage("The event store is closed");
      }
      assertThat(inFlight.isDone()).isFalse();
      holder.commit();
    }

    assertThat(inFlight.get(10, TimeUnit.SECONDS).globalOffsets())
        .containsExactly(GlobalOffset.of(1));
    closing.join(10_000);
    assertThat(closing.isAlive()).isFalse();
    assertThat(batcherThreadsOf(List.of(store))).isEmpty();
    assertThat(rows("SELECT aggregate_id FROM event_stream")).containsExactly("flying");
    assertThatThrownBy(() -> append(store, TestStreams.stream("after"), 0))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("The event store is closed");
  }

  /**
   * The names of an append are checked on the caller's thread, before it joins a batch: an append
   * the registry refuses fails on its own while other appends wait in a batch, and they commit.
   */
  @Test
  void aRefusedNameFailsOnlyItsOwnAppend() throws Exception {
    StreamId bad = TestStreams.stream("bad");
    Future<AppendResult> inFlight;
    List<Future<AppendResult>> queued = new ArrayList<>();
    try (Connection holder = real.getConnection()) {
      holder.setAutoCommit(false);
      execute(holder, "SELECT 1 FROM global_offset_sequence FOR UPDATE");
      inFlight = threads.submit(() -> append(store, TestStreams.stream("flying"), 0));
      awaitALockWait();
      for (int i = 0; i < 3; i++) {
        StreamId stream = TestStreams.stream("queued-" + i);
        queued.add(threads.submit(() -> append(store, stream, 0)));
      }
      await().until(() -> batcherOf(store).queued() == 3);

      assertThatThrownBy(
              () ->
                  store.append(
                      bad,
                      List.of(
                          EventStoreFixture.event(
                              bad, new Version(1), new EventType("Unknown"), new FenceEvent("x"))),
                      Version.initial()))
          .isExactlyInstanceOf(UnknownEventTypeException.class);
      assertThat(inFlight.isDone()).isFalse();
      assertThat(batcherOf(store).queued()).isEqualTo(3);
      holder.commit();
    }

    List<GlobalOffset> offsets =
        new ArrayList<>(inFlight.get(10, TimeUnit.SECONDS).globalOffsets());
    for (Future<AppendResult> future : queued) {
      offsets.addAll(future.get(10, TimeUnit.SECONDS).globalOffsets());
    }
    assertThat(offsets)
        .containsExactlyInAnyOrder(
            GlobalOffset.of(1), GlobalOffset.of(2), GlobalOffset.of(3), GlobalOffset.of(4));
    assertThat(rows("SELECT count(*), min(global_offset), max(global_offset) FROM event_stream"))
        .containsExactly("4,1,4");
    assertThat(rows("SELECT aggregate_id FROM event_stream WHERE aggregate_id = 'bad'")).isEmpty();
  }

  @Test
  void poolExhausted() throws Exception {
    try (HikariDataSource one = pool(1, Duration.ofMillis(250))) {
      PostgresEventStore small = groupCommit(one);
      try (Connection taken = one.getConnection()) {
        assertThatThrownBy(() -> append(small, TestStreams.stream("p"), 0))
            .isExactlyInstanceOf(EventStoreException.class)
            .hasMessage("Failed to append events to stream: test:p")
            .hasCauseInstanceOf(SQLTransientConnectionException.class);
        assertThat(taken.isValid(1)).isTrue();
      }
      assertThat(rows("SELECT count(*) FROM event_stream")).containsExactly("0");

      assertThat(append(small, TestStreams.stream("p"), 0).globalOffsets())
          .containsExactly(GlobalOffset.of(1));
    }
  }

  /**
   * The one connection of a pool comes back from keyed batches and from a flight the server refused
   * as it was lent: the planner settings and bounds of a batch end with its transaction, no
   * advisory lock outlives it, and the session is the same one throughout.
   */
  @Test
  void aPooledConnection_comesBackAsItWasLent() throws Exception {
    try (HikariDataSource one = pool(1, Duration.ofSeconds(5))) {
      PostgresEventStore small = groupCommit(one);
      String lent = sessionState(one);
      for (int i = 0; i < 8; i++) {
        keyed(small, TestStreams.stream("pooled-" + i), IdempotencyKey.of("pooled-" + i), null);
      }
      assertThat(sessionState(one)).isEqualTo(lent);

      execute("DELETE FROM global_offset_sequence");
      try {
        assertThatThrownBy(() -> append(small, TestStreams.stream("refused"), 0))
            .isInstanceOf(EventStoreException.class);
      } finally {
        execute("INSERT INTO global_offset_sequence (id, next_value) VALUES (1, 8)");
      }
      assertThat(sessionState(one)).isEqualTo(lent);
      assertThat(append(small, TestStreams.stream("after"), 0).globalOffsets())
          .containsExactly(GlobalOffset.of(9));
    }
  }

  /** The settings, locks and transaction state of the session {@code pool} lends next. */
  private static String sessionState(DataSource pool) throws SQLException {
    try (Connection conn = pool.getConnection();
        var st = conn.createStatement();
        var rs =
            st.executeQuery(
                "SELECT pg_backend_pid() || ' ' || current_setting('enable_seqscan')"
                    + " || ' ' || current_setting('plan_cache_mode')"
                    + " || ' ' || current_setting('statement_timeout')"
                    + " || ' ' || current_setting('transaction_timeout')"
                    + " || ' ' || current_setting('transaction_isolation')"
                    + " || ' ' || (SELECT count(*) FROM pg_locks"
                    + " WHERE locktype = 'advisory' AND pid = pg_backend_pid())")) {
      rs.next();
      return rs.getString(1) + " autoCommit=" + conn.getAutoCommit();
    }
  }

  // ---------------------------------------------------------------- the mode

  @Test
  void appendModeDefault_isSingleFlight() {
    List<Thread> before = batcherThreads();
    PostgresEventStore single = keep(builder(recorder).build());

    assertThat(single.appendPath()).isInstanceOf(SingleFlightPath.class);
    assertThat(store.appendPath()).isInstanceOf(GroupCommitPath.class);
    assertThat(batcherThreads()).containsExactlyInAnyOrderElementsOf(before);
    single.close();
    single.close();
  }

  @Test
  void aNullAppendModeIsRefused() {
    assertThatThrownBy(() -> PostgresEventStore.builder().appendMode(null))
        .isExactlyInstanceOf(NullPointerException.class)
        .hasMessage("appendMode is required");
    assertThatThrownBy(() -> new PostgresEventStoreFactory(real, TYPES).appendMode(null))
        .isExactlyInstanceOf(NullPointerException.class)
        .hasMessage("appendMode is required");
  }

  @Test
  void maxConcurrentAppendsWithGroupCommit_warnsOnce() {
    List<String> warnings =
        warningsOf(
            () -> {
              keep(builder(recorder).appendMode(AppendMode.GROUP_COMMIT).build());
              keep(builder(recorder).maxConcurrentAppends(8).build());
              keep(
                  builder(recorder)
                      .maxConcurrentAppends(8)
                      .appendMode(AppendMode.SINGLE_FLIGHT)
                      .build());
              keep(
                  (PostgresEventStore)
                      new PostgresEventStoreFactory(real, TYPES)
                          .appendMode(AppendMode.GROUP_COMMIT)
                          .create());
              return null;
            });
    assertThat(warnings).isEmpty();

    assertThat(
            warningsOf(
                () ->
                    keep(
                        builder(recorder)
                            .maxConcurrentAppends(8)
                            .appendMode(AppendMode.GROUP_COMMIT)
                            .build())))
        .containsExactly(
            "maxConcurrentAppends does not apply in group-commit mode: the store's appends are"
                + " committed by one batcher, one batch at a time");
    PostgresEventStore[] fromFactory = new PostgresEventStore[1];
    assertThat(
            warningsOf(
                () ->
                    fromFactory[0] =
                        keep(
                            (PostgresEventStore)
                                new PostgresEventStoreFactory(real, TYPES)
                                    .maxConcurrentAppends(8)
                                    .appendMode(AppendMode.GROUP_COMMIT)
                                    .create())))
        .containsExactly(
            "maxConcurrentAppends does not apply in group-commit mode: the store's appends are"
                + " committed by one batcher, one batch at a time");
    assertThat(fromFactory[0].appendPath()).isInstanceOf(GroupCommitPath.class);
  }

  // ---------------------------------------------------------------- helpers

  private PostgresEventStore.Builder builder(DataSource source) {
    return PostgresEventStore.builder()
        .dataSource(source)
        .typeRegistry(TYPES)
        .commandInbox(new PostgresCommandInbox(source))
        .statementTimeout(BOUND)
        .metrics(metrics);
  }

  private PostgresEventStore groupCommit(DataSource source) {
    return keep(builder(source).appendMode(AppendMode.GROUP_COMMIT).build());
  }

  private PostgresEventStore keep(PostgresEventStore built) {
    stores.add(built);
    return built;
  }

  private static AppendBatcher batcherOf(PostgresEventStore store) {
    return ((GroupCommitPath) store.appendPath()).batcher();
  }

  private static List<Thread> batcherThreadsOf(List<PostgresEventStore> stores) {
    return stores.stream()
        .filter(s -> s.appendPath() instanceof GroupCommitPath)
        .map(s -> batcherOf(s).thread())
        .filter(Thread::isAlive)
        .toList();
  }

  private static List<Thread> batcherThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().startsWith(BATCHER_THREAD))
        .toList();
  }

  private static List<String> warningsOf(Supplier<?> action) {
    ch.qos.logback.classic.Logger logger =
        (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(PostgresEventStore.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      action.get();
    } finally {
      logger.detachAppender(appender);
    }
    return appender.list.stream()
        .filter(e -> e.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  private static HikariDataSource pool(int size, Duration connectionTimeout) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(size);
    config.setConnectionTimeout(connectionTimeout.toMillis());
    return new HikariDataSource(config);
  }

  private static AppendResult append(PostgresEventStore store, StreamId stream, long expected) {
    return store.append(stream, List.of(event(stream, expected + 1)), new Version(expected));
  }

  private static IdempotentAppendResult keyed(
      PostgresEventStore store, StreamId stream, IdempotencyKey key, SagaOrigin forwardOf) {
    return store.appendWithKey(
        stream, List.of(event(stream, 1)), Version.initial(), key, "Cmd", forwardOf);
  }

  private static EventEnvelope event(StreamId stream, long version) {
    return EventStoreFixture.event(
        stream,
        new Version(version),
        SagaForwardFenceContract.EVENT_TYPE,
        new FenceEvent("v" + version));
  }

  private static long head(StreamId stream) throws SQLException {
    return Long.parseLong(
        rows("SELECT coalesce(max(version), 0) FROM event_stream WHERE aggregate_id = '"
                + stream.aggregateId().value()
                + "'")
            .getFirst());
  }

  private static void awaitALockWait() {
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> !rows("SELECT 1 FROM pg_locks WHERE NOT granted").isEmpty());
  }

  private static List<String> rows(String sql) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Connection conn = real.getConnection();
        var st = conn.createStatement();
        var rs = st.executeQuery(sql)) {
      int columns = rs.getMetaData().getColumnCount();
      while (rs.next()) {
        List<String> values = new ArrayList<>();
        for (int i = 1; i <= columns; i++) {
          values.add(rs.getString(i));
        }
        rows.add(String.join(",", values));
      }
    }
    return rows;
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection conn = real.getConnection()) {
      for (String sql : statements) {
        execute(conn, sql);
      }
    }
  }

  private static void execute(Connection conn, String sql) throws SQLException {
    try (var st = conn.createStatement()) {
      st.execute(sql);
    }
  }
}
