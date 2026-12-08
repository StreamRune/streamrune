package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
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
 * An append whose idempotency key or saga fence another transaction holds waits outside the
 * database: it backs off without a permit and without a connection, and is sent again until the
 * lock is free or its deadline has passed.
 *
 * <p>Each case runs in each {@link AppendMode}. In group-commit mode there are no permits, and the
 * connection is the batcher's: an append that waits holds none, and the batcher holds at most one,
 * for the batch in flight. What differs by design is said where a case expects it: an append whose
 * deadline passes, or that is interrupted, while it is queued for its batch leaves unsent, and its
 * message says it waited for its batch; a second append of one store waits in the queue behind the
 * batch in flight.
 */
@Testcontainers
@Timeout(120)
@ParameterizedClass
@EnumSource(AppendMode.class)
class PostgresAppendWaitsIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("append_waits");

  private static final int PERMITS = 4;
  private static final int WAITING = 12;
  private static final Duration BOUND = Duration.ofSeconds(5);

  private static final SagaType SAGA_TYPE = SagaType.of("waits.Saga");
  private static final SagaId SAGA = SagaId.of("saga-1");
  private static final SagaOrigin FORWARD = SagaOrigin.dispatchedBy(SAGA_TYPE, SAGA);

  private static final StreamId X = TestStreams.stream("x");
  private static final IdempotencyKey K = IdempotencyKey.of("k");
  private static final String COMMAND = "WaitingCommand";

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(SagaForwardFenceContract.EVENT_TYPE, FenceEvent.class)
          .build();

  /** What a group-commit append that leaves its queue waited for. */
  private static final String BATCH = "its batch";

  /** What the appends of a test wait for. */
  private enum Lock {
    KEY("key", "its idempotency key"),
    FENCE("fence", "its saga's fence lock");

    private final String reason;
    private final String shown;

    Lock(String reason, String shown) {
      this.reason = reason;
      this.shown = shown;
    }

    /** A connection whose open transaction holds the lock, until it is closed. */
    Connection hold() throws SQLException {
      Connection holder = real.getConnection();
      holder.setAutoCommit(false);
      if (this == KEY) {
        execute(
            holder,
            "SELECT pg_advisory_xact_lock("
                + SagaFenceLock.INBOX_CLASS_ID
                + ", "
                + SagaFenceLock.objectId(K)
                + ")");
      } else {
        SagaFenceLock.lockExclusive(holder, SAGA_TYPE, SAGA, StatementTimeout.DISABLED);
      }
      return holder;
    }

    /** Append number {@code i} of those that wait for it: one key, or one saga. */
    IdempotentAppendResult append(PostgresEventStore store, int i) {
      return this == KEY
          ? PostgresAppendWaitsIT.append(store, X, K, null)
          : PostgresAppendWaitsIT.append(
              store, TestStreams.stream("fenced-" + i), IdempotencyKey.of("f-" + i), FORWARD);
    }
  }

  static PGSimpleDataSource real;

  private final AppendMode mode;
  private final List<PostgresEventStore> stores = new ArrayList<>();
  private HikariDataSource pool;
  private RecordingDataSource recorder;
  private RecordingStreamRuneMetrics metrics;
  private PostgresEventStore store;
  private ExecutorService threads;

  PostgresAppendWaitsIT(AppendMode mode) {
    this.mode = mode;
  }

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
        "UPDATE global_offset_sequence SET next_value = 0",
        "INSERT INTO saga_state (saga_id, saga_type, status, state_json) VALUES ('saga-1',"
            + " 'waits.Saga', 'RUNNING', '{\"status\":\"RUNNING\"}')");
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(10);
    pool = new HikariDataSource(config);
    recorder = new RecordingDataSource(pool);
    metrics = new RecordingStreamRuneMetrics();
    store = store(BOUND);
    threads = Executors.newVirtualThreadPerTaskExecutor();
  }

  @AfterEach
  void nothingIsLeft() {
    threads.close();
    if (mode == AppendMode.SINGLE_FLIGHT) {
      assertThat(store.appendPermits().available()).isEqualTo(PERMITS);
    }
    assertThat(recorder.openConnections()).isZero();
    stores.forEach(PostgresEventStore::close);
    assertThat(stores)
        .filteredOn(each -> each.appendPath() instanceof GroupCommitPath)
        .noneMatch(each -> ((GroupCommitPath) each.appendPath()).batcher().thread().isAlive());
    pool.close();
  }

  // ---------------------------------------------------------------- what a wait costs the others

  @Test
  void unrelatedAppend_staysFast_whileAKeyIsHeld() throws Exception {
    unrelatedAppendsStayFastWhile(Lock.KEY);
  }

  @Test
  void unrelatedAppend_staysFast_whileAFenceIsHeld() throws Exception {
    unrelatedAppendsStayFastWhile(Lock.FENCE);
  }

  private void unrelatedAppendsStayFastWhile(Lock lock) throws Exception {
    StreamId unrelated = TestStreams.stream("unrelated");
    int appended = 0;
    for (; appended < 40; appended++) {
      plainAppend(unrelated, appended);
    }
    List<Duration> took = new ArrayList<>();
    List<Future<IdempotentAppendResult>> waiting = new ArrayList<>();
    try (Connection holder = lock.hold()) {
      long held = System.nanoTime();
      for (int i = 0; i < WAITING; i++) {
        int number = i;
        waiting.add(threads.submit(() -> lock.append(store, number)));
      }
      awaitRetries(lock, 3 * WAITING);
      for (int i = 0; i < 40; i++, appended++) {
        long start = System.nanoTime();
        plainAppend(unrelated, appended);
        took.add(Duration.ofNanos(System.nanoTime() - start));
      }
      Thread.sleep(Math.max(0, 3_000 - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - held)));
      assertThat(waiting).noneMatch(Future::isDone);
    }

    assertThat(took).allSatisfy(each -> assertThat(each).isLessThan(Duration.ofMillis(200)));
    int stored = 0;
    for (Future<IdempotentAppendResult> append : waiting) {
      stored += append.get(10, TimeUnit.SECONDS).alreadyApplied() ? 0 : 1;
    }
    assertThat(stored).isEqualTo(lock == Lock.KEY ? 1 : WAITING);
    assertStored(80 + stored, stored);
  }

  /**
   * Each append has returned its connection, and its permit, before it waits. In group-commit mode
   * the connections are the batcher's: the waiting appends borrow none, and the batcher holds at
   * most one at a time.
   */
  @ParameterizedTest
  @EnumSource(Lock.class)
  void waitingHoldsNeitherPermitNorConnection(Lock lock) throws Exception {
    Map<Thread, Integer> borrowed = new ConcurrentHashMap<>();
    Map<Thread, Integer> mostHeld = new ConcurrentHashMap<>();
    DataSource counted =
        Borrowing.forAppends(
            recorder,
            source -> {
              int held = borrowed.merge(Thread.currentThread(), 1, Integer::sum);
              mostHeld.merge(Thread.currentThread(), held, Math::max);
              return Borrowing.onClose(
                  source.getConnection(),
                  () -> borrowed.merge(Thread.currentThread(), -1, Integer::sum));
            });
    List<Integer> heldAtTheRetry = new ArrayList<>();
    PostgresEventStore[] counting = new PostgresEventStore[1];
    counting[0] =
        keep(
            builder(counted, BOUND)
                .metrics(
                    new RecordingStreamRuneMetrics() {
                      @Override
                      public void recordAppendRetry(String reason) {
                        synchronized (heldAtTheRetry) {
                          heldAtTheRetry.add(borrowed.getOrDefault(Thread.currentThread(), 0));
                        }
                      }
                    })
                .build());

    List<Future<IdempotentAppendResult>> waiting = new ArrayList<>();
    try (Connection holder = lock.hold()) {
      for (int i = 0; i < WAITING; i++) {
        int number = i;
        waiting.add(threads.submit(() -> lock.append(counting[0], number)));
      }
      await()
          .until(
              () -> {
                synchronized (heldAtTheRetry) {
                  return heldAtTheRetry.size() >= 3 * WAITING;
                }
              });
      // All of them asleep at the same moment.
      await()
          .pollInterval(Duration.ofMillis(1))
          .until(
              () ->
                  recorder.openConnections() == 0
                      && (mode == AppendMode.GROUP_COMMIT
                          || counting[0].appendPermits().available() == PERMITS));
      assertThat(waiting).noneMatch(Future::isDone);
    }
    for (Future<IdempotentAppendResult> append : waiting) {
      append.get(10, TimeUnit.SECONDS);
    }
    assertThat(heldAtTheRetry).containsOnly(0);
    assertThat(mostHeld)
        .as("connections a thread held at a time")
        .allSatisfy((_, n) -> assertThat(n).isOne());
    if (mode == AppendMode.SINGLE_FLIGHT) {
      assertThat(counting[0].appendPermits().available()).isEqualTo(PERMITS);
    } else {
      assertThat(mostHeld.keySet())
          .as("the batcher borrowed the flights' connections")
          .anyMatch(thread -> thread.getName().startsWith(AppendBatcher.THREAD_NAME));
    }
  }

  // ---------------------------------------------------------------- the key

  @Test
  void heldKey_winnerCommits_losersReplay() throws Exception {
    int racing = 8;
    CyclicBarrier start = new CyclicBarrier(racing);
    for (int round = 0; round < 200; round++) {
      StreamId stream = TestStreams.stream("raced-" + round);
      IdempotencyKey key = IdempotencyKey.of("raced-" + round);
      List<Future<IdempotentAppendResult>> appends = new ArrayList<>();
      for (int i = 0; i < racing; i++) {
        appends.add(
            threads.submit(
                () -> {
                  start.await();
                  return append(store, stream, key, null);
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
    assertStored(200, 200);
  }

  @Test
  void heldKey_winnerRollsBack_oneLoserWins() throws Exception {
    int losers = 8;
    List<Future<IdempotentAppendResult>> appends = new ArrayList<>();
    try (Connection winner = Lock.KEY.hold()) {
      execute(
          winner,
          "INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type, aggregate_id,"
              + " final_version, event_count) VALUES ('k', 'WaitingCommand', 'test', 'x', 1, 1)");
      for (int i = 0; i < losers; i++) {
        appends.add(threads.submit(() -> append(store, X, K, null)));
      }
      awaitRetries(Lock.KEY, 2 * losers);
      winner.rollback();
    }

    int won = 0;
    for (Future<IdempotentAppendResult> append : appends) {
      IdempotentAppendResult result = append.get(10, TimeUnit.SECONDS);
      won += result.alreadyApplied() ? 0 : 1;
      assertThat(result.globalOffsets()).containsExactly(GlobalOffset.of(1));
    }
    assertThat(won).isEqualTo(1);
    assertStored(1, 1);
  }

  /** The winner's commit is what the waiting append answers with. */
  @Test
  void aKeyWhoseHolderCommits_isReplayed() throws Exception {
    Future<IdempotentAppendResult> loser;
    try (Connection winner = Lock.KEY.hold()) {
      execute(
          winner,
          "INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type, aggregate_id,"
              + " final_version, event_count) VALUES ('k', 'WaitingCommand', 'test', 'x', 7, 0)");
      loser = threads.submit(() -> append(store, X, K, null));
      awaitRetries(Lock.KEY, 2);
      winner.commit();
    }

    assertThat(loser.get(10, TimeUnit.SECONDS))
        .isEqualTo(new IdempotentAppendResult(List.of(), new Version(7), true));
    assertStored(0, 1);
  }

  /**
   * Two keys of one hash share a lock: the later append waits for the earlier, then both stand. In
   * group-commit mode a second append of one store waits in its queue behind the batch in flight,
   * so the later append is sent by another instance, whose batcher finds the lock held.
   */
  @Test
  void collidingKeys_bothSucceed() throws Exception {
    IdempotencyKey[] colliding = collidingKeys();
    StreamId first = TestStreams.stream("first");
    StreamId second = TestStreams.stream("second");
    PostgresEventStore later = mode == AppendMode.SINGLE_FLIGHT ? store : store(BOUND);
    Future<IdempotentAppendResult> one;
    Future<IdempotentAppendResult> other;
    try (Connection holder = counterHeld()) {
      one = threads.submit(() -> append(store, first, colliding[0], null));
      awaitALockWait();
      other = threads.submit(() -> append(later, second, colliding[1], null));
      awaitRetries(Lock.KEY, 2);
    }

    assertThat(one.get(10, TimeUnit.SECONDS).alreadyApplied()).isFalse();
    assertThat(other.get(10, TimeUnit.SECONDS).alreadyApplied()).isFalse();
    assertStored(2, 2);
  }

  private static IdempotencyKey[] collidingKeys() {
    Random random = new Random(1);
    Map<Integer, IdempotencyKey> seen = new HashMap<>();
    while (true) {
      IdempotencyKey key = IdempotencyKey.of(Long.toHexString(random.nextLong()));
      IdempotencyKey same = seen.put(SagaFenceLock.objectId(key), key);
      if (same != null && !same.equals(key)) {
        return new IdempotencyKey[] {same, key};
      }
    }
  }

  /** Two processes: what counts is the database, not the permits of one of them. */
  @Test
  void twoInstances_oneKey() throws Exception {
    PostgresEventStore otherInstance = store(BOUND);
    Future<IdempotentAppendResult> winner;
    Future<IdempotentAppendResult> loser;
    try (Connection holder = counterHeld()) {
      winner = threads.submit(() -> append(store, X, K, null));
      awaitALockWait();
      loser = threads.submit(() -> append(otherInstance, X, K, null));
      awaitRetries(Lock.KEY, 2);
    }

    assertThat(winner.get(10, TimeUnit.SECONDS).alreadyApplied()).isFalse();
    assertThat(loser.get(10, TimeUnit.SECONDS))
        .isEqualTo(new IdempotentAppendResult(List.of(GlobalOffset.of(1)), new Version(1), true));
    assertStored(1, 1);
  }

  // ---------------------------------------------------------------- the fence

  @Test
  void fenceReleasedAfterAClaim_isRefused() throws Exception {
    Future<Throwable> appended;
    try (Connection claim = Lock.FENCE.hold()) {
      execute(
          claim,
          "UPDATE saga_state SET status = 'COMPENSATING', version = 2, episode_version = 2,"
              + " episode_claimed_at = now()");
      appended = threads.submit(() -> catchThrowable(() -> append(store, X, K, FORWARD)));
      awaitRetries(Lock.FENCE, 2);
      claim.commit();
    }

    assertThat(appended.get(10, TimeUnit.SECONDS))
        .isExactlyInstanceOf(SagaForwardFencedException.class);
    assertStored(0, 0);
  }

  @Test
  void fenceReleasedWithoutAClaim_isAppended() throws Exception {
    Future<IdempotentAppendResult> appended;
    try (Connection writer = Lock.FENCE.hold()) {
      execute(writer, "UPDATE saga_state SET updated_at = now()");
      appended = threads.submit(() -> append(store, X, K, FORWARD));
      awaitRetries(Lock.FENCE, 2);
      writer.commit();
    }

    assertThat(appended.get(10, TimeUnit.SECONDS).alreadyApplied()).isFalse();
    assertStored(1, 1);
  }

  @Test
  void aSagaWithoutARow_isRefusedAtOnce() throws Exception {
    execute("TRUNCATE saga_state");

    assertThat(catchThrowable(() -> append(store, X, K, FORWARD)))
        .isExactlyInstanceOf(SagaForwardFencedException.class);

    assertThat(retries(Lock.FENCE)).isZero();
    assertStored(0, 0);
  }

  /** An append waits for its key first; holding the saga's fence meanwhile delays no claim. */
  @Test
  void keyAndFenceBothHeld() throws Exception {
    Future<IdempotentAppendResult> appended;
    try (Connection fence = Lock.FENCE.hold()) {
      try (Connection key = Lock.KEY.hold()) {
        appended = threads.submit(() -> append(store, X, K, FORWARD));
        awaitRetries(Lock.KEY, 2);
        assertThat(retries(Lock.FENCE)).isZero();
      }
      awaitRetries(Lock.FENCE, 2);
      // The refused flight gave the key back with its transaction.
      await()
          .until(
              () ->
                  rows("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND classid = "
                          + SagaFenceLock.INBOX_CLASS_ID)
                      .isEmpty());
      assertThat(rows("SELECT 1 FROM command_inbox")).isEmpty();
    }

    assertThat(appended.get(10, TimeUnit.SECONDS).alreadyApplied()).isFalse();
    assertStored(1, 1);
  }

  // ---------------------------------------------------------------- the deadline

  /**
   * In group-commit mode the deadline can also pass while the append, sent again after a pause, is
   * queued for its batch: it then leaves unsent, and says it waited for its batch.
   */
  @ParameterizedTest
  @EnumSource(Lock.class)
  void deadline_namesWhatItWaitedFor(Lock lock) throws Exception {
    PostgresEventStore bounded = store(Duration.ofSeconds(1));
    String stream = lock == Lock.KEY ? "test:x" : "test:fenced-0";
    try (Connection holder = lock.hold()) {
      long start = System.nanoTime();
      Throwable thrown = catchThrowable(() -> lock.append(bounded, 0));
      Duration took = Duration.ofNanos(System.nanoTime() - start);

      assertThat(thrown).isExactlyInstanceOf(StoreBusyException.class);
      assertThat(thrown.getMessage())
          .isIn(
              waitedFor(lock).stream()
                  .map(
                      waited ->
                          "Append to stream '"
                              + stream
                              + "' gave up after 1000 ms waiting for "
                              + waited)
                  .toList());
      assertThat(thrown)
          .cause()
          .isExactlyInstanceOf(SQLTimeoutException.class)
          .hasFieldOrPropertyWithValue("SQLState", "57014")
          .hasNoCause();
      assertThat(took).isBetween(Duration.ofSeconds(1), Duration.ofMillis(1_500));
      if (mode == AppendMode.SINGLE_FLIGHT) {
        assertThat(bounded.appendPermits().available()).isEqualTo(PERMITS);
      }
      assertThat(recorder.openConnections()).isZero();
      assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isZero();
    }
    assertStored(0, 0);
    assertThat(lock.append(bounded, 0).alreadyApplied()).isFalse();
  }

  /** The wait for a permit after a pause ends at the deadline of the append's first wait. */
  @Test
  void oneDeadlineForPausesAndPermits() throws Exception {
    assumeTrue(mode == AppendMode.SINGLE_FLIGHT, "permits are single flight's");
    PostgresEventStore bounded =
        keep(builder(recorder, Duration.ofSeconds(2)).maxConcurrentAppends(1).build());
    AppendPermits permits = bounded.appendPermits();
    Future<Throwable> appended;
    Duration took;
    try (Connection holder = Lock.KEY.hold()) {
      long start = System.nanoTime();
      appended = threads.submit(() -> catchThrowable(() -> append(bounded, X, K, null)));
      awaitRetries(Lock.KEY, 1);
      Thread.sleep(1_200);
      permits.acquire(AppendDeadline.start(StatementTimeout.DISABLED), "held by the test");
      Throwable thrown = appended.get(10, TimeUnit.SECONDS);
      took = Duration.ofNanos(System.nanoTime() - start);
      permits.release();

      assertThat(thrown)
          .isExactlyInstanceOf(StoreBusyException.class)
          .hasMessage(
              "Append to stream 'test:x' gave up after 2000 ms waiting for an append permit");
    }
    assertThat(took).isBetween(Duration.ofMillis(1_950), Duration.ofMillis(2_800));
    assertThat(permits.available()).isEqualTo(1);
    assertStored(0, 0);
  }

  /**
   * The wait for the batch after a pause ends at the deadline of the append's first wait: the
   * batcher is busy with an append of the same stream, frozen on the offset counter, which is never
   * batched with the keyed one.
   */
  @Test
  void oneDeadlineForPausesAndTheQueue() throws Exception {
    assumeTrue(mode == AppendMode.GROUP_COMMIT, "the queue is group commit's");
    PostgresEventStore bounded = store(Duration.ofSeconds(2));
    Future<Throwable> appended;
    Future<?> frozen;
    Duration took;
    try (Connection holder = Lock.KEY.hold()) {
      long start = System.nanoTime();
      appended = threads.submit(() -> catchThrowable(() -> append(bounded, X, K, null)));
      awaitRetries(Lock.KEY, 1);
      Thread.sleep(1_200);
      try (Connection counter = counterHeld()) {
        frozen = threads.submit(() -> plainAppend(bounded, X, 0));
        awaitALockWait();
        Throwable thrown = appended.get(10, TimeUnit.SECONDS);
        took = Duration.ofNanos(System.nanoTime() - start);

        assertThat(thrown)
            .isExactlyInstanceOf(StoreBusyException.class)
            .hasMessage("Append to stream 'test:x' gave up after 2000 ms waiting for " + BATCH);
        assertThat(frozen).isNotDone();
      }
    }
    frozen.get(10, TimeUnit.SECONDS);
    assertThat(took).isBetween(Duration.ofMillis(1_950), Duration.ofMillis(2_800));
    assertStored(1, 0);
  }

  /** Without the bound an append waits as long as the lock is held, at the longest pause. */
  @ParameterizedTest
  @EnumSource(Lock.class)
  void withoutAStatementTimeoutThereIsNoDeadline(Lock lock) throws Exception {
    PostgresEventStore unbounded = store(Duration.ZERO);
    Future<IdempotentAppendResult> appended;
    try (Connection holder = lock.hold()) {
      appended = threads.submit(() -> lock.append(unbounded, 0));
      awaitRetries(lock, 8);
      long start = System.nanoTime();
      long before = retries(lock);
      awaitRetries(lock, before + 20);
      long counted = retries(lock) - before;
      double seconds = (System.nanoTime() - start) / 1e9;
      // The shortest of the longest pauses is 25 ms.
      assertThat((double) counted)
          .as("retries in %.3f s", seconds)
          .isLessThanOrEqualTo(40 * seconds + 1);
      assertThat(appended).isNotDone();
    }

    assertThat(appended.get(10, TimeUnit.SECONDS).alreadyApplied()).isFalse();
  }

  // ---------------------------------------------------------------- interrupts

  @ParameterizedTest
  @CsvSource({"KEY, true", "KEY, false", "FENCE, true", "FENCE, false"})
  void anInterruptEndsTheWait(Lock lock, boolean virtual) throws Exception {
    PostgresEventStore unbounded = store(Duration.ZERO);
    try (Connection holder = lock.hold()) {
      Interrupted append = new Interrupted(virtual, () -> lock.append(unbounded, 0));
      awaitRetries(lock, 3);

      append.thread.interrupt();

      // In group-commit mode the interrupt can find the append queued for its batch, sent again
      // after a pause: it leaves unsent, and says it waited for its batch.
      append.assertGaveUp(lock, waitedFor(lock));
    }
    assertStored(0, 0);
    if (mode == AppendMode.SINGLE_FLIGHT) {
      assertThat(unbounded.appendPermits().available()).isEqualTo(PERMITS);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anInterruptedThreadWhoseKeyIsFree_appends(boolean virtual) throws Exception {
    Interrupted append =
        new Interrupted(
            virtual,
            () -> {
              Thread.currentThread().interrupt();
              return append(store, X, K, FORWARD);
            });
    append.join();

    assertThat(append.thrown).isNull();
    assertThat(append.result.alreadyApplied()).isFalse();
    assertThat(append.flag).as("the interrupt is kept").isTrue();
    assertStored(1, 1);
  }

  /** It is asked once whether the lock is free, and does not wait for it. */
  @ParameterizedTest
  @CsvSource({"KEY, true", "KEY, false", "FENCE, true", "FENCE, false"})
  void anInterruptedThreadWhoseLockIsHeld_doesNotWait(Lock lock, boolean virtual) throws Exception {
    try (Connection holder = lock.hold()) {
      new Interrupted(
              virtual,
              () -> {
                Thread.currentThread().interrupt();
                return lock.append(store, 0);
              })
          .assertGaveUp(lock, List.of(lock.shown));
      assertThat(retries(lock)).isEqualTo(1);
    }
    assertStored(0, 0);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anInterruptedThreadWhoseKeyIsClaimed_isAnswered(boolean virtual) throws Exception {
    IdempotentAppendResult first = append(store, X, K, null);

    Interrupted append =
        new Interrupted(
            virtual,
            () -> {
              Thread.currentThread().interrupt();
              return append(store, X, K, null);
            });
    append.join();

    assertThat(append.thrown).isNull();
    assertThat(append.result)
        .isEqualTo(new IdempotentAppendResult(first.globalOffsets(), first.finalVersion(), true));
    assertThat(append.flag).as("the interrupt is kept").isTrue();
    assertStored(1, 1);
  }

  /** Interrupted while the flight waits for the counter: the flight's outcome is the append's. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anInterruptDuringTheFlightIsHeldBack(boolean virtual) throws Exception {
    Interrupted append;
    try (Connection holder = counterHeld()) {
      append = new Interrupted(virtual, () -> append(store, X, K, FORWARD));
      awaitALockWait();
      for (int i = 0; i < 3; i++) {
        append.thread.interrupt();
        assertThat(append.thread.join(Duration.ofMillis(50))).as("ended").isFalse();
      }
    }
    append.join();

    assertThat(append.thrown).isNull();
    assertThat(append.result.alreadyApplied()).isFalse();
    assertThat(append.flag).as("the interrupt is kept").isTrue();
    assertStored(1, 1);
  }

  /** An append on a thread of its own, and the interrupt status it left there. */
  private static final class Interrupted {

    private final Thread thread;
    private IdempotentAppendResult result;
    private Throwable thrown;
    private boolean flag;

    Interrupted(boolean virtual, Callable<IdempotentAppendResult> append) {
      Runnable run =
          () -> {
            thrown = catchThrowable(() -> result = append.call());
            flag = Thread.currentThread().isInterrupted();
          };
      thread = virtual ? Thread.ofVirtual().start(run) : Thread.ofPlatform().start(run);
    }

    void join() throws InterruptedException {
      assertThat(thread.join(Duration.ofSeconds(30))).isTrue();
    }

    /** The append gave up, interrupted while it waited for one of {@code waitedFor}. */
    void assertGaveUp(Lock lock, List<String> waitedFor) throws InterruptedException {
      join();
      String stream = lock == Lock.KEY ? "test:x" : "test:fenced-0";
      assertThat(thrown).isExactlyInstanceOf(EventStoreException.class);
      assertThat(thrown.getMessage())
          .isIn(
              waitedFor.stream()
                  .map(
                      waited ->
                          "Append to stream '" + stream + "' was interrupted waiting for " + waited)
                  .toList());
      assertThat(thrown)
          .cause()
          .isExactlyInstanceOf(SQLTimeoutException.class)
          .hasFieldOrPropertyWithValue("SQLState", "57014")
          .hasCauseExactlyInstanceOf(InterruptedException.class);
      assertThat(flag).as("the interrupt is kept").isTrue();
    }
  }

  // ---------------------------------------------------------------- the refused connection

  /**
   * A flight refused by the fence held its key's lock. When its rollback fails, its connection is
   * aborted: the lock is free for the next flight, the same append's included.
   */
  @Test
  void aRefusedFlightWhoseRollbackFails_keepsNoLock() throws Exception {
    AtomicInteger rollbacks = new AtomicInteger();
    PostgresEventStore failing =
        keep(
            builder(
                    Borrowing.forAppends(
                        recorder,
                        source ->
                            Borrowing.refusingRollback(
                                source.getConnection(), () -> rollbacks.incrementAndGet() == 1)),
                    BOUND)
                .build());
    Future<IdempotentAppendResult> appended;
    try (Connection holder = Lock.FENCE.hold()) {
      appended = threads.submit(() -> append(failing, X, K, FORWARD));
      awaitRetries(Lock.FENCE, 3);
    }

    assertThat(appended.get(10, TimeUnit.SECONDS).alreadyApplied()).isFalse();
    assertStored(1, 1);
  }

  // ---------------------------------------------------------------- the metric

  @Test
  void retriesAreCounted() throws Exception {
    append(store, TestStreams.stream("free"), IdempotencyKey.of("free"), FORWARD);
    assertThat(metrics.samples(MetricNames.EVENTS_APPEND_RETRIES)).isEmpty();

    for (Lock lock : Lock.values()) {
      recorder.clear();
      Future<IdempotentAppendResult> appended;
      try (Connection holder = lock.hold()) {
        appended = threads.submit(() -> lock.append(store, 0));
        awaitRetries(lock, 3);
      }
      appended.get(10, TimeUnit.SECONDS);
      assertThat(retries(lock))
          .as("one per flight but the last")
          .isEqualTo(recorder.connectionsOpened() - 1);
    }
    assertThat(retries(Lock.KEY) + retries(Lock.FENCE))
        .isEqualTo(metrics.total(MetricNames.EVENTS_APPEND_RETRIES));
  }

  // ----------------------------------------------------------------

  private PostgresEventStore store(Duration bound) {
    return keep(builder(recorder, bound).build());
  }

  /** {@code store}, closed after the case. */
  private PostgresEventStore keep(PostgresEventStore store) {
    stores.add(store);
    return store;
  }

  /** A store of the case's mode; with {@value #PERMITS} permits in single-flight mode. */
  private PostgresEventStore.Builder builder(DataSource source, Duration bound) {
    PostgresEventStore.Builder builder =
        PostgresEventStore.builder()
            .dataSource(source)
            .typeRegistry(TYPES)
            .commandInbox(new PostgresCommandInbox(source))
            .statementTimeout(bound)
            .metrics(metrics)
            .appendMode(mode);
    return mode == AppendMode.SINGLE_FLIGHT ? builder.maxConcurrentAppends(PERMITS) : builder;
  }

  /**
   * What an append that gives up a wait for {@code lock} says it waited for: the lock, or in
   * group-commit mode also its batch, when the deadline or the interrupt finds it queued.
   */
  private List<String> waitedFor(Lock lock) {
    return mode == AppendMode.SINGLE_FLIGHT ? List.of(lock.shown) : List.of(lock.shown, BATCH);
  }

  private void plainAppend(StreamId stream, long expected) {
    plainAppend(store, stream, expected);
  }

  private static void plainAppend(PostgresEventStore store, StreamId stream, long expected) {
    store.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream,
                new Version(expected + 1),
                SagaForwardFenceContract.EVENT_TYPE,
                new FenceEvent("plain"))),
        new Version(expected));
  }

  private static IdempotentAppendResult append(
      PostgresEventStore store, StreamId stream, IdempotencyKey key, SagaOrigin forwardOf) {
    return store.appendWithKey(
        stream,
        List.of(
            EventStoreFixture.event(
                stream,
                new Version(1),
                SagaForwardFenceContract.EVENT_TYPE,
                new FenceEvent("keyed"))),
        Version.initial(),
        key,
        COMMAND,
        forwardOf);
  }

  private long retries(Lock lock) {
    return metrics.count(MetricNames.EVENTS_APPEND_RETRIES, MetricNames.TAG_REASON, lock.reason);
  }

  private void awaitRetries(Lock lock, long atLeast) {
    await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofMillis(5))
        .until(() -> retries(lock) >= atLeast);
  }

  /** Waits until a flight waits for the counter row. */
  private static void awaitALockWait() {
    await()
        .until(
            () -> !rows("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock'").isEmpty());
  }

  /** A connection whose open transaction holds the counter row, until it is closed. */
  private static Connection counterHeld() throws SQLException {
    Connection holder = real.getConnection();
    holder.setAutoCommit(false);
    execute(holder, "SELECT 1 FROM global_offset_sequence FOR UPDATE");
    return holder;
  }

  private static void assertStored(int events, int claims) throws SQLException {
    assertThat(rows("SELECT count(*) FROM event_stream")).containsExactly("" + events);
    assertThat(rows("SELECT coalesce(max(global_offset), 0) FROM event_stream"))
        .containsExactly("" + events);
    assertThat(rows("SELECT count(*) FROM command_inbox")).containsExactly("" + claims);
  }

  private static List<String> rows(String sql) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Connection conn = real.getConnection();
        var st = conn.createStatement();
        var rs = st.executeQuery(sql)) {
      while (rs.next()) {
        rows.add(rs.getString(1));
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
