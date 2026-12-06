package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.stream.LongStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.StreamKeys;
import org.streamrune.test.EventStoreContract.CrashPoint;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.test.SagaForwardFenceContract;
import org.streamrune.test.SagaForwardFenceContract.FenceEvent;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The batcher of a group-commit store loses its session while a batch is in flight, under 32
 * appending threads: {@code pg_terminate_backend} of the batcher's backend, found in {@code
 * pg_stat_activity} by the {@code application_name} that only the batcher's connections carry.
 *
 * <p>The outcome of the killed batch is unknown for every append in it: the server may have
 * committed it before the session ended. What the store guarantees is checked against the database
 * afterwards: an acknowledged append is stored once, with the offsets it was given; an append that
 * failed with a version conflict is not stored; one whose outcome is unknown is stored once, whole,
 * or not at all; the global offsets have no gap; and a keyed append sent again after an unknown
 * outcome is answered from its recorded claim or stored then, never twice.
 *
 * <p>The kill is repeated until it has landed: until at least one append was reported with an
 * unknown outcome, at most {@value #MAX_KILLS} times. Such a kill ends a batch before its commit,
 * nearly always; so that the batches whose commit took effect are covered too, the connections of
 * the batcher then lose the acknowledgement of a commit {@value #LOST_COMMITS} times ({@link
 * PostgresCrashPoints}, {@code AFTER_COMMIT}): the batch is stored, and its appends are reported
 * with an unknown outcome. Every wait is bounded.
 */
@Testcontainers
@Timeout(300)
class GroupCommitCrashPointIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("group_commit_crash");

  /** The {@code application_name} of the batcher's connections, and of no other. */
  private static final String BATCHER = "group-commit-batcher";

  private static final int THREADS = 32;
  private static final Duration BOUND = Duration.ofSeconds(5);

  /** Kills each run makes at least, and at most while no unknown outcome was reported. */
  private static final int MIN_KILLS = 3;

  private static final int MAX_KILLS = 50;

  /** Commits whose acknowledgement each run loses. */
  private static final int LOST_COMMITS = 3;

  /** Appends acknowledged after each kill before the next: the store goes on without help. */
  private static final int PROGRESS = 50;

  private static final Duration WAIT = Duration.ofSeconds(30);

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(SagaForwardFenceContract.EVENT_TYPE, FenceEvent.class)
          .build();

  static PGSimpleDataSource real;

  private HikariDataSource batcherPool;
  private HikariDataSource callerPool;
  private PostgresCrashPoints crashPoints;
  private PostgresEventStore store;
  private ExecutorService threads;
  private final AtomicBoolean stop = new AtomicBoolean();
  private final AtomicLong stored = new AtomicLong();
  private final AtomicLong unknown = new AtomicLong();
  private final RecordingStreamRuneMetrics metrics = new RecordingStreamRuneMetrics();
  private final List<Throwable> unexpected = new CopyOnWriteArrayList<>();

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
    try (Connection conn = real.getConnection();
        var st = conn.createStatement()) {
      st.execute("TRUNCATE event_stream, command_inbox");
      st.execute("UPDATE global_offset_sequence SET next_value = 0");
    }
    batcherPool = pool(BATCHER);
    callerPool = pool("group-commit-caller");
    crashPoints = new PostgresCrashPoints(real);
    DataSource batcherConnections = crashPoints.connections(batcherPool);
    // The batcher's thread borrows from a pool of its own; the callers' reads (a keyed append's
    // recorded claim) and the NOTIFY borrow from the other one.
    DataSource source =
        Borrowing.through(
            callerPool,
            callers ->
                Thread.currentThread().getName().startsWith(AppendBatcher.THREAD_NAME)
                    ? batcherConnections.getConnection()
                    : callers.getConnection());
    store =
        PostgresEventStore.builder()
            .dataSource(source)
            .typeRegistry(TYPES)
            .commandInbox(new PostgresCommandInbox(source))
            .statementTimeout(BOUND)
            .appendMode(AppendMode.GROUP_COMMIT)
            .metrics(metrics)
            .build();
    threads = Executors.newFixedThreadPool(THREADS);
  }

  @AfterEach
  void nothingIsLeft() throws InterruptedException {
    stop.set(true);
    threads.shutdownNow();
    assertThat(threads.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
    store.close();
    assertThat(((GroupCommitPath) store.appendPath()).batcher().thread().isAlive()).isFalse();
    batcherPool.close();
    callerPool.close();
  }

  // ---------------------------------------------------------------- plain and keyed appends

  @Test
  void backendKilledMidBatch_everyUnknownAppendStoredOnceOrNot() throws Exception {
    Queue<Attempt> attempts = new ConcurrentLinkedQueue<>();
    List<Future<?>> workers = new ArrayList<>();
    for (int t = 0; t < THREADS; t++) {
      int thread = t;
      workers.add(threads.submit(() -> appendUntilStopped(thread, attempts)));
    }

    int kills = killUntilAnUnknownOutcome();
    loseCommitAcknowledgements();
    stopAndJoin(workers);

    assertThat(unexpected).isEmpty();
    assertThat(metrics.total(MetricNames.EVENTS_APPEND_OUTCOME_UNKNOWN))
        .as("the meter an operator alerts on counts the unknown outcomes")
        .isPositive();
    Map<String, List<Long>> rows = offsetsByMarker();
    Set<String> claimed = new HashSet<>(column("SELECT idempotency_key FROM command_inbox"));
    Set<String> markers = new HashSet<>();
    int unknownStored = 0;
    for (Attempt attempt : attempts) {
      markers.add(attempt.marker);
      List<Long> found = rows.getOrDefault(attempt.marker, List.of());
      switch (attempt.kind) {
        case STORED -> {
          assertThat(found).as("acknowledged %s", attempt.marker).isEqualTo(attempt.offsets);
          if (attempt.key != null) {
            assertThat(claimed).contains(attempt.key);
          }
        }
        case CONFLICT -> {
          assertThat(attempt.hot).as("a conflict on a stream of one thread").isTrue();
          assertThat(found).as("refused %s", attempt.marker).isEmpty();
        }
        case UNKNOWN -> {
          assertThat(found.size())
              .as("unknown %s: stored once, whole, or not at all", attempt.marker)
              .isIn(0, attempt.events);
          assertConsecutive(found);
          if (attempt.key != null) {
            assertThat(claimed.contains(attempt.key))
                .as("the claim of %s goes with its events", attempt.key)
                .isEqualTo(!found.isEmpty());
          }
          unknownStored += found.isEmpty() ? 0 : 1;
        }
      }
    }
    assertThat(unknownStored).as("unknown outcomes of batches that committed").isPositive();
    assertThat(rows.keySet()).as("every stored event is an attempt's").isSubsetOf(markers);
    assertDense();
    assertThat(
            column(
                "SELECT aggregate_id FROM event_stream GROUP BY aggregate_type, aggregate_id"
                    + " HAVING max(version) <> count(*)"))
        .as("every stream's versions are 1..n")
        .isEmpty();
    System.out.printf(
        "kills=%d attempts=%d stored=%d unknown=%d unknownButStored=%d%n",
        kills, attempts.size(), stored.get(), unknown.get(), unknownStored);
  }

  /**
   * One thread's appends until {@link #stop}: threads 0-11 append two events at a time to a stream
   * of their own, threads 12-19 one event to one of two streams they share (racing appends of one
   * expected version follow each other in a batch, or conflict), threads 20-31 a keyed append to a
   * new stream each time.
   */
  private Void appendUntilStopped(int thread, Queue<Attempt> attempts) throws SQLException {
    StreamId own = TestStreams.stream("own-" + thread);
    long head = 0;
    for (int i = 0; !stop.get(); i++) {
      String marker = "m-" + thread + "-" + i;
      if (thread < 12) {
        Attempt attempt = plain(own, head, 2, marker, false, attempts);
        head = attempt.kind == Kind.STORED ? head + 2 : head(own);
      } else if (thread < 20) {
        StreamId hot = TestStreams.stream("hot-" + thread % 2);
        plain(hot, head(hot), 1, marker, true, attempts);
      } else {
        StreamId stream = TestStreams.stream("keyed-" + thread + "-" + i);
        String key = "k-" + thread + "-" + i;
        List<EventEnvelope> events = events(stream, 0, 1, marker);
        try {
          IdempotentAppendResult result =
              store.appendWithKey(
                  stream, events, Version.initial(), IdempotencyKey.of(key), "CrashCommand", null);
          assertThat(result.alreadyApplied()).isFalse();
          attempts.add(stored(marker, 1, key, false, result.globalOffsets()));
        } catch (EventStoreException e) {
          attempts.add(failed(e, marker, 1, key, false));
        }
      }
    }
    return null;
  }

  private Attempt plain(
      StreamId stream,
      long expected,
      int count,
      String marker,
      boolean hot,
      Queue<Attempt> attempts) {
    Attempt attempt;
    try {
      List<GlobalOffset> offsets =
          store
              .append(stream, events(stream, expected, count, marker), new Version(expected))
              .globalOffsets();
      attempt = stored(marker, count, null, hot, offsets);
    } catch (OptimisticLockException e) {
      attempt = new Attempt(marker, count, null, hot, Kind.CONFLICT, List.of());
    } catch (EventStoreException e) {
      attempt = failed(e, marker, count, null, hot);
    }
    attempts.add(attempt);
    return attempt;
  }

  private Attempt stored(
      String marker, int events, String key, boolean hot, List<GlobalOffset> offsets) {
    stored.incrementAndGet();
    return new Attempt(
        marker, events, key, hot, Kind.STORED, offsets.stream().map(GlobalOffset::value).toList());
  }

  /** An unknown outcome, or an unexpected failure (recorded, and failing the test). */
  private Attempt failed(
      EventStoreException e, String marker, int events, String key, boolean hot) {
    if (!outcomeUnknown(e)) {
      unexpected.add(e);
    } else {
      unknown.incrementAndGet();
    }
    return new Attempt(marker, events, key, hot, Kind.UNKNOWN, List.of());
  }

  // ---------------------------------------------------------------- keyed retry

  @Test
  void keyedRetryAfterUnknown_replaysOrStores() throws Exception {
    Queue<Retried> retried = new ConcurrentLinkedQueue<>();
    Queue<String> acknowledged = new ConcurrentLinkedQueue<>();
    List<Future<?>> workers = new ArrayList<>();
    for (int t = 0; t < THREADS; t++) {
      int thread = t;
      workers.add(
          threads.submit(
              () -> {
                for (int i = 0; !stop.get(); i++) {
                  keyedWithRetry(thread, i, retried, acknowledged);
                }
                return null;
              }));
    }

    int kills = killUntilAnUnknownOutcome();
    loseCommitAcknowledgements();
    stopAndJoin(workers);

    assertThat(unexpected).isEmpty();
    assertThat(metrics.total(MetricNames.EVENTS_APPEND_OUTCOME_UNKNOWN))
        .as("the meter an operator alerts on counts the unknown outcomes")
        .isPositive();
    assertThat(retried).as("appends sent again after an unknown outcome").isNotEmpty();
    Map<String, List<Long>> rows = offsetsByMarker();
    List<String> claims = column("SELECT idempotency_key FROM command_inbox");
    assertThat(claims).doesNotHaveDuplicates();
    Set<String> claimed = new HashSet<>(claims);
    int replayed = 0;
    for (Retried retry : retried) {
      assertThat(rows.get(retry.marker))
          .as("%s, sent again after an unknown outcome, is stored once", retry.key)
          .isEqualTo(retry.offsets);
      assertThat(claimed).contains(retry.key);
      replayed += retry.replayed ? 1 : 0;
    }
    for (String marker : acknowledged) {
      assertThat(rows.get(marker)).as("acknowledged %s", marker).hasSize(1);
    }
    assertThat(replayed)
        .as("appends answered from the claim of a batch that committed")
        .isPositive();
    assertThat(rows).hasSize(acknowledged.size() + retried.size());
    assertThat(claimed).hasSize(acknowledged.size() + retried.size());
    assertDense();
    System.out.printf(
        "kills=%d acknowledged=%d retried=%d replayed=%d storedOnRetry=%d%n",
        kills, acknowledged.size(), retried.size(), replayed, retried.size() - replayed);
  }

  /**
   * A keyed append to a new stream, sent again with the same key and events while its outcome is
   * unknown, as an application retries a command.
   */
  private void keyedWithRetry(
      int thread, int i, Queue<Retried> retried, Queue<String> acknowledged) {
    StreamId stream = TestStreams.stream("retried-" + thread + "-" + i);
    String marker = "r-" + thread + "-" + i;
    IdempotencyKey key = IdempotencyKey.of("rk-" + thread + "-" + i);
    List<EventEnvelope> events = events(stream, 0, 1, marker);
    boolean wasUnknown = false;
    for (int attempt = 0; attempt < 20; attempt++) {
      IdempotentAppendResult result;
      try {
        result = store.appendWithKey(stream, events, Version.initial(), key, "CrashCommand", null);
      } catch (EventStoreException e) {
        if (!outcomeUnknown(e)) {
          unexpected.add(e);
          return;
        }
        unknown.incrementAndGet();
        wasUnknown = true;
        continue;
      }
      stored.incrementAndGet();
      if (wasUnknown) {
        retried.add(
            new Retried(
                marker,
                key.value(),
                result.alreadyApplied(),
                result.globalOffsets().stream().map(GlobalOffset::value).toList()));
      } else {
        assertThat(result.alreadyApplied()).isFalse();
        acknowledged.add(marker);
      }
      return;
    }
    unexpected.add(new AssertionError(key + ": no answer after 20 attempts"));
  }

  // ---------------------------------------------------------------- the kill

  /**
   * Kills the batcher's session while it runs a batch, waits until the store acknowledged {@value
   * #PROGRESS} more appends, and repeats: {@value #MIN_KILLS} times, and on until an append was
   * reported with an unknown outcome, at most {@value #MAX_KILLS} times.
   *
   * @return the kills
   */
  private int killUntilAnUnknownOutcome() {
    awaitProgress(stored::get, PROGRESS);
    int kills = 0;
    while (kills < MIN_KILLS || (unknown.get() == 0 && kills < MAX_KILLS)) {
      await()
          .atMost(WAIT)
          .pollInterval(Duration.ofMillis(1))
          .until(GroupCommitCrashPointIT::killTheBatchInFlight);
      kills++;
      awaitProgress(stored::get, PROGRESS);
    }
    assertThat(unknown.get())
        .as("appends reported with an unknown outcome after %d kills", kills)
        .isPositive();
    return kills;
  }

  /**
   * {@value #LOST_COMMITS} times: the next batch commits, and the batcher's connection then dies as
   * a connection whose acknowledgement was lost does; waits until its appends were reported with an
   * unknown outcome and the store acknowledged {@value #PROGRESS} more appends.
   */
  private void loseCommitAcknowledgements() {
    for (int i = 0; i < LOST_COMMITS; i++) {
      long before = unknown.get();
      crashPoints.arm(CrashPoint.AFTER_COMMIT);
      await().atMost(WAIT).until(() -> unknown.get() > before);
      awaitProgress(stored::get, PROGRESS);
    }
  }

  /** Terminates the batcher's backend if it is in a transaction now; whether it did. */
  private static boolean killTheBatchInFlight() throws SQLException {
    try (Connection conn = real.getConnection();
        PreparedStatement ps =
            conn.prepareStatement(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity"
                    + " WHERE application_name = ? AND state IN ('active', 'idle in transaction')")) {
      ps.setString(1, BATCHER);
      try (ResultSet rs = ps.executeQuery()) {
        boolean killed = false;
        while (rs.next()) {
          killed |= rs.getBoolean(1);
        }
        return killed;
      }
    }
  }

  private static void awaitProgress(LongSupplier counter, long more) {
    long target = counter.getAsLong() + more;
    await().atMost(WAIT).until(() -> counter.getAsLong() >= target);
  }

  private void stopAndJoin(List<Future<?>> workers) throws Exception {
    stop.set(true);
    for (Future<?> worker : workers) {
      worker.get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }
  }

  // ---------------------------------------------------------------- checks

  /**
   * Whether {@code e} reports an append whose outcome is unknown: a failure in its cause chain that
   * {@link PostgresConnectionFailures#outcomeUnknown} reads as a lost session.
   */
  private static boolean outcomeUnknown(EventStoreException e) {
    for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
      if (cause instanceof SQLException sql) {
        return PostgresConnectionFailures.outcomeUnknown(sql);
      }
    }
    return false;
  }

  /** The offsets are 1..n, with no gap, and the counter is at n. */
  private static void assertDense() throws SQLException {
    List<Long> offsets =
        column("SELECT global_offset FROM event_stream ORDER BY global_offset").stream()
            .map(Long::parseLong)
            .toList();
    assertThat(offsets)
        .as("dense offsets")
        .isEqualTo(LongStream.rangeClosed(1, offsets.size()).boxed().toList());
    assertThat(column("SELECT next_value FROM global_offset_sequence WHERE id = 1"))
        .containsExactly("" + offsets.size());
  }

  private static void assertConsecutive(List<Long> offsets) {
    for (int i = 1; i < offsets.size(); i++) {
      assertThat(offsets.get(i)).isEqualTo(offsets.get(i - 1) + 1);
    }
  }

  /** Each stored event's global offset, by the marker its payload carries, in offset order. */
  private static Map<String, List<Long>> offsetsByMarker() throws SQLException {
    Map<String, List<Long>> rows = new HashMap<>();
    try (Connection conn = real.getConnection();
        var st = conn.createStatement();
        var rs =
            st.executeQuery(
                "SELECT payload->>'value', global_offset FROM event_stream"
                    + " ORDER BY global_offset")) {
      while (rs.next()) {
        rows.computeIfAbsent(rs.getString(1), _ -> new ArrayList<>()).add(rs.getLong(2));
      }
    }
    return rows;
  }

  private static long head(StreamId stream) throws SQLException {
    try (Connection conn = real.getConnection();
        PreparedStatement ps =
            conn.prepareStatement(
                "SELECT coalesce(max(version), 0) FROM event_stream"
                    + " WHERE aggregate_type = ? AND aggregate_id = ?")) {
      StreamKeys.bind(ps, 1, stream);
      try (ResultSet rs = ps.executeQuery()) {
        rs.next();
        return rs.getLong(1);
      }
    }
  }

  private static List<String> column(String sql) throws SQLException {
    List<String> values = new ArrayList<>();
    try (Connection conn = real.getConnection();
        var st = conn.createStatement();
        var rs = st.executeQuery(sql)) {
      while (rs.next()) {
        values.add(rs.getString(1));
      }
    }
    return values;
  }

  private static List<EventEnvelope> events(
      StreamId stream, long expected, int count, String marker) {
    List<EventEnvelope> events = new ArrayList<>();
    for (int i = 1; i <= count; i++) {
      events.add(
          EventStoreFixture.event(
              stream,
              new Version(expected + i),
              SagaForwardFenceContract.EVENT_TYPE,
              new FenceEvent(marker)));
    }
    return events;
  }

  private static HikariDataSource pool(String applicationName) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(THREADS);
    config.addDataSourceProperty("ApplicationName", applicationName);
    return new HikariDataSource(config);
  }

  private enum Kind {
    STORED,
    CONFLICT,
    UNKNOWN
  }

  /**
   * One append and what became of it.
   *
   * @param marker what its events' payloads carry
   * @param events how many events it has
   * @param key its idempotency key, or {@code null}
   * @param hot whether its stream is shared with other threads
   * @param offsets its offsets when it was acknowledged
   */
  private record Attempt(
      String marker, int events, String key, boolean hot, Kind kind, List<Long> offsets) {}

  /** A keyed append that was answered once it had been sent again after an unknown outcome. */
  private record Retried(String marker, String key, boolean replayed, List<Long> offsets) {}
}
