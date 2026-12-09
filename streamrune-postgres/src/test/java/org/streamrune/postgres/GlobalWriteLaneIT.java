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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The global write lane in both append modes: appends lock the one row of {@code
 * global_offset_lock} and never write a version of it, also while another session holds a snapshot
 * that would keep every version alive; the highest offset is read through the index whatever the
 * statistics said when a session planned it; and an append that waited for the lane numbers its
 * events after the rows of the transaction it waited for.
 */
@Testcontainers
@Timeout(300)
class GlobalWriteLaneIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("global_write_lane");

  public record Mark(String value) implements DomainEvent {}

  private static final EventType MARK = EventType.of("Mark");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(MARK, Mark.class).build();
  private static final String APP = "global-write-lane";

  private static PGSimpleDataSource admin;

  @BeforeAll
  static void schema() {
    admin = new PGSimpleDataSource();
    admin.setUrl(PG.getJdbcUrl());
    admin.setUser(PG.getUsername());
    admin.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(admin, TYPES).initializeSchema();
    try {
      execute("CREATE EXTENSION IF NOT EXISTS pageinspect");
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  @BeforeEach
  void empty() throws SQLException {
    execute("TRUNCATE event_stream, subscription_checkpoint");
  }

  /**
   * 20,000 appends from eight writers while another session holds a REPEATABLE READ snapshot: the
   * lock row stays one page with no updated version, and no multixact is created for it.
   */
  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void aHeldSnapshotLeavesTheLaneWithoutRowVersions(AppendMode mode) throws Exception {
    int writers = 8;
    int appends = 20_000;
    long multixactBefore = nextMultixact();
    long updatesBefore = laneUpdates();
    AtomicInteger left = new AtomicInteger(appends);
    try (Connection reader = admin.getConnection();
        Statement st = reader.createStatement()) {
      reader.setAutoCommit(false);
      st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
      st.execute("SELECT count(*) FROM global_offset_lock");
      try (HikariDataSource pool = pool(writers);
          PostgresEventStore store = store(pool, mode)) {
        ExecutorService threads = Executors.newFixedThreadPool(writers);
        try {
          List<Future<?>> done = new ArrayList<>();
          for (int w = 0; w < writers; w++) {
            StreamId stream = TestStreams.stream(mode.name().toLowerCase() + "-held-" + w);
            done.add(
                threads.submit(
                    () -> {
                      for (long v = 0; left.getAndDecrement() > 0; v++) {
                        store.append(stream, List.of(event(stream, v + 1)), new Version(v));
                      }
                      return null;
                    }));
          }
          for (Future<?> each : done) {
            each.get(240, TimeUnit.SECONDS);
          }
        } finally {
          threads.shutdownNow();
        }
      }
      assertThat(scalar("SELECT pg_relation_size('global_offset_lock')"))
          .as("the lock table is still one page")
          .isEqualTo(8192L);
      assertThat(
              longs(
                  "SELECT t_infomask & 4096 FROM heap_page_items(get_raw_page('global_offset_lock',"
                      + " 0)) WHERE lp_flags = 1"))
          .as("one version of the lock row, its locker not a multixact")
          .containsExactly(0L);
      reader.rollback();
    }
    assertThat(scalar("SELECT count(*) FROM event_stream")).isEqualTo(appends);
    assertThat(laneUpdates()).as("updated versions of the lock row").isEqualTo(updatesBefore);
    assertThat(nextMultixact()).as("multixacts created").isEqualTo(multixactBefore);
  }

  /**
   * The highest offset is read through {@code event_stream_pkey} on a session whose first call
   * planned it while the analyzed table was empty, after the table grew without an {@code ANALYZE}:
   * the function keeps its plan for the session, and a plan made then would read the whole table
   * for every append.
   */
  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void theHighestOffsetIsReadThroughTheIndexWhateverTheStatistics(AppendMode mode)
      throws Exception {
    // Before the VACUUM: an ALTER TABLE invalidates the session's cached plans.
    execute("ALTER TABLE event_stream SET (autovacuum_enabled = false)");
    try {
      execute("VACUUM ANALYZE event_stream");
      try (HikariDataSource pool = pool(1);
          PostgresEventStore store = store(pool, mode)) {
        StreamId stream = TestStreams.stream(mode.name().toLowerCase() + "-plan");
        store.append(stream, List.of(event(stream, 1)), new Version(0));

        // Its own session, whose statistics are reported before the next is read.
        execute(
            "WITH c AS (SELECT streamrune_take_offsets(100000) AS last)"
                + " INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
                + " event_type, payload, metadata)"
                + " SELECT c.last - 100000 + g, 'test', 'bulk-' || g, 1, 'Mark', '{}', '{}'"
                + " FROM c, generate_series(1, 100000) g",
            "SELECT pg_stat_force_next_flush()");
        flushStatistics(pool);
        long before = sequentialScans();
        AppendResult second = store.append(stream, List.of(event(stream, 2)), new Version(1));
        flushStatistics(pool);

        assertThat(second.globalOffsets()).containsExactly(GlobalOffset.of(100_002));
        assertThat(sequentialScans())
            .as("sequential scans of event_stream by the second append")
            .isEqualTo(before);
      }
    } finally {
      execute("ALTER TABLE event_stream RESET (autovacuum_enabled)");
    }
  }

  /**
   * Another transaction takes the lane and stores rows at the next offsets by hand; the store's
   * append waits for it and numbers its events after them once it commits.
   */
  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void anAppendThatWaitedForTheLaneFollowsTheHoldersRows(AppendMode mode) throws Exception {
    StreamId seeded = TestStreams.stream(mode.name().toLowerCase() + "-seeded");
    try (HikariDataSource pool = pool(2);
        PostgresEventStore store = store(pool, mode)) {
      store.append(seeded, List.of(event(seeded, 1), event(seeded, 2)), new Version(0));
      StreamId stream = TestStreams.stream(mode.name().toLowerCase() + "-waiter");
      ExecutorService threads = Executors.newSingleThreadExecutor();
      try (Connection holder = admin.getConnection();
          Statement st = holder.createStatement()) {
        holder.setAutoCommit(false);
        st.execute(
            "WITH c AS (SELECT streamrune_take_offsets(3) AS last)"
                + " INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
                + " event_type, payload, metadata)"
                + " SELECT c.last - 3 + g, 'test', 'by-hand', g, 'Mark', '{}', '{}'"
                + " FROM c, generate_series(1, 3) g");
        Future<AppendResult> waiting =
            threads.submit(
                () ->
                    store.append(
                        stream, List.of(event(stream, 1), event(stream, 2)), new Version(0)));
        Awaitility.await()
            .atMost(Duration.ofSeconds(20))
            .until(
                () ->
                    scalar(
                            "SELECT count(*) FROM pg_stat_activity WHERE application_name = '"
                                + APP
                                + "' AND wait_event_type = 'Lock'")
                        == 1);
        assertThat(waiting).isNotDone();
        holder.commit();

        assertThat(waiting.get(20, TimeUnit.SECONDS).globalOffsets())
            .containsExactly(GlobalOffset.of(6), GlobalOffset.of(7));
      } finally {
        threads.shutdownNow();
      }
    }
    assertThat(
            longs(
                "SELECT global_offset FROM event_stream WHERE aggregate_id = 'by-hand'"
                    + " ORDER BY global_offset"))
        .containsExactly(3L, 4L, 5L);
  }

  // ---------------------------------------------------------------- helpers

  private static PostgresEventStore store(HikariDataSource pool, AppendMode mode) {
    return PostgresEventStore.builder()
        .dataSource(pool)
        .typeRegistry(TYPES)
        .statementTimeout(Duration.ofSeconds(30))
        .appendMode(mode)
        .build();
  }

  private static HikariDataSource pool(int size) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(size);
    config.addDataSourceProperty("ApplicationName", APP);
    return new HikariDataSource(config);
  }

  private static EventEnvelope event(StreamId stream, long version) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        stream,
        new Version(version),
        MARK,
        new Mark("m"),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of(UUID.randomUUID().toString()),
            null,
            null,
            Instant.now()));
  }

  /** Has the pool's one session report its statistics now, not up to a second later. */
  private static void flushStatistics(HikariDataSource pool) throws SQLException {
    try (Connection conn = pool.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("SELECT pg_stat_force_next_flush()");
    }
  }

  private static long sequentialScans() throws SQLException {
    return scalar(
        "SELECT seq_scan FROM pg_stat_user_tables WHERE relid = 'event_stream'::regclass");
  }

  private static long laneUpdates() throws SQLException {
    return scalar(
        "SELECT n_tup_upd + n_tup_hot_upd FROM pg_stat_user_tables"
            + " WHERE relid = 'global_offset_lock'::regclass");
  }

  private static long nextMultixact() throws SQLException {
    execute("CHECKPOINT");
    return scalar("SELECT next_multixact_id::text::bigint FROM pg_control_checkpoint()");
  }

  private static long scalar(String sql) throws SQLException {
    return longs(sql).getFirst();
  }

  private static List<Long> longs(String sql) throws SQLException {
    List<Long> values = new ArrayList<>();
    try (Connection conn = admin.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      while (rs.next()) {
        values.add(rs.getLong(1));
      }
    }
    return values;
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection conn = admin.getConnection();
        Statement st = conn.createStatement()) {
      for (String sql : statements) {
        st.execute(sql);
      }
    }
  }
}
