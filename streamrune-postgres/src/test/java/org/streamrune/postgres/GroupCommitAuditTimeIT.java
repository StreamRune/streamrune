package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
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
 * An append whose event timestamp the event audit log cannot hold (too far from the epoch for a
 * count of microseconds) fails alone, before anything is written, in both append modes. In
 * group-commit mode it is refused on its caller's thread before it joins a batch, so the appends
 * queued with it get the outcome they would get without it.
 */
@Testcontainers
@Timeout(120)
class GroupCommitAuditTimeIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("audit_time");

  public record Mark(String value) implements DomainEvent {}

  private static final EventType MARK = EventType.of("Mark");
  private static final AggregateType TYPE = AggregateType.of("timed");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(MARK, Mark.class).build();

  static PGSimpleDataSource real;
  private HikariDataSource pool;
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
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("TRUNCATE event_stream, event_audit_log");
    }
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(8);
    pool = new HikariDataSource(config);
    threads = Executors.newVirtualThreadPerTaskExecutor();
  }

  @AfterEach
  void close() {
    threads.shutdownNow();
    stores.forEach(PostgresEventStore::close);
    pool.close();
  }

  @Test
  void singleFlight_theAppendWithAnUnstorableAuditTime_failsAlone() throws Exception {
    PostgresEventStore store = store(AppendMode.SINGLE_FLIGHT);

    Throwable bad = catchThrowable(() -> append(store, stream("bad"), Instant.MAX));
    AppendResult good = append(store, stream("good"), Instant.now());

    assertRefused(bad);
    assertThat(good.globalOffsets()).hasSize(1);
    assertThat(stored("good")).isEqualTo(1);
    assertThat(stored("bad")).isZero();
  }

  /**
   * A first append holds the batcher (its flight waits for the write lane's row a foreign
   * transaction holds); a good append and the one with the unstorable audit time are submitted
   * behind it, so without the check on the caller's thread they would be taken as one batch.
   */
  @Test
  void groupCommit_theAppendWithAnUnstorableAuditTime_failsAlone_theOthersAreStored()
      throws Exception {
    PostgresEventStore store = store(AppendMode.GROUP_COMMIT);
    Future<AppendResult> first;
    Future<AppendResult> good;
    Future<AppendResult> bad;
    try (Connection foreign = real.getConnection()) {
      foreign.setAutoCommit(false);
      try (Statement st = foreign.createStatement()) {
        st.execute("SELECT 1 FROM global_offset_lock FOR UPDATE");
      }
      first = threads.submit(() -> append(store, stream("first"), Instant.now()));
      awaitLockWait();
      good = threads.submit(() -> append(store, stream("good"), Instant.now()));
      bad = threads.submit(() -> append(store, stream("bad"), Instant.MAX));
      // The bad append fails on its own thread while the batcher is still held, so its failure
      // cannot have come from a batch.
      assertRefused(catchThrowable(() -> bad.get(20, TimeUnit.SECONDS)));
      foreign.commit();
    }

    assertThat(first.get(20, TimeUnit.SECONDS).globalOffsets()).hasSize(1);
    assertThat(good.get(20, TimeUnit.SECONDS).globalOffsets()).hasSize(1);
    assertThat(stored("good")).isEqualTo(1);
    assertThat(stored("bad")).isZero();
    assertThat(count("SELECT count(*) FROM event_audit_log")).isEqualTo(2);
  }

  /**
   * The earliest audit time a {@code TIMESTAMPTZ} holds is stored; one microsecond earlier, which a
   * count of microseconds still holds, is refused on the caller's thread as well, in both modes.
   */
  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void anAuditTimeBeforeTheEarliestTimestamptz_failsAlone(AppendMode mode) throws Exception {
    PostgresEventStore store = store(mode);
    Instant earliest = Instant.parse("-4713-11-24T00:00:00Z");

    AppendResult stored = append(store, stream("earliest"), earliest);
    Throwable before =
        catchThrowable(() -> append(store, stream("before"), earliest.minusNanos(1_000)));

    assertThat(stored.globalOffsets()).hasSize(1);
    assertThat(
            count(
                "SELECT count(*) FROM event_audit_log WHERE occurred_at ="
                    + " '4714-11-24 00:00:00+00 BC'"))
        .isEqualTo(1);
    assertThat(before)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to save event audit entries")
        .hasCauseExactlyInstanceOf(IllegalArgumentException.class);
    assertThat(stored("before")).isZero();
  }

  /** The failure of a single-flight append: the audit entries could not be saved. */
  private static void assertRefused(Throwable failure) {
    Throwable thrown =
        failure instanceof java.util.concurrent.ExecutionException e ? e.getCause() : failure;
    assertThat(thrown)
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to save event audit entries")
        .hasRootCauseInstanceOf(ArithmeticException.class);
  }

  private PostgresEventStore store(AppendMode mode) {
    PostgresEventStore store =
        PostgresEventStore.builder()
            .dataSource(pool)
            .typeRegistry(TYPES)
            .eventAuditStore(new PostgresEventAuditStore(pool))
            .statementTimeout(Duration.ofSeconds(15))
            .appendMode(mode)
            .build();
    stores.add(store);
    return store;
  }

  private static AppendResult append(PostgresEventStore store, StreamId stream, Instant at) {
    EventEnvelope event =
        new EventEnvelope(
            GlobalOffset.initial(),
            stream,
            new Version(1),
            MARK,
            new Mark("m"),
            new EventMetadata(
                IdGenerator.generateEventId(),
                IdGenerator.generateCommandId(),
                null,
                CorrelationId.of(UUID.randomUUID().toString()),
                null,
                null,
                at));
    return store.append(stream, List.of(event), Version.initial());
  }

  private static StreamId stream(String id) {
    return StreamId.of(TYPE, new AggregateId(id));
  }

  private static void awaitLockWait() throws Exception {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (count("SELECT count(*) FROM pg_locks WHERE NOT granted") == 0) {
      if (System.nanoTime() > end) {
        throw new IllegalStateException("no lock wait");
      }
      Thread.sleep(20);
    }
  }

  private static long stored(String aggregateId) throws SQLException {
    return count("SELECT count(*) FROM event_stream WHERE aggregate_id = '" + aggregateId + "'");
  }

  private static long count(String sql) throws SQLException {
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }
}
