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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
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
 * The append rate while another session of the database holds a snapshot open (a {@code pg_dump}, a
 * long report, a session idle in a REPEATABLE READ transaction), in both append modes. Every append
 * (every batch in group-commit mode) locks the one row of {@code global_offset_lock}; a lock writes
 * no row version, so nothing piles up behind the snapshot and the rate holds. A write lane that
 * updated a row would leave a version per append that the snapshot keeps alive, and every later
 * append would pass over all of them.
 *
 * <p>Three phases with the same eight writers: no snapshot, a snapshot held for 60 s, the snapshot
 * released. The rate of each 5 s window is printed with the size of the lock table; the last window
 * with the snapshot held must keep at least half the rate of the window before it. Not part of
 * {@code check} (about five minutes, and a rate on a shared runner is noise): run it with {@code
 * STREAMRUNE_MEASURE=true}. {@link GlobalWriteLaneIT} checks the same property structurally in
 * every build.
 */
@Testcontainers
@Timeout(600)
@EnabledIfEnvironmentVariable(named = "STREAMRUNE_MEASURE", matches = "true")
class HeldSnapshotAppendRateIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("held_snapshot_rate");

  public record Mark(String value) implements DomainEvent {}

  private static final EventType MARK = EventType.of("Mark");
  private static final AggregateType TYPE = AggregateType.of("held");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(MARK, Mark.class).build();
  private static final int WRITERS = 8;

  static PGSimpleDataSource real;

  @BeforeAll
  static void schema() {
    real = new PGSimpleDataSource();
    real.setUrl(PG.getJdbcUrl());
    real.setUser(PG.getUsername());
    real.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(real, TYPES).create().close();
  }

  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void appendRate_whileAnotherSessionHoldsASnapshot(AppendMode mode) throws Exception {
    execute("TRUNCATE event_stream");
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(8);
    AtomicLong appended = new AtomicLong();
    AtomicBoolean stop = new AtomicBoolean();
    List<String> report = new ArrayList<>();
    double baseline;
    double held;
    try (HikariDataSource pool = new HikariDataSource(config)) {
      PostgresEventStore store =
          PostgresEventStore.builder()
              .dataSource(pool)
              .typeRegistry(TYPES)
              .statementTimeout(Duration.ofSeconds(30))
              .appendMode(mode)
              .build();
      ExecutorService threads = Executors.newFixedThreadPool(WRITERS);
      List<Future<?>> writers = new ArrayList<>();
      try {
        for (int w = 0; w < WRITERS; w++) {
          StreamId stream = stream(mode + "-w" + w);
          writers.add(
              threads.submit(
                  () -> {
                    for (long v = 0; !stop.get(); v++) {
                      store.append(stream, List.of(event(stream)), new Version(v));
                      appended.incrementAndGet();
                    }
                    return null;
                  }));
        }
        Thread.sleep(3_000); // warm up
        baseline = window(appended, 5_000, "no snapshot       ", report);
        try (Connection reader = real.getConnection();
            Statement st = reader.createStatement()) {
          reader.setAutoCommit(false);
          st.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
          st.execute("SELECT count(*) FROM global_offset_lock");
          double last = 0;
          for (int i = 1; i <= 12; i++) {
            last =
                window(
                    appended, 5_000, "snapshot held " + String.format("%3d", i * 5) + "s", report);
          }
          held = last;
          reader.rollback();
        }
        for (int i = 1; i <= 16; i++) {
          window(appended, 5_000, "released      " + String.format("%3d", i * 5) + "s", report);
        }
      } finally {
        stop.set(true);
        for (Future<?> writer : writers) {
          writer.get(60, TimeUnit.SECONDS);
        }
        threads.shutdownNow();
        store.close();
      }
    }
    System.out.println("held snapshot, mode=" + mode);
    report.forEach(line -> System.out.println("held snapshot   " + line));
    System.out.printf(
        "held snapshot mode=%s baseline=%.0f/s after 60 s of a held snapshot=%.0f/s (%.0f %%)%n",
        mode, baseline, held, 100 * held / baseline);
    assertThat(held)
        .as(
            "appends per second after 60 s of a snapshot held by another session, against %.0f/s"
                + " before it",
            baseline)
        .isGreaterThan(baseline / 2);
  }

  /** The appends per second of the next {@code millis}, with the lock table's size. */
  private static double window(AtomicLong appended, long millis, String label, List<String> report)
      throws Exception {
    long before = appended.get();
    long start = System.nanoTime();
    Thread.sleep(millis);
    double rate = (appended.get() - before) / ((System.nanoTime() - start) / 1e9);
    report.add(
        String.format(
            "%s %7.0f appends/s   lock table %6d kB, %7d dead row versions",
            label,
            rate,
            scalar("SELECT pg_relation_size('global_offset_lock') / 1024"),
            scalar(
                "SELECT coalesce((SELECT n_dead_tup FROM pg_stat_user_tables"
                    + " WHERE relname = 'global_offset_lock'), 0)")));
    return rate;
  }

  private static EventEnvelope event(StreamId stream) {
    return new EventEnvelope(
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
            Instant.now()));
  }

  private static StreamId stream(String id) {
    return StreamId.of(TYPE, new AggregateId(id.toLowerCase(java.util.Locale.ROOT)));
  }

  private static long scalar(String sql) throws SQLException {
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection conn = real.getConnection();
        Statement st = conn.createStatement()) {
      for (String sql : statements) {
        st.execute(sql);
      }
    }
  }
}
