package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** The NOTIFY of committed appends as a listener on the channel hears it. */
@Testcontainers
class AppendNotifierIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("append_notifier_test");

  record Added(String value) implements DomainEvent {}

  private static final Duration WITHIN = Duration.ofSeconds(1);

  private static final EventTypeRegistry REGISTRY =
      SimpleEventTypeRegistry.builder().registerEvent("Added", Added.class).build();

  private static PGSimpleDataSource direct;
  private static HikariDataSource pool;
  private static HikariDataSource manualCommitPool;

  @BeforeAll
  static void schema() {
    direct = new PGSimpleDataSource();
    direct.setUrl(PG.getJdbcUrl());
    direct.setUser(PG.getUsername());
    direct.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(direct, REGISTRY).create();
    pool = hikari(true);
    manualCommitPool = hikari(false);
  }

  @AfterAll
  static void closePools() {
    pool.close();
    manualCommitPool.close();
  }

  @Test
  void aListenerWakesOnAnAppend() throws Exception {
    PostgresEventStore store = store(pool);
    try (var listener = new ChannelListener(direct)) {
      AppendResult result = append(store, TestStreams.stream("wakes"));

      listener.await(last(result.globalOffsets()), WITHIN);
    }
  }

  @Test
  void aListenerWakesOnAKeyedAppend() throws Exception {
    PostgresEventStore store = store(pool);
    StreamId stream = TestStreams.stream("wakes-keyed");
    try (var listener = new ChannelListener(direct)) {
      var result =
          store.appendWithKey(
              stream,
              List.of(envelope(stream)),
              Version.initial(),
              IdempotencyKey.of("wakes-keyed"),
              "Add");

      listener.await(last(result.globalOffsets()), WITHIN);
    }
  }

  /** On a pool with {@code autoCommit=false} the NOTIFY commits too. */
  @Test
  void aListenerWakesOnAnAppendThroughAManualCommitPool() throws Exception {
    PostgresEventStore store = store(manualCommitPool);
    try (var listener = new ChannelListener(direct)) {
      AppendResult result = append(store, TestStreams.stream("wakes-manual"));

      listener.await(last(result.globalOffsets()), WITHIN);
    }
    try (var conn = manualCommitPool.getConnection()) {
      assertThat(conn.getAutoCommit()).isFalse();
    }
  }

  /** A keyed command without events, and a replayed one, commit no event and send no NOTIFY. */
  @Test
  void anAppendWithoutNewEventsSendsNoNotify() throws Exception {
    PostgresEventStore store = store(pool);
    StreamId stream = TestStreams.stream("replayed");
    IdempotencyKey key = IdempotencyKey.of("replayed");
    try (var listener = new ChannelListener(direct)) {
      var first =
          store.appendWithKey(stream, List.of(envelope(stream)), Version.initial(), key, "Add");
      listener.await(last(first.globalOffsets()), WITHIN);

      assertThat(
              store
                  .appendWithKey(stream, List.of(envelope(stream)), Version.initial(), key, "Add")
                  .alreadyApplied())
          .isTrue();
      store.appendWithKey(stream, List.of(), new Version(1), IdempotencyKey.of("empty"), "Add");

      assertThat(listener.after(Duration.ofMillis(200)))
          .containsExactly(last(first.globalOffsets()));
    }
  }

  @Test
  void underLoad_theListenerSeesTheLastOffset() throws Exception {
    int threads = 8;
    int appends = 200;
    PostgresEventStore store = store(pool);
    try (var listener = new ChannelListener(direct);
        var executor = Executors.newFixedThreadPool(threads)) {
      long started = System.nanoTime();
      List<Future<AppendResult>> running = new ArrayList<>();
      for (int i = 0; i < appends; i++) {
        StreamId stream = TestStreams.stream("load-" + i);
        running.add(executor.submit(() -> append(store, stream)));
      }
      long newest = 0;
      for (Future<AppendResult> append : running) {
        newest =
            Math.max(newest, append.get(30, TimeUnit.SECONDS).globalOffsets().getLast().value());
      }
      listener.await(Long.toString(newest), WITHIN);
      long elapsed = System.nanoTime() - started;
      List<String> payloads = listener.after(Duration.ofMillis(100));

      assertThat(payloads).last().isEqualTo(Long.toString(newest));
      assertThat(payloads.stream().map(Long::valueOf).toList()).isSorted();
      assertThat((long) payloads.size())
          .as("at most one NOTIFY per interval in %d ms", elapsed / 1_000_000L)
          .isLessThanOrEqualTo(elapsed / AppendNotifier.INTERVAL.toNanos() + 2);
    }
  }

  private static PostgresEventStore store(HikariDataSource source) {
    return PostgresEventStore.builder()
        .dataSource(source)
        .typeRegistry(REGISTRY)
        .commandInbox(new PostgresCommandInbox(source))
        .build();
  }

  private static AppendResult append(PostgresEventStore store, StreamId stream) {
    return store.append(stream, List.of(envelope(stream)), Version.initial());
  }

  private static String last(List<GlobalOffset> offsets) {
    return Long.toString(offsets.getLast().value());
  }

  private static EventEnvelope envelope(StreamId stream) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        stream,
        new Version(1),
        new EventType("Added"),
        new Added("x"),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("corr"),
            null,
            null,
            Instant.now()));
  }

  private static HikariDataSource hikari(boolean autoCommit) {
    var config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setAutoCommit(autoCommit);
    config.setMaximumPoolSize(9);
    config.setPoolName("append-notifier-" + autoCommit);
    return new HikariDataSource(config);
  }
}
