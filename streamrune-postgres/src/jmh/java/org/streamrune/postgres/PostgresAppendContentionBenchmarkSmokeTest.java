package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.postgres.PostgresAppendContentionBenchmark.AppendState;
import org.streamrune.postgres.PostgresAppendContentionBenchmark.WriterState;

/**
 * Runs {@link PostgresAppendContentionBenchmark} outside the JMH harness, on a Testcontainers
 * PostgreSQL (or the server {@link BenchmarkDatabase} is pointed at), in every {@code mode}: two
 * writer threads append twice each, as two JMH threads would, and the test checks the rows each
 * mode writes besides its events. Part of {@code check} through {@code jmhSmokeTest}: a benchmark
 * that compiles but throws, lets two threads collide on a stream, or writes less than its mode
 * promises fails the build. The four benchmark methods differ only in their thread count and all
 * run the method this test runs; each is called once here as well.
 */
class PostgresAppendContentionBenchmarkSmokeTest {

  private static final int WRITERS = 2;
  private static final int APPENDS_PER_WRITER = 2;
  private static final int BATCH_SIZE = 10;

  private final PostgresAppendContentionBenchmark benchmark =
      new PostgresAppendContentionBenchmark();

  @ParameterizedTest(name = "mode {0}")
  @ValueSource(strings = {"plain", "withKey", "outbox", "audit", "all"})
  @DisplayName("concurrent writers append a whole batch to new streams of their own in every mode")
  void concurrentWritersAppend(String mode) throws Exception {
    var state = new AppendState();
    state.synchronousCommit = "off";
    state.batchSize = BATCH_SIZE;
    state.mode = mode;
    state.openDatabase(WRITERS);
    try {
      state.startIteration();
      var writes = PostgresAppendContentionBenchmark.Writes.of(mode);

      List<Object> results = appendConcurrently(state);

      assertThat(results)
          .hasSize(WRITERS * APPENDS_PER_WRITER)
          .allSatisfy(result -> assertThat(finalVersion(result)).isEqualTo(BATCH_SIZE));
      long events = (long) WRITERS * APPENDS_PER_WRITER * BATCH_SIZE;
      assertThat(state.store.readGlobalStream(GlobalOffset.initial(), 1_000)).hasSize((int) events);
      assertThat(state.database.count("outbox_events")).isEqualTo(writes.outbox ? events : 0);
      assertThat(state.database.count("event_audit_log")).isEqualTo(writes.audit ? events : 0);
      assertThat(state.database.count("command_inbox"))
          .isEqualTo(writes.keyed ? (long) WRITERS * APPENDS_PER_WRITER : 0);

      state.startIteration();

      for (String table :
          List.of("event_stream", "outbox_events", "event_audit_log", "command_inbox")) {
        assertThat(state.database.count(table)).as(table).isZero();
      }
    } finally {
      state.closeDatabase();
    }
  }

  @ParameterizedTest(name = "synchronous_commit {0}")
  @ValueSource(strings = {"on", "off"})
  @DisplayName("every benchmark method appends on a pool that sets synchronous_commit")
  void everyMethodAppends(String synchronousCommit) throws Exception {
    var state = new AppendState();
    state.synchronousCommit = synchronousCommit;
    state.batchSize = 1;
    state.mode = "plain";
    state.openDatabase(1);
    try {
      state.startIteration();
      var writer = new WriterState();
      writer.name(0);

      List<Object> results =
          List.of(
              benchmark.appendThreads01(state, writer),
              benchmark.appendThreads04(state, writer),
              benchmark.appendThreads16(state, writer),
              benchmark.appendThreads32(state, writer));

      assertThat(results).allSatisfy(result -> assertThat(finalVersion(result)).isEqualTo(1));
      try (var connection = state.database.dataSource().getConnection();
          var statement = connection.createStatement();
          var rows = statement.executeQuery("SHOW synchronous_commit")) {
        rows.next();
        assertThat(rows.getString(1)).isEqualTo(synchronousCommit);
      }
    } finally {
      state.closeDatabase();
    }
  }

  /** Each writer appends {@value #APPENDS_PER_WRITER} times on a thread of its own. */
  private List<Object> appendConcurrently(AppendState state) throws Exception {
    try (var executor = Executors.newFixedThreadPool(WRITERS)) {
      var futures = new ArrayList<Future<List<Object>>>();
      for (int index = 0; index < WRITERS; index++) {
        var writer = new WriterState();
        writer.name(index);
        Callable<List<Object>> appends =
            () -> {
              var results = new ArrayList<>();
              for (int i = 0; i < APPENDS_PER_WRITER; i++) {
                results.add(benchmark.appendThreads04(state, writer));
              }
              return results;
            };
        futures.add(executor.submit(appends));
      }
      var results = new ArrayList<>();
      for (Future<List<Object>> future : futures) {
        results.addAll(future.get());
      }
      return results;
    }
  }

  private static long finalVersion(Object result) {
    return switch (result) {
      case IdempotentAppendResult keyed -> {
        assertThat(keyed.alreadyApplied()).isFalse();
        yield keyed.finalVersion().value();
      }
      case AppendResult plain -> plain.finalVersion().value();
      default -> throw new AssertionError("Unexpected append result " + result);
    };
  }
}
