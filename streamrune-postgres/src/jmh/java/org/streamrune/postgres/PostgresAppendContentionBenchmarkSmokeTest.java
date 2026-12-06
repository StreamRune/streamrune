package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Threads;
import org.streamrune.core.EventStore.AppendResult;
import org.streamrune.core.EventStore.IdempotentAppendResult;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.postgres.PostgresAppendContentionBenchmark.AppendState;
import org.streamrune.postgres.PostgresAppendContentionBenchmark.ProbeState;
import org.streamrune.postgres.PostgresAppendContentionBenchmark.WriterState;
import org.streamrune.postgres.PostgresAppendContentionBenchmark.Writes;

/**
 * Runs {@link PostgresAppendContentionBenchmark} outside the JMH harness, on a Testcontainers
 * PostgreSQL (or the server {@link BenchmarkDatabase} is pointed at). In every {@code appendWrites}
 * mode, four writer threads append twice each, as four JMH threads would, on the pool the benchmark
 * opens for them, and the test checks the rows each mode writes besides its events. It also checks
 * that the {@code maxConcurrentAppends} parameter reaches the store as its permits. Part of {@code
 * check} through {@code jmhSmokeTest}: a benchmark that compiles but throws, lets two threads
 * collide on a stream, writes less than its mode promises, ignores the limit it is given, runs on
 * another pool than the one the benchmark names or on a server with {@code fsync} off fails the
 * build. The four append methods differ only in their thread count, which this test reads back from
 * their annotations, and all run the method this test runs; each is called once here as well, and
 * each probe twice.
 */
class PostgresAppendContentionBenchmarkSmokeTest {

  private static final int WRITERS = 4;
  private static final int APPENDS_PER_WRITER = 2;
  private static final int BATCH_SIZE = 10;
  private static final int DEFAULT_LIMIT = AppendPermits.DEFAULT;

  private final PostgresAppendContentionBenchmark benchmark =
      new PostgresAppendContentionBenchmark();

  static Stream<Arguments> writesAndModes() {
    return Arrays.stream(Writes.values())
        .flatMap(
            writes ->
                Stream.of("single-flight", "group-commit")
                    .map(appendMode -> Arguments.of(writes, appendMode)));
  }

  @ParameterizedTest(name = "appendWrites {0}, appendMode {1}")
  @MethodSource("writesAndModes")
  @DisplayName("concurrent writers append a whole batch to new streams of their own in every mode")
  void concurrentWritersAppend(Writes writes, String appendMode) throws Exception {
    concurrentWritersAppendIn(writes, appendMode);
  }

  @Test
  @DisplayName("appendMode is a parameter of one value, single-flight, the store's default")
  void appendModeParameterIsTheDefaultMode() throws Exception {
    String[] values = AppendState.class.getField("appendMode").getAnnotation(Param.class).value();

    assertThat(values).containsExactly("single-flight");
  }

  private void concurrentWritersAppendIn(Writes writes, String appendMode) throws Exception {
    var state = new AppendState();
    state.appendMode = appendMode;
    state.synchronousCommit = "off";
    state.batchSize = BATCH_SIZE;
    state.appendWrites = writes.param;
    state.maxConcurrentAppends = DEFAULT_LIMIT;
    state.openDatabase(WRITERS);
    try {
      var store = (PostgresEventStore) state.store;
      assertThat(store.appendPath())
          .isInstanceOf(
              appendMode.equals("group-commit") ? GroupCommitPath.class : SingleFlightPath.class);
      assertThat(state.database.openConnections()).isEqualTo(Math.max(WRITERS, DEFAULT_LIMIT + 1));
      assertThat(state.database.setting("fsync")).isEqualTo("on");
      state.startIteration();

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
    assertThat(((PostgresEventStore) state.store).isClosed()).isTrue();
  }

  @ParameterizedTest(name = "maxConcurrentAppends {0}")
  @ValueSource(ints = {1, 2, 4, 8})
  @DisplayName("the store admits the appends the parameter names, on a pool that never limits them")
  void storeAdmitsTheConfiguredAppends(int limit) throws Exception {
    var state = new AppendState();
    state.appendMode = "single-flight";
    state.synchronousCommit = "off";
    state.batchSize = 1;
    state.appendWrites = Writes.PLAIN.param;
    state.maxConcurrentAppends = limit;
    state.openDatabase(WRITERS);
    try {
      state.startIteration();
      var permits = ((PostgresEventStore) state.store).appendPermits();

      assertThat(permits.available()).isEqualTo(limit);
      assertThat(state.database.openConnections())
          .isEqualTo(Math.max(WRITERS, limit + 1))
          .isGreaterThan(limit);
      var writer = new WriterState();
      writer.name(0);
      assertThat(finalVersion(benchmark.appendThreads04(state, writer))).isEqualTo(1);
      assertThat(permits.available()).isEqualTo(limit);
    } finally {
      state.closeDatabase();
    }
  }

  @ParameterizedTest(name = "synchronous_commit {0}")
  @ValueSource(strings = {"on", "off"})
  @DisplayName("every append method appends on a pool that sets synchronous_commit")
  void everyAppendMethodAppends(String synchronousCommit) throws Exception {
    var state = new AppendState();
    state.appendMode = "single-flight";
    state.synchronousCommit = synchronousCommit;
    state.batchSize = 1;
    state.appendWrites = Writes.PLAIN.param;
    state.maxConcurrentAppends = DEFAULT_LIMIT;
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
      assertThat(state.database.setting("synchronous_commit")).isEqualTo(synchronousCommit);
    } finally {
      state.closeDatabase();
    }
  }

  @Test
  @DisplayName("each probe answers twice on a durable server")
  void probesRunTwice() throws Exception {
    var state = new ProbeState();
    state.synchronousCommit = "on";
    state.openDatabase();
    try {
      assertThat(state.database.setting("fsync")).isEqualTo("on");
      assertThat(benchmark.probeSelectOne(state)).isEqualTo(1);
      assertThat(benchmark.probeSelectOne(state)).isEqualTo(1);
      assertThat(benchmark.probeCommit(state)).isEqualTo(1);
      assertThat(benchmark.probeCommit(state)).isEqualTo(1);
    } finally {
      state.closeDatabase();
    }
  }

  @Test
  @DisplayName("each appendThreadsNN method runs on NN threads")
  void appendMethodsRunOnTheThreadsTheirNameSays() {
    List<Method> appendMethods =
        Arrays.stream(PostgresAppendContentionBenchmark.class.getDeclaredMethods())
            .filter(method -> method.isAnnotationPresent(Benchmark.class))
            .filter(method -> method.getName().startsWith("appendThreads"))
            .toList();

    assertThat(appendMethods)
        .extracting(Method::getName)
        .containsExactlyInAnyOrder(
            "appendThreads01", "appendThreads04", "appendThreads16", "appendThreads32");
    assertThat(appendMethods)
        .allSatisfy(
            method ->
                assertThat(method.getAnnotation(Threads.class).value())
                    .as(method.getName())
                    .isEqualTo(
                        Integer.parseInt(method.getName().substring("appendThreads".length()))));
  }

  @Test
  @DisplayName("maxConcurrentAppends is a parameter of one value, the store's default limit")
  void maxConcurrentAppendsParameterIsTheDefaultLimit() throws Exception {
    String[] values =
        AppendState.class.getField("maxConcurrentAppends").getAnnotation(Param.class).value();

    assertThat(values).containsExactly(String.valueOf(DEFAULT_LIMIT));
  }

  @Test
  @DisplayName("the appendWrites values are the modes, in their order")
  void appendWritesParameterListsEveryMode() throws Exception {
    String[] values = AppendState.class.getField("appendWrites").getAnnotation(Param.class).value();

    assertThat(values)
        .containsExactly(Arrays.stream(Writes.values()).map(w -> w.param).toArray(String[]::new));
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
