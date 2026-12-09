package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;

import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The group-commit append mode on a real PostgreSQL database: the event store of the application
 * context starts its batcher thread, logs one WARN for an explicit limit of appends in flight, and
 * stops the thread when the context closes.
 */
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class GroupCommitAppendModeTest {

  private static final String BATCHER = "streamrune-append-batcher-";

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("streamrune_group_commit");

  private static ApplicationContextRunner runner() {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    // A connection of its own per call, with no pool to reuse one: under heavy host load a connect
    // to the container has outlasted the driver's 10 s default (SocketTimeoutException at a load
    // average of about 58; about 0.3 s at most at a load of 20), so the bound is raised.
    dataSource.setConnectTimeout(60);
    return new ApplicationContextRunner()
        .withPropertyValues(SpringTestMocks.NO_SNAPSHOTS)
        .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
        .withBean(DataSource.class, () -> dataSource)
        .withBean(EventTypeRegistry.class, () -> SimpleEventTypeRegistry.builder().build());
  }

  private static long liveBatchers() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().startsWith(BATCHER) && t.isAlive())
        .count();
  }

  @Test
  void theBatcherRunsWhileTheContextRunsAndStopsWhenItCloses() throws Exception {
    long before = liveBatchers();
    runner()
        .withPropertyValues("streamrune.event-store.append-mode=group-commit")
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              assertThat(ctx.getBean(EventStore.class)).isNotNull();
              assertThat(liveBatchers()).isEqualTo(before + 1);
            });

    long deadline = System.nanoTime() + 10_000_000_000L;
    while (liveBatchers() > before && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertThat(liveBatchers()).isEqualTo(before);
  }

  @Test
  void singleFlightStartsNoBatcher() {
    long before = liveBatchers();
    runner()
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              assertThat(ctx.getBean(EventStore.class)).isNotNull();
              assertThat(liveBatchers()).isEqualTo(before);
            });
  }

  @Test
  void anExplicitLimitOfAppendsInFlightWarnsOnce(CapturedOutput output) {
    runner()
        .withPropertyValues(
            "streamrune.event-store.append-mode=group-commit",
            "streamrune.event-store.max-concurrent-appends=8")
        .run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(occurrences(output.getAll(), "maxConcurrentAppends does not apply")).isEqualTo(1);
  }

  @Test
  void anUnsetLimitOfAppendsInFlightWarnsNothing(CapturedOutput output) {
    runner()
        .withPropertyValues("streamrune.event-store.append-mode=group-commit")
        .run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(output.getAll()).doesNotContain("maxConcurrentAppends does not apply");
  }

  private static int occurrences(String text, String needle) {
    int count = 0;
    for (int at = text.indexOf(needle); at >= 0; at = text.indexOf(needle, at + 1)) {
      count++;
    }
    return count;
  }
}
