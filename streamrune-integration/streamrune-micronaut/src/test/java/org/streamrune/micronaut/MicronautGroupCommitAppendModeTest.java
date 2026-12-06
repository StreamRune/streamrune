package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.postgres.PostgresEventStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The group-commit append mode in a real Micronaut context on a real PostgreSQL database: the event
 * store commits through its batcher thread, logs one WARN for an explicit limit of appends in
 * flight, and stops the thread when the context closes.
 */
@Testcontainers
class MicronautGroupCommitAppendModeTest {

  private static final String SPEC = "MicronautGroupCommitAppendModeTest";
  private static final String BATCHER = "streamrune-append-batcher-";

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("streamrune_group_commit");

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class Infrastructure {
    @Singleton
    DataSource dataSource() {
      var dataSource = new PGSimpleDataSource();
      dataSource.setUrl(PG.getJdbcUrl());
      dataSource.setUser(PG.getUsername());
      dataSource.setPassword(PG.getPassword());
      return dataSource;
    }
  }

  private static Map<String, Object> properties(Object... more) {
    Map<String, Object> values = new HashMap<>();
    values.put("spec.name", SPEC);
    values.put("streamrune.saga.compensation-retry-enabled", "false");
    for (int i = 0; i < more.length; i += 2) {
      values.put((String) more[i], more[i + 1]);
    }
    return values;
  }

  private static long liveBatchers() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().startsWith(BATCHER) && t.isAlive())
        .count();
  }

  @Test
  void theBatcherRunsWhileTheContextRunsAndStopsWhenItCloses() throws Exception {
    long before = liveBatchers();
    try (var ctx =
        ApplicationContext.run(properties("streamrune.event-store.append-mode", "group-commit"))) {
      assertThat(ctx.getBean(EventStore.class)).isNotNull();
      assertThat(liveBatchers()).isEqualTo(before + 1);
    }

    long deadline = System.nanoTime() + 10_000_000_000L;
    while (liveBatchers() > before && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertThat(liveBatchers()).isEqualTo(before);
  }

  @Test
  void anExplicitLimitOfAppendsInFlightWarnsOnce() {
    ListAppender<ILoggingEvent> appender = capture();
    try (var ctx =
        ApplicationContext.run(
            properties(
                "streamrune.event-store.append-mode",
                "group-commit",
                "streamrune.event-store.max-concurrent-appends",
                "8"))) {
      assertThat(ctx.getBean(EventStore.class)).isNotNull();
    } finally {
      release(appender);
    }
    assertThat(
            appender.list.stream()
                .filter(
                    e -> e.getFormattedMessage().contains("maxConcurrentAppends does not apply")))
        .hasSize(1);
  }

  @Test
  void anUnsetLimitOfAppendsInFlightWarnsNothing() {
    ListAppender<ILoggingEvent> appender = capture();
    try (var ctx =
        ApplicationContext.run(properties("streamrune.event-store.append-mode", "group-commit"))) {
      assertThat(ctx.getBean(EventStore.class)).isNotNull();
    } finally {
      release(appender);
    }
    assertThat(appender.list)
        .noneMatch(e -> e.getFormattedMessage().contains("maxConcurrentAppends does not apply"));
  }

  private static ListAppender<ILoggingEvent> capture() {
    var appender = new ListAppender<ILoggingEvent>();
    appender.start();
    Logger logger = (Logger) LoggerFactory.getLogger(PostgresEventStore.class);
    logger.setLevel(ch.qos.logback.classic.Level.WARN);
    logger.addAppender(appender);
    return appender;
  }

  private static void release(ListAppender<ILoggingEvent> appender) {
    Logger logger = (Logger) LoggerFactory.getLogger(PostgresEventStore.class);
    logger.detachAppender(appender);
    logger.setLevel(null);
  }
}
