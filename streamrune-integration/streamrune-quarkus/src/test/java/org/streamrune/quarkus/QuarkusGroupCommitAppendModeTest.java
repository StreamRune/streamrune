package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;
import org.eclipse.microprofile.config.Config;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The group-commit append mode in a real Arc container on a real PostgreSQL database: the event
 * store commits through its batcher thread, logs one WARN for an explicit limit of appends in
 * flight, and stops the thread when the container shuts down.
 */
@Testcontainers
class QuarkusGroupCommitAppendModeTest {

  private static final String BATCHER = "streamrune-append-batcher-";

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("streamrune_group_commit");

  /** The DataSource, the properties and the configuration every boot below takes. */
  @ApplicationScoped
  public static class Infrastructure {

    static volatile DataSource dataSource;
    static volatile Map<String, String> values = Map.of();

    @Produces
    @Singleton
    public DataSource dataSource() {
      return dataSource;
    }

    @Produces
    @Singleton
    public StreamRuneQuarkusProperties properties() {
      return TestProperties.of(values);
    }

    @Produces
    @Singleton
    public Config config() {
      return TestProperties.config(values);
    }
  }

  private java.util.logging.Handler handler;

  @AfterEach
  void reset() {
    Infrastructure.values = Map.of();
    if (handler != null) {
      java.util.logging.Logger.getLogger("org.streamrune.postgres.PostgresEventStore")
          .removeHandler(handler);
    }
  }

  private static void use(Map<String, String> values) {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    Infrastructure.dataSource = dataSource;
    Infrastructure.values = values;
  }

  private static RealArcTestContainer boot() throws Exception {
    return RealArcTestContainer.boot(List.of(StreamRuneProducers.class, Infrastructure.class));
  }

  private static long liveBatchers() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().startsWith(BATCHER) && t.isAlive())
        .count();
  }

  private List<String> captureStoreLog() {
    List<String> captured = new CopyOnWriteArrayList<>();
    var logger = java.util.logging.Logger.getLogger("org.streamrune.postgres.PostgresEventStore");
    handler =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord record) {
            captured.add(record.getMessage());
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    logger.addHandler(handler);
    logger.setLevel(java.util.logging.Level.ALL);
    return captured;
  }

  @Test
  void theBatcherRunsWhileTheContainerRunsAndStopsWhenItShutsDown() throws Exception {
    use(Map.of("streamrune.event-store.append-mode", "group-commit"));
    long before = liveBatchers();
    try (var arc = boot()) {
      assertThat(arc.container().instance(EventStore.class).get()).isNotNull();
      assertThat(liveBatchers()).isEqualTo(before + 1);
    }

    long deadline = System.nanoTime() + 10_000_000_000L;
    while (liveBatchers() > before && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertThat(liveBatchers()).isEqualTo(before);
  }

  @Test
  void anExplicitLimitOfAppendsInFlightWarnsOnce() throws Exception {
    use(
        Map.of(
            "streamrune.event-store.append-mode",
            "group-commit",
            "streamrune.event-store.max-concurrent-appends",
            "8"));
    List<String> logged = captureStoreLog();
    try (var arc = boot()) {
      assertThat(arc.container().instance(EventStore.class).get()).isNotNull();
    }
    assertThat(logged.stream().filter(m -> m.contains("maxConcurrentAppends does not apply")))
        .hasSize(1);
  }

  @Test
  void anUnsetLimitOfAppendsInFlightWarnsNothing() throws Exception {
    use(Map.of("streamrune.event-store.append-mode", "group-commit"));
    List<String> logged = captureStoreLog();
    try (var arc = boot()) {
      assertThat(arc.container().instance(EventStore.class).get()).isNotNull();
    }
    assertThat(logged).noneMatch(m -> m.contains("maxConcurrentAppends does not apply"));
  }
}
