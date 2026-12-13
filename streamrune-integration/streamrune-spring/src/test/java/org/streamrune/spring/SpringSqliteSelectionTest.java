package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Answers;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.streamrune.core.EventStore;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.StreamRuneBackend;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.CryptoBackend;
import org.streamrune.integration.ReadModelStores;
import org.streamrune.integration.tck.SqliteDataSources;
import org.streamrune.integration.tck.SqliteTestDatabases;
import org.streamrune.postgres.PostgresBackend;
import org.streamrune.sqlite.SqliteDatabase;

/**
 * {@code streamrune.backend=sqlite} in the Spring integration: the SQLite backend is selected and
 * verified against the {@code DataSource}, leadership defaults to off, and the fail-fast checks of
 * the spec refuse what SQLite cannot honour.
 */
@ExtendWith(OutputCaptureExtension.class)
class SpringSqliteSelectionTest {

  @TempDir Path dir;

  private ApplicationContextRunner runner(DataSource dataSource) {
    return new ApplicationContextRunner()
        .withPropertyValues(SpringTestMocks.NO_SNAPSHOTS, "streamrune.backend=sqlite")
        .withConfiguration(
            AutoConfigurations.of(
                StreamRuneAutoConfiguration.class,
                CryptoPropertiesConfiguration.class,
                PostgresCryptoEngineConfiguration.class,
                SqliteCryptoEngineConfiguration.class))
        .withBean(DataSource.class, () -> dataSource);
  }

  private ApplicationContextRunner sqlite() {
    return runner(SqliteDataSources.file(dir.resolve("app.db")));
  }

  @Test
  void aPostgresDataSourceIsRefusedNamingBothTheBackendAndTheDatabase() throws Exception {
    DataSource postgres = mock(DataSource.class);
    Connection connection = mock(Connection.class);
    DatabaseMetaData meta = mock(DatabaseMetaData.class);
    when(postgres.getConnection()).thenReturn(connection);
    when(connection.getMetaData()).thenReturn(meta);
    when(meta.getDatabaseProductName()).thenReturn("PostgreSQL");
    when(meta.getDatabaseProductVersion()).thenReturn("17.2");

    runner(postgres)
        .run(
            ctx ->
                assertThat(rootCause(ctx.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("streamrune.backend=sqlite")
                    .hasMessageContaining("needs a SQLite database")
                    .hasMessageContaining("PostgreSQL 17.2"));
  }

  @Test
  void aWrongSqliteSetupFailsTheStart() {
    runner(SqliteDataSources.wrongSetup(dir.resolve("app.db")))
        .run(
            ctx ->
                assertThat(rootCause(ctx.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("journal_mode"));
  }

  @Test
  void anotherProcessHoldingTheFileFailsTheStart() throws Exception {
    try (var _ = SqliteGuardHolder.hold(dir.resolve("app.db"))) {
      sqlite()
          .run(
              ctx ->
                  assertThat(rootCause(ctx.getStartupFailure()).getMessage())
                      .contains("another process")
                      .contains("app.db"));
    }
  }

  @Test
  void aSqliteDataSourceWithDefaultsRunsOnTheSqliteBackendWithoutLeadership() {
    sqlite()
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              assertThat(ctx.getBean(StreamRuneBackend.class).name()).isEqualTo("sqlite");
              assertThat(ctx.getBean(BackendStores.class).backendName()).isEqualTo("sqlite");
              assertThat(ctx.getBean(ReadModelStores.class).defaultStoreName()).isEqualTo("sqlite");
              assertThat(ctx).doesNotHaveBean("streamRuneSubscriptionLeadership");
              assertThat(LeadershipBeans.resolve(ctx.getBeanProvider(SubscriptionLeadership.class)))
                  .isSameAs(SubscriptionLeadership.NOOP);
              assertThat(ctx.getBean(EventStore.class).getClass().getName())
                  .isEqualTo("org.streamrune.sqlite.SqliteEventStore");
              assertThat(StreamRuneStartupLogger.eventStoreType(ctx)).isEqualTo("sqlite");
            });
  }

  /** A HikariCP pool on {@code app.db} that has not started: it connects on its first borrow. */
  private HikariDataSource pool(int maximum) {
    HikariDataSource pool = new HikariDataSource();
    pool.setJdbcUrl(SqliteTestDatabases.url(dir.resolve("app.db")));
    pool.setMaximumPoolSize(maximum);
    return pool;
  }

  @Test
  void aPoolOfOneConnectionIsRefusedBeforeTheBundleBorrowsOne() {
    try (HikariDataSource pool = pool(1)) {
      runner(pool)
          .run(
              ctx -> {
                assertThat(rootCause(ctx.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("needs a connection pool of at least 2 connections")
                    .hasMessageContaining("the pool's maximum is 1")
                    .hasMessageContaining(
                        "Raise the pool's maximum size to at least 2"
                            + " (spring.datasource.hikari.maximum-pool-size for the default"
                            + " datasource)")
                    .hasMessageContaining("docs/guide/sqlite.md#pool-size");
                // The pool is created by its first getConnection() and stays set after a close, so
                // this
                // holds whoever closes the pool after the refusal.
                assertThat(pool.getHikariPoolMXBean()).as("the pool connected").isNull();
              });
    }
  }

  @Test
  void aPoolOfTwoConnectionsStarts(CapturedOutput output) {
    try (HikariDataSource pool = pool(2)) {
      runner(pool)
          .run(
              ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx.getBean(BackendStores.class).backendName()).isEqualTo("sqlite");
              });
    }
    assertThat(output.getAll()).doesNotContain("cannot be read, so it is not checked");
  }

  @Test
  void aPoolOfOneConnectionIsRefusedWithTheSqliteKeyStoreEngineToo() {
    try (HikariDataSource pool = pool(1)) {
      runner(pool)
          .withPropertyValues("streamrune.crypto.sqlite.enabled=true")
          .run(
              ctx ->
                  assertThat(rootCause(ctx.getStartupFailure()))
                      .isInstanceOf(IllegalStateException.class)
                      .hasMessageContaining("needs a connection pool of at least 2 connections")
                      .hasMessageContaining("the pool's maximum is 1"));
    }
    // The engine checked the database on a connection it returned; the refused start left the
    // instance guard free, so the file opens again.
    try (SqliteDatabase database =
        SqliteDatabase.open(SqliteDataSources.file(dir.resolve("app.db")))) {
      assertThat(database).isNotNull();
    }
  }

  @Test
  void aPoolOfOneConnectionIsNotCheckedOnPostgres() {
    var beans = new DefaultListableBeanFactory();
    try (HikariDataSource pool = pool(1);
        BackendStores stores =
            new StreamRuneAutoConfiguration()
                .streamRuneBackendStores(
                    new PostgresBackend(),
                    pool,
                    mock(StreamRuneProperties.class, Answers.RETURNS_DEEP_STUBS),
                    beans.getBeanProvider(CryptoEngine.class),
                    beans.getBeanProvider(org.streamrune.core.StreamRuneMetrics.class),
                    beans.getBeanProvider(StreamRuneTracing.class))) {
      assertThat(stores.backendName()).isEqualTo("postgres");
      assertThat(pool.getHikariPoolMXBean()).as("the pool connected").isNull();
    }
  }

  @Test
  void aDataSourceWhosePoolSizeCannotBeReadStartsAndLogsOnce(CapturedOutput output) {
    sqlite().run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(occurrences(output.getAll(), "cannot be read, so it is not checked")).isEqualTo(1);
    assertThat(output.getAll())
        .contains("the maximum size of the connection pool (org.sqlite.SQLiteDataSource)");
  }

  @Test
  void anExplicitSingleActiveConsumerIsRefused() {
    sqlite()
        .withPropertyValues("streamrune.subscription.single-active-consumer.enabled=true")
        .run(
            ctx ->
                assertThat(rootCause(ctx.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(
                        "SQLite is single-instance; set"
                            + " streamrune.subscription.single-active-consumer.enabled=false"));
  }

  @Test
  void anExplicitlyDisabledSingleActiveConsumerStarts() {
    sqlite()
        .withPropertyValues("streamrune.subscription.single-active-consumer.enabled=false")
        .run(ctx -> assertThat(ctx).hasNotFailed());
  }

  @Test
  void thePostgresKeyStoreEngineIsRefusedOnSqlite() {
    sqlite()
        .withPropertyValues("streamrune.crypto.postgres.enabled=true")
        .run(
            ctx ->
                assertThat(rootCause(ctx.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageStartingWith(
                        "streamrune.crypto.postgres.enabled=true enables the PostgreSQL key-store"
                            + " engine, but streamrune.backend=sqlite"));
  }

  @Test
  void theSqliteKeyStoreEngineIsRefusedOnPostgres() {
    sqlite()
        .withPropertyValues("streamrune.backend=postgres", "streamrune.crypto.sqlite.enabled=true")
        .run(
            ctx ->
                assertThat(rootCause(ctx.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageStartingWith(
                        "streamrune.crypto.sqlite.enabled=true enables the SQLite key-store"
                            + " engine, but streamrune.backend=postgres"));
  }

  @Test
  void theSqliteKeyStoreEngineRunsOnSqlite() {
    sqlite()
        .withPropertyValues("streamrune.crypto.sqlite.enabled=true")
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              assertThat(ctx.getBean(CryptoBackend.class).name()).isEqualTo("sqlite");
              assertThat(ctx.getBean(CryptoEngine.class)).isInstanceOf(CachedCryptoEngine.class);
              assertThat(ctx).hasBean("sqliteCryptoEngine");
            });
  }

  @Test
  void aConfiguredStatementTimeoutStartsAndWarnsOnce(CapturedOutput output) {
    sqlite()
        .withPropertyValues("streamrune.event-store.statement-timeout=5s")
        .run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(occurrences(output.getAll(), "ignored on SQLite")).isEqualTo(1);
    assertThat(output.getAll())
        .contains("streamrune.event-store.statement-timeout=5s is ignored on SQLite");
  }

  @Test
  void aConfiguredMaxConcurrentAppendsStartsAndWarnsOnce(CapturedOutput output) {
    sqlite()
        .withPropertyValues("streamrune.event-store.max-concurrent-appends=8")
        .run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(occurrences(output.getAll(), "ignored on SQLite")).isEqualTo(1);
    assertThat(output.getAll())
        .contains("streamrune.event-store.max-concurrent-appends=8 is ignored on SQLite");
  }

  @Test
  void anExplicitDefaultMaxConcurrentAppendsStillWarnsOnce(CapturedOutput output) {
    sqlite()
        .withPropertyValues("streamrune.event-store.max-concurrent-appends=4")
        .run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(occurrences(output.getAll(), "ignored on SQLite")).isEqualTo(1);
    assertThat(output.getAll())
        .contains("streamrune.event-store.max-concurrent-appends=4 is ignored on SQLite");
  }

  @Test
  void groupCommitFailsTheBootNamingThePropertyAndWhy() {
    sqlite()
        .withPropertyValues("streamrune.event-store.append-mode=group-commit")
        .run(
            ctx ->
                assertThat(ctx.getStartupFailure())
                    .isNotNull()
                    .hasStackTraceContaining(
                        "streamrune.event-store.append-mode: SQLite has one writer; group commit"
                            + " needs a PostgreSQL event store"));
  }

  @Test
  void singleFlightStartsSilentlyOnSqlite(CapturedOutput output) {
    sqlite()
        .withPropertyValues("streamrune.event-store.append-mode=single-flight")
        .run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(output.getAll()).doesNotContain("append-mode");
  }

  @Test
  void anUnsetMaxConcurrentAppendsWarnsNothing(CapturedOutput output) {
    sqlite().run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(output.getAll()).doesNotContain("max-concurrent-appends");
  }

  @Test
  void anUnsetStatementTimeoutWarnsNothing(CapturedOutput output) {
    sqlite().run(ctx -> assertThat(ctx).hasNotFailed());

    assertThat(output.getAll()).doesNotContain("ignored on SQLite");
  }

  /**
   * The bundle is closed only after every bean that uses one of its stores was destroyed: a SQLite
   * store keeps writing the file after its bundle released the instance guard.
   */
  @Test
  void theBundleClosesAfterEveryUserOfItsStores() {
    ShutdownLog shutdown = new ShutdownLog();
    runner(SqliteDataSources.counting(dir.resolve("app.db"), shutdown.openConnections))
        .withBean("shutdownLog", ShutdownLog.class, () -> shutdown)
        .withBean(
            "recordBundleClose", BeanPostProcessor.class, () -> new RecordBundleClose(shutdown))
        .withBean(SagaStoreReader.class)
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              ctx.getBean(SagaStoreReader.class);
            });

    // The retention sweepers sweep right after start: their close() waits for that sweep, so no
    // connection is out once the bundle returned its write connection and released the guard.
    assertThat(shutdown.events)
        .containsExactly(
            "reader",
            "bundle closing with at most its own connection out: true",
            "bundle closed with 0 connections out");
  }

  /** What was shut down, in order. */
  static final class ShutdownLog {
    final List<String> events = new CopyOnWriteArrayList<>();
    final java.util.concurrent.atomic.AtomicInteger openConnections =
        new java.util.concurrent.atomic.AtomicInteger();
  }

  /** An application bean that injects a framework store and records its own destruction. */
  static final class SagaStoreReader implements DisposableBean {
    private final SagaStore store;
    private final ShutdownLog shutdown;

    SagaStoreReader(SagaStore store, ShutdownLog shutdown) {
      this.store = store;
      this.shutdown = shutdown;
    }

    @Override
    public void destroy() {
      assertThat(store).isNotNull();
      shutdown.events.add("reader");
    }
  }

  /** Wraps the backend so the bundle it opens records its close. */
  static final class RecordBundleClose implements BeanPostProcessor {
    private final ShutdownLog shutdown;

    RecordBundleClose(ShutdownLog shutdown) {
      this.shutdown = shutdown;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
      if (!"streamRuneBackend".equals(beanName)) {
        return bean;
      }
      StreamRuneBackend real = (StreamRuneBackend) bean;
      return new StreamRuneBackend() {
        @Override
        public String name() {
          return real.name();
        }

        @Override
        public void verify(DataSource dataSource) {
          real.verify(dataSource);
        }

        @Override
        public BackendStores open(BackendContext context) {
          BackendStores stores = spy(real.open(context));
          doAnswer(
                  invocation -> {
                    // Before the close at most the bundle's own write connection is out; its close
                    // returns that one, so none is out afterwards.
                    shutdown.events.add(
                        "bundle closing with at most its own connection out: "
                            + (shutdown.openConnections.get() <= 1));
                    Object closed = invocation.callRealMethod();
                    shutdown.events.add(
                        "bundle closed with "
                            + shutdown.openConnections.get()
                            + " connections out");
                    return closed;
                  })
              .when(stores)
              .close();
          return stores;
        }
      };
    }
  }

  private static Throwable rootCause(Throwable failure) {
    assertThat(failure).as("the start fails").isNotNull();
    Throwable root = failure;
    while (root.getCause() != null) {
      root = root.getCause();
    }
    return root;
  }

  private static int occurrences(String text, String part) {
    int count = 0;
    for (int at = text.indexOf(part); at >= 0; at = text.indexOf(part, at + part.length())) {
      count++;
    }
    return count;
  }
}
