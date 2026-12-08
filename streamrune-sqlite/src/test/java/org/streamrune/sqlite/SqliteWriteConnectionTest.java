package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.test.EventStoreContract;

/**
 * The write connection of a {@link SqliteDatabase}: the handle borrows one connection from the
 * application's pool for its store writes and keeps it until it is closed, so store writes and
 * reads do not compete for the pool's connections. A store writer that queues behind another write
 * holds no connection of the pool, so reads go on; reads that fill the pool do not stop the store
 * writes; a batch's updater can borrow a connection while writers queue; a store write from inside
 * the batch's own updater is refused at once; a broken write connection is replaced; and {@link
 * SqliteDatabase#close()} returns the connection, also while a write is in flight.
 *
 * <p>Every test runs the stores through their own calls. A thread that queues is recognized by its
 * stack: parked in a timed wait inside this module's code, outside the driver.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SqliteWriteConnectionTest {

  private static final ProjectionName BATCH = ProjectionName.of("held_batch");

  record Row(String id, String value) {
    @JsonCreator
    Row(@JsonProperty("id") String id, @JsonProperty("value") String value) {
      this.id = id;
      this.value = value;
    }
  }

  @TempDir Path dir;

  private final ExecutorService threads = Executors.newCachedThreadPool();
  private final List<AutoCloseable> closeables = new ArrayList<>();
  private final CountDownLatch release = new CountDownLatch(1);

  @AfterEach
  void close() throws Exception {
    release.countDown();
    threads.shutdown();
    threads.awaitTermination(60, TimeUnit.SECONDS);
    for (AutoCloseable closeable : closeables.reversed()) {
      closeable.close();
    }
  }

  /**
   * A HikariCP pool of {@code size} connections on {@code file}, with every required setting
   * followed by {@code settings}, whose borrow waits at most {@code connectionTimeoutMillis}; its
   * connections are opened before the test goes on.
   */
  private HikariDataSource pool(Path file, int size, long connectionTimeoutMillis, String settings)
      throws SQLException {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(
        "jdbc:sqlite:file:" + file + "?" + TestDatabases.REQUIRED_SETTINGS + settings);
    config.setMaximumPoolSize(size);
    config.setMinimumIdle(size);
    config.setConnectionTimeout(connectionTimeoutMillis);
    config.setPoolName("write-connection-" + closeables.size());
    HikariDataSource pool = new HikariDataSource(config);
    closeables.add(pool);
    var warm = new ArrayList<Connection>();
    try {
      for (int i = 0; i < size; i++) {
        warm.add(pool.getConnection());
      }
    } finally {
      for (Connection conn : warm) {
        conn.close();
      }
    }
    return pool;
  }

  /** Opens a handle on {@code dataSource} with the event store's and the read models' schemas. */
  private SqliteDatabase database(DataSource dataSource) {
    SqliteDatabase database = SqliteDatabase.open(dataSource);
    closeables.add(database);
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    database.migrate(SqliteSchemaSeries.READ_MODEL);
    return database;
  }

  private static SqliteProjectionRepository repository(SqliteDatabase database) {
    return new SqliteProjectionRepository(
        database,
        SqliteProjectionRepository.createObjectMapper(null, StreamRuneMetrics.NOOP),
        new SqliteReadModelCheckpoints(database));
  }

  private void awaitRelease() {
    try {
      if (!release.await(60, TimeUnit.SECONDS)) {
        throw new IllegalStateException("the open batch was never released");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /**
   * Runs a batch of {@link #BATCH} on a thread of its own: it saves a row, counts {@code began}
   * down, waits for {@link #release}, runs {@code whileOpen} and commits.
   */
  private Future<?> openBatch(
      SqliteProjectionRepository repo, CountDownLatch began, Runnable whileOpen) {
    return threads.submit(
        () ->
            repo.executeAtomically(
                BATCH,
                List.of(),
                GlobalOffset.of(1),
                0L,
                tx -> {
                  tx.save(BATCH, "a", new Row("a", "batch"));
                  began.countDown();
                  awaitRelease();
                  whileOpen.run();
                },
                null));
  }

  /** A thread that runs {@code work}, so that a test can see where it waits. */
  private static final class Writer {
    private final Thread thread;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    Writer(String name, Runnable work) {
      thread =
          Thread.ofPlatform()
              .name(name)
              .daemon()
              .start(
                  () -> {
                    try {
                      work.run();
                    } catch (Throwable t) {
                      failure.set(t);
                    }
                  });
    }

    /**
     * Waits until the thread is parked in a timed wait inside this module's code and outside the
     * driver: queued behind the write that holds the file, or waiting for a connection of the pool.
     */
    void awaitBlocked() throws InterruptedException {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!blocked()) {
        assertThat(thread.isAlive()).as("%s ended before it blocked", thread.getName()).isTrue();
        assertThat(System.nanoTime())
            .as("%s blocked in time", thread.getName())
            .isLessThan(deadline);
        Thread.sleep(5);
      }
    }

    private boolean blocked() {
      StackTraceElement[] stack = thread.getStackTrace();
      boolean inStores =
          Arrays.stream(stack)
              .anyMatch(frame -> frame.getClassName().startsWith("org.streamrune.sqlite.Sqlite"));
      boolean inDriver =
          Arrays.stream(stack).anyMatch(frame -> frame.getClassName().startsWith("org.sqlite."));
      return inStores && !inDriver && thread.getState() == Thread.State.TIMED_WAITING;
    }

    void join() throws InterruptedException {
      thread.join(TimeUnit.SECONDS.toMillis(60));
      assertThat(thread.isAlive()).as("%s ended", thread.getName()).isFalse();
    }
  }

  // ---- reads are not starved by queued store writers ----

  /**
   * A batch holds the file's write lock while more store writers than the pool has connections
   * queue behind it. A queued writer holds no connection of the pool, so reads still find one and
   * complete while the batch is open, and every write commits once it ends. Were each queued writer
   * to hold a connection while it waits, they would take the whole pool, and every read would wait
   * for the pool's connectionTimeout and fail.
   */
  @Test
  void readsCompleteWhileStoreWritersQueueBehindALongWrite() throws Exception {
    HikariDataSource pool = pool(dir.resolve("reads.db"), 3, 2_000, "&busy_timeout=60000");
    SqliteDatabase database = database(pool);
    SqliteProjectionRepository repo = repository(database);
    repo.prepareReadModel(BATCH);
    SqliteOffsetStore offsets = new SqliteOffsetStore(database);
    var began = new CountDownLatch(1);
    Future<?> batch = openBatch(repo, began, () -> {});
    assertThat(began.await(30, TimeUnit.SECONDS)).as("the batch is open").isTrue();

    var writers = new ArrayList<Writer>();
    for (int i = 0; i < 4; i++) {
      ProjectionName name = ProjectionName.of("queued_" + i);
      var writer = new Writer(name.value(), () -> offsets.saveOffset(name, GlobalOffset.of(7)));
      writer.awaitBlocked();
      writers.add(writer);
    }

    for (int i = 0; i < 5; i++) {
      assertThat(offsets.getLastOffset(ProjectionName.of("queued_0")))
          .as("a read while the batch is open and the writers queue")
          .isEqualTo(GlobalOffset.initial());
    }

    release.countDown();
    batch.get(60, TimeUnit.SECONDS);
    for (Writer writer : writers) {
      writer.join();
      assertThat(writer.failure.get()).as(writer.thread.getName()).isNull();
    }
    for (int i = 0; i < 4; i++) {
      assertThat(offsets.getLastOffset(ProjectionName.of("queued_" + i)))
          .isEqualTo(GlobalOffset.of(7));
    }
  }

  // ---- store writes are not starved by reads ----

  /**
   * Reads hold every connection the pool has left. Store writes still complete, one after the
   * other, because none of them borrows from the pool: the handle's write connection, borrowed by
   * the first write, serves them all.
   */
  @Test
  void storeWritesCompleteWhileReadsFillThePool() throws Exception {
    HikariDataSource pool = pool(dir.resolve("writes.db"), 3, 2_000, "");
    SqliteDatabase database = database(pool);
    SqliteOffsetStore offsets = new SqliteOffsetStore(database);
    ProjectionName name = ProjectionName.of("written");
    offsets.saveOffset(name, GlobalOffset.of(1));

    var readers = new ArrayList<Connection>();
    try {
      int idle = pool.getHikariPoolMXBean().getIdleConnections();
      for (int i = 0; i < idle; i++) {
        readers.add(pool.getConnection());
      }
      assertThat(pool.getHikariPoolMXBean().getIdleConnections())
          .as("reads hold every connection the pool has left")
          .isZero();

      for (long offset = 2; offset <= 21; offset++) {
        offsets.saveOffset(name, GlobalOffset.of(offset));
      }
    } finally {
      for (Connection reader : readers) {
        reader.close();
      }
    }
    assertThat(offsets.getLastOffset(name)).isEqualTo(GlobalOffset.of(21));
  }

  // ---- a batch's updater borrows while writers queue ----

  /**
   * More writers than the pool has connections queue behind a batch whose updater then reads
   * through another store, on a connection of the pool. The writers queue without a connection, so
   * the updater's borrow finds one at once and every write commits, the batch's first. Were each
   * writer to hold a connection while it waits, the updater's borrow would wait for the pool's
   * connectionTimeout and fail the batch.
   */
  @Test
  void aBatchsUpdaterBorrowsAConnectionWhileWritersQueue() throws Exception {
    HikariDataSource pool = pool(dir.resolve("updater.db"), 2, 3_000, "&busy_timeout=60000");
    SqliteDatabase database = database(pool);
    SqliteProjectionRepository repo = repository(database);
    repo.prepareReadModel(BATCH);
    SqliteOffsetStore offsets = new SqliteOffsetStore(database);
    var readInsideTheBatch = new AtomicReference<GlobalOffset>();
    var began = new CountDownLatch(1);
    Future<?> batch =
        openBatch(
            repo,
            began,
            () -> readInsideTheBatch.set(offsets.getLastOffset(ProjectionName.of("w1"))));
    assertThat(began.await(30, TimeUnit.SECONDS)).as("the batch is open").isTrue();

    var writers = new ArrayList<Writer>();
    for (String id : List.of("w1", "w2", "w3")) {
      ProjectionName name = ProjectionName.of(id);
      var writer = new Writer(id, () -> offsets.saveOffset(name, GlobalOffset.of(3)));
      writer.awaitBlocked();
      writers.add(writer);
    }

    release.countDown();
    batch.get(60, TimeUnit.SECONDS);
    assertThat(readInsideTheBatch.get())
        .as("the updater's read ran before the queued writes")
        .isEqualTo(GlobalOffset.initial());
    for (Writer writer : writers) {
      writer.join();
      assertThat(writer.failure.get()).as(writer.thread.getName()).isNull();
    }
    assertThat(repo.findById(BATCH, "a", Row.class)).contains(new Row("a", "batch"));
  }

  // ---- a store write from inside the batch's own updater ----

  /**
   * A store write made from inside a batch's updater, on the batch's own file, without joining the
   * batch, cannot run before the batch ends: it is refused at once, with the failure that names the
   * thread's own batch, instead of waiting busy_timeout for a lock its own thread holds. The batch
   * still commits.
   */
  @Test
  void aStoreWriteFromInsideTheBatchsOwnUpdaterIsRefusedAtOnce() throws Exception {
    int busyTimeoutMillis = 20_000;
    SqliteDatabase database =
        database(
            TestDatabases.dataSource(
                dir.resolve("reentry.db"), "busy_timeout=" + busyTimeoutMillis));
    SqliteProjectionRepository repo = repository(database);
    repo.prepareReadModel(BATCH);
    SqliteOffsetStore offsets = new SqliteOffsetStore(database);
    var refusal = new AtomicReference<Throwable>();
    var waitedMillis = new AtomicReference<Long>();
    release.countDown();

    Future<?> batch =
        openBatch(
            repo,
            new CountDownLatch(1),
            () -> {
              long start = System.nanoTime();
              try {
                offsets.saveOffset(ProjectionName.of("inside"), GlobalOffset.of(1));
              } catch (RuntimeException e) {
                refusal.set(e);
              }
              waitedMillis.set((System.nanoTime() - start) / 1_000_000);
            });
    batch.get(60, TimeUnit.SECONDS);

    assertThat(refusal.get())
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessage(SqliteEventStore.ownBatchMessage("offset save of projection inside"))
        .hasNoCause()
        .satisfies(
            e ->
                assertThat(e.getSuppressed())
                    .singleElement()
                    .satisfies(
                        driver ->
                            assertThat(SqliteTransactions.isHeldByOwnBatch(driver)).isTrue()));
    assertThat(waitedMillis.get())
        .as("refused without waiting for busy_timeout")
        .isLessThan(busyTimeoutMillis / 4L);
    assertThat(offsets.getLastOffset(ProjectionName.of("inside")))
        .isEqualTo(GlobalOffset.initial());
    assertThat(repo.findById(BATCH, "a", Row.class)).contains(new Row("a", "batch"));
  }

  // ---- a repository kept past its batch ----

  /**
   * The repository handed to an updater is valid only while the updater runs: an after-commit
   * action that writes through it is refused and writes nothing, since the batch's connection is
   * the handle's write connection and serves other writes once the batch ended. The batch stays
   * committed.
   */
  @Test
  void aRepositoryKeptPastItsBatchIsRefusedInAnAfterCommitAction() throws Exception {
    SqliteDatabase database = database(TestDatabases.dataSource(dir.resolve("kept.db")));
    SqliteProjectionRepository repo = repository(database);
    repo.prepareReadModel(BATCH);
    var refusal = new AtomicReference<Throwable>();

    repo.executeAtomically(
        BATCH,
        List.of(),
        GlobalOffset.of(1),
        0L,
        tx -> {
          tx.save(BATCH, "in-batch", new Row("in-batch", "batch"));
          tx.afterCommit(
              () -> {
                try {
                  tx.save(BATCH, "after-commit", new Row("after-commit", "late"));
                } catch (RuntimeException e) {
                  refusal.set(e);
                }
              });
        },
        null);

    assertThat(refusal.get())
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessageContaining("has ended");
    assertThat(repo.findById(BATCH, "after-commit", Row.class)).isEmpty();
    assertThat(repo.findById(BATCH, "in-batch", Row.class)).isPresent();
  }

  /**
   * A repository kept past its batch and used while another store write holds the write connection
   * is refused: it would otherwise run inside that other transaction, on the same connection, and
   * commit or roll back with it.
   */
  @Test
  void aRepositoryKeptPastItsBatchIsRefusedWhileAnotherWriteRuns() throws Exception {
    SqliteDatabase database = database(TestDatabases.dataSource(dir.resolve("kept-late.db")));
    SqliteProjectionRepository repo = repository(database);
    repo.prepareReadModel(BATCH);
    var kept = new AtomicReference<org.streamrune.core.projection.ProjectionRepository>();
    repo.executeAtomically(
        BATCH,
        List.of(),
        GlobalOffset.of(1),
        0L,
        tx -> {
          tx.save(BATCH, "in-batch", new Row("in-batch", "batch"));
          kept.set(tx);
        },
        null);
    var began = new CountDownLatch(1);
    Future<?> other =
        threads.submit(
            () ->
                database
                    .writer()
                    .inTransaction(
                        org.slf4j.LoggerFactory.getLogger(SqliteWriteConnectionTest.class),
                        "unrelated write",
                        c -> {
                          began.countDown();
                          awaitRelease();
                          throw new SQLException("the unrelated write fails and rolls back");
                        }));
    assertThat(began.await(30, TimeUnit.SECONDS)).isTrue();

    assertThatThrownBy(() -> kept.get().save(BATCH, "late", new Row("late", "late")))
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessageContaining("has ended");

    release.countDown();
    assertThatThrownBy(() -> other.get(30, TimeUnit.SECONDS))
        .hasRootCauseMessage("the unrelated write fails and rolls back");
    assertThat(repo.findById(BATCH, "late", Row.class)).isEmpty();
    assertThat(repo.findById(BATCH, "in-batch", Row.class)).isPresent();
  }

  /**
   * The repository handed to an updater refuses a call from a thread the updater started: such a
   * call could pass its checks while the batch runs and reach the write connection after the batch
   * ended and released the write mutex. Nothing is written through it; the batch commits.
   */
  @Test
  void aRepositoryHandedToAnUpdaterRefusesAnotherThread() throws Exception {
    SqliteDatabase database = database(TestDatabases.dataSource(dir.resolve("other-thread.db")));
    SqliteProjectionRepository repo = repository(database);
    repo.prepareReadModel(BATCH);
    var refusal = new AtomicReference<Throwable>();

    repo.executeAtomically(
        BATCH,
        List.of(),
        GlobalOffset.of(1),
        0L,
        tx -> {
          tx.save(BATCH, "in-batch", new Row("in-batch", "batch"));
          try {
            threads
                .submit(() -> tx.save(BATCH, "forked", new Row("forked", "other thread")))
                .get(30, TimeUnit.SECONDS);
          } catch (java.util.concurrent.ExecutionException e) {
            refusal.set(e.getCause());
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        },
        null);

    assertThat(refusal.get())
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessageContaining("on the updater's own thread only");
    assertThat(repo.findById(BATCH, "forked", Row.class)).isEmpty();
    assertThat(repo.findById(BATCH, "in-batch", Row.class)).isPresent();
  }

  // ---- a broken write connection ----

  /**
   * A write whose connection breaks (its physical connection closes before a statement, so the
   * statement and the rollback fail) fails, and the next write runs on a new connection: the handle
   * returned the broken one and borrowed again.
   */
  @Test
  void aBrokenWriteConnectionIsReplacedOnTheNextWrite() throws Exception {
    var recorder = new RecordingDataSource(TestDatabases.dataSource(dir.resolve("broken.db")));
    SqliteDatabase database = database(recorder);
    SqliteOffsetStore offsets = new SqliteOffsetStore(database);
    ProjectionName name = ProjectionName.of("broken");
    offsets.saveOffset(name, GlobalOffset.of(1));
    recorder.beforePrepare("INSERT INTO subscription_checkpoint", Connection::close);
    int openedBefore = recorder.connectionsOpened();

    assertThatThrownBy(() -> offsets.saveOffset(name, GlobalOffset.of(2)))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to save offset for projection: broken");
    offsets.saveOffset(name, GlobalOffset.of(3));

    assertThat(recorder.connectionsOpened())
        .as("the next write borrowed a new connection")
        .isEqualTo(openedBefore + 1);
    assertThat(recorder.openConnections())
        .as("the broken connection went back; the handle holds its replacement")
        .isEqualTo(1);
    assertThat(offsets.getLastOffset(name)).isEqualTo(GlobalOffset.of(3));
  }

  // ---- close ----

  /**
   * The handle holds one connection of the pool for its writes, from its first store write until it
   * is closed; {@link SqliteDatabase#close()} returns it, and the pool is back to its full size.
   */
  @Test
  void theHandleHoldsOneConnectionUntilItIsClosed() throws Exception {
    HikariDataSource pool = pool(dir.resolve("close.db"), 3, 2_000, "");
    SqliteDatabase database = database(pool);
    SqliteOffsetStore offsets = new SqliteOffsetStore(database);
    offsets.saveOffset(ProjectionName.of("p"), GlobalOffset.of(1));
    offsets.saveOffset(ProjectionName.of("p"), GlobalOffset.of(2));

    assertThat(pool.getHikariPoolMXBean().getActiveConnections())
        .as("the write connection, held between writes")
        .isEqualTo(1);

    database.close();

    assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isZero();
    assertThat(pool.getHikariPoolMXBean().getIdleConnections()).isEqualTo(3);
  }

  /**
   * {@link SqliteDatabase#close()} called while a batch is in flight returns within busy_timeout
   * and leaves the batch alone: the batch commits, and its connection goes back to the pool when it
   * ends. A store built on the handle still writes after the close, on a connection it returns.
   */
  @Test
  void aCloseDuringAWriteIsBoundedAndTheConnectionReturnsWhenTheWriteEnds() throws Exception {
    HikariDataSource pool = pool(dir.resolve("close-in-flight.db"), 3, 2_000, "&busy_timeout=500");
    SqliteDatabase database = database(pool);
    SqliteProjectionRepository repo = repository(database);
    repo.prepareReadModel(BATCH);
    SqliteOffsetStore offsets = new SqliteOffsetStore(database);
    var began = new CountDownLatch(1);
    Future<?> batch = openBatch(repo, began, () -> {});
    assertThat(began.await(30, TimeUnit.SECONDS)).as("the batch is open").isTrue();

    threads.submit(database::close).get(30, TimeUnit.SECONDS);
    assertThat(batch.isDone()).as("the close did not end the batch").isFalse();

    release.countDown();
    batch.get(60, TimeUnit.SECONDS);
    assertThat(pool.getHikariPoolMXBean().getActiveConnections())
        .as("the batch's write returned the connection of the closed handle")
        .isZero();

    offsets.saveOffset(ProjectionName.of("after"), GlobalOffset.of(4));
    assertThat(offsets.getLastOffset(ProjectionName.of("after"))).isEqualTo(GlobalOffset.of(4));
    assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isZero();
    assertThat(repo.findById(BATCH, "a", Row.class)).contains(new Row("a", "batch"));
  }
}
