package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sqlite.SQLiteConnection;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.EventStoreContract.ContractState;

/**
 * The write mutex and the write connection of {@link SqliteWriter}: writers of one database file
 * queue for the mutex in Java, first come first served, instead of waiting for SQLite's write lock
 * inside the driver; the wait is bounded by the handle's {@code busy_timeout} and fails as SQLite's
 * own refusal does; the holder's own thread is refused at once; the mutex is released on every exit
 * and the write connection kept only when it is usable and has no transaction open; and close
 * returns the connection, at once or when the write in flight ends.
 *
 * <p>Where a thread waits is read from its stack: a writer queued on the mutex is in {@code
 * awaitMutex} with no frame of the driver.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SqliteWriteMutexTest {

  private static final Logger log = LoggerFactory.getLogger(SqliteWriteMutexTest.class);

  /** The busy_timeout of the handle that is meant to give up. */
  static final int IMPATIENT_MILLIS = 300;

  /**
   * The most a call that must not wait may take: an order of magnitude over the impatient handle's
   * busy_timeout, so a slow machine does not fail it, and still far below the time a call blocked
   * on a held lock or mutex would take.
   */
  static final int PROMPT_MILLIS = 10 * IMPATIENT_MILLIS;

  /** What the mutex's own timeout says, where SQLite's says "database is locked". */
  static final String MUTEX_TIMEOUT = "another write transaction of this process";

  @TempDir Path dir;

  private Path file;
  private SqliteDatabase patient;
  private SqliteDatabase impatient;
  private final ExecutorService threads = Executors.newCachedThreadPool();
  private final List<AutoCloseable> closeables = new ArrayList<>();

  @BeforeEach
  void open() throws SQLException {
    file = dir.resolve("mutex.db");
    execute(
        TestDatabases.dataSource(file),
        "CREATE TABLE side (id TEXT NOT NULL PRIMARY KEY)",
        "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
        "CREATE TABLE child (parent INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)");
    patient = handle(TestDatabases.dataSource(file));
    impatient = handle(TestDatabases.dataSource(file, "busy_timeout=" + IMPATIENT_MILLIS));
  }

  @AfterEach
  void close() throws Exception {
    threads.shutdownNow();
    for (AutoCloseable closeable : closeables.reversed()) {
      closeable.close();
    }
  }

  private SqliteDatabase handle(DataSource dataSource) {
    SqliteDatabase database = SqliteDatabase.open(dataSource);
    closeables.add(database);
    return database;
  }

  private static void execute(DataSource dataSource, String... statements) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        Statement st = conn.createStatement()) {
      for (String sql : statements) {
        st.execute(sql);
      }
    }
  }

  private static void insert(Connection conn, String id) throws SQLException {
    try (Statement st = conn.createStatement()) {
      st.execute("INSERT INTO side (id) VALUES ('" + id + "')");
    }
  }

  private List<String> rows() throws SQLException {
    var ids = new ArrayList<String>();
    try (Connection conn = patient.dataSource().getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("SELECT id FROM side ORDER BY id")) {
      while (rs.next()) {
        ids.add(rs.getString(1));
      }
    }
    return ids;
  }

  private static void awaitQuietly(CountDownLatch latch) {
    try {
      latch.await(60, TimeUnit.SECONDS);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
  }

  /** One store write of {@code id} through {@code database}, as every store runs its writes. */
  private static void write(SqliteDatabase database, String id) {
    database
        .writer()
        .write(
            log,
            "test write",
            "write of " + id,
            "Failed to write " + id,
            conn -> {
              insert(conn, id);
              return null;
            });
  }

  /** A store write transaction held open on a thread of its own until {@link #release()}. */
  private final class Holder implements AutoCloseable {
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final Future<?> done;

    Holder(SqliteDatabase database, String id) throws InterruptedException {
      done =
          threads.submit(
              () ->
                  database
                      .writer()
                      .inTransaction(
                          log,
                          "holder",
                          c -> {
                            insert(c, id);
                            entered.countDown();
                            awaitQuietly(release);
                            return null;
                          }));
      assertThat(entered.await(30, TimeUnit.SECONDS)).as("the holder began").isTrue();
    }

    void release() throws Exception {
      release.countDown();
      done.get(30, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
      release.countDown();
    }
  }

  /** A thread that runs {@code work}, so that a test can see where it waits. */
  private static final class Writer {
    private final Thread thread;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean interruptedAfterwards = new AtomicBoolean();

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
                    interruptedAfterwards.set(Thread.currentThread().isInterrupted());
                  });
    }

    /** Waits until the thread is parked in {@code awaitMutex}, outside the driver. */
    void awaitQueuedOnTheMutex() throws InterruptedException {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!queuedOnTheMutex()) {
        assertThat(thread.isAlive()).as("%s ended before it queued", thread.getName()).isTrue();
        assertThat(System.nanoTime())
            .as("%s queued in time", thread.getName())
            .isLessThan(deadline);
        Thread.sleep(5);
      }
    }

    boolean queuedOnTheMutex() {
      StackTraceElement[] stack = thread.getStackTrace();
      boolean inAwait =
          Arrays.stream(stack)
              .anyMatch(
                  frame ->
                      frame.getClassName().equals(SqliteWriter.class.getName())
                          && frame.getMethodName().equals("awaitMutex"));
      boolean inDriver =
          Arrays.stream(stack).anyMatch(frame -> frame.getClassName().startsWith("org.sqlite."));
      return inAwait && !inDriver && thread.getState() == Thread.State.TIMED_WAITING;
    }

    void join() throws InterruptedException {
      thread.join(TimeUnit.SECONDS.toMillis(30));
      assertThat(thread.isAlive()).as("%s ended", thread.getName()).isFalse();
    }
  }

  /** The write lock and the mutex are free: an impatient write from another thread commits. */
  private void assertFreeForAnotherThread(String id) throws Exception {
    long start = System.nanoTime();
    threads.submit(() -> write(impatient, id)).get(30, TimeUnit.SECONDS);
    assertThat((System.nanoTime() - start) / 1_000_000).isLessThan(PROMPT_MILLIS);
  }

  // ---- writers queue in Java ----

  @Test
  void aWriterBehindAnOpenTransactionWaitsInJavaAndCommitsOnceItEnds() throws Exception {
    try (Holder holder = new Holder(patient, "held")) {
      var writer = new Writer("writer", () -> write(patient, "queued"));

      writer.awaitQueuedOnTheMutex();
      assertThat(rows()).as("a read does not wait, and nothing is committed yet").isEmpty();
      holder.release();
      writer.join();

      assertThat(writer.failure.get()).isNull();
    }
    assertThat(rows()).containsExactly("held", "queued");
  }

  @Test
  void writersAreServedInTheOrderTheyArrived() throws Exception {
    List<String> served = Collections.synchronizedList(new ArrayList<>());
    var writers = new ArrayList<Writer>();
    try (Holder holder = new Holder(patient, "held")) {
      for (String id : List.of("first", "second", "third", "fourth")) {
        var writer =
            new Writer(
                id,
                () ->
                    patient
                        .writer()
                        .write(
                            log,
                            "test write",
                            "write of " + id,
                            "Failed to write " + id,
                            conn -> {
                              served.add(id);
                              insert(conn, id);
                              return null;
                            }));
        writer.awaitQueuedOnTheMutex();
        writers.add(writer);
      }
      holder.release();
      for (Writer writer : writers) {
        writer.join();
        assertThat(writer.failure.get()).isNull();
      }
    }
    assertThat(served).containsExactly("first", "second", "third", "fourth");
  }

  /**
   * Every handle on one file shares the mutex, whatever URL or path it was opened on: a writer on
   * another URL of the same file, and one through a symbolic link, queue on it. A writer on another
   * file does not.
   */
  @Test
  void everyHandleOnOneFileSharesTheMutexAndAnotherFileDoesNot() throws Exception {
    Path link = dir.resolve("link-to-mutex.db");
    boolean linked = true;
    try {
      Files.createSymbolicLink(link, file);
    } catch (UnsupportedOperationException | java.io.IOException _) {
      linked = false;
    }
    DataSource elsewhereSource = TestDatabases.dataSource(dir.resolve("elsewhere.db"));
    execute(elsewhereSource, "CREATE TABLE side (id TEXT NOT NULL PRIMARY KEY)");
    SqliteDatabase elsewhere = handle(elsewhereSource);

    try (Holder holder = new Holder(patient, "held")) {
      SqliteDatabase otherUrl = handle(TestDatabases.dataSource(file, "cache_size=-4000"));
      var onOtherUrl = new Writer("other-url", () -> write(otherUrl, "other-url"));
      onOtherUrl.awaitQueuedOnTheMutex();
      Writer throughLink = null;
      if (linked) {
        SqliteDatabase viaLink = handle(TestDatabases.dataSource(link));
        throughLink = new Writer("through-link", () -> write(viaLink, "through-link"));
        throughLink.awaitQueuedOnTheMutex();
      }

      long start = System.nanoTime();
      write(elsewhere, "another file");
      assertThat((System.nanoTime() - start) / 1_000_000).isLessThan(PROMPT_MILLIS);

      holder.release();
      onOtherUrl.join();
      assertThat(onOtherUrl.failure.get()).isNull();
      if (throughLink != null) {
        throughLink.join();
        assertThat(throughLink.failure.get()).isNull();
      }
    }
    assertThat(rows()).contains("held", "other-url");
  }

  // ---- the bound and the failure ----

  /**
   * A writer that waits longer than its handle's busy_timeout fails with what SQLite itself reports
   * for a lock not granted, so every store reports it as before: the lock-failure message naming
   * the write, caused by SQLITE_BUSY.
   */
  @Test
  void aWriterThatWaitsLongerThanBusyTimeoutFailsAsSqlitesOwnRefusalDoes() throws Exception {
    try (Holder holder = new Holder(patient, "held")) {
      long start = System.nanoTime();
      assertThatThrownBy(() -> write(impatient, "late"))
          .isExactlyInstanceOf(StoreBusyException.class)
          .hasMessage(SqliteEventStore.busyMessage("write of late"))
          .cause()
          .isInstanceOf(SQLiteException.class)
          .hasMessageContaining("SQLITE_BUSY")
          .hasMessageContaining(MUTEX_TIMEOUT)
          .hasMessageContaining("busy_timeout of " + IMPATIENT_MILLIS + " ms")
          .satisfies(
              e ->
                  assertThat(((SQLiteException) e).getResultCode())
                      .isEqualTo(SQLiteErrorCode.SQLITE_BUSY));
      long waited = (System.nanoTime() - start) / 1_000_000;
      assertThat(waited).isBetween(IMPATIENT_MILLIS - 20L, IMPATIENT_MILLIS + 2_000L);

      holder.release();
    }
    assertThat(rows()).containsExactly("held");
    assertFreeForAnotherThread("after");
  }

  /**
   * The thread that holds the mutex is refused at once when it writes again, through this handle or
   * another on the file: its own transaction holds the write lock and cannot end before the nested
   * write returns. The failure names the thread's own batch; the outer transaction still commits,
   * and its mutex is released once.
   */
  @Test
  void theHoldersOwnThreadIsRefusedAtOnce() throws Exception {
    var refusals = new ArrayList<Throwable>();
    var waited = new ArrayList<Long>();

    patient
        .writer()
        .inTransaction(
            log,
            "outer",
            c -> {
              insert(c, "outer");
              for (SqliteDatabase database : List.of(patient, impatient)) {
                long start = System.nanoTime();
                try {
                  write(database, "nested");
                } catch (IllegalStateException e) {
                  refusals.add(e);
                }
                waited.add((System.nanoTime() - start) / 1_000_000);
              }
              return null;
            });

    assertThat(refusals).hasSize(2);
    for (Throwable refusal : refusals) {
      assertThat(refusal)
          .isExactlyInstanceOf(IllegalStateException.class)
          .hasMessage(SqliteEventStore.ownBatchMessage("write of nested"))
          .hasNoCause();
      assertThat(refusal.getSuppressed())
          .singleElement(InstanceOfAssertFactories.THROWABLE)
          .isExactlyInstanceOf(SqliteTransactions.WriteLockHeldByOwnBatch.class)
          .hasMessage(SqliteWriter.OWN_WRITE_LOCK)
          .satisfies(
              e ->
                  assertThat(((SQLiteException) e).getResultCode())
                      .isEqualTo(SQLiteErrorCode.SQLITE_BUSY));
    }
    assertThat(waited).allSatisfy(millis -> assertThat(millis).isLessThan(PROMPT_MILLIS));
    assertThat(rows()).containsExactly("outer");
    assertFreeForAnotherThread("after");
  }

  // ---- released on every exit; the connection kept only when clean ----

  @Test
  void theMutexIsReleasedWhenTheWorkThrows() throws Exception {
    var boom = new IllegalStateException("the work fails");
    var recorder = new RecordingDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(recorder);
    SqliteWriter writer = database.writer();
    assertThatThrownBy(
            () ->
                writer.inTransaction(
                    log,
                    "failing",
                    c -> {
                      insert(c, "rolled back");
                      throw boom;
                    }))
        .isSameAs(boom);
    assertThatThrownBy(
            () ->
                writer.inTransaction(
                    log,
                    "failing",
                    c -> {
                      insert(c, "rolled back");
                      throw new SQLException("a statement fails");
                    }))
        .isExactlyInstanceOf(SQLException.class);
    assertThatThrownBy(
            () ->
                writer.inTransaction(
                    log,
                    "failing",
                    c -> {
                      throw new AssertionError("an Error");
                    }))
        .isExactlyInstanceOf(AssertionError.class);
    write(database, "kept");

    assertThat(recorder.connectionsOpened())
        .as("the open's check, then one write connection, kept through the failures")
        .isEqualTo(2);
    assertFreeForAnotherThread("after");
    assertThat(rows()).containsExactly("after", "kept");
  }

  /**
   * A begin refused because the connection already has a transaction open (one the application
   * began on the same physical connection) neither commits nor rolls it back; the mutex is
   * released, and the connection, which has a transaction open, is not kept.
   */
  @Test
  void theMutexIsReleasedWhenTheBeginFails() throws Exception {
    try (SingleConnection single = new SingleConnection(TestDatabases.dataSource(file))) {
      SqliteDatabase database = handle(single);
      try (Connection app = single.getConnection();
          Statement st = app.createStatement()) {
        st.execute("BEGIN");
        insert(app, "the application");
        assertThatThrownBy(() -> database.writer().inTransaction(log, "refused", c -> null))
            .isInstanceOf(SQLException.class)
            .hasMessageContaining("cannot start a transaction within a transaction");
        try (ResultSet rs = st.executeQuery("SELECT count(*) FROM side")) {
          rs.next();
          assertThat(rs.getInt(1)).as("the application's transaction is still open").isOne();
        }
        st.execute("ROLLBACK");
      }
      assertFreeForAnotherThread("after");
      write(database, "next");
    }
    assertThat(rows()).containsExactly("after", "next");
  }

  @Test
  void theMutexIsReleasedWhenTheCommitFails() throws Exception {
    assertThatThrownBy(
            () ->
                patient
                    .writer()
                    .inTransaction(
                        log,
                        "orphan",
                        c -> {
                          try (Statement st = c.createStatement()) {
                            st.execute("INSERT INTO child (parent) VALUES (42)");
                          }
                          return null;
                        }))
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("FOREIGN KEY");
    assertFreeForAnotherThread("after");
    write(patient, "next");
    assertThat(rows()).containsExactly("after", "next");
  }

  /**
   * A work that leaves a transaction open behind a failure on a connection it borrowed itself (no
   * store does; the guard is for one that would) does not leave it on the write connection: the
   * connection goes back, and on this data source, which opens a physical connection per borrow,
   * returning it closes it, so SQLite rolls the transaction back; the next write runs on a new one.
   * A transaction open on a connection borrowed by an earlier write is ended by the writer itself
   * ({@link #aTransactionLeftOpenOnTheHeldConnectionDoesNotReachThePool}).
   */
  @Test
  void aTransactionLeftOpenByAFailedWorkIsNotKept() throws Exception {
    var recorder = new RecordingDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(recorder);
    assertThatThrownBy(
            () ->
                database
                    .writer()
                    .onWriteConnection(
                        log,
                        "left open",
                        c -> {
                          try (Statement st = c.createStatement()) {
                            st.execute("BEGIN IMMEDIATE");
                          }
                          insert(c, "never committed");
                          throw new SQLException("fails inside its own transaction");
                        }))
        .hasMessage("fails inside its own transaction");

    assertThat(recorder.openConnections()).as("the connection went back").isZero();
    write(database, "next");
    assertThat(recorder.openConnections()).isOne();
    assertThat(rows()).containsExactly("next");
  }

  /**
   * A write connection whose physical connection closed between two writes is found closed by the
   * next write, which returns it and runs on a new one.
   */
  @Test
  void aWriteConnectionFoundClosedIsReplaced() throws Exception {
    var recorder = new RecordingDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(recorder);
    database
        .writer()
        .writeStatement(
            log,
            "closes its connection afterwards",
            c -> {
              insert(c, "first");
              c.unwrap(SQLiteConnection.class).close();
              return null;
            });
    int opened = recorder.connectionsOpened();

    write(database, "second");

    assertThat(recorder.connectionsOpened()).isEqualTo(opened + 1);
    assertThat(recorder.openConnections()).isOne();
    assertThat(rows()).containsExactly("first", "second");
  }

  /**
   * On a HikariCP pool, the broken write connection the handle returns is handed straight back by
   * the next borrow (HikariCP validates only a connection idle longer than 500 ms): the borrow
   * takes another while it holds the broken one, so the next write runs at once on a live
   * connection.
   */
  @Test
  void aBrokenWriteConnectionThePoolHandsBackIsNotUsedAgain() throws Exception {
    var config = new com.zaxxer.hikari.HikariConfig();
    config.setJdbcUrl("jdbc:sqlite:file:" + file + "?" + TestDatabases.REQUIRED_SETTINGS);
    config.setMaximumPoolSize(3);
    config.setConnectionTimeout(10_000);
    var pool = new com.zaxxer.hikari.HikariDataSource(config);
    closeables.add(pool);
    SqliteDatabase database = handle(pool);
    var broken = new AtomicReference<SQLiteConnection>();
    database
        .writer()
        .writeStatement(
            log,
            "closes its connection afterwards",
            c -> {
              insert(c, "first");
              broken.set(c.unwrap(SQLiteConnection.class));
              broken.get().close();
              return null;
            });

    write(database, "second");

    database
        .writer()
        .writeStatement(
            log,
            "inspects its connection",
            c -> {
              assertThat(c.unwrap(SQLiteConnection.class)).isNotSameAs(broken.get());
              return null;
            });
    assertThat(rows()).containsExactly("first", "second");
  }

  /**
   * A connection handed out in manual-commit mode is refused, unwrapped, before anything is
   * written, and returned; the mutex is free afterwards.
   */
  @Test
  void aManualCommitConnectionIsRefusedAndReturned() throws Exception {
    var source = new SwitchableDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(source);
    source.manualCommit();

    assertThatThrownBy(() -> write(database, "refused"))
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessage(SqliteTransactions.MANUAL_COMMIT_CONNECTION);
    database.close();
    assertThatThrownBy(() -> write(database, "refused after close"))
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessage(SqliteTransactions.MANUAL_COMMIT_CONNECTION);

    assertFreeForAnotherThread("after");
    assertThat(rows()).containsExactly("after");
  }

  /** A failed borrow of the write connection holds nothing: the next write borrows again. */
  @Test
  void aFailedBorrowOfTheWriteConnectionHoldsNothing() throws Exception {
    var source = new SwitchableDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(source);
    var down = new IllegalStateException("pool closed");
    source.failWith(() -> down);

    assertThatThrownBy(() -> write(database, "refused"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to write refused")
        .hasCauseExactlyInstanceOf(SQLException.class)
        .hasRootCause(down);

    assertFreeForAnotherThread("after");
    assertThat(rows()).containsExactly("after");
  }

  /**
   * A borrow of the write connection that fails with an {@link SQLException} is a store failure
   * with it as the cause, and holds nothing either.
   */
  @Test
  void aBorrowOfTheWriteConnectionThatFailsCheckedHoldsNothing() throws Exception {
    var source = new SwitchableDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(source);
    var down = new SQLException("database unreachable", "08006");
    source.failWithChecked(() -> down);

    assertThatThrownBy(() -> write(database, "refused"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to write refused")
        .cause()
        .isSameAs(down);

    assertFreeForAnotherThread("after");
    assertThat(rows()).containsExactly("after");
  }

  /**
   * The write connection on a recording data source: the first write borrows it, the next writes
   * run on it without a borrow or a return, and close returns it. Each write runs the same
   * statements as on a connection of its own.
   */
  @Test
  void theWriteConnectionIsBorrowedOnceAndReturnedOnClose() throws Exception {
    var recorder = new RecordingDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(recorder);
    recorder.clear();

    write(database, "first");
    write(database, "second");
    database.close();

    assertThat(recorder.transcript())
        .containsExactly(
            "open #1",
            "#1 execute BEGIN IMMEDIATE",
            "#1 execute INSERT INTO side (id) VALUES ('first')",
            "#1 execute COMMIT",
            "#1 execute BEGIN IMMEDIATE",
            "#1 execute INSERT INTO side (id) VALUES ('second')",
            "#1 execute COMMIT",
            "#1 close");
    assertThat(recorder.openConnections()).isZero();
  }

  // ---- interrupts ----

  /** As the wait for SQLite's own lock, the wait for the mutex is not ended by an interrupt. */
  @Test
  void anInterruptDoesNotEndTheWaitAndStaysSet() throws Exception {
    try (Holder holder = new Holder(patient, "held")) {
      var writer = new Writer("writer", () -> write(patient, "queued"));
      writer.awaitQueuedOnTheMutex();

      writer.thread.interrupt();
      Thread.sleep(100);
      writer.awaitQueuedOnTheMutex();

      holder.release();
      writer.join();
      assertThat(writer.failure.get()).isNull();
      assertThat(writer.interruptedAfterwards).isTrue();
    }
    assertThat(rows()).containsExactly("held", "queued");
  }

  @Test
  void aThreadThatArrivesInterruptedStillWrites() throws Exception {
    var interruptedAfterwards = new AtomicBoolean();
    threads
        .submit(
            () -> {
              Thread.currentThread().interrupt();
              write(patient, "interrupted");
              interruptedAfterwards.set(Thread.interrupted());
            })
        .get(30, TimeUnit.SECONDS);

    assertThat(interruptedAfterwards).isTrue();
    assertThat(rows()).containsExactly("interrupted");
  }

  // ---- close ----

  /**
   * A handle closed from inside its own write (a batch's updater closing it) does not wait for
   * itself: the write commits and returns the connection when it ends. A handle on the same file
   * that no write uses returns its connection at once, even from inside another handle's write.
   */
  @Test
  void aCloseFromInsideAWriteDoesNotWaitForIt() throws Exception {
    var ownRecorder = new RecordingDataSource(TestDatabases.dataSource(file));
    var otherRecorder = new RecordingDataSource(TestDatabases.dataSource(file));
    SqliteDatabase own = handle(ownRecorder);
    SqliteDatabase other = handle(otherRecorder);
    write(other, "other");
    assertThat(otherRecorder.openConnections()).isOne();
    var openWhileClosed = new AtomicReference<Integer>();

    own.writer()
        .inTransaction(
            log,
            "closes its handles",
            c -> {
              insert(c, "own");
              other.close();
              own.close();
              openWhileClosed.set(ownRecorder.openConnections());
              return null;
            });

    assertThat(otherRecorder.openConnections()).as("returned at once").isZero();
    assertThat(openWhileClosed.get()).as("in use until the write ended").isOne();
    assertThat(ownRecorder.openConnections()).as("returned when the write ended").isZero();
    assertThat(rows()).containsExactly("other", "own");
  }

  /**
   * A close that waits longer than busy_timeout for a write in flight logs it and returns; the
   * write commits and returns the connection when it ends, and later writes borrow their own.
   */
  @Test
  void aCloseThatTimesOutLogsAndTheWriteReturnsTheConnection() throws Exception {
    var recorder =
        new RecordingDataSource(TestDatabases.dataSource(file, "busy_timeout=" + IMPATIENT_MILLIS));
    SqliteDatabase database = handle(recorder);
    try (LogCapture capture = LogCapture.attach(SqliteWriter.class);
        Holder holder = new Holder(database, "held")) {
      threads.submit(database::close).get(30, TimeUnit.SECONDS);
      assertThat(capture.events(Level.WARN))
          .extracting(e -> e.getFormattedMessage())
          .containsExactly(
              "Returning the write connection of the SQLite database "
                  + file.toRealPath()
                  + " waited longer than busy_timeout ("
                  + IMPATIENT_MILLIS
                  + " ms) for a write in flight; the connection goes back to the pool when the"
                  + " write that holds the file's write lock ends");
      assertThat(recorder.openConnections()).as("still in use").isOne();

      holder.release();
    }
    assertThat(recorder.openConnections()).isZero();
    write(database, "after");
    assertThat(recorder.openConnections()).isZero();
    assertThat(rows()).containsExactly("after", "held");
  }

  /**
   * Two handles on one file: A's close waits for the mutex while B's write holds it longer than A's
   * busy_timeout, logs it and returns. The thread that releases the mutex next, B's write, returns
   * A's connection, once.
   */
  @Test
  void aCloseThatTimesOutBehindAnotherHandlesWriteHasItsConnectionReturnedByThatWrite()
      throws Exception {
    var recorderA =
        new RecordingDataSource(TestDatabases.dataSource(file, "busy_timeout=" + IMPATIENT_MILLIS));
    SqliteDatabase a = handle(recorderA);
    write(a, "a");
    assertThat(recorderA.openConnections()).isOne();
    try (LogCapture capture = LogCapture.attach(SqliteWriter.class);
        Holder holder = new Holder(patient, "held")) {
      threads.submit(a::close).get(30, TimeUnit.SECONDS);
      assertThat(capture.events(Level.WARN))
          .extracting(e -> e.getFormattedMessage())
          .containsExactly(
              "Returning the write connection of the SQLite database "
                  + file.toRealPath()
                  + " waited longer than busy_timeout ("
                  + IMPATIENT_MILLIS
                  + " ms) for a write in flight; the connection goes back to the pool when the"
                  + " write that holds the file's write lock ends");
      assertThat(recorderA.openConnections()).as("B's write still holds the mutex").isOne();

      holder.release();
    }
    assertThat(recorderA.openConnections()).as("returned by B's write").isZero();
    write(patient, "after");
    assertThat(recorderA.openConnections()).as("returned once").isZero();
    assertThat(rows()).containsExactly("a", "after", "held");
  }

  /**
   * A closer that joins the pending returns while the write holding the mutex is already returning
   * another handle's connection (its pass started before the joining) is not left behind: the
   * holder looks at the pending returns again after it unlocked, and returns that connection too,
   * with no further write on the file. Three handles: P1 and A close behind X's write; returning
   * P1's connection waits on a latch, and A joins meanwhile.
   */
  @Test
  void aCloserThatJoinsWhileTheHolderReturnsAnotherConnectionIsNotLeftBehind() throws Exception {
    var armed = new AtomicBoolean();
    var entered = new CountDownLatch(1);
    var proceed = new CountDownLatch(1);
    SqliteDatabase p1 =
        handle(
            closingSlowly(
                TestDatabases.dataSource(file, "busy_timeout=" + IMPATIENT_MILLIS),
                armed,
                entered,
                proceed));
    var recorderA =
        new RecordingDataSource(TestDatabases.dataSource(file, "busy_timeout=" + IMPATIENT_MILLIS));
    SqliteDatabase a = handle(recorderA);
    write(p1, "p1");
    write(a, "a");
    try (Holder holder = new Holder(patient, "held")) {
      threads.submit(p1::close).get(30, TimeUnit.SECONDS);
      armed.set(true);
      Future<?> released =
          threads.submit(
              () -> {
                holder.release();
                return null;
              });
      assertThat(entered.await(30, TimeUnit.SECONDS))
          .as("the holder returns P1's connection")
          .isTrue();
      threads.submit(a::close).get(30, TimeUnit.SECONDS);
      assertThat(recorderA.openConnections()).as("A joined; the holder still holds").isOne();

      proceed.countDown();
      released.get(30, TimeUnit.SECONDS);
    } finally {
      proceed.countDown();
    }
    assertThat(recorderA.openConnections()).as("returned with no further write").isZero();
    assertThat(rows()).containsExactly("a", "held", "p1");
  }

  /**
   * {@code dataSource}, whose connections' close, once {@code armed}, counts {@code entered} down
   * and waits for {@code proceed} before it closes (once).
   */
  private static DataSource closingSlowly(
      DataSource dataSource, AtomicBoolean armed, CountDownLatch entered, CountDownLatch proceed) {
    return (DataSource)
        Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              Object result = invoke(dataSource, method, args);
              if (!method.getName().equals("getConnection")) {
                return result;
              }
              Connection real = (Connection) result;
              return Proxy.newProxyInstance(
                  Connection.class.getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (connection, call, callArgs) -> {
                    if (call.getName().equals("close") && armed.getAndSet(false)) {
                      entered.countDown();
                      awaitQuietly(proceed);
                    }
                    return invoke(real, call, callArgs);
                  });
            });
  }

  private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args)
      throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (java.lang.reflect.InvocationTargetException e) {
      throw e.getCause();
    }
  }

  /**
   * A close that waits for another handle's write and gets the mutex within busy_timeout returns
   * the connection itself, and logs nothing.
   */
  @Test
  void aCloseThatGetsTheMutexInTimeReturnsTheConnection() throws Exception {
    var recorder = new RecordingDataSource(TestDatabases.dataSource(file));
    SqliteDatabase a = handle(recorder);
    write(a, "a");
    try (LogCapture capture = LogCapture.attach(SqliteWriter.class);
        Holder holder = new Holder(impatient, "held")) {
      Future<?> closing = threads.submit(a::close);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (mutexQueueLength() == 0) {
        assertThat(System.nanoTime()).as("the close queued on the mutex").isLessThan(deadline);
        Thread.sleep(5);
      }
      assertThat(closing.isDone()).as("the close waits for the holder").isFalse();
      holder.release();
      closing.get(30, TimeUnit.SECONDS);
      assertThat(capture.events(Level.WARN)).isEmpty();
    }
    assertThat(recorder.openConnections()).isZero();
  }

  /** The number of threads queued on the test file's write mutex. */
  private int mutexQueueLength() throws Exception {
    var field = SqliteWriter.class.getDeclaredField("mutex");
    field.setAccessible(true);
    return ((java.util.concurrent.locks.ReentrantLock) field.get(patient.writer()))
        .getQueueLength();
  }

  /**
   * The close of a handle that never wrote holds nothing to return: it does not wait for a write in
   * flight on the file, and logs nothing.
   */
  @Test
  void theCloseOfAHandleThatNeverWroteDoesNotWait() throws Exception {
    try (LogCapture capture = LogCapture.attach(SqliteWriter.class);
        Holder holder = new Holder(patient, "held")) {
      long start = System.nanoTime();
      threads.submit(impatient::close).get(30, TimeUnit.SECONDS);
      assertThat((System.nanoTime() - start) / 1_000_000).isLessThan(IMPATIENT_MILLIS);
      assertThat(capture.events(Level.WARN)).isEmpty();
      holder.release();
    }
  }

  /**
   * On a HikariCP pool, a transaction left open on the held write connection by a failed write (no
   * store does it; the guard is for one that would) does not go back to the pool open: the physical
   * connection is closed first, so SQLite rolls the transaction back and releases the write lock,
   * and the next write runs on another connection.
   */
  @Test
  void aTransactionLeftOpenOnTheHeldConnectionDoesNotReachThePool() throws Exception {
    var config = new com.zaxxer.hikari.HikariConfig();
    config.setJdbcUrl("jdbc:sqlite:file:" + file + "?" + TestDatabases.REQUIRED_SETTINGS);
    config.setMaximumPoolSize(3);
    config.setConnectionTimeout(10_000);
    var pool = new com.zaxxer.hikari.HikariDataSource(config);
    closeables.add(pool);
    SqliteDatabase database = handle(pool);
    write(database, "first");
    assertThatThrownBy(
            () ->
                database
                    .writer()
                    .onWriteConnection(
                        log,
                        "left open",
                        c -> {
                          try (Statement st = c.createStatement()) {
                            st.execute("BEGIN IMMEDIATE");
                          }
                          insert(c, "never committed");
                          throw new SQLException("fails inside its own transaction");
                        }))
        .hasMessage("fails inside its own transaction");

    write(database, "next");
    assertFreeForAnotherThread("after");
    assertThat(rows()).containsExactly("after", "first", "next");
  }

  /** A failure to return the write connection on close is logged; close goes on. */
  @Test
  void aFailedReturnOnCloseIsLogged() throws Exception {
    var recorder = new RecordingDataSource(TestDatabases.dataSource(file));
    SqliteDatabase database = handle(recorder);
    write(database, "written");
    recorder.failNextClose(new SQLException("injected close failure"));

    try (LogCapture capture = LogCapture.attach(SqliteWriter.class)) {
      database.close();
      assertThat(capture.events(Level.WARN))
          .extracting(e -> e.getFormattedMessage())
          .containsExactly(
              "Returning the write connection of the SQLite database "
                  + file.toRealPath()
                  + " to the pool failed: java.sql.SQLException: injected close failure");
    }
    assertFreeForAnotherThread("after");
  }

  // ---- the writes that are one statement ----

  /**
   * A snapshot save and a snapshot purge are one statement in autocommit, with no BEGIN: they queue
   * on the mutex too, and run once the open transaction ends.
   */
  @Test
  void aSnapshotSaveAndAPurgeQueueOnTheMutex() throws Exception {
    Path storeFile = dir.resolve("store.db");
    SqliteDatabase database = handle(TestDatabases.dataSource(storeFile));
    EventStore store =
        new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
            .create();
    StreamId stream = StreamId.of(AggregateType.of("order"), AggregateId.of("snap"));
    var purger =
        new SqliteSnapshotStorePurger(database, subject -> List.of(stream), Clock.systemUTC());
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    Future<?> holder =
        threads.submit(
            () ->
                database
                    .writer()
                    .inTransaction(
                        log,
                        "holder",
                        c -> {
                          entered.countDown();
                          awaitQuietly(release);
                          return null;
                        }));
    assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();

    var save =
        new Writer(
            "snapshot-save",
            () -> store.saveSnapshot(stream, new Version(1), new ContractState("s")));
    save.awaitQueuedOnTheMutex();
    var purge = new Writer("snapshot-purge", () -> purger.purge(SubjectId.of("subject")));
    purge.awaitQueuedOnTheMutex();

    release.countDown();
    holder.get(30, TimeUnit.SECONDS);
    save.join();
    purge.join();
    assertThat(save.failure.get()).isNull();
    assertThat(purge.failure.get()).isNull();
  }
}
