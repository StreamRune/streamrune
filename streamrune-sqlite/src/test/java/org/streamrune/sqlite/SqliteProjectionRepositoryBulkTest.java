package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * What the bulk contract cannot see of the SQLite repository's bulk methods: the commits of a call,
 * the failures SQLite raises in a later row, and the wait for the file's write lock.
 */
class SqliteProjectionRepositoryBulkTest {

  private static final ProjectionName P = ProjectionName.of("bulk");

  /** Sorts after every id of {@link #ids} and breaks the table's CHECK on the id's length. */
  private static final String TOO_LONG = "z".repeat(256);

  record Row(String id, String value) {
    @JsonCreator
    Row(@JsonProperty("id") String id, @JsonProperty("value") String value) {
      this.id = id;
      this.value = value;
    }
  }

  @TempDir Path dir;

  private Path file;
  private SqliteDatabase database;
  private SqliteReadModelCheckpoints checkpoints;
  private SqliteProjectionRepository repo;

  @AfterEach
  void close() {
    if (database != null) {
      database.close();
    }
  }

  private void open(DataSource source) {
    database = SqliteDatabase.open(source);
    database.migrate(SqliteSchemaSeries.READ_MODEL);
    checkpoints = new SqliteReadModelCheckpoints(database);
    repo =
        new SqliteProjectionRepository(
            database,
            SqliteProjectionRepository.createObjectMapper(null, StreamRuneMetrics.NOOP),
            checkpoints);
  }

  private void open() {
    file = dir.resolve("bulk.db");
    open(TestDatabases.dataSource(file, "busy_timeout=300"));
  }

  private static List<String> ids(int count) {
    return IntStream.range(0, count).mapToObj(i -> "row-%05d".formatted(i)).toList();
  }

  private static Map<String, Row> rows(String value, List<String> ids) {
    var rows = new LinkedHashMap<String, Row>();
    ids.forEach(id -> rows.put(id, new Row(id, value)));
    return rows;
  }

  private static List<String> with(List<String> ids, String last) {
    var all = new ArrayList<>(ids);
    all.add(last);
    return all;
  }

  private void execute(String sql) throws SQLException {
    try (Connection conn = TestDatabases.dataSource(file).getConnection();
        Statement st = conn.createStatement()) {
      st.execute(sql);
    }
  }

  // ---- commits ----

  @Test
  void aCallIsOneTransactionOverOnePreparedStatement() {
    var recording = new RecordingDataSource(TestDatabases.dataSource(dir.resolve("recorded.db")));
    open(recording);
    repo.save(P, "warm-up", new Row("warm-up", "creates the table"));
    var ids = ids(1_500);

    recording.clear();
    repo.saveAll(P, rows("new", ids));
    assertThat(recording.sql())
        .satisfiesExactly(
            begin -> assertThat(begin).isEqualTo("BEGIN IMMEDIATE"),
            upsert -> assertThat(upsert).startsWith("INSERT INTO bulk_view"),
            commit -> assertThat(commit).isEqualTo("COMMIT"));

    recording.clear();
    assertThat(repo.findAllById(P, ids, Row.class)).isEqualTo(rows("new", ids));
    assertThat(recording.sql())
        .singleElement()
        .satisfies(select -> assertThat(select).startsWith("SELECT id, data FROM bulk_view"));

    recording.clear();
    repo.deleteAllById(P, ids);
    assertThat(recording.sql())
        .satisfiesExactly(
            begin -> assertThat(begin).isEqualTo("BEGIN IMMEDIATE"),
            delete -> assertThat(delete).startsWith("DELETE FROM bulk_view"),
            commit -> assertThat(commit).isEqualTo("COMMIT"));
    assertThat(repo.findAll(P, Row.class)).hasSize(1);
  }

  /** Not even the lookup of the table: an unknown projection stays unknown. */
  @Test
  void anEmptyCallTouchesNoConnection() {
    var recording = new RecordingDataSource(TestDatabases.dataSource(dir.resolve("empty.db")));
    open(recording);

    recording.clear();
    repo.saveAll(P, Map.of());
    repo.deleteAllById(P, List.of());
    assertThat(repo.findAllById(P, List.of(), Row.class)).isEmpty();
    assertThat(recording.transcript()).isEmpty();

    repo.executeReplay(
        P,
        List.of(),
        tx -> {
          recording.clear();
          tx.saveAll(P, Map.of());
          tx.deleteAllById(P, List.of());
          tx.findAllById(P, List.of(), Row.class);
          assertThat(recording.transcript()).isEmpty();
        });
  }

  /**
   * An updater that swallowed a failure does not read the success of an empty call as a sign that
   * its transaction still lives.
   */
  @Test
  void anEmptyCallIsRefusedOnceTheTransactionIsAbortedOrEnded_andOnAnotherThread() {
    open();
    var kept = new AtomicReference<ProjectionRepository>();
    assertThatThrownBy(
            () ->
                repo.executeReplay(
                    P,
                    List.of(),
                    tx -> {
                      kept.set(tx);
                      assertEmptyCallsThrow(
                          call ->
                              CompletableFuture.runAsync(
                                      call, SqliteProjectionRepositoryBulkTest::joinedThread)
                                  .join(),
                          tx,
                          CompletionException.class,
                          "own thread only");
                      tx.saveAll(P, Map.of());
                      assertThatThrownBy(() -> tx.save(P, TOO_LONG, new Row("z", "refused")))
                          .isInstanceOf(EventStoreException.class);
                      assertEmptyCallsThrow(
                          Runnable::run,
                          tx,
                          EventStoreException.class,
                          "aborted by an earlier failure");
                    }))
        .isInstanceOf(EventStoreException.class);

    assertEmptyCallsThrow(Runnable::run, kept.get(), IllegalStateException.class, "has ended");
  }

  private static void joinedThread(Runnable runnable) {
    try {
      Thread.ofPlatform().start(runnable).join();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void assertEmptyCallsThrow(
      Consumer<Runnable> on,
      ProjectionRepository tx,
      Class<? extends RuntimeException> type,
      String message) {
    var calls =
        List.<Runnable>of(
            () -> tx.findAllById(P, List.of(), Row.class),
            () -> tx.saveAll(P, Map.of()),
            () -> tx.deleteAllById(P, List.of()));
    for (Runnable call : calls) {
      assertThatThrownBy(() -> on.accept(call)).isInstanceOf(type).hasMessageContaining(message);
    }
  }

  // ---- the read ----

  /** The ids travel as one JSON array; each one must match the row that findById finds. */
  @Test
  void findAllByIdFindsWhatFindByIdFinds() {
    open();
    var ids =
        List.of(
            "a,b",
            "a",
            "A",
            "\"q\"",
            "'q'",
            "back\\slash",
            "\\",
            "\\u0041",
            "\\n",
            "\"",
            "[]",
            "[\"a\"]",
            "{}",
            "null",
            "NULL",
            "true",
            "1",
            "1.0",
            "01",
            " lead",
            "trail ",
            "%",
            "_",
            "new\nline",
            "tab\tbed",
            "\u0001",
            "x\u001f",
            "\u007f",
            "x\u2028",
            "\u00e9",
            "e\u0301",
            "\uffff",
            "\ud83d\ude00",
            "\ud83d\ude00\ud83d\ude01",
            "\udbff\udfff",
            "$",
            "?1",
            "it's",
            "y".repeat(255),
            "\ud83d\ude00".repeat(100));
    ids.forEach(id -> repo.save(P, id, new Row(id, "of " + id)));
    var asked = new ArrayList<String>();
    for (String id : ids) {
      asked.add(id);
      asked.add(id + "!");
    }

    var expected = new LinkedHashMap<String, Row>();
    for (String id : asked) {
      repo.findById(P, id, Row.class).ifPresent(row -> expected.put(id, row));
    }
    assertThat(expected).containsOnlyKeys(ids);
    assertThat(repo.findAllById(P, asked, Row.class)).containsExactlyEntriesOf(expected);
    for (String id : ids) {
      assertThat(repo.findAllById(P, List.of(id), Row.class)).containsOnlyKeys(id);
    }
    repo.executeReplay(
        P,
        List.of(),
        tx -> assertThat(tx.findAllById(P, asked, Row.class)).containsExactlyEntriesOf(expected));
  }

  /** SQLite's own text functions stop at U+0000; an id that holds one is found whole. */
  @ParameterizedTest
  @ValueSource(strings = {"\u0000", "a\u0000b", "a\u0000"})
  void anIdWithU0000IsFoundAsFindByIdFindsIt(String id) {
    open();
    repo.saveAll(P, rows("stored", List.of("a", "ab", "b")));
    assertThat(repo.findAllById(P, List.of(id, "ab"), Row.class)).containsOnlyKeys("ab");

    repo.save(P, id, new Row("id", "with U+0000"));

    assertThat(repo.findById(P, id, Row.class)).contains(new Row("id", "with U+0000"));
    assertThat(repo.findAllById(P, List.of(id), Row.class))
        .isEqualTo(Map.of(id, new Row("id", "with U+0000")));
  }

  /**
   * One {@code saveAll} becomes visible as a whole, and one {@code findAllById} is one snapshot.
   */
  @Test
  void aConcurrentReaderNeverSeesHalfABulkCall() throws Exception {
    open();
    var ids = ids(50);
    repo.saveAll(P, rows("round 0", ids));
    try (var executor = Executors.newSingleThreadExecutor()) {
      var writer =
          executor.submit(
              () -> {
                for (int round = 1; round <= 300; round++) {
                  repo.saveAll(P, rows("round " + round, ids));
                }
              });
      int reads = 0;
      while (!writer.isDone() || reads == 0) {
        var seen = repo.findAllById(P, ids, Row.class);
        reads++;
        assertThat(seen).hasSize(ids.size());
        assertThat(seen.values())
            .extracting(Row::value)
            .containsOnly(seen.get("row-00000").value());
      }
      writer.get(10, TimeUnit.SECONDS);
    }
  }

  /** As every single-row call does, although an empty call does nothing. */
  @ParameterizedTest
  @ValueSource(strings = {"Not-A-Table", "sqlite_reserved"})
  void anEmptyCallRefusesANameThatIsNoTable(String illegal) {
    open();
    var name = ProjectionName.of(illegal);
    assertEmptyCallsRefuse(repo, name);
    repo.executeReplay(P, List.of(), tx -> assertEmptyCallsRefuse(tx, name));
  }

  private static void assertEmptyCallsRefuse(ProjectionRepository repo, ProjectionName name) {
    assertThatThrownBy(() -> repo.saveAll(name, Map.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> repo.deleteAllById(name, List.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> repo.findAllById(name, List.of(), Row.class))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /** On the smallest pool, where a call that held a connection while it borrowed would wait. */
  @Test
  void theCallsRunOnTheSmallestPool() {
    try (HikariDataSource pool = TestDatabases.smallestPool(dir.resolve("pool.db"), "bulk-pool")) {
      open(pool);
      try (Connection _ = pool.getConnection()) {
        // The write connection is the pool's only other one, so the table is created first.
        repo.executeReplay(P, List.of(), tx -> tx.saveAll(P, rows("batch", ids(10))));
        repo.saveAll(P, rows("new", ids(20)));
        repo.deleteAllById(P, ids(5));
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
      assertThat(repo.findAllById(P, ids(20), Row.class))
          .isEqualTo(rows("new", ids(20).subList(5, 20)));
      database.close();
      database = null;
    }
  }

  // ---- failures of a later row ----

  /** The id breaks the table's CHECK once the statements of the 2,000 rows before it ran. */
  @Test
  void aCheckFailureInTheLastRowRollsTheSaveBack() {
    open();
    var ids = ids(2_000);
    var old = rows("old", ids.subList(0, 1_000));
    repo.saveAll(P, old);

    assertThatThrownBy(() -> repo.saveAll(P, rows("new", with(ids, TOO_LONG))))
        .isInstanceOf(EventStoreException.class)
        .hasMessageStartingWith("Failed to save projection: bulk/zzz")
        .cause()
        .hasMessageContaining("SQLITE_CONSTRAINT_CHECK");
    assertThat(repo.findAllById(P, ids, Row.class)).isEqualTo(old);

    repo.saveAll(P, rows("new", ids));
    assertThat(repo.findAllById(P, ids, Row.class)).isEqualTo(rows("new", ids));
  }

  /** With ROLLBACK, SQLite ends the transaction itself, as it does when the disk is full. */
  @ParameterizedTest
  @ValueSource(strings = {"ABORT", "ROLLBACK"})
  void aFailureOfTheLastRowRollsTheCallBack(String resolution) throws SQLException {
    open();
    var ids = with(ids(2_000), "zzz");
    var old = rows("old", ids);
    repo.saveAll(P, old);
    for (String event : List.of("UPDATE", "DELETE")) {
      execute(
          "CREATE TRIGGER refuse_%1$s BEFORE %1$s ON bulk_view WHEN OLD.id = 'zzz'".formatted(event)
              + " BEGIN SELECT RAISE(%s, 'refused'); END".formatted(resolution));
    }

    assertThatThrownBy(() -> repo.saveAll(P, rows("new", ids)))
        .isInstanceOf(EventStoreException.class)
        .hasMessage("Failed to save projection: bulk/zzz")
        .cause()
        .hasMessageContaining("refused");
    assertThat(repo.findAllById(P, ids, Row.class)).isEqualTo(old);

    assertThatThrownBy(() -> repo.deleteAllById(P, ids))
        .isInstanceOf(EventStoreException.class)
        .hasMessage("Failed to delete projection: bulk/zzz")
        .cause()
        .hasMessageContaining("refused");
    assertThat(repo.findAllById(P, ids, Row.class)).isEqualTo(old);

    repo.deleteAllById(P, ids.subList(0, 2_000));
    assertThat(repo.findAll(P, Row.class)).containsExactly(new Row("zzz", "old"));
  }

  @Test
  void aFullDatabaseRollsTheSaveBack() throws SQLException {
    open();
    var old = rows("old", ids(10));
    repo.saveAll(P, old);
    database.close();
    int pages;
    try (Connection conn = TestDatabases.dataSource(file).getConnection();
        Statement st = conn.createStatement();
        var rs = st.executeQuery("PRAGMA page_count")) {
      pages = rs.getInt(1);
    }
    open(
        TestDatabases.withInitSql(
            "jdbc:sqlite:file:" + file + "?" + TestDatabases.REQUIRED_SETTINGS,
            "PRAGMA max_page_count = " + (pages + 5)));

    assertThatThrownBy(() -> repo.saveAll(P, rows("x".repeat(500), ids(1_000))))
        .isInstanceOf(EventStoreException.class)
        .cause()
        .hasMessageContaining("SQLITE_FULL");

    assertThat(repo.findAllById(P, ids(1_000), Row.class)).isEqualTo(old);
  }

  /** An updater that swallows the failure cannot commit the rows before it. */
  @Test
  void aFailedBulkWriteAbortsTheBatch() throws SQLException {
    open();
    var old = rows("old", List.of("a", "zzz"));
    repo.saveAll(P, old);
    execute(
        "CREATE TRIGGER refuse BEFORE DELETE ON bulk_view WHEN OLD.id = 'zzz'"
            + " BEGIN SELECT RAISE(ABORT, 'refused'); END");
    // SQLite ends the transaction itself; a later statement would commit on its own.
    execute(
        "CREATE TRIGGER end_transaction BEFORE UPDATE ON bulk_view WHEN OLD.id = 'zzz'"
            + " BEGIN SELECT RAISE(ROLLBACK, 'refused'); END");
    List<ThrowingWrite> writes =
        List.of(
            tx -> tx.saveAll(P, rows("new", List.of("a", TOO_LONG))),
            tx -> tx.deleteAllById(P, List.of("a", "zzz")),
            tx -> tx.saveAll(P, rows("new", List.of("a", "zzz"))),
            // Any refused document aborts, as the refused INSERT does on PostgreSQL.
            tx -> tx.saveAll(P, Map.of("a", new Row("a", "\0"))));
    for (ThrowingWrite write : writes) {
      assertThatThrownBy(
              () ->
                  repo.executeAtomically(
                      P,
                      List.of(),
                      GlobalOffset.of(1),
                      0L,
                      tx -> {
                        assertThatThrownBy(() -> write.on(tx))
                            .isInstanceOf(EventStoreException.class);
                        assertThatThrownBy(() -> tx.findAllById(P, List.of("a"), Row.class))
                            .hasMessageContaining("aborted by an earlier failure");
                        assertThatThrownBy(() -> tx.saveAll(P, old))
                            .hasMessageContaining("aborted by an earlier failure");
                        assertThatThrownBy(() -> tx.deleteAllById(P, List.of("a")))
                            .hasMessageContaining("aborted by an earlier failure");
                      },
                      checkpoints))
          .isInstanceOf(EventStoreException.class)
          .hasMessageContaining("aborted by an earlier failure");
      assertThat(repo.findAllById(P, List.of("a", "zzz"), Row.class)).isEqualTo(old);
      assertThat(checkpoints.getLastOffset(P)).isEqualTo(GlobalOffset.initial());
    }
  }

  @FunctionalInterface
  private interface ThrowingWrite {
    void on(ProjectionRepository tx);
  }

  /** Serialises to nothing Jackson can write. */
  record Unwritable(String id) {
    public String getValue() {
      throw new IllegalStateException("the application's getter fails");
    }
  }

  /** A mapper's failure is the application's: it does not abort, so no row may be written yet. */
  @Test
  void aMapperFailureInALaterRowWritesNoneOfTheBatchsRows() {
    open();
    var readModels = new LinkedHashMap<String, Object>();
    readModels.put("a", new Row("a", "new"));
    readModels.put("b", new Unwritable("b"));

    repo.executeReplay(
        P,
        List.of(),
        tx ->
            assertThatThrownBy(() -> tx.saveAll(P, readModels))
                .isInstanceOf(EventStoreException.class));

    assertThat(repo.findAll(P, Row.class)).isEmpty();
  }

  // ---- the write lock ----

  @Test
  void aWriteWaitsForTheWriteLockAndFailsBusy_aReadDoesNotWait() throws SQLException {
    open();
    var old = rows("old", ids(10));
    repo.saveAll(P, old);
    try (Connection other = TestDatabases.dataSource(file).getConnection();
        Statement st = other.createStatement()) {
      st.execute("BEGIN IMMEDIATE");

      assertThatThrownBy(() -> repo.saveAll(P, rows("new", ids(10))))
          .isExactlyInstanceOf(StoreBusyException.class)
          .hasMessageContaining("bulk save of projection bulk");
      assertThatThrownBy(() -> repo.deleteAllById(P, ids(10)))
          .isExactlyInstanceOf(StoreBusyException.class)
          .hasMessageContaining("bulk delete of projection bulk");
      assertThat(repo.findAllById(P, ids(10), Row.class)).isEqualTo(old);

      st.execute("ROLLBACK");
    }
    repo.saveAll(P, rows("new", ids(10)));
    assertThat(repo.findAllById(P, ids(10), Row.class)).isEqualTo(rows("new", ids(10)));
  }

  /** What {@code save} reports for a statement SQLite refuses for a lock, a bulk write reports. */
  @ParameterizedTest
  @EnumSource(names = {"SQLITE_BUSY", "SQLITE_LOCKED"})
  void aLockFailureOfARowIsReportedAsSaveAndDeleteReportIt(SQLiteErrorCode code) {
    var recording = new RecordingDataSource(TestDatabases.dataSource(dir.resolve("locked.db")));
    open(recording);
    repo.save(P, "a", new Row("a", "old"));
    var calls =
        Map.<String, List<Runnable>>of(
            "INSERT INTO bulk_view",
            List.of(
                () -> repo.save(P, "a", new Row("a", "new")),
                () -> repo.saveAll(P, rows("new", List.of("a")))),
            "DELETE FROM bulk_view",
            List.of(() -> repo.delete(P, "a"), () -> repo.deleteAllById(P, List.of("a"))));
    calls.forEach(
        (statement, singleThenBulk) -> {
          var failures = new ArrayList<Throwable>();
          for (Runnable call : singleThenBulk) {
            recording.beforePrepare(
                statement,
                conn -> {
                  throw new SQLiteException("refused", code);
                });
            failures.add(catchThrowable(call::run));
          }
          assertThat(failures.getLast())
              .hasSameClassAs(failures.getFirst())
              .hasMessageContaining(" of projection bulk")
              .hasCauseInstanceOf(SQLiteException.class);
          assertThat(
                  failures
                      .getLast()
                      .getMessage()
                      .replace("bulk save of projection bulk", "")
                      .replace("bulk delete of projection bulk", ""))
              .isEqualTo(
                  failures
                      .getFirst()
                      .getMessage()
                      .replace("save of projection bulk/a", "")
                      .replace("delete of projection bulk/a", ""));
        });
    assertThat(repo.findById(P, "a", Row.class)).contains(new Row("a", "old"));
  }
}
