package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
        .satisfies(select -> assertThat(select).startsWith("SELECT data FROM bulk_view"));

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
    List<ThrowingWrite> writes =
        List.of(
            tx -> tx.saveAll(P, rows("new", List.of("a", TOO_LONG))),
            tx -> tx.deleteAllById(P, List.of("a", "zzz")),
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
}
