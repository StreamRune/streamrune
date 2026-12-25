package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.exc.InvalidDefinitionException;
import com.fasterxml.jackson.databind.util.RawValue;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.ReadModelSerializationException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubjectId;

/**
 * What {@link ProjectionErrorClassifier#DEFAULT} makes of a failed write of a SQLite read model: a
 * row the database refuses is poison, as on PostgreSQL, although the driver reports no SQLSTATE; a
 * lock not granted stays transient. Each write is checked on the repository itself and on the one a
 * batch hands to its updater.
 */
class SqliteProjectionErrorClassTest {

  private static final ProjectionName P = ProjectionName.of("classified");
  private static final Map<String, Object> ROW = Map.of("v", "ok");
  private static final String TOO_LONG = "x".repeat(256);

  @TempDir Path dir;

  private Path file;
  private SqliteDatabase database;
  private SqliteProjectionRepository repo;
  private final AtomicLong offset = new AtomicLong();

  @BeforeEach
  void open() {
    file = dir.resolve("classified.db");
    database = SqliteDatabase.open(TestDatabases.dataSource(file, "busy_timeout=200"));
    database.migrate(SqliteSchemaSeries.READ_MODEL);
    repo =
        new SqliteProjectionRepository(
            database,
            SqliteProjectionRepository.createObjectMapper(null, StreamRuneMetrics.NOOP),
            new SqliteReadModelCheckpoints(database));
    repo.save(P, "row", ROW);
  }

  @AfterEach
  void close() {
    database.close();
  }

  @Test
  void aSaveThatBreaksACheckIsPoison() {
    assertRefused(tx -> tx.save(P, TOO_LONG, ROW), SQLIntegrityConstraintViolationException.class);
    assertRefused(
        tx -> tx.saveAll(P, Map.of("a", ROW, TOO_LONG, ROW)),
        SQLIntegrityConstraintViolationException.class);
  }

  @Test
  void aVersionedSaveAndTheDeletesATriggerRefusesArePoison() throws SQLException {
    execute(
        "CREATE TRIGGER no_update BEFORE UPDATE ON classified_view"
            + " BEGIN SELECT RAISE(ABORT, 'frozen'); END");
    execute(
        "CREATE TRIGGER no_delete BEFORE DELETE ON classified_view"
            + " BEGIN SELECT RAISE(ABORT, 'kept'); END");

    assertRefused(tx -> tx.save(P, "row", ROW, 0), SQLIntegrityConstraintViolationException.class);
    assertRefused(tx -> tx.delete(P, "row"), SQLIntegrityConstraintViolationException.class);
    assertRefused(
        tx -> tx.deleteAllById(P, List.of("a", "row")),
        SQLIntegrityConstraintViolationException.class);
  }

  @Test
  void aNumberPostgresCannotStoreIsPoison() {
    for (String number : List.of("1E+131072", "0E+1073741824")) {
      assertRefused(
          tx -> tx.save(P, "n", Map.of("v", new RawValue(number))), SQLDataException.class);
      assertRefused(
          tx -> tx.saveAll(P, Map.of("n", Map.of("v", new RawValue(number)))),
          SQLDataException.class);
    }
  }

  /** The mapper's exception stays beneath the refusal, for its position in the text. */
  @Test
  void aDocumentTheReReadRefusesIsPoison() {
    assertRefusedDocument("{\"unclosed\":", "22P02", JsonProcessingException.class);
    assertRefusedDocument("{} {}", "22P02", JsonProcessingException.class);
    assertRefusedDocument(
        "[".repeat(1_001) + "]".repeat(1_001), "22000", StreamConstraintsException.class);
  }

  private void assertRefusedDocument(
      String json, String sqlState, Class<? extends Throwable> beneath) {
    assertRefused(tx -> tx.save(P, "d", new RawValue(json)), SQLDataException.class);
    assertThat(catchThrowable(() -> repo.save(P, "d", new RawValue(json))).getCause())
        .hasCauseInstanceOf(beneath)
        .isInstanceOfSatisfying(
            SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo(sqlState));
  }

  @Test
  void aStringHoldingUPlus0000IsPoison() {
    assertRefused(tx -> tx.save(P, "nul", Map.of("v", "\u0000")), SQLDataException.class);
    assertRefused(
        tx -> tx.saveAll(P, Map.of("a", ROW, "nul", Map.of("v", "\u0000"))),
        SQLDataException.class);
  }

  /** As the cast to {@code jsonb} refuses it on PostgreSQL. */
  @Test
  void halfOfASurrogatePairWrittenAsAnEscapeIsPoison() {
    var half = Map.of("v", new RawValue("\"x\\ud83d\""));
    assertRefusedAsInvalidText(tx -> tx.save(P, "half", half));
    assertRefusedAsInvalidText(tx -> tx.save(P, "row", half, 0));
    assertRefusedAsInvalidText(tx -> tx.saveAll(P, Map.of("a", ROW, "half", half)));
    assertRefusedAsInvalidText(
        tx -> tx.save(P, "half", new RawValue("{\"\\ude00\": 1, \"\\ude00\": 2}")));
    assertThat(repo.findAll(P, Map.class)).containsExactly(ROW);
  }

  private void assertRefusedAsInvalidText(Consumer<ProjectionRepository> write) {
    assertRefused(write, SQLDataException.class);
    assertThat(catchThrowable(() -> write.accept(repo)))
        .hasMessageContaining("half of a surrogate pair")
        .cause()
        .isInstanceOfSatisfying(
            SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("22P02"));
  }

  @Test
  void aWholePairWrittenAsAnEscapeAndHalfOfOneWrittenAsACharacterAreStored() {
    repo.save(P, "pair", Map.of("v", new RawValue("\"\\ud83d\\ude00\"")));
    repo.save(P, "half", Map.of("v", "x\ud83d"));

    assertThat(repo.findById(P, "pair", Map.class)).contains(Map.of("v", "\ud83d\ude00"));
    assertThat(repo.findById(P, "half", Map.class)).contains(Map.of("v", "x?"));
  }

  /** The batch fails with the refusal its updater caught, also after a further write. */
  @Test
  void aBatchThatCaughtTheRefusalOfARowIsPoison() {
    List<Consumer<ProjectionRepository>> refused =
        List.of(
            tx -> tx.save(P, TOO_LONG, ROW), tx -> tx.saveAll(P, Map.of("a", ROW, TOO_LONG, ROW)));
    List<Consumer<ProjectionRepository>> further =
        List.of(tx -> tx.save(P, "later", ROW), tx -> tx.saveAll(P, Map.of()));
    for (var write : refused) {
      for (var later : List.of(List.<Consumer<ProjectionRepository>>of(), further)) {
        Throwable failure =
            catchThrowable(
                () ->
                    batch(
                        tx -> {
                          assertThat(catchThrowable(() -> write.accept(tx))).isNotNull();
                          for (var next : later) {
                            assertPoison(catchThrowable(() -> next.accept(tx)));
                          }
                        }));
        assertPoison(failure);
      }
    }
  }

  @Test
  void aReadModelTheMapperCannotWriteIsPoison() {
    assertUnwritable(
        repo,
        Map.of("v", new Object()),
        InvalidDefinitionException.class,
        ProjectionErrorClass.POISON);
  }

  /** The crypto layer's failure stays in the cause chain, so it decides. */
  @Test
  void aReadModelThatCannotBeEncryptedIsClassifiedByTheCryptoFailure() {
    assertUnwritable(
        encryptingWith(new CryptoOperationException("key store down")),
        new Secret("s", "a@example.com"),
        CryptoOperationException.class,
        ProjectionErrorClass.TRANSIENT);
    assertUnwritable(
        encryptingWith(new SubjectForgottenException("subject forgotten")),
        new Secret("s", "a@example.com"),
        SubjectForgottenException.class,
        ProjectionErrorClass.POISON);
  }

  private record Secret(String id, @Encrypted(subjectId = "id") String email) {}

  private SqliteProjectionRepository encryptingWith(RuntimeException failure) {
    return new SqliteProjectionRepository(
        database,
        SqliteProjectionRepository.createObjectMapper(failingWith(failure), StreamRuneMetrics.NOOP),
        new SqliteReadModelCheckpoints(database));
  }

  private static void assertUnwritable(
      SqliteProjectionRepository target,
      Object readModel,
      Class<? extends Throwable> cause,
      ProjectionErrorClass expected) {
    for (Throwable refusal :
        List.of(
            catchThrowable(() -> target.save(P, "u", readModel)),
            catchThrowable(() -> target.save(P, "u", readModel, 0)),
            catchThrowable(() -> target.saveAll(P, Map.of("u", readModel))),
            catchThrowable(() -> firstBatch(target, tx -> tx.save(P, "u", readModel))),
            catchThrowable(
                () -> firstBatch(target, tx -> tx.saveAll(P, Map.of("u", readModel)))))) {
      assertThat(refusal)
          .isExactlyInstanceOf(ReadModelSerializationException.class)
          .hasCauseInstanceOf(JsonMappingException.class)
          .hasRootCauseInstanceOf(cause);
      assertThat(ProjectionErrorClassifier.DEFAULT.classify(refusal)).isEqualTo(expected);
    }
  }

  private static void firstBatch(
      SqliteProjectionRepository target, Consumer<ProjectionRepository> updater) {
    target.executeAtomically(P, List.of(), GlobalOffset.of(1), 0L, updater::accept, null);
  }

  private static CryptoEngine failingWith(RuntimeException failure) {
    return new CryptoEngine() {
      @Override
      public byte[] encrypt(SubjectId subjectId, byte[] plaintext) {
        throw failure;
      }

      @Override
      public byte[] decrypt(SubjectId subjectId, byte[] ciphertext) {
        throw failure;
      }

      @Override
      public void deleteKey(SubjectId subjectId) {}

      @Override
      public boolean isKeyAvailable(SubjectId subjectId) {
        return true;
      }
    };
  }

  @Test
  void aLockNotGrantedIsTransient() throws SQLException {
    try (Connection other = DriverManager.getConnection("jdbc:sqlite:" + file);
        Statement st = other.createStatement()) {
      st.execute("BEGIN IMMEDIATE");

      assertTransient(catchThrowable(() -> repo.save(P, "row", ROW)));
      assertTransient(catchThrowable(() -> repo.saveAll(P, Map.of("row", ROW))));
      assertTransient(catchThrowable(() -> repo.deleteAllById(P, List.of("row"))));
      assertTransient(catchThrowable(() -> batch(tx -> tx.save(P, "row", ROW))));

      st.execute("ROLLBACK");
    }
  }

  @Test
  void aMissingTableIsTransient() throws SQLException {
    execute("DROP TABLE classified_view");

    assertTransient(catchThrowable(() -> repo.save(P, "row", ROW)));
    assertTransient(catchThrowable(() -> repo.saveAll(P, Map.of("row", ROW))));
    assertTransient(catchThrowable(() -> batch(tx -> tx.save(P, "row", ROW))));
  }

  @ParameterizedTest
  @EnumSource(
      value = SQLiteErrorCode.class,
      names = {
        "SQLITE_CONSTRAINT",
        "SQLITE_CONSTRAINT_UNIQUE",
        "SQLITE_CONSTRAINT_CHECK",
        "SQLITE_CONSTRAINT_FOREIGNKEY",
        "SQLITE_CONSTRAINT_TRIGGER"
      })
  void everyConstraintCodeIsAnIntegrityViolation(SQLiteErrorCode code) {
    var driver = new SQLiteException("refused", code);

    assertThat((Throwable) SqliteDataFailures.translated(driver))
        .isExactlyInstanceOf(SQLIntegrityConstraintViolationException.class)
        .hasMessage("refused")
        .hasCause(driver)
        .isInstanceOfSatisfying(
            SQLException.class,
            e -> {
              assertThat(e.getSQLState()).isEqualTo("23000");
              assertThat(e.getErrorCode()).isEqualTo(19);
            });
  }

  @ParameterizedTest
  @EnumSource(
      value = SQLiteErrorCode.class,
      names = {"SQLITE_TOOBIG", "SQLITE_MISMATCH"})
  void aValueSqliteCannotStoreIsADataFailure(SQLiteErrorCode code) {
    var driver = new SQLiteException("refused", code);

    assertThat((Throwable) SqliteDataFailures.translated(driver))
        .isExactlyInstanceOf(SQLDataException.class)
        .hasMessage("refused")
        .hasCause(driver)
        .isInstanceOfSatisfying(
            SQLException.class,
            e -> {
              assertThat(e.getSQLState()).isEqualTo("22000");
              assertThat(e.getErrorCode()).isEqualTo(code.code);
            });
  }

  @ParameterizedTest
  @EnumSource(
      value = SQLiteErrorCode.class,
      names = {
        "SQLITE_ERROR",
        "SQLITE_BUSY",
        "SQLITE_BUSY_SNAPSHOT",
        "SQLITE_LOCKED",
        "SQLITE_FULL",
        "SQLITE_IOERR_WRITE",
        "SQLITE_READONLY",
        "SQLITE_CORRUPT"
      })
  void anyOtherCodeIsUnchanged(SQLiteErrorCode code) {
    var driver = new SQLiteException("failed", code);
    assertThat((Throwable) SqliteDataFailures.translated(driver)).isSameAs(driver);
  }

  @Test
  void anExceptionOfAnotherDriverIsUnchanged() {
    var other = new SQLException("no connection", null, 19);
    assertThat((Throwable) SqliteDataFailures.translated(other)).isSameAs(other);
  }

  private void assertRefused(
      Consumer<ProjectionRepository> write, Class<? extends SQLException> cause) {
    for (Throwable refusal :
        List.of(catchThrowable(() -> write.accept(repo)), catchThrowable(() -> batch(write)))) {
      assertThat(refusal)
          .isExactlyInstanceOf(EventStoreException.class)
          .hasCauseExactlyInstanceOf(cause);
      assertThat(ProjectionErrorClassifier.DEFAULT.classify(refusal))
          .isEqualTo(ProjectionErrorClass.POISON);
    }
  }

  private static void assertPoison(Throwable failure) {
    assertThat(failure).isInstanceOf(EventStoreException.class);
    assertThat(ProjectionErrorClassifier.DEFAULT.classify(failure))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  private static void assertTransient(Throwable failure) {
    assertThat(failure).isNotNull();
    assertThat(ProjectionErrorClassifier.DEFAULT.classify(failure))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  private void batch(Consumer<ProjectionRepository> updater) {
    repo.executeAtomically(
        P, List.of(), GlobalOffset.of(offset.incrementAndGet()), 0L, updater::accept, null);
  }

  private void execute(String sql) throws SQLException {
    try (Connection conn = TestDatabases.dataSource(file).getConnection();
        Statement st = conn.createStatement()) {
      st.execute(sql);
    }
  }
}
