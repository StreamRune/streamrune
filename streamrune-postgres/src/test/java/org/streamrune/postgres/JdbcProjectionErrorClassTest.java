package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.streamrune.core.projection.ProjectionErrorClass.POISON;
import static org.streamrune.core.projection.ProjectionErrorClass.TRANSIENT;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.exc.InvalidDefinitionException;
import com.fasterxml.jackson.databind.util.RawValue;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.jdbc.AutoSave;
import org.streamrune.core.ReadModelSerializationException;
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
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * What {@link ProjectionErrorClassifier#DEFAULT} makes of a failed write of a PostgreSQL read
 * model: a row the database refuses is poison, a lock not granted is transient. Each write is
 * checked on the repository itself and on the one a batch hands to its updater.
 */
@Testcontainers
class JdbcProjectionErrorClassTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_error_class");

  private static final ProjectionName P = ProjectionName.of("classified");
  private static final Map<String, Object> ROW = Map.of("v", "ok");

  static PGSimpleDataSource dataSource;
  static JdbcProjectionRepository repo;

  @BeforeAll
  static void open() throws SQLException {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    dataSource.setOptions("-c lock_timeout=200ms");
    ReadModelTestSchema.apply(dataSource);
    repo = new JdbcProjectionRepository(dataSource);
    repo.save(P, "row", ROW);
    try (Connection conn = dataSource.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("ALTER TABLE classified_view ADD CHECK (data ->> 'v' <> 'refused')");
    }
  }

  @Test
  void aRowThatBreaksACheckIsPoison() {
    assertClassified(tx -> tx.save(P, "row", Map.of("v", "refused")), POISON, "23514");
    assertClassified(tx -> tx.save(P, "row", Map.of("v", "refused"), 0), POISON, "23514");
    assertClassified(
        tx -> tx.saveAll(P, Map.of("a", ROW, "row", Map.of("v", "refused"))), POISON, "23514");
  }

  @Test
  void aValueTheColumnCannotHoldIsPoison() {
    assertClassified(tx -> tx.save(P, "x".repeat(256), ROW), POISON, "22001");
    assertClassified(tx -> tx.saveAll(P, Map.of("a", ROW, "x".repeat(256), ROW)), POISON, "22001");
  }

  @Test
  void aStringHoldingUPlus0000IsPoison() {
    assertClassified(tx -> tx.save(P, "nul", Map.of("v", "\u0000")), POISON, "22P05");
    assertClassified(
        tx -> tx.saveAll(P, Map.of("a", ROW, "nul", Map.of("v", "\u0000"))), POISON, "22P05");
  }

  @Test
  void halfOfASurrogatePairWrittenAsAnEscapeIsPoison() {
    var half = Map.of("v", new RawValue("\"x\\ud83d\""));
    assertClassified(tx -> tx.save(P, "half", half), POISON, "22P02");
    assertClassified(tx -> tx.save(P, "row", half, 0), POISON, "22P02");
    assertClassified(tx -> tx.saveAll(P, Map.of("a", ROW, "half", half)), POISON, "22P02");
    var name = new RawValue("{\"\\ude00\":1}");
    assertClassified(tx -> tx.save(P, "half", name), POISON, "22P02");
  }

  @Test
  void aReadModelTheMapperCannotWriteIsPoison() {
    assertUnwritable(repo, Map.of("v", new Object()), InvalidDefinitionException.class, POISON);
  }

  /** The crypto layer's failure stays in the cause chain, so it decides. */
  @Test
  void aReadModelThatCannotBeEncryptedIsClassifiedByTheCryptoFailure() {
    assertUnwritable(
        encryptingWith(new CryptoOperationException("key store down")),
        new Secret("s", "a@example.com"),
        CryptoOperationException.class,
        TRANSIENT);
    assertUnwritable(
        encryptingWith(new SubjectForgottenException("subject forgotten")),
        new Secret("s", "a@example.com"),
        SubjectForgottenException.class,
        POISON);
  }

  private record Secret(String id, @Encrypted(subjectId = "id") String email) {}

  private static JdbcProjectionRepository encryptingWith(RuntimeException failure) {
    return new JdbcProjectionRepository(
        dataSource, JdbcProjectionRepository.createObjectMapper(failingWith(failure)));
  }

  private static void assertUnwritable(
      JdbcProjectionRepository target,
      Object readModel,
      Class<? extends Throwable> cause,
      ProjectionErrorClass expected) {
    for (Throwable refusal :
        List.of(
            catchThrowable(() -> target.save(P, "u", readModel)),
            catchThrowable(() -> target.save(P, "u", readModel, 0)),
            catchThrowable(() -> target.saveAll(P, Map.of("u", readModel))),
            catchThrowable(() -> inBatch(target, tx -> tx.save(P, "u", readModel))),
            catchThrowable(() -> inBatch(target, tx -> tx.saveAll(P, Map.of("u", readModel)))))) {
      assertThat(refusal)
          .isExactlyInstanceOf(ReadModelSerializationException.class)
          .hasCauseInstanceOf(JsonMappingException.class)
          .hasRootCauseInstanceOf(cause);
      assertThat(ProjectionErrorClassifier.DEFAULT.classify(refusal)).isEqualTo(expected);
    }
  }

  private static void inBatch(
      JdbcProjectionRepository target, Consumer<ProjectionRepository> updater) {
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
    try (Connection other = dataSource.getConnection();
        Statement st = other.createStatement()) {
      other.setAutoCommit(false);
      st.execute("SELECT 1 FROM classified_view WHERE id = 'row' FOR UPDATE");

      assertClassified(tx -> tx.save(P, "row", ROW), TRANSIENT, "55P03");
      assertClassified(tx -> tx.delete(P, "row"), TRANSIENT, "55P03");
      assertClassified(tx -> tx.saveAll(P, Map.of("row", ROW)), TRANSIENT, "55P03");
      assertClassified(tx -> tx.deleteAllById(P, List.of("row")), TRANSIENT, "55P03");

      other.rollback();
    }
  }

  /**
   * The driver attaches the failure that aborted the transaction to each 25P02 after it, so a batch
   * that caught the refusal of a row is poison like the refusal itself, however many statements
   * failed in between.
   */
  @Test
  void aBatchThatCaughtTheRefusalOfARowIsPoison() {
    assertCaught(tx -> tx.save(P, "row", Map.of("v", "refused")), "23514", POISON);
    assertCaught(tx -> tx.save(P, "nul", Map.of("v", "\u0000")), "22P05", POISON);
    assertCaught(tx -> tx.saveAll(P, Map.of("nul", Map.of("v", "\u0000"))), "22P05", POISON);
  }

  /**
   * With {@code autosave=always} the driver sets a savepoint before each statement and returns to
   * it after a failure, so the transaction of a batch lives on after a refusal it caught.
   */
  @Test
  void withTheDriversAutosave_aBatchThatCaughtTheRefusalOfARowCommitsTheRest() throws Exception {
    var autosaving = new PGSimpleDataSource();
    autosaving.setUrl(PG.getJdbcUrl());
    autosaving.setUser(PG.getUsername());
    autosaving.setPassword(PG.getPassword());
    autosaving.setAutosave(AutoSave.ALWAYS);
    var batches = new JdbcProjectionRepository(autosaving);
    var name = ProjectionName.of("autosaved");
    batches.save(name, "row", ROW);
    try (Connection conn = dataSource.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("ALTER TABLE autosaved_view ADD CHECK (data ->> 'v' <> 'refused')");
    }

    batches.executeAtomically(
        name,
        List.of(),
        GlobalOffset.of(1),
        0L,
        tx -> {
          tx.save(name, "before", ROW);
          assertThat(catchThrowable(() -> tx.save(name, "row", Map.of("v", "refused"))))
              .rootCause()
              .isInstanceOfSatisfying(
                  SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23514"));
          tx.save(name, "after", ROW);
        },
        null);

    assertThat(new PostgresReadModelCheckpoints(autosaving).getLastOffset(name))
        .isEqualTo(GlobalOffset.of(1));
    for (String id : List.of("before", "row", "after")) {
      assertThat(batches.findById(name, id, Map.class)).contains(ROW);
    }
  }

  @Test
  void aBatchThatCaughtALockNotGrantedIsTransient() throws SQLException {
    try (Connection other = dataSource.getConnection();
        Statement st = other.createStatement()) {
      other.setAutoCommit(false);
      st.execute("SELECT 1 FROM classified_view WHERE id = 'row' FOR UPDATE");

      assertCaught(tx -> tx.save(P, "row", ROW), "55P03", TRANSIENT);

      other.rollback();
    }
  }

  private static void assertCaught(
      Consumer<ProjectionRepository> firstFailure, String sqlState, ProjectionErrorClass expected) {
    List<Consumer<ProjectionRepository>> laterOnes =
        List.of(
            tx -> tx.findById(P, "row", Map.class),
            tx -> tx.save(P, "later", ROW),
            tx -> tx.findAllById(P, List.of(), Map.class),
            tx -> tx.saveAll(P, Map.of()),
            tx -> tx.deleteAllById(P, List.of()));
    for (var later : List.of(List.<Consumer<ProjectionRepository>>of(), laterOnes)) {
      Throwable failure =
          catchThrowable(
              () ->
                  repo.executeAtomically(
                      P,
                      List.of(),
                      GlobalOffset.of(1),
                      0L,
                      tx -> {
                        assertThat(catchThrowable(() -> firstFailure.accept(tx))).isNotNull();
                        for (var statement : later) {
                          Throwable aborted = catchThrowable(() -> statement.accept(tx));
                          assertThat(aborted)
                              .cause()
                              .isInstanceOfSatisfying(
                                  SQLException.class,
                                  e -> assertThat(e.getSQLState()).isEqualTo("25P02"));
                          assertThat(ProjectionErrorClassifier.DEFAULT.classify(aborted))
                              .isEqualTo(expected);
                        }
                      },
                      null));

      assertThat(failure)
          .cause()
          .isInstanceOfSatisfying(
              SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("25P02"));
      assertThat(failure)
          .rootCause()
          .isInstanceOfSatisfying(
              SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo(sqlState));
      assertThat(ProjectionErrorClassifier.DEFAULT.classify(failure)).isEqualTo(expected);
    }
  }

  private static void assertClassified(
      Consumer<ProjectionRepository> write, ProjectionErrorClass expected, String sqlState) {
    for (Throwable failure :
        List.of(
            catchThrowable(() -> write.accept(repo)), catchThrowable(() -> inBatch(repo, write)))) {
      assertThat(failure)
          .rootCause()
          .isInstanceOfSatisfying(
              SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo(sqlState));
      assertThat(ProjectionErrorClassifier.DEFAULT.classify(failure)).isEqualTo(expected);
    }
  }
}
