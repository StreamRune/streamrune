package org.streamrune.crypto.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.sqlite.SqliteProjectionRepository;
import org.streamrune.sqlite.SqliteReadModelCheckpoints;
import org.streamrune.sqlite.SqliteSchemaSeries;
import org.streamrune.test.ProjectionRepositoryBulkContract;

/**
 * The bulk calls of the read-model repository over {@code @Encrypted} read models whose keys live
 * in the same file, so a key is minted under the write lock the rows need. A call outside a batch
 * encrypts before it takes the lock; a call inside one mints on the batch's transaction. With
 * either order reversed the mint would be refused or would wait {@code busy_timeout}.
 */
class SqliteCryptoBulkReadModelsTest {

  private static final ProjectionName P = ProjectionName.of("customers");

  /** A read model carrying one {@code @Encrypted} PII field keyed off {@code customerId}. */
  record CustomerView(String customerId, @Encrypted(subjectId = "customerId") String email) {
    @JsonCreator
    CustomerView(
        @JsonProperty("customerId") String customerId, @JsonProperty("email") String email) {
      this.customerId = customerId;
      this.email = email;
    }
  }

  private static SqliteDatabase migrated(DataSource dataSource) {
    var database = SqliteDatabase.open(dataSource);
    database.migrate(SqliteSchemaSeries.READ_MODEL);
    database.migrate(SqliteSchemaSeries.CRYPTO);
    return database;
  }

  private static SqliteProjectionRepository repository(
      SqliteDatabase database, CryptoEngine engine) {
    return new SqliteProjectionRepository(
        database,
        SqliteProjectionRepository.createObjectMapper(engine, StreamRuneMetrics.NOOP),
        new SqliteReadModelCheckpoints(database));
  }

  private static Map<String, CustomerView> views(String... ids) {
    var views = new java.util.LinkedHashMap<String, CustomerView>();
    for (String id : ids) {
      views.put(id, new CustomerView(id, id + "@example.com"));
    }
    return views;
  }

  // ---- the contract, on the smallest pool ----

  /** The engine as the integrations wire it, behind its cache, on a pool of two connections. */
  @TestInstance(TestInstance.Lifecycle.PER_CLASS)
  private abstract static class OnTheSmallestPool extends ProjectionRepositoryBulkContract {

    private HikariDataSource pool;
    private SqliteDatabase database;
    private CryptoEngine engine;
    private SqliteProjectionRepository repo;

    @BeforeAll
    void open(@TempDir Path dir) {
      pool = SqliteFiles.pool(dir.resolve("contract.db"), 2);
      database = migrated(pool);
      engine =
          CachedCryptoEngine.builder()
              .delegate(SqliteCryptoEngine.builder().database(database).build())
              .build();
      repo = SqliteCryptoBulkReadModelsTest.repository(database, engine);
    }

    @AfterAll
    void close() {
      database.close();
      pool.close();
    }

    @Override
    protected ProjectionRepository repository() {
      return repo;
    }

    @Override
    protected boolean supportsBatches() {
      return true;
    }

    @Override
    protected void inBatch(ProjectionName name, Consumer<ProjectionRepository> work) {
      repo.executeReplay(name, List.of(), work::accept);
    }

    @Override
    protected boolean encryptsReadModels() {
      return true;
    }

    @Override
    protected void forgetSubject(String subjectId) {
      engine.deleteKey(SubjectId.of(subjectId));
    }
  }

  @Nested
  class Repository extends OnTheSmallestPool {
    @Override
    protected boolean runsEachCallInOneTransaction() {
      return true;
    }
  }

  @Nested
  class TransactionScopedView extends OnTheSmallestPool {
    @Override
    protected boolean runsInBatch() {
      return true;
    }
  }

  // ---- the write lock ----

  @TempDir Path dir;
  private SqliteDatabase database;

  @AfterEach
  void close() {
    if (database != null) {
      database.close();
    }
  }

  private static long commits(RecordingDataSource recording) {
    return recording.calls().stream().filter(call -> call.call().equals("execute COMMIT")).count();
  }

  /** The rows are one commit; each subject without a key adds the commit of its key before it. */
  @Test
  void aSaveAllCommitsOncePlusOncePerKeyItMints() throws Exception {
    var recording = new RecordingDataSource(SqliteFiles.dataSource(dir.resolve("commits.db")));
    database = migrated(recording);
    var repo = repository(database, SqliteCryptoEngine.builder().database(database).build());
    repo.saveAll(P, views("existing")); // creates the table and one key

    recording.resetRecording();
    repo.saveAll(P, views("existing", "new-1", "new-2"));
    assertThat(commits(recording)).isEqualTo(3);

    recording.resetRecording();
    repo.saveAll(P, views("existing", "new-1", "new-2"));
    assertThat(commits(recording)).isEqualTo(1);

    assertThat(repo.findAllById(P, List.of("new-1", "new-2", "existing"), CustomerView.class))
        .isEqualTo(views("existing", "new-1", "new-2"));
    assertThat(SqliteFiles.query(database.dataSource(), "SELECT data FROM customers_view"))
        .hasSize(3)
        .noneMatch(row -> row.toString().contains("@example.com"));
  }

  /** With 300 ms of busy_timeout, a mint that waited for the batch's lock would fail the batch. */
  @Test
  void keysMintedByASaveAllInABatchShareItsTransaction() throws Exception {
    var recording =
        new RecordingDataSource(
            SqliteFiles.dataSource(dir.resolve("batch.db"), "busy_timeout=300"));
    database = migrated(recording);
    var repo = repository(database, SqliteCryptoEngine.builder().database(database).build());
    repo.prepareReadModel(P);

    assertThatThrownBy(
            () ->
                repo.executeReplay(
                    P,
                    List.of(),
                    tx -> {
                      tx.saveAll(P, views("a", "b"));
                      throw new IllegalStateException("after the mints");
                    }))
        .isExactlyInstanceOf(IllegalStateException.class);
    assertThat(SqliteFiles.query(database.dataSource(), "SELECT count(*) FROM encryption_keys"))
        .containsExactly(List.of(0));

    recording.resetRecording();
    repo.executeReplay(
        P,
        List.of(),
        tx -> {
          tx.saveAll(P, views("a", "b"));
          assertThat(tx.findAllById(P, List.of("a", "b"), CustomerView.class))
              .isEqualTo(views("a", "b"));
        });
    assertThat(commits(recording)).isEqualTo(1);
    assertThat(repo.findAllById(P, List.of("a", "b"), CustomerView.class))
        .isEqualTo(views("a", "b"));
  }

  /**
   * With the keys in another file, a batch mints them there while it holds the lock of its own
   * file: the keys commit on their own and stay when the batch rolls back.
   */
  @Test
  void aBatchMintsItsKeysInAnotherFile() throws Exception {
    database = migrated(SqliteFiles.dataSource(dir.resolve("rows.db"), "busy_timeout=300"));
    try (var keys = migrated(SqliteFiles.dataSource(dir.resolve("keys.db"), "busy_timeout=300"))) {
      var repo = repository(database, SqliteCryptoEngine.builder().database(keys).build());

      assertThatThrownBy(
              () ->
                  repo.executeReplay(
                      P,
                      List.of(),
                      tx -> {
                        tx.saveAll(P, views("a", "b"));
                        throw new IllegalStateException("after the mints");
                      }))
          .isExactlyInstanceOf(IllegalStateException.class);
      assertThat(repo.findAll(P, CustomerView.class)).isEmpty();
      assertThat(SqliteFiles.query(keys.dataSource(), "SELECT count(*) FROM encryption_keys"))
          .containsExactly(List.of(2));

      repo.executeReplay(
          P,
          List.of(),
          tx -> {
            tx.saveAll(P, views("a", "b", "c"));
            assertThat(tx.findAllById(P, List.of("a", "b", "c"), CustomerView.class))
                .isEqualTo(views("a", "b", "c"));
            tx.deleteAllById(P, List.of("c"));
          });
      assertThat(repo.findAllById(P, List.of("a", "b", "c"), CustomerView.class))
          .isEqualTo(views("a", "b"));
      assertThat(SqliteFiles.query(keys.dataSource(), "SELECT count(*) FROM encryption_keys"))
          .containsExactly(List.of(3));
    }
    assertThat(SqliteFiles.query(database.dataSource(), "SELECT count(*) FROM encryption_keys"))
        .containsExactly(List.of(0));
  }

  /** The keys of a call whose rows roll back stay, as the key of a failed single save does. */
  @Test
  void aSaveAllThatRollsBackKeepsTheKeysItMinted_andTheRepetitionUsesThem() throws Exception {
    database = migrated(SqliteFiles.dataSource(dir.resolve("failed.db")));
    var repo = repository(database, SqliteCryptoEngine.builder().database(database).build());

    assertThatThrownBy(() -> repo.saveAll(P, views("a", "z".repeat(256))))
        .isInstanceOf(EventStoreException.class);
    assertThat(repo.findAll(P, CustomerView.class)).isEmpty();
    assertThat(SqliteFiles.query(database.dataSource(), "SELECT count(*) FROM encryption_keys"))
        .containsExactly(List.of(2));

    repo.saveAll(P, views("a"));
    assertThat(repo.findAllById(P, List.of("a"), CustomerView.class)).isEqualTo(views("a"));
    assertThat(SqliteFiles.query(database.dataSource(), "SELECT count(*) FROM encryption_keys"))
        .containsExactly(List.of(2));
  }
}
