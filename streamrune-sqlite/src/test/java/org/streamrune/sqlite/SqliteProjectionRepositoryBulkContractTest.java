package org.streamrune.sqlite;

import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubjectId;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.test.ProjectionRepositoryBulkContract;
import org.streamrune.test.StorageFailure;

/**
 * The bulk contract on the SQLite repository, on the repository a batch hands out, and on the
 * repository itself called from an updater, where it joins the batch.
 */
class SqliteProjectionRepositoryBulkContractTest {

  @TempDir static Path dir;

  static final InMemoryCryptoEngine ENGINE = new InMemoryCryptoEngine();
  static SqliteDatabase database;
  static SqliteProjectionRepository repo;
  static int outages;

  @BeforeAll
  static void open() {
    database = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("bulk-contract.db")));
    database.migrate(SqliteSchemaSeries.READ_MODEL);
    repo = repositoryOn(database);
  }

  @AfterAll
  static void close() {
    database.close();
  }

  private static SqliteProjectionRepository repositoryOn(SqliteDatabase database) {
    return new SqliteProjectionRepository(
        database,
        SqliteProjectionRepository.createObjectMapper(ENGINE, StreamRuneMetrics.NOOP),
        new SqliteReadModelCheckpoints(database));
  }

  private abstract static class OnSqlite extends ProjectionRepositoryBulkContract {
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
      ENGINE.deleteKey(SubjectId.of(subjectId));
    }
  }

  @Nested
  class Repository extends OnSqlite {
    @Override
    protected boolean runsEachCallInOneTransaction() {
      return true;
    }

    @Override
    protected boolean supportsStorageOutage() {
      return true;
    }

    @Override
    protected ProjectionRepository storeWithFailingStorage(StorageFailure kind) {
      var outage = StorageOutages.readModelDatabase(dir.resolve("outage-" + outages++ + ".db"));
      var failing = repositoryOn(outage.database());
      outage.begin(kind);
      return failing;
    }
  }

  @Nested
  class TransactionScopedView extends OnSqlite {
    @Override
    protected boolean runsInBatch() {
      return true;
    }
  }

  @Nested
  class RepositoryJoiningTheBatch extends OnSqlite {
    @Override
    protected boolean runsInBatch() {
      return true;
    }

    @Override
    protected void inBatch(ProjectionName name, Consumer<ProjectionRepository> work) {
      repo.executeReplay(name, List.of(), handed -> work.accept(repo));
    }
  }
}
