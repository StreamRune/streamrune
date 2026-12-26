package org.streamrune.crypto.sqlite;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.test.CryptoKeyStoreContract;
import org.streamrune.test.CryptoKeyStoreMissingKeyContract;
import org.streamrune.test.CryptoKeyStoreSubjectContract;

/**
 * {@link SqliteCryptoEngine} against the shared key-store contract on a HikariCP pool of two
 * connections, the smallest StreamRune supports: the handle holds one for its writes, and no read
 * borrows a second connection while it holds one, so the concurrent cases queue for the write
 * connection and the one other connection instead of deadlocking.
 */
class SqliteCryptoEngineContractOnTheSmallestPoolTest extends CryptoKeyStoreContract {

  @TempDir static Path dir;

  private static HikariDataSource pool;
  private static SqliteDatabase database;

  @BeforeAll
  static void open() {
    pool = SqliteFiles.pool(dir.resolve("keys.db"), 2);
    database = SqliteFiles.migrated(pool);
  }

  @AfterAll
  static void close() {
    database.close();
    pool.close();
  }

  @Override
  protected CryptoEngine newEngine() {
    return SqliteCryptoEngine.builder().database(database).build();
  }

  @Override
  protected CryptoEngine sameKeysNewInstance(CryptoEngine engine) {
    return SqliteCryptoEngine.builder().database(database).build();
  }

  /** {@link CryptoKeyStoreSubjectContract} on the same engine. */
  @Nested
  class Subjects extends CryptoKeyStoreSubjectContract {
    @Override
    protected CryptoEngine newEngine() {
      return SqliteCryptoEngineContractOnTheSmallestPoolTest.this.newEngine();
    }
  }

  /** {@link CryptoKeyStoreMissingKeyContract} on the same engine. */
  @Nested
  class MissingKeys extends CryptoKeyStoreMissingKeyContract {
    @Override
    protected CryptoEngine newEngine() {
      return SqliteCryptoEngineContractOnTheSmallestPoolTest.this.newEngine();
    }
  }
}
