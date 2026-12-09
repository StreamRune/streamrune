package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link SqliteTransactions#inErasureTransaction} and {@link SqliteTransactions#truncateWal}: what
 * an erasure deletes leaves the database file, the {@code -wal} file and a backup taken after the
 * truncation, on the write connection of an open handle and on a connection a closed handle
 * borrows; a connection without {@code secure_delete=ON} is refused before anything is written; and
 * a read that holds the {@code -wal} file makes the truncation give up after its short bound, while
 * the store writes go on, until a later truncation completes it.
 */
class SqliteErasureTransactionTest {

  private static final Logger LOG = LoggerFactory.getLogger(SqliteErasureTransactionTest.class);

  private static final SecureRandom RANDOM = new SecureRandom();

  @TempDir Path dir;

  private final List<AutoCloseable> resources = new ArrayList<>();

  @AfterEach
  void close() throws Exception {
    for (AutoCloseable resource : resources.reversed()) {
      resource.close();
    }
  }

  @Test
  void anErasureLeavesNoByteOfTheDeletedRowInTheFilesOrInABackupTakenAfterIt() throws Exception {
    Path file = dir.resolve("erase.db");
    SqliteDatabase database = open(pool(file, ""));
    List<byte[]> secrets = fortySecrets(database);

    int deleted = erase(database, 20);
    boolean truncated = SqliteTransactions.truncateWal(database, LOG, "test truncation");

    assertThat(deleted).isEqualTo(1);
    assertThat(truncated).isTrue();
    assertGone(file, secrets.get(20));
    Path backup = dir.resolve("backup.db");
    try (Connection conn = database.dataSource().getConnection();
        Statement st = conn.createStatement()) {
      st.executeUpdate("backup to " + backup);
    }
    assertThat(indexOf(Files.readAllBytes(backup), secrets.get(20))).isEqualTo(-1);
    assertThat(indexOf(Files.readAllBytes(backup), secrets.get(19)))
        .as("the rows the erasure kept are in the backup")
        .isNotEqualTo(-1);
  }

  /**
   * A closed handle's erasure runs on a connection borrowed for it ({@link
   * SqliteDatabase#sharedWriter()} finds no open handle on the file), with the same outcome.
   */
  @Test
  void anErasureOfAClosedHandleRunsOnABorrowedConnectionWithTheSameOutcome() throws Exception {
    Path file = dir.resolve("closed.db");
    HikariDataSource pool = pool(file, "");
    SqliteDatabase database = SqliteDatabase.open(pool);
    List<byte[]> secrets = fortySecrets(database);
    database.close();

    assertThat(erase(database, 7)).isEqualTo(1);
    assertThat(SqliteTransactions.truncateWal(database, LOG, "test truncation")).isTrue();

    assertGone(file, secrets.get(7));
  }

  /**
   * The write connection runs without {@code secure_delete} (an application that changed it on a
   * connection of its pool): the erasure is refused before its transaction begins, and the row
   * stays.
   */
  @Test
  void anErasureOnAConnectionWithoutSecureDeleteIsRefusedBeforeItWrites() throws Exception {
    Path file = dir.resolve("off.db");
    SqliteDatabase database = open(pool(file, ""));
    fortySecrets(database);
    onWriteConnection(database, conn -> execute(conn, "PRAGMA secure_delete = OFF"));

    assertThatThrownBy(() -> erase(database, 3))
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessage(
            "The SQLite connection setting secure_delete is OFF, but StreamRune requires"
                + " secure_delete=ON, so that SQLite overwrites what it deletes and an erased row"
                + " does not stay in its page. Set it in the connection"
                + " properties of the DataSource (for example secure_delete=true as a JDBC URL"
                + " parameter or a sqlite-jdbc SQLiteConfig property).");

    assertThat(rows(database)).isEqualTo(40);
  }

  /**
   * A read transaction opened before the erasure keeps reading the {@code -wal} file. The erasure
   * commits; the truncation gives up after its bound, far below {@code busy_timeout} (5 s), and
   * restores the write connection's {@code busy_timeout}; store writes run meanwhile. Once the read
   * has ended, the next truncation removes the erased bytes.
   */
  @Test
  void aReadHoldingTheWalMakesTheTruncationGiveUpSoonAndTheNextOneCompletesIt() throws Exception {
    Path file = dir.resolve("reader.db");
    SqliteDatabase database = open(pool(file, ""));
    List<byte[]> secrets = fortySecrets(database);
    try (Connection reader = TestDatabases.dataSource(file).getConnection();
        Statement st = reader.createStatement()) {
      st.execute("BEGIN");
      try (ResultSet rs = st.executeQuery("SELECT count(*) FROM secrets")) {
        rs.next();
      }

      assertThat(erase(database, 11)).as("the erasure commits").isOne();
      long started = System.nanoTime();
      boolean truncated = SqliteTransactions.truncateWal(database, LOG, "test truncation");
      long waitedMillis = (System.nanoTime() - started) / 1_000_000;

      assertThat(truncated).isFalse();
      assertThat(waitedMillis)
          .as("bounded by the truncation's wait, not by busy_timeout")
          .isLessThan(1_000);
      long busyTimeout = onWriteConnection(database, conn -> single(conn, "PRAGMA busy_timeout"));
      assertThat(busyTimeout)
          .as("the write connection's busy_timeout is restored")
          .isEqualTo(5_000);
      assertThat(erase(database, 12))
          .as("store writes go on while the read holds the file")
          .isOne();
      assertThat(rows(database)).isEqualTo(38);
      st.execute("COMMIT");
    }

    assertThat(SqliteTransactions.truncateWal(database, LOG, "test truncation")).isTrue();

    assertGone(file, secrets.get(11));
    assertGone(file, secrets.get(12));
  }

  private HikariDataSource pool(Path file, String settings) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(
        "jdbc:sqlite:file:" + file + "?" + TestDatabases.REQUIRED_SETTINGS + settings);
    config.setMaximumPoolSize(3);
    config.setPoolName("sqlite-erasure-test");
    HikariDataSource pool = new HikariDataSource(config);
    resources.add(pool);
    return pool;
  }

  private SqliteDatabase open(HikariDataSource pool) {
    SqliteDatabase database = SqliteDatabase.open(pool);
    resources.add(database);
    return database;
  }

  /** Forty rows of 32 random bytes each, ids 0 to 39, committed one write each. */
  private static List<byte[]> fortySecrets(SqliteDatabase database) throws SQLException {
    SqliteTransactions.inWriteTransaction(
        database,
        LOG,
        "test",
        conn -> execute(conn, "CREATE TABLE secrets (id INTEGER PRIMARY KEY, secret BLOB)"));
    List<byte[]> secrets = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      byte[] secret = new byte[32];
      RANDOM.nextBytes(secret);
      secrets.add(secret);
      int id = i;
      SqliteTransactions.inWriteTransaction(
          database,
          LOG,
          "test",
          conn -> {
            try (PreparedStatement ps =
                conn.prepareStatement("INSERT INTO secrets (id, secret) VALUES (?, ?)")) {
              ps.setInt(1, id);
              ps.setBytes(2, secret);
              return ps.executeUpdate();
            }
          });
    }
    return secrets;
  }

  private static int erase(SqliteDatabase database, int id) throws SQLException {
    return SqliteTransactions.inErasureTransaction(
        database,
        LOG,
        "test erasure",
        conn -> {
          try (PreparedStatement ps = conn.prepareStatement("DELETE FROM secrets WHERE id = ?")) {
            ps.setInt(1, id);
            return ps.executeUpdate();
          }
        });
  }

  private static long rows(SqliteDatabase database) throws SQLException {
    try (Connection conn = database.dataSource().getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("SELECT count(*) FROM secrets")) {
      rs.next();
      return rs.getLong(1);
    }
  }

  /** Neither the database file nor its {@code -wal} file holds {@code secret}. */
  private static void assertGone(Path file, byte[] secret) throws Exception {
    assertThat(indexOf(Files.readAllBytes(file), secret))
        .as("the deleted bytes in the database file")
        .isEqualTo(-1);
    Path wal = Path.of(file + "-wal");
    if (Files.exists(wal)) {
      assertThat(Files.size(wal)).as("the -wal file is truncated").isZero();
    }
  }

  private static <T> T onWriteConnection(SqliteDatabase database, SqliteTransactions.Work<T> work)
      throws SQLException {
    return database.writer().onWriteConnection(LOG, "test", work);
  }

  private static long single(Connection conn, String sql) throws SQLException {
    try (Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static Void execute(Connection conn, String sql) throws SQLException {
    try (Statement st = conn.createStatement()) {
      st.execute(sql);
    }
    return null;
  }

  static int indexOf(byte[] haystack, byte[] needle) {
    outer:
    for (int i = 0; i <= haystack.length - needle.length; i++) {
      for (int j = 0; j < needle.length; j++) {
        if (haystack[i + j] != needle[j]) {
          continue outer;
        }
      }
      return i;
    }
    return -1;
  }
}
