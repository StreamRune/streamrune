package org.streamrune.crypto.sqlite;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.JdbcForgottenSubjects;
import org.streamrune.crypto.JdbcSubjectKeyStore;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.sqlite.SqliteSchemaSeries;

/**
 * What an erasure leaves of the erased key on disk. The key bytes are looked for in the database
 * file, in its {@code -wal} file and in copies taken after the erasure with the two backup tools
 * the SQLite guide names (the online backup API and {@code VACUUM INTO}); every 32-byte window of a
 * copy is also tried as the AES key of the forgotten subject's ciphertext. The key sits between
 * twenty keys minted before it and twenty after it, so where it lands in its page is no accident.
 */
class SqliteCryptoErasedKeyRemanenceTest {

  private static final SubjectId SUBJECT = SubjectId.of("customer-42");

  @TempDir Path dir;

  private final List<AutoCloseable> resources = new ArrayList<>();

  @AfterEach
  void close() throws Exception {
    for (AutoCloseable resource : resources.reversed()) {
      resource.close();
    }
  }

  @Test
  void theErasedKeyIsInNoFileOfTheDatabaseAndInNoCopyTakenAfterTheErasure() throws Exception {
    Path file = dir.resolve("app.db");
    HikariDataSource pool = pool(file, "");
    SqliteCryptoEngine engine = engine(pool);
    Minted minted = mintAround(engine, pool);

    engine.deleteKey(SUBJECT);

    assertThatThrownBy(() -> engine.decrypt(SUBJECT, minted.ciphertext()))
        .isInstanceOf(KeyNotFoundException.class);
    assertNotOnDisk(file, minted);
    Path online = dir.resolve("online-backup.db");
    Path vacuumed = dir.resolve("vacuum-into.db");
    try (Connection conn = pool.getConnection();
        Statement st = conn.createStatement()) {
      st.executeUpdate("backup to " + online);
      st.execute("VACUUM INTO '" + vacuumed + "'");
    }
    for (Path copy : List.of(online, vacuumed)) {
      byte[] image = Files.readAllBytes(copy);
      assertThat(indexOf(image, minted.key())).as("the erased key in %s", copy).isEqualTo(-1);
      assertThat(carve(image, minted.ciphertext()))
          .as("the forgotten subject's value decrypted with a window of %s", copy)
          .isNull();
    }
    assertThat(engine.decrypt(SubjectId.of("bystander-20"), minted.bystander()))
        .as("the other subjects' keys stay")
        .isEqualTo("x".getBytes(UTF_8));
  }

  /**
   * Crash point: the erasure committed, and the process died before the {@code -wal} file was
   * truncated. The files as the crash left them (copied while the erasure's connection is still
   * open) hold the erased key. After the restart the rerun of the erasure deletes nothing, keeps
   * the first erasure's tombstone and generation, and leaves the key in no file.
   */
  @Test
  void anErasureThatDiedBeforeTheTruncationIsCompletedByItsRerunAfterARestart() throws Exception {
    Path file = dir.resolve("crash.db");
    HikariDataSource pool = pool(file, "");
    SqliteCryptoEngine engine = engine(pool);
    Minted minted = mintAround(engine, pool);
    SqliteCryptoDialect dialect = new SqliteCryptoDialect(Clock.systemUTC());
    JdbcSubjectKeyStore keys =
        new JdbcSubjectKeyStore(
            SqliteCryptoEngine.DEFAULT_TABLE_NAME,
            dialect,
            new JdbcForgottenSubjects(dialect),
            () -> {});
    Path restarted = dir.resolve("restart");
    Files.createDirectories(restarted);
    try (Connection conn = pool.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("BEGIN IMMEDIATE");
      keys.eraseKey(conn, SUBJECT);
      st.execute("COMMIT");
      // The files at the instant the process dies: no checkpoint has run since the commit.
      Files.copy(file, restarted.resolve("crash.db"));
      Files.copy(Path.of(file + "-wal"), restarted.resolve("crash.db-wal"));
    }
    Path image = restarted.resolve("crash.db");
    assertThat(
            indexOf(Files.readAllBytes(Path.of(image + "-wal")), minted.key())
                + indexOf(Files.readAllBytes(image), minted.key()))
        .as("the crash leaves the erased key in the files")
        .isNotEqualTo(-2);
    HikariDataSource restartedPool = pool(image, "");
    SqliteCryptoEngine afterRestart = engine(restartedPool);
    List<List<Object>> tombstone =
        SqliteFiles.query(restartedPool, "SELECT forgotten_at FROM forgotten_subjects");

    afterRestart.deleteKey(SUBJECT);

    assertNotOnDisk(image, minted);
    assertThat(SqliteFiles.query(restartedPool, "SELECT forgotten_at FROM forgotten_subjects"))
        .as("one tombstone, the first erasure's")
        .isEqualTo(tombstone)
        .hasSize(1);
    assertThat(
            SqliteFiles.query(
                restartedPool, "SELECT max_erased_version FROM erased_key_generations"))
        .as("the destroyed generation is recorded once")
        .isEqualTo(List.of(List.of(1)));
    assertThatThrownBy(() -> afterRestart.decrypt(SUBJECT, minted.ciphertext()))
        .isInstanceOf(KeyNotFoundException.class);
  }

  /**
   * A read transaction holds the {@code -wal} file longer than {@code busy_timeout}: the erasure
   * commits (the key is gone for the engine) and fails, saying so; once the read ends, its rerun
   * truncates the file.
   */
  @Test
  void anErasureWhoseWalStaysInUseFailsAfterItsCommitAndItsRerunCompletesIt() throws Exception {
    Path file = dir.resolve("reader.db");
    HikariDataSource pool = pool(file, "&busy_timeout=200");
    SqliteCryptoEngine engine = engine(pool);
    Minted minted = mintAround(engine, pool);
    try (Connection reader = SqliteFiles.dataSource(file).getConnection();
        Statement st = reader.createStatement()) {
      st.execute("BEGIN");
      try (ResultSet rs = st.executeQuery("SELECT count(*) FROM encryption_keys")) {
        rs.next();
      }

      assertThatThrownBy(() -> engine.deleteKey(SUBJECT))
          .isExactlyInstanceOf(CryptoOperationException.class)
          .hasMessage(
              "The erasure of subject "
                  + SUBJECT.redacted()
                  + " committed: its key is deleted and its values read as [REDACTED]. But"
                  + " SQLite could not truncate the database's -wal file within busy_timeout,"
                  + " because another connection kept using it (a long read, for example), so"
                  + " the file can still hold the erased key. Call the erasure again: it deletes"
                  + " nothing more and truncates the file.");
      assertThatThrownBy(() -> engine.decrypt(SUBJECT, minted.ciphertext()))
          .isInstanceOf(KeyNotFoundException.class);
      st.execute("COMMIT");
    }

    engine.deleteKey(SUBJECT);

    assertNotOnDisk(file, minted);
    assertThat(SqliteFiles.query(pool, "SELECT count(*) FROM forgotten_subjects"))
        .isEqualTo(List.of(List.of(1)));
  }

  /**
   * The pool hands out connections without {@code secure_delete} after the one {@link
   * SqliteDatabase#open} checked: the erasure is refused before it writes, and the key stays.
   */
  @Test
  void anErasureOnAConnectionWithoutSecureDeleteIsRefusedAndTheKeyStays() throws Exception {
    Path file = dir.resolve("off.db");
    AtomicInteger borrowed = new AtomicInteger();
    DataSource checkedOnce = secureDeleteOffAfterTheFirst(SqliteFiles.dataSource(file), borrowed);
    SqliteDatabase database = SqliteDatabase.open(checkedOnce);
    resources.add(database);
    database.migrate(SqliteSchemaSeries.CRYPTO);
    SqliteCryptoEngine engine = SqliteCryptoEngine.builder().database(database).build();
    byte[] ciphertext = engine.encrypt(SUBJECT, "alice@example.com".getBytes(UTF_8));

    assertThatThrownBy(() -> engine.deleteKey(SUBJECT))
        .isExactlyInstanceOf(CryptoOperationException.class)
        .hasMessage("Failed to delete key for subject: " + SUBJECT.redacted())
        .cause()
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessageContaining("secure_delete is OFF");

    assertThat(engine.decrypt(SUBJECT, ciphertext)).isEqualTo("alice@example.com".getBytes(UTF_8));
    assertThat(borrowed.get()).isGreaterThan(1);
  }

  private record Minted(byte[] key, byte[] ciphertext, byte[] bystander) {}

  /**
   * Twenty bystander keys, the subject's key with one value under it, twenty more bystander keys.
   */
  private static Minted mintAround(SqliteCryptoEngine engine, DataSource dataSource)
      throws Exception {
    byte[] bystander = null;
    for (int i = 0; i < 20; i++) {
      bystander = engine.encrypt(SubjectId.of("bystander-" + i), "x".getBytes(UTF_8));
    }
    byte[] ciphertext = engine.encrypt(SUBJECT, "alice@example.com".getBytes(UTF_8));
    byte[] key = keyOf(dataSource);
    for (int i = 20; i < 40; i++) {
      byte[] value = engine.encrypt(SubjectId.of("bystander-" + i), "x".getBytes(UTF_8));
      if (i == 20) {
        bystander = value;
      }
    }
    return new Minted(key, ciphertext, bystander);
  }

  private HikariDataSource pool(Path file, String settings) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl("jdbc:sqlite:file:" + file + "?" + SqliteFiles.REQUIRED_SETTINGS + settings);
    config.setMaximumPoolSize(4);
    config.setConnectionTimeout(10_000);
    HikariDataSource pool = new HikariDataSource(config);
    resources.add(pool);
    return pool;
  }

  private SqliteCryptoEngine engine(HikariDataSource pool) {
    SqliteDatabase database = SqliteDatabase.open(pool);
    resources.add(database);
    database.migrate(SqliteSchemaSeries.CRYPTO);
    return SqliteCryptoEngine.builder().database(database).build();
  }

  /** Neither the database file nor its {@code -wal} file holds the erased key. */
  private static void assertNotOnDisk(Path file, Minted minted) throws Exception {
    assertThat(indexOf(Files.readAllBytes(file), minted.key()))
        .as("the erased key in the database file")
        .isEqualTo(-1);
    Path wal = Path.of(file + "-wal");
    if (Files.exists(wal)) {
      assertThat(indexOf(Files.readAllBytes(wal), minted.key()))
          .as("the erased key in the -wal file")
          .isEqualTo(-1);
    }
  }

  private static byte[] keyOf(DataSource dataSource) throws Exception {
    String stored =
        HexFormat.of()
            .formatHex(
                MessageDigest.getInstance("SHA-256").digest(SUBJECT.value().getBytes(UTF_8)));
    try (Connection conn = dataSource.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT key_bytes FROM encryption_keys WHERE subject_id = '" + stored + "'")) {
      assertThat(rs.next()).isTrue();
      return rs.getBytes(1);
    }
  }

  /**
   * {@code dataSource}, whose every connection after the first runs {@code PRAGMA secure_delete =
   * OFF}, as a pool would with a connection setting that differs between its connections.
   */
  private static DataSource secureDeleteOffAfterTheFirst(
      DataSource dataSource, AtomicInteger borrowed) {
    return (DataSource)
        java.lang.reflect.Proxy.newProxyInstance(
            SqliteCryptoErasedKeyRemanenceTest.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              if (method.getName().equals("getConnection")) {
                Connection conn = dataSource.getConnection();
                if (borrowed.getAndIncrement() > 0) {
                  try (Statement st = conn.createStatement()) {
                    st.execute("PRAGMA secure_delete = OFF");
                  }
                }
                return conn;
              }
              if (method.getName().equals("equals")) {
                return proxy == args[0];
              }
              if (method.getName().equals("hashCode")) {
                return System.identityHashCode(proxy);
              }
              try {
                return method.invoke(dataSource, args);
              } catch (java.lang.reflect.InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  private static int indexOf(byte[] haystack, byte[] needle) {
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

  /** Tries every 32-byte window of {@code image} as the AES key of a v1 value. */
  private static String carve(byte[] image, byte[] value) {
    for (int i = 0; i + 32 <= image.length; i++) {
      byte[] candidate = Arrays.copyOfRange(image, i, i + 32);
      try {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(
            Cipher.DECRYPT_MODE,
            new SecretKeySpec(candidate, "AES"),
            new GCMParameterSpec(128, value, 2, 12));
        return new String(cipher.doFinal(value, 14, value.length - 14), UTF_8);
      } catch (java.security.GeneralSecurityException wrongKey) {
        // not this window
      }
    }
    return null;
  }
}
