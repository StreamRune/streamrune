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
import org.streamrune.core.gdpr.SubjectDataPurger;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.UserId;
import org.streamrune.crypto.JdbcForgottenSubjects;
import org.streamrune.crypto.JdbcSubjectKeyStore;
import org.streamrune.runtime.gdpr.ForgetResult;
import org.streamrune.runtime.gdpr.ForgetSubjectService;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.sqlite.SqliteSchemaSeries;

/**
 * What an erasure leaves of the erased key on disk. The key bytes are looked for in the database
 * file, in its {@code -wal} file and in copies taken after the erasure with the two backup tools
 * the SQLite guide names (the online backup API and {@code VACUUM INTO}); every 32-byte window of a
 * copy is also tried as the AES key of the forgotten subject's ciphertext. The key sits between
 * twenty keys minted before it and twenty after it. A copy that an earlier page rebuild left in a
 * page's unused space is not overwritten by the delete: many erasures can leave one, and a {@code
 * VACUUM} removes it.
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
  void anErasedKeyAmongItsNeighboursIsInNoFileAndNoCopyAfterTheTruncation() throws Exception {
    Path file = dir.resolve("app.db");
    HikariDataSource pool = pool(file, "");
    SqliteCryptoEngine engine = engine(pool);
    Minted minted = mintAround(engine, pool);

    engine.deleteKey(SUBJECT);
    engine.afterErasure(SUBJECT);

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
   * Crash point: the erasure committed, and the process died before {@code afterErasure} truncated
   * the {@code -wal} file. The files as the crash left them (copied while the erasure's connection
   * is still open) hold the erased key. After the restart the rerun of the erasure deletes nothing,
   * keeps the first erasure's tombstone and generation, and leaves the key in no file.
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
            indexOf(Files.readAllBytes(Path.of(image + "-wal")), minted.key()) >= 0
                || indexOf(Files.readAllBytes(image), minted.key()) >= 0)
        .as("the crash leaves the erased key in the files")
        .isTrue();
    HikariDataSource restartedPool = pool(image, "");
    SqliteCryptoEngine afterRestart = engine(restartedPool);
    List<List<Object>> tombstone =
        SqliteFiles.query(restartedPool, "SELECT forgotten_at FROM forgotten_subjects");

    afterRestart.deleteKey(SUBJECT);
    afterRestart.afterErasure(SUBJECT);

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
   * A read transaction holds the {@code -wal} file. The erasure commits at once (the key is gone
   * for the engine); {@code afterErasure} gives up after its short bound, logs a WARN and throws
   * nothing, and the engine's other writes go on. Once the read ends, the next call truncates.
   */
  @Test
  void anErasureWhileAReadHoldsTheWalCommitsAndItsTruncationWaitsForALaterCall() throws Exception {
    Path file = dir.resolve("reader.db");
    HikariDataSource pool = pool(file, "");
    SqliteCryptoEngine engine = engine(pool);
    Minted minted = mintAround(engine, pool);
    try (Connection reader = SqliteFiles.dataSource(file).getConnection();
        Statement st = reader.createStatement();
        LogCapture log = LogCapture.attach(SqliteCryptoEngine.class)) {
      st.execute("BEGIN");
      try (ResultSet rs = st.executeQuery("SELECT count(*) FROM encryption_keys")) {
        rs.next();
      }

      engine.deleteKey(SUBJECT);
      long started = System.nanoTime();
      engine.afterErasure(SUBJECT);
      long waitedMillis = (System.nanoTime() - started) / 1_000_000;

      assertThat(waitedMillis).as("a short bound, not busy_timeout (5 s)").isLessThan(1_000);
      assertThat(log.warnings())
          .singleElement()
          .satisfies(
              e ->
                  assertThat(e.getFormattedMessage())
                      .startsWith("The erasure of subject " + SUBJECT.redacted() + " committed")
                      .contains("another connection kept using it for longer than 200 ms")
                      .doesNotContain(SUBJECT.value()));
      assertThatThrownBy(() -> engine.decrypt(SUBJECT, minted.ciphertext()))
          .isInstanceOf(KeyNotFoundException.class);
      byte[] other = engine.encrypt(SubjectId.of("newcomer"), "y".getBytes(UTF_8));
      assertThat(engine.decrypt(SubjectId.of("newcomer"), other))
          .as("a mint, a store write, goes on while the read holds the file")
          .isEqualTo("y".getBytes(UTF_8));
      st.execute("COMMIT");
    }

    engine.afterErasure(SUBJECT);

    assertNotOnDisk(file, minted);
    assertThat(SqliteFiles.query(pool, "SELECT count(*) FROM forgotten_subjects"))
        .isEqualTo(List.of(List.of(1)));
  }

  /**
   * A forget through {@code ForgetSubjectService} while a read holds the {@code -wal} file: the
   * erasure, the purge of a read model in the same file and the result are those of any forget;
   * only the truncation waits for a later one. Once the read has ended, the next forget's
   * truncation also removes this forget's purged row from the files.
   */
  @Test
  void aForgetWhileAReadHoldsTheWalPurgesAsUsual() throws Exception {
    Path file = dir.resolve("forget.db");
    HikariDataSource pool = pool(file, "");
    SqliteCryptoEngine engine = engine(pool);
    Minted minted = mintAround(engine, pool);
    byte[] profile = new byte[32];
    new java.security.SecureRandom().nextBytes(profile);
    SqliteFiles.execute(
        pool, "CREATE TABLE customer_view (customer_id TEXT PRIMARY KEY, data BLOB)");
    try (Connection conn = pool.getConnection();
        var ps = conn.prepareStatement("INSERT INTO customer_view VALUES (?, ?)")) {
      ps.setString(1, SUBJECT.value());
      ps.setBytes(2, profile);
      ps.executeUpdate();
    }
    SubjectDataPurger customers =
        new SubjectDataPurger() {
          @Override
          public String name() {
            return "customer-view";
          }

          @Override
          public void purge(SubjectId subjectId) {
            try (Connection conn = pool.getConnection();
                var ps = conn.prepareStatement("DELETE FROM customer_view WHERE customer_id = ?")) {
              ps.setString(1, subjectId.value());
              ps.executeUpdate();
            } catch (java.sql.SQLException e) {
              throw new IllegalStateException(e);
            }
          }
        };
    ForgetSubjectService service =
        ForgetSubjectService.builder()
            .cryptoEngine(engine)
            .purgers(List.of(customers))
            .withoutSnapshotPurge()
            .build();
    ForgetResult result;
    try (Connection reader = SqliteFiles.dataSource(file).getConnection();
        Statement st = reader.createStatement()) {
      st.execute("BEGIN");
      try (ResultSet rs = st.executeQuery("SELECT count(*) FROM encryption_keys")) {
        rs.next();
      }

      result = service.forget(SUBJECT, UserId.of("dpo"));

      st.execute("COMMIT");
    }

    assertThat(result.fullyErased()).isTrue();
    assertThat(SqliteFiles.query(pool, "SELECT count(*) FROM customer_view"))
        .isEqualTo(List.of(List.of(0)));
    assertThatThrownBy(() -> engine.decrypt(SUBJECT, minted.ciphertext()))
        .isInstanceOf(KeyNotFoundException.class);
    service.forget(SubjectId.of("bystander-1"), UserId.of("dpo"));
    assertNotOnDisk(file, minted);
    assertThat(indexOf(Files.readAllBytes(file), profile))
        .as("the purged row in the database file")
        .isEqualTo(-1);
  }

  /**
   * Many erasures on one key table: SQLite rebuilds pages as rows go, and a rebuild can leave a
   * copy of a row in the page's unused space, which the later delete of that row does not
   * overwrite, even with {@code secure_delete=ON} and a truncated {@code -wal} file. Random
   * workloads of mints and erasures are run, one seed after another, until one leaves such a copy
   * (with SQLite 3.54.1 the second seed does: 2 of 2,416 erased keys). On that file a {@code
   * VACUUM} and a truncation remove every erased key from the files, and a {@code VACUUM INTO} copy
   * holds none either.
   */
  @Test
  void afterManyErasuresAVacuumLeavesNoErasedKeyInTheFiles() throws Exception {
    Path file = null;
    List<byte[]> erased = List.of();
    for (int seed = 1; seed <= SEEDS && file == null; seed++) {
      Path candidate = dir.resolve("many-" + seed + ".db");
      List<byte[]> keys = mintAndErase(candidate, seed);
      byte[] afterTruncation = Files.readAllBytes(candidate);
      if (keys.stream().anyMatch(k -> indexOf(afterTruncation, k) >= 0)) {
        file = candidate;
        erased = keys;
      }
    }
    assertThat(file)
        .as(
            "a workload among %d seeds whose page rebuilds left a stale copy of an erased key"
                + " after the truncation; none did, so the GDPR guide's statement about such"
                + " copies needs checking again for this SQLite version",
            SEEDS)
        .isNotNull();

    try (Connection conn = rawConnection(file);
        Statement st = conn.createStatement()) {
      st.execute("VACUUM");
      st.execute("PRAGMA wal_checkpoint(TRUNCATE)");
      st.execute("VACUUM INTO '" + dir.resolve("copy.db") + "'");
    }

    byte[] database = Files.readAllBytes(file);
    byte[] copy = Files.readAllBytes(dir.resolve("copy.db"));
    Path wal = Path.of(file + "-wal");
    byte[] walBytes = Files.exists(wal) ? Files.readAllBytes(wal) : new byte[0];
    assertThat(erased).hasSizeGreaterThan(2_000);
    assertThat(erased.stream().filter(k -> indexOf(database, k) >= 0 || indexOf(walBytes, k) >= 0))
        .isEmpty();
    assertThat(erased.stream().filter(k -> indexOf(copy, k) >= 0)).isEmpty();
  }

  /** How many random workloads the stale-copy test tries before it gives up. */
  private static final int SEEDS = 10;

  /**
   * 6,000 random steps on a new database file with the crypto schema: a mint inserts a key, an
   * erasure (40 % of the steps) deletes a random live one; then a truncation. Returns the erased
   * keys.
   */
  private List<byte[]> mintAndErase(Path file, long seed) throws Exception {
    engine(pool(file, ""));
    java.util.Random random = new java.util.Random(seed);
    java.util.Map<String, byte[]> live = new java.util.LinkedHashMap<>();
    List<byte[]> erased = new ArrayList<>();
    try (Connection conn = rawConnection(file);
        Statement st = conn.createStatement()) {
      for (int step = 0; step < 6_000; step++) {
        if (!live.isEmpty() && random.nextDouble() < 0.4) {
          List<String> ids = new ArrayList<>(live.keySet());
          String id = ids.get(random.nextInt(ids.size()));
          erased.add(live.remove(id));
          st.execute("DELETE FROM encryption_keys WHERE subject_id = '" + id + "'");
        } else {
          byte[] key = new byte[32];
          random.nextBytes(key);
          String id = HexFormat.of().formatHex(sha256(("subject-" + step).getBytes(UTF_8)));
          live.put(id, key);
          try (var ps =
              conn.prepareStatement(
                  "INSERT INTO encryption_keys (subject_id, key_bytes, created_at, key_version)"
                      + " VALUES (?, ?, 0, 1)")) {
            ps.setString(1, id);
            ps.setBytes(2, key);
            ps.executeUpdate();
          }
        }
      }
      st.execute("PRAGMA wal_checkpoint(TRUNCATE)");
    }
    return erased;
  }

  /** A connection of its own, with secure_delete; synchronous=OFF only for speed. */
  private static Connection rawConnection(Path file) throws java.sql.SQLException {
    return java.sql.DriverManager.getConnection(
        "jdbc:sqlite:file:" + file + "?journal_mode=WAL&synchronous=OFF&secure_delete=true");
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
        .hasMessageStartingWith(
            "Failed to delete key for subject: "
                + SUBJECT.redacted()
                + ": The SQLite connection setting secure_delete is OFF")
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

  private static byte[] sha256(byte[] value) throws Exception {
    return MessageDigest.getInstance("SHA-256").digest(value);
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
