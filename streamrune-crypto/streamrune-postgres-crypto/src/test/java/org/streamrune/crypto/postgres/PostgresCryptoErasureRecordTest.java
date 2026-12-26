package org.streamrune.crypto.postgres;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.JdbcSubjectKeyStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** The tombstone decides, whatever the isolation level of the pool and whatever lies beside it. */
@Testcontainers
class PostgresCryptoErasureRecordTest {

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  private static HikariDataSource repeatableRead;
  private static PostgresCryptoEngine engine;

  @BeforeAll
  static void init() throws Exception {
    repeatableRead = new HikariDataSource();
    repeatableRead.setJdbcUrl(PG.getJdbcUrl());
    repeatableRead.setUsername(PG.getUsername());
    repeatableRead.setPassword(PG.getPassword());
    repeatableRead.setMaximumPoolSize(4);
    repeatableRead.setConnectionInitSql(
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ");
    try (var conn = repeatableRead.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(
          Files.readString(
              Path.of("src/main/resources/db/crypto-migration/V001__crypto_baseline.sql")));
    }
    engine = PostgresCryptoEngine.builder().dataSource(repeatableRead).build();
  }

  @AfterAll
  static void close() {
    repeatableRead.close();
  }

  @Test
  void aFirstEncryptThatWaitedForAnErasureSeesItOnARepeatableReadPool() throws Exception {
    SubjectId subject = SubjectId.of("waits-for-the-erasure");
    CompletableFuture<byte[]> encrypt;
    try (Connection erasure = repeatableRead.getConnection()) {
      erasure.setAutoCommit(false);
      try (var lock = erasure.prepareStatement("SELECT pg_advisory_xact_lock(hashtext(?))");
          var tombstone =
              erasure.prepareStatement("INSERT INTO forgotten_subjects (subject_id) VALUES (?)")) {
        lock.setString(1, JdbcSubjectKeyStore.storedSubjectId(subject));
        lock.execute();
        encrypt = CompletableFuture.supplyAsync(() -> engine.encrypt(subject, bytes("new pii")));
        awaitAWaitingLock();
        tombstone.setString(1, JdbcSubjectKeyStore.storedSubjectId(subject));
        tombstone.executeUpdate();
      }
      erasure.commit();
      erasure.setAutoCommit(true);
    }

    var failure = assertThrows(ExecutionException.class, () -> encrypt.get(30, TimeUnit.SECONDS));

    assertInstanceOf(SubjectForgottenException.class, failure.getCause());
    assertEquals(false, engine.isKeyAvailable(subject), "no key was created");
  }

  /** A key row that a partial restore brought back does not bring the subject back. */
  @Test
  void aKeyBesideATombstoneIsNeitherReadNorWrittenWith() {
    SubjectId subject = SubjectId.of("key-beside-tombstone");
    byte[] value = engine.encrypt(subject, bytes("pii"));
    new JdbcForgottenSubjectStore(repeatableRead).forget(subject);

    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, value));
    assertThrows(SubjectForgottenException.class, () -> engine.encrypt(subject, bytes("new pii")));

    engine.deleteKey(subject);
    assertEquals(false, engine.isKeyAvailable(subject), "a re-run of the erasure removes the key");
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, value));
  }

  @Test
  void theGenerationOfALostKeyIsRecordedAboveTheOnesDestroyedBefore() throws Exception {
    SubjectId subject = SubjectId.of("lost-second-key");
    engine.encrypt(subject, bytes("first"));
    engine.deleteKey(subject);
    engine.reinstate(subject);
    byte[] lost = engine.encrypt(subject, bytes("second"));
    deleteRow("encryption_keys", subject);

    // Two instances at once: the subject's lock lets one after the other in.
    var other = PostgresCryptoEngine.builder().dataSource(repeatableRead).build();
    var one = CompletableFuture.runAsync(() -> engine.deleteKey(subject));
    var two = CompletableFuture.runAsync(() -> other.deleteKey(subject));
    one.get(30, TimeUnit.SECONDS);
    two.get(30, TimeUnit.SECONDS);

    engine.reinstate(subject);
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));
    assertEquals(3, engine.encrypt(subject, bytes("new"))[1], "one number for the lost key");
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));
  }

  /** What an erasure by 1.0.0 leaves for a key row that was deleted by hand. */
  @Test
  void aTombstoneWithoutAGenerationGetsOneAtTheReinstate() throws Exception {
    SubjectId subject = SubjectId.of("tombstone-alone");
    byte[] lost = engine.encrypt(subject, bytes("pii"));
    engine.deleteKey(subject);
    deleteRow("erased_key_generations", subject);

    engine.reinstate(subject);

    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));
    engine.encrypt(subject, bytes("new"));
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));
  }

  private static void deleteRow(String table, SubjectId subject) throws Exception {
    try (var conn = repeatableRead.getConnection();
        var delete = conn.prepareStatement("DELETE FROM " + table + " WHERE subject_id = ?")) {
      delete.setString(1, JdbcSubjectKeyStore.storedSubjectId(subject));
      assertEquals(1, delete.executeUpdate());
    }
  }

  private static void awaitAWaitingLock() throws Exception {
    long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    boolean waiting = false;
    try (var conn = repeatableRead.getConnection();
        var query =
            conn.prepareStatement(
                "SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")) {
      while (!waiting && System.nanoTime() < end) {
        try (var rs = query.executeQuery()) {
          waiting = rs.next();
        }
        Thread.sleep(20);
      }
    }
    assertTrue(waiting, "the encrypt waits for the erasure's lock");
  }

  private static byte[] bytes(String text) {
    return text.getBytes(UTF_8);
  }
}
