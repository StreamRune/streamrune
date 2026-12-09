package org.streamrune.postgres;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.postgres.PostgresCryptoEngine;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Where an erased key's bytes stay on PostgreSQL, as the GDPR guide states it: {@code deleteKey}
 * deletes the {@code encryption_keys} row, and PostgreSQL leaves the dead row's bytes in the
 * table's page; a plain {@code VACUUM} compacts the page, which moves the rows inserted after a
 * dead row over it but leaves the bytes of the page's most recently inserted row in its free space;
 * {@code VACUUM FULL encryption_keys}, the documented step after erasures, rewrites the table
 * without them. The pages are read with {@code pageinspect}. The erased key is the last one minted.
 * Autovacuum is off for the table, so no vacuum runs between the steps.
 */
@Testcontainers
@Timeout(180)
class PostgresErasedKeyStorageTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("erased_key_storage");

  @Test
  void theErasedKeyStaysInTheTablesPagesUntilVacuumFullRewritesThem() throws Exception {
    PGSimpleDataSource ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl());
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    PostgresCryptoEngine engine = PostgresCryptoEngine.builder().dataSource(ds).build();
    new PostgresEventStoreFactory(ds, SimpleEventTypeRegistry.builder().build())
        .cryptoEngine(engine)
        .initializeSchema();
    execute(ds, "CREATE EXTENSION IF NOT EXISTS pageinspect");
    execute(ds, "ALTER TABLE encryption_keys SET (autovacuum_enabled = false)");
    for (int i = 0; i < 20; i++) {
      engine.encrypt(SubjectId.of("bystander-" + i), "x".getBytes(UTF_8));
    }
    SubjectId subject = SubjectId.of("customer-42");
    byte[] ciphertext = engine.encrypt(subject, "alice@example.com".getBytes(UTF_8));
    byte[] key = keyOf(ds);

    engine.deleteKey(subject);

    assertThatThrownBy(() -> engine.decrypt(subject, ciphertext))
        .isInstanceOf(KeyNotFoundException.class);
    assertThat(indexOf(pages(ds), key)).as("the deleted row's bytes in the heap").isNotNegative();
    execute(ds, "VACUUM encryption_keys");
    assertThat(indexOf(pages(ds), key))
        .as("a plain VACUUM leaves the most recent row's bytes in the free space")
        .isNotNegative();
    execute(ds, "VACUUM FULL encryption_keys");
    assertThat(indexOf(pages(ds), key))
        .as("VACUUM FULL rewrites the table without it")
        .isEqualTo(-1);
    assertThat(
            engine.decrypt(
                SubjectId.of("bystander-3"),
                engine.encrypt(SubjectId.of("bystander-3"), "y".getBytes(UTF_8))))
        .isEqualTo("y".getBytes(UTF_8));
  }

  private static void execute(PGSimpleDataSource ds, String sql) throws Exception {
    try (Connection conn = ds.getConnection();
        Statement st = conn.createStatement()) {
      st.execute(sql);
    }
  }

  private static byte[] keyOf(PGSimpleDataSource ds) throws Exception {
    try (Connection conn = ds.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT key_bytes FROM encryption_keys WHERE subject_id = encode(sha256("
                    + "'customer-42'::bytea), 'hex')")) {
      assertThat(rs.next()).isTrue();
      return rs.getBytes(1);
    }
  }

  /** Every page of the table's heap, as stored. */
  private static byte[] pages(PGSimpleDataSource ds) throws Exception {
    ByteArrayOutputStream all = new ByteArrayOutputStream();
    try (Connection conn = ds.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT get_raw_page('encryption_keys', n) FROM generate_series(0,"
                    + " pg_relation_size('encryption_keys') / current_setting('block_size')::int"
                    + " - 1) AS n")) {
      while (rs.next()) {
        all.write(rs.getBytes(1));
      }
    }
    return all.toByteArray();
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
}
