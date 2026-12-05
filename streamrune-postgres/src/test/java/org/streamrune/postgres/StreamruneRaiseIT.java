package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.util.PSQLException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@code streamrune_raise} turns a failed check inside a multi-statement append into a server error
 * with a chosen SQLSTATE, message and detail, which plain SQL cannot do.
 */
@Testcontainers
class StreamruneRaiseIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("raise_it");

  private static PGSimpleDataSource dataSource(String currentSchema) {
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl() + (currentSchema == null ? "" : "&currentSchema=" + currentSchema));
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    return ds;
  }

  private static void initialize(PGSimpleDataSource ds) {
    new PostgresEventStoreFactory(ds, SimpleEventTypeRegistry.builder().build()).initializeSchema();
  }

  private static PSQLException raise(PGSimpleDataSource ds, String sql) throws SQLException {
    try (var conn = ds.getConnection();
        var st = conn.createStatement()) {
      return assertThrows(PSQLException.class, () -> st.execute(sql));
    }
  }

  @Test
  void raisesTheGivenState() throws Exception {
    var ds = dataSource(null);
    initialize(ds);

    PSQLException e = raise(ds, "SELECT streamrune_raise('SR409', 'version conflict', '7')");

    assertEquals("SR409", e.getSQLState());
    assertNotNull(e.getServerErrorMessage());
    assertEquals("version conflict", e.getServerErrorMessage().getMessage());
    assertEquals("7", e.getServerErrorMessage().getDetail());
  }

  @Test
  void nullDetail_raisesWithoutDetail() throws Exception {
    var ds = dataSource(null);
    initialize(ds);

    PSQLException e = raise(ds, "SELECT streamrune_raise('SR410', 'gone', NULL)");

    assertEquals("SR410", e.getSQLState());
    assertEquals("gone", e.getServerErrorMessage().getMessage());
    assertNull(e.getServerErrorMessage().getDetail());
  }

  @Test
  void worksInASchemaOtherThanPublic() throws Exception {
    try (var conn = dataSource(null).getConnection();
        var st = conn.createStatement()) {
      st.execute("CREATE SCHEMA IF NOT EXISTS tenant_a");
    }
    var ds = dataSource("tenant_a");
    initialize(ds);

    PSQLException e = raise(ds, "SELECT streamrune_raise('SR409', 'version conflict', '3')");

    assertEquals("SR409", e.getSQLState());
    assertEquals("3", e.getServerErrorMessage().getDetail());
  }
}
