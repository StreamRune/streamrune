package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@code V002} on checkpoint tables that hold rows: every projection that has a row began at the
 * first event, so its start is recorded as {@code 0}, also when it has processed nothing.
 */
@Testcontainers
class CheckpointStartMigrationTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("checkpoint_start_migration");

  static Stream<Arguments> series() {
    return Stream.of(
        Arguments.of(ShippedMigrationSeries.EVENT_STORE, CheckpointTable.SUBSCRIPTION),
        Arguments.of(ShippedMigrationSeries.READ_MODEL, CheckpointTable.READ_MODEL));
  }

  @ParameterizedTest
  @MethodSource("series")
  void everyExistingRowHasTheFirstEventAsItsStart(
      ShippedMigrationSeries series, CheckpointTable table) throws Exception {
    var dataSource = schema("start_" + table.name().toLowerCase(Locale.ROOT));
    var flyway = series.configure(dataSource).table("history");
    flyway.target("1").load().migrate();
    execute(
        dataSource,
        "INSERT INTO "
            + table.tableName()
            + " (projection_name, last_offset, epoch) VALUES ('ahead', 7, 3), ('waiting', 0, 0)");

    flyway.target("latest").load().migrate();

    var fence = new PostgresCheckpointFence(table);
    var ahead = ProjectionName.of("ahead");
    var waiting = ProjectionName.of("waiting");
    assertEquals(Optional.of(GlobalOffset.initial()), fence.startOffset(dataSource, ahead));
    assertEquals(GlobalOffset.of(7), fence.lastOffset(dataSource, ahead));
    assertEquals(3L, fence.readEpoch(dataSource, ahead));
    assertEquals(Optional.of(GlobalOffset.initial()), fence.startOffset(dataSource, waiting));
    assertFalse(
        fence.begin(dataSource, waiting, GlobalOffset.of(9)),
        "a projection that waits for its first event reads it");

    var later = ProjectionName.of("later");
    fence.stampEpoch(dataSource, later, 1L);
    assertEquals(Optional.empty(), fence.startOffset(dataSource, later), "a row written since");
    assertTrue(fence.begin(dataSource, later, GlobalOffset.of(9)));
  }

  private static PGSimpleDataSource schema(String name) throws SQLException {
    var admin = dataSource();
    execute(admin, "CREATE SCHEMA " + name);
    var dataSource = dataSource();
    dataSource.setCurrentSchema(name);
    return dataSource;
  }

  private static PGSimpleDataSource dataSource() {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    return dataSource;
  }

  private static void execute(PGSimpleDataSource dataSource, String sql) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(sql);
    }
  }
}
