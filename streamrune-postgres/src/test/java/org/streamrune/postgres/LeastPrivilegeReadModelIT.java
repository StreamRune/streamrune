package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The read-model stores run as the least-privilege runtime role the production guide describes: not
 * a superuser, not the owner, with {@code SELECT, INSERT, UPDATE, DELETE} on the tables, {@code
 * USAGE} on the sequences and, in a schema of its own, {@code USAGE} on the schema, and no {@code
 * CREATE} on the schema. The tables are the migration role's.
 */
@Testcontainers
@Timeout(180)
class LeastPrivilegeReadModelIT {

  record Counter(int n) {}

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("least_privilege");

  private static final ProjectionName ORDERS = ProjectionName.of("orders");
  private static final ProjectionName ABSENT = ProjectionName.of("absent");
  private static final ProjectionIndex ORDERS_BY_N =
      new ProjectionIndex(ORDERS, List.of(new Sort.Order("n", SortDirection.ASC)));
  private static final String[] SCHEMAS = {"public", "streamrune"};

  private static HikariDataSource app(String schema) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl() + "&currentSchema=" + schema);
    config.setUsername("app_user");
    config.setPassword("app");
    config.setMaximumPoolSize(4);
    return new HikariDataSource(config);
  }

  private static final List<HikariDataSource> pools = new java.util.ArrayList<>();

  @BeforeAll
  static void migrateAndGrantAsTheGuideSays() throws SQLException {
    var admin = new PGSimpleDataSource();
    admin.setUrl(PG.getJdbcUrl());
    admin.setUser(PG.getUsername());
    admin.setPassword(PG.getPassword());
    try (Connection c = admin.getConnection();
        Statement st = c.createStatement()) {
      st.execute("CREATE ROLE app_user LOGIN PASSWORD 'app' NOSUPERUSER NOCREATEDB NOCREATEROLE");
      st.execute("CREATE SCHEMA streamrune");
      st.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC");
    }
    for (String schema : SCHEMAS) {
      var owner = new PGSimpleDataSource();
      owner.setUrl(PG.getJdbcUrl() + "&currentSchema=" + schema);
      owner.setUser(PG.getUsername());
      owner.setPassword(PG.getPassword());
      // The migration role: the read-model series, the table and the index of the projection.
      PostgresReadModelStore.create(
          "rm", owner, JdbcProjectionRepository.createObjectMapper(null), true, true);
      try (Connection c = owner.getConnection();
          Statement st = c.createStatement()) {
        st.execute(JdbcProjectionRepository.createTableSql(ORDERS));
        st.execute(JdbcProjectionRepository.createIndexSql(ORDERS_BY_N));
        st.execute("GRANT USAGE ON SCHEMA " + schema + " TO app_user");
        st.execute(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "
                + schema
                + " TO app_user");
        st.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA " + schema + " TO app_user");
      }
    }
  }

  @AfterAll
  static void closePools() {
    pools.forEach(HikariDataSource::close);
  }

  private static PostgresReadModelStore store(String schema) {
    HikariDataSource pool = app(schema);
    pools.add(pool);
    return PostgresReadModelStore.create(
        "rm", pool, JdbcProjectionRepository.createObjectMapper(null), false, true);
  }

  @ParameterizedTest
  @ValueSource(strings = {"public", "streamrune"})
  void aTableOfTheMigrationRole_isReadWrittenAndPrepared(String schema) {
    PostgresReadModelStore store = store(schema);

    assertThatCode(
            () -> {
              store.repository().declareIndex(ORDERS_BY_N);
              store.processor().prepareReadModel(ORDERS);
              assertThat(store.repository().findById(ORDERS, "o-1", Counter.class)).isEmpty();
              store.repository().save(ORDERS, "o-1", new Counter(1));
              assertThat(store.repository().findById(ORDERS, "o-1", Counter.class))
                  .isEqualTo(Optional.of(new Counter(1)));
              store.repository().delete(ORDERS, "o-1");
            })
        .doesNotThrowAnyException();
  }

  @ParameterizedTest
  @ValueSource(strings = {"public", "streamrune"})
  void aBatch_writesTheTableOfTheMigrationRole(String schema) {
    PostgresReadModelStore store = store(schema);

    store
        .processor()
        .executeAtomically(
            ORDERS,
            List.of(),
            GlobalOffset.of(11),
            0L,
            repository -> repository.save(ORDERS, "batch-1", new Counter(2)),
            null);

    assertThat(store.repository().findById(ORDERS, "batch-1", Counter.class))
        .contains(new Counter(2));
  }

  @ParameterizedTest
  @ValueSource(strings = {"public", "streamrune"})
  void aMissingTable_failsWithTheWayToCreateIt(String schema) {
    PostgresReadModelStore store = store(schema);

    assertThatThrownBy(() -> store.repository().findById(ABSENT, "x", Counter.class))
        .isInstanceOf(EventStoreException.class)
        .hasMessageContaining("no table absent_view exists in schema " + schema)
        .hasMessageContaining("createTableSql")
        .hasMessageContaining("grant CREATE on the schema");
    assertThatThrownBy(
            () ->
                store
                    .processor()
                    .executeAtomically(
                        ABSENT,
                        List.of(),
                        GlobalOffset.of(11),
                        0L,
                        repository -> repository.save(ABSENT, "x", new Counter(1)),
                        null))
        .isInstanceOf(EventStoreException.class)
        .hasMessageContaining("createTableSql");
  }

  @ParameterizedTest
  @ValueSource(strings = {"public", "streamrune"})
  void aMissingIndex_failsWithTheStatementToRunByTheMigrationRole(String schema) {
    PostgresReadModelStore store = store(schema);
    ProjectionIndex undeclared =
        new ProjectionIndex(ORDERS, List.of(new Sort.Order("qty", SortDirection.DESC)));

    assertThatThrownBy(() -> store.repository().declareIndex(undeclared))
        .isInstanceOf(EventStoreException.class)
        .hasMessageContaining("createIndexSql")
        .hasMessageContaining(JdbcProjectionRepository.createIndexSql(undeclared));
  }

  @ParameterizedTest
  @ValueSource(strings = {"public", "streamrune"})
  void aRelationThatIsNotATable_isNamedAsSuch(String schema) throws SQLException {
    var admin = new PGSimpleDataSource();
    admin.setUrl(PG.getJdbcUrl());
    admin.setUser(PG.getUsername());
    admin.setPassword(PG.getPassword());
    try (Connection c = admin.getConnection();
        Statement st = c.createStatement()) {
      st.execute("CREATE VIEW " + schema + ".viewish_view AS SELECT 1 AS id");
      st.execute("GRANT SELECT ON " + schema + ".viewish_view TO app_user");
    }
    PostgresReadModelStore store = store(schema);

    assertThatThrownBy(
            () -> store.repository().findById(ProjectionName.of("viewish"), "x", Counter.class))
        .isInstanceOf(EventStoreException.class)
        .hasMessageContaining("viewish_view exists in schema " + schema + " and is not a table");
  }

  @org.junit.jupiter.api.Test
  void createTableSql_isTheStatementOfTheRepository_andChecksItsArgument() {
    assertThat(JdbcProjectionRepository.createTableSql(ORDERS))
        .startsWith("CREATE TABLE IF NOT EXISTS orders_view (id VARCHAR(255) COLLATE \"C\"");
    assertThatThrownBy(() -> JdbcProjectionRepository.createTableSql(null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> JdbcProjectionRepository.createTableSql(ProjectionName.of("Bad-Name")))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
