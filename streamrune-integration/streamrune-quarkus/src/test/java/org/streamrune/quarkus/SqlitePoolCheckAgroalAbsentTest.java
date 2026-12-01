package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.integration.tck.SqliteTestDatabases;

/**
 * The SQLite pool-size check of the bundle producer in an application without Agroal, the setup the
 * SQLite guide gives for Quarkus (a HikariCP pool the application produces): Agroal is a
 * compile-only dependency of this module, so the check must load and run when no Agroal type
 * exists. Runs in {@code agroalAbsentTest}, on a classpath without the Agroal jars; the main test
 * task leaves it out.
 */
class SqlitePoolCheckAgroalAbsentTest {

  @TempDir Path dir;

  @Test
  void preconditionAgroalIsReallyAbsent() {
    assertThatThrownBy(() -> Class.forName("io.agroal.api.AgroalDataSource"))
        .isInstanceOf(ClassNotFoundException.class);
  }

  @Test
  void aHikariPoolOfOneIsRefusedNamingTheHikariSetting_twoPasses() {
    try (HikariDataSource one = hikari(1);
        HikariDataSource two = hikari(2)) {
      assertThatThrownBy(() -> ConnectionPoolSizes.requireForBackend("sqlite", one))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("the pool's maximum is 1")
          .hasMessageContaining("(maximumPoolSize of the HikariCP pool the application produces)");
      assertThat(ConnectionPoolSizes.requireForBackend("sqlite", two)).isEmpty();
    }
  }

  private HikariDataSource hikari(int maximum) {
    HikariDataSource pool = new HikariDataSource();
    pool.setJdbcUrl(SqliteTestDatabases.url(dir.resolve("app.db")));
    pool.setMaximumPoolSize(maximum);
    return pool;
  }
}
