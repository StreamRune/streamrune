package org.streamrune.quarkus.headless;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import javax.sql.DataSource;

/** The SQLite guide's Quarkus wiring: a HikariCP pool on one file, produced as the DataSource. */
@ApplicationScoped
public class SqliteDataSourceProducer {

  @Produces
  @Singleton
  DataSource dataSource() {
    Path file;
    try {
      file = Files.createTempDirectory("headless-it").resolve("app.db");
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    HikariConfig config = new HikariConfig();
    config.setDriverClassName("org.sqlite.JDBC");
    config.setJdbcUrl(
        "jdbc:sqlite:file:"
            + file
            + "?journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000"
            + "&transaction_mode=IMMEDIATE&secure_delete=true");
    return new HikariDataSource(config);
  }

  void close(@Disposes DataSource dataSource) {
    ((HikariDataSource) dataSource).close();
  }
}
