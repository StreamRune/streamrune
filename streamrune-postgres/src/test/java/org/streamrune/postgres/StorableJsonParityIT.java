package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.runtime.jdbc.StorableJson;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The {@code jsonb} rules of {@link StorableJson} against the server: every document the rules let
 * through, PostgreSQL's {@code ?::jsonb} cast stores, and every one they refuse, the cast refuses,
 * at the edges of each limit. The rules' mapper reads any length, so only the {@code jsonb} rules
 * apply.
 */
@Testcontainers
class StorableJsonParityIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("storable_json_parity");

  private static final ObjectMapper ANY_LENGTH =
      JsonMapper.builder(
              JsonFactory.builder()
                  .streamReadConstraints(
                      StreamReadConstraints.builder()
                          .maxNumberLength(Integer.MAX_VALUE)
                          .maxStringLength(Integer.MAX_VALUE)
                          .maxNameLength(Integer.MAX_VALUE)
                          .maxNestingDepth(Integer.MAX_VALUE)
                          .build())
                  .build())
          .build();

  @Test
  void theRulesRefuseWhatTheCastRefuses_andNothingElse() throws SQLException {
    StorableJson rules = new StorableJson(ANY_LENGTH);
    List<String> documents =
        List.of(
            "{\"a\":\"x\"}",
            "{\"a\":\"x\\u0000\"}",
            "{\"x\\u0000\":1}",
            "{\"a\":\"literal \\\\u0000\"}",
            "{\"a\":1E+131071}",
            "{\"a\":1E+131072}",
            "{\"a\":-1E+131071}",
            "{\"a\":9" + "9".repeat(131071) + "}",
            "{\"a\":9" + "9".repeat(131072) + "}",
            "{\"a\":0.000000000000000000001E+131093}",
            "{\"a\":0.000000000000000000001E+131092}",
            "{\"a\":1E-16383}",
            "{\"a\":1E-16384}",
            "{\"a\":1.5E-16382}",
            "{\"a\":1.50E-16382}",
            "{\"a\":1." + "0".repeat(16383) + "}",
            "{\"a\":1." + "0".repeat(16384) + "}",
            "{\"a\":0." + "0".repeat(16384) + "E+5}",
            "{\"a\":0E-16383}",
            "{\"a\":0E-16384}",
            "{\"a\":0E+1073741823}",
            "{\"a\":0E+1073741824}",
            "{\"a\":0.0E+1073741823}",
            "{\"a\":0E-1073741824}",
            "{\"a\":1E+99999999999}",
            "{\"a\":-0.0}",
            "{\"a\":NaN}",
            "{} {}",
            "{",
            "[1,2,{\"b\":[true,null]}]",
            "\"x\"");
    List<String> mismatches = new ArrayList<>();
    try (Connection conn = connection();
        PreparedStatement cast = conn.prepareStatement("SELECT ?::jsonb")) {
      conn.setAutoCommit(false);
      for (String document : documents) {
        boolean stored;
        try (var savepointScope = new Savepoint(conn)) {
          cast.setString(1, document);
          cast.executeQuery().close();
          stored = true;
          savepointScope.release();
        } catch (SQLException e) {
          stored = false;
        }
        String refusal = rules.refusal(document);
        if (stored != (refusal == null)) {
          mismatches.add(
              (document.length() > 60 ? document.substring(0, 60) + "..." : document)
                  + " stored="
                  + stored
                  + " refusal="
                  + refusal);
        }
      }
    }
    assertThat(mismatches).isEmpty();
  }

  private static Connection connection() throws SQLException {
    PGSimpleDataSource dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    return dataSource.getConnection();
  }

  /** A savepoint the failed cast rolls back to, so the next one runs in a usable transaction. */
  private static final class Savepoint implements AutoCloseable {
    private final Connection conn;
    private final java.sql.Savepoint savepoint;
    private boolean released;

    Savepoint(Connection conn) throws SQLException {
      this.conn = conn;
      this.savepoint = conn.setSavepoint();
    }

    void release() throws SQLException {
      conn.releaseSavepoint(savepoint);
      released = true;
    }

    @Override
    public void close() throws SQLException {
      if (!released) {
        conn.rollback(savepoint);
      }
    }
  }
}
