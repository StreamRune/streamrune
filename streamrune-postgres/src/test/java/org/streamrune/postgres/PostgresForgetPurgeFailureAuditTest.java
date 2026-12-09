package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.gdpr.SubjectDataPurger;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.UserId;
import org.streamrune.runtime.gdpr.ForgetResult;
import org.streamrune.runtime.gdpr.ForgetSubjectService;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A purge that a relational read model refuses, recorded in {@code audit_log} by {@link
 * PostgresAuditStore}: a foreign key still references the subject's row, and pgjdbc puts the
 * server's detail, with the key's value, into the message of the refused {@code DELETE}. The GDPR
 * rows store the subject's hash, never the raw id, so the FAILURE row records the exception's types
 * and SQLState, not that message.
 */
@Testcontainers
@Timeout(120)
class PostgresForgetPurgeFailureAuditTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("forget_purge_failure");

  @Test
  void aPurgeRefusedByAForeignKeyIsRecordedWithoutTheKeyTheDriverQuotes() throws Exception {
    PGSimpleDataSource ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl());
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(ds, SimpleEventTypeRegistry.builder().build()).create().close();
    String subject = "alice@example.com";
    try (Connection conn = ds.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("CREATE TABLE customer_view (customer_id TEXT PRIMARY KEY, name TEXT)");
      st.execute(
          "CREATE TABLE order_view (id TEXT PRIMARY KEY,"
              + " customer_id TEXT REFERENCES customer_view (customer_id))");
      st.execute("INSERT INTO customer_view VALUES ('" + subject + "', 'Alice')");
      st.execute("INSERT INTO order_view VALUES ('o-1', '" + subject + "')");
    }
    SubjectDataPurger customers =
        new SubjectDataPurger() {
          @Override
          public String name() {
            return "customer-view";
          }

          @Override
          public void purge(SubjectId subjectId) {
            try (Connection conn = ds.getConnection();
                PreparedStatement ps =
                    conn.prepareStatement("DELETE FROM customer_view WHERE customer_id = ?")) {
              ps.setString(1, subjectId.value());
              ps.executeUpdate();
            } catch (SQLException e) {
              throw new EventStoreException("customer_view purge failed: " + e.getMessage(), e);
            }
          }
        };
    ForgetSubjectService service =
        ForgetSubjectService.builder()
            .cryptoEngine(new InMemoryCryptoEngine())
            .auditStore(new PostgresAuditStore(ds))
            .purgers(List.of(customers))
            .withoutSnapshotPurge()
            .build();

    ForgetResult result = service.forget(SubjectId.of(subject), UserId.of("dpo"));

    assertThat(result.fullyErased()).isFalse();
    assertThat(result.purgeOutcomes().getFirst().detail())
        .as("the caller gets the driver's message")
        .contains(subject);
    String hash = SubjectId.of(subject).redacted();
    assertThat(auditRows(ds))
        .containsExactly(
            "GDPR_FORGET | " + hash + " | SUCCESS | null",
            "GDPR_FORGET | "
                + hash
                + " | FAILURE | purge of read model 'customer-view' failed:"
                + " org.streamrune.core.EventStoreException caused by"
                + " org.postgresql.util.PSQLException (SQLState 23503)");
  }

  private static List<String> auditRows(DataSource ds) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Connection conn = ds.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT command_type, aggregate_id, outcome, error_message FROM audit_log"
                    + " ORDER BY id")) {
      while (rs.next()) {
        rows.add(
            rs.getString(1)
                + " | "
                + rs.getString(2)
                + " | "
                + rs.getString(3)
                + " | "
                + rs.getString(4));
      }
    }
    return rows;
  }
}
