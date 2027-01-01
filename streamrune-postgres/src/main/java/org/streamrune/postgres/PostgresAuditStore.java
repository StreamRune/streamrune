package org.streamrune.postgres;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Objects;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditStore;
import org.streamrune.core.types.LogSanitizer;

/**
 * PostgreSQL-backed {@link AuditStore}. Appends audit entries to the {@code audit_log} table
 * created by the event-store baseline migration ({@code V001__streamrune_baseline.sql}).
 *
 * <p>The audit log is append-only — duplicate {@code command_id} values are allowed to support
 * retry scenarios where the same command is executed more than once. {@code command_id} is {@code
 * NULL} for query-origin entries (a query is not a command); {@code correlation_id} is {@code NULL}
 * when no request context was bound.
 */
public final class PostgresAuditStore implements AuditStore {

  private static final Logger log = LoggerFactory.getLogger(PostgresAuditStore.class);

  private static final String INSERT =
      "INSERT INTO audit_log "
          + "(command_id, command_type, aggregate_id, aggregate_type, user_id, occurred_at, outcome,"
          + " error_message, event_count, correlation_id) "
          + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

  private final DataSource dataSource;

  /**
   * Creates a store on the data source.
   *
   * @param dataSource the data source of the store
   * @throws IllegalArgumentException if {@code dataSource} is {@code null}
   */
  public PostgresAuditStore(DataSource dataSource) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    this.dataSource = dataSource;
  }

  /**
   * {@inheritDoc}
   *
   * @throws IllegalArgumentException if {@code entry.occurredAt()} is beyond what a {@link
   *     Timestamp} holds, before any I/O
   */
  @Override
  public void save(AuditEntry entry) {
    Objects.requireNonNull(entry, "entry is required");
    Timestamp occurredAt = Timestamp.from(entry.occurredAt());
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "audit log save",
          conn -> {
            try (PreparedStatement ps = conn.prepareStatement(INSERT)) {
              ps.setString(1, entry.commandId() != null ? entry.commandId().value() : null);
              ps.setString(2, entry.commandType());
              ps.setString(3, entry.aggregateId() != null ? entry.aggregateId().value() : null);
              // NULL for query-origin entries and for subject entries (whose aggregate_id is a
              // hash).
              ps.setString(4, entry.aggregateType() != null ? entry.aggregateType().value() : null);
              ps.setString(5, entry.userId() != null ? entry.userId().value() : null);
              ps.setTimestamp(6, occurredAt);
              ps.setString(7, entry.outcome().name());
              ps.setString(8, entry.errorMessage());
              ps.setInt(9, entry.eventCount());
              ps.setString(
                  10, entry.correlationId() != null ? entry.correlationId().value() : null);
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to save audit entry: "
              + LogSanitizer.sanitizeForLog(
                  entry.commandId() != null ? entry.commandId().value() : null),
          e);
    }
  }
}
