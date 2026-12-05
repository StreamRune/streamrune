package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.function.ToLongFunction;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.audit.EventAuditStore;
import org.streamrune.runtime.jdbc.StreamKeys;

/**
 * PostgreSQL-backed {@link EventAuditStore}. Appends event audit entries to the {@code
 * event_audit_log} table created by the event-store baseline migration ({@code
 * V001__streamrune_baseline.sql}).
 *
 * <p>The public methods borrow a connection of their own. The entries of an append of {@link
 * PostgresEventStore} are written in that append's transaction: this class gives {@link
 * AppendFlight} the SQL fragment and binds its values.
 */
public final class PostgresEventAuditStore implements EventAuditStore {

  private static final Logger log = LoggerFactory.getLogger(PostgresEventAuditStore.class);

  private static final String INSERT =
      "INSERT INTO event_audit_log "
          + "(event_id, event_type, aggregate_type, aggregate_id, version, command_id, "
          + "correlation_id, causation_id, user_id, occurred_at) "
          + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

  // INSERT over arrays, for AppendFlight. It reads from n, the count of the append's written
  // events, so an append whose events are refused reaches no audit row. occurred_at travels as
  // epoch microseconds; whole seconds and the rest are added apart, each an exact interval.
  private static final String FLIGHT_FRAGMENT =
      ", au AS (INSERT INTO event_audit_log (event_id, event_type, aggregate_type, aggregate_id,"
          + " version, command_id, correlation_id, causation_id, user_id, occurred_at)"
          + " SELECT u.id, u.et, u.agt, u.agi, u.v, u.cmd, u.cor, u.cau, u.usr,"
          + " TIMESTAMPTZ 'epoch' + (u.at / 1000000) * INTERVAL '1 second'"
          + " + (u.at % 1000000) * INTERVAL '1 microsecond'"
          + " FROM n, unnest(?::text[], ?::text[], ?::text[], ?::text[], ?::bigint[], ?::text[],"
          + " ?::text[], ?::text[], ?::text[], ?::bigint[])"
          + " WITH ORDINALITY AS u(id, et, agt, agi, v, cmd, cor, cau, usr, at, ord)"
          + " WHERE n.written > 0 ORDER BY u.ord)";

  private final DataSource dataSource;

  public PostgresEventAuditStore(DataSource dataSource) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    this.dataSource = dataSource;
  }

  @Override
  public void save(EventAuditEntry entry) {
    Objects.requireNonNull(entry, "entry is required");
    saveAll(List.of(entry));
  }

  @Override
  public void saveAll(List<EventAuditEntry> entries) {
    Objects.requireNonNull(entries, "entries is required");
    for (EventAuditEntry entry : entries) {
      Objects.requireNonNull(entry, "entries must not contain null");
    }
    if (entries.isEmpty()) {
      return;
    }

    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "event audit save",
          c -> {
            saveAll(entries, c);
            return null;
          });
    } catch (EventStoreException e) {
      throw e;
    } catch (Exception e) {
      throw new EventStoreException("Failed to save event audit entries", e);
    }
  }

  /**
   * Saves the entries on {@code conn}, in its transaction. An append writes its entries with {@link
   * #flightFragment()}.
   */
  private static void saveAll(List<EventAuditEntry> entries, Connection conn) {
    try (PreparedStatement ps = conn.prepareStatement(INSERT)) {
      for (EventAuditEntry entry : entries) {
        ps.setString(1, entry.eventId().value());
        ps.setString(2, entry.eventType().value());
        StreamKeys.bind(ps, 3, entry.streamId());
        ps.setLong(5, entry.version().value());
        ps.setString(6, entry.commandId().value());
        ps.setString(7, entry.correlationId().value());
        ps.setString(8, entry.causationId() != null ? entry.causationId().value() : null);
        ps.setString(9, entry.userId() != null ? entry.userId().value() : null);
        ps.setTimestamp(10, Timestamp.from(entry.occurredAt()));
        ps.addBatch();
      }
      ps.executeBatch();
    } catch (Exception e) {
      throw new EventStoreException("Failed to save event audit entries", e);
    }
  }

  /**
   * The part of {@link AppendFlight}'s event statement that writes the audit entries: a CTE that
   * follows the statement's own and reads its {@code n}.
   */
  static String flightFragment() {
    return FLIGHT_FRAGMENT;
  }

  /**
   * Binds the parameters of {@link #flightFragment()} from {@code index} on and returns the next
   * index. The stored values are those of {@link #saveAll}.
   */
  static int bindFlight(PreparedStatement ps, int index, List<EventAuditEntry> entries)
      throws SQLException {
    int i = index;
    i = AppendFlight.bindTexts(ps, i, entries, entry -> entry.eventId().value());
    i = AppendFlight.bindTexts(ps, i, entries, entry -> entry.eventType().value());
    i = AppendFlight.bindTexts(ps, i, entries, entry -> entry.streamId().aggregateType().value());
    i = AppendFlight.bindTexts(ps, i, entries, entry -> entry.streamId().aggregateId().value());
    i = bindLongs(ps, i, entries, entry -> entry.version().value());
    i = AppendFlight.bindTexts(ps, i, entries, entry -> entry.commandId().value());
    i = AppendFlight.bindTexts(ps, i, entries, entry -> entry.correlationId().value());
    i =
        AppendFlight.bindTexts(
            ps,
            i,
            entries,
            entry -> entry.causationId() != null ? entry.causationId().value() : null);
    i =
        AppendFlight.bindTexts(
            ps, i, entries, entry -> entry.userId() != null ? entry.userId().value() : null);
    return bindLongs(ps, i, entries, entry -> epochMicros(entry.occurredAt()));
  }

  private static int bindLongs(
      PreparedStatement ps,
      int index,
      List<EventAuditEntry> entries,
      ToLongFunction<EventAuditEntry> column)
      throws SQLException {
    Long[] values = entries.stream().mapToLong(column).boxed().toArray(Long[]::new);
    ps.setArray(index, ps.getConnection().createArrayOf("int8", values));
    return index + 1;
  }

  /**
   * {@code instant} in the microseconds a {@code TIMESTAMPTZ} keeps, rounded half up.
   *
   * @throws EventStoreException if it is too far from the epoch
   */
  private static long epochMicros(Instant instant) {
    try {
      return Math.addExact(
          Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
          (instant.getNano() + 500) / 1_000);
    } catch (ArithmeticException e) {
      throw new EventStoreException("Failed to save event audit entries", e);
    }
  }
}
