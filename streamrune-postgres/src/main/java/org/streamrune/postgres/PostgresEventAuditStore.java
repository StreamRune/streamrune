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

  // INSERT over arrays, for AppendFlight and GroupCommitFlight. It reads from n, the count of the
  // written events of the append or the batch, so one whose events are refused reaches no audit
  // row. occurred_at travels as epoch microseconds; whole seconds and the rest are added apart,
  // each an exact interval.
  private static final String FRAGMENT_INSERT =
      ", au AS (INSERT INTO event_audit_log (event_id, event_type, aggregate_type, aggregate_id,"
          + " version, command_id, correlation_id, causation_id, user_id, occurred_at)"
          + " SELECT u.id, u.et, u.agt, u.agi, u.v, u.cmd, u.cor, u.cau, u.usr,"
          + " TIMESTAMPTZ 'epoch' + (u.at / 1000000) * INTERVAL '1 second'"
          + " + (u.at % 1000000) * INTERVAL '1 microsecond'"
          + " FROM n, unnest(";

  private static final String FRAGMENT_ARRAYS =
      "?::text[], ?::text[], ?::text[], ?::text[], ?::bigint[], ?::text[],"
          + " ?::text[], ?::text[], ?::text[], ?::bigint[]";

  private static final String FRAGMENT_COLUMNS = "id, et, agt, agi, v, cmd, cor, cau, usr, at";

  private static final String FLIGHT_FRAGMENT =
      FRAGMENT_INSERT
          + FRAGMENT_ARRAYS
          + ") WITH ORDINALITY AS u("
          + FRAGMENT_COLUMNS
          + ", ord) WHERE n.written > 0 ORDER BY u.ord)";

  // Each entry carries the 1-based index of its append in the batch; the entries of an append the
  // batch did not store are left out.
  private static final String BATCH_FRAGMENT =
      FRAGMENT_INSERT
          + "?::int[], "
          + FRAGMENT_ARRAYS
          + ") WITH ORDINALITY AS u(item, "
          + FRAGMENT_COLUMNS
          + ", ord) WHERE n.written > 0 AND "
          + GroupCommitFlight.stored("u.item")
          + " ORDER BY u.ord)";

  private static final String FAILED = "Failed to save event audit entries";

  /**
   * The earliest {@code TIMESTAMPTZ}, 4714-11-24 00:00:00 BC UTC ({@code -4713-11-24T00:00:00Z}),
   * in epoch microseconds. The latest one is beyond every count of microseconds a {@code long}
   * holds.
   */
  static final long EARLIEST_MICROS = -210_866_803_200_000_000L;

  private final DataSource dataSource;

  /**
   * Creates a store on the data source.
   *
   * @param dataSource the data source of the store
   * @throws IllegalArgumentException if {@code dataSource} is {@code null}
   */
  public PostgresEventAuditStore(DataSource dataSource) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    this.dataSource = dataSource;
  }

  /** The data source this store reads through, for {@link CompanionStores}. */
  DataSource dataSource() {
    return dataSource;
  }

  /**
   * {@inheritDoc}
   *
   * @throws IllegalArgumentException if {@code entry.occurredAt()} is beyond what a {@link
   *     Timestamp} holds, before any I/O
   */
  @Override
  public void save(EventAuditEntry entry) {
    Objects.requireNonNull(entry, "entry is required");
    saveAll(List.of(entry));
  }

  /**
   * {@inheritDoc}
   *
   * @throws IllegalArgumentException if an entry's {@code occurredAt} is beyond what a {@link
   *     Timestamp} holds, before any I/O
   */
  @Override
  public void saveAll(List<EventAuditEntry> entries) {
    Objects.requireNonNull(entries, "entries is required");
    for (EventAuditEntry entry : entries) {
      Objects.requireNonNull(entry, "entries must not contain null");
    }
    if (entries.isEmpty()) {
      return;
    }
    List<Timestamp> occurredAt = entries.stream().map(e -> Timestamp.from(e.occurredAt())).toList();

    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "event audit save",
          c -> {
            saveAll(entries, occurredAt, c);
            return null;
          });
    } catch (SQLException e) {
      throw new EventStoreException(FAILED, e);
    }
  }

  /**
   * Saves the entries, with their {@code occurredAt} as {@code occurredAt}, on {@code conn}, in its
   * transaction. An append writes its entries with {@link #flightFragment()}.
   */
  private static void saveAll(
      List<EventAuditEntry> entries, List<Timestamp> occurredAt, Connection conn)
      throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(INSERT)) {
      for (int i = 0; i < entries.size(); i++) {
        EventAuditEntry entry = entries.get(i);
        ps.setString(1, entry.eventId().value());
        ps.setString(2, entry.eventType().value());
        StreamKeys.bind(ps, 3, entry.streamId());
        ps.setLong(5, entry.version().value());
        ps.setString(6, entry.commandId().value());
        ps.setString(7, entry.correlationId().value());
        ps.setString(8, entry.causationId() != null ? entry.causationId().value() : null);
        ps.setString(9, entry.userId() != null ? entry.userId().value() : null);
        ps.setTimestamp(10, occurredAt.get(i));
        ps.addBatch();
      }
      ps.executeBatch();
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
   * The part of {@link GroupCommitFlight}'s statement that writes the audit entries of the stored
   * appends: a CTE that follows the statement's own and reads its {@code n} and {@code w}.
   */
  static String batchFragment() {
    return BATCH_FRAGMENT;
  }

  /**
   * Binds the parameters of {@link #batchFragment()} from {@code index} on, the entries of {@code
   * items} in queue order, and returns the next index. The stored values are those of {@link
   * #bindFlight}.
   */
  static int bindBatch(PreparedStatement ps, int index, List<AppendFlight.Input> items)
      throws SQLException {
    List<EventAuditEntry> entries =
        GroupCommitFlight.bindItems(ps, index, items, AppendFlight.Input::audit);
    return bindFlight(ps, index + 1, entries);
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

  /**
   * Checks that every entry's {@code occurredAt} can be bound by {@link #bindFlight} and {@link
   * #bindBatch}, so that an append refuses such an entry on its caller's thread, before it is sent
   * or joins a batch.
   *
   * @throws EventStoreException if an entry's {@code occurredAt} is too far from the epoch for a
   *     count of microseconds (the cause is the {@link ArithmeticException} of the conversion), or
   *     before 4714-11-24 BC, the earliest a {@code TIMESTAMPTZ} holds (the cause is an {@link
   *     IllegalArgumentException})
   */
  static void requireBindable(List<EventAuditEntry> entries) {
    for (EventAuditEntry entry : entries) {
      epochMicros(entry.occurredAt());
    }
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
   * @throws EventStoreException if it is too far from the epoch, or earlier than {@link
   *     #EARLIEST_MICROS}
   */
  private static long epochMicros(Instant instant) {
    long micros;
    try {
      micros =
          Math.addExact(
              Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
              (instant.getNano() + 500) / 1_000);
    } catch (ArithmeticException e) {
      throw new EventStoreException(FAILED, e);
    }
    if (micros < EARLIEST_MICROS) {
      throw new EventStoreException(
          FAILED,
          new IllegalArgumentException(
              "occurredAt is before 4714-11-24 BC, the earliest a TIMESTAMPTZ holds"));
    }
    return micros;
  }
}
