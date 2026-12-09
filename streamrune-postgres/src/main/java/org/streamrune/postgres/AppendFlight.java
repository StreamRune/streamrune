package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.EventAppendSupport.EventRow;
import org.streamrune.runtime.jdbc.StreamKeys;

/**
 * One append as one multi-statement text that ends with its own {@code COMMIT}. The driver sends it
 * as one batch with one {@code Sync}, so the server runs the whole transaction without waiting for
 * the client. In particular no client round trip happens while the transaction holds the global
 * write lane, the row lock on {@code global_offset_lock} that every append with events takes.
 *
 * <p>The statements, in order:
 *
 * <ol>
 *   <li>the transaction's settings: READ COMMITTED, and the statement and transaction bounds. They
 *       end with the transaction and leave the session's own settings alone;
 *   <li>for a keyed append: the key's advisory lock, refused when it is not free, then the claim of
 *       the inbox key;
 *   <li>for a fenced append: the saga's shared fence lock, refused when it is not free, then the
 *       read of the saga's row. The read is a statement of its own, so its snapshot is taken after
 *       the lock is granted and contains every fence-changing write the lock excludes;
 *   <li>for an append with events: one statement that checks the stream's head, takes the lane and
 *       its block of offsets ({@code streamrune_take_offsets}), and writes the events, the outbox
 *       entries and the audit entries;
 *   <li>{@code COMMIT}.
 * </ol>
 *
 * <p><b>The data dependencies of the event statement.</b> The CTE {@code c} calls {@code
 * streamrune_take_offsets} once, and only once the head matched: the function locks the row of
 * {@code global_offset_lock}, reads the highest stored offset on a snapshot taken after the lock
 * was granted, and returns the last offset of the append's block after it. A CTE with a volatile
 * call is evaluated once. The events and the outbox entries read from {@code c}, so both are
 * written while the append holds the lane: offsets and {@code outbox_events.seq} follow the commit
 * order. The audit entries read from the count of the written events, so a version conflict is
 * found before an audit row is, also when an interrupted append is repeated with the same event
 * ids. The head is read before the lane is taken, so a concurrent append can overtake the check;
 * {@code event_stream_stream_version_key} then refuses the events.
 *
 * <p><b>A refusal</b> is a server error raised by {@code streamrune_raise} with one of the
 * SQLSTATEs below. The server skips the rest of the text, {@code COMMIT} included, so the caller
 * owes exactly one {@code rollback()}, as after any other {@link SQLException}. No message and no
 * detail contains a stream id, a key or a saga id. All of this needs a connection that is not in
 * autocommit, where the statements could commit one by one: {@link #send} refuses one that is.
 *
 * <p>Nothing here unwraps the connection, names a driver class, or describes the statement before
 * it is executed: a description is a round trip of its own, and it can make the driver wait for the
 * server in the middle of the text.
 *
 * <p><b>The columns.</b> Every statement that returns rows returns the same two columns, a {@code
 * bigint} and a {@code boolean}. A driver setting or a proxy may have the driver describe the text
 * before it runs it; pgjdbc can then take the columns of one statement for another's, so statements
 * of different width would make it send a {@code Bind} the server refuses ({@code 08P01}).
 *
 * <p>An instance is immutable and serves every append of its shape.
 */
final class AppendFlight {

  /** The stream's head is not the expected version; the error's DETAIL is the head. */
  static final String VERSION_CONFLICT = "SR409";

  /** The idempotency key is already claimed by a committed append. */
  static final String KEY_CLAIMED = "SR410";

  /** The saga is not in its forward phase, or has no row. */
  static final String SAGA_NOT_FORWARD = "SR411";

  /** Another transaction holds the advisory lock of the idempotency key. */
  static final String KEY_BUSY = "SR412";

  /** Another transaction holds the saga's fence lock exclusively, or waits for it. */
  static final String FENCE_BUSY = "SR413";

  /** {@code global_offset_lock} has no row; raised by {@code streamrune_take_offsets}. */
  static final String LANE_MISSING = "SR414";

  /**
   * {@code streamrune_take_offsets} was called against its preconditions: a count below one, or a
   * transaction that is not READ COMMITTED. No flight does either.
   */
  static final String LANE_MISUSED = "SR415";

  private static final Logger log = LoggerFactory.getLogger(AppendFlight.class);

  /**
   * Pins the isolation of this one transaction. {@code Connection.setTransactionIsolation} changes
   * the session instead: the pool's next borrower would inherit it unless it is read before and
   * restored after, and behind a transaction-pooling PgBouncer it may reach another server session.
   *
   * <p>It is the first statement: PostgreSQL refuses it after a query of the same transaction when
   * it changes the isolation level. When it changes nothing it is accepted there, so it does not
   * guard against a connection whose transaction is already open.
   */
  private static final String PIN_READ_COMMITTED = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";

  private static final String LOCK_KEY =
      "SELECT NULL::bigint AS none, CASE WHEN "
          + SagaFenceLock.TRY_LOCK_KEY
          + " THEN true ELSE "
          + raise(KEY_BUSY, "idempotency key busy")
          + " END AS locked";

  private static final String CLAIM_KEY =
      "WITH cl AS (INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type,"
          + " aggregate_id, final_version, event_count) VALUES (?, ?, ?, ?, ?, ?)"
          + " ON CONFLICT (idempotency_key) DO NOTHING RETURNING 1)"
          + " SELECT NULL::bigint AS none, CASE WHEN EXISTS (SELECT 1 FROM cl) THEN true ELSE "
          + raise(KEY_CLAIMED, "idempotency key already claimed")
          + " END AS claimed";

  private static final String LOCK_FENCE =
      "SELECT NULL::bigint AS none, CASE WHEN "
          + SagaFenceLock.TRY_LOCK_SHARED
          + " THEN true ELSE "
          + raise(FENCE_BUSY, "saga fence busy")
          + " END AS locked";

  // No row reads as NULL, which is refused like a row out of its forward phase (forward(...)).
  private static final String READ_FENCE =
      "SELECT NULL::bigint AS none, CASE WHEN "
          + forward("?", "?")
          + " THEN true ELSE "
          + raise(SAGA_NOT_FORWARD, "saga not in its forward phase")
          + " END AS forward";

  // ok raises before c can take the lane: c's filter reads ok. The outbox and audit fragments
  // follow n and read c and n (class javadoc). c keeps the column name next_value (the last offset
  // of the block), which the fragments read.
  private static final String WRITE_EVENTS =
      "WITH head AS (SELECT COALESCE(MAX(version), 0) AS v FROM event_stream"
          + " WHERE aggregate_type = ? AND aggregate_id = ?),"
          + " ok AS (SELECT CASE WHEN v = ?::bigint THEN true ELSE streamrune_raise('"
          + VERSION_CONFLICT
          + "', 'version conflict', v::text) END AS go FROM head),"
          + " c AS (SELECT streamrune_take_offsets(?::int) AS next_value"
          + " WHERE (SELECT go FROM ok)),"
          + " ev AS (INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id,"
          + " version, event_type, payload, metadata, schema_version)"
          + " SELECT c.next_value - ?::int + u.ord, ?, ?, ?::bigint + u.ord, u.et, u.pl::jsonb,"
          + " u.md::jsonb, u.sv"
          + " FROM c, unnest(?::text[], ?::text[], ?::text[], ?::int[])"
          + " WITH ORDINALITY AS u(et, pl, md, sv, ord) ORDER BY u.ord RETURNING 1),"
          + " n AS (SELECT count(*) AS written FROM ev)";

  /** The message of {@link #LANE_MISSING}, as {@code streamrune_take_offsets} raises it. */
  static final String LANE_MISSING_MESSAGE = "global_offset_lock row missing";

  // Scalar columns: the driver can bound the size of the answer, so it never has to read it before
  // it sends the rest of the text. The second column only keeps the width of the other statements
  // (class javadoc): c always has its row here, since ok raises otherwise.
  private static final String LAST_OFFSET =
      " SELECT (SELECT next_value FROM c) AS last_offset, true AS counted";

  /**
   * Which parts an append has; one text per shape.
   *
   * @param keyed whether it claims an idempotency key
   * @param fenced whether it is a saga's forward command
   * @param events whether it has events
   * @param outbox whether it has outbox entries
   * @param audit whether it has audit entries
   */
  record Shape(boolean keyed, boolean fenced, boolean events, boolean outbox, boolean audit) {

    /**
     * Creates the shape.
     *
     * @throws IllegalArgumentException if it has outbox or audit entries but no events: both are
     *     written by the event statement
     */
    Shape {
      if (!events && (outbox || audit)) {
        throw new IllegalArgumentException("outbox and audit entries need events");
      }
    }
  }

  /**
   * The claim of an idempotency key.
   *
   * @param key the key
   * @param commandType the command type recorded with it
   */
  record Claim(IdempotencyKey key, String commandType) {}

  /**
   * One append.
   *
   * @param stream the stream
   * @param expected the version the stream's head must have
   * @param rows the serialized events, in order; empty for a keyed append without events. They are
   *     stored at {@code expected + 1}, {@code expected + 2} and so on, which is what their own
   *     versions have to be: those are not read
   * @param claim the claim of a keyed append, or {@code null}
   * @param forwardOf the saga whose forward command this is, or {@code null}
   * @param outbox the outbox entries, in order; may be empty
   * @param audit the audit entries, in order; may be empty
   */
  record Input(
      StreamId stream,
      Version expected,
      List<EventRow> rows,
      Claim claim,
      SagaOrigin forwardOf,
      List<OutboxEntry> outbox,
      List<EventAuditEntry> audit) {

    Input {
      Objects.requireNonNull(stream, "stream is required");
      Objects.requireNonNull(expected, "expected is required");
      Objects.requireNonNull(rows, "rows is required");
      Objects.requireNonNull(outbox, "outbox is required");
      Objects.requireNonNull(audit, "audit is required");
    }

    /** The shape of this append. */
    Shape shape() {
      return new Shape(
          claim != null, forwardOf != null, !rows.isEmpty(), !outbox.isEmpty(), !audit.isEmpty());
    }
  }

  private final Shape shape;
  private final String text;

  /** How many statements the text has: one result each, the last one the {@code COMMIT}'s. */
  private final int statements;

  /** The text of the flight, its statements joined by {@code ";\n"}. */
  String text() {
    return text;
  }

  private AppendFlight(Shape shape, List<String> statements) {
    this.shape = shape;
    this.text = String.join(";\n", statements);
    this.statements = statements.size();
  }

  /**
   * The flight of every append of {@code shape}.
   *
   * @param shape the parts of the append
   * @param bound the statement bound; the transaction as a whole is bounded one second above it
   *     ({@link StatementTimeout#transactionSql}). Both replace the session's own bounds, shorter
   *     ones included, for the transaction. Disabled, the transaction sets no bound
   */
  static AppendFlight of(Shape shape, StatementTimeout bound) {
    List<String> statements = settings(bound);
    if (shape.keyed()) {
      statements.add(LOCK_KEY);
      statements.add(CLAIM_KEY);
    }
    if (shape.fenced()) {
      statements.add(LOCK_FENCE);
      statements.add(READ_FENCE);
    }
    if (shape.events()) {
      statements.add(
          WRITE_EVENTS
              + (shape.outbox() ? PostgresOutboxStore.flightFragment() : "")
              + (shape.audit() ? PostgresEventAuditStore.flightFragment() : "")
              + LAST_OFFSET);
    }
    statements.add("COMMIT");
    return new AppendFlight(shape, statements);
  }

  /**
   * The first statements of a flight's transaction: the isolation pin and, when {@code bound} is
   * enabled, the statement bound and the transaction bound one second above it (see {@link #of}).
   * Returns a list the caller may add to.
   */
  static List<String> settings(StatementTimeout bound) {
    List<String> statements = new ArrayList<>();
    statements.add(PIN_READ_COMMITTED);
    if (bound.enabled()) {
      statements.add(bound.setLocalSql());
      statements.add(StatementTimeout.STOP_TRANSACTION_TIMER_SQL);
      statements.add(bound.transactionSql());
    }
    return statements;
  }

  /**
   * Whether the saga is in its forward phase, as a boolean expression over {@code sagaId} and
   * {@code sagaType} (parameters or columns): true or false from the saga's row, {@code NULL} when
   * it has no row, which a flight refuses like a row out of its forward phase. A stamp is never
   * cleared and a terminal status never left, so the predicate only ever turns from true to false
   * (a row created later turns it from false to true, which admits nothing that was refused).
   */
  static String forward(String sagaId, String sagaType) {
    return "(SELECT episode_version IS NULL"
        + " AND status NOT IN ('COMPLETED', 'COMPENSATED', 'FAILED')"
        + " FROM saga_state WHERE saga_id = "
        + sagaId
        + " AND saga_type = "
        + sagaType
        + ")";
  }

  /**
   * Sends the append and waits for its outcome. Returns only after the result of the {@code COMMIT}
   * was read: the append is durable and the connection has no open transaction.
   *
   * <p>Once that result was read the append is never reported as failed: a failure to close the
   * statement afterwards is logged.
   *
   * <p>The statement is made and bound on the calling thread, where a connection that is fetched at
   * its first statement finds what belongs to that thread. Only its execution goes through {@code
   * interrupts}.
   *
   * @param conn a connection with {@code autoCommit == false} and no open transaction. An open one
   *     is not detected: unless the connection refuses {@code commit()}, its work is committed
   *     before the flight is sent, whatever becomes of the append
   * @param in the append, of this flight's shape
   * @param interrupts the append's
   * @return the global offset of the last event; empty for an append without events. The offsets
   *     are the block that ends there
   * @throws IllegalArgumentException if {@code in} has another shape; nothing was sent
   * @throws IllegalStateException if {@code conn} is in autocommit; nothing was sent
   * @throws SQLException if the append was refused or failed, or its outcome is unknown; the caller
   *     rolls back once. A server error that leaves the session alive, a refusal included, proves
   *     that nothing was committed. A lost connection, a session the server ended ({@code 25P04},
   *     {@code 57P01}) and a missing result do not: the append may be durable
   */
  OptionalLong send(Connection conn, Input in, AppendInterrupts interrupts) throws SQLException {
    if (!in.shape().equals(shape)) {
      throw new IllegalArgumentException(
          "an append of " + in.shape() + " needs its own flight, not the one of " + shape);
    }
    if (conn.getAutoCommit()) {
      throw new IllegalStateException("an append needs a connection with autoCommit off");
    }
    OptionalLong last = OptionalLong.empty();
    boolean committed = false;
    try (PreparedStatement ps = conn.prepareStatement(text)) {
      bind(ps, in);
      // The flight commits by its text, which no pool sees. A connection that takes part in a
      // transaction its owner ends (a JTA transaction, XA) refuses commit(): asking it first
      // refuses the append before the flight would commit the owner's work. The connection is asked
      // once the statement is bound: one that is fetched at its first statement ignores a commit()
      // before that. With no open transaction the driver sends nothing for it.
      conn.commit();
      last = interrupts.send(() -> execute(ps));
      committed = true;
    } catch (SQLException | RuntimeException failure) {
      if (!committed) {
        throw failure;
      }
      log.warn(
          "The append committed, then closing its statement failed; its result is returned: {}",
          failure.toString());
    }
    return last;
  }

  private void bind(PreparedStatement ps, Input in) throws SQLException {
    long expected = in.expected().value();
    int count = in.rows().size();
    int i = 1;
    if (shape.keyed()) {
      IdempotencyKey key = in.claim().key();
      ps.setInt(i++, SagaFenceLock.objectId(key));
      ps.setString(i++, key.value());
      ps.setString(i++, in.claim().commandType());
      StreamKeys.bind(ps, i, in.stream());
      i += 2;
      ps.setLong(i++, expected + count);
      ps.setInt(i++, count);
    }
    if (shape.fenced()) {
      SagaOrigin saga = in.forwardOf();
      ps.setInt(i++, SagaFenceLock.objectId(saga.sagaType(), saga.sagaId()));
      ps.setString(i++, saga.sagaId().value());
      ps.setString(i++, saga.sagaType().value());
    }
    if (!shape.events()) {
      return;
    }
    StreamKeys.bind(ps, i, in.stream());
    i += 2;
    ps.setLong(i++, expected);
    ps.setInt(i++, count);
    ps.setInt(i++, count);
    StreamKeys.bind(ps, i, in.stream());
    i += 2;
    ps.setLong(i++, expected);
    i = bindTexts(ps, i, in.rows(), EventRow::eventType);
    i = bindTexts(ps, i, in.rows(), EventRow::payloadJson);
    i = bindTexts(ps, i, in.rows(), EventRow::metadataJson);
    Integer[] schemaVersions =
        in.rows().stream().map(EventRow::schemaVersion).toArray(Integer[]::new);
    ps.setArray(i++, ps.getConnection().createArrayOf("int4", schemaVersions));
    if (shape.outbox()) {
      i = PostgresOutboxStore.bindFlight(ps, i, in.outbox());
    }
    if (shape.audit()) {
      PostgresEventAuditStore.bindFlight(ps, i, in.audit());
    }
  }

  /**
   * Binds one column of {@code rows} as a {@code text[]} at {@code index}; a {@code null} value
   * stays {@code null}. Returns the next index.
   */
  static <T> int bindTexts(
      PreparedStatement ps, int index, List<T> rows, Function<? super T, String> column)
      throws SQLException {
    String[] values = new String[rows.size()];
    for (int row = 0; row < values.length; row++) {
      values[row] = column.apply(rows.get(row));
    }
    ps.setArray(index, ps.getConnection().createArrayOf("text", values));
    return index + 1;
  }

  /**
   * Runs the text and walks every result up to the {@code COMMIT}'s. The server cannot reach {@code
   * COMMIT} after an error in the text, so its result means that the append is durable.
   */
  private OptionalLong execute(PreparedStatement ps) throws SQLException {
    boolean isRows = ps.execute();
    OptionalLong last = OptionalLong.empty();
    int commit = statements - 1;
    for (int result = 0; result < commit; result++) {
      if (shape.events() && result == commit - 1) {
        if (!isRows) {
          throw new SQLException("The append's last offset is missing from its results");
        }
        // Not closed here: the statement's next result closes it.
        ResultSet rows = ps.getResultSet();
        rows.next();
        last = OptionalLong.of(rows.getLong(1));
      }
      isRows = ps.getMoreResults();
    }
    if (isRows || ps.getUpdateCount() < 0) {
      throw new SQLException("The result of the append's COMMIT is missing");
    }
    return last;
  }

  /** The call that raises {@code state}, as a boolean expression. */
  static String raise(String state, String message) {
    return "streamrune_raise('" + state + "', '" + message + "', NULL)";
  }
}
