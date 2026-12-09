package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.LongStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.postgres.AppendFlight.Input;
import org.streamrune.runtime.jdbc.EventAppendSupport.EventRow;

/**
 * A batch of appends as one multi-statement text that ends with its own {@code COMMIT}: one
 * transaction, one {@code Sync}, one hold of the global write lane ({@code
 * streamrune_take_offsets}) and one WAL flush for the whole batch. Each append is decided on its
 * own and comes back as one result row; an append that loses writes nothing and does not hold the
 * others back.
 *
 * <p>The statements, in order:
 *
 * <ol>
 *   <li>the transaction's settings, as {@link AppendFlight#settings}: READ COMMITTED, and the
 *       statement and transaction bounds; then {@value #ONE_PLAN} ({@link #ONE_PLAN}) and {@value
 *       #READ_BY_INDEX} ({@link #READ_BY_INDEX});
 *   <li>when an append is keyed: the advisory lock of every key ({@link
 *       SagaFenceLock#TRY_LOCK_KEY}), tried and never waited for. The appends whose lock was not
 *       granted are listed in the transaction-local setting {@value #KEY_BUSY_SETTING};
 *   <li>when an append is fenced: the shared fence lock of every saga ({@link
 *       SagaFenceLock#TRY_LOCK_SHARED}) the same way, into {@value #FENCE_BUSY_SETTING};
 *   <li>one statement that decides every append and writes the stored ones. It is a statement of
 *       its own, so its snapshot is taken after the locks were granted and contains every write the
 *       locks exclude, as the fence read of {@link AppendFlight} does;
 *   <li>{@code COMMIT}.
 * </ol>
 *
 * <p><b>The decision</b> of an append, in the order of {@link AppendFlight}'s checks: its key's
 * lock was not granted; its key is claimed (a {@code command_inbox} row exists, looked up by the
 * primary key for each append on its own); its saga's fence lock was not granted; its saga is not
 * in its forward phase ({@link AppendFlight#forward}); it has events and the head of its stream is
 * not the expected version; otherwise it is stored. An append without events, which only claims its
 * key, does not consult the head, as in {@link AppendFlight}: its claim records the expected
 * version as its final one. The head is read before the lane is taken, so another transaction can
 * overtake the check; {@code event_stream_stream_version_key} then refuses the batch as a whole.
 * The decisions are taken on one snapshot, so the appends of a batch name distinct streams and
 * distinct keys: two appends of one stream would be decided on the same head.
 *
 * <p><b>The writes.</b> The CTE {@code c} calls {@code streamrune_take_offsets} once, for the
 * events of the stored appends, and only when there are any: a batch in which every append lost
 * does not take the lane. The function locks the row of {@code global_offset_lock}, reads the
 * highest stored offset on a snapshot taken after the lock was granted, and returns the last offset
 * of the batch's block after it. The events take the offsets of that block in queue order, so the
 * stored appends hold dense blocks one after the other ({@link Sent#offsetsOf}). The inbox rows of
 * the stored keyed appends are written as {@link AppendFlight} writes them; their absence was
 * decided under the key's lock, so they are inserted without {@code ON CONFLICT}. The outbox
 * entries read {@code c} and the audit entries the count of the written events ({@link
 * PostgresOutboxStore#batchFragment()}, {@link PostgresEventAuditStore#batchFragment()}), as in
 * {@link AppendFlight}.
 *
 * <p><b>A refusal of the server</b> — a missing lane row ({@link AppendFlight#LANE_MISSING}), a
 * unique key, data a column refuses — aborts the whole batch: the server skips the rest of the
 * text, {@code COMMIT} included, and the caller owes exactly one {@code rollback()}. No message or
 * detail raised here contains a stream id, a key or a saga id. {@link
 * PostgresConnectionFailures#outcomeUnknown} tells a failure after which the batch may be durable.
 *
 * <p><b>The columns.</b> Every statement that returns rows returns the same four: the append's
 * 1-based index and its decision ({@code int}), the head of its stream and the batch's last offset
 * ({@code bigint}). The locks' statements return them as {@code NULL}. Fixed-width columns let the
 * driver bound the size of every answer, so it sends the whole text before it reads one, and the
 * same columns everywhere keep a driver that describes the text from taking the columns of one
 * statement for another's (see {@link AppendFlight}). Every statement without rows (the settings)
 * comes before every statement with rows, the {@code COMMIT} after them: a driver that describes
 * the text matches the answers to the statements through one queue, and a statement without rows
 * between two with rows would be given the columns of the next one.
 *
 * <p>An instance is immutable and serves every batch of its shape or a narrower one.
 */
final class GroupCommitFlight {

  /** The transaction-local list of the appends whose key lock was not granted. */
  private static final String KEY_BUSY_SETTING = "streamrune.key_busy";

  /** The transaction-local list of the appends whose fence lock was not granted. */
  private static final String FENCE_BUSY_SETTING = "streamrune.fence_busy";

  private static final Logger log = LoggerFactory.getLogger(GroupCommitFlight.class);

  /**
   * Has the server keep one plan of each statement of the text, once the driver prepared it there.
   * The plans do not depend on the batch's values, which are arrays; left to choose, the server can
   * judge a plan made for one batch's values cheaper than its plan for every batch and plan the
   * deciding statement again for each batch, which costs about as much as running it.
   */
  private static final String ONE_PLAN = "SET LOCAL plan_cache_mode = force_generic_plan";

  /**
   * Has the planner read {@code event_stream}, {@code command_inbox} and {@code saga_state} through
   * their indexes, whatever their statistics say; set for every batch. The batch looks each
   * append's stream head, key and saga up on its own, so no plan can read a whole table once for
   * the batch; but a plan made while a table was empty or nearly so reads the whole table for every
   * append instead, and the server keeps that plan for the batches after the table grew until the
   * next {@code ANALYZE}. Every read of the text is of rows by their key (the head of a stream, a
   * key's claim, a saga's row, the lane row, the highest offset), so the setting only rules out
   * reading a whole table.
   */
  private static final String READ_BY_INDEX = "SET LOCAL enable_seqscan = off";

  /** The columns of every result, without a value. */
  private static final String NO_VALUES =
      "SELECT NULL::int AS item, NULL::int AS decision, NULL::bigint AS head,"
          + " NULL::bigint AS last_offset";

  // One row per append, in queue order, with the head of its stream.
  private static final String ITEMS =
      "WITH it AS MATERIALIZED (SELECT x.i::int AS i, x.agt, x.agi, x.ex, x.cnt, x.k, x.ct, x.sid,"
          + " x.sty, COALESCE(h.v, 0) AS head"
          + " FROM unnest(?::text[], ?::text[], ?::bigint[], ?::int[], ?::text[], ?::text[],"
          + " ?::text[], ?::text[]) WITH ORDINALITY AS x(agt, agi, ex, cnt, k, ct, sid, sty, i)"
          + " LEFT JOIN LATERAL (SELECT e.version AS v FROM event_stream e"
          + " WHERE e.aggregate_type = x.agt AND e.aggregate_id = x.agi"
          + " ORDER BY e.version DESC LIMIT 1) h ON true)";

  // w holds the decisions by index for the filters of u, the claims and the fragments. c takes the
  // lane only when stored events exist; the events read c, so they are written while the batch
  // holds the lane. c keeps the column name next_value (the last offset of the block), which the
  // fragments read. n counts the written events once: a fragment that reads it once per entry
  // would, with the count inlined, count the events again for every entry.
  private static final String WRITE_EVENTS =
      ", w AS MATERIALIZED (SELECT array_agg(d.r ORDER BY d.i) AS rs FROM d),"
          + " u AS MATERIALIZED (SELECT it.agt, it.agi,"
          + " it.ex + row_number() OVER (PARTITION BY v.item ORDER BY v.ord) AS ver,"
          + " v.et, v.pl, v.md, v.sv, row_number() OVER (ORDER BY v.ord) AS rn"
          + " FROM unnest(?::int[], ?::text[], ?::text[], ?::text[], ?::int[])"
          + " WITH ORDINALITY AS v(item, et, pl, md, sv, ord)"
          + " JOIN it ON it.i = v.item WHERE "
          + stored("v.item")
          + "),"
          + " tot AS MATERIALIZED (SELECT count(*) AS t FROM u),"
          + " c AS (SELECT streamrune_take_offsets((SELECT t FROM tot)::int) AS next_value"
          + " WHERE (SELECT t FROM tot) > 0),"
          + " ev AS (INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id,"
          + " version, event_type, payload, metadata, schema_version)"
          + " SELECT c.next_value - (SELECT t FROM tot) + u.rn, u.agt, u.agi, u.ver, u.et,"
          + " u.pl::jsonb, u.md::jsonb, u.sv FROM c, u ORDER BY u.rn RETURNING 1),"
          + " n AS MATERIALIZED (SELECT count(*) AS written FROM ev)";

  // The values of AppendFlight's claim: final_version = expected + count, event_count = count.
  private static final String CLAIM_KEYS =
      ", cl AS (INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type,"
          + " aggregate_id, final_version, event_count)"
          + " SELECT it.k, it.ct, it.agt, it.agi, it.ex + it.cnt, it.cnt FROM it"
          + " WHERE it.k IS NOT NULL AND "
          + stored("it.i")
          + " ORDER BY it.i)";

  // c has no row when the batch stored no event: the last offset is then NULL.
  private static final String DECISIONS =
      " SELECT d.i AS item, d.r AS decision, d.head, (SELECT next_value FROM c) AS last_offset"
          + " FROM d ORDER BY d.i";

  /**
   * Which parts the appends of a batch have; one text per shape. Every batch has events, also one
   * whose appends only claim keys: its event statement then writes none.
   *
   * @param keyed whether an append claims an idempotency key
   * @param fenced whether an append is a saga's forward command
   * @param outbox whether an append has outbox entries
   * @param audit whether an append has audit entries
   */
  record Shape(boolean keyed, boolean fenced, boolean outbox, boolean audit) {

    /**
     * The shape that serves every append of {@code items}: each part that one of them has.
     *
     * @throws IllegalArgumentException if an append has outbox or audit entries but no events
     */
    static Shape of(List<Input> items) {
      boolean keyed = false;
      boolean fenced = false;
      boolean outbox = false;
      boolean audit = false;
      for (Input in : items) {
        AppendFlight.Shape shape = in.shape();
        keyed |= shape.keyed();
        fenced |= shape.fenced();
        outbox |= shape.outbox();
        audit |= shape.audit();
      }
      return new Shape(keyed, fenced, outbox, audit);
    }

    /** Whether this shape serves an append of {@code shape}. */
    boolean serves(AppendFlight.Shape shape) {
      return (keyed || !shape.keyed())
          && (fenced || !shape.fenced())
          && (outbox || !shape.outbox())
          && (audit || !shape.audit());
    }
  }

  /** What the batch decided for one append; its ordinal is its code in the result rows. */
  enum Decision {
    /** Stored: its events, claim, outbox and audit entries are durable with the batch. */
    STORED,
    /** Another transaction holds its key's lock; it wrote nothing. */
    KEY_BUSY,
    /** Its key is claimed by a committed append; it wrote nothing. */
    KEY_CLAIMED,
    /** Another transaction holds its saga's fence lock exclusively, or waits for it. */
    FENCE_BUSY,
    /** Its saga is not in its forward phase, or has no row; it wrote nothing. */
    NOT_FORWARD,
    /**
     * It has events and the head of its stream is not the expected version; it wrote nothing. An
     * append without events does not consult the head.
     */
    VERSION_CONFLICT
  }

  /**
   * The outcome of one append.
   *
   * @param decision what the batch decided
   * @param head the head of the append's stream as the decision read it, before the batch's writes
   */
  record Decided(Decision decision, long head) {

    Decided {
      Objects.requireNonNull(decision, "decision is required");
    }
  }

  /**
   * The outcome of a committed batch.
   *
   * @param items the outcome of each append, in queue order
   * @param last the global offset of the batch's last event; empty when it stored no event
   */
  record Sent(List<Decided> items, OptionalLong last) {

    Sent {
      items = List.copyOf(items);
      Objects.requireNonNull(last, "last is required");
    }

    /**
     * The global offsets of the events of the stored append {@code i}. The stored appends hold
     * dense blocks one after the other in queue order, the last one ending at {@link #last()}.
     *
     * @param i the append's index in the batch, from 0
     * @param inputs the batch's appends, as sent
     * @throws IllegalArgumentException if the append was not stored, or {@code inputs} is not the
     *     batch
     */
    List<GlobalOffset> offsetsOf(int i, List<Input> inputs) {
      if (inputs.size() != items.size()) {
        throw new IllegalArgumentException(
            "the batch has " + items.size() + " appends, not " + inputs.size());
      }
      if (items.get(i).decision() != Decision.STORED) {
        throw new IllegalArgumentException("append " + i + " of the batch was not stored");
      }
      int count = inputs.get(i).rows().size();
      if (count == 0) {
        return List.of();
      }
      long before = 0;
      long total = 0;
      for (int item = 0; item < items.size(); item++) {
        if (items.get(item).decision() == Decision.STORED) {
          int events = inputs.get(item).rows().size();
          total += events;
          if (item < i) {
            before += events;
          }
        }
      }
      long first = last.orElseThrow() - total + before + 1;
      return LongStream.range(first, first + count).mapToObj(GlobalOffset::of).toList();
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

  private GroupCommitFlight(Shape shape, List<String> statements) {
    this.shape = shape;
    this.text = String.join(";\n", statements);
    this.statements = statements.size();
  }

  /**
   * The flight of every batch of {@code shape}.
   *
   * @param shape the parts of the batch's appends
   * @param bound the statement bound, applied as {@link AppendFlight#of} applies it; disabled, the
   *     transaction sets no bound
   */
  static GroupCommitFlight of(Shape shape, StatementTimeout bound) {
    List<String> statements = AppendFlight.settings(bound);
    statements.add(ONE_PLAN);
    statements.add(READ_BY_INDEX);
    if (shape.keyed()) {
      statements.add(tryLocks(KEY_BUSY_SETTING, SagaFenceLock.tryLockKey("t.lock_id")));
    }
    if (shape.fenced()) {
      statements.add(tryLocks(FENCE_BUSY_SETTING, SagaFenceLock.tryLockShared("t.lock_id")));
    }
    statements.add(
        ITEMS
            + decide(shape)
            + WRITE_EVENTS
            + (shape.keyed() ? CLAIM_KEYS : "")
            + (shape.outbox() ? PostgresOutboxStore.batchFragment() : "")
            + (shape.audit() ? PostgresEventAuditStore.batchFragment() : "")
            + DECISIONS);
    statements.add("COMMIT");
    return new GroupCommitFlight(shape, statements);
  }

  /**
   * The statement that tries {@code tryLock} for every append that has the lock; its parameters are
   * the appends' indexes and their lock ids. It lists the indexes whose lock was not granted in the
   * transaction-local {@code setting}, as an {@code int[]} literal.
   */
  private static String tryLocks(String setting, String tryLock) {
    return NO_VALUES
        + " FROM (SELECT set_config('"
        + setting
        + "', COALESCE(array_agg(t.item)::text, '{}'), true)"
        + " FROM unnest(?::int[], ?::int[]) AS t(item, lock_id) WHERE NOT "
        + tryLock
        + ") AS refused";
  }

  /** The CTE {@code d}: the decision of every append, the first check that refuses it. */
  private static String decide(Shape shape) {
    StringBuilder d = new StringBuilder(", d AS MATERIALIZED (SELECT it.i, it.head, CASE");
    if (shape.keyed()) {
      when(d, "it.i = ANY (current_setting('" + KEY_BUSY_SETTING + "')::int[])", Decision.KEY_BUSY);
      // A scalar subquery, run for each append with its key: the planner may turn an EXISTS into
      // one hashed read of the whole inbox for the batch. The primary key allows at most one row;
      // none reads as NULL, which the CASE passes over like false.
      when(
          d,
          "it.k IS NOT NULL AND (SELECT true FROM command_inbox ci"
              + " WHERE ci.idempotency_key = it.k)",
          Decision.KEY_CLAIMED);
    }
    if (shape.fenced()) {
      when(
          d,
          "it.i = ANY (current_setting('" + FENCE_BUSY_SETTING + "')::int[])",
          Decision.FENCE_BUSY);
      when(
          d,
          "it.sid IS NOT NULL AND " + AppendFlight.forward("it.sid", "it.sty") + " IS NOT TRUE",
          Decision.NOT_FORWARD);
    }
    // As in AppendFlight, only an append with events checks the head.
    when(d, "it.cnt > 0 AND it.head <> it.ex", Decision.VERSION_CONFLICT);
    return d.append(" ELSE ")
        .append(Decision.STORED.ordinal())
        .append(" END AS r FROM it)")
        .toString();
  }

  private static void when(StringBuilder d, String condition, Decision decision) {
    d.append(" WHEN ").append(condition).append(" THEN ").append(decision.ordinal());
  }

  /**
   * Whether the batch stores the append whose 1-based index is {@code item} (an expression), as a
   * boolean expression over the CTE {@code w} of the batch's statement.
   */
  static String stored(String item) {
    return "((SELECT rs FROM w))[" + item + "] = " + Decision.STORED.ordinal();
  }

  /**
   * Binds at {@code index}, as an {@code int[]}, the 1-based index of the append of every entry
   * {@code part} gives the appends of {@code items}, and returns those entries in the same order:
   * the appends' entries one after the other, in queue order.
   */
  static <T> List<T> bindItems(
      PreparedStatement ps, int index, List<Input> items, Function<Input, List<T>> part)
      throws SQLException {
    List<Integer> owners = new ArrayList<>();
    List<T> entries = new ArrayList<>();
    for (int item = 0; item < items.size(); item++) {
      for (T entry : part.apply(items.get(item))) {
        owners.add(item + 1);
        entries.add(entry);
      }
    }
    ps.setArray(index, ps.getConnection().createArrayOf("int4", owners.toArray()));
    return entries;
  }

  /**
   * Sends the batch and waits for its outcome. Returns only after the result of the {@code COMMIT}
   * was read: the stored appends are durable and the connection has no open transaction.
   *
   * <p>Once that result was read the batch is never reported as failed: a failure to close the
   * statement afterwards is logged.
   *
   * @param conn a connection with {@code autoCommit == false} and no open transaction. An open one
   *     is not detected: unless the connection refuses {@code commit()}, its work is committed
   *     before the flight is sent, whatever becomes of the batch
   * @param items the batch's appends, in queue order; each of a shape this flight serves, the
   *     streams and the keys distinct
   * @param handOver run once the batch is bound and the connection checked, just before the text is
   *     executed: nothing of the batch was sent before it ran
   * @return the outcome of every append and the batch's last offset
   * @throws IllegalArgumentException if {@code items} is empty, has an append this flight does not
   *     serve, or two appends of one stream or of one key; nothing was sent
   * @throws IllegalStateException if {@code conn} is in autocommit; nothing was sent
   * @throws SQLException if the batch was refused or failed, or its outcome is unknown; the caller
   *     rolls back once. A server error that leaves the session alive proves that nothing of the
   *     batch was committed; one for which {@link PostgresConnectionFailures#outcomeUnknown} holds
   *     does not
   */
  Sent send(Connection conn, List<Input> items, Runnable handOver) throws SQLException {
    if (items.isEmpty()) {
      throw new IllegalArgumentException("a batch needs at least one append");
    }
    requireDistinct(items);
    for (Input in : items) {
      if (!shape.serves(in.shape())) {
        throw new IllegalArgumentException(
            "an append of " + in.shape() + " needs another flight than the one of " + shape);
      }
    }
    if (conn.getAutoCommit()) {
      throw new IllegalStateException("a batch of appends needs a connection with autoCommit off");
    }
    Sent sent = null;
    boolean committed = false;
    try (PreparedStatement ps = conn.prepareStatement(text)) {
      // Every decision arrives with the text's answer. A fetch size (defaultRowFetchSize) would
      // have the driver read them through a portal the text's own COMMIT closes, and fail to read
      // the rest of a batch that is durable.
      ps.setFetchSize(0);
      bind(ps, items);
      // As in AppendFlight.send: a connection whose transaction another owner ends refuses this
      // before the flight would commit that owner's work.
      conn.commit();
      handOver.run();
      sent = execute(ps, items.size());
      committed = true;
    } catch (SQLException | RuntimeException failure) {
      if (!committed) {
        throw failure;
      }
      log.warn(
          "A batch of appends committed, then closing its statement failed; its result is"
              + " returned: {}",
          failure.toString());
    }
    return sent;
  }

  /**
   * Refuses a batch with two appends of one stream or of one key: they would be decided on one
   * snapshot, so the second would be refused for a head or a claim that the first one writes.
   */
  private static void requireDistinct(List<Input> items) {
    Set<StreamId> streams = new HashSet<>();
    Set<IdempotencyKey> keys = new HashSet<>();
    for (int i = 0; i < items.size(); i++) {
      Input in = items.get(i);
      if (!streams.add(in.stream())) {
        throw new IllegalArgumentException(
            "the appends of a batch name distinct streams; append " + (i + 1) + " repeats one");
      }
      if (in.claim() != null && !keys.add(in.claim().key())) {
        throw new IllegalArgumentException(
            "the appends of a batch name distinct keys; append " + (i + 1) + " repeats one");
      }
    }
  }

  private void bind(PreparedStatement ps, List<Input> items) throws SQLException {
    int i = 1;
    if (shape.keyed()) {
      i =
          bindLocks(
              ps,
              i,
              items,
              in -> in.claim() == null ? null : SagaFenceLock.objectId(in.claim().key()));
    }
    if (shape.fenced()) {
      i = bindLocks(ps, i, items, GroupCommitFlight::fenceLock);
    }
    i = AppendFlight.bindTexts(ps, i, items, in -> in.stream().aggregateType().value());
    i = AppendFlight.bindTexts(ps, i, items, in -> in.stream().aggregateId().value());
    Long[] expected = items.stream().map(in -> in.expected().value()).toArray(Long[]::new);
    ps.setArray(i++, ps.getConnection().createArrayOf("int8", expected));
    Integer[] counts = items.stream().map(in -> in.rows().size()).toArray(Integer[]::new);
    ps.setArray(i++, ps.getConnection().createArrayOf("int4", counts));
    i =
        AppendFlight.bindTexts(
            ps, i, items, in -> in.claim() == null ? null : in.claim().key().value());
    i =
        AppendFlight.bindTexts(
            ps, i, items, in -> in.claim() == null ? null : in.claim().commandType());
    i =
        AppendFlight.bindTexts(
            ps, i, items, in -> in.forwardOf() == null ? null : in.forwardOf().sagaId().value());
    i =
        AppendFlight.bindTexts(
            ps, i, items, in -> in.forwardOf() == null ? null : in.forwardOf().sagaType().value());
    List<EventRow> rows = bindItems(ps, i++, items, Input::rows);
    i = AppendFlight.bindTexts(ps, i, rows, EventRow::eventType);
    i = AppendFlight.bindTexts(ps, i, rows, EventRow::payloadJson);
    i = AppendFlight.bindTexts(ps, i, rows, EventRow::metadataJson);
    Integer[] schemaVersions = rows.stream().map(EventRow::schemaVersion).toArray(Integer[]::new);
    ps.setArray(i++, ps.getConnection().createArrayOf("int4", schemaVersions));
    if (shape.outbox()) {
      i = PostgresOutboxStore.bindBatch(ps, i, items);
    }
    if (shape.audit()) {
      PostgresEventAuditStore.bindBatch(ps, i, items);
    }
  }

  private static Integer fenceLock(Input in) {
    SagaOrigin saga = in.forwardOf();
    return saga == null ? null : SagaFenceLock.objectId(saga.sagaType(), saga.sagaId());
  }

  /**
   * Binds the parameters of {@link #tryLocks}: the 1-based index and the lock id of every append
   * that {@code lock} gives one. Returns the next index.
   */
  private static int bindLocks(
      PreparedStatement ps, int index, List<Input> items, Function<Input, Integer> lock)
      throws SQLException {
    List<Integer> owners = new ArrayList<>();
    List<Integer> ids = new ArrayList<>();
    for (int item = 0; item < items.size(); item++) {
      Integer id = lock.apply(items.get(item));
      if (id != null) {
        owners.add(item + 1);
        ids.add(id);
      }
    }
    ps.setArray(index, ps.getConnection().createArrayOf("int4", owners.toArray()));
    ps.setArray(index + 1, ps.getConnection().createArrayOf("int4", ids.toArray()));
    return index + 2;
  }

  /**
   * Runs the text and walks every result up to the {@code COMMIT}'s. The server cannot reach {@code
   * COMMIT} after an error in the text, so its result means that the batch is durable.
   */
  private Sent execute(PreparedStatement ps, int size) throws SQLException {
    boolean isRows = ps.execute();
    Sent sent = null;
    int commit = statements - 1;
    for (int result = 0; result < commit; result++) {
      if (result == commit - 1) {
        if (!isRows) {
          throw new SQLException("The batch's decisions are missing from its results");
        }
        // Not closed here: the statement's next result closes it.
        sent = read(ps.getResultSet(), size);
      }
      isRows = ps.getMoreResults();
    }
    if (isRows || ps.getUpdateCount() < 0) {
      throw new SQLException("The result of the batch's COMMIT is missing");
    }
    return sent;
  }

  /** The decisions of the {@code size} appends: one row each, in queue order. */
  private static Sent read(ResultSet rows, int size) throws SQLException {
    List<Decided> decided = new ArrayList<>(size);
    OptionalLong last = OptionalLong.empty();
    while (rows.next()) {
      if (rows.getInt(1) != decided.size() + 1) {
        throw new SQLException("The batch's decisions are not in queue order");
      }
      decided.add(new Decided(Decision.values()[rows.getInt(2)], rows.getLong(3)));
      long offset = rows.getLong(4);
      if (!rows.wasNull()) {
        last = OptionalLong.of(offset);
      }
    }
    if (decided.size() != size) {
      throw new SQLException("The batch's decisions are missing from its results");
    }
    return new Sent(decided, last);
  }
}
