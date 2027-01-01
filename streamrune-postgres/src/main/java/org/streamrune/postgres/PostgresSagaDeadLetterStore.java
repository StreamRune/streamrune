package org.streamrune.postgres;

import static org.streamrune.runtime.jdbc.StoreArguments.requirePositiveLimit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StopSignal;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SagaType;
import org.streamrune.runtime.jdbc.Connections;
import org.streamrune.runtime.jdbc.RetentionBatches;
import org.streamrune.runtime.jdbc.StoredValues;

/**
 * PostgreSQL-backed {@link SagaDeadLetterStore}. Persists poison saga events in the {@code
 * saga_dead_letters} table, created by the framework's baseline Flyway migration ({@code
 * V001__streamrune_baseline.sql}); this class never creates it.
 *
 * <p>{@link #publish} is an idempotent upsert keyed by {@code (saga_id, saga_type, event_offset)}.
 * A second call with the same key updates the existing row — refreshing every column except the
 * immutable {@code first_faulted_at}, the {@code first_replay_started_at} anchor (a stored value
 * wins, a stored NULL takes the published one) and the resolved-target hint {@code target_saga_id},
 * whose stored values always win on a conflict — rather than inserting a duplicate; two saga types
 * at the same saga id and offset keep two rows. When {@code sagaId} is {@code null} (routing
 * failure before a saga was identified), the UNIQUE constraint uses the standard SQL treatment of
 * NULL — multiple null-saga rows at distinct offsets are independent entries; a re-published
 * null-saga event at the same offset inserts a second row — accepted, rare routing failure. Each
 * such duplicate is BORN carrying the set's immutable evidence — the oldest {@code
 * first_faulted_at}, the oldest {@code first_replay_started_at} anchor, and the newest resolved
 * {@code target_saga_id} among type-matching null-saga rows at the offset: readers surface the
 * NEWEST row per entry, so an evidence-bare fresh row would launder a prior replay attempt's anchor
 * out of the replayer's key-age guard (re-opening the pruned-forward-key duplicate execution),
 * grant the set a fresh retention life per re-quarantine, or let the retention sweep prune a
 * TARGET_PENDING-resolved set out from under an operator mid-reconciliation.
 *
 * <p>Failures are wrapped in {@link EventStoreException}.
 */
public final class PostgresSagaDeadLetterStore implements SagaDeadLetterStore {

  private static final Logger log = LoggerFactory.getLogger(PostgresSagaDeadLetterStore.class);

  // Idempotent upsert keyed by (saga_id, saga_type, event_offset). When saga_id IS NULL, the UNIQUE
  // constraint treats two NULLs as distinct (standard SQL NULL semantics), so two null-saga
  // rows at the same offset produce separate entries — an accepted edge case for rare
  // routing failures.
  // first_faulted_at is set on INSERT and deliberately EXCLUDED from the DO UPDATE
  // set — a re-quarantine refreshes faulted_at (the reads order newest-first by it) but can never
  // reset the immutable first-fault instant that anchors the retention sweep.
  // target_saga_id is likewise EXCLUDED from the DO UPDATE set — the STORED resolved
  // target survives a re-quarantine, so a re-poison can never strip the retention protection an
  // earlier TARGET_PENDING resolution established. setResolvedTarget is its sole writer for
  // existing rows.
  // first_replay_started_at is COALESCEd: a STORED anchor survives a re-quarantine, exactly like
  // first_faulted_at, and a stored NULL takes the published anchor (a poison raised after its step
  // dispatched, published over an entry an earlier poison wrote without one). Beside that,
  // establishFirstReplayAnchor's COALESCE is its writer for existing rows. There is no in-flight
  // replay marker to exclude:
  // first_replay_started_at is the only replay-related fact the entry keeps.
  // This statement serves NAMED entries only; a NULL saga_id goes through NULL_SAGA_INSERT below,
  // whose carry-forward subqueries give the always-inserting null-saga shape the same
  // immutable-column semantics this DO UPDATE exclusion gives the named shape.
  private static final String COLUMNS =
      "saga_id, saga_type, event_offset, event_type, error_type, error_message, faulted_at, "
          + "first_faulted_at, first_replay_started_at, target_saga_id";

  private static final String UPSERT =
      "INSERT INTO saga_dead_letters ("
          + COLUMNS
          + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT (saga_id, saga_type, event_offset) DO UPDATE SET "
          + "event_type = EXCLUDED.event_type, "
          + "error_type = EXCLUDED.error_type, error_message = EXCLUDED.error_message, "
          + "faulted_at = EXCLUDED.faulted_at, "
          + "first_replay_started_at = COALESCE(saga_dead_letters.first_replay_started_at,"
          + " EXCLUDED.first_replay_started_at)";

  // The hold's write: UPSERT, except that a conflict updates nothing — the entry stored at the key
  // (a poison's cause, or an earlier hold) is kept as it is. The conflict arm still locks the
  // stored row (ON CONFLICT DO UPDATE locks it whether or not its WHERE holds), so the kept entry
  // read back in the same transaction is the row the write decided on. The row count tells the two
  // apart: 1 = inserted, 0 = kept.
  private static final String HOLD_UPSERT = UPSERT + " WHERE FALSE";

  // Dedicated INSERT for NULL-saga entries. The UNIQUE
  // constraint treats NULLs as distinct, so a null-saga publish at an existing offset can never
  // conflict — it always INSERTs a fresh row (the accepted duplicate accumulation documented on
  // the class). The replayer's findEntry reads the NEWEST row of the set, so a fresh row born
  // with first_replay_started_at = NULL and a fresh first_faulted_at would LAUNDER the set's
  // prior-attempt evidence on a re-quarantine: a plain replay more than one inbox-retention
  // window after the first attempt would look like a "first-EVER replay", skip the key-age
  // guard, re-derive the same forward key, MISS the pruned inbox, and re-execute an
  // already-committed forward command (duplicate CapturePayment). The COALESCE
  // subqueries below make every new row inherit the duplicate set's IMMUTABLE evidence from ONE
  // statement snapshot: the OLDEST first_faulted_at, the OLDEST first_replay_started_at, and
  // the NEWEST resolved target_saga_id among type-matching null-saga
  // rows at the offset — a target-bare fresh row would let the retention sweep prune a
  // TARGET_PENDING-resolved set out from under an operator mid-reconciliation. The subqueries
  // match the entry's own saga type: the "set" is all null-saga rows of that type at the offset —
  // exactly what findEntry/discard/setResolvedTarget operate on — so a foreign type's row at the
  // same offset (a different logical entry) never contributes. That snapshot is
  // atomic for the READ, which is NOT race-freedom against concurrent evidence ESTABLISHMENT: an
  // INSERT whose snapshot precedes a concurrent establishFirstReplayAnchor's commit inherits no
  // anchor AND is invisible to that write, so it is born laundered. It needs a live redelivery of
  // the same event racing a replay, and the first_faulted_at half still lands — those rows were
  // committed long before the snapshot. This statement does not close that race, and no pruning
  // bound is claimed for such a row: the replayer stamps the resolved target (setResolvedTarget)
  // before it establishes the anchor, so a born-laundered row whose snapshot follows that stamp
  // inherits target_saga_id, and a RESOLVED null-saga entry is never pruned by DELETE_OLDER_THAN.
  // The MUTABLE columns stay per-row: faulted_at fresh (it makes the new row the set's newest, the
  // row the newest-first reads surface) and error details fresh; target_saga_id verbatim from the
  // entry when carried forward with nothing newer stored (setResolvedTarget remains the sole writer
  // for EXISTING rows; it covers every row of the set, so a new unhinted row is re-unified by the
  // next TARGET_PENDING) — while its carried first_faulted_at keeps it from outliving its shielded
  // siblings.
  //
  // NULL saga_id rows are distinct under the UNIQUE constraint, so a refresh INSERTs a new row;
  // the three stored facts are snapshotted from the existing rows at the same offset/type in the
  // same statement (first_faulted_at, first_replay_started_at, and target_saga_id: the NEWEST
  // resolved target among the set, so a refreshed null-saga entry keeps the target the drain
  // folds on).
  private static final String NULL_SAGA_INSERT =
      "INSERT INTO saga_dead_letters ("
          + COLUMNS
          + ") VALUES (NULL, ?, ?, ?, ?, ?, ?, "
          + "COALESCE((SELECT MIN(s.first_faulted_at) FROM saga_dead_letters s "
          + "WHERE s.saga_id IS NULL AND s.event_offset = ? AND s.saga_type = ?), ?), "
          + "COALESCE((SELECT MIN(s.first_replay_started_at) FROM saga_dead_letters s "
          + "WHERE s.saga_id IS NULL AND s.event_offset = ? AND s.saga_type = ?), ?), "
          + "COALESCE((SELECT s.target_saga_id FROM saga_dead_letters s "
          + "WHERE s.saga_id IS NULL AND s.event_offset = ? AND s.saga_type = ? "
          + "AND s.target_saga_id IS NOT NULL ORDER BY s.faulted_at DESC LIMIT 1), ?))";

  private static final String SELECT_BY_SAGA =
      "SELECT " + COLUMNS + " FROM saga_dead_letters WHERE saga_id = ? ORDER BY faulted_at DESC";

  private static final String SELECT_ALL =
      "SELECT " + COLUMNS + " FROM saga_dead_letters ORDER BY faulted_at DESC LIMIT ?";

  // The TARGETED null-saga read: saga_id IS NULL, this offset, and the type scoping (the stored
  // type equals the parameter; there is no unscoped form, a null type is rejected before this
  // statement runs), newest-faulted first — the SPI default's predicate and order, evaluated by
  // PostgreSQL, which returns ONE row. All three columns are index conditions on
  // saga_dead_letters_uniq.
  private static final String SELECT_NULL_SAGA_AT_OFFSET =
      "SELECT "
          + COLUMNS
          + " FROM saga_dead_letters WHERE saga_id IS NULL AND event_offset = ? "
          + "AND saga_type = ? ORDER BY faulted_at DESC LIMIT 1";

  // The replayAll fold. Null-saga entries whose REPLAYER-RESOLVED target
  // (target_saga_id, stamped on TARGET_PENDING) is the saga being drained — one row per offset
  // (DISTINCT ON keeps the newest-faulted of each duplicate set, matching
  // SELECT_NULL_SAGA_AT_OFFSET), ascending by offset so the drain can merge them into causal
  // position. Same type scoping as every other null-saga statement. saga_dead_letters_uniq serves
  // saga_id IS NULL and saga_type; target_saga_id is a filter over that type's null-saga rows.
  // Operator-scale, once per drain.
  private static final String SELECT_NULL_SAGA_BY_RESOLVED_TARGET =
      "SELECT DISTINCT ON (event_offset) "
          + COLUMNS
          + " FROM saga_dead_letters "
          + "WHERE saga_id IS NULL AND target_saga_id = ? "
          + "AND saga_type = ? "
          + "ORDER BY event_offset ASC, faulted_at DESC";

  // Establish-only anchor write. COALESCE keeps a stored anchor
  // (stamp-once). SagaDeadLetterReplayer calls this before the FIRST feed of every entry it
  // drains, named or null-saga alike. With no in-flight marker, the executor's atomic
  // create-first/CAS writes keep the saga row FAULTED for an attempt's whole duration, so the
  // ordinary SHIELDED_OWNER predicate already covers the in-flight window, and this anchor is the
  // entry's ONLY durable record that a replay was ever
  // attempted, and it is what the STALE_REDRIVE_BLOCKED key-age guard measures against. Two
  // statements, one per shape, each addressing the full key so saga_dead_letters_uniq or
  // idx_saga_dead_letters_saga serves it: a named entry by saga_id = ?, a null-saga entry by
  // saga_id IS NULL (every row of its duplicate set). A predicate that takes either shape in one
  // parameter (saga_id IS NOT DISTINCT FROM ?) is not an index condition and scans the table.
  private static final String ANCHOR_SET =
      "UPDATE saga_dead_letters SET first_replay_started_at = "
          + "COALESCE(first_replay_started_at, ?) ";

  private static final String ESTABLISH_FIRST_REPLAY_ANCHOR_NAMED =
      ANCHOR_SET + "WHERE saga_id = ? AND saga_type = ? AND event_offset = ?";

  private static final String ESTABLISH_FIRST_REPLAY_ANCHOR_NULL_SAGA =
      ANCHOR_SET + "WHERE saga_id IS NULL AND saga_type = ? AND event_offset = ?";

  // Durable resolved-target write for NULL-saga entries only (a named entry's
  // association IS its saga_id). Type-scoped like the anchor write, with no unscoped
  // form: a null type is rejected before this statement runs (a foreign type's row at the same
  // offset is never written). Idempotent re-stamp; never cleared — a recovered target
  // stops matching the retention guard on its own, and discard removes the row.
  private static final String SET_RESOLVED_TARGET =
      "UPDATE saga_dead_letters SET target_saga_id = ? "
          + "WHERE saga_id IS NULL AND event_offset = ? "
          + "AND saga_type = ?";

  // A null sagaId matches ONLY null-saga rows (DISCARD_NULL_SAGA, every row of the duplicate
  // set); a non-null sagaId matches only rows with that exact saga_id (DISCARD_NAMED). One
  // statement per shape, so an index serves each, as for the anchor write.
  // Type-scoped — a cross-type SagaId collision must never let one type's replayer delete another
  // type's quarantine record. There is no unscoped form: discard rejects a null type before either
  // statement runs.
  private static final String DISCARD_NAMED =
      "DELETE FROM saga_dead_letters WHERE saga_id = ? AND saga_type = ? AND event_offset = ?";

  private static final String DISCARD_NULL_SAGA =
      "DELETE FROM saga_dead_letters WHERE saga_id IS NULL AND saga_type = ? AND event_offset = ?";

  // Batched ctid-based delete, mirroring PostgresCommandInbox.deleteProcessedBefore: repeatedly
  // deletes up to DELETE_BATCH_SIZE strictly-older rows until a chunk deletes nothing (see
  // deleteOlderThan for why not "until a chunk deletes fewer than DELETE_BATCH_SIZE").
  // The cutoff compares first_faulted_at (immutable), not faulted_at (refreshed by
  // every re-quarantine) — a failed replay must not extend an entry's retention life. Served by
  // the baseline's idx_saga_dead_letters_retention index on first_faulted_at.
  // Retention: the saga row's shield (dead_letter_pending) or FAULTED status
  // protects every named entry the saga owns; a named entry whose saga has no row (the row-less
  // residual) and every RESOLVED null-saga entry are never pruned either. Everything else older
  // than the cutoff is garbage. The filters run before LIMIT, so protected rows never occupy
  // batch slots and the batched loop terminates. Type-scoped: a foreign type's row
  // neither protects nor releases this type's entry. Each candidate costs one saga_state PK probe.
  private static final String SHIELDED_OWNER =
      "EXISTS (SELECT 1 FROM saga_state ss WHERE ss.saga_id = sdl.saga_id "
          + "AND (ss.status = 'FAULTED' OR ss.dead_letter_pending) "
          + "AND ss.saga_type = sdl.saga_type)";
  // A null-saga entry that has been RESOLVED to a target (the replayer stamps target_saga_id the
  // moment the router resolves it, before any refusal or feed) is operator-attended by construction
  // and never pruned while it exists; an unresolved null-saga entry is unroutable garbage after the
  // cutoff. (Replaces the earlier marker shield.)
  private static final String RESOLVED_NULL =
      "(sdl.saga_id IS NULL AND sdl.target_saga_id IS NOT NULL)";
  private static final String ROWLESS_NAMED =
      "(sdl.saga_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM saga_state ro "
          + "WHERE ro.saga_id = sdl.saga_id AND ro.saga_type = sdl.saga_type))";

  private static final String DELETE_OLDER_THAN =
      "DELETE FROM saga_dead_letters WHERE ctid IN ("
          + "SELECT sdl.ctid FROM saga_dead_letters sdl "
          + "WHERE sdl.first_faulted_at < ? "
          + "AND NOT "
          + SHIELDED_OWNER
          + " AND NOT "
          + RESOLVED_NULL
          + " AND NOT "
          + ROWLESS_NAMED
          + " ORDER BY sdl.first_faulted_at ASC LIMIT ?)";

  // The exact complement of DELETE_OLDER_THAN's protective clauses — same predicates, same type
  // scoping — with the age filter dropped: counting what the guard PROTECTS is what makes the
  // stranded-saga backlog observable. Costs one saga_state PK probe per dead-letter
  // row; the table is operator-scale and this runs once per retention sweep, not per event.
  // Every saga type with entries: the startup check for saga types no runner drives, and its health
  // watch. A loose index scan, one probe of idx_saga_dead_letters_type per type.
  private static final String STORED_SAGA_TYPES =
      "WITH RECURSIVE types(saga_type) AS ("
          + "SELECT min(saga_type) FROM saga_dead_letters "
          + "UNION ALL "
          + "SELECT (SELECT min(s.saga_type) FROM saga_dead_letters s "
          + "WHERE s.saga_type > t.saga_type) "
          + "FROM types t WHERE t.saga_type IS NOT NULL) "
          + "SELECT saga_type FROM types WHERE saga_type IS NOT NULL";

  private static final String COUNT_FAULTED_BACKLOG =
      "SELECT COUNT(*) FROM saga_dead_letters sdl WHERE "
          + SHIELDED_OWNER
          + " OR "
          + RESOLVED_NULL
          + " OR "
          + ROWLESS_NAMED;

  // The conditional shield clear, as ONE transaction of TWO statements.
  // Statement 1 locks the saga row, so an entry write (P: publishShielded or
  // publishShieldedIfAbsent, each the entry AND the shield in one transaction) queues its flag
  // write behind this transaction. Statement 2 then runs with a FRESH snapshot taken after the
  // lock was granted, so its NOT EXISTS subqueries see every publish that committed before the
  // lock. A single UPDATE ... WHERE NOT EXISTS is NOT sufficient under READ COMMITTED: its
  // subqueries use the statement snapshot and EvalPlanQual re-checks a concurrently updated row
  // with that SAME snapshot, so a clear whose snapshot predates the write still writes FALSE behind
  // a completed P. The two NOT EXISTS predicates are the same type-scoped populations the
  // drain folds (named entries of the type; null-saga entries whose resolved target is the saga) -
  // the exact set the shield exists for.
  private static final String LOCK_SAGA_ROW =
      "SELECT dead_letter_pending FROM saga_state WHERE saga_id = ? AND saga_type = ? FOR UPDATE";

  private static final String CLEAR_SHIELD_IF_DRAINED =
      "UPDATE saga_state SET dead_letter_pending = FALSE "
          + "WHERE saga_id = ? AND saga_type = ? AND dead_letter_pending "
          + "AND NOT EXISTS (SELECT 1 FROM saga_dead_letters n WHERE n.saga_id = saga_state.saga_id "
          + "AND n.saga_type = saga_state.saga_type) "
          + "AND NOT EXISTS (SELECT 1 FROM saga_dead_letters r WHERE r.saga_id IS NULL "
          + "AND r.target_saga_id = saga_state.saga_id "
          + "AND r.saga_type = saga_state.saga_type)";

  // The shield write that publishShielded runs in the SAME transaction as
  // the named upsert. No version bump, no updated_at, no status predicate (mirrors
  // PostgresSagaStore.SET_DEAD_LETTER_PENDING); 0 rows = absent owner row, the documented no-op.
  private static final String ASSERT_SHIELD =
      "UPDATE saga_state SET dead_letter_pending = TRUE WHERE saga_id = ? AND saga_type = ?";

  // The hold's shield write, which also answers whether the owner row has applied the event: it
  // locks the saga row (after the hold's upsert locked the dead-letter row, the store's one lock
  // order) and returns last_applied_offset as of the newest committed row version, so a drain of
  // another process that applied the event first is seen here. No row = absent owner.
  private static final String ASSERT_SHIELD_RETURNING_APPLIED =
      ASSERT_SHIELD + " RETURNING last_applied_offset";

  // The entry the hold's upsert kept, at its full key. Read in the hold's transaction, which holds
  // the row lock the conflict arm took, so it is the row the upsert decided on.
  private static final String SELECT_NAMED_AT_KEY =
      "SELECT "
          + COLUMNS
          + " FROM saga_dead_letters WHERE saga_id = ? AND saga_type = ? AND event_offset = ?";

  private static final int DELETE_BATCH_SIZE = 1000;

  /**
   * The rows one retention batch deletes: {@link #DELETE_BATCH_SIZE}, lowered only by tests that
   * run a purge over several batches without seeding thousands of rows.
   */
  private volatile int retentionBatchSize = DELETE_BATCH_SIZE;

  private final DataSource dataSource;

  /**
   * The bound of the {@code saga_state} statements and of the transactions that touch a saga row:
   * {@link PostgresSagaStore#ROW_WRITE_TIMEOUT} unless a test names another.
   */
  private final StatementTimeout rowWriteTimeout;

  /**
   * Creates a store on the data source, with the default row write timeout.
   *
   * @param dataSource the data source of the store
   * @throws IllegalArgumentException if {@code dataSource} is {@code null}
   */
  public PostgresSagaDeadLetterStore(DataSource dataSource) {
    this(dataSource, PostgresSagaStore.ROW_WRITE_TIMEOUT);
  }

  /**
   * A store whose {@code saga_state} statements and saga-row transactions wait at most {@code
   * rowWriteTimeout}; for tests that reach the bound in less than {@link
   * PostgresSagaStore#ROW_WRITE_TIMEOUT}.
   */
  PostgresSagaDeadLetterStore(DataSource dataSource, Duration rowWriteTimeout) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    this.dataSource = dataSource;
    this.rowWriteTimeout = StatementTimeout.of(rowWriteTimeout);
  }

  /**
   * {@inheritDoc}
   *
   * <p>Idempotent for a named entry: a second call with the same {@code (sagaId, sagaType,
   * eventOffset)} key updates the existing row rather than inserting a duplicate. A {@code null
   * sagaId} always INSERTs (NULL-distinct unique semantics), carrying the duplicate set's immutable
   * evidence — the oldest {@code first_faulted_at}, the oldest {@code first_replay_started_at}, and
   * the newest resolved {@code target_saga_id} among type-matching null-saga rows at the offset —
   * onto the new row.
   */
  @Override
  public void publish(SagaDeadLetterEntry entry) {
    if (entry == null) {
      throw new IllegalArgumentException("entry must not be null");
    }
    if (entry.sagaId() == null) {
      publishNullSaga(entry);
    } else {
      publishNamed(entry);
    }
  }

  private void publishNamed(SagaDeadLetterEntry entry) {
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "saga dead-letter publish",
          c -> {
            upsertNamed(c, entry);
            return null;
          });
    } catch (SQLException e) {
      throw new EventStoreException("Failed to publish saga dead letter entry", e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>One transaction: the named upsert, then {@code UPDATE saga_state SET dead_letter_pending =
   * TRUE} for the owner row (0 rows when the row is absent — the documented no-op); commit. A
   * failure anywhere — an {@link Error} included — rolls the entry back too. Auto-commit is
   * restored before the connection returns to the pool. Lock order dead-letter row → saga row; see
   * the SPI javadoc for why that never cycles with the conditional clear or retention.
   */
  @Override
  public void publishShielded(SagaDeadLetterEntry entry) {
    if (entry == null) {
      throw new IllegalArgumentException("entry must not be null");
    }
    if (entry.sagaId() == null) {
      throw new IllegalArgumentException("sagaId is required");
    }
    try {
      inTransaction(
          c -> {
            upsertNamed(c, entry);
            try (var ps = c.prepareStatement(ASSERT_SHIELD)) {
              rowWriteTimeout.applyTo(ps);
              ps.setString(1, entry.sagaId().value());
              ps.setString(2, entry.sagaType().value());
              ps.executeUpdate(); // 0 rows = absent row: the documented no-op
            }
            return null;
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to publish and shield saga dead letter entry: "
              + LogSanitizer.sanitizeForLog(entry.sagaId().value()),
          e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>One transaction, as {@link #publishShielded}: the hold's upsert, whose conflict arm writes
   * nothing over the row stored at the key, then the owner's shield, whose {@code RETURNING} gives
   * the row's {@code last_applied_offset}. When the row has applied the event the transaction is
   * rolled back — neither the entry nor the shield is written. Otherwise the kept entry, if any, is
   * read back, and the transaction commits. Lock order dead-letter row → saga row, as {@link
   * #publishShielded}.
   */
  @Override
  public HoldResult publishShieldedIfAbsent(SagaDeadLetterEntry entry) {
    if (entry == null) {
      throw new IllegalArgumentException("entry must not be null");
    }
    if (entry.sagaId() == null) {
      throw new IllegalArgumentException("sagaId is required");
    }
    try {
      return inTransaction(c -> hold(c, entry));
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to record and shield held saga event: "
              + LogSanitizer.sanitizeForLog(entry.sagaId().value()),
          e);
    }
  }

  /** The work of {@link #publishShieldedIfAbsent}'s transaction. */
  private HoldResult hold(Connection c, SagaDeadLetterEntry entry) throws SQLException {
    boolean written = writeNamed(c, HOLD_UPSERT, entry) > 0;
    Long lastApplied = null;
    try (var ps = c.prepareStatement(ASSERT_SHIELD_RETURNING_APPLIED)) {
      rowWriteTimeout.applyTo(ps);
      ps.setString(1, entry.sagaId().value());
      ps.setString(2, entry.sagaType().value());
      try (ResultSet rs = ps.executeQuery()) { // no row = absent owner: the documented no-op
        if (rs.next()) {
          long applied = rs.getLong(1);
          lastApplied = rs.wasNull() ? null : applied;
        }
      }
    }
    if (lastApplied != null && lastApplied >= entry.eventOffset().value()) {
      c.rollback(); // the event is applied: neither the entry nor the shield
      return new HoldResult.AlreadyApplied(lastApplied);
    }
    if (written) {
      return new HoldResult.Written();
    }
    try (var ps = c.prepareStatement(SELECT_NAMED_AT_KEY)) {
      ps.setString(1, entry.sagaId().value());
      ps.setString(2, entry.sagaType().value());
      ps.setLong(3, entry.eventOffset().value());
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          throw new SQLException(
              "the kept saga dead-letter entry was not found in its transaction");
        }
        return new HoldResult.Kept(fromRow(rs));
      }
    }
  }

  /** One transaction's work, run by {@link #inTransaction}. */
  @FunctionalInterface
  private interface TransactionWork<T> {
    T run(Connection conn) throws SQLException;
  }

  /**
   * Runs {@code work} as one transaction ({@link #inTransaction(Connection, TransactionWork)}) on a
   * connection borrowed for it ({@link PostgresTransactions#runAndClose}).
   */
  private <T> T inTransaction(TransactionWork<T> work) throws SQLException {
    return PostgresTransactions.runAndClose(
        dataSource, log, "saga dead-letter", conn -> inTransaction(conn, work));
  }

  /**
   * Runs {@code work} as one transaction on {@code conn} and commits it (the discipline of {@code
   * PostgresEventStore}). The {@code finally} is the single rollback point for every uncommitted
   * exit — an {@link SQLException}, a {@link RuntimeException} or an {@link Error} — and it runs
   * BEFORE autoCommit is restored, because pgjdbc's {@code setAutoCommit(true)} COMMITS an open
   * transaction. A catch of only {@code SQLException | RuntimeException} would let an {@code
   * OutOfMemoryError} between {@code publishShielded}'s upsert and its shield write commit the
   * entry alone: entry present, shield FALSE, the entry-without-shield state the SPI forbids.
   *
   * <p>If the rollback itself fails (a {@code SQLException}, a {@code RuntimeException} or an
   * {@link Error}), the transaction may still be open, and nothing after it may commit it: not an
   * autoCommit restore here, and not the pool's reset when the caller closes the connection.
   * HikariCP rolls a dirty connection back on return, but Agroal, the Quarkus pool, resets a
   * changed autoCommit with {@code setAutoCommit(true)} and no rollback first, and pgjdbc COMMITS
   * the open transaction there: {@code publishShielded}'s entry without its shield. So a failed
   * rollback aborts the physical connection instead ({@link PostgresTransactions#rollbackOrAbort});
   * the server discards the transaction. Neither the rollback's, the restore's nor the abort's
   * {@code SQLException} or {@code RuntimeException} replaces the exception in flight; an {@code
   * Error} from the rollback propagates once the connection is aborted. After a successful commit
   * the transaction succeeded: a failing restore, and a failing close of the connection, are logged
   * at WARN and the work's result returned ({@link PostgresTransactions#runAndClose}).
   *
   * <p>The transaction's first statement bounds how long it may sit idle: {@code SET LOCAL
   * idle_in_transaction_session_timeout}, the saga-row write bound. Both transactions of this store
   * hold a saga row from their {@code saga_state} statement to their commit; a client that goes
   * silent in between has its session ended by the server (SQLState {@code 25P03}), which releases
   * the row, instead of holding it for as long as its connection lives.
   */
  private <T> T inTransaction(Connection conn, TransactionWork<T> work) throws SQLException {
    boolean autoCommit = conn.getAutoCommit();
    conn.setAutoCommit(false);
    boolean committed = false;
    try {
      if (rowWriteTimeout.enabled()) {
        try (var st = conn.createStatement()) {
          st.execute(rowWriteTimeout.idleInTransactionSql());
        }
      }
      T result = work.run(conn);
      conn.commit();
      committed = true;
      return result;
    } finally {
      if (committed) {
        PostgresTransactions.restoreAutoCommitAfterCommit(
            conn, autoCommit, log, "saga dead-letter");
      } else if (PostgresTransactions.rollbackOrAbort(conn, "saga dead-letter")) {
        restoreAutoCommitQuietly(conn, autoCommit);
      }
    }
  }

  /** Restores autoCommit after a rollback, without replacing the exception in flight. */
  private static void restoreAutoCommitQuietly(Connection conn, boolean autoCommit) {
    try {
      conn.setAutoCommit(autoCommit);
    } catch (SQLException | RuntimeException restoreFailure) {
      log.debug(
          "Failed to restore autoCommit after a rollback (the pool resets it on return): {}",
          restoreFailure.toString());
    }
  }

  private static void upsertNamed(Connection conn, SagaDeadLetterEntry entry) throws SQLException {
    writeNamed(conn, UPSERT, entry);
  }

  /**
   * Binds the key of a statement that addresses one entry from parameter {@code first} on: the saga
   * id (named shape only; the null-saga shape matches {@code saga_id IS NULL} in its SQL), then the
   * saga type, then the event offset.
   */
  private static void bindKey(
      PreparedStatement ps, int first, SagaId sagaId, SagaType sagaType, GlobalOffset eventOffset)
      throws SQLException {
    int i = first;
    if (sagaId != null) {
      ps.setString(i++, sagaId.value());
    }
    ps.setString(i++, sagaType.value());
    ps.setLong(i, eventOffset.value());
  }

  /** Binds a named entry to {@code sql} (UPSERT or HOLD_UPSERT) and returns the row count. */
  private static int writeNamed(Connection conn, String sql, SagaDeadLetterEntry entry)
      throws SQLException {
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, entry.sagaId().value());
      ps.setString(2, entry.sagaType().value());
      ps.setLong(3, entry.eventOffset().value());
      ps.setString(4, entry.eventType().value());
      ps.setString(5, entry.errorType());
      ps.setString(6, entry.errorMessage());
      ps.setTimestamp(7, Timestamp.from(entry.faultedAt()));
      // The first-insert candidate for the immutable first_faulted_at. On an upsert
      // conflict the existing stored value wins (excluded from the DO UPDATE set).
      Instant firstFaultedAt =
          entry.firstFaultedAt() == null ? entry.faultedAt() : entry.firstFaultedAt();
      ps.setTimestamp(8, Timestamp.from(firstFaultedAt));
      // The re-drive anchor: null on a quarantine input, or the event's timestamp for a poison
      // raised after the step dispatched. On a conflict a STORED value wins and a stored NULL takes
      // this one (the UPSERT's COALESCE); establishFirstReplayAnchor's COALESCE writes it too.
      if (entry.firstReplayStartedAt() == null) {
        ps.setNull(9, Types.TIMESTAMP_WITH_TIMEZONE);
      } else {
        ps.setTimestamp(9, Timestamp.from(entry.firstReplayStartedAt()));
      }
      // The resolved-target hint, normally null on a quarantine input. First-INSERT
      // only — on a conflict the STORED value wins (excluded from the DO UPDATE set), so a
      // re-quarantine can never strip the retention protection an earlier TARGET_PENDING
      // resolution established; setResolvedTarget is its sole writer for existing rows.
      ps.setString(10, entry.targetSagaId() == null ? null : entry.targetSagaId().value());
      return ps.executeUpdate();
    }
  }

  /**
   * A null-saga publish can never hit the upsert's conflict arm (two NULLs are distinct to the
   * unique constraint), so the immutable-column protection the named path gets from "the STORED
   * value wins on conflict" is provided here by the {@code NULL_SAGA_INSERT} carry-forward
   * subqueries instead: the new row is born with the duplicate set's oldest {@code
   * first_faulted_at} (falling back to the entry's value normalized to {@code faultedAt}), the
   * oldest {@code first_replay_started_at} (falling back to the entry's own value: null, or the
   * event's timestamp for a poison raised after dispatch — a set without an anchor stays unanchored
   * until its first replay stamps one), and the NEWEST resolved {@code target_saga_id} among the
   * set (falling back to the entry's own value, normally null — so a refreshed null-saga entry
   * keeps the target the drain folds on instead of losing the resolution on every re-quarantine).
   */
  private void publishNullSaga(SagaDeadLetterEntry entry) {
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "saga dead-letter publish",
          conn -> {
            try (PreparedStatement ps = conn.prepareStatement(NULL_SAGA_INSERT)) {
              String typeVal = entry.sagaType().value();
              long offsetVal = entry.eventOffset().value();
              ps.setString(1, typeVal);
              ps.setLong(2, offsetVal);
              ps.setString(3, entry.eventType().value());
              ps.setString(4, entry.errorType());
              ps.setString(5, entry.errorMessage());
              ps.setTimestamp(6, Timestamp.from(entry.faultedAt()));
              // first_faulted_at = COALESCE(oldest among the type-matching set, fresh normalized
              // value).
              ps.setLong(7, offsetVal);
              ps.setString(8, typeVal);
              Instant firstFaultedAt =
                  entry.firstFaultedAt() == null ? entry.faultedAt() : entry.firstFaultedAt();
              ps.setTimestamp(9, Timestamp.from(firstFaultedAt));
              // first_replay_started_at = COALESCE(oldest anchor among the type-matching set, the
              // entry's own value — normally null).
              ps.setLong(10, offsetVal);
              ps.setString(11, typeVal);
              if (entry.firstReplayStartedAt() == null) {
                ps.setNull(12, Types.TIMESTAMP_WITH_TIMEZONE);
              } else {
                ps.setTimestamp(12, Timestamp.from(entry.firstReplayStartedAt()));
              }
              // target_saga_id = COALESCE(newest resolved target among the type-matching set, the
              // entry's own value — normally null).
              ps.setLong(13, offsetVal);
              ps.setString(14, typeVal);
              ps.setString(15, entry.targetSagaId() == null ? null : entry.targetSagaId().value());
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException("Failed to publish saga dead letter entry", e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>Establish-only ({@code COALESCE(first_replay_started_at, ?)} — the stored anchor always
   * wins). Addressed by the full key: a named entry by {@code saga_id = ?}, a {@code null} saga id
   * by {@code saga_id IS NULL} (every row of the null-saga duplicate set), each with {@code
   * saga_type} and {@code event_offset}, so an index serves the write. A {@code null sagaType} is
   * rejected before the statement runs.
   */
  @Override
  public void establishFirstReplayAnchor(
      SagaId sagaId, SagaType sagaType, GlobalOffset eventOffset, Instant anchorIfAbsent) {
    if (sagaType == null) {
      throw new IllegalArgumentException("sagaType must not be null");
    }
    if (eventOffset == null) {
      throw new IllegalArgumentException("eventOffset is required");
    }
    if (anchorIfAbsent == null) {
      throw new IllegalArgumentException("anchorIfAbsent is required");
    }
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "saga dead-letter replay anchor",
          conn -> {
            try (var ps =
                conn.prepareStatement(
                    sagaId == null
                        ? ESTABLISH_FIRST_REPLAY_ANCHOR_NULL_SAGA
                        : ESTABLISH_FIRST_REPLAY_ANCHOR_NAMED)) {
              ps.setTimestamp(1, Timestamp.from(anchorIfAbsent));
              bindKey(ps, 2, sagaId, sagaType, eventOffset);
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException("Failed to establish saga dead letter first-replay anchor", e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>Updates only null-saga rows at the offset; type-scoped like {@link
   * #establishFirstReplayAnchor} (a {@code null sagaType} is rejected before the statement runs).
   */
  @Override
  public void setResolvedTarget(SagaType sagaType, GlobalOffset eventOffset, SagaId targetSagaId) {
    if (sagaType == null) {
      throw new IllegalArgumentException("sagaType must not be null");
    }
    if (eventOffset == null) {
      throw new IllegalArgumentException("eventOffset is required");
    }
    if (targetSagaId == null) {
      throw new IllegalArgumentException("targetSagaId is required");
    }
    try {
      PostgresTransactions.onBorrowed(
          dataSource,
          log,
          "saga dead-letter resolved target",
          conn -> {
            try (PreparedStatement ps = conn.prepareStatement(SET_RESOLVED_TARGET)) {
              ps.setString(1, targetSagaId.value());
              ps.setLong(2, eventOffset.value());
              ps.setString(3, sagaType.value());
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException("Failed to set saga dead letter resolved target", e);
    }
  }

  @Override
  public List<SagaDeadLetterEntry> findAll(int limit) {
    requirePositiveLimit(limit);
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT_ALL)) {
      ps.setInt(1, limit);
      return readEntries(ps);
    } catch (SQLException e) {
      throw new EventStoreException("Failed to find all saga dead letters", e);
    }
  }

  @Override
  public List<SagaDeadLetterEntry> findBySaga(SagaId sagaId) {
    if (sagaId == null) {
      throw new IllegalArgumentException("sagaId is required");
    }
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT_BY_SAGA)) {
      ps.setString(1, sagaId.value());
      return readEntries(ps);
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to find saga dead letters for saga: "
              + LogSanitizer.sanitizeForLog(sagaId.value()),
          e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>A single read returning at most one row: the newest-faulted row of the null-saga duplicate
   * set at the offset. Its predicate ({@code saga_id IS NULL}, {@code saga_type}, {@code
   * event_offset}) is an index probe on the unique key {@code (saga_id, saga_type, event_offset)},
   * so the read does not grow with the table, and nothing is materialised in the JVM beyond the one
   * row.
   *
   * <p>A {@code null sagaType} is rejected before the statement runs: there is no untyped lookup.
   */
  @Override
  public Optional<SagaDeadLetterEntry> findNullSagaEntry(
      SagaType sagaType, GlobalOffset eventOffset) {
    if (sagaType == null) {
      throw new IllegalArgumentException("sagaType must not be null");
    }
    if (eventOffset == null) {
      throw new IllegalArgumentException("eventOffset is required");
    }
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT_NULL_SAGA_AT_OFFSET)) {
      ps.setLong(1, eventOffset.value());
      ps.setString(2, sagaType.value());
      try (var rs = ps.executeQuery()) {
        return rs.next() ? Optional.of(fromRow(rs)) : Optional.empty();
      }
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to find null-saga dead letter at offset " + eventOffset.value(), e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>One indexed-predicate read returning the newest row per offset ({@code DISTINCT ON}),
   * ascending by offset — the shape {@code SagaDeadLetterReplayer.replayAll} merges into its drain.
   * A {@code null sagaType} is rejected before the statement runs: there is no untyped lookup.
   */
  @Override
  public List<SagaDeadLetterEntry> findNullSagaEntriesByResolvedTarget(
      SagaType sagaType, SagaId targetSagaId) {
    if (sagaType == null) {
      throw new IllegalArgumentException("sagaType must not be null");
    }
    if (targetSagaId == null) {
      throw new IllegalArgumentException("targetSagaId is required");
    }
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(SELECT_NULL_SAGA_BY_RESOLVED_TARGET)) {
      ps.setString(1, targetSagaId.value());
      ps.setString(2, sagaType.value());
      return readEntries(ps);
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to find null-saga dead letters resolved to saga: " + targetSagaId, e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>{@code sagaId} nullness is significant: {@code null} is matched by {@code saga_id IS NULL},
   * so it removes only rows whose stored {@code saga_id} is also {@code null} (every row of the
   * null-saga duplicate set) — never a row that has a non-null saga id at the same offset.
   * Type-scoped: only rows whose stored {@code saga_type} equals {@code sagaType} are removed. A
   * {@code null sagaType} is rejected: there is no untyped discard.
   */
  @Override
  public boolean discard(SagaId sagaId, SagaType sagaType, GlobalOffset eventOffset) {
    if (sagaType == null) {
      throw new IllegalArgumentException("sagaType must not be null");
    }
    if (eventOffset == null) {
      throw new IllegalArgumentException("eventOffset is required");
    }
    try {
      return PostgresTransactions.onBorrowed(
              dataSource,
              log,
              "saga dead-letter discard",
              conn -> {
                try (var ps =
                    conn.prepareStatement(sagaId == null ? DISCARD_NULL_SAGA : DISCARD_NAMED)) {
                  bindKey(ps, 1, sagaId, sagaType, eventOffset);
                  return ps.executeUpdate();
                }
              })
          > 0;
    } catch (SQLException e) {
      throw new EventStoreException("Failed to discard saga dead letter entry", e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>One transaction, two statements: {@code SELECT … FOR UPDATE} on the saga row (serializes
   * against the runner's shield writes; an absent row ends the call with {@code false}), then the
   * conditional {@code UPDATE} with a fresh snapshot. An uncommitted exit, an {@link Error}
   * included, commits nothing. The connection's auto-commit setting is restored before it returns
   * to the pool.
   */
  @Override
  public boolean clearShieldIfDrained(SagaId sagaId, SagaType sagaType) {
    if (sagaId == null) {
      throw new IllegalArgumentException("sagaId is required");
    }
    if (sagaType == null) {
      throw new IllegalArgumentException("sagaType is required");
    }
    try {
      return inTransaction(
          c -> {
            try (var lock = c.prepareStatement(LOCK_SAGA_ROW)) {
              rowWriteTimeout.applyTo(lock);
              lock.setString(1, sagaId.value());
              lock.setString(2, sagaType.value());
              try (var rs = lock.executeQuery()) {
                if (!rs.next()) {
                  // Absent row (the row-less residual): nothing to clear. The transaction wrote
                  // nothing and locked nothing, so the commit that ends it is a no-op.
                  return false;
                }
              }
            }
            try (var ps = c.prepareStatement(CLEAR_SHIELD_IF_DRAINED)) {
              rowWriteTimeout.applyTo(ps);
              ps.setString(1, sagaId.value());
              ps.setString(2, sagaType.value());
              return ps.executeUpdate() > 0;
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to clear saga dead-letter shield: " + LogSanitizer.sanitizeForLog(sagaId.value()),
          e);
    }
  }

  @Override
  public int deleteOlderThan(Instant cutoff, StopSignal stop) {
    if (cutoff == null) {
      throw new IllegalArgumentException("cutoff is required");
    }
    // The loop runs while ANY row was deleted, not only on a full DELETE_BATCH_SIZE chunk. A
    // candidate that a discard or a second instance's sweeper removes inside the DELETE window is
    // skipped by EvalPlanQual, and so is one any concurrent UPDATE rewrites (the outer DELETE
    // matches by ctid, and the rewrite moves it to a new ctid). The replayer's own writes are not
    // that case in production: it stamps a resolved target and shield on a null-saga entry before
    // anchoring it, and a named entry under replay belongs to a shielded saga, so both are already
    // protected. The chunk then deletes fewer than LIMIT although prunable rows remain; the next
    // chunk re-reads a fresh snapshot, so a row whose rewrite made it protected is filtered out
    // there. The loop terminates: each non-empty chunk strictly shrinks the prunable aged set,
    // which grows only by a replay re-quarantining an event (inheriting its first fault) or a saga
    // leaving FAULTED — bounded arrivals driven by replays and recoveries, not a stream the sweep
    // can chase indefinitely. Each chunk commits on its own, so a stop between chunks leaves whole
    // chunks deleted.
    try {
      return RetentionBatches.deleteUntilDrainedOrStopped(
          stop,
          () ->
              PostgresTransactions.onBorrowed(
                  dataSource,
                  log,
                  "saga dead-letter retention",
                  conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(DELETE_OLDER_THAN)) {
                      ps.setTimestamp(1, Timestamp.from(cutoff));
                      ps.setInt(2, retentionBatchSize);
                      return ps.executeUpdate();
                    }
                  }));
    } catch (SQLException e) {
      throw new EventStoreException("Failed to delete old saga dead letters", e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>Counts exactly the set {@link #deleteOlderThan} protects — the same {@code SHIELDED_OWNER} /
   * {@code RESOLVED_NULL} / {@code ROWLESS_NAMED} predicates without the age filter — so the gauge
   * and the retention decision cannot disagree about which entries are protected.
   */
  @Override
  public long countFaultedBacklog() {
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(COUNT_FAULTED_BACKLOG);
        var rs = ps.executeQuery()) {
      return rs.next() ? rs.getLong(1) : 0L;
    } catch (SQLException e) {
      throw new EventStoreException("Failed to count the FAULTED saga dead-letter backlog", e);
    }
  }

  @Override
  public Set<String> storedSagaTypes() {
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(STORED_SAGA_TYPES);
        var rs = ps.executeQuery()) {
      Set<String> types = new TreeSet<>();
      while (rs.next()) {
        types.add(rs.getString(1));
      }
      return types;
    } catch (SQLException | UnsupportedOperationException e) {
      // An UnsupportedOperationException reads as "this store cannot report its saga types" and
      // skips the startup check; one the driver raises is a failure of the storage.
      throw new EventStoreException("Failed to read the saga types of the saga dead letters", e);
    }
  }

  private List<SagaDeadLetterEntry> readEntries(PreparedStatement ps) throws SQLException {
    var entries = new ArrayList<SagaDeadLetterEntry>();
    try (var rs = ps.executeQuery()) {
      while (rs.next()) {
        entries.add(fromRow(rs));
      }
    }
    return List.copyOf(entries);
  }

  /** The entry of the current row; a stored value the types refuse is a store failure. */
  private SagaDeadLetterEntry fromRow(ResultSet rs) throws SQLException {
    return StoredValues.decode("Failed to decode a saga dead letter row", () -> decodedFromRow(rs));
  }

  private SagaDeadLetterEntry decodedFromRow(ResultSet rs) throws SQLException {
    String sagaIdVal = rs.getString("saga_id");
    // Nullable re-drive anchor — NULL means neither a poison raised after dispatch nor a replay
    // has set it yet; the replayer establishes it before the entry's first feed.
    Timestamp firstReplayStarted = rs.getTimestamp("first_replay_started_at");
    // Nullable replayer-resolved target of a null-saga entry.
    String targetSagaIdVal = rs.getString("target_saga_id");
    return new SagaDeadLetterEntry(
        sagaIdVal == null ? null : SagaId.of(sagaIdVal),
        SagaType.of(rs.getString("saga_type")),
        GlobalOffset.of(rs.getLong("event_offset")),
        EventType.of(rs.getString("event_type")),
        rs.getString("error_type"),
        rs.getString("error_message"),
        rs.getTimestamp("faulted_at").toInstant(),
        rs.getTimestamp("first_faulted_at").toInstant(),
        firstReplayStarted == null ? null : firstReplayStarted.toInstant(),
        targetSagaIdVal == null ? null : SagaId.of(targetSagaIdVal));
  }

  /** Lowers the rows one retention batch deletes; for tests. */
  void retentionBatchSize(int rows) {
    if (rows <= 0) {
      throw new IllegalArgumentException("rows must be positive");
    }
    this.retentionBatchSize = rows;
  }
}
