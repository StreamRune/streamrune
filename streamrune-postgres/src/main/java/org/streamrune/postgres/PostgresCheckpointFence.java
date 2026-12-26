package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionEpochRegressionException;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.jdbc.CheckpointFenceRules;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;
import org.streamrune.runtime.jdbc.Connections;
import org.streamrune.runtime.jdbc.StoredValues;

/**
 * The checkpoint-row fence over one {@link CheckpointTable}: every read and write of a projection's
 * checkpoint row ({@code projection_name}, {@code last_offset}, {@code epoch}) that guards a commit
 * against split-brain double-apply and lost events, and the row's {@code start_offset}: where the
 * projection began, {@code NULL} while no start is recorded.
 *
 * <p><b>Three guards under one row lock.</b> A batch transaction calls {@link #lockForBatch} first:
 * it seeds a {@code 0} row if none exists and {@code SELECT ... FOR UPDATE}-locks it, so every
 * writer of one projection serializes on that row, then applies, in this order:
 *
 * <ol>
 *   <li>the <b>epoch fence</b>: a caller epoch below the stored epoch is a superseded leader whose
 *       lease a newer one took over; rejected before the caller writes anything. Epoch {@code 0} is
 *       unfenced (single-node / {@link
 *       org.streamrune.core.subscription.SubscriptionLeadership#NOOP}) and always passes;
 *   <li>the <b>first-offset overlap guard</b>: a batch whose first offset is at or before the
 *       stored offset overlaps events another writer already applied (a stale leader that read an
 *       older checkpoint and fetched a range past a newer leader's advance); rejected, because the
 *       monotonic guard alone would let it commit and re-apply its prefix. An empty batch has no
 *       first offset and skips it;
 *   <li>the <b>monotonic offset guard</b>, in {@link #saveLocked} after the caller's writes: an
 *       advance that does not move the offset forward updates no row and is rejected. The advance
 *       stamps {@code GREATEST(stored, caller)} as the epoch under the same {@code WHERE}, so the
 *       stored epoch never regresses and a rejected advance stamps nothing.
 * </ol>
 *
 * Each rejection is a {@link ProjectionCommitFencedException} naming its {@link
 * ProjectionCommitFencedException.Guard}; the caller rolls its transaction back, so neither its
 * writes nor the checkpoint move. The decisions and their messages are {@link
 * CheckpointFenceRules}'; this class holds the lock, runs the statements and throws where it always
 * has. A {@link #lockForReplay} takes the same lock and checks nothing, so a dead-letter replay and
 * a live batch of one projection never interleave.
 *
 * <p><b>Bounded waits.</b> A batch and a takeover stamp wait for the row for at most {@link
 * LockWait#DEFAULT}. The transaction that holds it can belong to an instance that froze or lost its
 * network inside a batch, and then lasts as long as the server keeps that session: a new leader
 * that waited with it would hold its lease and process nothing, without a word. The wait that runs
 * out is a {@link CheckpointRowHeldException}, and the caller tries again. The bound covers the
 * wait only; it is taken back before the updater runs, so a batch that holds the row runs as long
 * as it needs, under the {@code lock_timeout} of its session. {@link #lockForReplay} waits without
 * a bound: an operator calls a replay beside a live runner, whose batches can be long.
 *
 * <p><b>Connection discipline.</b> The {@link Connection} methods run on the caller's open
 * transaction (autocommit off) and leave committing, rolling back and restoring autocommit to the
 * caller; their {@link SQLException}s propagate unwrapped for the caller to report. The {@link
 * DataSource} methods borrow one pooled connection for one operation, make a write durable whatever
 * autocommit mode the pool hands out ({@link PostgresTransactions#commitIfManual}), and report a
 * failure as an {@link EventStoreException} naming the operation and the (sanitized) projection.
 *
 * <p>The table name comes only from {@link CheckpointTable}; the statements are fixed when the
 * fence is built, and the projection name is always a bind parameter.
 */
final class PostgresCheckpointFence {

  private static final Logger log = LoggerFactory.getLogger(PostgresCheckpointFence.class);

  // The statement templates; %1$s is the checkpoint table's name, and nothing else is spliced in.

  private static final String SEED =
      "INSERT INTO %1$s (projection_name, last_offset, updated_at) "
          + "VALUES (?, 0, NOW()) ON CONFLICT (projection_name) DO NOTHING";

  private static final String LOCK =
      "SELECT last_offset, epoch FROM %1$s WHERE projection_name = ? FOR UPDATE";

  // LOCK, and the transaction's own lock_timeout back once the row is locked. One statement, so its
  // row is the last result: with prepareThreshold=-1 pgjdbc reads every result of a
  // multi-statement query with the columns of the last one. The CTE is materialized and set_config
  // is volatile, so it runs after the lock; the outer join runs it for a missing row too.
  private static final String LOCK_AND_RESTORE =
      "WITH locked AS MATERIALIZED (SELECT last_offset, epoch FROM %1$s WHERE projection_name = ?"
          + " FOR UPDATE) SELECT locked.last_offset, locked.epoch, "
          + LockWait.RESTORE
          + " FROM (SELECT 1) AS one LEFT JOIN locked ON true";

  // Monotonic guard: a backward/sideways save updates 0 rows. Intentional rewinds use the reset
  // path, never a save (see the OffsetStore javadoc). The advance also stamps the caller's fencing
  // epoch with GREATEST so the stored epoch is monotonic and never regresses below a newer
  // leader's takeover; an unfenced epoch-0 caller leaves the stored epoch unchanged. The stamp
  // rides the SAME monotonic WHERE guard, so a rejected (0-row) advance stamps nothing.
  private static final String SAVE_LOCKED =
      "INSERT INTO %1$s (projection_name, last_offset, epoch, updated_at) "
          + "VALUES (?, ?, ?, NOW()) "
          + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = EXCLUDED.last_offset, "
          + "epoch = GREATEST(%1$s.epoch, EXCLUDED.epoch), "
          + "updated_at = NOW() "
          + "WHERE EXCLUDED.last_offset > %1$s.last_offset";

  // The takeover stamp: seeds last_offset 0 for a projection that never committed (the floor the
  // seed and the monotonic guard measure against) and never touches last_offset on conflict. The
  // WHERE makes a same-epoch re-stamp a 0-row no-op and never lets the epoch regress.
  private static final String STAMP =
      "INSERT INTO %1$s (projection_name, last_offset, epoch, updated_at) "
          + "VALUES (?, 0, ?, NOW()) "
          + "ON CONFLICT (projection_name) DO UPDATE SET "
          + "epoch = GREATEST(%1$s.epoch, EXCLUDED.epoch), updated_at = NOW() "
          + "WHERE EXCLUDED.epoch > %1$s.epoch";

  private static final String SELECT_EPOCH = "SELECT epoch FROM %1$s WHERE projection_name = ?";

  // Unguarded rewind for the reset/rebuild path. Deliberately omits the monotonic guard so an
  // intentional rewind to 0 is not rejected as a regression. Upserts so a not-yet-seen projection
  // name resets cleanly to 0 as well (a no-op semantically, but keeps the contract uniform). The
  // replay begins at the first event, so 0 is recorded as the start too.
  private static final String RESET =
      "INSERT INTO %1$s (projection_name, last_offset, start_offset, updated_at) "
          + "VALUES (?, 0, 0, NOW()) "
          + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = 0, start_offset = 0, "
          + "updated_at = NOW()";

  // Records where a projection begins, once. The row a seed or a takeover stamp left at 0 has no
  // start and has delivered nothing, so it is taken over; any other row is left as it is. A
  // concurrent writer of the row is waited for, and the WHERE is checked against what it committed.
  // epoch is not named: it belongs to the leader.
  private static final String BEGIN =
      "INSERT INTO %1$s (projection_name, last_offset, start_offset, updated_at) "
          + "VALUES (?, ?, ?, NOW()) "
          + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = EXCLUDED.last_offset, "
          + "start_offset = EXCLUDED.start_offset, updated_at = NOW() "
          + "WHERE %1$s.start_offset IS NULL AND %1$s.last_offset = 0";

  private static final String SELECT_START =
      "SELECT start_offset FROM %1$s WHERE projection_name = ?";

  private static final String DISCARD = "DELETE FROM %1$s WHERE projection_name = ?";

  private static final String SELECT_OFFSET =
      "SELECT last_offset FROM %1$s WHERE projection_name = ?";

  // The OffsetStore.saveOffset path: the same monotonic guard as SAVE_LOCKED, without the epoch
  // stamp. A backward/sideways save is a silent no-op (no throw): there is no transaction of the
  // caller's to roll back.
  private static final String SAVE_UNLOCKED =
      "INSERT INTO %1$s (projection_name, last_offset, updated_at) "
          + "VALUES (?, ?, NOW()) "
          + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = EXCLUDED.last_offset, "
          + "updated_at = NOW() "
          + "WHERE EXCLUDED.last_offset > %1$s.last_offset";

  private final CheckpointTable table;
  private final LockWait lockWait;

  // The statements over this fence's table (package-private so a test can pin them).
  final String seedSql;
  final String lockSql;
  final String lockWithinBoundSql;
  final String saveLockedSql;
  final String stampSql;
  final String epochSql;
  final String resetSql;
  final String lastOffsetSql;
  final String saveUnlockedSql;
  final String beginSql;
  final String startOffsetSql;
  final String discardSql;

  /**
   * A fence over {@code table}.
   *
   * @throws IllegalArgumentException if {@code table} is {@code null}
   */
  PostgresCheckpointFence(CheckpointTable table) {
    this(table, LockWait.DEFAULT);
  }

  /** A fence whose batches and stamps wait for the row for at most {@code lockWait}. */
  PostgresCheckpointFence(CheckpointTable table, Duration lockWait) {
    if (table == null) {
      throw new IllegalArgumentException("table is required");
    }
    this.table = table;
    this.lockWait = new LockWait(lockWait);
    String name = table.tableName();
    this.seedSql = SEED.formatted(name);
    this.lockSql = LOCK.formatted(name);
    this.lockWithinBoundSql = seedSql + "; " + LOCK_AND_RESTORE.formatted(name);
    this.saveLockedSql = SAVE_LOCKED.formatted(name);
    this.stampSql = STAMP.formatted(name);
    this.epochSql = SELECT_EPOCH.formatted(name);
    this.resetSql = RESET.formatted(name);
    this.lastOffsetSql = SELECT_OFFSET.formatted(name);
    this.saveUnlockedSql = SAVE_UNLOCKED.formatted(name);
    this.beginSql = BEGIN.formatted(name);
    this.startOffsetSql = SELECT_START.formatted(name);
    this.discardSql = DISCARD.formatted(name);
  }

  /**
   * Locks the projection's checkpoint row for a batch and applies the epoch fence and the
   * first-offset overlap guard to it, in that order, before the caller writes anything. Seeds a
   * {@code 0} row first if none exists, so even a first-ever batch has a row to lock and two
   * concurrent writers serialize on it rather than both proceeding past a missing row. The lock is
   * held until the caller's transaction ends.
   *
   * @param c the caller's open transaction (autocommit off)
   * @param name the projection
   * @param fencingEpoch the caller's leadership epoch; below the stored epoch is rejected, {@code
   *     0} is unfenced and always passes
   * @param firstOffsetOfBatch the global offset of the batch's first event, at or before the stored
   *     offset is rejected; {@code null} for an empty batch, which skips the overlap guard
   * @return the locked row's {@code last_offset}
   * @throws ProjectionCommitFencedException with {@link
   *     ProjectionCommitFencedException.Guard#EPOCH_FENCE} on a superseded epoch, or {@link
   *     ProjectionCommitFencedException.Guard#OVERLAP} on an overlapping batch
   * @throws CheckpointRowHeldException if another transaction held the row for longer than the
   *     bound; nothing ran and the caller's transaction has failed
   * @throws SQLException if a statement fails
   */
  long lockForBatch(
      Connection c, ProjectionName name, long fencingEpoch, GlobalOffset firstOffsetOfBatch)
      throws SQLException {
    Checkpoint checkpoint = lockWithinBound(c, name);
    CheckpointFenceRules.rejectStaleEpoch(name, fencingEpoch, checkpoint.epoch());
    CheckpointFenceRules.rejectOverlappingBatch(name, firstOffsetOfBatch, checkpoint.offset());
    return checkpoint.offset();
  }

  /**
   * Locks the projection's checkpoint row for a dead-letter replay, seeding a {@code 0} row if none
   * exists: the lock {@link #lockForBatch} takes, with no check, and the row is not written beyond
   * the seed. A live batch of the same projection waits for the replay's transaction, within its
   * bound, and the replay waits for an open batch, without one.
   *
   * @param c the caller's open transaction (autocommit off)
   * @param name the projection
   * @throws SQLException if a statement fails
   */
  void lockForReplay(Connection c, ProjectionName name) throws SQLException {
    lock(c, name);
  }

  /**
   * Advances the locked checkpoint row to {@code newOffset} and stamps {@code GREATEST(stored,
   * fencingEpoch)} as its epoch, under the monotonic guard.
   *
   * <p>The caller's writes and this advance must be all-or-nothing. A {@code 0}-row result means
   * the stored offset is already at or past {@code newOffset} (a fully-behind redelivery or an
   * offset regression), so committing would apply the batch a second time; this throws and the
   * caller rolls back. An overlapping batch whose endpoint still advances passes this guard — it is
   * rejected earlier by the overlap guard of {@link #lockForBatch}, under the same lock. In
   * single-leader forward progress the guard always updates exactly one row and never fires.
   *
   * @param c the caller's open transaction, which holds the row lock from {@link #lockForBatch}
   * @param name the projection
   * @param newOffset the offset the batch advances to
   * @param fencingEpoch the caller's leadership epoch, stamped with {@code GREATEST}
   * @throws ProjectionCommitFencedException with {@link
   *     ProjectionCommitFencedException.Guard#MONOTONIC} if the advance does not move the offset
   *     forward
   * @throws SQLException if the statement fails
   */
  void saveLocked(Connection c, ProjectionName name, GlobalOffset newOffset, long fencingEpoch)
      throws SQLException {
    try (var ps = c.prepareStatement(saveLockedSql)) {
      ps.setString(1, name.value());
      ps.setLong(2, newOffset.value());
      ps.setLong(3, fencingEpoch);
      int updated = ps.executeUpdate();
      if (updated == 0) {
        throw CheckpointFenceRules.monotonicRejection(name, newOffset);
      }
    }
  }

  /**
   * Stamps {@code fencingEpoch} on the projection's checkpoint row without moving the offset — the
   * takeover stamp a new leader commits before it reads anything, so every transaction the old
   * leader starts afterwards fails the epoch fence. Seeds the row at offset {@code 0} if absent.
   * Epoch {@code 0} (unfenced) is a no-op: there is nothing to fence and stamping would only churn
   * the row.
   *
   * <p>Idempotent and monotonic: a same-epoch re-stamp updates no row, and the stored epoch never
   * regresses. A {@code 0}-row outcome re-reads the stored epoch on the same connection and throws
   * when it is strictly greater: the caller's epoch is not authoritative, and running under it
   * would have every commit fenced out. An equal stored epoch (the ordinary re-stamp) and a row
   * deleted between the two statements return quietly.
   *
   * <p>One short transaction on its own pooled connection, committed whatever autocommit mode the
   * pool hands out. A concurrent batch holding the row lock makes it wait until that batch
   * resolves, for at most the bound.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @param fencingEpoch the newly acquired leadership epoch; {@code 0} is a no-op
   * @throws ProjectionEpochRegressionException if the row already stores a greater epoch
   * @throws CheckpointRowHeldException if another transaction held the row for longer than the
   *     bound; nothing was stamped
   * @throws EventStoreException if the connection or a statement fails
   */
  void stampEpoch(DataSource ds, ProjectionName name, long fencingEpoch) {
    if (fencingEpoch == 0L) {
      return;
    }
    // Empty when the stamp was written; otherwise the epoch the row stores.
    OptionalLong unstamped;
    var bound = new LockWait.Bound[1];
    try {
      unstamped =
          PostgresTransactions.inOneTransaction(
              ds,
              log,
              "projection fencing stamp",
              c -> {
                bound[0] = lockWait.begin(c);
                try (var ps = c.prepareStatement(stampSql)) {
                  ps.setString(1, name.value());
                  ps.setLong(2, fencingEpoch);
                  if (ps.executeUpdate() == 1) {
                    return OptionalLong.empty();
                  }
                }
                return OptionalLong.of(readStoredEpoch(c, name));
              });
    } catch (SQLException e) {
      if (bound[0] != null && LockWait.endedByServer(e)) {
        throw rowHeld("The takeover stamp of epoch " + fencingEpoch, name, bound[0], e);
      }
      throw new EventStoreException(
          "Failed to stamp fencing epoch "
              + fencingEpoch
              + " for projection: "
              + CheckpointFenceRules.shown(name),
          e);
    }
    // Thrown after the connection is closed: a close failure cannot hide the regression.
    if (unstamped.isPresent()) {
      CheckpointFenceRules.rejectEpochRegression(name, fencingEpoch, unstamped.getAsLong());
    }
  }

  /**
   * The epoch stored on the projection's checkpoint row, or {@code 0} when there is no row.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @throws EventStoreException if the connection or the statement fails
   */
  long readEpoch(DataSource ds, ProjectionName name) {
    try (var conn = Connections.borrow(ds)) {
      return readStoredEpoch(conn, name);
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to read fencing epoch for projection: " + CheckpointFenceRules.shown(name), e);
    }
  }

  /**
   * The projection's stored {@code last_offset}, or {@link GlobalOffset#initial()} when there is no
   * row.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @throws EventStoreException if the connection or the statement fails
   */
  GlobalOffset lastOffset(DataSource ds, ProjectionName name) {
    String failure = "Failed to read offset for projection: " + CheckpointFenceRules.shown(name);
    try (var conn = Connections.borrow(ds);
        var ps = conn.prepareStatement(lastOffsetSql)) {
      ps.setString(1, name.value());
      try (var rs = ps.executeQuery()) {
        if (rs.next()) {
          return StoredValues.decode(failure, () -> GlobalOffset.of(rs.getLong("last_offset")));
        }
        return GlobalOffset.initial();
      }
    } catch (SQLException e) {
      throw new EventStoreException(failure, e);
    }
  }

  /**
   * Rewinds the projection's checkpoint to offset {@code 0}, bypassing the monotonic guard — the
   * reset/rebuild path, which a save cannot express, and records {@code 0} as its start. Seeds the
   * row at {@code 0} if absent; the epoch is left as it is.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @throws EventStoreException if the connection or the statement fails
   */
  void reset(DataSource ds, ProjectionName name) {
    try {
      PostgresTransactions.onBorrowed(
          ds,
          log,
          "projection offset reset",
          c -> {
            try (var ps = c.prepareStatement(resetSql)) {
              ps.setString(1, name.value());
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to reset offset for projection: " + CheckpointFenceRules.shown(name), e);
    }
  }

  /**
   * Saves {@code offset} outside any batch transaction — the {@code OffsetStore.saveOffset} path —
   * under the monotonic guard: a save at or below the stored offset is a silent no-op. Leaves the
   * epoch as it is.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @param offset the offset to save
   * @throws EventStoreException if the connection or the statement fails
   */
  void saveUnlocked(DataSource ds, ProjectionName name, GlobalOffset offset) {
    try {
      PostgresTransactions.onBorrowed(
          ds,
          log,
          "projection offset save",
          c -> {
            try (var ps = c.prepareStatement(saveUnlockedSql)) {
              ps.setString(1, name.value());
              ps.setLong(2, offset.value());
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to save offset for projection: " + CheckpointFenceRules.shown(name), e);
    }
  }

  /**
   * Records {@code start} as the projection's start and checkpoint if no start is recorded and the
   * checkpoint is absent or at {@code 0} — the {@code OffsetStore.beginAt} path. One statement, so
   * of several concurrent callers exactly one records its start. Leaves the epoch as it is.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @param start the offset the projection begins after
   * @return whether this call recorded the start
   * @throws EventStoreException if the connection or the statement fails
   */
  boolean begin(DataSource ds, ProjectionName name, GlobalOffset start) {
    String projection = name.value();
    long offset = start.value();
    try {
      return PostgresTransactions.onBorrowed(
          ds,
          log,
          "projection start",
          c -> {
            try (var ps = c.prepareStatement(beginSql)) {
              ps.setString(1, projection);
              ps.setLong(2, offset);
              ps.setLong(3, offset);
              return ps.executeUpdate() == 1;
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to record the start of projection: " + CheckpointFenceRules.shown(name), e);
    }
  }

  /**
   * The start recorded on the projection's checkpoint row, or empty when there is no row or it
   * holds none.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @throws EventStoreException if the connection or the statement fails
   */
  Optional<GlobalOffset> startOffset(DataSource ds, ProjectionName name) {
    String failure = "Failed to read the start of projection: " + CheckpointFenceRules.shown(name);
    try (var conn = Connections.borrow(ds);
        var ps = conn.prepareStatement(startOffsetSql)) {
      ps.setString(1, name.value());
      try (var rs = ps.executeQuery()) {
        if (!rs.next()) {
          return Optional.empty();
        }
        long start = rs.getLong("start_offset");
        return rs.wasNull()
            ? Optional.empty()
            : Optional.of(StoredValues.decode(failure, () -> GlobalOffset.of(start)));
      }
    } catch (SQLException e) {
      throw new EventStoreException(failure, e);
    }
  }

  /**
   * Deletes the projection's checkpoint row, with its start and its epoch — the {@code
   * OffsetStore.discard} path. No row is no failure.
   *
   * @param ds the pool to borrow the connection from
   * @param name the projection
   * @throws EventStoreException if the connection or the statement fails
   */
  void discard(DataSource ds, ProjectionName name) {
    try {
      PostgresTransactions.onBorrowed(
          ds,
          log,
          "projection checkpoint discard",
          c -> {
            try (var ps = c.prepareStatement(discardSql)) {
              ps.setString(1, name.value());
              return ps.executeUpdate();
            }
          });
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to discard the checkpoint of projection: " + CheckpointFenceRules.shown(name), e);
    }
  }

  /** The committed checkpoint of a projection: its last applied offset and stamped epoch. */
  private record Checkpoint(long offset, long epoch) {}

  /**
   * Seeds a {@code 0} checkpoint if none exists, then {@code SELECT ... FOR UPDATE}-locks the row
   * and returns its stored offset and epoch. Runs on the caller's transaction, so the lock is held
   * until it commits or rolls back.
   */
  private Checkpoint lock(Connection conn, ProjectionName name) throws SQLException {
    try (var ps = conn.prepareStatement(seedSql)) {
      ps.setString(1, name.value());
      ps.executeUpdate();
    }
    try (var ps = conn.prepareStatement(lockSql)) {
      ps.setString(1, name.value());
      try (var rs = ps.executeQuery()) {
        return rs.next() ? new Checkpoint(rs.getLong(1), rs.getLong(2)) : new Checkpoint(0L, 0L);
      }
    }
  }

  /**
   * {@link #lock}, waiting for at most the bound. The bound is taken back in the round trip that
   * takes the lock: what the updater runs afterwards waits as its session says.
   */
  private Checkpoint lockWithinBound(Connection conn, ProjectionName name) throws SQLException {
    LockWait.Bound bound = lockWait.begin(conn);
    try (var ps = conn.prepareStatement(lockWithinBoundSql)) {
      ps.setString(1, name.value());
      ps.setString(2, name.value());
      ps.setString(3, bound.own());
      ps.execute();
      ps.getMoreResults(); // from the seed's count to the locked row
      try (var rs = ps.getResultSet()) {
        rs.next(); // always one row; a missing checkpoint reads as NULLs, which getLong gives as 0
        return new Checkpoint(rs.getLong(1), rs.getLong(2));
      }
    } catch (SQLException e) {
      if (LockWait.endedByServer(e)) {
        throw rowHeld("A batch", name, bound, e);
      }
      throw e;
    }
  }

  /**
   * Runs a batch's updater. A {@link CheckpointRowHeldException} tells a runner that the batch it
   * started never ran. One that leaves the updater is about another batch, which the updater
   * started itself: it is wrapped, so that the runner takes it for the updater's failure and asks
   * the error strategy.
   *
   * @param name the projection whose batch runs
   * @param updater the updater; any other exception of it propagates unchanged
   */
  void runUpdater(ProjectionName name, Runnable updater) {
    try {
      updater.run();
    } catch (CheckpointRowHeldException held) {
      throw new EventStoreException(
          "The updater of projection '"
              + CheckpointFenceRules.shown(name)
              + "' started a batch of its own, which found its checkpoint row held: "
              + held.getMessage(),
          held);
    }
  }

  private CheckpointRowHeldException rowHeld(
      String waiter, ProjectionName name, LockWait.Bound bound, SQLException cause) {
    return new CheckpointRowHeldException(
        waiter
            + " of projection '"
            + CheckpointFenceRules.shown(name)
            + "' got no lock on its row of "
            + table.tableName()
            + (LockWait.ranOut(cause)
                ? " within " + bound.inForce()
                : " before the server ended the wait (" + firstLine(cause) + ")")
            + " and changed nothing. Another transaction holds the row: a batch of an instance that"
            + " stopped answering or lost its connection, a batch that is still running, or a"
            + " dead-letter replay. The projection goes on once that transaction ends; the"
            + " production guide (\"When a projection waits for its checkpoint row\") shows how to"
            + " find and end it",
        cause);
  }

  /** The server's reason, without the lines on the place in the query that follow it. */
  private static String firstLine(SQLException cause) {
    return String.valueOf(cause.getMessage()).lines().findFirst().orElse("");
  }

  /** The epoch stored on the row, or {@code 0} when there is none, on {@code conn}. */
  private long readStoredEpoch(Connection conn, ProjectionName name) throws SQLException {
    try (var ps = conn.prepareStatement(epochSql)) {
      ps.setString(1, name.value());
      try (var rs = ps.executeQuery()) {
        return rs.next() ? rs.getLong("epoch") : 0L;
      }
    }
  }
}
