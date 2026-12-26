package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionEpochRegressionException;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The checkpoint-row fence over each table it can touch: the epoch fence and the overlap guard
 * under the row lock, the monotonic offset and epoch writes, the unguarded reset, and that the two
 * tables never see each other's rows. The database carries both shipped series, the way an
 * event-store database that also holds its read models does.
 */
@Testcontainers
class PostgresCheckpointFenceTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_fence_test");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void applyBothSeries() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    ShippedMigrationSeries.EVENT_STORE
        .configure(dataSource)
        .table(PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE)
        .load()
        .migrate();
    // A second series in a non-empty schema: baseline 0, as the factory applies its crypto series
    // (tolerates the event-store tables, skips no read-model migration).
    ShippedMigrationSeries.READ_MODEL
        .configure(dataSource)
        .table("flyway_schema_history_readmodel")
        .baselineOnMigrate(true)
        .baselineVersion("0")
        .load()
        .migrate();
  }

  private static ProjectionName freshName() {
    return ProjectionName.of("fence_" + UUID.randomUUID().toString().replace("-", ""));
  }

  /** Opens a transaction the way the batch path does: autocommit off. */
  private static Connection begin() throws SQLException {
    Connection conn = dataSource.getConnection();
    conn.setAutoCommit(false);
    return conn;
  }

  /** Whether another connection finds the checkpoint row locked (NOWAIT fails with 55P03). */
  private static boolean rowLocked(CheckpointTable table, ProjectionName name) throws SQLException {
    try (Connection other = begin();
        var ps =
            other.prepareStatement(
                "SELECT 1 FROM "
                    + table.tableName()
                    + " WHERE projection_name = ? FOR UPDATE NOWAIT")) {
      ps.setString(1, name.value());
      try {
        ps.executeQuery().close();
        return false;
      } catch (SQLException e) {
        if ("55P03".equals(e.getSQLState())) {
          return true;
        }
        throw e;
      } finally {
        other.rollback();
      }
    }
  }

  private static boolean rowExists(CheckpointTable table, ProjectionName name) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT 1 FROM " + table.tableName() + " WHERE projection_name = ?")) {
      ps.setString(1, name.value());
      try (var rs = ps.executeQuery()) {
        return rs.next();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void staleEpochIsRejectedUnderLock(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    fence.stampEpoch(dataSource, name, 5L);

    try (Connection conn = begin()) {
      var fenced =
          assertThrows(
              ProjectionCommitFencedException.class,
              () -> fence.lockForBatch(conn, name, 3L, GlobalOffset.of(1)));
      assertSame(ProjectionCommitFencedException.Guard.EPOCH_FENCE, fenced.guard());
      assertTrue(
          fenced.getMessage().contains("caller epoch 3 is below the stored epoch 5"),
          fenced.getMessage());
      // The check ran under the row lock, which the transaction still holds.
      assertTrue(rowLocked(table, name), "the stale-epoch check must run under the row lock");
      conn.rollback();
    }

    // The current epoch, a newer one and the unfenced epoch 0 all pass, and hold the lock.
    for (long epoch : new long[] {5L, 6L, 0L}) {
      try (Connection conn = begin()) {
        assertEquals(0L, fence.lockForBatch(conn, name, epoch, GlobalOffset.of(1)));
        assertTrue(rowLocked(table, name));
        conn.rollback();
      }
    }
    assertEquals(5L, fence.readEpoch(dataSource, name), "a lock never stamps the epoch");
  }

  /**
   * A batch that is both stale and overlapping is the epoch fence's: the runners treat that guard
   * as lost leadership, so the epoch check runs first and names it.
   */
  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void epochFenceWinsOverOverlap(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    fence.stampEpoch(dataSource, name, 5L);
    fence.saveUnlocked(dataSource, name, GlobalOffset.of(10));

    try (Connection conn = begin()) {
      var fenced =
          assertThrows(
              ProjectionCommitFencedException.class,
              () -> fence.lockForBatch(conn, name, 3L, GlobalOffset.of(4)));
      assertSame(ProjectionCommitFencedException.Guard.EPOCH_FENCE, fenced.guard());
      assertTrue(
          fenced.getMessage().contains("caller epoch 3 is below the stored epoch 5"),
          fenced.getMessage());
      conn.rollback();
    }

    // The same overlapping batch at the current epoch is the overlap guard's.
    try (Connection conn = begin()) {
      var overlap =
          assertThrows(
              ProjectionCommitFencedException.class,
              () -> fence.lockForBatch(conn, name, 5L, GlobalOffset.of(4)));
      assertSame(ProjectionCommitFencedException.Guard.OVERLAP, overlap.guard());
      conn.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void overlapIsRejected(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    fence.saveUnlocked(dataSource, name, GlobalOffset.of(10));

    for (long first : new long[] {10L, 4L}) {
      try (Connection conn = begin()) {
        var overlap =
            assertThrows(
                ProjectionCommitFencedException.class,
                () -> fence.lockForBatch(conn, name, 0L, GlobalOffset.of(first)));
        assertSame(ProjectionCommitFencedException.Guard.OVERLAP, overlap.guard());
        assertTrue(
            overlap
                .getMessage()
                .contains(
                    "batch starting at offset "
                        + first
                        + " overlaps the committed checkpoint (10)"),
            overlap.getMessage());
        conn.rollback();
      }
    }

    // A batch starting right after the checkpoint passes; so does an empty batch (no first offset).
    try (Connection conn = begin()) {
      assertEquals(10L, fence.lockForBatch(conn, name, 0L, GlobalOffset.of(11)));
      conn.rollback();
    }
    try (Connection conn = begin()) {
      assertEquals(10L, fence.lockForBatch(conn, name, 0L, null));
      conn.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void saveIsMonotonic(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();

    try (Connection conn = begin()) {
      fence.lockForBatch(conn, name, 7L, GlobalOffset.of(1));
      fence.saveLocked(conn, name, GlobalOffset.of(10), 7L);
      conn.commit();
    }
    assertEquals(GlobalOffset.of(10), fence.lastOffset(dataSource, name));
    assertEquals(7L, fence.readEpoch(dataSource, name));

    // A locked save at or below the stored offset is rejected, and its transaction rolls back.
    for (long lower : new long[] {10L, 5L}) {
      try (Connection conn = begin()) {
        fence.lockForBatch(conn, name, 7L, null);
        var monotonic =
            assertThrows(
                ProjectionCommitFencedException.class,
                () -> fence.saveLocked(conn, name, GlobalOffset.of(lower), 7L));
        assertSame(ProjectionCommitFencedException.Guard.MONOTONIC, monotonic.guard());
        assertTrue(
            monotonic.getMessage().contains("offset advance to " + lower + " was rejected"),
            monotonic.getMessage());
        conn.rollback();
      }
    }

    // An unlocked save below the stored offset is a silent no-op.
    fence.saveUnlocked(dataSource, name, GlobalOffset.of(3));
    assertEquals(GlobalOffset.of(10), fence.lastOffset(dataSource, name));

    // An advance stamps GREATEST(stored, caller): a lower caller epoch never lowers it.
    try (Connection conn = begin()) {
      fence.lockForBatch(conn, name, 0L, GlobalOffset.of(11));
      fence.saveLocked(conn, name, GlobalOffset.of(12), 2L);
      conn.commit();
    }
    assertEquals(GlobalOffset.of(12), fence.lastOffset(dataSource, name));
    assertEquals(7L, fence.readEpoch(dataSource, name));

    // An unlocked save advances, and seeds a row for a projection never seen.
    fence.saveUnlocked(dataSource, name, GlobalOffset.of(20));
    assertEquals(GlobalOffset.of(20), fence.lastOffset(dataSource, name));
    var unseen = freshName();
    assertFalse(rowExists(table, unseen));
    assertEquals(GlobalOffset.initial(), fence.lastOffset(dataSource, unseen));
    fence.saveUnlocked(dataSource, unseen, GlobalOffset.of(4));
    assertTrue(rowExists(table, unseen));
    assertEquals(GlobalOffset.of(4), fence.lastOffset(dataSource, unseen));
  }

  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void stampIsMonotonic(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();

    // Epoch 0 is a no-op: no row appears.
    fence.stampEpoch(dataSource, name, 0L);
    assertFalse(rowExists(table, name), "an epoch-0 stamp writes no row");

    // The first stamp seeds the row at offset 0 and never moves the offset afterwards.
    fence.stampEpoch(dataSource, name, 5L);
    assertTrue(rowExists(table, name), "the first stamp seeds the row");
    assertEquals(GlobalOffset.initial(), fence.lastOffset(dataSource, name));
    assertEquals(5L, fence.readEpoch(dataSource, name));
    fence.saveUnlocked(dataSource, name, GlobalOffset.of(9));
    fence.stampEpoch(dataSource, name, 6L);
    assertEquals(6L, fence.readEpoch(dataSource, name));
    assertEquals(GlobalOffset.of(9), fence.lastOffset(dataSource, name));

    // A re-stamp of the stored epoch returns quietly; a lower one leaves it and says so.
    fence.stampEpoch(dataSource, name, 6L);
    var regression =
        assertThrows(
            ProjectionEpochRegressionException.class, () -> fence.stampEpoch(dataSource, name, 4L));
    assertTrue(
        regression
            .getMessage()
            .contains(
                "was handed leadership epoch 4 but its checkpoint row already stores epoch 6"),
        regression.getMessage());
    assertEquals(6L, fence.readEpoch(dataSource, name));
    assertEquals(GlobalOffset.of(9), fence.lastOffset(dataSource, name));
  }

  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void resetRewindsUnguarded(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    fence.stampEpoch(dataSource, name, 3L);
    fence.saveUnlocked(dataSource, name, GlobalOffset.of(10));

    fence.reset(dataSource, name);

    assertEquals(GlobalOffset.initial(), fence.lastOffset(dataSource, name));
    assertEquals(3L, fence.readEpoch(dataSource, name), "a reset leaves the epoch alone");

    // A reset of a projection never seen seeds it at 0.
    var unseen = freshName();
    assertFalse(rowExists(table, unseen));
    fence.reset(dataSource, unseen);
    assertTrue(rowExists(table, unseen), "the reset seeds the row");
    try (Connection conn = begin()) {
      assertEquals(0L, fence.lockForBatch(conn, unseen, 0L, GlobalOffset.of(1)));
      conn.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void replayLocksTheRowAndWritesNothing(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    fence.stampEpoch(dataSource, name, 4L);
    fence.saveUnlocked(dataSource, name, GlobalOffset.of(8));

    try (Connection conn = begin()) {
      fence.lockForReplay(conn, name);
      assertTrue(rowLocked(table, name), "a replay holds the lock a batch takes");
      conn.commit();
    }
    assertEquals(GlobalOffset.of(8), fence.lastOffset(dataSource, name));
    assertEquals(4L, fence.readEpoch(dataSource, name));

    // A replay of a projection that never committed seeds the 0 row it locks (uncommitted, so
    // invisible to another connection until the replay commits).
    var unseen = freshName();
    assertFalse(rowExists(table, unseen));
    try (Connection conn = begin()) {
      fence.lockForReplay(conn, unseen);
      conn.commit();
    }
    assertTrue(rowExists(table, unseen), "the replay's seed row is committed with it");
    assertEquals(GlobalOffset.initial(), fence.lastOffset(dataSource, unseen));
    assertEquals(0L, fence.readEpoch(dataSource, unseen));
  }

  @Test
  void tablesAreIsolated() throws Exception {
    var subscription = new PostgresCheckpointFence(CheckpointTable.SUBSCRIPTION);
    var readModel = new PostgresCheckpointFence(CheckpointTable.READ_MODEL);
    var name = freshName();

    subscription.stampEpoch(dataSource, name, 9L);
    subscription.saveUnlocked(dataSource, name, GlobalOffset.of(30));

    assertTrue(rowExists(CheckpointTable.SUBSCRIPTION, name));
    assertFalse(rowExists(CheckpointTable.READ_MODEL, name), "the other table has no row");
    assertEquals(GlobalOffset.initial(), readModel.lastOffset(dataSource, name));
    assertEquals(0L, readModel.readEpoch(dataSource, name));
    try (Connection conn = begin()) {
      // Not fenced by the other table's epoch, not overlapped by its offset.
      assertEquals(0L, readModel.lockForBatch(conn, name, 1L, GlobalOffset.of(1)));
      readModel.saveLocked(conn, name, GlobalOffset.of(2), 1L);
      conn.commit();
    }
    assertEquals(GlobalOffset.of(2), readModel.lastOffset(dataSource, name));
    assertEquals(1L, readModel.readEpoch(dataSource, name));
    readModel.reset(dataSource, name);

    assertEquals(GlobalOffset.of(30), subscription.lastOffset(dataSource, name));
    assertEquals(9L, subscription.readEpoch(dataSource, name));
  }

  /**
   * The row a takeover stamp or a batch's seed leaves at offset 0 has no start: the projection
   * begins on it, and the leader's epoch stays.
   */
  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void aProjectionBeginsOnARowAStampOrASeedLeftAtZero(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var stamped = freshName();
    fence.stampEpoch(dataSource, stamped, 4L);
    assertEquals(Optional.empty(), fence.startOffset(dataSource, stamped));

    assertTrue(fence.begin(dataSource, stamped, GlobalOffset.of(20)));

    assertEquals(GlobalOffset.of(20), fence.lastOffset(dataSource, stamped));
    assertEquals(Optional.of(GlobalOffset.of(20)), fence.startOffset(dataSource, stamped));
    assertEquals(4L, fence.readEpoch(dataSource, stamped), "the start leaves the epoch alone");

    var seeded = freshName();
    try (Connection conn = begin()) {
      fence.lockForBatch(conn, seeded, 0L, GlobalOffset.of(1));
      conn.commit();
    }
    assertTrue(rowExists(table, seeded));
    assertTrue(fence.begin(dataSource, seeded, GlobalOffset.of(20)));
    assertEquals(GlobalOffset.of(20), fence.lastOffset(dataSource, seeded));
  }

  /** A batch's commit under the row lock and a takeover stamp keep the recorded start. */
  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void aBatchCommitAndAStampKeepTheStart(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    assertTrue(fence.begin(dataSource, name, GlobalOffset.of(20)));

    fence.stampEpoch(dataSource, name, 2L);
    try (Connection conn = begin()) {
      fence.lockForBatch(conn, name, 2L, GlobalOffset.of(21));
      fence.saveLocked(conn, name, GlobalOffset.of(25), 2L);
      conn.commit();
    }

    assertEquals(Optional.of(GlobalOffset.of(20)), fence.startOffset(dataSource, name));
    assertEquals(GlobalOffset.of(25), fence.lastOffset(dataSource, name));
  }

  /**
   * A batch that is open when another instance begins the projection: the start waits for the row
   * and is decided on what the batch committed. A committed batch stands; a rolled-back one leaves
   * a name that has never begun.
   */
  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void aStartWaitsForAnOpenBatchAndSeesWhatItCommitted(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    for (boolean commits : new boolean[] {true, false}) {
      var name = freshName();
      try (var executor = Executors.newSingleThreadExecutor();
          Connection batch = begin()) {
        fence.lockForBatch(batch, name, 0L, GlobalOffset.of(1));
        fence.saveLocked(batch, name, GlobalOffset.of(5), 0L);
        Future<Boolean> began =
            executor.submit(() -> fence.begin(dataSource, name, GlobalOffset.of(20)));
        awaitABackendWaitingForALock();
        assertFalse(began.isDone(), "the start waits for the batch's row");
        if (commits) {
          batch.commit();
        } else {
          batch.rollback();
        }
        assertEquals(!commits, began.get(30, TimeUnit.SECONDS));
      }
      assertEquals(GlobalOffset.of(commits ? 5 : 20), fence.lastOffset(dataSource, name));
      assertEquals(
          commits ? Optional.empty() : Optional.of(GlobalOffset.of(20)),
          fence.startOffset(dataSource, name));
    }
  }

  private static void awaitABackendWaitingForALock() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    try (Connection conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT count(*) FROM pg_stat_activity"
                    + " WHERE datname = current_database() AND wait_event_type = 'Lock'")) {
      while (true) {
        try (var rs = ps.executeQuery()) {
          rs.next();
          if (rs.getInt(1) > 0) {
            return;
          }
        }
        assertTrue(System.nanoTime() < deadline, "no backend waits for a lock");
        Thread.sleep(20);
      }
    }
  }

  /**
   * A row with progress and no start is what {@code 1.0.0} writes: its statements name no {@code
   * start_offset}. The projection has begun, whatever start another instance asks for.
   */
  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void aSaveThatNamesNoStartOffsetCountsAsBegun(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    try (Connection conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "INSERT INTO "
                    + table.tableName()
                    + " (projection_name, last_offset, updated_at) VALUES (?, 3, NOW())")) {
      ps.setString(1, name.value());
      ps.executeUpdate();
    }

    assertFalse(fence.begin(dataSource, name, GlobalOffset.of(20)));

    assertEquals(GlobalOffset.of(3), fence.lastOffset(dataSource, name));
    assertEquals(Optional.empty(), fence.startOffset(dataSource, name));
  }

  @ParameterizedTest
  @EnumSource(CheckpointTable.class)
  void discardDeletesTheRowWithItsEpoch(CheckpointTable table) throws Exception {
    var fence = new PostgresCheckpointFence(table);
    var name = freshName();
    var other = freshName();
    fence.begin(dataSource, name, GlobalOffset.of(20));
    fence.begin(dataSource, other, GlobalOffset.of(20));
    fence.stampEpoch(dataSource, name, 4L);

    fence.discard(dataSource, name);

    assertFalse(rowExists(table, name));
    assertTrue(rowExists(table, other));
    assertEquals(0L, fence.readEpoch(dataSource, name));
  }

  /**
   * The statements over {@code subscription_checkpoint}, character for character; over {@code
   * readmodel_checkpoint} only the table name differs.
   */
  @Test
  void statementsArePinnedAndDifferOnlyInTheTable() {
    var fence = new PostgresCheckpointFence(CheckpointTable.SUBSCRIPTION);
    assertEquals(
        "INSERT INTO subscription_checkpoint (projection_name, last_offset, updated_at) "
            + "VALUES (?, 0, NOW()) ON CONFLICT (projection_name) DO NOTHING",
        fence.seedSql);
    assertEquals(
        "SELECT last_offset, epoch FROM subscription_checkpoint WHERE projection_name = ? FOR UPDATE",
        fence.lockSql);
    assertEquals(
        fence.seedSql
            + "; WITH locked AS MATERIALIZED ("
            + fence.lockSql
            + ") SELECT locked.last_offset, locked.epoch, set_config('lock_timeout', ?, true)"
            + " FROM (SELECT 1) AS one LEFT JOIN locked ON true",
        fence.lockWithinBoundSql);
    assertEquals(
        "INSERT INTO subscription_checkpoint (projection_name, last_offset, epoch, updated_at) "
            + "VALUES (?, ?, ?, NOW()) "
            + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = EXCLUDED.last_offset, "
            + "epoch = GREATEST(subscription_checkpoint.epoch, EXCLUDED.epoch), "
            + "updated_at = NOW() "
            + "WHERE EXCLUDED.last_offset > subscription_checkpoint.last_offset",
        fence.saveLockedSql);
    assertEquals(
        "INSERT INTO subscription_checkpoint (projection_name, last_offset, epoch, updated_at) "
            + "VALUES (?, 0, ?, NOW()) "
            + "ON CONFLICT (projection_name) DO UPDATE SET "
            + "epoch = GREATEST(subscription_checkpoint.epoch, EXCLUDED.epoch), updated_at = NOW() "
            + "WHERE EXCLUDED.epoch > subscription_checkpoint.epoch",
        fence.stampSql);
    assertEquals(
        "SELECT epoch FROM subscription_checkpoint WHERE projection_name = ?", fence.epochSql);
    assertEquals(
        "INSERT INTO subscription_checkpoint "
            + "(projection_name, last_offset, start_offset, updated_at) "
            + "VALUES (?, 0, 0, NOW()) "
            + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = 0, start_offset = 0, "
            + "updated_at = NOW()",
        fence.resetSql);
    assertEquals(
        "INSERT INTO subscription_checkpoint "
            + "(projection_name, last_offset, start_offset, updated_at) "
            + "VALUES (?, ?, ?, NOW()) "
            + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = EXCLUDED.last_offset, "
            + "start_offset = EXCLUDED.start_offset, updated_at = NOW() "
            + "WHERE subscription_checkpoint.start_offset IS NULL "
            + "AND subscription_checkpoint.last_offset = 0",
        fence.beginSql);
    assertEquals(
        "SELECT start_offset FROM subscription_checkpoint WHERE projection_name = ?",
        fence.startOffsetSql);
    assertEquals("DELETE FROM subscription_checkpoint WHERE projection_name = ?", fence.discardSql);
    assertEquals(
        "SELECT last_offset FROM subscription_checkpoint WHERE projection_name = ?",
        fence.lastOffsetSql);
    assertEquals(
        "INSERT INTO subscription_checkpoint (projection_name, last_offset, updated_at) "
            + "VALUES (?, ?, NOW()) "
            + "ON CONFLICT (projection_name) DO UPDATE SET last_offset = EXCLUDED.last_offset, "
            + "updated_at = NOW() "
            + "WHERE EXCLUDED.last_offset > subscription_checkpoint.last_offset",
        fence.saveUnlockedSql);

    var readModel = new PostgresCheckpointFence(CheckpointTable.READ_MODEL);
    assertEquals(
        fence.seedSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.seedSql);
    assertEquals(
        fence.lockSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.lockSql);
    assertEquals(
        fence.lockWithinBoundSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.lockWithinBoundSql);
    assertEquals(
        fence.saveLockedSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.saveLockedSql);
    assertEquals(
        fence.stampSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.stampSql);
    assertEquals(
        fence.epochSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.epochSql);
    assertEquals(
        fence.resetSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.resetSql);
    assertEquals(
        fence.beginSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.beginSql);
    assertEquals(
        fence.startOffsetSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.startOffsetSql);
    assertEquals(
        fence.discardSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.discardSql);
    assertEquals(
        fence.lastOffsetSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.lastOffsetSql);
    assertEquals(
        fence.saveUnlockedSql.replace("subscription_checkpoint", "readmodel_checkpoint"),
        readModel.saveUnlockedSql);
  }

  @Test
  void tableNamesAreTheTwoShippedTables() {
    assertEquals("subscription_checkpoint", CheckpointTable.SUBSCRIPTION.tableName());
    assertEquals("readmodel_checkpoint", CheckpointTable.READ_MODEL.tableName());
    assertThrows(IllegalArgumentException.class, () -> new PostgresCheckpointFence(null));
  }

  /** Every connection-level failure of a pooled operation is an EventStoreException naming it. */
  @Test
  void aFailedConnectionIsReportedWithTheOperation() {
    var fence = new PostgresCheckpointFence(CheckpointTable.READ_MODEL);
    var name = ProjectionName.of("fence_down");
    DataSource down = new FaultInjectingDataSource(dataSource).failFirst(Integer.MAX_VALUE);

    assertFailure(
        "Failed to read offset for projection: fence_down", () -> fence.lastOffset(down, name));
    assertFailure(
        "Failed to save offset for projection: fence_down",
        () -> fence.saveUnlocked(down, name, GlobalOffset.of(1)));
    assertFailure(
        "Failed to reset offset for projection: fence_down", () -> fence.reset(down, name));
    assertFailure(
        "Failed to record the start of projection: fence_down",
        () -> fence.begin(down, name, GlobalOffset.of(1)));
    assertFailure(
        "Failed to read the start of projection: fence_down", () -> fence.startOffset(down, name));
    assertFailure(
        "Failed to discard the checkpoint of projection: fence_down",
        () -> fence.discard(down, name));
    assertFailure(
        "Failed to stamp fencing epoch 2 for projection: fence_down",
        () -> fence.stampEpoch(down, name, 2L));
    assertFailure(
        "Failed to read fencing epoch for projection: fence_down",
        () -> fence.readEpoch(down, name));
  }

  private static void assertFailure(String message, org.junit.jupiter.api.function.Executable op) {
    var failure = assertThrows(EventStoreException.class, op);
    assertEquals(message, failure.getMessage());
    assertTrue(
        failure.getCause() instanceof SQLException, () -> String.valueOf(failure.getCause()));
  }

  /** One millisecond is enough for a free row; a held one is refused after 300 ms. */
  private static final Duration SHORT = Duration.ofMillis(300);

  /** The settings of a session: none of its own, a stricter bound, a looser one. */
  @ParameterizedTest
  @CsvSource({"0, 300ms", "150ms, 150ms", "1min, 300ms"})
  void aHeldRowFailsAStampAndABatchWithinTheBound(String own, String inForce) throws Exception {
    for (CheckpointTable table : CheckpointTable.values()) {
      var fence = new PostgresCheckpointFence(table, SHORT);
      var name = freshName();
      var sessions = withLockTimeout(own);
      fence.stampEpoch(dataSource, name, 1L);

      try (Connection holder = begin()) {
        fence.lockForReplay(holder, name);

        var stamp =
            assertThrows(
                CheckpointRowHeldException.class, () -> fence.stampEpoch(sessions, name, 2L));
        assertThat(stamp)
            .hasMessageContaining("takeover stamp of epoch 2")
            .hasMessageContaining(name.value())
            .hasMessageContaining(table.tableName())
            .hasMessageContaining("within " + inForce)
            .hasMessageContaining("stopped answering");
        try (Connection waiter = sessions.getConnection()) {
          waiter.setAutoCommit(false);
          var batch =
              assertThrows(
                  CheckpointRowHeldException.class,
                  () -> fence.lockForBatch(waiter, name, 2L, null));
          assertThat(batch).hasMessageContaining("A batch").hasMessageContaining(inForce);
          waiter.rollback();
        }
        holder.rollback();
      }

      assertEquals(1L, fence.readEpoch(dataSource, name), "nothing was stamped");
      fence.stampEpoch(sessions, name, 2L);
      assertEquals(2L, fence.readEpoch(dataSource, name));
    }
  }

  /**
   * A {@code statement_timeout} below the bound ends the wait first; the row is held all the same.
   */
  @Test
  void aStatementTimeoutBelowTheBoundIsAHeldRowToo() throws Exception {
    for (CheckpointTable table : CheckpointTable.values()) {
      var fence = new PostgresCheckpointFence(table);
      var name = freshName();
      var sessions = withOption("statement_timeout", "300ms");
      try (Connection holder = begin()) {
        fence.lockForReplay(holder, name);

        assertThat(
                assertThrows(
                    CheckpointRowHeldException.class, () -> fence.stampEpoch(sessions, name, 2L)))
            .hasMessageContaining("statement timeout")
            .extracting(Throwable::getMessage)
            .asString()
            .doesNotContain("\n");
        try (Connection waiter = sessions.getConnection()) {
          waiter.setAutoCommit(false);
          assertThrows(
              CheckpointRowHeldException.class, () -> fence.lockForBatch(waiter, name, 2L, null));
          waiter.rollback();
        }
        holder.rollback();
      }
    }
  }

  /** The session ends with its transaction; the row is held all the same. */
  @Test
  void aTransactionTimeoutBelowTheBoundIsAHeldRowToo() throws Exception {
    try (Connection conn = dataSource.getConnection()) {
      assumeTrue(conn.getMetaData().getDatabaseMajorVersion() >= 17, "the setting is newer");
    }
    for (CheckpointTable table : CheckpointTable.values()) {
      var fence = new PostgresCheckpointFence(table);
      var name = freshName();
      var sessions = withOption("transaction_timeout", "300ms");
      try (Connection holder = begin()) {
        fence.lockForReplay(holder, name);

        assertThat(
                assertThrows(
                    CheckpointRowHeldException.class, () -> fence.stampEpoch(sessions, name, 2L)))
            .hasMessageContaining("transaction timeout");
        try (Connection waiter = sessions.getConnection()) {
          waiter.setAutoCommit(false);
          assertThrows(
              CheckpointRowHeldException.class, () -> fence.lockForBatch(waiter, name, 2L, null));
        }
        holder.rollback();
      }
    }
  }

  /** The message gives the server's reason, which need not be a timeout. */
  @Test
  void aWaitAnOperatorCancelsSaysSo() throws Exception {
    var fence = new PostgresCheckpointFence(CheckpointTable.values()[0]);
    var name = freshName();
    try (Connection holder = begin();
        Connection waiter = dataSource.getConnection()) {
      fence.lockForReplay(holder, name);
      waiter.setAutoCommit(false);
      int pid = waiter.unwrap(PGConnection.class).getBackendPID();
      var canceller =
          Thread.ofVirtual()
              .start(
                  () -> {
                    await().until(() -> waitingForALock() > 0);
                    try (Connection conn = dataSource.getConnection();
                        var st = conn.createStatement()) {
                      st.execute("SELECT pg_cancel_backend(" + pid + ")");
                    } catch (SQLException e) {
                      throw new IllegalStateException(e);
                    }
                  });

      assertThat(
              assertThrows(
                  CheckpointRowHeldException.class,
                  () -> fence.lockForBatch(waiter, name, 2L, null)))
          .hasMessageContaining("user request");

      canceller.join();
      waiter.rollback();
      holder.rollback();
    }
  }

  /** A driver or a pool may leave the message out; the row is held all the same. */
  @Test
  void aServerThatGivesNoReasonLeavesTheRowHeld() throws Exception {
    var silent = mock(Connection.class, RETURNS_DEEP_STUBS);
    when(silent.prepareStatement(anyString()).execute())
        .thenThrow(new SQLException((String) null, "57014"));

    assertThrows(
        CheckpointRowHeldException.class,
        () ->
            new PostgresCheckpointFence(CheckpointTable.values()[0])
                .lockForBatch(silent, freshName(), 2L, null));
  }

  /** The driver's ways to run a statement; {@code -1} asks for every result in binary. */
  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 1, 5})
  void theLockedRowIsReadUnderEveryPrepareThreshold(int prepareThreshold) throws Exception {
    var sessions = withLockTimeout("1min");
    sessions.setPrepareThreshold(prepareThreshold);
    for (CheckpointTable table : CheckpointTable.values()) {
      var fence = new PostgresCheckpointFence(table, SHORT);
      var name = freshName();
      try (Connection conn = sessions.getConnection()) {
        conn.setAutoCommit(false);
        for (long offset = 1; offset <= 7; offset++) { // past the default threshold of 5
          assertEquals(offset - 1, fence.lockForBatch(conn, name, 3L, GlobalOffset.of(offset)));
          assertEquals("1min", lockTimeout(conn));
          fence.saveLocked(conn, name, GlobalOffset.of(offset), 3L);
          conn.commit();
        }
        var stale =
            assertThrows(
                ProjectionCommitFencedException.class,
                () -> fence.lockForBatch(conn, name, 2L, null));
        assertSame(ProjectionCommitFencedException.Guard.EPOCH_FENCE, stale.guard());
        conn.rollback();
        try (Connection holder = begin()) {
          fence.lockForReplay(holder, name);
          assertThrows(
              CheckpointRowHeldException.class, () -> fence.lockForBatch(conn, name, 3L, null));
          conn.rollback();
          holder.rollback();
        }
      }
    }
  }

  /** The bound covers the wait for the row; the updater's own statements wait as they did. */
  @ParameterizedTest
  @CsvSource({"0", "150ms", "1min"})
  void theBatchThatHoldsTheRowRunsUnderTheLockTimeoutOfItsSession(String own) throws Exception {
    for (CheckpointTable table : CheckpointTable.values()) {
      var fence = new PostgresCheckpointFence(table, SHORT);
      try (Connection conn = withLockTimeout(own).getConnection()) {
        conn.setAutoCommit(false);
        fence.lockForBatch(conn, freshName(), 1L, null);
        assertEquals(own, lockTimeout(conn), "inside the batch");
        conn.commit();
        assertEquals(own, lockTimeout(conn), "after it");
        conn.rollback();
      }
    }
  }

  /** Two leaders in a row wait for a batch: whichever stamp lands first, the higher epoch stays. */
  @Test
  void stampsThatWaitTogetherLeaveTheHigherEpoch() throws Exception {
    var fence = new PostgresCheckpointFence(CheckpointTable.READ_MODEL);
    var name = freshName();
    var older = new AtomicReference<Throwable>();
    var newer = new AtomicReference<Throwable>();
    var threads = new ArrayList<Thread>();
    try (Connection holder = begin()) {
      fence.lockForBatch(holder, name, 1L, null);
      threads.add(stampInBackground(fence, name, 2L, older));
      threads.add(stampInBackground(fence, name, 3L, newer));
      Awaitility.await().atMost(Duration.ofSeconds(9)).until(() -> waitingForALock() == 2);
      holder.commit();
    }
    for (Thread thread : threads) {
      thread.join(30_000);
    }

    assertThat(newer.get()).isNull();
    if (older.get() != null) {
      assertThat(older.get()).isInstanceOf(ProjectionEpochRegressionException.class);
    }
    assertEquals(3L, fence.readEpoch(dataSource, name));
    try (Connection stale = begin()) {
      var fenced =
          assertThrows(
              ProjectionCommitFencedException.class,
              () -> fence.lockForBatch(stale, name, 2L, null));
      assertSame(ProjectionCommitFencedException.Guard.EPOCH_FENCE, fenced.guard());
      stale.rollback();
    }
  }

  private static Thread stampInBackground(
      PostgresCheckpointFence fence,
      ProjectionName name,
      long epoch,
      AtomicReference<Throwable> failure) {
    return Thread.ofPlatform()
        .start(
            () -> {
              try {
                fence.stampEpoch(dataSource, name, epoch);
              } catch (Throwable t) {
                failure.set(t);
              }
            });
  }

  private static int waitingForALock() throws SQLException {
    try (Connection conn = dataSource.getConnection();
        var st = conn.createStatement();
        var rs =
            st.executeQuery(
                "SELECT count(*) FROM pg_stat_activity"
                    + " WHERE datname = current_database() AND wait_event_type = 'Lock'")) {
      rs.next();
      return rs.getInt(1);
    }
  }

  private static PGSimpleDataSource withLockTimeout(String value) {
    return withOption("lock_timeout", value);
  }

  private static PGSimpleDataSource withOption(String setting, String value) {
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl());
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    // The statement timeout ends a wait that has no bound, so a regression fails, not hangs.
    ds.setOptions("-c statement_timeout=20s -c " + setting + "=" + value);
    return ds;
  }

  private static String lockTimeout(Connection conn) throws SQLException {
    try (var st = conn.createStatement();
        var rs = st.executeQuery("SHOW lock_timeout")) {
      rs.next();
      return rs.getString(1);
    }
  }
}
