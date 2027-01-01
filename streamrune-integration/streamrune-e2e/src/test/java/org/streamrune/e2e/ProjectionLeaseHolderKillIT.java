package org.streamrune.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.e2e.ProjectionLeaseHolderChildMain.Applied;
import org.streamrune.e2e.ProjectionLeaseHolderChildMain.CrashPoint;
import org.streamrune.e2e.ProjectionLeaseHolderChildMain.Journal;
import org.streamrune.e2e.ProjectionLeaseHolderChildMain.JournalProjection;
import org.streamrune.e2e.ProjectionLeaseHolderChildMain.RunnerPath;
import org.streamrune.postgres.JdbcProjectionRepository;
import org.streamrune.postgres.LeaseBasedLeadership;
import org.streamrune.postgres.PostgresReadModelCheckpoints;

/**
 * A process that holds a projection's lease is killed in the middle of a chunk and does not give
 * the lease back. A child JVM ({@link ProjectionLeaseHolderChildMain}) leads the projection and
 * stops at the crash point; a runner of the same kind stands by in this JVM. The child is killed
 * with {@link Process#destroyForcibly()}, and the standby takes over.
 *
 * <p>Twelve events in chunks of four. The child commits events 0 to 3 and is killed in the chunk of
 * 4 to 7. Events 8 and 9 are appended while it is stuck there, 10 and 11 after the takeover.
 *
 * <table>
 * <caption>The crash points</caption>
 * <tr><th>crash point</th><th>state left</th><th>the survivor begins with</th></tr>
 * <tr><td>BEFORE_COMMIT: the chunk is written, its transaction open</td><td>events 0 to 3</td>
 * <td>event 4</td></tr>
 * <tr><td>AFTER_COMMIT: the chunk is committed, the runner does not know yet</td><td>events 0 to
 * 7</td><td>event 8</td></tr>
 * </table>
 *
 * <p><b>Time.</b> Triggers write every change of the lease row and of the checkpoint row to a log,
 * with the database's {@code now()}, the clock the lease is decided on. The lower bound has no
 * margin: the takeover comes after the expiry of a lease that was last renewed for its full length.
 * The upper bound is the interval at which the standby asks (100 ms continuous, 1 s scheduled) plus
 * {@link #MARGIN} for a loaded machine. The child renews every third of {@link #LEASE}, so it may
 * be held up for two seconds before it loses the lease while alive, which fails the test.
 */
@Timeout(180)
class ProjectionLeaseHolderKillIT extends E2ETestBase {

  /** The child's lease. */
  private static final Duration LEASE = Duration.ofSeconds(3);

  /** The survivor's lease, long enough that it is not lost during the test. */
  private static final Duration SURVIVOR_LEASE = Duration.ofSeconds(30);

  /** What the takeover may take beyond the interval at which the standby asks. */
  private static final Duration MARGIN = Duration.ofSeconds(5);

  /** A bound on waits whose length is not asserted: a JVM start, a drain. */
  private static final Duration PATIENCE = Duration.ofSeconds(60);

  /** The exit status of a process ended by SIGKILL. */
  private static final int KILLED = 128 + 9;

  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("lease"), AggregateId.of("lease-stream"));

  @BeforeEach
  void logLeaseAndCheckpointChanges() throws SQLException {
    execute(
        """
        DROP SCHEMA IF EXISTS change_log CASCADE;
        CREATE SCHEMA change_log;
        CREATE TABLE change_log.leases (
          id BIGSERIAL PRIMARY KEY, at TIMESTAMPTZ, holder TEXT, epoch BIGINT,
          lease_until TIMESTAMPTZ, previous_until TIMESTAMPTZ);
        CREATE TABLE change_log.checkpoints (
          id BIGSERIAL PRIMARY KEY, epoch BIGINT, last_offset BIGINT);
        CREATE FUNCTION change_log.log_lease() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          INSERT INTO change_log.leases (at, holder, epoch, lease_until, previous_until)
          VALUES (now(), NEW.holder_id, NEW.epoch, NEW.lease_until, OLD.lease_until);
          RETURN NULL;
        END $$;
        CREATE FUNCTION change_log.log_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          INSERT INTO change_log.checkpoints (epoch, last_offset)
          VALUES (NEW.epoch, NEW.last_offset);
          RETURN NULL;
        END $$;
        CREATE TRIGGER log_lease AFTER INSERT OR UPDATE ON subscription_leases
          FOR EACH ROW EXECUTE FUNCTION change_log.log_lease();
        CREATE TRIGGER log_checkpoint AFTER INSERT OR UPDATE ON readmodel_checkpoint
          FOR EACH ROW EXECUTE FUNCTION change_log.log_checkpoint();
        """);
  }

  @AfterEach
  void dropTheLog() throws SQLException {
    execute("DROP SCHEMA IF EXISTS change_log CASCADE");
  }

  @ParameterizedTest(name = "{0} / {1}")
  @CsvSource({
    "CATCH_UP, BEFORE_COMMIT",
    "CATCH_UP, AFTER_COMMIT",
    "LIVE, BEFORE_COMMIT",
    "LIVE, AFTER_COMMIT",
    "SCHEDULED, BEFORE_COMMIT",
    "SCHEDULED, AFTER_COMMIT"
  })
  void holderIsKilledInAChunk_standbyTakesOverAtTheExpiryAndAppliesEveryEventOnce(
      RunnerPath path, CrashPoint crashPoint) throws Exception {
    var name =
        ProjectionName.of(
            "lease_" + path.name().toLowerCase(Locale.ROOT) + "_" + crashPoint.ordinal());
    var store = eventStore(dataSource);
    var repository = new JdbcProjectionRepository(dataSource);
    var checkpoints = new PostgresReadModelCheckpoints(dataSource);
    var offsets = new ArrayList<Long>();
    append(offsets, path == RunnerPath.LIVE ? 4 : 8);
    int committedByChild = crashPoint == CrashPoint.BEFORE_COMMIT ? 4 : 8;

    var log = Files.createDirectories(Path.of("build", "tmp", "lease-holder-kill-it"));
    var output = log.resolve(name.value() + ".log");
    Process child = startChild(path, crashPoint, name, output);
    try (var lease = new LeaseBasedLeadership(dataSource, SURVIVOR_LEASE)) {
      if (path == RunnerPath.LIVE) {
        awaitLine(child, output, ProjectionLeaseHolderChildMain.LIVE);
        append(offsets, 4);
      }
      String stuck = awaitLine(child, output, ProjectionLeaseHolderChildMain.STUCK);
      assertThat(stuck)
          .as("the state of the child's runner in the chunk")
          .isEqualTo(
              ProjectionLeaseHolderChildMain.STUCK
                  + " "
                  + switch (path) {
                    case CATCH_UP -> "CATCHING_UP";
                    case LIVE -> "LIVE";
                    case SCHEDULED -> "RUNNING";
                  });
      assertThat(checkpointRowIsLocked(name))
          .as("the chunk's transaction is open")
          .isEqualTo(crashPoint == CrashPoint.BEFORE_COMMIT);
      append(offsets, 2);

      var standby = new CountingLeadership(lease);
      var survivor = new JournalProjection(name, "survivor", _ -> {}, _ -> {});
      try (var running =
          ProjectionLeaseHolderChildMain.start(path, dataSource, survivor, standby)) {
        // The holder is slow, not dead: it renews, and the standby is refused.
        int renewed = leaseChanges().size();
        await()
            .atMost(PATIENCE)
            .failFast(
                () ->
                    assertThat(leaseChanges())
                        .as("the lease stays with the process that renews it")
                        .extracting(LeaseChange::holder)
                        .containsOnly(leaseChanges().getFirst().holder()))
            .until(() -> standby.refused.get() > 0 && leaseChanges().size() > renewed);

        Instant killedAt = databaseTime();
        child.destroyForcibly();
        assertThat(child.waitFor(Duration.ofSeconds(30))).as("the child is dead").isTrue();
        assertThat(child.exitValue()).as("the child was killed").isEqualTo(KILLED);
        assertThat(journal(repository, name))
            .as("the read model the dead process left")
            .isEqualTo(applied(offsets, committedByChild, committedByChild));
        assertThat(checkpoints.getLastOffset(name))
            .as("the checkpoint the dead process left")
            .isEqualTo(GlobalOffset.of(offsets.get(committedByChild - 1)));

        awaitCheckpoint(checkpoints, name, offsets.getLast());
        assertTakeoverAtTheExpiry(path, killedAt);

        if (path != RunnerPath.SCHEDULED) {
          await().atMost(PATIENCE).until(() -> "LIVE".equals(running.state().get()));
        }
        append(offsets, 2);
        awaitCheckpoint(checkpoints, name, offsets.getLast());
        assertThat(running.lastError().get()).as("the survivor's last error").isNull();
      }

      assertThat(journal(repository, name))
          .as("every event once, in order")
          .isEqualTo(applied(offsets, committedByChild, 12));
      assertThat(checkpoints.getLastOffset(name)).isEqualTo(GlobalOffset.of(offsets.getLast()));
      assertCheckpointHistory(offsets, committedByChild);
      assertDeadEpochIsRefused(repository, checkpoints, name, offsets);
    } finally {
      child.destroyForcibly();
      child.waitFor(Duration.ofSeconds(30));
    }
  }

  /** The lease ran out, was not given back, and passed on at the next epoch. */
  private static void assertTakeoverAtTheExpiry(RunnerPath path, Instant killedAt)
      throws SQLException {
    List<LeaseChange> changes = leaseChanges();
    String child = changes.getFirst().holder();
    int index = 0;
    while (index < changes.size() && changes.get(index).holder().equals(child)) {
      index++;
    }
    assertThat(index).as("another holder took the lease: %s", changes).isLessThan(changes.size());
    LeaseChange last = changes.get(index - 1);
    LeaseChange takeover = changes.get(index);

    assertThat(changes.subList(0, index))
        .as("the child held the lease from the start and renewed it for its full length each time")
        .allSatisfy(
            change -> {
              assertThat(change.epoch()).isEqualTo(1);
              // A renew counts from the time it has the row, the log from its transaction's start.
              assertThat(change.until())
                  .isBetween(change.at().plus(LEASE), change.at().plus(LEASE).plus(MARGIN));
            });
    assertThat(takeover.epoch()).as("the epoch of the survivor").isEqualTo(2);
    assertThat(takeover.previousUntil()).isEqualTo(last.until());

    assertThat(takeover.at())
        .as("the survivor took the lease after the child died and after its lease expired")
        .isAfter(killedAt)
        .isAfter(last.until());
    Duration interval =
        path == RunnerPath.SCHEDULED
            ? ProjectionLeaseHolderChildMain.CRON_PERIOD
            : ProjectionLeaseHolderChildMain.POLL;
    assertThat(Duration.between(last.until(), takeover.at()))
        .as("from the expiry to the takeover")
        .isLessThan(interval.plus(MARGIN));
  }

  /** The survivor stamps its epoch at the position it found, then advances chunk by chunk. */
  private static void assertCheckpointHistory(List<Long> offsets, int committedByChild)
      throws SQLException {
    List<CheckpointChange> survivor =
        IntStream.of(4, 8, 10, 12)
            .filter(events -> events >= committedByChild)
            .mapToObj(events -> new CheckpointChange(2, offsets.get(events - 1)))
            .toList();

    List<CheckpointChange> changes = checkpointChanges();
    int first = changes.indexOf(survivor.getFirst());
    assertThat(first).as("the survivor's stamp in %s", changes).isPositive();
    assertThat(changes.subList(first, changes.size()))
        .as("the checkpoint from the takeover on")
        .isEqualTo(survivor);
    assertThat(changes.subList(0, first))
        .as("the checkpoint before the takeover")
        .allSatisfy(change -> assertThat(change.epoch()).isLessThan(2))
        .last()
        .isEqualTo(new CheckpointChange(1, offsets.get(committedByChild - 1)));
  }

  /**
   * The next event is offered under the dead process's epoch and refused, then under the survivor's
   * and taken: only the epoch stands in the way.
   */
  private static void assertDeadEpochIsRefused(
      JdbcProjectionRepository repository,
      PostgresReadModelCheckpoints checkpoints,
      ProjectionName name,
      List<Long> offsets) {
    long top = offsets.getLast();
    append(offsets, 1);
    var next = eventStore(dataSource).readGlobalStream(GlobalOffset.of(top), 10);
    assertThat(next).hasSize(1);
    var projection = new JournalProjection(name, "dead", _ -> {}, _ -> {});
    var before = journal(repository, name);

    var refused =
        catchThrowableOfType(
            ProjectionCommitFencedException.class,
            () ->
                repository.executeAtomically(
                    name,
                    next,
                    next.getLast().globalOffset(),
                    1,
                    tx -> projection.process(next, tx),
                    checkpoints));
    assertThat(refused).as("a commit under the dead process's epoch").isNotNull();
    assertThat(refused.guard()).isEqualTo(ProjectionCommitFencedException.Guard.EPOCH_FENCE);
    assertThat(journal(repository, name)).as("nothing written").isEqualTo(before);
    assertThat(checkpoints.getLastOffset(name)).isEqualTo(GlobalOffset.of(top));

    repository.executeAtomically(
        name,
        next,
        next.getLast().globalOffset(),
        2,
        tx -> projection.process(next, tx),
        checkpoints);
    assertThat(checkpoints.getLastOffset(name)).isEqualTo(next.getLast().globalOffset());
  }

  // ---- the child ----------------------------------------------------------------------------

  private static Process startChild(
      RunnerPath path, CrashPoint crashPoint, ProjectionName name, Path output) throws IOException {
    // Its standard input is a pipe that this JVM never writes to: the child ends when it closes.
    return new ProcessBuilder(
            ProcessHandle.current().info().command().orElseThrow(),
            "-cp",
            System.getProperty("java.class.path"),
            ProjectionLeaseHolderChildMain.class.getName(),
            POSTGRES.getJdbcUrl(),
            POSTGRES.getUsername(),
            POSTGRES.getPassword(),
            path.name(),
            crashPoint.name(),
            name.value(),
            Long.toString(LEASE.toMillis()))
        .redirectErrorStream(true)
        .redirectOutput(output.toFile())
        .start();
  }

  /** Waits for a whole line of the child that begins with {@code marker}. */
  private static String awaitLine(Process child, Path output, String marker) {
    return await()
        .atMost(PATIENCE)
        .failFast(
            () ->
                assertThat(child.isAlive())
                    .as("the child is alive; its output:%n%s", Files.readString(output))
                    .isTrue())
        .until(() -> line(Files.readString(output), marker), Optional::isPresent)
        .orElseThrow();
  }

  private static Optional<String> line(String output, String marker) {
    return output
        .substring(0, output.lastIndexOf('\n') + 1)
        .lines()
        .filter(line -> line.startsWith(marker))
        .findFirst();
  }

  // ---- events and read model ----------------------------------------------------------------

  /** Appends the next {@code count} events in one append and adds their offsets. */
  private static void append(List<Long> offsets, int count) {
    int start = offsets.size();
    appendCountEvents(eventStore(dataSource), STREAM, start, start, count)
        .forEach(offset -> offsets.add(offset.value()));
  }

  private static void awaitCheckpoint(
      PostgresReadModelCheckpoints checkpoints, ProjectionName name, long offset) {
    await()
        .atMost(PATIENCE)
        .untilAsserted(
            () -> assertThat(checkpoints.getLastOffset(name)).isEqualTo(GlobalOffset.of(offset)));
  }

  private static List<Applied> journal(JdbcProjectionRepository repository, ProjectionName name) {
    return repository
        .findById(name, ProjectionLeaseHolderChildMain.ROW, Journal.class)
        .map(Journal::applied)
        .orElse(List.of());
  }

  /** The first {@code count} events, once each and in order, the first of them by the child. */
  private static List<Applied> applied(List<Long> offsets, int byChild, int count) {
    return IntStream.range(0, count)
        .mapToObj(n -> new Applied(offsets.get(n), n, n < byChild ? "child" : "survivor"))
        .toList();
  }

  // ---- the database -------------------------------------------------------------------------

  private record LeaseChange(
      Instant at, String holder, long epoch, Instant until, Instant previousUntil) {}

  private record CheckpointChange(long epoch, long offset) {}

  private static List<LeaseChange> leaseChanges() throws SQLException {
    var changes = new ArrayList<LeaseChange>();
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs =
            stmt.executeQuery(
                "SELECT at, holder, epoch, lease_until, previous_until"
                    + " FROM change_log.leases ORDER BY id")) {
      while (rs.next()) {
        var previous = rs.getObject(5, OffsetDateTime.class);
        changes.add(
            new LeaseChange(
                rs.getObject(1, OffsetDateTime.class).toInstant(),
                rs.getString(2),
                rs.getLong(3),
                rs.getObject(4, OffsetDateTime.class).toInstant(),
                previous == null ? null : previous.toInstant()));
      }
    }
    return changes;
  }

  private static List<CheckpointChange> checkpointChanges() throws SQLException {
    var changes = new ArrayList<CheckpointChange>();
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs =
            stmt.executeQuery(
                "SELECT epoch, last_offset FROM change_log.checkpoints ORDER BY id")) {
      while (rs.next()) {
        changes.add(new CheckpointChange(rs.getLong(1), rs.getLong(2)));
      }
    }
    return changes;
  }

  private static boolean checkpointRowIsLocked(ProjectionName name) throws SQLException {
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT 1 FROM readmodel_checkpoint WHERE projection_name = ?"
                    + " FOR UPDATE NOWAIT")) {
      ps.setString(1, name.value());
      try (var rs = ps.executeQuery()) {
        assertThat(rs.next()).as("the checkpoint row exists").isTrue();
        return false;
      }
    } catch (SQLException e) {
      if ("55P03".equals(e.getSQLState())) { // lock_not_available
        return true;
      }
      throw e;
    }
  }

  private static Instant databaseTime() throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs = stmt.executeQuery("SELECT clock_timestamp()")) {
      rs.next();
      return rs.getObject(1, OffsetDateTime.class).toInstant();
    }
  }

  private static void execute(String sql) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(sql);
    }
  }

  /** Counts how often the lease was refused. */
  private static final class CountingLeadership implements SubscriptionLeadership {

    private final SubscriptionLeadership delegate;
    private final AtomicInteger refused = new AtomicInteger();

    private CountingLeadership(SubscriptionLeadership delegate) {
      this.delegate = delegate;
    }

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      Optional<Lease> lease = delegate.tryAcquire(consumerName);
      if (lease.isEmpty()) {
        refused.incrementAndGet();
      }
      return lease;
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return delegate.current(consumerName);
    }

    @Override
    public boolean heldByAnother(SubscriptionName consumerName) {
      return delegate.heldByAnother(consumerName);
    }

    @Override
    public void resign(SubscriptionName consumerName) {
      delegate.resign(consumerName);
    }

    @Override
    public void close() {
      delegate.close();
    }
  }
}
