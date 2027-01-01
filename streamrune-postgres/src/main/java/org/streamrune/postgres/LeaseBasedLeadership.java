package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;

/**
 * PostgreSQL {@link SubscriptionLeadership} backed by a persisted, <b>DB-clocked</b> lease with a
 * monotonic fencing {@code epoch}. Every operation is a single atomic statement over the {@code
 * subscription_leases} table (event-store baseline), so leadership is correct under any connection
 * pooling — including PgBouncer transaction mode, where a session-scoped {@code pg_advisory_lock}
 * would be unsafe. No connection is held across calls, except by an acquire that an interrupt of
 * its caller has left in the database (below).
 *
 * <h2>Acquire</h2>
 *
 * A single upsert decides leadership using the database clock, never the JVM clock:
 *
 * <pre>{@code
 * INSERT ... VALUES (name, holderId, 1, now() + ttl)
 * ON CONFLICT (consumer_name) DO UPDATE
 *   SET holder_id = EXCLUDED.holder_id, epoch = subscription_leases.epoch + 1, lease_until = EXCLUDED.lease_until
 *   WHERE subscription_leases.lease_until < now()
 * RETURNING epoch
 * }</pre>
 *
 * A fresh insert yields epoch {@code 1}; taking over an <em>expired</em> lease bumps the epoch by
 * one (the fencing token); a live lease held by another replica matches no row (the {@code WHERE}
 * guard is false) and returns nothing. On no row we might already hold a <em>live</em> lease
 * ourselves (a re-acquire), so we confirm with a {@code RENEW}; if that also returns nothing the
 * lease is gone and we drop it — fail-closed standby.
 *
 * <h2>Renew heartbeat</h2>
 *
 * A virtual thread renews every held lease on an interval of {@code ttl/3} (min 1ms). {@code
 * current(name)} is a purely local read of the held map — no DB probe — because the heartbeat
 * maintains its truth: a lease stolen by a newer leader makes the renew's {@code WHERE holder_id =
 * ? AND epoch = ?} match no row, so the name is dropped and {@code current} reports standby. The
 * brief stale-current window (between a steal and the next heartbeat) is covered downstream by the
 * epoch write-fence in {@code executeAtomically}.
 *
 * <p><b>Heartbeat resilience.</b> The heartbeat is a process-lifetime singleton: if it died, every
 * held lease would expire unrenewed and the replica would silently flap
 * leader→standby→re-acquire(epoch+1) at TTL cadence forever. A per-cycle failure of any kind —
 * including unchecked throwables from a wrapped or torn-down {@code DataSource} — is therefore
 * logged and retried next cycle. An unrecoverable {@link Error} is not retryable: the heartbeat
 * stops terminally but stands down loudly first — the instance closes ({@code tryAcquire} refuses
 * from then on), {@code held} is cleared so {@code current} reports standby immediately, and each
 * lease is best-effort expired so standbys take over promptly.
 *
 * <p><b>Renew-failure fail-closed.</b> A renew that observably fails (matches no row) prunes the
 * name immediately. But a renew that cannot reach the database at all — a partial partition where
 * this replica loses PostgreSQL while a peer keeps it — throws before it can observe the steal, so
 * the held entry would otherwise be retained for the entire outage while a standby takes over:
 * {@code current} would stay fail-<em>open</em> indefinitely. To bound this, each held name tracks
 * when its last <em>successful</em> renew happened (seeded at acquire). Once more than one lease
 * TTL has elapsed since then, the DB lease has certainly expired and a standby may have taken over,
 * so {@code current} returns empty (fail-closed) and the heartbeat drops the name — restoring the
 * documented invariant that {@code current} is stale for at most one heartbeat interval past lease
 * expiry. The time counts from the moment the acquire or renew was sent, not from its answer: the
 * database counts the TTL from when it runs the statement, which is later, so the lease is never
 * held here for longer than there. The elapsed time is measured on the JVM's monotonic clock
 * ({@link System#nanoTime()}), not the wall clock: a step of the system clock (an NTP correction
 * after a suspend or a live migration) neither delays the verdict nor brings it forward. Time the
 * host spends suspended is not counted either, so after a resume the verdict comes one TTL after
 * the resume unless the heartbeat's renew prunes the lease first.
 *
 * <h2>A late answer</h2>
 *
 * The answer to an acquire or a renew can be under way for longer than the lease lives, and another
 * holder, or a later acquire of this instance, can have the lease by then. {@link #hold} therefore
 * takes an answer only while its time runs, never in place of a newer epoch, and not when a {@code
 * resign} of the name has begun since the acquire did. A lease it does not take is ended in the
 * database by its own epoch, which touches no later one.
 *
 * <p>A {@code resign} ends whatever this instance holds under the name, a lease whose answer was
 * lost included. So a {@code tryAcquire} that comes while one is at work is skipped, and nothing is
 * taken that the resign would end.
 *
 * <h2>Resign EXPIRES, never DELETEs</h2>
 *
 * {@code resign} sets {@code lease_until = now()} for our own holder id rather than deleting the
 * row. Deleting would reset the next acquire to epoch {@code 1}, which could fall <em>below</em> an
 * epoch already stamped into {@code subscription_checkpoint} and wrongly fence out a legitimate new
 * leader. Keeping the row preserves epoch monotonicity across resign → reacquire.
 *
 * <p><b>Resign/renew race.</b> The shared heartbeat may hold an in-flight renew for a name captured
 * just before {@code resign} removed it. {@code RENEW_SQL} therefore requires {@code lease_until >
 * clock_timestamp()}: a renew can extend only a still-live lease, so a renew that races (or
 * follows) a resign matches no row and cannot resurrect the just-expired lease. The comparison uses
 * the time the row is checked, not the statement's start time ({@code now()}): a renew that started
 * before the resign but reached the row after the resign's EXPIRE took the row lock re-checks the
 * expired row once the EXPIRE commits, and its own older {@code now()} would still be before the
 * expiry. Without this the DB would show a live lease held by a resigned replica until the
 * resurrected lease's TTL, leaving the projection leaderless despite a clean stop.
 *
 * <h2>An interrupted acquire leaves no lease</h2>
 *
 * A stop interrupts the thread that acquires and resigns the lease next. On a virtual thread the
 * interrupt closes the socket, and the server may run the statement that was sent on it after the
 * resign: the lease would then be live with nobody to lead under it. So a virtual caller has the
 * statement sent by a thread that nobody interrupts ({@link AcquireInFlight}). An interrupt ends
 * the caller's wait, not the statement, and the sending thread ends a lease granted after that, by
 * the epoch it was granted with: a lease another holder has taken since, or a later one of this
 * instance, is not touched. An interrupt of a platform thread does not reach its socket; it runs
 * the statement itself.
 *
 * <p>{@code resign} waits for the end of such an acquire, at most {@link #ACQUIRE_END_WAIT} from
 * its own start, and only when its own statement has succeeded: on a database that does not answer
 * it adds nothing to that statement's time. The acquire keeps its connection until it ends, so on a
 * pool with no other connection free the resign waits for one, up to the pool's own timeout, and
 * then leaves the lease to the acquire or to its TTL. An acquire that outlasts this wait gives its
 * lease back as well. If its connection or the process ends first, the lease ends at its TTL,
 * because the heartbeat renews only what is held.
 *
 * <h2>Failure handling</h2>
 *
 * A {@link SQLException} <em>or unchecked {@link RuntimeException}</em> on acquire (a
 * wrapped/routing/lazy DataSource throwing {@code IllegalStateException} is the same transient
 * class the heartbeat tolerates) is logged at WARN and returns empty for that call — a leadership
 * blip must degrade a runner to a skipped tick, never crash its loop; the runners call {@code
 * tryAcquire} bare on their tick paths, so a throw here is a runner death. It does <b>not</b> drop
 * a lease this instance already holds: the DB row is typically still live under this holder, and
 * discarding the entry would stop our own renewals while no other replica can acquire the live
 * lease — stranding the name leaderless until {@code lease_until}. The held map is not the safety
 * arbiter; {@code RENEW_SQL}'s {@code holder_id AND epoch AND lease_until > clock_timestamp()}
 * guard and the staleness bound are: a genuinely lost lease is pruned by the next renew, and a
 * persistent outage fail-closes {@code current()} after one TTL. An {@link Error} is never
 * swallowed: it propagates to the calling runner's own loud-termination discipline (see the note in
 * {@code tryAcquire}). {@code resign} is genuinely no-throw for SQL and unchecked failures alike —
 * the runner {@code finally} blocks that call it must always complete their shutdown bookkeeping;
 * when the expire write cannot reach the database the lease simply expires at TTL. {@link #close()}
 * is idempotent, interrupts the heartbeat, and resigns every held name.
 */
public final class LeaseBasedLeadership implements SubscriptionLeadership {

  private static final Logger LOG = LoggerFactory.getLogger(LeaseBasedLeadership.class);

  private static final String ACQUIRE_SQL =
      """
      INSERT INTO subscription_leases (consumer_name, holder_id, epoch, lease_until)
      VALUES (?, ?, 1, now() + (? * interval '1 millisecond'))
      ON CONFLICT (consumer_name) DO UPDATE
        SET holder_id = EXCLUDED.holder_id,
            epoch = subscription_leases.epoch + 1,
            lease_until = EXCLUDED.lease_until
        WHERE subscription_leases.lease_until < now()
      RETURNING epoch
      """;

  // clock_timestamp(): now() is the start of the renew, which may then wait for the row while a
  // later
  // renew of the same lease passes it, and would take time from the lease.
  private static final String RENEW_SQL =
      """
      UPDATE subscription_leases
         SET lease_until = clock_timestamp() + (? * interval '1 millisecond')
       WHERE consumer_name = ? AND holder_id = ? AND epoch = ? AND lease_until > clock_timestamp()
      RETURNING epoch
      """;

  private static final String EXPIRE_SQL =
      """
      UPDATE subscription_leases
         SET lease_until = now()
       WHERE consumer_name = ? AND holder_id = ?
      """;

  private static final String EXPIRE_EPOCH_SQL =
      """
      UPDATE subscription_leases
         SET lease_until = now()
       WHERE consumer_name = ? AND holder_id = ? AND epoch = ?
      """;

  private static final String HELD_BY_ANOTHER_SQL =
      """
      SELECT 1 FROM subscription_leases
       WHERE consumer_name = ? AND holder_id <> ? AND lease_until > clock_timestamp()
      """;

  /** How long a resign waits, from its start, for an acquire that is still in the database. */
  static final Duration ACQUIRE_END_WAIT = Duration.ofSeconds(1);

  /** The name of the thread that sends a virtual caller's acquire. */
  static final String ACQUIRE_THREAD_NAME = "streamrune-lease-acquire";

  private final DataSource dataSource;
  private final long ttlMillis;
  private final long ttlNanos;
  private final LongSupplier nanoTime;
  private final String holderId = UUID.randomUUID().toString();
  private final ConcurrentHashMap<SubscriptionName, HeldLease> held = new ConcurrentHashMap<>();
  private final Set<AcquireInFlight> acquiresInFlight = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<SubscriptionName, Resigns> resigns = new ConcurrentHashMap<>();
  // Counted up, and down by an answer, inside held.compute… of the name: whoever finds no entry and
  // no renew in flight there knows that none can follow.
  private final ConcurrentHashMap<HeldEpoch, Integer> renewalsInFlight = new ConcurrentHashMap<>();
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final Thread heartbeat;

  /**
   * A locally-held lease: its fencing {@code epoch} plus the monotonic-clock reading ({@code
   * nanoTime}) at which the last renew that observably succeeded was sent (seeded at acquire). The
   * reading drives the fail-closed check — see {@link #isStale(HeldLease)}.
   */
  private record HeldLease(long epoch, long lastSuccessfulRenewNanos) {}

  /** One lease: its name and epoch. Every renew of it has both in common. */
  private record HeldEpoch(SubscriptionName consumerName, long epoch) {}

  /**
   * One renew of a lease held here.
   *
   * @param askedNanos the reading of the monotonic clock before it was sent
   * @param before the resigns of the name when the lease was asked for
   */
  private record Renewal(HeldEpoch of, long askedNanos, Resigns before) {
    HeldLease granted() {
      return new HeldLease(of.epoch(), askedNanos);
    }
  }

  /** How many resigns of a name have begun, and how many of them are still in the database. */
  private record Resigns(long begun, int running) {
    private static final Resigns NONE = new Resigns(0, 0);
  }

  /**
   * @param dataSource pooled data source used for every (stateless, single-statement) operation
   * @param leaseTtl how long a granted lease stays live before it may be taken over; the renew
   *     heartbeat runs at {@code leaseTtl/3}. Must be at least one millisecond — see the Note on
   *     the delegated constructor.
   * @throws IllegalArgumentException if {@code dataSource} is null, or {@code leaseTtl} is not a
   *     strictly positive duration of at least one millisecond
   */
  public LeaseBasedLeadership(DataSource dataSource, Duration leaseTtl) {
    this(dataSource, leaseTtl, System::nanoTime);
  }

  /**
   * Test seam: same as {@link #LeaseBasedLeadership(DataSource, Duration)} but with an injectable
   * monotonic clock (a {@link System#nanoTime()} stand-in) so the last-successful-renew staleness
   * window can be driven deterministically.
   *
   * <p>The same truncation class as the sub-millisecond lock timeout in {@code PgAdvisoryLocker},
   * one module over. {@code PT0.0005S} is strictly positive, so the check below passed it, and
   * {@code toMillis()} then made {@code ttlMillis = 0}: every lease written was already expired at
   * the instant it was written, so the {@code lease_until < now()} takeover guard fired for every
   * replica on every poll and leadership churned continuously. Epoch fencing bounds that to churn
   * rather than corruption, which is why it is a minor rather than a repeat of that bug — but the
   * millisecond floor is the same rule, so it is stated the same way rather than silently rounded
   * up to something the operator did not write.
   */
  LeaseBasedLeadership(DataSource dataSource, Duration leaseTtl, LongSupplier nanoTime) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource must not be null");
    }
    if (leaseTtl == null || leaseTtl.isZero() || leaseTtl.isNegative()) {
      throw new IllegalArgumentException("leaseTtl must be a positive duration");
    }
    if (leaseTtl.toMillis() < 1L) {
      throw new IllegalArgumentException(
          "leaseTtl must be at least 1ms — a shorter duration truncates to 0 and writes a lease"
              + " that is already expired, so every replica takes over on every poll; got: "
              + leaseTtl);
    }
    this.dataSource = dataSource;
    this.ttlMillis = leaseTtl.toMillis();
    this.ttlNanos = TimeUnit.MILLISECONDS.toNanos(ttlMillis);
    this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime must not be null");
    long intervalMillis = Math.max(1L, ttlMillis / 3);
    this.heartbeat =
        Thread.ofVirtual()
            .name("streamrune-lease-heartbeat-" + holderId)
            .start(() -> renewLoop(intervalMillis));
  }

  @Override
  public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
    if (closed.get()) {
      return Optional.empty();
    }
    if (Thread.currentThread().isInterrupted()) {
      // The caller is being stopped (a subscription's pause or close interrupts its poll thread).
      // The JDBC driver is not left to notice: it sees an interrupt only where its socket I/O
      // parks, and only on a virtual thread, so an acquire that never parks completes and hands a
      // stopping caller a lease it will not use. The interrupt stays set for the caller.
      LOG.debug(
          "tryAcquire('{}') by an interrupted calling thread; skipping this tick", consumerName);
      return Optional.empty();
    }
    Resigns before = resignsOf(consumerName);
    if (before.running() > 0) {
      LOG.debug("tryAcquire('{}') beside a resign of it; skipping this tick", consumerName);
      return Optional.empty();
    }
    try (var acquire = new AcquireInFlight(dataSource.getConnection(), consumerName, before)) {
      return acquire.run();
    } catch (SQLException | RuntimeException e) {
      // Fail THIS CALL closed (empty — the caller skips its tick), but do NOT drop a
      // lease we already hold. Runners call tryAcquire on every tick while healthy leader; on a
      // transient blip (pool-exhaustion timeout, connection drop) the held lease's DB row is
      // typically still LIVE under our holder_id and still being renewed by the heartbeat.
      // Dropping the local entry would stop our renewals for the name while NO other replica can
      // acquire the live lease — a guaranteed leaderless window of up to one full TTL (a whole
      // cron period for scheduled projections), ended by a needless epoch bump. Keeping it is
      // safe because this map is not the safety arbiter — RENEW_SQL is (holder_id AND epoch AND
      // lease_until > clock_timestamp()): if this acquire actually executed server-side or
      // another replica took over during the outage, the next renew matches no row and prunes the
      // entry, and the staleness bound fail-closes current() if the outage outlasts one
      // TTL.
      //
      // RuntimeException gets the SAME degradation, not just SQLException. The failure
      // class the heartbeat already documents as expected and retryable — a
      // wrapped/routing/lazy DataSource throwing IllegalStateException from getConnection() —
      // would escape here into the runners, which call tryAcquire BARE on their tick paths:
      // ContinuousProjectionRunner would die terminally (state=ERROR via its catch(Throwable)) and
      // ScheduledProjectionRunner's loop thread silently as STOPPED — a transient blip would become
      // a permanent, per-replica, restart-requiring outage. An Error is deliberately NOT caught:
      // swallowing an OOME/StackOverflowError as "standby" would mask a fatal JVM condition, and
      // the runners' own Error discipline terminates loudly with
      // terminal-DOWN health. standDownTerminally stays heartbeat-only — a caller-thread Error
      // does not prove the heartbeat singleton is broken, and closing the shared instance here
      // would strand every other runner on this replica.
      if (Thread.currentThread().isInterrupted()) {
        // The caller is being stopped (a subscription's pause or close interrupts its poll
        // thread), and the interrupt ended its wait for a connection: an ordinary stop, not a
        // failure to report.
        LOG.debug(
            "tryAcquire('{}') ended by an interrupt of the calling thread; skipping this tick",
            consumerName);
        return Optional.empty();
      }
      LOG.warn("tryAcquire('{}') failed; skipping this tick", consumerName, e);
      return Optional.empty();
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>Reads the lease row on the database clock: a row for the name whose holder is not this
   * instance and whose {@code lease_until} has not passed.
   *
   * @throws EventStoreException if the row cannot be read
   */
  @Override
  public boolean heldByAnother(SubscriptionName consumerName) {
    if (consumerName == null) {
      throw new IllegalArgumentException("consumerName must not be null");
    }
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps = conn.prepareStatement(HELD_BY_ANOTHER_SQL)) {
      ps.setString(1, consumerName.value());
      ps.setString(2, holderId);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next();
      }
    } catch (SQLException e) {
      throw new EventStoreException(
          "Failed to read whether another holder holds the lease " + consumerName.value(), e);
    }
  }

  @Override
  public Optional<Lease> current(SubscriptionName consumerName) {
    HeldLease lease = held.get(consumerName);
    if (lease == null) {
      return Optional.empty();
    }
    // Fail closed if no renew has succeeded within the last TTL. The renew heartbeat
    // cannot prune a lease whose renews throw (DB unreachable), so without this bound current()
    // would keep reporting leadership for the whole outage even after a standby has taken over.
    if (isStale(lease)) {
      return Optional.empty();
    }
    return Optional.of(new Lease(lease.epoch()));
  }

  @Override
  public void resign(SubscriptionName consumerName) {
    long start = System.nanoTime();
    // Before the entry goes: an acquire that answers from here on finds the resign.
    resigns.merge(
        consumerName,
        new Resigns(1, 1),
        (was, _) -> new Resigns(was.begun() + 1, was.running() + 1));
    held.remove(consumerName);
    try (Connection conn = dataSource.getConnection()) {
      expire(conn, consumerName);
    } catch (SQLException | RuntimeException e) {
      // Genuinely no-throw for SQL AND unchecked failures. The runner finally blocks
      // (ContinuousProjectionRunner.run, ScheduledProjectionRunner.runLoop) and close() paths
      // (DeadLetterRetryRunner, SagaCompensationRetrySweeper, our own close()) call resign relying
      // on the documented "no-throw, safe on a dead connection" contract — and a wrapped/routing
      // DataSource throwing IllegalStateException is MOST likely at exactly the moment a runner is
      // dying from that same broken DataSource. A throw here truncated those finallys: terminal-
      // DOWN health marking skipped (health UP over a frozen read model), the run-completion latch
      // never counted (close() hung its full join timeout), restart guards never reset. The local
      // held entry is already removed above (current() reports standby immediately); the DB row
      // simply expires naturally at lease_until. Errors still propagate — the hardened runner
      // finallys complete their bookkeeping in a nested finally before an Error unwinds.
      LOG.warn("resign('{}') failed; lease will expire naturally at TTL", consumerName, e);
      return;
    } finally {
      resigns.computeIfPresent(
          consumerName, (_, was) -> new Resigns(was.begun(), was.running() - 1));
    }
    awaitAcquiresInFlight(consumerName, start + ACQUIRE_END_WAIT.toNanos());
  }

  private Resigns resignsOf(SubscriptionName consumerName) {
    return resigns.getOrDefault(consumerName, Resigns.NONE);
  }

  /**
   * Waits until {@code deadline} for the acquires of {@code consumerName} that are in the database:
   * the caller of {@link #resign} may close the pool next, and an acquire cut there could leave its
   * lease to the TTL. An interrupt does not end this short wait; it is set again afterwards.
   */
  private void awaitAcquiresInFlight(SubscriptionName consumerName, long deadline) {
    boolean interrupted = false;
    for (AcquireInFlight acquire : acquiresInFlight) {
      while (acquire.consumerName.equals(consumerName)) {
        try {
          if (!acquire.ended.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
            LOG.debug("resign('{}'): an interrupted acquire is still in flight", consumerName);
          }
          break;
        } catch (InterruptedException _) {
          interrupted = true;
        }
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * One acquire on a borrowed connection. A virtual caller has it sent by a thread of its own and
   * waits for the answer until it is interrupted. The caller borrows the connection itself, on the
   * thread a routing {@code DataSource} may know; a {@code DataSource} that borrows only at the
   * first statement does so on the sending thread, without the caller's thread locals. The caller
   * closes the connection, unless it left the acquire to the sending thread: then that thread ends
   * the lease it was granted and closes the connection.
   */
  private final class AcquireInFlight implements AutoCloseable {
    private final Connection conn;
    private final SubscriptionName consumerName;
    private final Resigns before;
    private final AtomicReference<Stage> stage = new AtomicReference<>(Stage.NEW);
    private final CountDownLatch ended = new CountDownLatch(1);
    // Written by the sending thread before it counts `ended` down.
    private Optional<Lease> answer = Optional.empty();
    private Throwable failure;

    /**
     * @param before the resigns of the name when the caller asked for the lease
     */
    AcquireInFlight(Connection conn, SubscriptionName consumerName, Resigns before) {
      this.conn = conn;
      this.consumerName = consumerName;
      this.before = before;
    }

    /** The outcome for the caller; empty, with its interrupt set, when an interrupt ended it. */
    Optional<Lease> run() throws SQLException {
      if (Thread.currentThread().isInterrupted()) {
        return Optional.empty(); // nothing was sent
      }
      if (!Thread.currentThread().isVirtual()) {
        stage.set(Stage.SENT);
        return acquireOrRenew();
      }
      Thread sender =
          Thread.ofVirtual()
              .name(ACQUIRE_THREAD_NAME)
              .inheritInheritableThreadLocals(false)
              .unstarted(this::send);
      sender.setContextClassLoader(LeaseBasedLeadership.class.getClassLoader());
      acquiresInFlight.add(this);
      try {
        sender.start();
      } catch (RuntimeException | VirtualMachineError refused) {
        // Error exemption (multi-catch: rethrown unchanged while nothing was sent; dropped once the
        // sender runs, whose outcome the caller then waits for).
        // The JVM may still run a thread whose start it reported as failed.
        if (cancel()) {
          throw refused;
        }
      }
      return awaitAnswer();
    }

    private Optional<Lease> awaitAnswer() throws SQLException {
      boolean interrupted = false;
      try {
        while (true) {
          try {
            ended.await();
            break;
          } catch (InterruptedException _) {
            interrupted = true;
            if (leave()) {
              LOG.debug(
                  "tryAcquire('{}') left by an interrupt of the calling thread; skipping this tick",
                  consumerName);
              return Optional.empty();
            }
          }
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
      return switch (failure) {
        case null -> answer;
        case SQLException e -> throw e;
        case RuntimeException e -> throw e;
        case Error e -> throw e;
        default -> throw new IllegalStateException(failure);
      };
    }

    /** Leaves the acquire to the sending thread; {@code false} once its outcome is settled. */
    private boolean leave() {
      return cancel() || stage.compareAndSet(Stage.SENT, Stage.LEFT);
    }

    /** Ends an acquire of which nothing was sent; {@code false} once the sending thread runs it. */
    private boolean cancel() {
      if (!stage.compareAndSet(Stage.NEW, Stage.CANCELLED)) {
        return false;
      }
      acquiresInFlight.remove(this);
      ended.countDown();
      return true;
    }

    /** Settles the outcome for the caller; {@code false} when the caller has left. */
    private boolean settle() {
      return stage.compareAndSet(Stage.SENT, Stage.SETTLED) || stage.get() == Stage.SETTLED;
    }

    /** The sending thread. */
    private void send() {
      if (!stage.compareAndSet(Stage.NEW, Stage.SENT)) {
        return;
      }
      try {
        answer = acquireOrRenew();
      } catch (SQLException | RuntimeException | Error e) {
        // Error exemption (thread top): handed to the caller, or reported when it has left.
        failure = e;
      } finally {
        try {
          if (!settle()) {
            endWithoutCaller();
          }
        } finally {
          acquiresInFlight.remove(this);
          ended.countDown();
        }
      }
    }

    private void endWithoutCaller() {
      if (failure instanceof Error) {
        LOG.error("tryAcquire('{}') ended after its caller was stopped", consumerName, failure);
      } else if (failure != null) {
        LOG.warn(
            "tryAcquire('{}') failed after its caller was stopped; a lease it was granted expires"
                + " at its TTL",
            consumerName,
            failure);
      }
      try {
        conn.close();
      } catch (SQLException | RuntimeException e) {
        LOG.debug("closing the connection of tryAcquire('{}') failed", consumerName, e);
      }
    }

    private Optional<Lease> acquireOrRenew() throws SQLException {
      long asked = nanoTime.getAsLong();
      Optional<Long> acquired =
          PostgresTransactions.commitIfManual(conn, "lease acquire", c -> acquire(c, consumerName));
      if (acquired.isPresent()) {
        long epoch = acquired.get();
        return hold(
            conn, consumerName, new HeldLease(epoch, asked), before, Asked.TO_ACQUIRE, settle());
      }
      // No row: the ON CONFLICT guard (lease_until < now()) did not fire, so a live lease exists.
      // It may be OURS (a re-acquire of a lease we already hold) — confirm with a renew.
      // A renew that matches no row drops it: another holder took over (fail-closed).
      Optional<Renewal> renewal = beginRenewal(consumerName, before);
      if (renewal.isPresent() && renew(conn, renewal.get())) {
        // Left by its caller: an entry stays as it is, held or resigned meanwhile.
        return hold(conn, consumerName, renewal.get().granted(), before, Asked.TO_RENEW, settle());
      }
      return Optional.empty();
    }

    /** Closes the connection, unless the sending thread has it. */
    @Override
    public void close() throws SQLException {
      if (stage.get() != Stage.LEFT) {
        conn.close();
      }
    }
  }

  /** What the database was asked for. */
  private enum Asked {
    TO_ACQUIRE,
    TO_RENEW
  }

  /** The stages of an {@link AcquireInFlight}. */
  private enum Stage {
    /** Nothing was sent. */
    NEW,
    /** The caller was stopped before anything was sent; nothing will be. */
    CANCELLED,
    /** In the database; the caller waits. */
    SENT,
    /** In the database; the caller was stopped and has left. */
    LEFT,
    /** The outcome is the caller's. */
    SETTLED
  }

  /**
   * Begins a renew of the lease held on {@code consumerName}: until its answer, or its failure, no
   * other answer ends that lease in the database. Empty when none is held.
   */
  private Optional<Renewal> beginRenewal(SubscriptionName consumerName, Resigns before) {
    var begun = new AtomicReference<Renewal>();
    held.computeIfPresent(
        consumerName,
        (_, own) -> {
          var of = new HeldEpoch(consumerName, own.epoch());
          renewalsInFlight.merge(of, 1, Integer::sum);
          begun.set(new Renewal(of, nanoTime.getAsLong(), before));
          return own;
        });
    return Optional.ofNullable(begun.get());
  }

  private void endRenewal(HeldEpoch of) {
    renewalsInFlight.computeIfPresent(of, (_, running) -> running == 1 ? null : running - 1);
  }

  /**
   * Sends {@code renewal}. One that matches no row, or fails, ends here; the answer to one that
   * matches is for {@link #hold}. After a failure the lease stays as it is: held here, or left to
   * its TTL when a late answer has dropped it meanwhile.
   *
   * @return {@code false} when the lease is over: it has expired, and another holder may have it
   */
  private boolean renew(Connection conn, Renewal renewal) throws SQLException {
    HeldEpoch of = renewal.of();
    Optional<Long> renewed;
    try {
      renewed =
          PostgresTransactions.commitIfManual(
              conn, "lease renew", c -> renew(c, of.consumerName(), of.epoch()));
    } catch (SQLException | RuntimeException | Error e) {
      // Error exemption (rethrown unchanged): the renew must not count as in flight for ever.
      endRenewal(of);
      throw e;
    }
    if (renewed.isPresent()) {
      return true;
    }
    held.compute(
        of.consumerName(),
        (_, own) -> {
          endRenewal(of);
          return own != null && own.epoch() == of.epoch() ? null : own;
        });
    return false;
  }

  /**
   * Keeps the lease the database has granted or renewed, and answers with the one held then: {@code
   * granted}, or a newer one of this instance. Empty when the answer decides nothing any more: its
   * time is over, a resign of the name has begun since the caller asked, or {@link #close()} ran.
   * Then the granted lease is ended in the database, or its row would stay live for its TTL with no
   * heartbeat, and every other replica would wait for it.
   *
   * <p>A lease is ended only when nothing here can lead under it any more. A late answer to a renew
   * says nothing about another renew of the same lease, sent later: the two have the epoch in
   * common, and the row does not tell which of them it was extended by. So while the lease is held,
   * or another renew of it is in flight, it is left to them, and the last one ends it.
   *
   * <p>Either {@code close()} or a resign finds the entry and ends it, or this call finds them.
   *
   * @param before the resigns of the name when the caller asked for the lease
   * @param wanted {@code false} when the caller has left: nothing leads under this answer
   */
  private Optional<Lease> hold(
      Connection conn,
      SubscriptionName consumerName,
      HeldLease granted,
      Resigns before,
      Asked asked,
      boolean wanted)
      throws SQLException {
    var over = new AtomicReference<HeldLease>();
    HeldLease kept =
        held.compute(
            consumerName,
            (_, own) -> {
              if (asked == Asked.TO_RENEW) {
                endRenewal(new HeldEpoch(consumerName, granted.epoch()));
              }
              boolean usable = wanted && resignsOf(consumerName).begun() == before.begun();
              boolean ownIsNewer =
                  own != null
                      && (own.epoch() > granted.epoch()
                          || own.epoch() == granted.epoch() && (!usable || !isLater(granted, own)));
              HeldLease newest = ownIsNewer ? own : granted;
              if ((ownIsNewer || usable) && !isStale(newest)) {
                return newest;
              }
              if (!renewalsInFlight.containsKey(new HeldEpoch(consumerName, newest.epoch()))) {
                over.set(newest);
              }
              return null;
            });
    if (kept != null && !closed.get()) {
      return Optional.of(new Lease(kept.epoch()));
    }
    if (kept != null) {
      held.remove(consumerName, kept);
      over.set(kept);
    }
    if (over.get() != null) {
      LOG.debug("lease '{}' was granted too late and is given back", consumerName);
      expire(conn, consumerName, over.get().epoch());
    }
    return Optional.empty();
  }

  private static boolean isLater(HeldLease lease, HeldLease than) {
    return lease.lastSuccessfulRenewNanos() - than.lastSuccessfulRenewNanos() > 0;
  }

  /** Ends this instance's lease on {@code consumerName} in the database. */
  private void expire(Connection conn, SubscriptionName consumerName) throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(EXPIRE_SQL)) {
      ps.setString(1, consumerName.value());
      ps.setString(2, holderId);
      PostgresTransactions.commitIfManual(conn, "lease expire", c -> ps.executeUpdate());
    }
  }

  /** Ends this instance's lease on {@code consumerName} if it still has {@code epoch}. */
  private void expire(Connection conn, SubscriptionName consumerName, long epoch)
      throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(EXPIRE_EPOCH_SQL)) {
      ps.setString(1, consumerName.value());
      ps.setString(2, holderId);
      ps.setLong(3, epoch);
      PostgresTransactions.commitIfManual(conn, "lease expire", c -> ps.executeUpdate());
    }
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    heartbeat.interrupt();
    for (SubscriptionName consumerName : List.copyOf(held.keySet())) {
      resign(consumerName);
    }
  }

  private void renewLoop(long intervalMillis) {
    while (!closed.get()) {
      try {
        Thread.sleep(intervalMillis);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        return;
      }
      // This is the singleton, process-lifetime thread that renews AND staleness-prunes
      // every held lease. If it dies, leadership silently flaps at TTL cadence forever: the lease
      // expires unrenewed, the runner re-acquires it at epoch+1, nothing renews it, it expires
      // again — with no "standing down" log ever emitted. renewHeldLeases handles SQLException
      // itself, but anything unchecked (a wrapped/routing DataSource throwing IllegalStateException
      // from getConnection(), a proxy after partial context teardown) must be treated as the same
      // per-cycle failure: log and retry next cycle. An Error (OOME, StackOverflowError,
      // LinkageError) is NOT retryable — retrying would spin — so the heartbeat stops terminally,
      // but stands down LOUDLY first instead of leaving a silently flapping replica. Like every
      // other long-lived loop (PollingEventSubscription, ScheduledProjectionRunner,
      // ContinuousProjectionRunner), it catches every Exception and every Error, and like them
      // it does not rethrow — stand-down-and-report IS the handling.
      try {
        renewHeldLeases();
      } catch (Error e) {
        // Error exemption (thread top): report the failure, then the thread ends.
        standDownTerminally(e);
        return;
      } catch (Exception t) {
        LOG.error("lease heartbeat cycle failed; retrying next cycle", t);
      }
    }
  }

  /**
   * Terminal stand-down after an unrecoverable heartbeat {@link Error}. Without its heartbeat this
   * instance must never lead again — any lease it handed out would expire unrenewed after one TTL
   * and the runner would re-acquire it at epoch+1, silently flapping forever. So: mark the instance
   * closed ({@code tryAcquire} refuses from now on), clear {@code held} so {@link #current} reports
   * standby immediately, and best-effort EXPIRE each lease at the database so standbys take over
   * promptly instead of waiting out the TTL.
   */
  private void standDownTerminally(Error fatal) {
    closed.set(true);
    List<SubscriptionName> names = List.copyOf(held.keySet());
    held.clear();
    LOG.error(
        "lease heartbeat terminated on an unrecoverable error — standing down from leases {}"
            + " permanently; this replica will not lead again until restarted",
        names,
        fatal);
    for (SubscriptionName name : names) {
      try {
        resign(name);
      } catch (RuntimeException e) {
        LOG.warn("could not expire lease '{}' during stand-down; it will expire at TTL", name, e);
      }
    }
  }

  private void renewHeldLeases() {
    if (held.isEmpty()) {
      return;
    }
    // Stand down from any lease whose last successful renew is older than the TTL, BEFORE
    // attempting more renews. This covers the case where renews (or getConnection) throw and so
    // never observe a steal — without it the held entry would survive the whole DB outage.
    pruneStaleLeases();
    if (held.isEmpty()) {
      return;
    }
    try (Connection conn = dataSource.getConnection()) {
      for (SubscriptionName consumerName : held.keySet()) {
        Resigns before = resignsOf(consumerName);
        Optional<Renewal> renewal =
            before.running() > 0 ? Optional.empty() : beginRenewal(consumerName, before);
        if (renewal.isEmpty()) {
          continue; // resigned or lost since the loop began
        }
        try {
          if (!renew(conn, renewal.get())) {
            // Our lease was stolen or expired-and-taken → dropped, so current() reports standby.
            LOG.info("lease '{}' lost (renew matched no row); standing down", consumerName);
          } else if (hold(conn, consumerName, renewal.get().granted(), before, Asked.TO_RENEW, true)
              .isEmpty()) {
            LOG.info(
                "lease '{}': the answer to a renew took longer than the TTL; standing down",
                consumerName);
          }
        } catch (SQLException e) {
          LOG.warn("renew('{}') failed; retrying next heartbeat", consumerName, e);
        }
      }
    } catch (SQLException e) {
      LOG.warn("lease heartbeat could not obtain a connection; retrying next cycle", e);
    }
  }

  /**
   * Drops every held name whose last successful renew is older than one lease TTL: the DB lease has
   * certainly expired and a standby may have taken over, so retaining it locally would make {@code
   * current} fail-open.
   */
  private void pruneStaleLeases() {
    for (var entry : held.entrySet()) {
      HeldLease lease = entry.getValue();
      if (isStale(lease) && held.remove(entry.getKey(), lease)) {
        LOG.info(
            "lease '{}' not renewed within TTL (DB unreachable); standing down (fail-closed)",
            entry.getKey());
      }
    }
  }

  /**
   * True once more than one lease TTL has elapsed on the monotonic clock since the last successful
   * renew. The difference of two readings is what {@link System#nanoTime()} defines (its origin is
   * arbitrary, and the subtraction stays right across an overflow of the reading). A reading below
   * the last renew's — impossible for {@code System.nanoTime} within one JVM — counts as stale too:
   * a clock that runs backwards cannot vouch for the lease, and the bound fails closed.
   */
  private boolean isStale(HeldLease lease) {
    long elapsed = nanoTime.getAsLong() - lease.lastSuccessfulRenewNanos();
    return elapsed > ttlNanos || elapsed < 0;
  }

  private Optional<Long> acquire(Connection conn, SubscriptionName consumerName)
      throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(ACQUIRE_SQL)) {
      ps.setString(1, consumerName.value());
      ps.setString(2, holderId);
      ps.setLong(3, ttlMillis);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next() ? Optional.of(rs.getLong(1)) : Optional.empty();
      }
    }
  }

  Optional<Long> renew(Connection conn, SubscriptionName consumerName, long epoch)
      throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(RENEW_SQL)) {
      ps.setLong(1, ttlMillis);
      ps.setString(2, consumerName.value());
      ps.setString(3, holderId);
      ps.setLong(4, epoch);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next() ? Optional.of(rs.getLong(1)) : Optional.empty();
      }
    }
  }
}
