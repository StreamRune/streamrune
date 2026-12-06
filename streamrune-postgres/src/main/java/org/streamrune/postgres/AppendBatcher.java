package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.postgres.AppendFlight.Input;
import org.streamrune.postgres.GroupCommitFlight.Decided;
import org.streamrune.postgres.GroupCommitFlight.Decision;
import org.streamrune.postgres.GroupCommitFlight.Sent;
import org.streamrune.runtime.GuardedMetrics;
import org.streamrune.runtime.jdbc.CommittedWrites;

/**
 * The batcher of the group-commit append: one platform thread per event store sends the appends
 * that queued while its previous batch ran as one {@link GroupCommitFlight}, one transaction with
 * one commit, and completes each append with its own outcome. It has no timer: an append that finds
 * the batcher idle is sent at once, alone.
 *
 * <p><b>Taking a batch.</b> The batcher walks the queue in arrival order and takes appends until
 * the batch has {@value #MAX_APPENDS} appends or {@value #MAX_EVENTS} events; an append that would
 * pass the event cap ends the walk, and is taken alone when the batch is empty. It skips, for a
 * later batch, an append whose stream or idempotency key is already in the batch (one snapshot
 * decides a batch, so a second append of a stream or a key would be decided on a head or a claim
 * the first one writes) and one whose deadline has passed (its caller leaves on its own). An append
 * whose caller left is dropped.
 *
 * <p><b>Followers.</b> An append that has events, no idempotency key and no saga fence, whose
 * stream is in the batch with an append that has events and no key, and whose expected version is
 * that append's, is taken as a follower of that append, its leader, instead of being skipped. A
 * follower is not sent and writes nothing; it does not count toward {@value #MAX_APPENDS}, nor its
 * events toward {@value #MAX_EVENTS}. It goes wherever its leader goes, also into a half of a split
 * batch or into the batch sent again after a race, and its outcome follows from its leader's:
 *
 * <ul>
 *   <li>its leader stored: a version conflict whose head is the leader's expected version plus the
 *       leader's events;
 *   <li>its leader in a version conflict: that conflict, with the same head;
 *   <li>a failure that ends its leader's batch (below), or of its borrow: that failure, as every
 *       append of the batch gets it;
 *   <li>any other decision, a refusal of its leader alone, or an unknown outcome: the follower,
 *       never sent, goes back to the head of the queue, its leader's followers in arrival order,
 *       and the first of them whose caller stays leads the next batch. Once the store is closed, it
 *       gets the close instead.
 * </ul>
 *
 * <p>A follower that went back to the queue is never skipped for its deadline, since its caller may
 * wait for its outcome whatever happens: the walk ends it with {@link Ended#EXPIRED} instead, never
 * sent, and its caller fails as an append that waited for its batch past its deadline. A failure of
 * the batcher's own fails a follower with its leader.
 *
 * <p><b>A batch the server refused.</b> A refusal with the session alive proves that nothing of the
 * batch was committed:
 *
 * <ul>
 *   <li>a race with another writer ({@code 40P01}, {@code 40001}, or {@code 23505} on {@code
 *       event_stream_stream_version_key} or {@code command_inbox_pkey}) sends the same batch once
 *       more, decided again on a new snapshot; when that fails too, the batch is split in halves;
 *   <li>a statement that ran into its bound ({@code 57014}), a lock wait that ran into the
 *       session's {@code lock_timeout} ({@code 55P03}), a missing counter row ({@code SR414}) or a
 *       desynchronized counter ({@code 23505} on {@code event_stream_pkey}) is the outcome of every
 *       append of the batch: sending it again, whole or in halves, would only meet it again;
 *   <li>any other refusal splits the batch in halves, so an append the server refuses costs at most
 *       {@code log2(n) + 1} flights; a single append ends with its refusal.
 * </ul>
 *
 * <p>Each flight borrows a connection of its own. A failure after which the batch may be durable
 * ({@link PostgresConnectionFailures#outcomeUnknown}) is the outcome of every append of the batch,
 * which is not sent again, and so is a failure to borrow the connection. The transaction is rolled
 * back, or the connection aborted, as {@link SingleFlightPath} does it.
 *
 * <p><b>The batcher's own failures.</b> A {@code RuntimeException} or an {@code Error} that taking
 * or sending a batch throws fails the appends of that batch, and the one being looked at when it
 * was taken, with an {@link EventStoreException} that has it as its cause; the batcher goes on with
 * the next batch. Should the thread still end otherwise (the handling of such a failure failing in
 * turn), it stops for good: every append it holds or has queued fails with an {@link
 * EventStoreException}, new appends are refused, and one ERROR is logged; the event store must be
 * built again. An interrupt of the batcher's thread is cleared before each borrow, so that it does
 * not fail the borrow of a connection.
 *
 * <p>The batcher never sleeps and never sends an append again for a lock another transaction holds:
 * such an append is completed as {@link Decision#KEY_BUSY} or {@link Decision#FENCE_BUSY}, and its
 * caller pauses and submits it again.
 *
 * <p><b>Metrics.</b> A flight that committed records its appends' count once they have their
 * outcomes; an append the walk leaves for a later batch, a batch decided again, a batch split in
 * halves, and a batch whose outcome is unknown are recorded as they happen (the last with its
 * appends' count). The metrics are guarded, so that a failing implementation fails no append and
 * does not end the batcher; the walk's deferrals are recorded after it, outside the queue's lock,
 * and a batcher that stops records nothing.
 *
 * <p><b>Close.</b> {@link #close()} refuses new appends, fails the queued ones, and waits for the
 * batch in flight, bounded; the thread then ends.
 */
final class AppendBatcher {

  /** The most appends one batch takes. */
  static final int MAX_APPENDS = 128;

  /** The most events one batch takes, unless one append has more and goes alone. */
  static final int MAX_EVENTS = 4_096;

  /** The prefix of the batcher threads' names. */
  static final String THREAD_NAME = "streamrune-append-batcher-";

  /** How much longer than the statement bound {@link #close()} waits for the batch in flight. */
  private static final long CLOSE_MARGIN_MILLIS = 2_000L;

  /** How long {@link #close()} waits for the batch in flight without a statement bound. */
  private static final long CLOSE_WITHOUT_BOUND_MILLIS = 30_000L;

  /** What the batch's transaction is called in a log record. */
  private static final String TRANSACTION = "batch of appends";

  /** The 23505 on the primary key of {@code command_inbox}: another claim of a key. */
  private static final String INBOX_KEY = "command_inbox_pkey";

  private static final AtomicInteger THREADS = new AtomicInteger();

  // The batcher's log records keep the store's log category.
  private static final Logger log = LoggerFactory.getLogger(PostgresEventStore.class);

  /** Sends one batch on a connection with autoCommit off; {@link GroupCommitFlight#send}. */
  @FunctionalInterface
  interface Sender {
    Sent send(Connection conn, List<Input> items) throws SQLException;
  }

  /**
   * Why the batcher, not the database, ended an append; its caller makes the exception, so that
   * every caller gets one of its own, and ending an append allocates nothing.
   */
  enum Ended {
    /** The event store was closed while the append was queued. */
    CLOSED("The event store is closed"),

    /** The batcher stopped after a failure of its own. */
    STOPPED(
        "The append batcher of this event store stopped after a failure of its own; build the"
            + " event store again"),

    /** Taking or sending the append's batch threw; the cause is what it threw. */
    UNEXPECTED("A batch of appends failed"),

    /**
     * The append's deadline passed after it went back to the queue as a follower; its caller fails
     * as an append whose deadline passed while it was queued.
     */
    EXPIRED("The append's deadline passed while it waited for its batch");

    /** The message of the append's exception. */
    final String message;

    Ended(String message) {
      this.message = message;
    }
  }

  /**
   * What became of one append: a decision of its batch, the {@link SQLException} it failed with, or
   * an end the batcher gave it.
   *
   * @param decided the batch's decision, when the batch committed
   * @param last the global offset of the append's last event, when it is stored with events; empty
   *     otherwise
   * @param failure the failure of the append's flight or of its connection's borrow
   * @param ended why the batcher ended the append
   * @param cause what taking or sending the batch threw, for {@link Ended#UNEXPECTED} only
   */
  record Outcome(
      Decided decided, OptionalLong last, SQLException failure, Ended ended, Throwable cause) {

    /** The outcome of every append the closing of the store fails. */
    static final Outcome CLOSED = new Outcome(null, OptionalLong.empty(), null, Ended.CLOSED, null);

    /** The outcome of every append a stopping batcher fails. */
    static final Outcome STOPPED =
        new Outcome(null, OptionalLong.empty(), null, Ended.STOPPED, null);

    /** The outcome of every follower back in the queue whose deadline passed. */
    static final Outcome EXPIRED =
        new Outcome(null, OptionalLong.empty(), null, Ended.EXPIRED, null);

    /**
     * Checks the outcome.
     *
     * @throws IllegalArgumentException unless exactly one of {@code decided}, {@code failure} and
     *     {@code ended} is set, and {@code cause} exactly with {@link Ended#UNEXPECTED}
     */
    Outcome {
      Objects.requireNonNull(last, "last is required");
      int set = (decided == null ? 0 : 1) + (failure == null ? 0 : 1) + (ended == null ? 0 : 1);
      if (set != 1) {
        throw new IllegalArgumentException(
            "an outcome is either a decision, a failure or an end the batcher gave it");
      }
      if ((cause != null) != (ended == Ended.UNEXPECTED)) {
        throw new IllegalArgumentException("a cause goes with an unexpected end, and only there");
      }
    }

    static Outcome of(Decided decided, OptionalLong last) {
      return new Outcome(decided, last, null, null, null);
    }

    static Outcome failed(SQLException failure) {
      return new Outcome(null, OptionalLong.empty(), failure, null, null);
    }

    static Outcome unexpected(Throwable cause) {
      return new Outcome(null, OptionalLong.empty(), null, Ended.UNEXPECTED, cause);
    }
  }

  private final DataSource dataSource;
  private final StatementTimeout bound;
  private final Sender sender;
  private final StreamRuneMetrics metrics;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition arrived = lock.newCondition();

  /** The appends waiting for a batch, in arrival order; guarded by {@link #lock}. */
  private final ArrayDeque<Ticket> queue = new ArrayDeque<>();

  /**
   * Why new appends are refused: {@link Ended#CLOSED} or {@link Ended#STOPPED}; {@code null} while
   * they are taken. Guarded by {@link #lock}.
   */
  private Ended refusal;

  /**
   * The appends of the batch being taken or sent, every one a batch took included; read and written
   * by the batcher's thread only.
   */
  private List<Ticket> current = List.of();

  /** The queued append the walk of {@link #takeQueued} is looking at; batcher's thread only. */
  private Ticket examined;

  /** How many appends the last walk of {@link #takeQueued} left for a later batch. */
  private int deferred;

  private final Thread thread;

  /**
   * Starts the batcher of one event store.
   *
   * @param ds the pool every batch borrows its connection from
   * @param bound the statement bound of every batch ({@link GroupCommitFlight#of})
   * @param metrics the store's metrics, guarded by the batcher unless they already are; not {@code
   *     null}
   */
  AppendBatcher(DataSource ds, StatementTimeout bound, StreamRuneMetrics metrics) {
    this(ds, bound, metrics, flights(bound));
  }

  /**
   * As {@link #AppendBatcher(DataSource, StatementTimeout, StreamRuneMetrics)}, each batch sent by
   * {@code sender}.
   */
  AppendBatcher(DataSource ds, StatementTimeout bound, StreamRuneMetrics metrics, Sender sender) {
    this.dataSource = Objects.requireNonNull(ds, "ds is required");
    this.bound = Objects.requireNonNull(bound, "bound is required");
    this.metrics = GuardedMetrics.of(Objects.requireNonNull(metrics, "metrics is required"));
    this.sender = Objects.requireNonNull(sender, "sender is required");
    this.thread =
        Thread.ofPlatform()
            .name(THREAD_NAME + THREADS.incrementAndGet())
            .daemon(true)
            .inheritInheritableThreadLocals(false)
            .unstarted(this::run);
    thread.setContextClassLoader(AppendBatcher.class.getClassLoader());
    thread.start();
  }

  /** The flight of each shape, made once; used by the batcher's thread only. */
  private static Sender flights(StatementTimeout bound) {
    Map<GroupCommitFlight.Shape, GroupCommitFlight> flights = new HashMap<>();
    return (conn, items) ->
        flights
            .computeIfAbsent(
                GroupCommitFlight.Shape.of(items), shape -> GroupCommitFlight.of(shape, bound))
            .send(conn, items);
  }

  /**
   * Queues {@code in} for a batch. The returned future completes with the append's outcome, and
   * never exceptionally. Its {@code cancel} succeeds only while the append is queued: the append
   * then leaves the queue and is never sent; once a batch took it, its outcome is awaited.
   *
   * @param deadline the append's; no batch takes it after it
   * @throws EventStoreException if the batcher is closed, or stopped after a failure of its own
   */
  Future<Outcome> submit(Input in, AppendDeadline deadline) {
    Ticket ticket =
        new Ticket(
            Objects.requireNonNull(in, "in is required"),
            Objects.requireNonNull(deadline, "deadline is required"));
    lock.lock();
    try {
      if (refusal != null) {
        throw new EventStoreException(refusal.message);
      }
      queue.addLast(ticket);
      arrived.signal();
    } finally {
      lock.unlock();
    }
    return ticket;
  }

  /**
   * Refuses new appends, fails the queued ones with an {@link EventStoreException}, and waits for
   * the batch in flight: at most the statement bound and two seconds, or thirty seconds without a
   * bound. A batch that takes longer is logged at WARN and completes on its own; the thread ends
   * after it. An interrupt ends the wait and stays set. Idempotent.
   */
  void close() {
    lock.lock();
    try {
      if (refusal == null) {
        refuse(Ended.CLOSED);
      }
    } finally {
      lock.unlock();
    }
    awaitTheBatchInFlight();
  }

  private void awaitTheBatchInFlight() {
    if (Thread.currentThread() == thread) {
      return;
    }
    long millis =
        bound.enabled() ? bound.millis() + CLOSE_MARGIN_MILLIS : CLOSE_WITHOUT_BOUND_MILLIS;
    try {
      if (!thread.join(Duration.ofMillis(millis))) {
        log.warn(
            "The batch of appends in flight did not complete within {} ms of closing the event"
                + " store; it completes on its own",
            millis);
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /** The batcher's thread. */
  Thread thread() {
    return thread;
  }

  /** How many appends are queued, those whose callers left included until a batch drops them. */
  int queued() {
    lock.lock();
    try {
      return queue.size();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Refuses new appends, then fails the queued ones; under {@link #lock}. Allocates nothing, so it
   * works in a heap that is exhausted.
   */
  private void refuse(Ended why) {
    refusal = why;
    arrived.signalAll();
    Outcome outcome = why == Ended.CLOSED ? Outcome.CLOSED : Outcome.STOPPED;
    for (Ticket ticket = queue.pollFirst(); ticket != null; ticket = queue.pollFirst()) {
      if (ticket.take()) {
        ticket.complete(outcome);
      }
    }
  }

  /**
   * The batcher's thread. It ends normally only once the batcher is closed; ended any other way, it
   * stops the batcher for good (the class javadoc).
   */
  private void run() {
    boolean closed = false;
    try {
      batches();
      closed = true;
    } finally {
      if (!closed) {
        stop();
      }
    }
  }

  /** Takes and sends batches until the batcher is closed. */
  private void batches() {
    while (true) {
      try {
        List<Ticket> batch = take();
        if (batch == null) {
          return;
        }
        recordDeferrals();
        attempt(batch, false);
      } catch (RuntimeException | Error unexpected) {
        // The top of the batcher's thread: the appends get their outcome first, then the failure
        // is logged, and the thread goes on with the next batch.
        failHeld(Outcome.unexpected(unexpected));
        log.error("A batch of appends failed unexpectedly; its appends fail", unexpected);
      }
      // Not in a finally: when the handling above fails, stop() still reaches these appends.
      current = List.of();
      examined = null;
    }
  }

  /** Records the appends the walk that took the batch left for a later one. */
  private void recordDeferrals() {
    for (int i = deferred; i > 0; i--) {
      metrics.recordAppendBatchDeferred();
    }
    deferred = 0;
  }

  /**
   * Fails every append the batcher's thread holds, its batch and the one it looked at, with {@code
   * outcome}. Walks by index, so that it allocates nothing itself.
   */
  private void failHeld(Outcome outcome) {
    List<Ticket> held = current;
    for (int i = 0; i < held.size(); i++) {
      Ticket ticket = held.get(i);
      ticket.take();
      ticket.complete(outcome);
      List<Ticket> followers = ticket.followers;
      for (int j = 0; followers != null && j < followers.size(); j++) {
        Ticket follower = followers.get(j);
        follower.take();
        follower.complete(outcome);
      }
    }
    Ticket looked = examined;
    if (looked != null) {
      looked.take();
      looked.complete(outcome);
    }
  }

  /**
   * Stops the batcher after its thread ended without a close (the class javadoc). It likely ended
   * for want of memory, so the refusal comes first and nothing before the log record allocates.
   */
  private void stop() {
    try {
      lock.lock();
      try {
        if (refusal == null) {
          refuse(Ended.STOPPED);
        }
      } finally {
        lock.unlock();
      }
    } finally {
      try {
        failHeld(Outcome.STOPPED);
      } finally {
        log.error(
            "The append batcher of an event store stopped after a failure of its own: its appends"
                + " failed, and the store refuses new appends until it is built again");
      }
    }
  }

  /** Waits for appends and takes a batch; {@code null} once the batcher is closed. */
  private List<Ticket> take() {
    lock.lock();
    try {
      while (refusal == null) {
        List<Ticket> batch = takeQueued();
        if (!batch.isEmpty()) {
          return batch;
        }
        arrived.awaitUninterruptibly();
      }
      return null;
    } finally {
      lock.unlock();
    }
  }

  /**
   * The next batch from the queue, as the class javadoc describes; under {@link #lock}. Every
   * append the walk looks at is in {@link #examined} and every one it takes is in {@link #current}
   * before it leaves the queue, so a failure of the walk reaches each of them.
   */
  private List<Ticket> takeQueued() {
    List<Ticket> batch = new ArrayList<>();
    current = batch;
    deferred = 0;
    Map<StreamId, Ticket> leaders = new HashMap<>();
    Set<IdempotencyKey> keys = new HashSet<>();
    int events = 0;
    Iterator<Ticket> queued = queue.iterator();
    while (queued.hasNext() && batch.size() < MAX_APPENDS && events < MAX_EVENTS) {
      Ticket ticket = queued.next();
      if (!ticket.waiting()) {
        // Its caller left, or a failure of an earlier walk failed it.
        queued.remove();
        continue;
      }
      examined = ticket;
      Input in = ticket.in;
      if (ticket.deadline.expired()) {
        if (ticket.requeued) {
          // Its caller may wait for its outcome whatever happens: it is ended, never sent.
          if (ticket.take()) {
            ticket.complete(Outcome.EXPIRED);
          }
          queued.remove();
        }
        continue;
      }
      Ticket leader = leaders.get(in.stream());
      if (leader != null) {
        if (follows(in, leader.in)) {
          follow(leader, ticket, queued);
        } else {
          deferred++;
        }
        continue;
      }
      IdempotencyKey key = in.claim() == null ? null : in.claim().key();
      if (key != null && keys.contains(key)) {
        deferred++;
        continue;
      }
      int count = in.rows().size();
      if (!batch.isEmpty() && events + count > MAX_EVENTS) {
        break;
      }
      batch.add(ticket);
      queued.remove();
      if (ticket.take()) {
        leaders.put(in.stream(), ticket);
        if (key != null) {
          keys.add(key);
        }
        events += count;
      } else {
        // Its caller left just now.
        batch.removeLast();
      }
    }
    examined = null;
    return batch;
  }

  /**
   * Whether {@code in} follows {@code leader}, the append of its stream already in the batch (the
   * class javadoc).
   */
  private static boolean follows(Input in, Input leader) {
    return in.claim() == null
        && in.forwardOf() == null
        && !in.rows().isEmpty()
        && leader.claim() == null
        && !leader.rows().isEmpty()
        && in.expected().equals(leader.expected());
  }

  /**
   * Takes {@code ticket} as a follower of {@code leader}: it is among the leader's followers, so in
   * reach of {@link #failHeld}, before it leaves the queue.
   */
  private static void follow(Ticket leader, Ticket ticket, Iterator<Ticket> queued) {
    if (leader.followers == null) {
      leader.followers = new ArrayList<>();
    }
    leader.followers.add(ticket);
    queued.remove();
    if (!ticket.take()) {
      // Its caller left just now.
      leader.followers.removeLast();
    }
  }

  /**
   * Sends {@code batch} as one flight and completes its appends, or retries or splits it as the
   * class javadoc describes.
   *
   * @param redecided whether this flight sends the batch again after a race
   */
  private void attempt(List<Ticket> batch, boolean redecided) {
    List<Input> items = batch.stream().map(ticket -> ticket.in).toList();
    // Nobody is to interrupt this thread; an interrupt that reached it anyway would fail every
    // borrow that waits for a connection (HikariCP), so it is cleared before each one.
    Thread.interrupted();
    Connection conn;
    try {
      conn = dataSource.getConnection();
    } catch (SQLException borrow) {
      fail(batch, borrow, true);
      return;
    }
    Sent sent = null;
    SQLException failure = null;
    try {
      sent = send(conn, items);
    } catch (SQLException e) {
      failure = e;
    } finally {
      close(conn, sent != null);
    }
    if (failure == null) {
      settle(batch, items, sent);
      metrics.recordAppendBatch(batch.size());
    } else if (PostgresConnectionFailures.outcomeUnknown(failure)) {
      fail(batch, failure, false);
      metrics.recordAppendOutcomeUnknown(batch.size());
    } else if (endsTheBatch(failure)) {
      fail(batch, failure, true);
    } else if (raced(failure) && !redecided) {
      metrics.recordAppendBatchRedecided();
      attempt(batch, true);
    } else if (batch.size() == 1) {
      fail(batch, failure, false);
    } else {
      metrics.recordAppendBatchSplit();
      int half = batch.size() / 2;
      attempt(batch.subList(0, half), false);
      attempt(batch.subList(half, batch.size()), false);
    }
  }

  /**
   * The batch's transaction on {@code conn}: one flight, and the rollback when it did not commit,
   * with the rules of {@link SingleFlightPath}: the rollback before any autoCommit restore, and an
   * aborted connection, with autoCommit left alone, when the rollback failed.
   */
  private Sent send(Connection conn, List<Input> items) throws SQLException {
    conn.setAutoCommit(false);
    boolean committed = false;
    try {
      Sent sent = sender.send(conn, items);
      committed = true;
      return sent;
    } finally {
      if (committed) {
        PostgresTransactions.restoreAutoCommitAfterCommit(conn, true, log, TRANSACTION);
      } else if (PostgresTransactions.rollbackOrAbort(conn, TRANSACTION)) {
        restoreAutoCommitQuietly(conn);
      }
    }
  }

  /** Restores autoCommit after a rollback; a failure only costs the pool its reset. */
  private static void restoreAutoCommitQuietly(Connection conn) {
    try {
      conn.setAutoCommit(true);
    } catch (SQLException restoreEx) {
      log.debug(
          "Failed to restore autoCommit before returning connection to pool (benign — pool"
              + " resets on return): {}",
          restoreEx.getMessage());
    }
  }

  /** Gives the connection back; a failure is logged, never the batch's outcome. */
  private static void close(Connection conn, boolean committed) {
    try {
      conn.close();
    } catch (SQLException | RuntimeException closeFailure) {
      if (committed) {
        CommittedWrites.cleanupFailed(
            log, TRANSACTION, CommittedWrites.Cleanup.CLOSE, closeFailure);
      } else {
        // Rolled back, aborted, or lost with its outcome unknown: the batch's own failure says
        // which, and is what its appends get.
        log.warn(
            "Closing the connection of a batch of appends whose commit was not confirmed failed: {}",
            closeFailure.toString());
      }
    }
  }

  /**
   * Whether {@code failure} is the outcome of every append: its bound, a lock wait the session
   * bounds, or the counter row, missing or behind the stored offsets.
   */
  private static boolean endsTheBatch(SQLException failure) {
    if (PostgresAppendFailures.hasSqlState(failure, "57014")
        || PostgresAppendFailures.hasSqlState(failure, "55P03")
        || PostgresAppendFailures.hasSqlState(failure, AppendFlight.COUNTER_MISSING)) {
      return true;
    }
    String constraint = PostgresAppendFailures.constraintOf(failure);
    return constraint != null
        && PostgresAppendFailures.names(constraint, PostgresAppendFailures.GLOBAL_OFFSET_KEY);
  }

  /** Whether another writer overtook the batch's decisions, so a new snapshot decides it anew. */
  private static boolean raced(SQLException failure) {
    if (PostgresAppendFailures.hasSqlState(failure, "40P01")
        || PostgresAppendFailures.hasSqlState(failure, "40001")) {
      return true;
    }
    String constraint = PostgresAppendFailures.constraintOf(failure);
    return constraint != null
        && (PostgresAppendFailures.names(constraint, PostgresAppendFailures.STREAM_VERSION_KEY)
            || PostgresAppendFailures.names(constraint, INBOX_KEY));
  }

  /**
   * Fails each append of {@code batch} with {@code failure}.
   *
   * @param shared whether the failure is the whole batch's, so the followers share it; otherwise
   *     they go back to the queue
   */
  private void fail(List<Ticket> batch, SQLException failure, boolean shared) {
    Outcome outcome = Outcome.failed(failure);
    for (Ticket ticket : batch) {
      ticket.complete(outcome);
      resolveFollowers(ticket, outcome, shared);
    }
  }

  /**
   * Completes each append with its decision. The stored appends hold dense blocks in queue order,
   * the last one ending at the batch's last offset ({@link Sent#offsetsOf}).
   */
  private void settle(List<Ticket> batch, List<Input> items, Sent sent) {
    long total = 0;
    for (int i = 0; i < items.size(); i++) {
      if (sent.items().get(i).decision() == Decision.STORED) {
        total += items.get(i).rows().size();
      }
    }
    long before = 0;
    for (int i = 0; i < items.size(); i++) {
      Decided decided = sent.items().get(i);
      OptionalLong last = OptionalLong.empty();
      int count = items.get(i).rows().size();
      if (decided.decision() == Decision.STORED && count > 0) {
        before += count;
        last = OptionalLong.of(sent.last().orElseThrow() - total + before);
      }
      Outcome outcome = Outcome.of(decided, last);
      batch.get(i).complete(outcome);
      resolveFollowers(batch.get(i), outcome, false);
    }
  }

  /**
   * Completes the followers of {@code leader} by its {@code outcome}, or sends them back to the
   * queue (the class javadoc); either way they leave the leader.
   *
   * @param shared whether {@code outcome} is a failure of the whole batch, which they share
   */
  private void resolveFollowers(Ticket leader, Outcome outcome, boolean shared) {
    List<Ticket> followers = leader.followers;
    if (followers == null || followers.isEmpty()) {
      return;
    }
    Decision decision = outcome.decided() == null ? null : outcome.decided().decision();
    if (decision == Decision.STORED) {
      Input in = leader.in;
      Outcome conflict =
          Outcome.of(
              new Decided(Decision.VERSION_CONFLICT, in.expected().value() + in.rows().size()),
              OptionalLong.empty());
      for (Ticket follower : followers) {
        follower.complete(conflict);
      }
    } else if (decision == Decision.VERSION_CONFLICT || shared) {
      for (Ticket follower : followers) {
        follower.complete(outcome);
      }
    } else {
      requeue(followers);
    }
    followers.clear();
  }

  /**
   * Puts {@code followers}, taken and never sent, back at the head of the queue in their arrival
   * order; once the store is closed, each gets the close instead. Only a close refuses new appends
   * while a batch runs: the batcher stops after it left its batches.
   */
  private void requeue(List<Ticket> followers) {
    lock.lock();
    try {
      for (int i = followers.size() - 1; i >= 0; i--) {
        Ticket follower = followers.get(i);
        if (refusal != null) {
          follower.complete(Outcome.CLOSED);
        } else {
          follower.requeued = true;
          queue.addFirst(follower);
          follower.requeue();
        }
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * One queued append and the future of its outcome. Its caller can leave only while it waits in
   * the queue; a batch takes it only while its caller has not left. A follower that goes back to
   * the queue waits there again, and its caller can leave again.
   */
  private static final class Ticket extends CompletableFuture<Outcome> {

    private static final int WAITING = 0;
    private static final int TAKEN = 1;
    private static final int LEFT = 2;

    private final Input in;
    private final AppendDeadline deadline;
    private final AtomicInteger state = new AtomicInteger(WAITING);

    /** The appends that follow this one in its batch; batcher's thread only. */
    private List<Ticket> followers;

    /**
     * Whether this append went back to the queue as a follower, so its deadline ends it; batcher's
     * thread only.
     */
    private boolean requeued;

    Ticket(Input in, AppendDeadline deadline) {
      this.in = in;
      this.deadline = deadline;
    }

    /** Takes the append for a batch, unless its caller left. */
    boolean take() {
      return state.compareAndSet(WAITING, TAKEN);
    }

    /** Puts a follower that a batch took, and that was never sent, back to waiting. */
    void requeue() {
      state.set(WAITING);
    }

    /** Whether the append waits in the queue: neither taken nor left. */
    boolean waiting() {
      return state.get() == WAITING;
    }

    /** Leaves the queue, unless a batch took the append: then it returns {@code false}. */
    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      return state.compareAndSet(WAITING, LEFT) && super.cancel(false);
    }
  }
}
