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
 * <p><b>A batch the server refused.</b> A refusal with the session alive proves that nothing of the
 * batch was committed:
 *
 * <ul>
 *   <li>a race with another writer ({@code 40P01}, {@code 40001}, or {@code 23505} on {@code
 *       event_stream_stream_version_key} or {@code command_inbox_pkey}) sends the same batch once
 *       more, decided again on a new snapshot; when that fails too, the batch is split in halves;
 *   <li>a statement that ran into its bound ({@code 57014}) or a missing counter row ({@code
 *       SR414}) is the outcome of every append of the batch;
 *   <li>any other refusal splits the batch in halves, so an append the server refuses costs at most
 *       {@code log2(n) + 1} flights; a single append ends with its refusal.
 * </ul>
 *
 * <p>Each flight borrows a connection of its own. A failure after which the batch may be durable
 * ({@link PostgresConnectionFailures#outcomeUnknown}) is the outcome of every append of the batch,
 * which is not sent again, and so is a failure to borrow the connection. The transaction is rolled
 * back, or the connection aborted, as {@link SingleFlightPath} does it. A {@code RuntimeException}
 * or an {@code Error} that a batch throws fails its appends with an {@link EventStoreException}
 * that has it as its cause, and the batcher goes on.
 *
 * <p>The batcher never sleeps and never sends an append again for a lock another transaction holds:
 * such an append is completed as {@link Decision#KEY_BUSY} or {@link Decision#FENCE_BUSY}, and its
 * caller pauses and submits it again.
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

  private static final String CLOSED = "The event store is closed";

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
   * What became of one append.
   *
   * @param decided the batch's decision, when the batch committed
   * @param last the global offset of the append's last event, when it is stored with events; empty
   *     otherwise
   * @param failure the {@link SQLException} or {@link RuntimeException} the append failed with,
   *     when no batch decided it
   */
  record Outcome(Decided decided, OptionalLong last, Exception failure) {

    /**
     * Checks the outcome.
     *
     * @throws IllegalArgumentException unless exactly one of {@code decided} and {@code failure} is
     *     set, or if {@code failure} is neither a {@link SQLException} nor a {@link
     *     RuntimeException}
     */
    Outcome {
      Objects.requireNonNull(last, "last is required");
      if ((decided == null) == (failure == null)) {
        throw new IllegalArgumentException("an outcome is either a decision or a failure");
      }
      if (failure != null
          && !(failure instanceof SQLException || failure instanceof RuntimeException)) {
        throw new IllegalArgumentException(
            "a failure is a SQLException or a RuntimeException: " + failure);
      }
    }

    static Outcome failed(Exception failure) {
      return new Outcome(null, OptionalLong.empty(), failure);
    }
  }

  private final DataSource dataSource;
  private final StatementTimeout bound;
  private final Sender sender;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition arrived = lock.newCondition();

  /** The appends waiting for a batch, in arrival order; guarded by {@link #lock}. */
  private final ArrayDeque<Ticket> queue = new ArrayDeque<>();

  /** Guarded by {@link #lock}. */
  private boolean closed;

  private final Thread thread;

  /**
   * Starts the batcher of one event store.
   *
   * @param ds the pool every batch borrows its connection from
   * @param bound the statement bound of every batch ({@link GroupCommitFlight#of})
   * @param metrics the store's metrics; not {@code null}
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
    Objects.requireNonNull(metrics, "metrics is required");
    this.sender = Objects.requireNonNull(sender, "sender is required");
    this.thread =
        Thread.ofPlatform()
            .name(THREAD_NAME + THREADS.incrementAndGet())
            .daemon(true)
            .unstarted(this::run);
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
   * @throws EventStoreException if the batcher is closed
   */
  Future<Outcome> submit(Input in, AppendDeadline deadline) {
    Ticket ticket = new Ticket(in, deadline);
    lock.lock();
    try {
      if (closed) {
        throw new EventStoreException(CLOSED);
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
      if (!closed) {
        closed = true;
        for (Ticket ticket : queue) {
          if (ticket.take()) {
            ticket.complete(Outcome.failed(new EventStoreException(CLOSED)));
          }
        }
        queue.clear();
        arrived.signalAll();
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

  private void run() {
    List<Ticket> batch;
    while ((batch = take()) != null) {
      try {
        attempt(batch, false);
      } catch (RuntimeException | Error unexpected) {
        // The top of the batcher's thread: every append of the batch gets an outcome, and the
        // thread goes on with the next batch.
        log.error("A batch of appends failed unexpectedly; its appends fail", unexpected);
        for (Ticket ticket : batch) {
          ticket.complete(
              Outcome.failed(new EventStoreException("A batch of appends failed", unexpected)));
        }
      }
    }
  }

  /** Waits for appends and takes a batch; {@code null} once the batcher is closed. */
  private List<Ticket> take() {
    lock.lock();
    try {
      while (!closed) {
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

  /** The next batch from the queue, as the class javadoc describes; under {@link #lock}. */
  private List<Ticket> takeQueued() {
    List<Ticket> batch = new ArrayList<>();
    Set<StreamId> streams = new HashSet<>();
    Set<IdempotencyKey> keys = new HashSet<>();
    int events = 0;
    Iterator<Ticket> queued = queue.iterator();
    while (queued.hasNext() && batch.size() < MAX_APPENDS && events < MAX_EVENTS) {
      Ticket ticket = queued.next();
      if (ticket.left()) {
        queued.remove();
        continue;
      }
      Input in = ticket.in;
      IdempotencyKey key = in.claim() == null ? null : in.claim().key();
      if (streams.contains(in.stream())
          || (key != null && keys.contains(key))
          || ticket.deadline.expired()) {
        continue;
      }
      int count = in.rows().size();
      if (!batch.isEmpty() && events + count > MAX_EVENTS) {
        break;
      }
      queued.remove();
      if (ticket.take()) {
        batch.add(ticket);
        streams.add(in.stream());
        if (key != null) {
          keys.add(key);
        }
        events += count;
      }
    }
    return batch;
  }

  /**
   * Sends {@code batch} as one flight and completes its appends, or retries or splits it as the
   * class javadoc describes.
   *
   * @param redecided whether this flight sends the batch again after a race
   */
  private void attempt(List<Ticket> batch, boolean redecided) {
    List<Input> items = batch.stream().map(ticket -> ticket.in).toList();
    Connection conn;
    try {
      conn = dataSource.getConnection();
    } catch (SQLException borrow) {
      fail(batch, borrow);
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
    } else if (PostgresConnectionFailures.outcomeUnknown(failure) || endsTheBatch(failure)) {
      fail(batch, failure);
    } else if (raced(failure) && !redecided) {
      attempt(batch, true);
    } else if (batch.size() == 1) {
      fail(batch, failure);
    } else {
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
        CommittedWrites.closeFailedAfterRollback(log, TRANSACTION, closeFailure);
      }
    }
  }

  /** Whether {@code failure} is the outcome of every append: its bound, or the counter row. */
  private static boolean endsTheBatch(SQLException failure) {
    return PostgresAppendFailures.hasSqlState(failure, "57014")
        || PostgresAppendFailures.hasSqlState(failure, AppendFlight.COUNTER_MISSING);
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

  private static void fail(List<Ticket> batch, Exception failure) {
    for (Ticket ticket : batch) {
      ticket.complete(Outcome.failed(failure));
    }
  }

  /**
   * Completes each append with its decision. The stored appends hold dense blocks in queue order,
   * the last one ending at the batch's last offset ({@link Sent#offsetsOf}).
   */
  private static void settle(List<Ticket> batch, List<Input> items, Sent sent) {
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
      batch.get(i).complete(new Outcome(decided, last, null));
    }
  }

  /**
   * One queued append and the future of its outcome. Its caller can leave only while it waits in
   * the queue; a batch takes it only while its caller has not left.
   */
  private static final class Ticket extends CompletableFuture<Outcome> {

    private static final int WAITING = 0;
    private static final int TAKEN = 1;
    private static final int LEFT = 2;

    private final Input in;
    private final AppendDeadline deadline;
    private final AtomicInteger state = new AtomicInteger(WAITING);

    Ticket(Input in, AppendDeadline deadline) {
      this.in = in;
      this.deadline = deadline;
    }

    /** Takes the append for a batch, unless its caller left. */
    boolean take() {
      return state.compareAndSet(WAITING, TAKEN);
    }

    boolean left() {
      return state.get() == LEFT;
    }

    /** Leaves the queue, unless a batch took the append: then it returns {@code false}. */
    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      return state.compareAndSet(WAITING, LEFT) && super.cancel(false);
    }
  }
}
