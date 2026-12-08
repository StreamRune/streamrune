package org.streamrune.postgres;

import java.sql.SQLException;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.postgres.AppendBatcher.Ended;
import org.streamrune.postgres.AppendBatcher.Outcome;
import org.streamrune.postgres.AppendFlight.Input;
import org.streamrune.postgres.GroupCommitFlight.Decided;

/**
 * Group commit: each append is queued for the store's {@link AppendBatcher}, and its caller waits
 * for the outcome of the batch that took it. An append that is refused for a busy key or saga comes
 * back as a refusal, so its caller pauses and sends it again as with a single-flight append.
 *
 * <p>An interrupt the thread already carries when it appends is held back, as {@link
 * AppendInterrupts} holds it for a single-flight append: the append is queued and sent, and the
 * interrupt status is set again when this returns. While its append is queued, the caller leaves on
 * an interrupt that arrives then (its interrupt status stays set) or at its deadline, and the
 * append is never sent. Once a batch took it, the caller waits for its outcome whatever happens, so
 * that an append is never reported as failed while it may commit; an interrupt during that wait is
 * set again when it returns. A follower that its batch sends back to the queue, never sent ({@link
 * AppendBatcher}), is queued again: its caller can leave on an interrupt once more, and at its
 * deadline the batcher ends it, so that it fails as an append whose deadline passed while queued.
 *
 * <p>An append the batcher ended ({@link AppendBatcher.Ended}) fails with an {@link
 * EventStoreException} whose cause is an {@link SQLException}, as the failure of a single-flight
 * append whose pool is closed or whose statement failed has one: every classifier reads it as a
 * failure on the database's side, not of the command, so a saga's forward command is tried again at
 * the next delivery and its flow is not undone. None of these SQLStates is of a lost connection
 * ({@link org.streamrune.core.ConnectionFailureClassifier}): the database is reachable.
 *
 * <ul>
 *   <li>The store closed or the batcher stopped: {@code 55000}, the store is not in a state to take
 *       appends. Nothing was sent.
 *   <li>The batcher's own failure ({@link AppendBatcher.Ended#UNEXPECTED} and {@link
 *       AppendBatcher.Ended#UNKNOWN}): {@code XX000}, an internal error, with what the batcher
 *       threw as its cause. Most such failures are of the batch, not of the append (a heap
 *       exhausted by a large batch), so the command is tried again; a failed borrow is not one of
 *       them, it fails the batch's appends as a storage failure before anything is sent; a failure
 *       that proves the command wrong (an {@link IllegalArgumentException} in the chain) still ends
 *       its retries. An unknown outcome is never sent again by the store; a keyed retry is answered
 *       by the stored claim, a plain one by its expected version.
 *   <li>A follower whose deadline passed in the queue: the cause of a deadline ({@link
 *       AppendGaveUp#expired}), as for any append that gave up waiting for its batch.
 * </ul>
 */
final class GroupCommitPath implements AppendPath {

  /** What a queued append waits for, in a message. */
  private static final String WAITING_FOR = "its batch";

  /** The SQLState of an append the closed store or the stopped batcher refused. */
  static final String NOT_TAKING_APPENDS = "55000";

  /** The SQLState of an append that a failure of the batcher's own ended. */
  static final String BATCHER_FAILED = "XX000";

  private final AppendBatcher batcher;

  GroupCommitPath(AppendBatcher batcher) {
    this.batcher = batcher;
  }

  /** The batcher of this path. */
  AppendBatcher batcher() {
    return batcher;
  }

  /**
   * Queues the append, waits for its outcome and returns it as a single-flight append returns it.
   *
   * @throws EventStoreException if the batcher ended the append (the class javadoc), or the caller
   *     left while the append was queued ({@link AppendGaveUp})
   */
  @Override
  public Flown fly(Input in, AppendDeadline deadline, String shownStream) throws SQLException {
    boolean held = Thread.interrupted();
    try {
      Outcome outcome = await(batcher.submit(in, deadline), deadline, shownStream);
      return flown(outcome, in, deadline, shownStream);
    } finally {
      if (held) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Waits for {@code pending}; leaves while it is queued, as the class javadoc describes. */
  private static Outcome await(
      Future<Outcome> pending, AppendDeadline deadline, String shownStream) {
    boolean interrupted = false;
    boolean taken = false;
    try {
      while (true) {
        try {
          return taken || deadline.millis() == 0L
              ? pending.get()
              : pending.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupt) {
          interrupted = true;
          if (pending.cancel(false)) {
            throw AppendGaveUp.interrupted(interrupt, shownStream, WAITING_FOR);
          }
          taken = true;
        } catch (TimeoutException expired) {
          if (pending.cancel(false)) {
            throw AppendGaveUp.expired(deadline, shownStream, WAITING_FOR);
          }
          taken = true;
        } catch (ExecutionException e) {
          // The batcher completes every append with an outcome, never exceptionally.
          throw new IllegalStateException("An append's outcome is missing", e.getCause());
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * The append's outcome as {@link AppendPath#fly} returns it: a stored or refused flight, or the
   * exception a single-flight append throws for it, or for an append the batcher ended, the
   * exception of {@link #ended}.
   */
  Flown flown(Outcome outcome, Input in, AppendDeadline deadline, String shownStream)
      throws SQLException {
    if (outcome.failure() instanceof SQLException failure) {
      RuntimeException mapped = PostgresAppendFailures.ofAppend(failure, in, shownStream);
      if (mapped != null) {
        throw mapped;
      }
      throw failure;
    }
    if (outcome.ended() != null) {
      throw ended(outcome, deadline, shownStream);
    }
    Decided decided = outcome.decided();
    return switch (decided.decision()) {
      case STORED -> new Flown(outcome.last(), null);
      case KEY_BUSY -> new Flown(OptionalLong.empty(), Refused.KEY_BUSY);
      case KEY_CLAIMED -> new Flown(OptionalLong.empty(), Refused.KEY_CLAIMED);
      case FENCE_BUSY -> new Flown(OptionalLong.empty(), Refused.FENCE_BUSY);
      case NOT_FORWARD -> throw new SagaForwardFencedException(in.forwardOf());
      case VERSION_CONFLICT ->
          throw PostgresAppendFailures.versionConflict(in.stream(), in.expected(), decided.head());
    };
  }

  /**
   * The exception of an append the batcher ended, as the class javadoc describes. Made on the
   * caller's thread, so that every caller gets an exception of its own, with its own stack.
   */
  static EventStoreException ended(Outcome outcome, AppendDeadline deadline, String shownStream) {
    Ended ended = outcome.ended();
    if (ended == Ended.EXPIRED) {
      return AppendGaveUp.expired(deadline, shownStream, WAITING_FOR);
    }
    String state =
        ended == Ended.CLOSED || ended == Ended.STOPPED ? NOT_TAKING_APPENDS : BATCHER_FAILED;
    return new EventStoreException(
        ended.message, new SQLException(ended.message, state, outcome.cause()));
  }

  /** Closes the batcher ({@link AppendBatcher#close()}). */
  @Override
  public void close() {
    batcher.close();
  }
}
