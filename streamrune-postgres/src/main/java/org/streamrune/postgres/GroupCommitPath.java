package org.streamrune.postgres;

import java.sql.SQLException;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.saga.SagaForwardFencedException;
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
 */
final class GroupCommitPath implements AppendPath {

  /** What a queued append waits for, in a message. */
  private static final String WAITING_FOR = "its batch";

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
   * @throws org.streamrune.core.EventStoreException if the store is closed, or the caller left
   *     while the append was queued ({@link AppendGaveUp})
   */
  @Override
  public Flown fly(Input in, AppendDeadline deadline, String shownStream) throws SQLException {
    boolean held = Thread.interrupted();
    try {
      Outcome outcome = await(batcher.submit(in, deadline), deadline, shownStream);
      if (outcome.ended() == AppendBatcher.Ended.EXPIRED) {
        throw AppendGaveUp.expired(deadline, shownStream, WAITING_FOR);
      }
      return flown(outcome, in, shownStream);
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
   * exception a single-flight append throws for it.
   */
  Flown flown(Outcome outcome, Input in, String shownStream) throws SQLException {
    if (outcome.failure() instanceof SQLException failure) {
      RuntimeException mapped = PostgresAppendFailures.ofAppend(failure, in, shownStream);
      if (mapped != null) {
        throw mapped;
      }
      throw failure;
    }
    if (outcome.ended() != null) {
      // Made here, on the caller's thread: an exception of its own, with its own stack.
      throw new EventStoreException(outcome.ended().message, outcome.cause());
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

  /** Closes the batcher ({@link AppendBatcher#close()}). */
  @Override
  public void close() {
    batcher.close();
  }
}
