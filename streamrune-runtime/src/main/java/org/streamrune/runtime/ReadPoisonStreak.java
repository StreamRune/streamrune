package org.streamrune.runtime;

import org.streamrune.core.Internal;
import org.streamrune.core.types.GlobalOffset;

/**
 * The count of consecutive deterministic read-poison failures at one checkpoint that a subscription
 * keeps against its read-poison bound. A failure at the checkpoint of the streak extends it, a
 * failure at another checkpoint starts a new streak of one, and a failure that {@link
 * ReadPoisonClassifier} does not prove deterministic ends it, as does {@link #reset()}. A bound of
 * {@code 0} disables it: no failure is counted and none is terminal.
 *
 * <p>Not thread-safe: its fields are plain. Each owner confines it to the one thread, or the one
 * lock, that reads the event store for it. The owner keeps the terminal action itself (recording
 * the error, stopping, logging and throwing).
 *
 * @hidden
 */
@Internal
public final class ReadPoisonStreak {

  private final int bound;
  private GlobalOffset checkpoint;
  private int failures;

  /**
   * A streak that turns terminal at {@code bound} consecutive failures.
   *
   * @param bound the consecutive deterministic failures at one checkpoint that are terminal; a
   *     value of {@code 0} or below disables the bound
   */
  public ReadPoisonStreak(int bound) {
    this.bound = Math.max(0, bound);
  }

  /**
   * Records one failed read at {@code checkpoint}.
   *
   * @param subscriptionName the name the terminal exception carries
   * @param checkpoint the checkpoint the read started from
   * @param readError the read's failure
   * @return the terminal exception when this failure reaches the bound, otherwise {@code null}
   */
  public ProjectionReadPoisonException record(
      String subscriptionName, GlobalOffset checkpoint, Throwable readError) {
    if (bound == 0 || !ReadPoisonClassifier.isDeterministicReadPoison(readError)) {
      reset();
      return null;
    }
    if (!checkpoint.equals(this.checkpoint)) {
      this.checkpoint = checkpoint;
      failures = 0;
    }
    failures++;
    if (failures < bound) {
      return null;
    }
    return new ProjectionReadPoisonException(subscriptionName, failures, readError);
  }

  /** Ends the streak: the next deterministic failure starts a new one. */
  public void reset() {
    checkpoint = null;
    failures = 0;
  }

  /**
   * The failures of the current streak.
   *
   * @return the consecutive deterministic failures at the checkpoint of the streak, {@code 0} when
   *     there is none
   */
  public int failures() {
    return failures;
  }
}
