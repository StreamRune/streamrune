package org.streamrune.test;

import org.streamrune.core.StopSignal;

/**
 * A {@link StopSignal} for the contract suites' retention cases: it answers "go on" to its first
 * {@code allowed} consultations and "stop" to every later one, and counts them.
 */
final class StopAfterConsultations implements StopSignal {

  private final int allowed;
  private int consulted;

  /**
   * Creates a signal that lets {@code allowed} batches start.
   *
   * @param allowed the consultations answered with "go on"; {@code 0} stops before the first batch
   */
  StopAfterConsultations(int allowed) {
    this.allowed = allowed;
  }

  @Override
  public boolean stopRequested() {
    consulted++;
    return consulted > allowed;
  }

  /** The number of times the store consulted this signal. */
  int consulted() {
    return consulted;
  }
}
