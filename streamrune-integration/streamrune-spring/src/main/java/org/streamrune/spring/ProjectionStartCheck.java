package org.streamrune.spring;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.ScheduledProjectionRunner;

/**
 * Checks the framework's two projection runners before either of them starts: an application whose
 * external-effect projection would begin on history without a stated start does not start, and
 * neither runner asks for a lease or processes an event.
 */
final class ProjectionStartCheck implements SmartLifecycle {

  /** One below {@link RunnerLifecycle#PHASE}: a lower phase starts first. */
  static final int PHASE = RunnerLifecycle.PHASE - 1;

  private final ObjectProvider<MultiProjectionRunner> continuous;
  private final ObjectProvider<ScheduledProjectionRunner> scheduled;
  private volatile boolean running;

  /**
   * Creates the check.
   *
   * @param continuous the framework's continuous runner; empty without one
   * @param scheduled the framework's scheduled runner; empty without one
   */
  ProjectionStartCheck(
      ObjectProvider<MultiProjectionRunner> continuous,
      ObjectProvider<ScheduledProjectionRunner> scheduled) {
    this.continuous = continuous;
    this.scheduled = scheduled;
  }

  @Override
  public void start() {
    continuous.ifAvailable(MultiProjectionRunner::requireStatedStarts);
    scheduled.ifAvailable(ScheduledProjectionRunner::requireStatedStarts);
    running = true;
  }

  @Override
  public void stop() {
    running = false;
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  @Override
  public int getPhase() {
    return PHASE;
  }
}
