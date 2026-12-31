package org.streamrune.spring;

import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;
import org.streamrune.runtime.BackgroundStop;

/**
 * Asks every background loop the framework stops to stop, one phase before the first of them is
 * waited for. Each loop's stop timeout counts from there, so loops that hang take one stop timeout
 * together. Their own lifecycle beans then wait for them, and the leadership closes after that.
 */
final class BackgroundStopLifecycle implements SmartLifecycle {

  private final ObjectProvider<RunnerLifecycle> runners;
  private final ObjectProvider<SagaCompensationRetryLifecycle> compensationRetries;
  private volatile boolean running;

  BackgroundStopLifecycle(
      ObjectProvider<RunnerLifecycle> runners,
      ObjectProvider<SagaCompensationRetryLifecycle> compensationRetries) {
    this.runners = runners;
    this.compensationRetries = compensationRetries;
  }

  @Override
  public void start() {
    running = true;
  }

  @Override
  public void stop() {
    running = false;
    List<AutoCloseable> loops = new ArrayList<>();
    runners.stream()
        .filter(RunnerLifecycle::isRunning)
        .forEach(runner -> loops.add(runner.backgroundLoop()));
    compensationRetries.stream().forEach(retry -> loops.addAll(retry.sweepers()));
    BackgroundStop.askToStop(loops);
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  @Override
  public int getPhase() {
    return RunnerLifecycle.PHASE + 1;
  }
}
