package org.streamrune.spring;

import java.util.ArrayList;
import java.util.List;
import org.springframework.context.SmartLifecycle;
import org.streamrune.postgres.PostgresAppendSignal;

/**
 * Starts the {@link PostgresAppendSignal} that {@link
 * StreamRuneAutoConfiguration#streamRuneAppendSignal} builds with the runners, and closes it when
 * the context stops. Wiring, not API: public only because the bean method's signature names it.
 *
 * <p>The bean method builds the signal, which opens nothing, and hands it here. In its {@link
 * #PHASE}, just before the runners', the signal opens its {@code LISTEN} pool and starts its
 * listener; a signal built after that starts when it is handed over. A refresh that fails before
 * the lifecycle beans start thus leaves no listener and no {@code LISTEN} session behind. It stops
 * after the runners.
 */
public final class AppendSignalLifecycle implements SmartLifecycle {

  /** One below {@link RunnerLifecycle#PHASE}: starts before the runners and stops after them. */
  public static final int PHASE = RunnerLifecycle.PHASE - 1;

  private final List<PostgresAppendSignal> signals = new ArrayList<>();
  private boolean running;
  private boolean stopped;

  /** Creates the lifecycle; the framework's bean. */
  public AppendSignalLifecycle() {
    // Signals are handed over by the bean method that builds them.
  }

  /** Starts {@code signal} with the runners, or at once once they are started, and closes it. */
  synchronized void manage(PostgresAppendSignal signal) {
    if (stopped) {
      signal.close();
      return;
    }
    signals.add(signal);
    if (running) {
      signal.start();
    }
  }

  @Override
  public synchronized void start() {
    if (running || stopped) {
      return;
    }
    running = true;
    signals.forEach(PostgresAppendSignal::start);
  }

  /** Closes every signal handed over; a closed signal cannot be started again. */
  @Override
  public synchronized void stop() {
    running = false;
    stopped = true;
    signals.forEach(PostgresAppendSignal::close);
  }

  @Override
  public synchronized boolean isRunning() {
    return running;
  }

  @Override
  public int getPhase() {
    return PHASE;
  }
}
