package org.streamrune.micronaut;

import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.List;
import org.streamrune.postgres.PostgresAppendSignal;

/**
 * Starts the {@link PostgresAppendSignal} that {@link StreamRuneMicronautModule#appendSignal}
 * builds with the runners, and closes it when the context shuts down. Wiring, not API: public only
 * because the factory method's signature names it.
 *
 * <p>The factory method builds the signal, which opens nothing, and hands it here. On the {@link
 * StartupEvent}, in the tier of the runners, the signal opens its {@code LISTEN} pool and starts
 * its listener; a signal built after that event starts when it is handed over. Every startup check
 * except {@link SagaParallelismStartupCheck}, which reads the built saga runners and comes last,
 * runs before that tier. A start that one of them refuses thus leaves no listener and no {@code
 * LISTEN} session behind, although Micronaut destroys no bean of a context whose start threw.
 * Micronaut closes no bean a {@code @Factory} method produces, and {@code @Bean(preDestroy =
 * "close")} names a method of the declared type, which {@code AppendSignal} has none of: this bean,
 * created before the signal and so destroyed after it, closes it.
 */
@Singleton
public class AppendSignalLifecycle
    implements ApplicationEventListener<StartupEvent>, AutoCloseable, Ordered {

  private final List<PostgresAppendSignal> signals = new ArrayList<>();
  private boolean started;
  private boolean closed;

  /** Creates the lifecycle bean. The factory hands it the signals later. */
  public AppendSignalLifecycle() {}

  /** Starts {@code signal} with the runners, or at once once they are started, and closes it. */
  synchronized void manage(PostgresAppendSignal signal) {
    if (closed) {
      signal.close();
      return;
    }
    signals.add(signal);
    if (started) {
      signal.start();
    }
  }

  /** The signals handed over; for tests. */
  synchronized List<PostgresAppendSignal> signals() {
    return List.copyOf(signals);
  }

  // The tier of StreamRuneLifecycle: after the startup checks (900-1050), before
  // SagaParallelismStartupCheck, which comes last.
  @Override
  public int getOrder() {
    return 1100;
  }

  @Override
  public synchronized void onApplicationEvent(StartupEvent event) {
    if (started || closed) {
      return;
    }
    started = true;
    signals.forEach(PostgresAppendSignal::start);
  }

  /** Closes every signal handed over; each close is idempotent. */
  @PreDestroy
  @Override
  public synchronized void close() {
    closed = true;
    signals.forEach(PostgresAppendSignal::close);
  }
}
