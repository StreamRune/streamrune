package org.streamrune.micronaut;

import jakarta.annotation.PreDestroy;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.streamrune.postgres.PostgresAppendSignal;

/**
 * Closes the {@link PostgresAppendSignal} that {@link StreamRuneMicronautModule#appendSignal}
 * produces when the context shuts down: its listener stops and its {@code LISTEN} pool closes.
 * Micronaut closes no bean a {@code @Factory} method produces, and {@code @Bean(preDestroy =
 * "close")} names a method of the declared type, which {@code AppendSignal} has none of; the
 * factory method hands the signal it builds to this bean, created before it and so destroyed after
 * it.
 */
@Singleton
public class AppendSignalCloser {

  private final List<PostgresAppendSignal> signals = new CopyOnWriteArrayList<>();

  /** Closes {@code signal} with the context. */
  void closeWithTheContext(PostgresAppendSignal signal) {
    signals.add(signal);
  }

  /** Closes every signal handed over; each close is idempotent. */
  @PreDestroy
  public void close() {
    signals.forEach(PostgresAppendSignal::close);
  }
}
