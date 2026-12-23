package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.postgres.PostgresAppendSignal;
import org.streamrune.runtime.PushListenerAware.PushListenerState;

/** The framework's append signal starts with the lifecycle, not when the bean method builds it. */
class AppendSignalLifecycleTest {

  private static PostgresAppendSignal signal() {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl("jdbc:postgresql://127.0.0.1:1/none");
    return PostgresAppendSignal.builder().dataSource(dataSource).build();
  }

  @Test
  void startsTheSignalsWithTheRunnersAndClosesThemAfter() {
    var lifecycle = new AppendSignalLifecycle();
    var early = signal();
    lifecycle.manage(early);
    assertThat(early.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
    assertThat(lifecycle.isRunning()).isFalse();

    lifecycle.start();
    assertThat(lifecycle.isRunning()).isTrue();
    assertThat(early.pushListenerState()).isNotEqualTo(PushListenerState.STOPPED);
    var late = signal();
    lifecycle.manage(late);
    assertThat(late.pushListenerState()).isNotEqualTo(PushListenerState.STOPPED);
    lifecycle.start(); // once

    lifecycle.stop();
    assertThat(lifecycle.isRunning()).isFalse();
    assertThat(early.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
    assertThat(late.pushListenerState()).isEqualTo(PushListenerState.STOPPED);
    lifecycle.start(); // a stopped lifecycle does not start again
    assertThat(lifecycle.isRunning()).isFalse();

    var afterStop = signal();
    lifecycle.manage(afterStop);
    assertThatThrownBy(afterStop::start).isInstanceOf(IllegalStateException.class);
    assertThat(lifecycle.getPhase()).isLessThan(RunnerLifecycle.PHASE);
  }
}
