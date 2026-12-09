package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** The notifications of a hybrid subscription as the append signal its polling thread waits on. */
class NotificationSignalTest {

  private final NotificationSignal signal = new NotificationSignal();

  @Test
  void eachNotificationChangesTheValue() {
    long before = signal.current();

    signal.signal();
    signal.signal();

    assertThat(signal.current()).isEqualTo(before + 2);
  }

  @Test
  void aWaitReturnsAtOnceWhenANotificationCameAfterTheValueWasTaken() throws Exception {
    long seen = signal.current();
    signal.signal();

    assertThat(signal.awaitChange(seen, Duration.ofHours(1))).isTrue();
  }

  @Test
  void aWaitWithoutANotificationEndsAtItsTimeout() throws Exception {
    long seen = signal.current();

    assertThat(signal.awaitChange(seen, Duration.ofMillis(20))).isFalse();
    assertThat(signal.awaitChange(seen, Duration.ZERO)).isFalse();
  }

  @Test
  void aNotificationFromAnotherThreadEndsTheWait() throws Exception {
    long seen = signal.current();
    Thread notifier =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    Thread.sleep(50);
                  } catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                  }
                  signal.signal();
                });

    assertThat(signal.awaitChange(seen, Duration.ofSeconds(20))).isTrue();
    notifier.join();
  }

  @Test
  void anInterruptBeforeTheWaitEndsIt_andIsCleared() {
    long seen = signal.current();
    signal.signal();
    Thread.currentThread().interrupt();

    assertThatThrownBy(() -> signal.awaitChange(seen, Duration.ofHours(1)))
        .isInstanceOf(InterruptedException.class);
    assertThat(Thread.interrupted()).isFalse();
  }

  @Test
  void anInterruptDuringTheWaitEndsIt() throws Exception {
    long seen = signal.current();
    AtomicBoolean interrupted = new AtomicBoolean();
    Thread waiter =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    signal.awaitChange(seen, Duration.ofHours(1));
                  } catch (InterruptedException _) {
                    interrupted.set(true);
                  }
                });
    while (waiter.getState() != Thread.State.WAITING
        && waiter.getState() != Thread.State.TIMED_WAITING) {
      Thread.sleep(5);
    }

    waiter.interrupt();
    waiter.join(20_000);

    assertThat(interrupted).isTrue();
  }
}
