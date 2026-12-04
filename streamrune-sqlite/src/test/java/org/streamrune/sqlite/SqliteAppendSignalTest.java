package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The wait and the signal of {@link SqliteAppendSignal}, alone and against each other. */
class SqliteAppendSignalTest {

  private static final Duration LONG = Duration.ofSeconds(20);

  private final SqliteAppendSignal signal = new SqliteAppendSignal();

  @Test
  void everySignalChangesTheValue() {
    long before = signal.current();
    signal.signal();
    long after = signal.current();
    signal.signal();

    assertThat(after).isNotEqualTo(before);
    assertThat(signal.current()).isNotEqualTo(after).isNotEqualTo(before);
  }

  @Test
  void aValueThatChangedBeforeTheWaitEndsItAtOnce() throws Exception {
    long seen = signal.current();
    signal.signal();

    assertThat(signal.awaitChange(seen, Duration.ZERO)).isTrue();
    assertThat(signal.awaitChange(seen, LONG)).isTrue();
    assertThat(signal.waiters()).isZero();
  }

  @Test
  void theTimeoutEndsAWaitWithoutASignal() throws Exception {
    long seen = signal.current();
    long start = System.nanoTime();

    assertThat(signal.awaitChange(seen, Duration.ofMillis(30))).isFalse();

    assertThat(System.nanoTime() - start).isGreaterThanOrEqualTo(30_000_000L);
    assertThat(signal.awaitChange(seen, Duration.ZERO)).isFalse();
    assertThat(signal.awaitChange(seen, Duration.ofMillis(-1))).isFalse();
    assertThat(signal.waiters()).isZero();
  }

  @Test
  void aTimeoutBeyondWhatNanosecondsHoldIsALongWait() throws Exception {
    Thread waiting = Thread.ofVirtual().start(() -> awaitQuietly(Duration.ofDays(400_000)));
    awaitWaiters(1);

    signal.signal();

    assertThat(waiting.join(LONG)).isTrue();
  }

  @Test
  void aSignalEndsEveryWait() throws Exception {
    List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      threads.add(Thread.ofVirtual().start(() -> awaitQuietly(LONG)));
      threads.add(Thread.ofPlatform().start(() -> awaitQuietly(LONG)));
    }
    awaitWaiters(6);

    signal.signal();

    for (Thread thread : threads) {
      assertThat(thread.join(LONG)).isTrue();
    }
    assertThat(signal.waiters()).isZero();
  }

  @Test
  void anInterruptBeforeTheWaitEndsItEvenWhenTheValueChanged() {
    long seen = signal.current();
    signal.signal();
    Thread.currentThread().interrupt();

    assertThatThrownBy(() -> signal.awaitChange(seen, LONG))
        .isInstanceOf(InterruptedException.class);
    assertThat(Thread.interrupted()).isFalse();
    assertThat(signal.waiters()).isZero();
  }

  @Test
  void anInterruptDuringTheWaitEndsIt() throws Exception {
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    Thread waiting =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    signal.awaitChange(signal.current(), LONG);
                  } catch (InterruptedException e) {
                    thrown.set(e);
                  }
                });
    awaitWaiters(1);

    waiting.interrupt();

    assertThat(waiting.join(LONG)).isTrue();
    assertThat(thrown.get()).isInstanceOf(InterruptedException.class);
    assertThat(signal.waiters()).isZero();
  }

  /** A permit left over from another park, or none of the waiter's own, is no change. */
  @Test
  void aSpuriousUnparkDoesNotEndTheWait() throws Exception {
    Thread waiting = Thread.ofVirtual().start(() -> awaitQuietly(LONG));
    awaitWaiters(1);

    for (int i = 0; i < 100; i++) {
      java.util.concurrent.locks.LockSupport.unpark(waiting);
      Thread.yield();
    }

    assertThat(signal.waiters()).isEqualTo(1);
    signal.signal();
    assertThat(waiting.join(LONG)).isTrue();
  }

  /**
   * Two threads hand a turn back and forth, each signal given while the other is somewhere between
   * its look at the value and its park: a signal lost there would end a wait by its timeout.
   */
  @Test
  void noSignalIsLostBetweenTheLookAndThePark() throws Exception {
    SqliteAppendSignal ping = new SqliteAppendSignal();
    SqliteAppendSignal pong = new SqliteAppendSignal();
    int rounds = 20_000;
    AtomicReference<String> lost = new AtomicReference<>();
    Thread other =
        Thread.ofPlatform()
            .start(
                () -> {
                  for (int i = 0; i < rounds; i++) {
                    if (!awaitOrReport(ping, i, lost)) {
                      return;
                    }
                    pong.signal();
                  }
                });
    for (int i = 0; i < rounds && lost.get() == null; i++) {
      ping.signal();
      if (!awaitOrReport(pong, i, lost)) {
        break;
      }
    }
    other.join(LONG);

    assertThat(lost.get()).isNull();
  }

  private static boolean awaitOrReport(
      SqliteAppendSignal turn, long seen, AtomicReference<String> lost) {
    try {
      if (turn.awaitChange(seen, Duration.ofSeconds(5))) {
        return true;
      }
      lost.compareAndSet(null, "round " + seen + " timed out");
    } catch (InterruptedException e) {
      lost.compareAndSet(null, e.toString());
    }
    return false;
  }

  static Stream<Throwable> failures() {
    return Stream.of(
        new IllegalStateException("injected"),
        new StackOverflowError("injected"),
        new OutOfMemoryError("injected"),
        new NoClassDefFoundError("injected"));
  }

  @ParameterizedTest
  @MethodSource("failures")
  void aSignalNeverThrowsWhatTheWakingOfAThreadThrows(Throwable failure) throws Exception {
    Consumer<Thread> failing =
        thread -> {
          if (failure instanceof Error error) {
            throw error;
          }
          throw (RuntimeException) failure;
        };
    SqliteAppendSignal broken = new SqliteAppendSignal(failing);
    Thread waiting =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    broken.awaitChange(0, LONG);
                  } catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                  }
                });
    while (broken.waiters() == 0) {
      Thread.onSpinWait();
    }

    assertThatCode(broken::signal).doesNotThrowAnyException();

    assertThat(broken.current()).isEqualTo(1);
    waiting.interrupt();
    assertThat(waiting.join(LONG)).isTrue();
  }

  private void awaitQuietly(Duration timeout) {
    try {
      signal.awaitChange(signal.current(), timeout);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
  }

  private void awaitWaiters(int count) throws InterruptedException {
    long deadline = System.nanoTime() + LONG.toNanos();
    while (signal.waiters() != count) {
      assertThat(System.nanoTime()).as("%d threads wait", count).isLessThan(deadline);
      Thread.sleep(1);
    }
  }
}
