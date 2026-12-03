package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.test.RecordingStreamRuneMetrics;

@Timeout(30)
class AppendPermitsTest {

  private static final StatementTimeout SHORT = StatementTimeout.of(Duration.ofMillis(50));

  private static AppendDeadline unbounded() {
    return AppendDeadline.start(StatementTimeout.DISABLED);
  }

  @Test
  void fifo() throws Exception {
    AppendPermits permits = new AppendPermits(1, StreamRuneMetrics.NOOP);
    permits.acquire(unbounded(), "s");
    List<Integer> order = new CopyOnWriteArrayList<>();
    List<Thread> waiters = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      int number = i;
      waiters.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    permits.acquire(unbounded(), "s");
                    order.add(number);
                    permits.release();
                  }));
      await().until(() -> permits.waiting() == number + 1);
    }

    permits.release();

    for (Thread waiter : waiters) {
      waiter.join();
    }
    assertThat(order).containsExactly(0, 1, 2, 3, 4, 5, 6, 7);
    assertThat(permits.available()).isEqualTo(1);
  }

  @Test
  void deadlineExpires_throwsEventStoreException() {
    AppendPermits permits = new AppendPermits(1, StreamRuneMetrics.NOOP);
    permits.acquire(unbounded(), "s");
    AppendDeadline deadline = AppendDeadline.start(SHORT);

    assertThatThrownBy(() -> permits.acquire(deadline, "x"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Append to stream 'x' gave up after 50 ms waiting for an append permit")
        .hasNoCause();
    assertThat(deadline.expired()).isTrue();

    permits.release();
    assertThat(permits.available()).isEqualTo(1);
  }

  @Test
  void anExpiredDeadline_takesNoFreePermit() {
    AppendPermits permits = new AppendPermits(1, StreamRuneMetrics.NOOP);
    AppendDeadline deadline = AppendDeadline.start(SHORT);
    await().until(deadline::expired);

    assertThatThrownBy(() -> permits.acquire(deadline, "x"))
        .isExactlyInstanceOf(EventStoreException.class);
    assertThat(permits.available()).isEqualTo(1);
  }

  @Test
  void aDisabledBound_hasNoDeadline() {
    AppendDeadline deadline = unbounded();

    assertThat(deadline.remainingNanos()).isEqualTo(Long.MAX_VALUE);
    assertThat(deadline.expired()).isFalse();
  }

  @Test
  void aDeadline_countsDownToZero() {
    AppendDeadline deadline = AppendDeadline.start(SHORT);

    assertThat(deadline.remainingNanos()).isPositive().isLessThanOrEqualTo(50_000_000L);
    await().until(deadline::expired);
    assertThat(deadline.remainingNanos()).isZero();
  }

  @Test
  void interrupt_restoresTheFlagAndThrows() throws Exception {
    AppendPermits permits = new AppendPermits(1, StreamRuneMetrics.NOOP);
    permits.acquire(unbounded(), "s");
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    AtomicReference<Boolean> flag = new AtomicReference<>();
    Thread waiter =
        Thread.ofVirtual()
            .start(
                () -> {
                  thrown.set(catchThrowable(() -> permits.acquire(unbounded(), "x")));
                  flag.set(Thread.currentThread().isInterrupted());
                });
    await().until(() -> permits.waiting() == 1);

    waiter.interrupt();
    waiter.join();

    assertThat(thrown.get())
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Append to stream 'x' was interrupted waiting for an append permit")
        .hasCauseExactlyInstanceOf(InterruptedException.class);
    assertThat(flag.get()).isTrue();
    permits.release();
    assertThat(permits.available()).isEqualTo(1);
  }

  /** Only a wait is interruptible: a thread that carries the flag appends when a permit is free. */
  @Test
  void anInterruptedThread_getsAFreePermit() {
    AppendPermits permits = new AppendPermits(1, StreamRuneMetrics.NOOP);
    Thread.currentThread().interrupt();
    try {
      permits.acquire(unbounded(), "x");

      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(permits.available()).isZero();
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void releaseAfterFailure_leavesAllPermits() throws Exception {
    AppendPermits permits = new AppendPermits(4, StreamRuneMetrics.NOOP);
    List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < 32; i++) {
      int number = i;
      threads.add(
          Thread.ofVirtual()
              .start(
                  () -> {
                    permits.acquire(unbounded(), "s");
                    try {
                      if (number % 2 == 0) {
                        throw new AssertionError("the append failed");
                      }
                    } catch (AssertionError _) {
                      // what the append's caller sees
                    } finally {
                      permits.release();
                    }
                  }));
    }
    for (Thread thread : threads) {
      thread.join();
    }

    assertThat(permits.available()).isEqualTo(4);
  }

  @Test
  void recordsTheWait() {
    RecordingStreamRuneMetrics metrics = new RecordingStreamRuneMetrics();
    AppendPermits permits = new AppendPermits(1, metrics);

    permits.acquire(unbounded(), "s");
    assertThat(metrics.count(MetricNames.EVENTS_APPEND_PERMIT_WAIT)).isEqualTo(1);

    catchThrowable(() -> permits.acquire(AppendDeadline.start(SHORT), "x"));
    assertThat(metrics.samples(MetricNames.EVENTS_APPEND_PERMIT_WAIT)).hasSize(2);
    assertThat(metrics.samples(MetricNames.EVENTS_APPEND_PERMIT_WAIT).getLast().value())
        .as("the wait that gave up is recorded with its length")
        .isGreaterThanOrEqualTo(40_000_000L);
  }

  @Test
  void throwingMetrics_doNotFailTheAppend() {
    AppendPermits permits = new AppendPermits(1, throwing(new IllegalStateException("registry")));

    assertThatCode(() -> permits.acquire(unbounded(), "s")).doesNotThrowAnyException();
    assertThat(permits.available()).isZero();
  }

  /** The guard lets a {@link VirtualMachineError} out; the permit is not lost with it. */
  @Test
  void aFatalMetricsError_givesThePermitBack() {
    Error fatal = new OutOfMemoryError("injected");
    AppendPermits permits = new AppendPermits(1, throwing(fatal));

    assertThatThrownBy(() -> permits.acquire(unbounded(), "s")).isSameAs(fatal);
    assertThat(permits.available()).isEqualTo(1);
  }

  private static StreamRuneMetrics throwing(Throwable failure) {
    return new StreamRuneMetrics() {
      @Override
      public void recordAppendPermitWait(Duration wait) {
        if (failure instanceof Error error) {
          throw error;
        }
        throw (RuntimeException) failure;
      }
    };
  }
}
