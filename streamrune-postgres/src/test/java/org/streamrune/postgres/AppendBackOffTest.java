package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StoreBusyException;

/** The sleeps of an append that waits for a lock another transaction holds. */
@Timeout(30)
class AppendBackOffTest {

  private static final String KEY = "its idempotency key";

  private static final AppendDeadline NONE = AppendDeadline.start(StatementTimeout.DISABLED);

  private final List<Duration> sleeps = new ArrayList<>();

  @AfterEach
  void noInterruptIsLeft() {
    Thread.interrupted();
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4, 5})
  void theSleepsDoubleFrom1To50ms_jitteredDownToHalf(long seed) {
    AppendBackOff backOff = new AppendBackOff(NONE, new Random(seed), sleeps::add);

    for (int n = 0; n < 200; n++) {
      backOff.pause(KEY, "s");
    }

    assertThat(sleeps).hasSize(200);
    for (int n = 0; n < sleeps.size(); n++) {
      double full = Math.min(Math.pow(2, n), 50) * 1_000_000;
      assertThat((double) sleeps.get(n).toNanos())
          .as("sleep %d", n)
          .isBetween(full / 2 - 1, full + 1);
    }
  }

  @Test
  void theJitterReachesBothEnds() {
    pausesWith(0.0, 8);
    assertThat(millis()).containsExactly(0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 25.0, 25.0);
    sleeps.clear();
    pausesWith(Math.nextDown(1.0), 8);
    assertThat(millis())
        .allSatisfy(ms -> assertThat(ms).isLessThanOrEqualTo(50.0))
        .last()
        .satisfies(ms -> assertThat(ms).isGreaterThan(49.9));
  }

  private void pausesWith(double jitter, int count) {
    AppendBackOff backOff = new AppendBackOff(NONE, always(jitter), sleeps::add);
    for (int n = 0; n < count; n++) {
      backOff.pause(KEY, "s");
    }
  }

  private List<Double> millis() {
    return sleeps.stream().map(sleep -> sleep.toNanos() / 1e6).toList();
  }

  private static RandomGenerator always(double jitter) {
    return new RandomGenerator() {
      @Override
      public long nextLong() {
        throw new UnsupportedOperationException();
      }

      @Override
      public double nextDouble() {
        return jitter;
      }
    };
  }

  /**
   * The sleep ends at the deadline, and the append that then has no time left gives up.
   *
   * <p>The bounds read the clock only on the side that time cannot move against: a sleep is never
   * longer than the time that was left before its pause began, and never shorter than the jittered
   * sleep or the time still left once it begins, whichever is less. A stalled thread moves neither
   * bound past the other.
   */
  @Test
  void noSleepEndsPastTheDeadline() {
    long start = System.nanoTime();
    AppendDeadline deadline = AppendDeadline.start(StatementTimeout.of(Duration.ofMillis(60)));
    long[] leftBeforeThePause = new long[1];
    AppendBackOff backOff =
        new AppendBackOff(
            deadline,
            always(Math.nextDown(1.0)),
            sleep -> {
              long unclipped = fullJitterSleep(sleeps.size());
              assertThat(sleep.toNanos())
                  .as("sleep %d", sleeps.size())
                  .isLessThanOrEqualTo(leftBeforeThePause[0])
                  .isGreaterThanOrEqualTo(Math.min(unclipped, deadline.remainingNanos()));
              sleeps.add(sleep);
              AppendBackOff.sleep(sleep);
            });

    Throwable thrown =
        catchThrowable(
            () -> {
              while (true) {
                leftBeforeThePause[0] = deadline.remainingNanos();
                backOff.pause("its saga's fence lock", "test:x");
              }
            });

    assertThat(thrown)
        .isExactlyInstanceOf(StoreBusyException.class)
        .hasMessage(
            "Append to stream 'test:x' gave up after 60 ms waiting for its saga's fence lock")
        .cause()
        .isExactlyInstanceOf(SQLTimeoutException.class)
        .hasFieldOrPropertyWithValue("SQLState", "57014")
        .hasNoCause();
    assertThat(deadline.expired()).isTrue();
    assertThat(Duration.ofNanos(System.nanoTime() - start))
        .as("the append gave up no earlier than its deadline")
        .isGreaterThanOrEqualTo(Duration.ofMillis(60));
    assertThat(sleeps.stream().mapToLong(Duration::toNanos).sum())
        .as("the sleeps together fit in the deadline")
        .isLessThanOrEqualTo(Duration.ofMillis(60).toNanos());
  }

  /** The {@code n}th sleep, counted from 0, when the jitter is at its top end. */
  private static long fullJitterSleep(int n) {
    long full = Math.min(1_000_000L << Math.min(n, 6), 50_000_000L);
    return full / 2 + (long) (Math.nextDown(1.0) * (full / 2));
  }

  @Test
  void anExpiredDeadlineSleepsNotAtAll() throws Exception {
    AppendDeadline deadline = AppendDeadline.start(StatementTimeout.of(Duration.ofMillis(1)));
    Thread.sleep(5);

    assertThatThrownBy(
            () -> new AppendBackOff(deadline, new Random(1), sleeps::add).pause(KEY, "test:x"))
        .isExactlyInstanceOf(StoreBusyException.class)
        .hasMessage("Append to stream 'test:x' gave up after 1 ms waiting for its idempotency key");
    assertThat(sleeps).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anInterruptEndsTheSleep(boolean virtual) throws Exception {
    Throwable[] thrown = new Throwable[1];
    boolean[] flag = new boolean[1];
    Runnable waiting =
        () -> {
          AppendBackOff backOff =
              new AppendBackOff(
                  NONE, new Random(1), _ -> AppendBackOff.sleep(Duration.ofSeconds(30)));
          thrown[0] = catchThrowable(() -> backOff.pause(KEY, "test:x"));
          flag[0] = Thread.currentThread().isInterrupted();
        };
    Thread thread =
        virtual ? Thread.ofVirtual().start(waiting) : Thread.ofPlatform().start(waiting);

    thread.interrupt();

    assertThat(thread.join(Duration.ofSeconds(10))).isTrue();
    assertThat(thrown[0])
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Append to stream 'test:x' was interrupted waiting for its idempotency key")
        .cause()
        .isExactlyInstanceOf(SQLTimeoutException.class)
        .hasFieldOrPropertyWithValue("SQLState", "57014")
        .hasCauseExactlyInstanceOf(InterruptedException.class);
    assertThat(flag[0]).as("the interrupt is kept").isTrue();
  }

  /** Whatever the sleep makes of it, a set interrupt status ends the wait. */
  @Test
  void aThreadThatIsAlreadyInterruptedDoesNotWait() {
    Thread.currentThread().interrupt();

    assertThatThrownBy(() -> new AppendBackOff(NONE, new Random(1), sleeps::add).pause(KEY, "s"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Append to stream 's' was interrupted waiting for its idempotency key");
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
  }
}
