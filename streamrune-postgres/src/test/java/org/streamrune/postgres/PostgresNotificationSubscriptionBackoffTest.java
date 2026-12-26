package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.RepeatedTest;

/**
 * The backoff of {@link PostgresNotificationSubscription} after polls that failed in a row: the
 * polling interval (at least 10 ms) doubled per failure after the first, capped at 60 seconds or at
 * the interval when that is longer, and spread between half and all of that by jitter.
 */
class PostgresNotificationSubscriptionBackoffTest {

  private static final Duration SECOND = Duration.ofSeconds(1);

  @RepeatedTest(20)
  void theFirstFailureWaitsBetweenHalfAndAllOfTheInterval() {
    assertThat(PostgresNotificationSubscription.failureBackoff(SECOND, 1))
        .isBetween(Duration.ofMillis(500), SECOND);
  }

  @RepeatedTest(20)
  void eachFailureInARowDoublesIt() {
    assertThat(PostgresNotificationSubscription.failureBackoff(SECOND, 2))
        .isBetween(SECOND, Duration.ofSeconds(2));
    assertThat(PostgresNotificationSubscription.failureBackoff(SECOND, 4))
        .isBetween(Duration.ofSeconds(4), Duration.ofSeconds(8));
  }

  @RepeatedTest(20)
  void itIsCappedAtSixtySeconds_howeverManyFailures() {
    for (int failures : new int[] {7, 20, 40, 1_000}) {
      assertThat(PostgresNotificationSubscription.failureBackoff(SECOND, failures))
          .isBetween(Duration.ofSeconds(30), Duration.ofSeconds(60));
    }
  }

  @RepeatedTest(20)
  void anIntervalAboveSixtySecondsIsItsOwnCap() {
    Duration twoMinutes = Duration.ofMinutes(2);

    assertThat(PostgresNotificationSubscription.failureBackoff(twoMinutes, 3))
        .isBetween(Duration.ofMinutes(1), twoMinutes);
  }

  @RepeatedTest(20)
  void anIntervalBelowTenMillisecondsStartsAtTenMilliseconds() {
    assertThat(PostgresNotificationSubscription.failureBackoff(Duration.ZERO, 1))
        .isBetween(Duration.ofMillis(5), Duration.ofMillis(10));
    assertThat(PostgresNotificationSubscription.failureBackoff(Duration.ofMillis(1), 2))
        .isBetween(Duration.ofMillis(10), Duration.ofMillis(20));
  }

  @RepeatedTest(5)
  void anIntervalAboveALongOfMillisecondsIsAccepted() {
    assertThat(
            PostgresNotificationSubscription.failureBackoff(Duration.ofSeconds(Long.MAX_VALUE), 3))
        .isPositive();
  }
}
