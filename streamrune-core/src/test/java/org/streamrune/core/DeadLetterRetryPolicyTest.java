package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class DeadLetterRetryPolicyTest {

  @Test
  void defaultPolicyHasExpectedValues() {
    var policy = DeadLetterRetryPolicy.DEFAULT;
    assertEquals(5, policy.maxRetries());
    assertEquals(Duration.ofSeconds(30), policy.initialDelay());
    assertEquals(2.0, policy.backoffMultiplier());
    assertFalse(policy.discardAfterMaxRetries());
  }

  @Test
  void defaultPolicyLeavesUnkeyedEntriesToAnOperator() {
    // An unkeyed command's automatic replay cannot be deduplicated against its caller's own
    // retry, so the production default must not replay it on the schedule.
    assertEquals(
        DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY,
        DeadLetterRetryPolicy.DEFAULT.unkeyedReplay());
  }

  @Test
  void rejectsNullUnkeyedReplay() {
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> new DeadLetterRetryPolicy(3, Duration.ofSeconds(1), 2.0, false, null));
    assertTrue(ex.getMessage().contains("unkeyedReplay"), ex.getMessage());
  }

  @Test
  void rejectsBackoffMultiplierThatIsNotFinite() {
    for (double multiplier : new double[] {Double.NaN, Double.POSITIVE_INFINITY}) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              new DeadLetterRetryPolicy(
                  3,
                  Duration.ofSeconds(30),
                  multiplier,
                  false,
                  DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY));
    }
  }

  @Test
  void rejectsMaxRetriesBelowOne() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new DeadLetterRetryPolicy(
                0,
                Duration.ofSeconds(1),
                2.0,
                false,
                DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC));
  }

  @Test
  void rejectsNullInitialDelay() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new DeadLetterRetryPolicy(
                3, null, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC));
  }

  @Test
  void rejectsNegativeInitialDelay() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new DeadLetterRetryPolicy(
                3,
                Duration.ofSeconds(-1),
                2.0,
                false,
                DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC));
  }

  @Test
  void rejectsBackoffMultiplierBelowOne() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new DeadLetterRetryPolicy(
                3,
                Duration.ofSeconds(1),
                0.5,
                false,
                DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC));
  }

  /** One retry is the smallest budget, and a valid one: the bound is inclusive. */
  @Test
  void acceptsASingleRetry() {
    var policy =
        new DeadLetterRetryPolicy(
            1, Duration.ofSeconds(1), 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC);

    assertEquals(1, policy.maxRetries());
  }

  /**
   * A multiplier of exactly 1.0 is valid and means a constant backoff: every attempt's base delay
   * is the initial delay, so the third attempt still falls in the jitter band around it.
   */
  @Test
  void acceptsAMultiplierOfOneAsAConstantBackoff() {
    var policy =
        new DeadLetterRetryPolicy(
            3, Duration.ofSeconds(10), 1.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC);

    assertEquals(1.0, policy.backoffMultiplier());
    Duration third = policy.delayForAttempt(3);
    assertTrue(
        third.toMillis() >= 5000 && third.toMillis() <= 15000,
        "a constant backoff keeps the third delay between 5s and 15s but was " + third);
  }

  @Test
  void delayForAttemptOneIsNearInitialDelay() {
    var policy =
        new DeadLetterRetryPolicy(
            3, Duration.ofSeconds(10), 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC);
    Duration delay = policy.delayForAttempt(1);
    assertTrue(
        delay.toMillis() >= 5000 && delay.toMillis() <= 15000,
        "delay should be between 5s and 15s but was " + delay);
  }

  @Test
  void delayForAttemptIncreasesAcrossAttempts() {
    var policy =
        new DeadLetterRetryPolicy(
            5, Duration.ofSeconds(1), 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC);
    long sum1 = 0;
    long sum3 = 0;
    for (int i = 0; i < 100; i++) {
      sum1 += policy.delayForAttempt(1).toMillis();
      sum3 += policy.delayForAttempt(3).toMillis();
    }
    assertTrue(sum3 > sum1, "attempt 3 average should be greater than attempt 1 average");
  }

  @Test
  void delayForAttemptRejectsZero() {
    var policy = DeadLetterRetryPolicy.DEFAULT;
    assertThrows(IllegalArgumentException.class, () -> policy.delayForAttempt(0));
  }
}
