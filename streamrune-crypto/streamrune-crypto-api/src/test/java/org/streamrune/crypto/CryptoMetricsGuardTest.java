package org.streamrune.crypto;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.spi.ILoggingEvent;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.StreamRuneMetrics;

class CryptoMetricsGuardTest {

  private static final String OWNER = "test.owner";

  private final AtomicLong clock = new AtomicLong();
  private LogCapture logs;

  @BeforeEach
  void setUp() {
    logs = LogCapture.attach(CryptoMetricsGuard.class);
  }

  @AfterEach
  void tearDown() {
    logs.close();
  }

  private CryptoMetricsGuard guard(StreamRuneMetrics metrics) {
    return new CryptoMetricsGuard(metrics, OWNER, clock::get);
  }

  @Test
  void everySampleReachesTheMetrics() {
    var recorded = new StringBuilder();
    StreamRuneMetrics metrics =
        new StreamRuneMetrics() {
          @Override
          public void recordEncryptSelfCheckFailed() {
            recorded.append("self-check;");
          }

          @Override
          public void recordDecryptRetried(String outcome) {
            recorded.append("retried ").append(outcome).append(';');
          }

          @Override
          public void recordSubjectRedacted() {
            recorded.append("redacted;");
          }

          @Override
          public void recordSystemicKeyStoreFailure() {
            recorded.append("systemic;");
          }
        };
    CryptoMetricsGuard guard = guard(metrics);

    guard.encryptSelfCheckFailed(null);
    guard.decryptRetried("RECOVERED", null);
    guard.subjectRedacted();
    guard.systemicKeyStoreFailure();

    assertEquals("self-check;retried RECOVERED;redacted;systemic;", recorded.toString());
    assertEquals(0, guard.failureCount());
    assertEquals(List.of(), logs.warnings());
  }

  @Test
  void aSampleThatThrows_isLost_andTheFirstFailureIsLoggedWithOperationAndOwner() {
    IllegalStateException failure = new IllegalStateException("registry refused the sample");
    var metrics = new ThrowingCryptoMetrics(failure);
    CryptoMetricsGuard guard = guard(metrics);

    guard.encryptSelfCheckFailed(new IllegalArgumentException("in flight"));
    guard.decryptRetried("FAILED", null);
    guard.subjectRedacted();
    guard.systemicKeyStoreFailure();

    assertEquals(4, metrics.calls.get());
    assertEquals(4, guard.failureCount());
    List<ILoggingEvent> warnings = logs.warnings();
    assertEquals(1, warnings.size(), "the failures after the first wait for the interval");
    assertEquals(
        "Metrics failed in recordEncryptSelfCheckFailed of test.owner (1 failure(s) since the last"
            + " report); the crypto operation keeps its own outcome and the sample is lost. A"
            + " StreamRuneMetrics must not throw: check the metrics implementation or its"
            + " registry. Further failures are reported at most once per 5 minutes.",
        warnings.get(0).getFormattedMessage());
    assertEquals(
        IllegalStateException.class.getName(), warnings.get(0).getThrowableProxy().getClassName());
  }

  @Test
  void afterTheInterval_theNextFailureIsLoggedWithTheCountSinceTheLastReport() {
    CryptoMetricsGuard guard = guard(new ThrowingCryptoMetrics(new IllegalStateException("x")));

    guard.subjectRedacted();
    guard.subjectRedacted();
    clock.addAndGet(Duration.ofMinutes(CryptoMetricsGuard.LOG_INTERVAL_MINUTES).toNanos() - 1);
    guard.subjectRedacted();
    assertEquals(1, logs.warnings().size(), "still within the interval");

    clock.addAndGet(1);
    guard.subjectRedacted();

    List<ILoggingEvent> warnings = logs.warnings();
    assertEquals(2, warnings.size());
    assertTrue(
        warnings.get(1).getFormattedMessage().contains("(3 failure(s) since the last report)"),
        warnings.get(1).getFormattedMessage());
    assertEquals(4, guard.failureCount());
  }

  @Test
  void anErrorThatIsNotAVirtualMachineError_isCaughtToo() {
    CryptoMetricsGuard guard =
        guard(new ThrowingCryptoMetrics(new NoClassDefFoundError("io/metrics/Registry")));

    guard.decryptRetried("RECOVERED", null);

    assertEquals(1, guard.failureCount());
    assertEquals(1, logs.warnings().size());
  }

  @Test
  void aVirtualMachineError_propagates_carryingTheFailureOfTheOperationInFlight() {
    OutOfMemoryError oom = new OutOfMemoryError("metrics");
    CryptoMetricsGuard guard = guard(new ThrowingCryptoMetrics(oom));
    Exception inFlight = new Exception("the tag failure");

    OutOfMemoryError thrown =
        assertThrows(OutOfMemoryError.class, () -> guard.decryptRetried("FAILED", inFlight));

    assertSame(oom, thrown);
    assertArrayEquals(new Throwable[] {inFlight}, thrown.getSuppressed());
    assertEquals(0, guard.failureCount(), "a fatal error is not a counted sample failure");
    assertEquals(List.of(), logs.warnings());
  }

  @Test
  void aVirtualMachineError_withNoOperationFailing_propagatesAsItIs() {
    StackOverflowError overflow = new StackOverflowError();
    CryptoMetricsGuard guard = guard(new ThrowingCryptoMetrics(overflow));

    StackOverflowError thrown = assertThrows(StackOverflowError.class, guard::subjectRedacted);

    assertSame(overflow, thrown);
    assertEquals(0, thrown.getSuppressed().length);
  }

  @Test
  void anInterruptedExceptionTheMetricsLetOut_isCaught_andTheInterruptIsSetAgain() {
    CryptoMetricsGuard guard = guard(new ThrowingCryptoMetrics(new InterruptedException()));

    try {
      guard.systemicKeyStoreFailure();
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertEquals(1, guard.failureCount());
  }

  @Test
  void aSampleThatDoesNotThrow_leavesTheInterruptAlone() {
    CryptoMetricsGuard guard = guard(StreamRuneMetrics.NOOP);

    guard.subjectRedacted();

    assertFalse(Thread.currentThread().isInterrupted());
  }

  @Test
  void theOwnerIsSanitizedForTheLog() {
    CryptoMetricsGuard guard =
        new CryptoMetricsGuard(
            new ThrowingCryptoMetrics(new IllegalStateException("x")), "owner\nforged", clock::get);

    guard.subjectRedacted();

    String warn = logs.warnings().get(0).getFormattedMessage();
    assertFalse(warn.contains("\n"), warn);
    assertFalse(guard.toString().contains("\n"), guard.toString());
  }

  @Test
  void aFailureThatCannotBeLogged_stillNeverFailsTheCaller() {
    RuntimeException unprintable =
        new RuntimeException() {
          @Override
          public String getMessage() {
            throw new IllegalStateException("message unavailable");
          }
        };
    CryptoMetricsGuard guard = guard(new ThrowingCryptoMetrics(unprintable));

    guard.subjectRedacted();

    assertEquals(1, guard.failureCount());
  }

  @Test
  void requiresMetricsAndOwner() {
    NullPointerException noMetrics =
        assertThrows(NullPointerException.class, () -> new CryptoMetricsGuard(null, OWNER));
    assertEquals("metrics must not be null", noMetrics.getMessage());
    NullPointerException noOwner =
        assertThrows(
            NullPointerException.class, () -> new CryptoMetricsGuard(StreamRuneMetrics.NOOP, null));
    assertEquals("owner is required", noOwner.getMessage());
  }
}
