package org.streamrune.crypto;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.types.LogSanitizer;

/**
 * The crypto samples of one component, recorded so that a {@link StreamRuneMetrics} that throws
 * never changes the outcome of the crypto operation it measures: a decryption that recovered on its
 * retry returns its plaintext, a failed self-check stays the transient failure it is, and a
 * forgotten subject's field is redacted. It applies the rule the runtime's metrics guard applies to
 * the runtime's components; this module depends on the core alone, so it carries its own copy.
 *
 * <p>Whatever a recording method throws is caught, an {@link Error} included, except a {@link
 * VirtualMachineError}, which propagates to the caller as it is. When the operation is already
 * failing, that error carries the operation's failure as suppressed. An {@link
 * InterruptedException} the metrics let out is caught too, and the thread's interrupt status is set
 * again at once. The sample is lost; the operation goes on.
 *
 * <p>A failure is logged with one WARN that names the operation and the owner, and after that at
 * most once per {@value #LOG_INTERVAL_MINUTES} minutes with the number of failures since. The WARN
 * is written by the logger named after this class, {@code
 * org.streamrune.crypto.CryptoMetricsGuard}.
 */
final class CryptoMetricsGuard {

  private static final Logger LOG = LoggerFactory.getLogger(CryptoMetricsGuard.class);

  /** The least time between two reports after the first. */
  static final long LOG_INTERVAL_MINUTES = 5;

  private static final long LOG_INTERVAL_NANOS = Duration.ofMinutes(LOG_INTERVAL_MINUTES).toNanos();

  private final StreamRuneMetrics delegate;

  /** Who the guard reports for, sanitized for the log. */
  private final String owner;

  private final LongSupplier nanoTime;
  private final AtomicLong failures = new AtomicLong();
  private final AtomicLong unlogged = new AtomicLong();

  /** Guarded by {@code this}. */
  private boolean reported;

  /** {@code nanoTime} of the last report; guarded by {@code this}, meaningful once reported. */
  private long lastReportNanos;

  /**
   * @param delegate the metrics to record into; not {@code null}
   * @param owner the component the guard reports for; not {@code null}
   */
  CryptoMetricsGuard(StreamRuneMetrics delegate, String owner) {
    this(delegate, owner, System::nanoTime);
  }

  /** A guard on a clock of the test's. */
  CryptoMetricsGuard(StreamRuneMetrics delegate, String owner, LongSupplier nanoTime) {
    this.delegate = Objects.requireNonNull(delegate, "metrics must not be null");
    this.owner = LogSanitizer.sanitizeForLog(Objects.requireNonNull(owner, "owner is required"));
    this.nanoTime = nanoTime;
  }

  /**
   * Counts a failed encryption self-check.
   *
   * @param inFlight the failure of the check, attached to a {@link VirtualMachineError} of the
   *     metrics; may be {@code null}
   */
  void encryptSelfCheckFailed(Throwable inFlight) {
    sample(
        "recordEncryptSelfCheckFailed", StreamRuneMetrics::recordEncryptSelfCheckFailed, inFlight);
  }

  /**
   * Counts a retried decryption with its outcome.
   *
   * @param outcome the outcome of the retry
   * @param inFlight the failure the decryption throws, attached to a {@link VirtualMachineError} of
   *     the metrics; {@code null} when the retry recovered
   */
  void decryptRetried(String outcome, Throwable inFlight) {
    sample("recordDecryptRetried", metrics -> metrics.recordDecryptRetried(outcome), inFlight);
  }

  /** Counts a field redacted because its subject's key is gone. */
  void subjectRedacted() {
    sample("recordSubjectRedacted", StreamRuneMetrics::recordSubjectRedacted, null);
  }

  /** Counts a suspected systemic key-store failure. */
  void systemicKeyStoreFailure() {
    sample("recordSystemicKeyStoreFailure", StreamRuneMetrics::recordSystemicKeyStoreFailure, null);
  }

  /**
   * How many times the metrics have thrown since this guard was made.
   *
   * @return the number of failures the guard caught
   */
  long failureCount() {
    return failures.get();
  }

  private void sample(String operation, Consumer<StreamRuneMetrics> call, Throwable inFlight) {
    try {
      call.accept(delegate);
    } catch (Throwable t) {
      rethrowIfFatal(t, inFlight);
      failed(operation, t);
    }
  }

  /**
   * Counts a failure of the metrics and logs it: the first one, then at most one per interval. It
   * never fails the caller, except with a {@link VirtualMachineError} that counting or logging
   * throws, which propagates.
   */
  private void failed(String operation, Throwable failure) {
    if (failure instanceof InterruptedException) {
      // Thrown past a signature that does not declare it; the JVM cleared the flag with it.
      Thread.currentThread().interrupt();
    }
    try {
      failures.incrementAndGet();
      unlogged.incrementAndGet();
      long since = claim();
      if (since == 0) {
        return; // logged within the interval, or by another thread
      }
      LOG.warn(
          "Metrics failed in {} of {} ({} failure(s) since the last report); the crypto operation"
              + " keeps its own outcome and the sample is lost. A StreamRuneMetrics must not throw:"
              + " check the metrics implementation or its registry. Further failures are reported"
              + " at most once per {} minutes.",
          operation,
          owner,
          since,
          LOG_INTERVAL_MINUTES,
          failure);
    } catch (Throwable t) {
      // Reporting a metrics failure must not fail the crypto operation either.
      rethrowIfFatal(t, null);
    }
  }

  /**
   * The number of failures since the last report when the caller logs them now, {@code 0} when it
   * logs nothing. Of callers that race, one gets the number.
   */
  private synchronized long claim() {
    long since = unlogged.get();
    if (since == 0) {
      return 0;
    }
    long now = nanoTime.getAsLong();
    if (reported && now - lastReportNanos < LOG_INTERVAL_NANOS) {
      return 0;
    }
    reported = true;
    lastReportNanos = now;
    unlogged.addAndGet(-since);
    return since;
  }

  /**
   * Rethrows {@code t} if it is a {@link VirtualMachineError}, with {@code inFlight} attached as
   * suppressed when there is one: the guard never swallows such an error.
   */
  private static void rethrowIfFatal(Throwable t, Throwable inFlight) {
    if (t instanceof VirtualMachineError fatal) {
      if (inFlight != null && inFlight != fatal) {
        fatal.addSuppressed(inFlight);
      }
      throw fatal;
    }
  }

  @Override
  public String toString() {
    return "CryptoMetricsGuard[" + owner + "]";
  }
}
