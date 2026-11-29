package org.streamrune.runtime;

import java.time.Instant;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.tracing.SpanAttributes;
import org.streamrune.core.tracing.SpanBaggage;
import org.streamrune.core.tracing.SpanKind;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceScope;
import org.streamrune.core.tracing.TracingArea;

/**
 * A {@link StreamRuneTracing} that keeps the seam's promise for the tracing it wraps: nothing it or
 * its scopes do can fail, or change the outcome of, the work being traced, short of a {@link
 * VirtualMachineError} (see below).
 *
 * <p>A {@link StreamRuneTracing} must not throw, but one can: a hand-written implementation with a
 * defect, or {@link OpenTelemetryTracing} over an OpenTelemetry SDK whose sampler or span processor
 * throws. Every StreamRune component that takes a tracing wraps it with {@link #of}, and {@link
 * OpenTelemetryTracing#of} returns its tracing already wrapped, so the rule holds whichever tracing
 * an application passes:
 *
 * <ul>
 *   <li>{@link #enabled} that throws answers {@code false};
 *   <li>a {@code start} or {@code startChild} that throws, or returns {@code null}, gives {@link
 *       TraceScope#NOOP}: the work runs without the span;
 *   <li>a scope method that throws does nothing; {@link TraceScope#link()} then gives {@link
 *       SpanLink#NONE};
 *   <li>a {@link #propagating} that throws, or returns {@code null}, gives the task itself, and a
 *       wrapped task whose wrapper throws before it runs the task still runs it, once, without the
 *       caller's trace context; what the wrapper throws after the task returned is dropped. What
 *       the task itself throws passes through unchanged.
 * </ul>
 *
 * <p><b>Propagation.</b> The guard assumes what the seam asks of {@code propagating}: the wrapper
 * runs the task on the thread that runs the wrapper. It never runs a task a second time on its own
 * account, so a wrapper that returns normally is taken at its word. A wrapper that returns without
 * ever running the task has dropped it: the guard cannot tell that from a hand-off to another
 * thread, and the {@code executeAsync} future of such a command is never completed, as with an
 * {@code asyncTaskWrapper} that drops its task. A wrapper that hands the task to another thread and
 * then throws is not followed by a second run once that thread has started the task. That is
 * remembered per wrapped task, not per run: a wrapped task that is run again after it was once
 * handed off is never rescued by a run of the guard's own.
 *
 * <p>Whatever is thrown is caught, an {@link Error} included, except a {@link VirtualMachineError}
 * ({@link OutOfMemoryError}, {@link StackOverflowError}, {@link InternalError}, {@link
 * UnknownError}): a span that cannot be recorded is never a reason to fail a command, lose a lock
 * or stall a subscription, but a JVM in that state is not one in which the traced work can be said
 * to continue. A {@code VirtualMachineError} the tracing throws propagates to the caller as it is,
 * neither counted nor logged, and so does one that counting or logging a failure of the tracing
 * throws; a wrapped task the guard has to run itself is still run first (see {@link #propagating}).
 * Every other {@code Error}, a {@link LinkageError} or an {@link AssertionError} say, is caught. An
 * {@link InterruptedException} the tracing lets out is caught too, and the thread's interrupt
 * status is set again. The {@code NullPointerException} of a {@code null} argument the seam's
 * contract rejects is the caller's own and is still thrown.
 *
 * <p>A failure is logged with one WARN, and after that at most once per {@value
 * #LOG_INTERVAL_MINUTES} minutes with the number of failures since, per guard; {@link
 * #failureCount()} counts them all, and a guard made with {@link #of(StreamRuneTracing,
 * StreamRuneMetrics)} counts each in {@link StreamRuneMetrics#recordTracingFailure(String)}, by the
 * operation that failed.
 *
 * <p><b>Binding.</b> Where a guard counts is fixed when it is made and never changes. {@link
 * #of(StreamRuneTracing)} returns {@link StreamRuneTracing#NOOP} and an already guarded tracing as
 * they are, so an untraced component pays nothing for the guard, and gives any other tracing a
 * guard that counts nowhere. {@link #of(StreamRuneTracing, StreamRuneMetrics)} gives a guard that
 * counts in the metrics: whoever holds a tracing and a metrics object — an integration where it
 * makes its tracing bean and at each place it hands a tracing on, a builder in its {@code build()}
 * — calls it and passes the result on. A component counts in the metrics it was handed and in no
 * other: a guard that counts nowhere, or elsewhere, is not rebound but yields a new guard for the
 * new metrics, and the two report through one failure count and one WARN limiter. So the tracing
 * {@link OpenTelemetryTracing#of} returns has one WARN stream however often it is handed on; a
 * tracing of the application's own is guarded by each component it is handed to.
 *
 * <p><b>Logger.</b> The WARN is written by the logger named after this class, {@code
 * org.streamrune.runtime.GuardedTracing}, and the operator documentation names it: the class is
 * internal, its name is not to be changed lightly.
 *
 * @hidden
 */
@Internal
public final class GuardedTracing implements StreamRuneTracing {

  private static final Logger LOG = LoggerFactory.getLogger(GuardedTracing.class);

  static final long LOG_INTERVAL_MINUTES = FailureLogLimiter.INTERVAL_MINUTES;

  /**
   * The invocation of a propagated task running on this thread, so the guard can tell a wrapper
   * that failed before it ran the task from one that failed after.
   */
  private static final ThreadLocal<PropagatedRun> CURRENT_RUN = new ThreadLocal<>();

  // The operations of the seam a failure is reported and counted under: the values of the tag
  // MetricNames.TAG_OPERATION, a fixed set.
  static final String OP_ENABLED = "enabled";
  static final String OP_START = "start";
  static final String OP_START_CHILD = "startChild";
  static final String OP_PROPAGATING = "propagating";
  static final String OP_SET_ATTRIBUTE = "setAttribute";
  static final String OP_RECORD_SUCCESS = "recordSuccess";
  static final String OP_RECORD_ERROR = "recordError";
  static final String OP_LINK = "link";
  static final String OP_CLOSE = "close";

  /** Every operation name, the complete value set of the {@code operation} tag. */
  static final java.util.Set<String> OPERATIONS =
      java.util.Set.of(
          OP_ENABLED,
          OP_START,
          OP_START_CHILD,
          OP_PROPAGATING,
          OP_SET_ATTRIBUTE,
          OP_RECORD_SUCCESS,
          OP_RECORD_ERROR,
          OP_LINK,
          OP_CLOSE);

  private final StreamRuneTracing delegate;

  /** Where failures are counted; {@link StreamRuneMetrics#NOOP} for nowhere. Never changes. */
  private final StreamRuneMetrics metrics;

  /**
   * The failure count and the WARN limiter, shared by the guards derived from one guard: one count,
   * one WARN stream.
   */
  private final FailureLogLimiter reporting;

  private GuardedTracing(
      StreamRuneTracing delegate, StreamRuneMetrics metrics, FailureLogLimiter reporting) {
    this.delegate = delegate;
    this.metrics = metrics;
    this.reporting = reporting;
  }

  /**
   * {@code tracing} guarded so that it can never fail the work it traces. {@link
   * StreamRuneTracing#NOOP} and a tracing that is already guarded are returned as they are; any
   * other tracing gets a new guard, which counts nowhere until it is bound.
   *
   * @param tracing the tracing to guard
   * @return the guarded tracing
   * @throws NullPointerException if {@code tracing} is {@code null}
   */
  public static StreamRuneTracing of(StreamRuneTracing tracing) {
    Objects.requireNonNull(tracing, "tracing is required");
    if (tracing == StreamRuneTracing.NOOP || tracing instanceof GuardedTracing) {
      return tracing;
    }
    return new GuardedTracing(tracing, StreamRuneMetrics.NOOP, new FailureLogLimiter());
  }

  /**
   * {@code tracing} guarded so that it can never fail the work it traces, with each failure counted
   * in {@code metrics} ({@link StreamRuneMetrics#recordTracingFailure(String)}). No guard is ever
   * changed: where a guard counts is fixed when it is made.
   *
   * <ul>
   *   <li>{@link StreamRuneTracing#NOOP} is returned as it is;
   *   <li>with no metrics to count in ({@code null} or {@link StreamRuneMetrics#NOOP}) it is {@link
   *       #of(StreamRuneTracing)};
   *   <li>a tracing that is not guarded gets a new guard that counts in {@code metrics};
   *   <li>a guard that already counts in {@code metrics} is returned as it is;
   *   <li>any other guard — one that counts nowhere, or in other metrics — is left as it is, and
   *       the tracing it wraps gets a new guard that counts in {@code metrics} and reports through
   *       the same failure count and WARN limiter as the guard it was derived from.
   * </ul>
   *
   * @param tracing the tracing to guard
   * @param metrics where the failures are counted, or {@code null} for nowhere
   * @return the guarded tracing
   * @throws NullPointerException if {@code tracing} is {@code null}
   */
  public static StreamRuneTracing of(StreamRuneTracing tracing, StreamRuneMetrics metrics) {
    Objects.requireNonNull(tracing, "tracing is required");
    if (tracing == StreamRuneTracing.NOOP) {
      return tracing;
    }
    if (metrics == null || metrics == StreamRuneMetrics.NOOP) {
      return of(tracing);
    }
    if (tracing instanceof GuardedTracing guarded) {
      // Nothing is changed: a guard that counts elsewhere, or nowhere, yields a guard that counts
      // in these metrics and reports through the same count and WARN limiter.
      return guarded.metrics == metrics
          ? guarded
          : new GuardedTracing(guarded.delegate, metrics, guarded.reporting);
    }
    return new GuardedTracing(tracing, metrics, new FailureLogLimiter());
  }

  /**
   * How many times the guarded tracing, or one of its scopes, has thrown since this guard, or the
   * guard it was derived from, was made: derived guards share the count.
   *
   * @return the number of failures the guard caught
   */
  public long failureCount() {
    return reporting.total();
  }

  @Override
  public boolean enabled(TracingArea area) {
    try {
      return delegate.enabled(area);
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(OP_ENABLED, t);
      return false;
    }
  }

  @Override
  public TraceScope start(
      TracingArea area, String spanName, SpanKind kind, SpanAttributes attributes) {
    try {
      return guarded(delegate.start(area, spanName, kind, attributes));
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(OP_START, t);
      return TraceScope.NOOP;
    }
  }

  @Override
  public TraceScope start(
      TracingArea area,
      String spanName,
      SpanKind kind,
      SpanAttributes attributes,
      Instant startTime) {
    Objects.requireNonNull(startTime, "startTime is required");
    try {
      return guarded(delegate.start(area, spanName, kind, attributes, startTime));
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(OP_START, t);
      return TraceScope.NOOP;
    }
  }

  @Override
  public TraceScope startChild(
      TracingArea area,
      String spanName,
      SpanKind kind,
      SpanAttributes attributes,
      Instant startTime) {
    Objects.requireNonNull(startTime, "startTime is required");
    try {
      return guarded(delegate.startChild(area, spanName, kind, attributes, startTime));
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(OP_START_CHILD, t);
      return TraceScope.NOOP;
    }
  }

  @Override
  public TraceScope start(
      TracingArea area,
      String spanName,
      SpanKind kind,
      SpanAttributes attributes,
      SpanLink link,
      SpanBaggage baggage) {
    Objects.requireNonNull(link, "link is required; SpanLink.NONE for none");
    Objects.requireNonNull(baggage, "baggage is required; SpanBaggage.KEEP to keep it");
    try {
      return guarded(delegate.start(area, spanName, kind, attributes, link, baggage));
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(OP_START, t);
      return TraceScope.NOOP;
    }
  }

  @Override
  public Runnable propagating(Runnable task) {
    Objects.requireNonNull(task, "task is required");
    PropagatedTask tracked = new PropagatedTask(task);
    Runnable wrapped;
    try {
      wrapped = delegate.propagating(tracked);
    } catch (Throwable t) {
      rethrowIfFatal(t);
      failed(OP_PROPAGATING, t);
      return task;
    }
    if (wrapped == null || wrapped == tracked || wrapped == task) {
      return task;
    }
    return () -> runPropagated(tracked, wrapped);
  }

  /**
   * Runs {@code wrapped}, the delegate's wrapper around {@code task}. The task runs exactly once: a
   * wrapper that throws before it reaches the task (the context it captured cannot be made current)
   * is replaced by the task itself, and one that throws after the task returned is dropped. A
   * throwable of the task itself passes through. A wrapper that returns normally is taken at its
   * word, whether the task ran on this thread or not: the guard never runs a task a second time.
   *
   * <p>A {@link VirtualMachineError} the wrapper throws, not the task's own, propagates, and so
   * does one that counting or logging the wrapper's other failure throws: after the task has run,
   * as the fallback above runs it, when the wrapper threw before reaching it, with the task's
   * failure, if any, suppressed on it; after a task that returned normally, as it is; and in place
   * of a task failure the wrapper replaced, with that failure suppressed on it.
   */
  private void runPropagated(PropagatedTask tracked, Runnable wrapped) {
    PropagatedRun outer = CURRENT_RUN.get();
    PropagatedRun run = new PropagatedRun();
    CURRENT_RUN.set(run);
    try {
      wrapped.run();
    } catch (Throwable t) {
      if (run.taskFailure == t) {
        throw t; // the task's own outcome
      }
      if (t instanceof VirtualMachineError fatal) {
        throw wrapperFailedFatally(tracked, run, outer, fatal);
      }
      try {
        failed(OP_PROPAGATING, t);
      } catch (VirtualMachineError fatal) {
        // Counting or logging the wrapper's failure hit a fatal error: it goes on as one the
        // wrapper threw would, and the task is still neither dropped nor its failure lost.
        throw wrapperFailedFatally(tracked, run, outer, fatal);
      }
      if (run.taskFailure != null) {
        // The wrapper replaced the task's failure with its own: the task's is the outcome.
        throw sneaky(run.taskFailure);
      }
      if (!run.started && !tracked.startedElsewhere) {
        restore(outer);
        tracked.task.run();
      }
    } finally {
      restore(outer);
    }
  }

  /**
   * What {@link #runPropagated} throws when the wrapper threw {@code fatal}, a {@link
   * VirtualMachineError} that is not the task's own, or when reporting the wrapper's failure threw
   * it: {@code fatal}, with the task's failure, if any, suppressed on it. A task the wrapper never
   * started is run first.
   */
  private static VirtualMachineError wrapperFailedFatally(
      PropagatedTask tracked, PropagatedRun run, PropagatedRun outer, VirtualMachineError fatal) {
    if (run.taskFailure != null) {
      // The wrapper replaced the task's failure with its own fatal one: the fatal one goes on.
      suppress(fatal, run.taskFailure);
    } else if (!run.started && !tracked.startedElsewhere) {
      // The task is run anyway, once: whoever handed it over may wait for it (an executeAsync
      // future the task completes), and a task that never runs leaves that caller waiting
      // forever. The JVM's state is still reported: the wrapper's error is thrown afterwards.
      restore(outer);
      try {
        tracked.task.run();
      } catch (Throwable taskFailure) {
        suppress(fatal, taskFailure);
      }
    }
    return fatal;
  }

  /** Rethrows {@code t} if it is a {@link VirtualMachineError}: the guard never swallows one. */
  private static void rethrowIfFatal(Throwable t) {
    if (t instanceof VirtualMachineError fatal) {
      throw fatal;
    }
  }

  /** Suppresses {@code secondary} on {@code primary}, unless the two are one instance. */
  private static void suppress(Throwable primary, Throwable secondary) {
    if (secondary != primary) {
      primary.addSuppressed(secondary);
    }
  }

  private static void restore(PropagatedRun outer) {
    if (outer == null) {
      CURRENT_RUN.remove();
    } else {
      CURRENT_RUN.set(outer);
    }
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> RuntimeException sneaky(Throwable t) throws T {
    throw (T) t;
  }

  @Override
  public String toString() {
    try {
      return delegate.toString();
    } catch (Exception _) {
      return "GuardedTracing";
    }
  }

  /**
   * The scope the caller gets for {@code scope}, which the tracing just started. A scope that
   * cannot be wrapped is closed before the failure goes on, so no span stays current without an
   * owner.
   */
  private TraceScope guarded(TraceScope scope) {
    if (scope == null || scope == TraceScope.NOOP) {
      return TraceScope.NOOP;
    }
    try {
      return new GuardedScope(scope);
    } catch (Throwable wrapFailure) {
      throw sneaky(closedAfter(wrapFailure, scope));
    }
  }

  /**
   * Closes {@code scope}, which could not be wrapped, and gives what goes on: {@code wrapFailure},
   * with a failure to close suppressed on it; but a {@link VirtualMachineError} from {@code close}
   * after a {@code wrapFailure} that is not one goes on itself, with {@code wrapFailure} suppressed
   * on it.
   */
  static Throwable closedAfter(Throwable wrapFailure, TraceScope scope) {
    try {
      scope.close();
    } catch (Throwable closeFailure) {
      if (closeFailure instanceof VirtualMachineError fatal
          && !(wrapFailure instanceof VirtualMachineError)) {
        suppress(fatal, wrapFailure);
        return fatal;
      }
      suppress(wrapFailure, closeFailure);
    }
    return wrapFailure;
  }

  /**
   * Counts a failure of the guarded tracing and logs it: the first one, then at most one per
   * interval. The log line names the operation and the exception; it never fails the caller, except
   * with a {@link VirtualMachineError} that counting or logging throws, which propagates.
   */
  private void failed(String operation, Throwable failure) {
    if (failure instanceof InterruptedException) {
      // Thrown past a signature that does not declare it; the JVM cleared the flag with it.
      Thread.currentThread().interrupt();
    }
    Throwable metricsFailure = null;
    try {
      metrics.recordTracingFailure(operation);
    } catch (Throwable t) {
      // A metrics backend that throws must not fail the traced work either: the WARN of the
      // tracing failure carries it.
      rethrowIfFatal(t);
      metricsFailure = t;
    }
    try {
      reporting.count();
      long unlogged = reporting.claim();
      if (unlogged == 0) {
        return; // logged within the interval, or by another thread
      }
      attachMetricsFailure(failure, metricsFailure);
      LOG.warn(
          "Tracing failed in {} ({} failure(s) since the last report); the traced work continues"
              + " without it. A StreamRuneTracing must not throw: check the tracing"
              + " implementation, or the sampler and span processors of the OpenTelemetry SDK."
              + " Further failures are reported at most once per {} minutes.",
          operation,
          unlogged,
          LOG_INTERVAL_MINUTES,
          failure);
    } catch (Throwable t) {
      // Reporting a tracing failure must not fail the traced work either.
      rethrowIfFatal(t);
    }
  }

  /**
   * Attaches {@code metricsFailure} to {@code failure} as suppressed, so the WARN that logs {@code
   * failure} shows it; nothing when there is none, or when it is {@code failure} itself. A tracing
   * that throws one exception instance again and again, with a metrics backend that keeps failing,
   * would otherwise collect one suppressed entry per report: {@code failure} carries at most one
   * suppressed throwable of each class, so nothing is attached when it already carries one of the
   * class of {@code metricsFailure} (that instance itself included).
   */
  private static void attachMetricsFailure(Throwable failure, Throwable metricsFailure) {
    if (metricsFailure == null || metricsFailure == failure) {
      return;
    }
    for (Throwable already : failure.getSuppressed()) {
      if (already.getClass() == metricsFailure.getClass()) {
        return;
      }
    }
    failure.addSuppressed(metricsFailure);
  }

  /** One invocation of a propagated task. */
  private static final class PropagatedRun {
    private boolean started;
    private Throwable taskFailure;
  }

  /** The task as the delegate's wrapper runs it: it marks the invocation the guard is watching. */
  private static final class PropagatedTask implements Runnable {
    private final Runnable task;

    /**
     * Whether a wrapper ever ran the task on a thread other than the one that ran the wrapper: the
     * guard then never falls back to running the task itself.
     */
    private volatile boolean startedElsewhere;

    PropagatedTask(Runnable task) {
      this.task = task;
    }

    @Override
    public void run() {
      PropagatedRun run = CURRENT_RUN.get();
      if (run == null) {
        // Not the thread that runs the guard's wrapper: the wrapper handed the task off.
        startedElsewhere = true;
        task.run();
        return;
      }
      run.started = true;
      try {
        task.run();
      } catch (Throwable t) {
        run.taskFailure = t;
        throw t;
      }
    }
  }

  /** A scope whose failures are counted and logged, and never reach the traced work. */
  private final class GuardedScope implements TraceScope {
    private final TraceScope scope;

    GuardedScope(TraceScope scope) {
      this.scope = scope;
    }

    @Override
    public void setAttribute(String key, String value) {
      try {
        scope.setAttribute(key, value);
      } catch (Throwable t) {
        rethrowIfFatal(t);
        failed(OP_SET_ATTRIBUTE, t);
      }
    }

    @Override
    public void setAttribute(String key, long value) {
      try {
        scope.setAttribute(key, value);
      } catch (Throwable t) {
        rethrowIfFatal(t);
        failed(OP_SET_ATTRIBUTE, t);
      }
    }

    @Override
    public void setAttribute(String key, boolean value) {
      try {
        scope.setAttribute(key, value);
      } catch (Throwable t) {
        rethrowIfFatal(t);
        failed(OP_SET_ATTRIBUTE, t);
      }
    }

    @Override
    public void recordSuccess() {
      try {
        scope.recordSuccess();
      } catch (Throwable t) {
        rethrowIfFatal(t);
        failed(OP_RECORD_SUCCESS, t);
      }
    }

    @Override
    public void recordError(Throwable error) {
      try {
        scope.recordError(error);
      } catch (Throwable t) {
        rethrowIfFatal(t);
        failed(OP_RECORD_ERROR, t);
      }
    }

    @Override
    public SpanLink link() {
      try {
        SpanLink link = scope.link();
        return link == null ? SpanLink.NONE : link;
      } catch (Throwable t) {
        rethrowIfFatal(t);
        failed(OP_LINK, t);
        return SpanLink.NONE;
      }
    }

    @Override
    public void close() {
      try {
        scope.close();
      } catch (Throwable t) {
        rethrowIfFatal(t);
        failed(OP_CLOSE, t);
      }
    }
  }
}
