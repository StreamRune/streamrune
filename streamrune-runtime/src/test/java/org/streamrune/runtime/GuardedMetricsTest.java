package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.Test;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/** {@link GuardedMetrics}: nothing the metrics it wraps throw reaches the work, but a VM error. */
class GuardedMetricsTest {

  /** Every recording method of the seam. */
  private static List<Method> seam() {
    return Arrays.stream(StreamRuneMetrics.class.getMethods())
        .filter(m -> !m.isSynthetic() && !java.lang.reflect.Modifier.isStatic(m.getModifiers()))
        .toList();
  }

  private static Object[] argumentsOf(Method method) {
    Class<?>[] types = method.getParameterTypes();
    Object[] args = new Object[types.length];
    for (int i = 0; i < types.length; i++) {
      Class<?> type = types[i];
      if (type == String.class) {
        args[i] = "tag";
      } else if (type == long.class) {
        args[i] = 7L;
      } else if (type == int.class) {
        args[i] = 3;
      } else if (type == double.class) {
        args[i] = 1.5d;
      } else if (type == Duration.class) {
        args[i] = Duration.ofMillis(7);
      } else if (type == ProjectionName.class) {
        args[i] = ProjectionName.of("orders");
      } else if (type == SubscriptionName.class) {
        args[i] = SubscriptionName.of("orders");
      } else if (type == ProjectionDeliveryMode.class) {
        args[i] = ProjectionDeliveryMode.values()[0];
      } else if (type == LongSupplier.class) {
        args[i] = (LongSupplier) () -> 1L;
      } else {
        throw new IllegalStateException("no argument for " + type + " of " + method);
      }
    }
    return args;
  }

  /** Metrics whose every method records its call, then throws {@code failure} unless null. */
  private static StreamRuneMetrics delegate(List<String> calls, Throwable failure) {
    return (StreamRuneMetrics)
        Proxy.newProxyInstance(
            StreamRuneMetrics.class.getClassLoader(),
            new Class<?>[] {StreamRuneMetrics.class},
            (proxy, method, args) -> {
              if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                  case "hashCode" -> System.identityHashCode(proxy);
                  case "equals" -> proxy == args[0];
                  default -> "delegate";
                };
              }
              calls.add(method.getName() + Arrays.toString(args == null ? new Object[0] : args));
              if (failure != null) {
                throw failure;
              }
              return null;
            });
  }

  private static void invoke(Method method, StreamRuneMetrics on, Object[] args) throws Throwable {
    try {
      method.invoke(on, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  @Test
  void noopAndAlreadyGuardedMetricsAreReturnedAsTheyAre() {
    assertThat(GuardedMetrics.of(StreamRuneMetrics.NOOP)).isSameAs(StreamRuneMetrics.NOOP);
    StreamRuneMetrics guarded = GuardedMetrics.of(delegate(new ArrayList<>(), null));
    assertThat(guarded).isInstanceOf(GuardedMetrics.class);
    assertThat(GuardedMetrics.of(guarded)).isSameAs(guarded);
    StreamRuneMetrics raw = delegate(new ArrayList<>(), null);
    assertThat(GuardedMetrics.delegateOf(GuardedMetrics.of(raw))).isSameAs(raw);
    assertThat(GuardedMetrics.delegateOf(raw)).isSameAs(raw);
  }

  @Test
  void anOwnerLabelsTheGuard_aGuardOfAnotherOwnerWrapsTheSameDelegate() {
    StreamRuneMetrics raw = delegate(new ArrayList<>(), null);
    assertThat(GuardedMetrics.of(StreamRuneMetrics.NOOP, "x")).isSameAs(StreamRuneMetrics.NOOP);
    StreamRuneMetrics first = GuardedMetrics.of(raw, "Runner[orders]");
    assertThat(first.toString()).isEqualTo("GuardedMetrics[Runner[orders]]");
    assertThat(GuardedMetrics.of(first, "Runner[orders]")).isSameAs(first);
    StreamRuneMetrics second = GuardedMetrics.of(first, "Other");
    assertThat(second).isNotSameAs(first).hasToString("GuardedMetrics[Other]");
    assertThat(GuardedMetrics.delegateOf(second)).isSameAs(raw);
    assertThat(GuardedMetrics.of(raw).toString()).contains("$Proxy");
    // The owner is written to the log: it is sanitized.
    assertThat(GuardedMetrics.of(raw, "a\nb").toString()).doesNotContain("\n");
    assertThatThrownBy(() -> GuardedMetrics.of(raw, null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("owner is required");
    assertThatThrownBy(() -> GuardedMetrics.of(null, "x"))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("metrics is required");
    assertThatThrownBy(() -> GuardedMetrics.of(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("metrics is required");
  }

  @Test
  void everyMethodOfTheSeamIsOverriddenAndForwardedAsItIs() throws Throwable {
    for (Method method : seam()) {
      assertThat(
              GuardedMetrics.class.getDeclaredMethod(method.getName(), method.getParameterTypes()))
          .as("GuardedMetrics overrides %s", method)
          .isNotNull();
    }
    var calls = new ArrayList<String>();
    StreamRuneMetrics guarded = GuardedMetrics.of(delegate(calls, null));
    for (Method method : seam()) {
      calls.clear();
      Object[] args = argumentsOf(method);
      invoke(method, guarded, args);
      assertThat(calls).containsExactly(method.getName() + Arrays.toString(args));
    }
  }

  @Test
  void everyMethodSwallowsAnExceptionAndAnErrorThatIsNotAVirtualMachineError() throws Throwable {
    for (Throwable failure :
        List.<Throwable>of(
            new IllegalStateException("registry closed"),
            new NoClassDefFoundError("a class of the registry is missing"),
            new AssertionError("an invariant of the registry"))) {
      StreamRuneMetrics guarded = GuardedMetrics.of(delegate(new ArrayList<>(), failure));
      for (Method method : seam()) {
        Object[] args = argumentsOf(method);
        assertThatCode(() -> invoke(method, guarded, args))
            .as("%s throwing %s", method.getName(), failure)
            .doesNotThrowAnyException();
      }
      assertThat(((GuardedMetrics) guarded).failureCount()).isEqualTo(seam().size());
    }
  }

  @Test
  void aVirtualMachineErrorPropagatesAsItIsAndIsNotCounted() {
    for (Throwable fatal :
        List.<Throwable>of(
            new OutOfMemoryError("heap"),
            new StackOverflowError("deep"),
            new InternalError("jvm"),
            new UnknownError("?"))) {
      StreamRuneMetrics guarded = GuardedMetrics.of(delegate(new ArrayList<>(), fatal));
      assertThatThrownBy(guarded::recordCommandSucceeded).isSameAs(fatal);
      assertThat(((GuardedMetrics) guarded).failureCount()).isZero();
    }
  }

  @Test
  void theFirstFailureIsLogged_laterOnesWithinTheIntervalAreCountedOnly() {
    var failure = new IllegalStateException("registry closed");
    StreamRuneMetrics guarded =
        GuardedMetrics.of(delegate(new ArrayList<>(), failure), "the owner");
    try (GuardedMetricsLog log = GuardedMetricsLog.attach()) {
      guarded.recordCommandDispatched();
      guarded.recordCommandSucceeded();
      guarded.recordCommandDuration(5L);

      assertThat(log.warns())
          .singleElement()
          .satisfies(
              warn -> {
                assertThat(warn.getFormattedMessage())
                    .isEqualTo(
                        "Metrics failed in recordCommandDispatched of the owner (1 failure(s) since the last"
                            + " report); the work continues and the sample is lost. A"
                            + " StreamRuneMetrics must not throw: check the metrics"
                            + " implementation or its registry. Further failures are reported at"
                            + " most once per 5 minutes.");
                assertThat(warn.getThrowableProxy().getMessage()).isEqualTo("registry closed");
              });
    }
    assertThat(((GuardedMetrics) guarded).failureCount()).isEqualTo(3);
  }

  @Test
  void anInterruptedExceptionTheMetricsLetOutSetsTheInterruptStatusAgain() {
    StreamRuneMetrics guarded =
        GuardedMetrics.of(
            new StreamRuneMetrics() {
              @Override
              public void recordCommandSucceeded() {
                GuardedMetricsTest.<RuntimeException>sneakyThrow(
                    new InterruptedException("sneaky"));
              }
            });
    try {
      assertThatCode(guarded::recordCommandSucceeded).doesNotThrowAnyException();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(Throwable t) throws T {
    throw (T) t;
  }

  @Test
  void toStringNamesTheDelegate() {
    StreamRuneMetrics guarded = GuardedMetrics.of(delegate(new ArrayList<>(), null));
    assertThat(guarded.toString()).startsWith("GuardedMetrics[").endsWith("]");
  }
}
