package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.streamrune.core.types.GlobalOffset;

/**
 * {@link AppendNotifier} on a clock that only its sleeper moves and a {@link DataSource} that
 * records what it sends.
 */
@Timeout(60)
class AppendNotifierTest {

  private static final long INTERVAL = AppendNotifier.INTERVAL.toNanos();
  private static final StatementTimeout TIMEOUT = StatementTimeout.of(Duration.ofSeconds(7));

  private final FakeClock clock = new FakeClock();
  private final NotifySource source = new NotifySource();
  private final AppendNotifier notifier = onVirtualThreads(source);

  @Test
  void idleStore_notifiesAtOnce() {
    notifier.committed(GlobalOffset.of(7));

    await().until(() -> source.closed.get() == 1);
    assertThat(source.payloads()).containsExactly("7");
    assertThat(clock.sleeps).isEmpty();
    assertThat(source.calls)
        .containsExactly(
            "open",
            "prepare SELECT pg_notify('streamrune_events', ?)",
            "timeout 7",
            "bind 7",
            "execute autoCommit=true",
            "close");
  }

  /** A store that has been quiet for the interval is idle again. */
  @Test
  void aStoreQuietForTheInterval_notifiesAtOnce() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    stepped.committed(GlobalOffset.of(1));
    steps.runAll();
    clock.advance(INTERVAL);
    stepped.committed(GlobalOffset.of(2));
    steps.runAll();

    assertThat(clock.sleeps).isEmpty();
    assertThat(source.sent).containsExactly(new Sent("1", 0), new Sent("2", INTERVAL));
  }

  @Test
  void burst_sendsTheNewestOffsetOncePerInterval() throws Exception {
    Gate gate = source.holdNextExecute();
    notifier.committed(GlobalOffset.of(1));
    gate.awaitHeld();
    for (int offset = 2; offset <= 100; offset++) {
      notifier.committed(GlobalOffset.of(offset));
    }
    gate.release();

    await().until(() -> source.closed.get() == 2);
    assertThat(source.sent).containsExactly(new Sent("1", 0), new Sent("100", INTERVAL));
    assertThat(clock.sleeps).containsExactly(Duration.ofNanos(INTERVAL));
  }

  /** Commits that arrive while the flusher waits go out with the NOTIFY it waits for. */
  @Test
  void commitsDuringTheWait_goWithThatNotify() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    stepped.committed(GlobalOffset.of(1));
    steps.runAll();
    clock.onSleep = () -> stepped.committed(GlobalOffset.of(3));
    stepped.committed(GlobalOffset.of(2));
    steps.runAll();

    assertThat(source.sent).containsExactly(new Sent("1", 0), new Sent("3", INTERVAL));
  }

  /** No connection is borrowed while the flusher waits. */
  @Test
  void holdsNoConnectionWhileItWaits() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    List<Long> openWhileWaiting = new ArrayList<>();
    clock.onSleep = () -> openWhileWaiting.add(source.opened.get() - source.closed.get());
    stepped.committed(GlobalOffset.of(1));
    steps.runAll();
    stepped.committed(GlobalOffset.of(2));
    steps.runAll();

    assertThat(openWhileWaiting).containsExactly(0L);
  }

  @Test
  void outOfOrderCommits_neverLowerThePayload() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    stepped.committed(GlobalOffset.of(9));
    steps.runAll();
    stepped.committed(GlobalOffset.of(8));
    steps.runAll();

    assertThat(source.payloads()).startsWith("9").doesNotContain("8");
  }

  @Test
  void aFailingConnection_isSwallowed_andTheNextCommitNotifies() {
    for (String step : List.of("open", "prepare", "timeout", "bind", "execute", "close")) {
      for (Exception failure :
          List.of(new SQLException("injected"), new IllegalStateException("injected"))) {
        NotifySource failing = new NotifySource();
        Steps steps = new Steps();
        AppendNotifier stepped = onSteps(failing, steps);
        failing.failNext(step, failure);

        stepped.committed(GlobalOffset.of(1));
        steps.runAll();
        assertThat(steps.started).as("one attempt, no retry after %s", step).isEqualTo(1);
        assertThat(failing.opened)
            .as("connections given back after %s", step)
            .hasValue(failing.closed.get());

        stepped.committed(GlobalOffset.of(2));
        steps.runAll();
        assertThat(failing.payloads()).as("after a failed %s", step).endsWith("2");
      }
    }
  }

  /** A commit that arrives while an attempt fails is newer than the attempt and goes out. */
  @Test
  void aCommitDuringAFailingAttempt_isSentByTheNextRound() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    source.failNext(
        "open",
        () -> {
          stepped.committed(GlobalOffset.of(2));
          throw new SQLException("injected");
        });
    stepped.committed(GlobalOffset.of(1));
    steps.runAll();

    assertThat(source.sent).containsExactly(new Sent("2", INTERVAL));
    assertThat(steps.started).isEqualTo(1);
  }

  /** A broken pool under a steady stream of commits is tried once per interval. */
  @Test
  void aBrokenPool_isTriedOncePerInterval() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    AtomicLong offset = new AtomicLong();
    for (int attempt = 1; attempt <= 5; attempt++) {
      source.failNext(
          "open",
          () -> {
            stepped.committed(GlobalOffset.of(offset.incrementAndGet()));
            throw new SQLException("injected");
          });
    }
    stepped.committed(GlobalOffset.of(offset.incrementAndGet()));
    steps.runAll();

    assertThat(clock.sleeps).hasSize(5).containsOnly(Duration.ofNanos(INTERVAL));
    assertThat(source.payloads()).containsExactly("6");
  }

  /** An attempt that ends with an Error ends its thread, and the next commit still notifies. */
  @Test
  void anErrorOfAnAttempt_isNotSwallowed_andTheNextCommitNotifies() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    AssertionError error = new AssertionError("injected");
    source.failNext(
        "execute",
        () -> {
          throw error;
        });

    stepped.committed(GlobalOffset.of(1));
    assertThatThrownBy(steps::runAll).isSameAs(error);
    assertThat(source.closed).hasValue(source.opened.get());

    stepped.committed(GlobalOffset.of(2));
    steps.runAll();
    assertThat(source.payloads()).containsExactly("2");
  }

  /** What the JVM throws when it cannot start a thread: a full scheduler, no native thread. */
  @Test
  void aRefusedThreadStart_isSwallowed() {
    for (Consumer<Runnable> refusal :
        List.<Consumer<Runnable>>of(
            _ -> {
              throw new RejectedExecutionException("refused");
            },
            _ -> {
              throw new OutOfMemoryError("unable to create native thread");
            })) {
      Steps steps = new Steps();
      steps.refusal = refusal;
      NotifySource own = new NotifySource();
      AppendNotifier stepped = onSteps(own, steps);

      try (LogCapture logs = LogCapture.attach(AppendNotifier.class)) {
        assertThatCode(() -> stepped.committed(GlobalOffset.of(1))).doesNotThrowAnyException();
        assertDebugOnly(logs);
      }
      steps.refusal = null;
      stepped.committed(GlobalOffset.of(2));
      steps.runAll();
      assertThat(own.payloads()).containsExactly("2");
    }
  }

  /**
   * Any other Error of a start propagates, as an Error of the cleanup after a commit does, and does
   * not stop the next commit from notifying.
   */
  @Test
  void anotherErrorOfAThreadStart_propagates_andTheNextCommitNotifies() {
    Steps steps = new Steps();
    AssertionError error = new AssertionError("injected");
    steps.refusal =
        _ -> {
          throw error;
        };
    AppendNotifier stepped = onSteps(source, steps);

    assertThatThrownBy(() -> stepped.committed(GlobalOffset.of(1))).isSameAs(error);

    steps.refusal = null;
    stepped.committed(GlobalOffset.of(2));
    steps.runAll();
    assertThat(source.payloads()).containsExactly("2");
  }

  @Test
  void closedPool_logsAtDebugOnly() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    source.failNext("open", new SQLException("HikariDataSource has been closed."));
    try (LogCapture logs = LogCapture.attach(AppendNotifier.class)) {
      stepped.committed(GlobalOffset.of(1));
      steps.runAll();

      assertDebugOnly(logs);
      assertThat(logs.events(Level.DEBUG).getFirst().getFormattedMessage())
          .contains("HikariDataSource has been closed.");
    }
  }

  /** A pool may hand out connections in manual commit: the flag is restored, sent or failed. */
  @Test
  void aManualCommitConnection_isSwitchedAndRestored() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    source.autoCommit = false;
    stepped.committed(GlobalOffset.of(1));
    steps.runAll();

    assertThat(source.calls)
        .containsSubsequence(
            "open", "autoCommit=true", "execute autoCommit=true", "autoCommit=false", "close");

    source.calls.clear();
    source.failNext("execute", new SQLException("injected"));
    stepped.committed(GlobalOffset.of(2));
    steps.runAll();
    assertThat(source.calls).containsSubsequence("autoCommit=true", "autoCommit=false", "close");
  }

  /** A failed restore neither hides an Error of the statement nor is reported above DEBUG. */
  @Test
  void aFailedAutoCommitRestore_doesNotReplaceAnError() {
    Steps steps = new Steps();
    AppendNotifier stepped = onSteps(source, steps);
    source.autoCommit = false;
    AssertionError error = new AssertionError("injected");
    source.failNext(
        "execute",
        () -> {
          throw error;
        });
    source.failNext("autoCommit=false", new SQLException("injected restore failure"));
    try (LogCapture logs = LogCapture.attach(AppendNotifier.class)) {
      stepped.committed(GlobalOffset.of(1));
      assertThatThrownBy(steps::runAll).isSameAs(error);
      assertDebugOnly(logs);
    }
  }

  /** The flusher sees nothing of the thread that committed, and leaves its interrupt flag alone. */
  @Test
  void theFlusherInheritsNothingFromTheAppender() throws Exception {
    InheritableThreadLocal<String> inherited = new InheritableThreadLocal<>();
    AtomicReference<String> seen = new AtomicReference<>("unset");
    AtomicReference<Thread> flusher = new AtomicReference<>();
    AtomicReference<ClassLoader> loader = new AtomicReference<>();
    source.onOpen =
        () -> {
          seen.set(inherited.get());
          flusher.set(Thread.currentThread());
          loader.set(Thread.currentThread().getContextClassLoader());
        };
    AtomicReference<Boolean> interruptedAfter = new AtomicReference<>();
    Thread appender =
        new Thread(
            () -> {
              inherited.set("appender");
              Thread.currentThread().setContextClassLoader(new ClassLoader("appender", null) {});
              Thread.currentThread().interrupt();
              notifier.committed(GlobalOffset.of(1));
              interruptedAfter.set(Thread.currentThread().isInterrupted());
            });
    appender.start();
    appender.join();

    await().until(() -> source.payloads().equals(List.of("1")));
    assertThat(interruptedAfter).hasValue(true);
    assertThat(seen).hasValue(null);
    assertThat(flusher.get().isVirtual()).isTrue();
    assertThat(flusher.get().getName()).isEqualTo(AppendNotifier.THREAD_NAME);
    assertThat(loader).hasValue(AppendNotifier.class.getClassLoader());
  }

  /** The store's own constructor: the real clock, a real wait between two sends. */
  @Test
  void theProductionNotifier_keepsTheIntervalBetweenTwoSends() throws Exception {
    NotifySource real = new NotifySource();
    real.clock = System::nanoTime;
    AppendNotifier production = new AppendNotifier(real, TIMEOUT);
    // The second commit comes while the first send is held, so the flusher has to wait for it.
    Gate gate = real.holdNextExecute();
    production.committed(GlobalOffset.of(1));
    gate.awaitHeld();
    production.committed(GlobalOffset.of(2));
    gate.release();
    await().until(() -> real.payloads().size() == 2);

    assertThat(real.payloads()).containsExactly("1", "2");
    assertThat(real.sent.get(1).at() - real.sent.get(0).at()).isGreaterThanOrEqualTo(INTERVAL);
  }

  /** An interrupt of the flusher's own thread cuts its wait short and ends nothing. */
  @Test
  void anInterruptedWait_sendsEarly() {
    AtomicReference<Boolean> flagWhileSending = new AtomicReference<>();
    Steps steps = new Steps();
    AppendNotifier production =
        new AppendNotifier(
            source,
            TIMEOUT,
            TimeUnit.SECONDS.toNanos(30),
            System::nanoTime,
            AppendNotifier::sleep,
            steps);
    production.committed(GlobalOffset.of(1));
    steps.runAll();
    source.onOpen = () -> flagWhileSending.set(Thread.currentThread().isInterrupted());
    production.committed(GlobalOffset.of(2));
    long started = System.nanoTime();
    try {
      Thread.currentThread().interrupt();
      steps.runAll();
    } finally {
      Thread.interrupted(); // never left set on the test's own thread
    }
    long waited = System.nanoTime() - started;

    // The interval is 30 s; an ignored interrupt would wait all of it. A third of it is far above
    // any scheduling delay of a slow runner and far below the full wait.
    assertThat(waited)
        .as("the interrupt shortens the wait")
        .isLessThan(TimeUnit.SECONDS.toNanos(10));

    assertThat(source.payloads()).containsExactly("1", "2");
    assertThat(flagWhileSending)
        .as("a send is never made on an interrupted thread")
        .hasValue(false);
  }

  /**
   * Four threads report increasing offsets, in rounds that all end at once: whatever the
   * interleaving with the flusher's send, clear and re-check, the highest offset is the last one
   * sent.
   */
  @Test
  void noLostWakeup() throws Exception {
    int threads = 4;
    int rounds = 10_000;
    AtomicLong next = new AtomicLong();
    AtomicReference<String> last = new AtomicReference<>();
    NotifySource quick = new NotifySource();
    quick.onPayload = last::set;
    AppendNotifier racing =
        new AppendNotifier(
            quick, TIMEOUT, 0L, System::nanoTime, _ -> {}, Thread::startVirtualThread);
    for (int round = 0; round < rounds; round++) {
      CountDownLatch done = new CountDownLatch(threads);
      for (int t = 0; t < threads; t++) {
        Thread.startVirtualThread(
            () -> {
              racing.committed(GlobalOffset.of(next.incrementAndGet()));
              done.countDown();
            });
      }
      assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
      String highest = Long.toString(next.get());
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!highest.equals(last.get())) {
        assertThat(System.nanoTime())
            .as("round %d ends at %s", round, highest)
            .isLessThan(deadline);
        Thread.onSpinWait();
      }
    }
  }

  private static void assertDebugOnly(LogCapture logs) {
    for (Level level : List.of(Level.ERROR, Level.WARN, Level.INFO)) {
      assertThat(logs.events(level)).isEmpty();
    }
    assertThat(logs.events(Level.DEBUG)).hasSize(1);
  }

  private AppendNotifier onVirtualThreads(DataSource ds) {
    return new AppendNotifier(ds, TIMEOUT, INTERVAL, clock, clock::sleep);
  }

  private AppendNotifier onSteps(DataSource ds, Steps steps) {
    return new AppendNotifier(ds, TIMEOUT, INTERVAL, clock, clock::sleep, steps);
  }

  /** One executed NOTIFY: its payload and the clock's reading. */
  private record Sent(String payload, long at) {}

  /** A clock that only {@link #sleep} and {@link #advance} move. */
  private static final class FakeClock implements java.util.function.LongSupplier {
    private final AtomicLong now = new AtomicLong();
    private final List<Duration> sleeps = new CopyOnWriteArrayList<>();
    private volatile Runnable onSleep = () -> {};

    @Override
    public long getAsLong() {
      return now.get();
    }

    void advance(long nanos) {
      now.addAndGet(nanos);
    }

    void sleep(Duration duration) {
      sleeps.add(duration);
      onSleep.run();
      advance(duration.toNanos());
    }
  }

  /** Runs the flusher on the test's own thread, when the test says so. */
  private static final class Steps implements Executor {
    private final Queue<Runnable> pending = new ArrayDeque<>();
    private Consumer<Runnable> refusal;
    private int started;

    @Override
    public void execute(Runnable task) {
      if (refusal != null) {
        refusal.accept(task);
      }
      started++;
      pending.add(task);
    }

    void runAll() {
      while (!pending.isEmpty()) {
        pending.remove().run();
      }
    }
  }

  /** Holds one execute until it is released. */
  private static final class Gate {
    private final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    void awaitHeld() throws InterruptedException {
      assertThat(held.await(10, TimeUnit.SECONDS)).isTrue();
    }

    void release() {
      released.countDown();
    }
  }

  /** What an armed step does instead of succeeding. */
  @FunctionalInterface
  private interface Fault {
    void raise() throws Exception;
  }

  private record ArmedFault(String step, Fault fault) {}

  /** Connections that record what is done on them and fail at the armed step. */
  private final class NotifySource implements DataSourceStub {
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final List<Sent> sent = new CopyOnWriteArrayList<>();
    private final AtomicLong opened = new AtomicLong();
    private final AtomicLong closed = new AtomicLong();
    private final Queue<ArmedFault> faults = new ArrayDeque<>();
    private final AtomicReference<Gate> gate = new AtomicReference<>();
    private volatile boolean autoCommit = true;
    private volatile Runnable onOpen = () -> {};
    private volatile Consumer<String> onPayload;
    private volatile java.util.function.LongSupplier clock = AppendNotifierTest.this.clock;

    List<String> payloads() {
      return sent.stream().map(Sent::payload).toList();
    }

    Gate holdNextExecute() {
      Gate next = new Gate();
      gate.set(next);
      return next;
    }

    void failNext(String step, Exception failure) {
      failNext(
          step,
          () -> {
            throw failure;
          });
    }

    synchronized void failNext(String step, Fault fault) {
      faults.add(new ArmedFault(step, fault));
    }

    private void step(String step, String record) throws Exception {
      if (onPayload == null) {
        calls.add(record);
      }
      Fault fault = null;
      synchronized (this) {
        ArmedFault armed = faults.peek();
        if (armed != null && armed.step().equals(step)) {
          fault = faults.remove().fault();
        }
      }
      if (fault != null) {
        fault.raise();
      }
    }

    @Override
    public Connection open() throws Exception {
      onOpen.run();
      step("open", "open");
      opened.incrementAndGet();
      return (Connection)
          Proxy.newProxyInstance(
              getClass().getClassLoader(),
              new Class<?>[] {Connection.class},
              (_, method, args) ->
                  switch (method.getName()) {
                    case "getAutoCommit" -> autoCommit;
                    case "setAutoCommit" -> {
                      step("autoCommit=" + args[0], "autoCommit=" + args[0]);
                      autoCommit = (Boolean) args[0];
                      yield null;
                    }
                    case "prepareStatement" -> {
                      step("prepare", "prepare " + args[0]);
                      yield statement();
                    }
                    case "close" -> {
                      // Recorded first: a test that waits for the counter then sees the record.
                      try {
                        step("close", "close");
                      } finally {
                        closed.incrementAndGet();
                      }
                      yield null;
                    }
                    default -> throw new UnsupportedOperationException(method.getName());
                  });
    }

    private PreparedStatement statement() {
      AtomicReference<String> payload = new AtomicReference<>();
      return (PreparedStatement)
          Proxy.newProxyInstance(
              getClass().getClassLoader(),
              new Class<?>[] {PreparedStatement.class},
              (_, method, args) ->
                  switch (method.getName()) {
                    case "isWrapperFor" -> false;
                    case "setQueryTimeout" -> {
                      step("timeout", "timeout " + args[0]);
                      yield null;
                    }
                    case "setString" -> {
                      step("bind", "bind " + args[1]);
                      payload.set((String) args[1]);
                      yield null;
                    }
                    case "execute" -> {
                      step("execute", "execute autoCommit=" + autoCommit);
                      execute(payload.get());
                      yield true;
                    }
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                  });
    }

    private void execute(String payload) throws InterruptedException {
      Gate held = gate.getAndSet(null);
      if (held != null) {
        held.held.countDown();
        assertThat(held.released.await(10, TimeUnit.SECONDS)).isTrue();
      }
      if (onPayload != null) {
        onPayload.accept(payload);
      } else {
        sent.add(new Sent(payload, clock.getAsLong()));
      }
    }
  }

  /** A {@link DataSource} of which only {@code getConnection()} is used. */
  private interface DataSourceStub extends DataSource {
    Connection open() throws Exception;

    @Override
    default Connection getConnection() throws SQLException {
      try {
        return open();
      } catch (SQLException | RuntimeException e) {
        throw e;
      } catch (Exception e) {
        throw new AssertionError(e);
      }
    }

    @Override
    default Connection getConnection(String username, String password) {
      throw new UnsupportedOperationException();
    }

    @Override
    default java.io.PrintWriter getLogWriter() {
      throw new UnsupportedOperationException();
    }

    @Override
    default void setLogWriter(java.io.PrintWriter out) {
      throw new UnsupportedOperationException();
    }

    @Override
    default void setLoginTimeout(int seconds) {
      throw new UnsupportedOperationException();
    }

    @Override
    default int getLoginTimeout() {
      throw new UnsupportedOperationException();
    }

    @Override
    default java.util.logging.Logger getParentLogger() {
      throw new UnsupportedOperationException();
    }

    @Override
    default <T> T unwrap(Class<T> iface) {
      throw new UnsupportedOperationException();
    }

    @Override
    default boolean isWrapperFor(Class<?> iface) {
      return false;
    }
  }
}
