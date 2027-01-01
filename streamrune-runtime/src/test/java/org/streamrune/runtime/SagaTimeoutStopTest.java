package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.runtime.SagaStepLockFixture.Opened;
import org.streamrune.runtime.SagaStepLockFixture.Refund;
import org.streamrune.runtime.SagaStepLockFixture.Release;
import org.streamrune.runtime.SagaStepLockFixture.State;

/**
 * The timeout runner is stopped, restarted, interrupted or dies at each point of its work, with its
 * claims on the poll thread and on four workers. Whatever the point:
 *
 * <ul>
 *   <li>every deadline is enforced once: one claim, and each compensation command takes effect
 *       once;
 *   <li>a stop cuts no claim and no compensation short;
 *   <li>a thread that has seen the stop begins no further saga, and two runs never work at once;
 *   <li>a runner that was closed can be started again, and only a close that gave up says so.
 * </ul>
 *
 * <p>The saga store refuses every call made on an interrupted thread, as a JDBC call on a virtual
 * thread fails.
 */
@Timeout(120)
class SagaTimeoutStopTest {

  private static final int SAGAS = 6;

  /** Where the runner is when it happens. */
  private enum Point {
    READING,
    CLAIMING,
    CLAIMED,
    BEFORE_A_COMMAND,
    AFTER_A_COMMAND,
    RECORDING;

    boolean isInACommand() {
      return this == BEFORE_A_COMMAND || this == AFTER_A_COMMAND;
    }
  }

  /** What happens there, on the thread that is at that point unless the name says otherwise. */
  private enum Happening {
    CLOSE_ELSEWHERE,
    CLOSE_ELSEWHERE_THAT_GIVES_UP,
    CLOSE,
    CLOSE_WHILE_ANOTHER_WAITS,
    RESTART,
    ERROR,
    INTERRUPT_THAT_IS_NO_STOP,
    INTERRUPT_OF_THE_POLL_THREAD;

    boolean isAStop() {
      return switch (this) {
        case ERROR, INTERRUPT_THAT_IS_NO_STOP, INTERRUPT_OF_THE_POLL_THREAD -> false;
        default -> true;
      };
    }
  }

  /** What a compensation command does with an interrupt. */
  private enum OnInterrupt {
    FAIL,
    GO_ON,
    SWALLOW_IT
  }

  private record Scenario(
      int workers, Point point, int occurrence, Happening happening, OnInterrupt onInterrupt) {}

  static Stream<Scenario> scenarios() {
    List<Scenario> all = new ArrayList<>();
    for (int workers : new int[] {1, 4}) {
      for (Point point : Point.values()) {
        for (int occurrence = 1; occurrence <= 2; occurrence++) {
          for (Happening happening : Happening.values()) {
            for (OnInterrupt onInterrupt : OnInterrupt.values()) {
              if (point.isInACommand() || onInterrupt == OnInterrupt.FAIL) {
                all.add(new Scenario(workers, point, occurrence, happening, onInterrupt));
              }
            }
          }
        }
      }
    }
    return all.stream();
  }

  private final SagaStepLockFixture shared = new SagaStepLockFixture();
  private final Logger logger = (Logger) LoggerFactory.getLogger("org.streamrune.runtime");
  private final ListAppender<ILoggingEvent> log = new ListAppender<>();
  private final List<String> violations = new CopyOnWriteArrayList<>();
  private final AtomicInteger reached = new AtomicInteger();
  private final CountDownLatch happened = new CountDownLatch(1);

  /** The calls to the store and the commands of claims that run at this moment. */
  private final AtomicInteger claimsAtWork = new AtomicInteger();

  private final Set<String> ordersInACommand = ConcurrentHashMap.newKeySet();
  private final Map<Object, AtomicInteger> claims = new ConcurrentHashMap<>();
  private Scenario scenario;
  private SagaTimeoutRunner<State> runner;
  private volatile Thread closer;
  private volatile Thread pollThread;

  /** The thread that is at the point where a stop happened. */
  private volatile Thread stoppedThread;

  @BeforeEach
  void captureTheLog() {
    log.start();
    logger.addAppender(log);
  }

  @AfterEach
  void release() {
    logger.detachAppender(log);
    shared.close();
  }

  @ParameterizedTest
  @MethodSource("scenarios")
  void everyDeadlineIsEnforcedOnce(Scenario scenario) {
    this.scenario = scenario;
    for (int order = 1; order <= SAGAS; order++) {
      shared.deliver(shared.append(new Opened(String.valueOf(order))));
    }
    passTheDeadline();
    runner = runner();
    try {
      runner.start();
      LoopHarness.await("it happened", happened);
      // A saga whose compensation was cut short is due again once its deadline has passed again.
      LoopHarness.awaitThat(
          "every saga is compensated, or the runner has ended",
          () -> {
            passTheDeadline();
            return allCompensated() || !runner.isAlive();
          });
      if (closer != null) {
        LoopHarness.awaitEnd(closer);
      }
      checkTheEnd();
      runner.close();
      check(!runner.isStarted(), "started after a close");
      check(claimsAtWork.get() == 0, "at work after a close");
      if (scenario.happening.isAStop()) {
        check(!anyLeftInCompensation(), "a stop has cut a compensation short");
      }
      if (!allCompensated()) {
        runner.start();
        LoopHarness.awaitThat(
            "the next start enforces the deadlines that are left",
            () -> {
              passTheDeadline();
              return allCompensated();
            });
        runner.close();
      }
    } finally {
      runner.close();
    }
    for (int order = 1; order <= SAGAS; order++) {
      check(
          claims.get(SagaStepLockFixture.sagaOf(String.valueOf(order))).get() == 1,
          "order " + order + " claimed more than once");
      assertThat(shared.storedOrder(String.valueOf(order)))
          .containsExactlyInAnyOrder("Reserved", "Released", "Refunded");
    }
    assertThat(violations).isEmpty();
  }

  /** What the runner and the log say, before anybody closes it once more. */
  private void checkTheEnd() {
    boolean alive = runner.isAlive();
    switch (scenario.happening) {
      case CLOSE_ELSEWHERE, CLOSE, CLOSE_WHILE_ANOTHER_WAITS ->
          check(!runner.isStarted(), "started after the stop");
      case CLOSE_ELSEWHERE_THAT_GIVES_UP -> check(runner.isStarted(), "stopped with nobody told");
      case RESTART -> check(alive, "dead after a restart");
      case ERROR -> check(runner.isStarted() && !alive, "alive after an Error");
      case INTERRUPT_THAT_IS_NO_STOP, INTERRUPT_OF_THE_POLL_THREAD ->
          check(
              lines("that was not a close()") == (alive ? 0 : 1), "the end of the thread not told");
    }
    check(
        lines("did not stop")
            == (scenario.happening == Happening.CLOSE_ELSEWHERE_THAT_GIVES_UP ? 1 : 0),
        "a wrong line about a stop that gave up");
  }

  private void check(boolean holds, String otherwise) {
    if (!holds) {
      violations.add(otherwise);
    }
  }

  private long lines(String part) {
    synchronized (log) { // the monitor an appender appends under
      return log.list.stream().filter(e -> e.getFormattedMessage().contains(part)).count();
    }
  }

  private void passTheDeadline() {
    shared.clock.advance(SagaStepLockFixture.TIMEOUT.plusSeconds(1));
  }

  private boolean anyLeftInCompensation() {
    for (int order = 1; order <= SAGAS; order++) {
      if (shared.row(String.valueOf(order)).status() == SagaStatus.COMPENSATING) {
        return true;
      }
    }
    return false;
  }

  private boolean allCompensated() {
    for (int order = 1; order <= SAGAS; order++) {
      if (shared.row(String.valueOf(order)).status() != SagaStatus.COMPENSATED) {
        return false;
      }
    }
    return true;
  }

  // --- the points ---

  private void reach(Point point) {
    if (point != scenario.point || reached.incrementAndGet() != scenario.occurrence) {
      return;
    }
    try {
      happen();
      if (scenario.happening.isAStop()) {
        stoppedThread = Thread.currentThread();
      }
    } catch (RuntimeException | AssertionError e) {
      violations.add("it could not happen: " + e);
    } finally {
      happened.countDown();
    }
    if (scenario.happening == Happening.ERROR) {
      throw new SagaStepLockFixture.ProcessDeath();
    }
  }

  private void happen() {
    switch (scenario.happening) {
      case CLOSE_ELSEWHERE -> closeElsewhereAndAwaitItsWait();
      case CLOSE_ELSEWHERE_THAT_GIVES_UP -> {
        closer =
            Thread.ofPlatform()
                .start(
                    () -> {
                      Thread.currentThread().interrupt(); // ends the wait at once
                      runner.close();
                    });
        spinUntil(() -> !closer.isAlive());
        check(runner.isStarted() && runner.isAlive(), "stopped while a claim hangs");
      }
      case CLOSE -> closeHere();
      case CLOSE_WHILE_ANOTHER_WAITS -> {
        closeElsewhereAndAwaitItsWait();
        closeHere();
      }
      case RESTART -> {
        closeHere();
        runner.start();
      }
      case ERROR -> {
        // Thrown by the caller.
      }
      case INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
      case INTERRUPT_OF_THE_POLL_THREAD -> pollThread.interrupt();
    }
  }

  private void closeHere() {
    runner.close();
    check(!runner.isStarted(), "started after a close from inside");
    // Held back while a saga is claimed and compensated; the poll thread is interrupted at once.
    check(
        Thread.currentThread().isInterrupted() == (scenario.point == Point.READING),
        "interrupted during a claim, or not at all, by its own close");
  }

  /** Returns once the close has asked for the stop and waits for the poll thread. */
  private void closeElsewhereAndAwaitItsWait() {
    closer = Thread.ofPlatform().start(runner::close);
    spinUntil(() -> closer.getState() == Thread.State.TIMED_WAITING);
  }

  /** Waits on a thread that may be interrupted, and leaves its interrupt flag as it is. */
  private static void spinUntil(BooleanSupplier condition) {
    long deadline = System.nanoTime() + LoopHarness.LIMIT.toNanos();
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("the wait is over in time").isLessThan(deadline);
      Thread.yield();
    }
  }

  // --- the runner and what it works on ---

  private SagaTimeoutRunner<State> runner() {
    SagaStore store = store();
    var bus = new Bus();
    return SagaTimeoutRunner.<State>builder()
        .decider(shared.saga)
        .sagaStore(store)
        .commandBus(bus)
        .clock(shared.clock)
        .sagaRunner(
            SagaRunner.<State>builder()
                .decider(shared.saga)
                .startWhen(event -> event.event() instanceof Opened)
                .extractSagaId(
                    event -> SagaStepLockFixture.sagaOf(((Opened) event.event()).orderId()))
                .correlateByEventData((_, _) -> Optional.empty())
                .sagaStore(store)
                .commandBus(bus)
                .sagaDeadLetterStore(shared.deadLetters)
                .clock(shared.clock)
                .parallelism(scenario.workers)
                .build())
        .batchSize(SAGAS - 1) // more than one worker takes, and a second batch
        .pollInterval(Duration.ofMillis(1))
        .build();
  }

  private final class Bus implements CommandBus {

    @Override
    public <C extends Command> CommandResult execute(C command) {
      throw new AssertionError("a compensation command has a key");
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      String order =
          switch (command) {
            case Release release -> release.orderId();
            case Refund refund -> refund.orderId();
            default -> throw new AssertionError("no compensation: " + command);
          };
      check(ordersInACommand.add(order), "two compensations of order " + order + " at once");
      claimsAtWork.incrementAndGet();
      try {
        reach(Point.BEFORE_A_COMMAND);
        boolean interrupted = Thread.interrupted();
        if (interrupted && scenario.onInterrupt == OnInterrupt.FAIL) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("the connection was broken by the interrupt");
        }
        CommandResult result = shared.realBus.execute(command, key);
        if (interrupted && scenario.onInterrupt == OnInterrupt.GO_ON) {
          Thread.currentThread().interrupt();
        }
        reach(Point.AFTER_A_COMMAND);
        if (scenario.onInterrupt == OnInterrupt.SWALLOW_IT) {
          Thread.interrupted();
        }
        return result;
      } finally {
        claimsAtWork.decrementAndGet();
        ordersInACommand.remove(order);
      }
    }

    @Override
    public boolean supportsIdempotentExecution() {
      return true;
    }

    @Override
    public Object sagaFenceStorageIdentity() {
      return shared.realBus.sagaFenceStorageIdentity();
    }
  }

  private SagaStore store() {
    return (SagaStore)
        Proxy.newProxyInstance(
            SagaStore.class.getClassLoader(),
            new Class<?>[] {SagaStore.class},
            (_, method, args) -> {
              String call = method.getName();
              refuseAnInterruptedThread(call);
              return switch (call) {
                case "findTimedOut" -> {
                  check(claimsAtWork.get() == 0, "a poll beside the claims of another one");
                  pollThread = Thread.currentThread();
                  reach(Point.READING);
                  refuseAnInterruptedThread(call);
                  yield onTheStore(method, args);
                }
                case "claimCompensating" -> {
                  check(
                      Thread.currentThread() != stoppedThread,
                      "a claim on a thread that was told to stop");
                  claimsAtWork.incrementAndGet();
                  try {
                    reach(Point.CLAIMING);
                    refuseAnInterruptedThread(call);
                    onTheStore(method, args);
                    claims
                        .computeIfAbsent((SagaId) args[0], _ -> new AtomicInteger())
                        .incrementAndGet();
                    reach(Point.CLAIMED);
                    yield null;
                  } finally {
                    claimsAtWork.decrementAndGet();
                  }
                }
                case "update" -> {
                  claimsAtWork.incrementAndGet();
                  try {
                    reach(Point.RECORDING);
                    refuseAnInterruptedThread(call);
                    yield onTheStore(method, args);
                  } finally {
                    claimsAtWork.decrementAndGet();
                  }
                }
                default -> onTheStore(method, args);
              };
            });
  }

  private static void refuseAnInterruptedThread(String call) {
    if (Thread.currentThread().isInterrupted()) {
      throw new IllegalStateException(call + " on an interrupted thread");
    }
  }

  private Object onTheStore(java.lang.reflect.Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(shared.sagaStore, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }
}
