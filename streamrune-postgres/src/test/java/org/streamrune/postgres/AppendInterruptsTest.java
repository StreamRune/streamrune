package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Where a flight is sent, what its caller sees of it, and when the caller's interrupt is back. */
@Timeout(30)
class AppendInterruptsTest {

  private static final InheritableThreadLocal<String> INHERITED = new InheritableThreadLocal<>();

  @Test
  void aPlatformThreadSendsItsFlightItself() throws Exception {
    Thread[] threads = new Thread[2];

    long sent =
        on(
            false,
            () -> {
              threads[0] = Thread.currentThread();
              return new AppendInterrupts()
                  .send(
                      () -> {
                        threads[1] = Thread.currentThread();
                        return 7L;
                      });
            });

    assertThat(sent).isEqualTo(7);
    assertThat(threads[1]).isSameAs(threads[0]);
  }

  @Test
  void aVirtualThreadsFlightIsSentByAThreadThatInheritsNothing() throws Exception {
    Thread[] sender = new Thread[1];
    String[] inherited = {"unset"};
    ClassLoader[] loader = new ClassLoader[1];

    long sent =
        on(
            true,
            () -> {
              INHERITED.set("the caller's");
              Thread.currentThread().setContextClassLoader(ClassLoader.getPlatformClassLoader());
              return new AppendInterrupts()
                  .send(
                      () -> {
                        sender[0] = Thread.currentThread();
                        inherited[0] = INHERITED.get();
                        loader[0] = Thread.currentThread().getContextClassLoader();
                        return 7L;
                      });
            });

    assertThat(sent).isEqualTo(7);
    assertThat(sender[0].getName()).isEqualTo(AppendInterrupts.THREAD_NAME);
    assertThat(sender[0].isVirtual()).isTrue();
    assertThat(inherited[0]).isNull();
    assertThat(loader[0]).isSameAs(AppendInterrupts.class.getClassLoader());
  }

  static Stream<Arguments> failures() {
    return Stream.of(
            new SQLException("failed", "57014"),
            new IllegalArgumentException("failed"),
            new AssertionError("failed"))
        .flatMap(failure -> Stream.of(Arguments.of(failure, true), Arguments.of(failure, false)));
  }

  @ParameterizedTest
  @MethodSource("failures")
  void aFailureOfTheFlightIsTheCallersUnchanged(Throwable failure, boolean virtual)
      throws Exception {
    Throwable thrown =
        on(
            virtual,
            () ->
                catchThrowable(
                    () ->
                        new AppendInterrupts()
                            .send(
                                () -> {
                                  switch (failure) {
                                    case SQLException e -> throw e;
                                    case RuntimeException e -> throw e;
                                    default -> throw (Error) failure;
                                  }
                                })));

    assertThat(thrown).isSameAs(failure);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aPendingInterruptIsBackWhenItIsDelivered(boolean virtual) throws Exception {
    boolean[] flags = new boolean[3];

    on(
        virtual,
        () -> {
          Thread.currentThread().interrupt();
          AppendInterrupts interrupts = new AppendInterrupts();
          interrupts.send(
              () -> {
                flags[0] = Thread.currentThread().isInterrupted();
                return 1L;
              });
          flags[1] = Thread.currentThread().isInterrupted();
          interrupts.deliver();
          flags[2] = Thread.currentThread().isInterrupted();
          return null;
        });

    assertThat(flags).containsExactly(false, false, true);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void withoutAnInterruptNoneIsDelivered(boolean virtual) throws Exception {
    boolean flag =
        on(
            virtual,
            () -> {
              AppendInterrupts interrupts = new AppendInterrupts();
              interrupts.send(() -> 1L);
              interrupts.deliver();
              return Thread.currentThread().isInterrupted();
            });

    assertThat(flag).isFalse();
  }

  @Test
  void anInterruptedVirtualThreadWaitsForItsFlight() throws Exception {
    CountDownLatch sending = new CountDownLatch(1);
    CountDownLatch answered = new CountDownLatch(1);
    boolean[] flags = new boolean[2];
    FutureTask<Long> append =
        new FutureTask<>(
            () -> {
              AppendInterrupts interrupts = new AppendInterrupts();
              long sent =
                  interrupts.send(
                      () -> {
                        sending.countDown();
                        flags[0] = catchThrowable(answered::await) instanceof InterruptedException;
                        return 7L;
                      });
              interrupts.deliver();
              flags[1] = Thread.currentThread().isInterrupted();
              return sent;
            });
    Thread caller = Thread.ofVirtual().start(append);
    sending.await();

    for (int i = 0; i < 3; i++) {
      caller.interrupt();
      await().until(() -> !caller.isInterrupted());
    }
    assertThat(append.isDone()).isFalse();
    answered.countDown();

    assertThat(append.get()).isEqualTo(7);
    assertThat(flags[0]).as("the interrupt reached the flight").isFalse();
    assertThat(flags[1]).as("the interrupt is kept").isTrue();
  }

  @Test
  void aThreadThatCannotBeStarted_sendsNothing() throws Exception {
    RejectedExecutionException refused = new RejectedExecutionException("no carrier");
    AtomicBoolean sent = new AtomicBoolean();
    AtomicReference<Thread> kept = new AtomicReference<>();

    Throwable thrown =
        on(
            true,
            () ->
                catchThrowable(
                    () ->
                        new AppendInterrupts(
                                thread -> {
                                  kept.set(thread);
                                  throw refused;
                                })
                            .send(() -> sent.getAndSet(true))));

    assertThat(thrown).isSameAs(refused);
    assertThat(sent).isFalse();
    // The append was reported as failed, so a thread that runs after all sends nothing.
    kept.get().start();
    assertThat(kept.get().join(Duration.ofSeconds(10))).isTrue();
    assertThat(sent).isFalse();
  }

  @Test
  void aThreadThatRunsAlthoughItsStartFailed_sendsTheFlightAndIsWaitedFor() throws Exception {
    long sent =
        on(
            true,
            () ->
                new AppendInterrupts(
                        thread -> {
                          thread.start();
                          catchThrowable(thread::join);
                          throw new OutOfMemoryError("injected");
                        })
                    .send(() -> 7L));

    assertThat(sent).isEqualTo(7);
  }

  private static <T> T on(boolean virtual, Callable<T> work) throws Exception {
    FutureTask<T> task = new FutureTask<>(work);
    Thread.Builder builder = virtual ? Thread.ofVirtual() : Thread.ofPlatform();
    builder.start(task);
    return task.get();
  }
}
