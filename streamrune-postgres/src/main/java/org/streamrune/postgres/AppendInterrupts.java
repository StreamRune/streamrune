package org.streamrune.postgres;

import java.sql.SQLException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Holds the interrupts of an appending thread back while its append is in the database.
 *
 * <p>On a virtual thread an interrupt closes the socket at the next blocking call. A flight is sent
 * whole, its {@code COMMIT} included, before the first of those calls, so the server would commit
 * an append that its caller sees fail. Therefore:
 *
 * <ul>
 *   <li>a pending interrupt is taken from the thread when the instance is created, before the
 *       connection is borrowed, and set again by {@link #deliver()}, after it was returned;
 *   <li>a virtual thread has its flight sent by a thread of its own, which nobody interrupts, and
 *       waits for it whatever happens ({@link #send}). An interrupt of a platform thread does not
 *       reach its socket, so it sends the flight itself.
 * </ul>
 *
 * <p>Elsewhere an interrupt that arrives on a virtual thread acts as it does on any JDBC call.
 * While the connection is borrowed it fails the append before anything is sent; during the rollback
 * of a refused flight it aborts the connection. Nothing is stored in either case.
 *
 * <p>One instance belongs to one flight, on its append's thread. An append that is sent again has
 * one per flight, so an interrupt is back on the thread for the pause between them. One without a
 * flight holds back the interrupt a thread brings to the read of a recorded result.
 */
final class AppendInterrupts {

  /** The name of the thread that sends a virtual thread's flight. */
  static final String THREAD_NAME = "streamrune-append-flight";

  /** Sends a bound flight and waits for its outcome. */
  @FunctionalInterface
  interface Flight<T> {
    T send() throws SQLException;
  }

  private final Consumer<Thread> start;
  private boolean held = Thread.interrupted();

  AppendInterrupts() {
    this(Thread::start);
  }

  /** As {@link #AppendInterrupts()}; a sending thread is started by {@code start}. */
  AppendInterrupts(Consumer<Thread> start) {
    this.start = start;
  }

  /**
   * Sends {@code flight} and returns, or throws unchanged, what it does. The thread that sends a
   * virtual caller's flight inherits nothing from the caller (no thread locals, not its context
   * class loader); everything else an append does with its connection, the making and binding of
   * the statement included, stays on the caller's thread, which a transaction manager or a routing
   * {@code DataSource} may know.
   */
  <T> T send(Flight<T> flight) throws SQLException {
    if (!Thread.currentThread().isVirtual()) {
      return flight.send();
    }
    AtomicBoolean taken = new AtomicBoolean();
    FutureTask<T> task =
        new FutureTask<>(() -> taken.compareAndSet(false, true) ? flight.send() : null);
    Thread sender =
        Thread.ofVirtual().name(THREAD_NAME).inheritInheritableThreadLocals(false).unstarted(task);
    sender.setContextClassLoader(AppendInterrupts.class.getClassLoader());
    try {
      start.accept(sender);
    } catch (RuntimeException | VirtualMachineError refused) {
      // Error exemption (multi-catch: rethrown unchanged while the flight is still the caller's;
      // dropped once the sender took it, whose outcome the caller then waits for).
      // The JVM may still run a thread whose start it reported as failed. The flight is the
      // sender's once the sender took it.
      if (taken.compareAndSet(false, true)) {
        throw refused;
      }
    }
    return outcome(task);
  }

  /** Waits for {@code task} through every interrupt. */
  private <T> T outcome(FutureTask<T> task) throws SQLException {
    while (true) {
      try {
        return task.get();
      } catch (InterruptedException _) {
        held = true;
      } catch (ExecutionException e) {
        switch (e.getCause()) {
          case SQLException failure -> throw failure;
          case RuntimeException failure -> throw failure;
          case Error failure -> throw failure;
          default -> throw new IllegalStateException(e.getCause());
        }
      }
    }
  }

  /** Sets the interrupt status again when an interrupt was held back. */
  void deliver() {
    if (held) {
      Thread.currentThread().interrupt();
    }
  }
}
