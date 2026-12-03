package org.streamrune.postgres;

import java.sql.SQLException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;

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
 * <p>An interrupt that arrives on a virtual thread while it borrows the connection fails the append
 * before anything is sent. One instance belongs to one append, on its thread.
 */
final class AppendInterrupts {

  /** The name of the thread that sends a virtual thread's flight. */
  static final String THREAD_NAME = "streamrune-append-flight";

  /** Sends the flight and waits for its outcome. */
  @FunctionalInterface
  interface Flight {
    long send() throws SQLException;
  }

  private boolean held = Thread.interrupted();

  /**
   * Sends {@code flight} and returns, or throws unchanged, what it does. The thread that sends a
   * virtual caller's flight inherits nothing from the caller (no thread locals, not its context
   * class loader); everything else an append does with its connection stays on the caller's thread,
   * which a transaction manager may know.
   */
  long send(Flight flight) throws SQLException {
    if (!Thread.currentThread().isVirtual()) {
      return flight.send();
    }
    AtomicBoolean taken = new AtomicBoolean();
    FutureTask<Long> task =
        new FutureTask<>(() -> taken.compareAndSet(false, true) ? flight.send() : 0L);
    Thread sender =
        Thread.ofVirtual().name(THREAD_NAME).inheritInheritableThreadLocals(false).unstarted(task);
    sender.setContextClassLoader(AppendInterrupts.class.getClassLoader());
    try {
      sender.start();
    } catch (RuntimeException | VirtualMachineError refused) {
      // The JVM may still run a thread whose start it reported as failed. The flight is the
      // sender's once the sender took it.
      if (taken.compareAndSet(false, true)) {
        throw refused;
      }
    }
    return outcome(task);
  }

  /** Waits for {@code task} through every interrupt. */
  private long outcome(FutureTask<Long> task) throws SQLException {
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
