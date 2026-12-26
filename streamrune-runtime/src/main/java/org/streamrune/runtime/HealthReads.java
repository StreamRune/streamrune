package org.streamrune.runtime;

import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * The store reads of a health call, bounded in time and in number. A health endpoint is asked every
 * few seconds, by several probes at once, and most of all while the database is in trouble: a call
 * waits for {@link #LIMIT} at most, and a store is sent one statement at a time, so that calls that
 * gave up do not take the connections of the pool one after the other.
 *
 * <p>A statement on a connection whose peer is gone may never return. It keeps the next one back
 * for {@link #STUCK_AFTER}; then a new one is sent beside it, up to {@link #MAX_OUTSTANDING} for
 * one store. Beyond that the oldest is interrupted, which closes its connection, and the next is
 * sent when it has ended. Once a read has ended, those that began before it are interrupted too:
 * they are stuck, and each holds a connection of the pool.
 */
final class HealthReads {

  /** How long one {@link #run} waits for its answers. */
  static final Duration LIMIT = Duration.ofSeconds(2);

  /** How long a read that does not return keeps its store to itself. */
  static final Duration STUCK_AFTER = Duration.ofSeconds(30);

  /** How many reads of one store may be running, the stuck ones included. */
  static final int MAX_OUTSTANDING = 3;

  private final Duration limit;
  private final Duration stuckAfter;
  private final Map<Object, Turn> turns = Collections.synchronizedMap(new IdentityHashMap<>());

  HealthReads() {
    this(LIMIT, STUCK_AFTER);
  }

  HealthReads(Duration limit, Duration stuckAfter) {
    this.limit = limit;
    this.stuckAfter = stuckAfter;
  }

  /**
   * What a read or a probe came to.
   *
   * @param value the answer; meaningless when there is a failure
   * @param failure what was thrown instead, or {@code null}
   */
  record Answer<T>(T value, Throwable failure) {
    boolean failed() {
      return failure != null;
    }
  }

  /**
   * Asks a store or a component of the application. Whatever it throws is its answer, an {@code
   * AssertionError} or a {@code NoClassDefFoundError} included; only a {@link VirtualMachineError}
   * passes.
   */
  static <T> Answer<T> ask(Callable<T> question) {
    try {
      return new Answer<>(question.call(), null);
    } catch (VirtualMachineError fatal) {
      throw fatal;
    } catch (Throwable failure) {
      return new Answer<>(null, failure);
    }
  }

  /**
   * Runs the reads of each store in order, the stores side by side, and returns when all are done
   * or the limit has passed. A read that is running then goes on; the reads after it do not start.
   *
   * <p>The reads run on threads of their own, so a read left behind may still store its answer
   * after this method returned.
   *
   * @param readsByStore the reads, by the store they go to; a read does not throw
   */
  void run(Map<Object, List<Runnable>> readsByStore) {
    long deadline = System.nanoTime() + limit.toNanos();
    var done = new CountDownLatch(readsByStore.size());
    readsByStore.forEach(
        (store, reads) ->
            Thread.ofVirtual()
                .name("streamrune-health-read")
                .start(
                    () -> {
                      try {
                        runInOrder(store, reads, deadline);
                      } finally {
                        done.countDown();
                      }
                    }));
    try {
      done.await(limit.toNanos(), TimeUnit.NANOSECONDS);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
  }

  private void runInOrder(Object store, List<Runnable> reads, long deadline) {
    Turn turn = turns.computeIfAbsent(store, _ -> new Turn());
    try {
      if (!turn.take(deadline, stuckAfter.toNanos())) {
        return;
      }
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return;
    }
    try {
      for (Runnable read : reads) {
        if (deadline - System.nanoTime() <= 0) {
          return;
        }
        read.run();
      }
    } finally {
      turn.end();
    }
  }

  /** The reads of one store that are running. */
  private static final class Turn {

    /** The threads that read and when each began, the oldest first; guarded by {@code this}. */
    private final LinkedHashMap<Thread, Long> running = new LinkedHashMap<>();

    /** Waits until this thread may read; {@code false} when that is not before the deadline. */
    synchronized boolean take(long deadline, long stuckAfter) throws InterruptedException {
      while (true) {
        long now = System.nanoTime();
        long left = deadline - now;
        if (left <= 0) {
          return false;
        }
        long untilStuck = running.isEmpty() ? 0 : running.lastEntry().getValue() + stuckAfter - now;
        if (untilStuck <= 0 && running.size() < MAX_OUTSTANDING) {
          running.put(Thread.currentThread(), now);
          return true;
        }
        if (untilStuck <= 0) {
          running.keySet().iterator().next().interrupt();
          untilStuck = left;
        }
        TimeUnit.NANOSECONDS.timedWait(this, Math.min(left, untilStuck));
      }
    }

    /** Ends this thread's turn, and interrupts every read that began before it. */
    synchronized void end() {
      for (Thread reader : running.keySet()) {
        if (reader == Thread.currentThread()) {
          break;
        }
        reader.interrupt();
      }
      running.remove(Thread.currentThread());
      notifyAll();
    }
  }
}
