package org.streamrune.runtime;

import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The store reads of a health call, bounded in time and in number. A health endpoint is asked every
 * few seconds, by several probes at once, and most of all while the database is in trouble: a call
 * waits for {@link #LIMIT} at most, and a store is sent one statement at a time, so that calls that
 * gave up do not take the connections of the pool one after the other.
 */
final class HealthReads {

  /** How long one {@link #run} waits for its answers. */
  static final Duration LIMIT = Duration.ofSeconds(2);

  private final Duration limit;
  private final Map<Object, ReentrantLock> oneAtATime =
      Collections.synchronizedMap(new IdentityHashMap<>());

  HealthReads(Duration limit) {
    this.limit = limit;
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
   * or the limit has passed. A read that is running then ends by itself, for it is not interrupted:
   * an interrupt would close the connection under it. The reads after it do not start.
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
    ReentrantLock turn = oneAtATime.computeIfAbsent(store, _ -> new ReentrantLock());
    try {
      if (!turn.tryLock(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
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
      turn.unlock();
    }
  }
}
