package org.streamrune.testsupport;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.sql.DataSource;

/**
 * A {@code DataSource} on which background loops hang: a thread whose name starts with one of the
 * given ones does not get a connection before it is released, whatever interrupts it. Every other
 * thread gets its connection from the data source behind this one.
 */
public final class HeldLoopsDataSource {

  private static final class HeldLoop {
    private final CountDownLatch arrived = new CountDownLatch(1);
    private final CountDownLatch interrupted = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);
    private volatile Thread thread;
  }

  private final Map<String, HeldLoop> loops = new LinkedHashMap<>();
  private final DataSource proxy;

  /**
   * Holds the threads of some loops.
   *
   * @param delegate the data source that hands out the connections; closed with this one
   * @param threadNames how the names of the threads to hold start, one per loop
   */
  public HeldLoopsDataSource(DataSource delegate, List<String> threadNames) {
    threadNames.forEach(name -> loops.put(name, new HeldLoop()));
    this.proxy =
        (DataSource)
            Proxy.newProxyInstance(
                HeldLoopsDataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class, AutoCloseable.class},
                (self, method, args) -> {
                  switch (method.getName()) {
                    case "equals" -> {
                      return self == args[0];
                    }
                    case "hashCode" -> {
                      return System.identityHashCode(self);
                    }
                    case "close" -> {
                      if (delegate instanceof AutoCloseable closeable) {
                        closeable.close();
                      }
                      return null;
                    }
                    case "getConnection" -> holdALoop();
                    default -> {
                      /* every other method only delegates */
                    }
                  }
                  try {
                    return method.invoke(delegate, args);
                  } catch (InvocationTargetException e) {
                    throw e.getCause();
                  }
                });
  }

  /** The data source to give to the application. */
  public DataSource dataSource() {
    return proxy;
  }

  /** Waits until a thread of every loop hangs, and returns the names of the loops that do not. */
  public List<String> awaitAllHeld() throws InterruptedException {
    return missingAfter(in20Seconds(), loop -> loop.arrived);
  }

  /** Waits until every hanging thread is interrupted, and returns the loops whose is not. */
  public List<String> awaitAllInterrupted() throws InterruptedException {
    return missingAfter(in20Seconds(), loop -> loop.interrupted);
  }

  /** Lets the thread of one loop go on, and waits until it has ended. */
  public boolean releaseAndAwaitTheEnd(String threadName) throws InterruptedException {
    HeldLoop loop = loops.get(threadName);
    loop.released.countDown();
    loop.thread.join(TimeUnit.SECONDS.toMillis(20));
    return !loop.thread.isAlive();
  }

  /** Lets every held thread go on. */
  public void release() {
    loops.values().forEach(loop -> loop.released.countDown());
  }

  private static long in20Seconds() {
    return System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
  }

  private List<String> missingAfter(long deadline, Function<HeldLoop, CountDownLatch> latch)
      throws InterruptedException {
    for (HeldLoop loop : loops.values()) {
      latch.apply(loop).await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
    }
    return loops.entrySet().stream()
        .filter(entry -> latch.apply(entry.getValue()).getCount() > 0)
        .map(Map.Entry::getKey)
        .toList();
  }

  private void holdALoop() {
    String name = Thread.currentThread().getName();
    loops.entrySet().stream()
        .filter(loop -> name.startsWith(loop.getKey()))
        .findFirst()
        .ifPresent(loop -> stay(loop.getValue()));
  }

  private static void stay(HeldLoop loop) {
    loop.thread = Thread.currentThread();
    loop.arrived.countDown();
    boolean interrupted = false;
    while (true) {
      try {
        loop.released.await();
        break;
      } catch (InterruptedException _) {
        interrupted = true; // it hangs: an interrupt does not end it
        loop.interrupted.countDown();
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
