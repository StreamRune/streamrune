package org.streamrune.crypto.sqlite;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.crypto.CryptoForgetSignal;
import org.streamrune.sqlite.SqliteDatabase;

/**
 * The {@link CryptoForgetSignal} of a SQLite database: a forget published here reaches, in this
 * JVM, every subscriber of every open signal on the same database file, the publisher's own
 * included. One SQLite database serves exactly one application instance (its instance guard refuses
 * a second process), so the JVM is the whole fleet and no transport is needed: this replaces
 * PostgreSQL's {@code LISTEN/NOTIFY}.
 *
 * <p><b>Delivery.</b> {@link #publish(String)} hands the token to each subscriber on the
 * publisher's thread, before it returns. The publish is a best-effort fan-out, and each subscriber
 * is isolated: what one subscriber throws never keeps the token from the subscribers of the other
 * signals on the file, and a publish never fails the {@code deleteKey} it follows, short of a
 * {@link VirtualMachineError}. A {@code null} token is ignored.
 *
 * <ul>
 *   <li>An exception a subscriber throws is logged at WARN, and the signal keeps delivering to it.
 *   <li>Any other {@link Error} (a {@link LinkageError} or an {@link AssertionError}, say) is the
 *       subscriber's: it ends the signal that owns the subscriber for good. That signal removes its
 *       subscribers, {@link #isListening()} turns {@code false} and {@link
 *       #isListeningTerminated()} {@code true}, which the framework health indicators report as
 *       {@code DOWN}, and one {@code ERROR} is logged. The publisher does not see the {@code
 *       Error}.
 *   <li>A {@link VirtualMachineError} ({@link OutOfMemoryError}, {@link StackOverflowError}) is a
 *       condition of the publisher's thread, not of one subscriber: it ends no signal, and the
 *       publish throws it once every other subscriber on the file has had the token. When several
 *       subscribers throw one, the first is thrown and the others are suppressed on it.
 * </ul>
 *
 * <p>Until a restart, the subscribers of an ended signal hear no forget: a {@code
 * CachedCryptoEngine} among them keeps what it cached for at most its write-TTL, and one whose own
 * eviction threw the {@code Error} has already stopped serving what that eviction should have
 * removed. The other signals on the file keep hearing.
 *
 * <p><b>Hearing.</b> A subscriber hears from the moment {@link #subscribe(Consumer, Runnable)}
 * registers it: its {@code onListening} runs once, there, on the subscribing thread, and a token
 * published meanwhile waits until it has returned, so no forget falls between the eviction {@code
 * onListening} does and the first token. There is no connection to lose, so it never runs again. An
 * {@link Error} its {@code onListening} throws, a {@link VirtualMachineError} included, ends the
 * signal as a subscriber's {@code Error} does (removing that subscriber too, so it is never handed
 * a token) and is thrown to the subscribing thread. {@link #isSubscribed()} is {@code true} from
 * the first subscribe until {@link #close()}, and so is {@link #isListening()}, except once the
 * signal has ended.
 *
 * <p><b>Closing.</b> {@link #close()} removes this signal's subscribers: nothing reaches them
 * afterwards, while the other signals on the file keep hearing. A subscribe after the close, or
 * after the signal ended, registers nothing; a publish after either still reaches the other
 * signals. Callbacks run under a lock of their subscriber, so they must not block on another
 * subscriber's work, nor call a method of this signal: closing or ending a signal waits for its
 * running callbacks.
 */
public final class InProcessCryptoForgetSignal implements CryptoForgetSignal {

  private static final Logger log = LoggerFactory.getLogger(InProcessCryptoForgetSignal.class);

  /** The subscribers of every open signal in this JVM, by canonical database file. */
  private static final ConcurrentHashMap<Path, Set<Subscriber>> CHANNELS =
      new ConcurrentHashMap<>();

  private final Path file;

  /** This signal's subscribers; guarded by {@code lifecycle}. */
  private final List<Subscriber> own = new ArrayList<>();

  private final Object lifecycle = new Object();
  private boolean subscribed;
  private boolean closed;

  /** Set, and never cleared, when a subscriber's {@link Error} ended this signal. */
  private boolean terminated;

  /**
   * A signal on the database file of {@code database}. The signal keeps the file's path, not the
   * handle: closing the handle stays the caller's.
   *
   * @param database the database whose forgets the signal carries
   * @throws IllegalArgumentException if {@code database} is {@code null}
   */
  public InProcessCryptoForgetSignal(SqliteDatabase database) {
    if (database == null) {
      throw new IllegalArgumentException("database must not be null");
    }
    this.file = database.file();
  }

  /**
   * One registered listener. Its monitor orders delivery after its {@code onListening} and stops
   * delivery once it is removed. {@link #close()} and the end of the signal take {@code lifecycle}
   * first and then each subscriber's monitor, waiting for a callback that runs. The one place that
   * takes {@code lifecycle} under a subscriber's monitor is {@link #subscribe(Consumer, Runnable)},
   * while it registers a subscriber that no other thread can reach yet; the signal is ended only
   * after a callback returned and its subscriber's monitor was released.
   */
  private final class Subscriber {
    private final Consumer<String> onForget;
    private boolean removed;

    private Subscriber(Consumer<String> onForget) {
      this.onForget = onForget;
    }

    /**
     * Hands {@code token} to the callback. Returns the {@link Error} that ends this subscriber's
     * signal, after marking the subscriber removed so no later token reaches it; {@code null}
     * otherwise. A {@link VirtualMachineError} is thrown, and an exception is logged.
     */
    private synchronized Error deliver(String token) {
      if (removed) {
        return null;
      }
      try {
        onForget.accept(token);
      } catch (Throwable failure) {
        // Error exemption (fan-out: a VirtualMachineError propagates to the loop, which rethrows it
        // after the loop; any other Error ends this subscriber and is reported).
        if (failure instanceof VirtualMachineError fatal) {
          throw fatal;
        }
        if (failure instanceof Error error) {
          removed = true;
          return error;
        }
        log.warn("A crypto-forget listener threw while handling a token", failure);
      }
      return null;
    }

    private synchronized void remove() {
      removed = true;
    }

    private InProcessCryptoForgetSignal signal() {
      return InProcessCryptoForgetSignal.this;
    }
  }

  @Override
  public void publish(String token) {
    if (token == null) {
      return;
    }
    Set<Subscriber> channel = CHANNELS.get(file);
    if (channel == null) {
      return;
    }
    VirtualMachineError fatal = null;
    for (Subscriber subscriber : channel) {
      try {
        Error failure = subscriber.deliver(token);
        if (failure != null) {
          subscriber.signal().terminate(failure);
        }
      } catch (VirtualMachineError e) {
        // Error exemption (fan-out: a VirtualMachineError is remembered and rethrown after the
        // loop).
        fatal = firstOf(fatal, e);
      } catch (Exception | Error reportFailure) {
        // Error exemption (swallow of a failed report: the report of this subscriber's failure
        // threw; the loop goes on).
        // Reporting this subscriber's failure failed: a log call threw, for one on a throwable
        // whose getMessage() throws. What health reads is written before any log call, so the
        // remaining subscribers still get the token, and nothing is left to report it with.
      }
    }
    if (fatal != null) {
      throw fatal;
    }
  }

  /**
   * The {@link VirtualMachineError} a publish throws: the first, with the later ones suppressed on
   * it. The JVM can throw one preallocated instance from two places, and an error cannot suppress
   * itself; a suppression that cannot be recorded where memory ran out is given up.
   */
  private static VirtualMachineError firstOf(VirtualMachineError first, VirtualMachineError next) {
    if (first == null) {
      return next;
    }
    if (first != next) {
      try {
        first.addSuppressed(next);
      } catch (VirtualMachineError _) {
        // Error exemption (swallow of a failed addSuppressed under a VirtualMachineError).
        // The first error is what the publish throws; only the note of the later one is lost.
      }
    }
    return first;
  }

  @Override
  public void subscribe(Consumer<String> onForget, Runnable onListening) {
    if (onForget == null) {
      throw new IllegalArgumentException("listener must not be null");
    }
    if (onListening == null) {
      throw new IllegalArgumentException("onListening must not be null");
    }
    Subscriber subscriber = new Subscriber(onForget);
    Error failure = null;
    // The subscriber's monitor is held from before it joins the channel until its onListening has
    // returned, so a token published meanwhile waits for the eviction instead of preceding it.
    synchronized (subscriber) {
      synchronized (lifecycle) {
        if (closed || terminated) {
          return;
        }
        own.add(subscriber);
        // compute, not computeIfAbsent(...).add: a close of another signal that empties the
        // channel removes it atomically, and an add to the removed set would never be heard.
        CHANNELS.compute(
            file,
            (f, channel) -> {
              Set<Subscriber> joined = channel == null ? ConcurrentHashMap.newKeySet() : channel;
              joined.add(subscriber);
              return joined;
            });
        subscribed = true;
      }
      try {
        onListening.run();
      } catch (Error e) {
        // Error exemption (subscribe: the subscriber ends, then the Error is rethrown).
        // Marked under its monitor, so a token waiting for onListening is not delivered to it.
        subscriber.removed = true;
        failure = e;
      }
    }
    if (failure != null) {
      // Ended outside the subscriber's monitor, keeping the lock order of close().
      terminate(failure);
      throw failure;
    }
  }

  @Override
  public boolean isSubscribed() {
    synchronized (lifecycle) {
      return subscribed && !closed;
    }
  }

  /** {@code true} from the first subscribe until {@link #close()} or until the signal ended. */
  @Override
  public boolean isListening() {
    synchronized (lifecycle) {
      return subscribed && !closed && !terminated;
    }
  }

  /**
   * {@code true} once a subscriber's {@link Error} ended this signal (see the class javadoc); it
   * stays {@code true}, also after {@link #close()}.
   */
  @Override
  public boolean isListeningTerminated() {
    synchronized (lifecycle) {
      return terminated;
    }
  }

  /**
   * Ends this signal on {@code fatal}: removes its subscribers and logs one {@code ERROR}. The
   * state is written before the log call, so what health reads does not depend on the call
   * succeeding. A later {@code Error} of the ended signal, or one that comes after its close, is
   * logged at WARN.
   */
  private void terminate(Error fatal) {
    boolean first;
    synchronized (lifecycle) {
      first = !terminated && !closed;
      if (first) {
        terminated = true;
        removeSubscribers();
      }
    }
    if (first) {
      log.error(
          "A crypto-forget subscriber of the in-process signal threw an unrecoverable error: the"
              + " signal stops delivering to its subscribers until the application is restarted,"
              + " while the other signals on the database file keep hearing. What their caches"
              + " hold stays bounded by the cache write-TTL, and a cache whose own eviction failed"
              + " serves nothing that eviction should have removed. Health reports DOWN; restart"
              + " the application. Signal: {}",
          this,
          fatal);
    } else {
      log.warn(
          "A crypto-forget subscriber of an ended or closed in-process signal threw. Signal: {}",
          this,
          fatal);
    }
  }

  /** Removes this signal's subscribers; calling it again does nothing. */
  @Override
  public void close() {
    synchronized (lifecycle) {
      if (closed) {
        return;
      }
      closed = true;
      removeSubscribers();
    }
  }

  /** Removes this signal's subscribers from the channel; the caller holds {@code lifecycle}. */
  private void removeSubscribers() {
    for (Subscriber subscriber : own) {
      subscriber.remove();
      CHANNELS.computeIfPresent(
          file,
          (f, channel) -> {
            channel.remove(subscriber);
            return channel.isEmpty() ? null : channel;
          });
    }
    own.clear();
  }

  @Override
  public String toString() {
    return "InProcessCryptoForgetSignal[" + file + "]";
  }
}
