package org.streamrune.runtime;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;

/**
 * A named lease over a {@link SubscriptionLeadership}, shared by the components of one process that
 * must lead together: a saga type's subscription, its timeout runner and its compensation-retry
 * sweeper ({@link SagaRunner#lease()}).
 *
 * <p>One component is the <b>anchor</b>: the subscription, through {@link #anchor()}. It alone
 * acquires and resigns the lease. The others are <b>followers</b>: they act while {@link
 * #isLeadingHere()} — an anchor is open in this process and the lease is held — and never acquire
 * or resign. A follower's stop therefore never drops the lease, and the lease is resigned exactly
 * once, when the anchor closes. A process with no anchor never leads, however many followers it
 * runs; a follower there acts nowhere.
 *
 * <p>One anchor at a time per lease object: {@link #anchor()} refuses a second one while the first
 * is open. An anchor that opens while the one before it is still giving the lease back stands by
 * until that is done: a resign names no holder within the process, and would end the lease of the
 * new one. Leadership decides nothing about correctness: the saga row's compare-and-swap, the
 * command inbox and the forward fence hold during every handover overlap, with or without a lease.
 *
 * <p>A lease over {@link SubscriptionLeadership#NOOP}, and {@link #ungated()}, is <em>ungated</em>:
 * it leads everywhere, has no anchor and issues no statement.
 *
 * <p>The anchor writes one {@code INFO} line each time this process takes the lease ({@code ... now
 * leads}) and each time a check finds it gone ({@code ... has lost it}), naming the lease; a
 * standby's polls, a leader's steady polls and a deliberate {@linkplain Anchor#close() close} write
 * none. Logger: {@code org.streamrune.runtime.SubscriptionLease}.
 */
public final class SubscriptionLease {

  private static final Logger log = LoggerFactory.getLogger(SubscriptionLease.class);

  private static final SubscriptionLease UNGATED =
      new SubscriptionLease(
          SubscriptionLeadership.NOOP, SubscriptionName.of("ungated"), System::nanoTime);

  private final SubscriptionLeadership leadership;
  private final SubscriptionName name;
  private final boolean gated;
  private final LongSupplier nanoTime;
  // Guards openAnchor, everAnchored, resigning and each anchor's closed flag; never held across a
  // call to the leadership.
  private final ReentrantLock lock = new ReentrantLock();
  private volatile Anchor openAnchor;
  private volatile boolean everAnchored;
  // The resigns of closed anchors that have not returned. Raised before the next anchor can open,
  // so an open anchor that has led finds none.
  private volatile int resigning;

  private SubscriptionLease(
      SubscriptionLeadership leadership, SubscriptionName name, LongSupplier nanoTime) {
    this.leadership = leadership;
    this.name = name;
    this.gated = leadership != SubscriptionLeadership.NOOP;
    this.nanoTime = nanoTime;
  }

  /**
   * A lease named {@code name} over {@code leadership}; ungated when {@code leadership} is {@code
   * NOOP}.
   *
   * @param leadership the leadership the lease is held in, {@link SubscriptionLeadership#NOOP} for
   *     none
   * @param name the consumer name the lease is held under
   * @return the lease
   */
  public static SubscriptionLease of(SubscriptionLeadership leadership, SubscriptionName name) {
    return of(leadership, name, System::nanoTime);
  }

  /**
   * As {@link #of(SubscriptionLeadership, SubscriptionName)}, with the clock of the attempt
   * throttle; for tests.
   */
  static SubscriptionLease of(
      SubscriptionLeadership leadership, SubscriptionName name, LongSupplier nanoTime) {
    Objects.requireNonNull(leadership, "leadership is required");
    Objects.requireNonNull(name, "name is required");
    return new SubscriptionLease(
        leadership, name, Objects.requireNonNull(nanoTime, "nanoTime is required"));
  }

  /**
   * The lease of a subscription that takes none: it delivers on every replica.
   *
   * @return an ungated lease
   */
  public static SubscriptionLease ungated() {
    return UNGATED;
  }

  /**
   * The consumer name the lease is held under.
   *
   * @return the consumer name the lease is held under
   */
  public SubscriptionName name() {
    return name;
  }

  /**
   * Whether this lease takes a real leadership: {@code false} over {@link
   * SubscriptionLeadership#NOOP}.
   *
   * @return {@code true} if the lease takes a real leadership
   */
  public boolean isGated() {
    return gated;
  }

  /**
   * Opens the one anchor of this lease in this process.
   *
   * @throws IllegalStateException when the lease is ungated, or while another anchor of it is open
   * @return the anchor of this lease, which the caller closes when done
   */
  public Anchor anchor() {
    if (!gated) {
      throw new IllegalStateException(
          "The lease '"
              + name
              + "' is ungated and has no anchor: a subscription without a lease"
              + " delivers without one");
    }
    lock.lock();
    try {
      if (openAnchor != null) {
        throw new IllegalStateException(
            "The lease '"
                + name
                + "' already has a delivering subscription in this process: build"
                + " one subscription per lease (one per saga type for a saga runner's lease)");
      }
      Anchor anchor = new Anchor();
      openAnchor = anchor;
      everAnchored = true;
      return anchor;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Whether this process leads: always for an ungated lease; for a gated one, while an anchor is
   * open and the leadership reports the lease held. A local read: no statement.
   *
   * @return {@code true} if this process leads now
   */
  public boolean isLeadingHere() {
    if (!gated) {
      return true;
    }
    return openAnchor != null && isHeld();
  }

  /** Whether the lease is held here, and not being given back by a closed anchor. */
  private boolean isHeld() {
    return resigning == 0 && leadership.current(name).isPresent();
  }

  /** Gives the lease back; {@link #resigning} was raised for it under the lock. */
  private void resign() {
    try {
      leadership.resign(name);
    } finally {
      lock.lock();
      try {
        resigning--;
      } finally {
        lock.unlock();
      }
    }
  }

  /**
   * {@link LeaseRole#UNGATED}, or {@link LeaseRole#LEADING} while {@link #isLeadingHere()}, else
   * {@link LeaseRole#STANDBY}.
   *
   * @return the role of this process for the lease
   */
  public LeaseRole role() {
    if (!gated) {
      return LeaseRole.UNGATED;
    }
    return isLeadingHere() ? LeaseRole.LEADING : LeaseRole.STANDBY;
  }

  /**
   * Whether an anchor of this lease has been opened in this process since the lease was built.
   *
   * @return {@code true} if an anchor of this lease has been opened in this process
   */
  public boolean everAnchored() {
    return everAnchored;
  }

  /**
   * The anchor of a gated lease: the one component that acquires and resigns it. {@link #lead} and
   * {@link #stillLeads} are called by one thread at a time (the subscription's poll serialisation);
   * {@link #close} by any thread.
   */
  public final class Anchor implements AutoCloseable {
    private volatile boolean closed;
    // The role this anchor last reported in the log: true from the line "now leads" until the line
    // "has lost it" (or its close). Written by the polling thread, reset by close().
    private volatile boolean leading;
    private boolean attempted;
    private long lastAttemptNanos;

    private Anchor() {}

    /**
     * Whether this process leads now, acquiring the lease when it does not: {@code true} at once
     * while the lease is held (no statement). Otherwise one {@code tryAcquire} — unless the
     * previous attempt of this anchor is younger than {@code minAttemptInterval}, then {@code
     * false} with no statement; {@code false} too, and no attempt, while an anchor before this one
     * gives the lease back. A grant that arrives after {@link #close()} ran is given back. {@code
     * false} after {@link #close()}.
     *
     * @param minAttemptInterval the shortest time between two acquisition attempts of this anchor
     * @return {@code true} if this process leads now
     */
    public boolean lead(Duration minAttemptInterval) {
      Objects.requireNonNull(minAttemptInterval, "minAttemptInterval is required");
      if (closed) {
        return false;
      }
      if (resigning > 0) {
        return false;
      }
      if (isHeld()) {
        tookLease();
        return true;
      }
      lostLease();
      long now = nanoTime.getAsLong();
      if (attempted && now - lastAttemptNanos < TimeUnit.NANOSECONDS.convert(minAttemptInterval)) {
        return false;
      }
      attempted = true;
      lastAttemptNanos = now;
      if (leadership.tryAcquire(name).isEmpty()) {
        return false;
      }
      lock.lock();
      try {
        if (!closed) {
          tookLease();
          return true;
        }
        if (openAnchor != null) {
          return false; // a newer anchor of this lease owns the name now: leave the grant to it
        }
        resigning++;
      } finally {
        lock.unlock();
      }
      resign(); // close() ran while the acquire was in flight
      return false;
    }

    /**
     * Whether this anchor is open and the lease is still held; a local read, no statement.
     *
     * @return {@code true} if this anchor is open and the lease is still held
     */
    public boolean stillLeads() {
      if (closed) {
        return false;
      }
      if (isHeld()) {
        return true;
      }
      lostLease();
      return false;
    }

    /** The one line per STANDBY to LEADING change. */
    private void tookLease() {
      if (!leading && !closed) {
        leading = true;
        log.info("Lease '{}': this process now leads it", name);
      }
    }

    /** The one line per LEADING to STANDBY change, found by a check; none for a close. */
    private void lostLease() {
      if (leading) {
        leading = false;
        log.info(
            "Lease '{}': this process has lost it (the lease is gone; it stands by until it"
                + " takes it again)",
            name);
      }
    }

    /** Closes this anchor and resigns the lease; idempotent. The resign is no-throw by contract. */
    @Override
    public void close() {
      lock.lock();
      try {
        if (closed) {
          return;
        }
        closed = true;
        leading = false;
        resigning++;
        if (openAnchor == this) {
          openAnchor = null;
        }
      } finally {
        lock.unlock();
      }
      resign();
    }

    /** Whether {@link #close()} has run; for tests. */
    boolean isClosed() {
      return closed;
    }
  }
}
