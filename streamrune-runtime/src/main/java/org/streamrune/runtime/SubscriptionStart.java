package org.streamrune.runtime;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/**
 * Where one subscription starts: decided once per instance at the top of its poll loop, and
 * recorded in its {@link OffsetStore}. The subscriptions share it.
 *
 * <p>The poll loop calls {@link #decideBeforeLease()} before it asks for its lease and {@link
 * #decideUnderLease()} once it leads, both before the first read. A position the builder states is
 * decided by the first, on a standby too, so that the head is the one of the moment the application
 * came up. A subscription that states none is decided by the second: a standby then makes no
 * statement, and a store that does not record the default start holds up no delivery.
 *
 * <p>Whatever a decision throws, except {@link SubscriptionStartRefusedException}, is tried again
 * by the loop after its backoff. Nothing is delivered in between. The head is read before the
 * conditional write that records it, so an event appended after that write is above every head read
 * before it: no transaction spans the two.
 *
 * @hidden
 */
@Internal
public final class SubscriptionStart {

  private static final Logger log = LoggerFactory.getLogger(SubscriptionStart.class);

  /** The pause between two reads of a caller that waits for the start. */
  private static final long AWAIT_INTERVAL_MS = 50;

  private final SubscriptionName subscriptionName;
  private final ProjectionName checkpoint;
  private final StartPosition stated;
  private final boolean mustBeStated;
  private final EventStore eventStore;
  private final OffsetStore offsetStore;

  // Written by the poll serialisation of the subscription, read by awaitBegun on any thread.
  private volatile boolean settled;

  // Touched under the poll serialisation only.
  private boolean accepted;
  private boolean recordFailureLogged;

  /**
   * @param subscriptionName the subscription's name, the key of its checkpoint
   * @param stated the position its builder states, or {@code null} for none
   * @param mustBeStated whether a subscription that states none is refused when it has no
   *     checkpoint and the event store holds events: a saga's
   * @param eventStore the store the subscription reads
   * @param offsetStore the store of its checkpoint
   */
  public SubscriptionStart(
      SubscriptionName subscriptionName,
      StartPosition stated,
      boolean mustBeStated,
      EventStore eventStore,
      OffsetStore offsetStore) {
    this.subscriptionName = Objects.requireNonNull(subscriptionName, "subscriptionName");
    this.checkpoint = ProjectionName.of(subscriptionName.value());
    this.stated = stated;
    this.mustBeStated = mustBeStated;
    this.eventStore = Objects.requireNonNull(eventStore, "eventStore");
    this.offsetStore = Objects.requireNonNull(offsetStore, "offsetStore");
  }

  /** Whether {@link #decideBeforeLease()} has a decision to make. */
  public boolean pendingBeforeLease() {
    return stated != null && !settled;
  }

  /**
   * Decides a stated position; does nothing for a subscription that states none.
   *
   * @return whether this call settled the start
   * @throws SubscriptionStartRefusedException when {@code HEAD} cannot be recorded, ever
   */
  public boolean decideBeforeLease() {
    if (!pendingBeforeLease()) {
      return false;
    }
    if (stated == StartPosition.HEAD) {
      decideHead();
    } else {
      decideBeginning();
    }
    settled = true;
    return true;
  }

  /**
   * Decides for a subscription that states no position: it begins at the first event.
   *
   * @return whether this call settled the start: the caller then asks once more whether it still
   *     leads, because the statements took time
   * @throws SubscriptionStartRefusedException when a position must be stated, the subscription has
   *     never begun and the event store holds events
   */
  public boolean decideUnderLease() {
    if (stated != null || settled) {
      return false;
    }
    if (offsetStore.getLastOffset(checkpoint).value() > 0) {
      settled = true;
      return true;
    }
    if (mustBeStated && !accepted && offsetStore.startOffset(checkpoint).isEmpty()) {
      refuseWhenHistoryIsStored();
    }
    accepted = true;
    try {
      if (offsetStore.startOffset(checkpoint).isEmpty()) {
        offsetStore.beginAt(checkpoint, GlobalOffset.initial());
      }
      settled = true;
    } catch (UnsupportedOperationException cannotRecord) {
      settled = true;
      logCannotRecord(cannotRecord);
    } catch (RuntimeException failed) {
      // The recorded start says no more than what the subscription does anyway, so its absence
      // delays no delivery. The next poll tries again.
      if (!recordFailureLogged && !Thread.currentThread().isInterrupted()) {
        recordFailureLogged = true;
        log.warn(
            "Subscription '{}' could not record that it begins at the first event. It delivers all"
                + " the same and tries again with its next poll",
            subscriptionName.value(),
            failed);
      }
    }
    return true;
  }

  /**
   * Waits until a start is recorded, by this instance or another one.
   *
   * @param timeout how long to wait; zero or less looks once
   * @param stopped whether the subscription has ended, so that no start will come from it
   * @return the recorded start; empty after the timeout, when the subscription has ended, and when
   *     it runs without a recorded start
   */
  public Optional<GlobalOffset> awaitBegun(Duration timeout, BooleanSupplier stopped) {
    Objects.requireNonNull(timeout, "timeout is required");
    long begin = System.nanoTime();
    while (true) {
      boolean ended = stopped.getAsBoolean();
      boolean decided = settled;
      try {
        Optional<GlobalOffset> start = offsetStore.startOffset(checkpoint);
        if (start.isPresent() || decided) {
          return start;
        }
      } catch (RuntimeException unanswered) {
        log.debug(
            "The start of subscription '{}' could not be read; reading again",
            subscriptionName.value(),
            unanswered);
      }
      long leftMs = timeout.minusNanos(System.nanoTime() - begin).toMillis();
      if (ended || leftMs <= 0) {
        return Optional.empty();
      }
      try {
        Thread.sleep(Math.min(leftMs, AWAIT_INTERVAL_MS));
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        return Optional.empty();
      }
    }
  }

  private void decideHead() {
    if (hasBegun()) {
      reportHeadNotApplied();
      return;
    }
    GlobalOffset head;
    try {
      head = eventStore.lastGlobalOffset();
    } catch (UnsupportedOperationException noHead) {
      throw refusal(
          "Subscription '"
              + subscriptionName.value()
              + "' is configured with startAt(StartPosition.HEAD), but its event store ("
              + eventStore.getClass().getName()
              + ") does not implement lastGlobalOffset(). Implement it, or forward it when the"
              + " store wraps another one. Nothing was delivered.",
          noHead);
    }
    boolean recorded;
    try {
      recorded = offsetStore.beginAt(checkpoint, head);
    } catch (UnsupportedOperationException cannotRecord) {
      throw refusal(
          "Subscription '"
              + subscriptionName.value()
              + "' is configured with startAt(StartPosition.HEAD), but its offset store ("
              + offsetStore.getClass().getName()
              + ") cannot record a start. An OffsetStore that wraps another one has to forward"
              + " beginAt(), startOffset() and discard() as well. Nothing was delivered.",
          cannotRecord);
    }
    if (!recorded) {
      reportHeadNotApplied(); // another instance recorded a start first
    } else if (head.value() == 0) {
      log.info(
          "Subscription '{}' begins at the head of an empty event store: it delivers every event"
              + " appended from now on",
          subscriptionName.value());
    } else {
      log.info(
          "Subscription '{}' begins at the head of the event store, after offset {}: the events up"
              + " to that offset are not delivered",
          subscriptionName.value(),
          head.value());
    }
  }

  private void decideBeginning() {
    if (hasBegun()) {
      log.debug("Subscription '{}' has begun before", subscriptionName.value());
      return;
    }
    try {
      if (offsetStore.beginAt(checkpoint, GlobalOffset.initial())) {
        log.info("Subscription '{}' begins at the first event", subscriptionName.value());
      }
    } catch (UnsupportedOperationException cannotRecord) {
      logCannotRecord(cannotRecord);
    }
  }

  private boolean hasBegun() {
    return offsetStore.getLastOffset(checkpoint).value() > 0
        || offsetStore.startOffset(checkpoint).isPresent();
  }

  /** Says when a subscription that states {@code HEAD} did not begin at a head. */
  private void reportHeadNotApplied() {
    Optional<GlobalOffset> start = offsetStore.startOffset(checkpoint);
    long position = offsetStore.getLastOffset(checkpoint).value();
    if (start.isPresent() && start.get().value() > 0) {
      log.debug(
          "Subscription '{}' began at the head, after offset {}, and continues from its checkpoint"
              + " {}",
          subscriptionName.value(),
          start.get().value(),
          position);
      return;
    }
    log.warn(
        "Subscription '{}' is configured with startAt(HEAD), but it began {} and continues from its"
            + " checkpoint {}. The option was not applied. To apply it: stop every instance,"
            + " discard the checkpoint (OffsetStore.discard(\"{}\")), start again",
        subscriptionName.value(),
        start.isPresent()
            ? "at the first event (or while the event store was empty, where both are the same)"
            : "without a recorded start",
        position,
        subscriptionName.value());
  }

  private void refuseWhenHistoryIsStored() {
    String stored;
    try {
      long head = eventStore.lastGlobalOffset().value();
      if (head == 0) {
        return;
      }
      stored = "events up to offset " + head;
    } catch (UnsupportedOperationException _) {
      if (eventStore.readGlobalStream(GlobalOffset.initial(), 1).isEmpty()) {
        return;
      }
      stored = "events";
    }
    if (hasBegun()) {
      return; // another instance recorded its start after the first look
    }
    throw refusal(
        "Saga subscription '"
            + subscriptionName.value()
            + "' has no recorded start and no checkpoint above 0, and the event store holds "
            + stored
            + ". Nothing was delivered. State on its builder where it starts:"
            + " startAt(StartPosition.HEAD) handles only events appended from now on;"
            + " startAt(StartPosition.BEGINNING) handles every stored event from the first one on,"
            + " and the saga sends its commands for them. If the subscription had a checkpoint that"
            + " was lost, for example in a restore, save its offset with OffsetStore.saveOffset"
            + " instead and start again.",
        null);
  }

  private static SubscriptionStartRefusedException refusal(String message, Throwable cause) {
    return new SubscriptionStartRefusedException(message, cause);
  }

  private void logCannotRecord(UnsupportedOperationException cannotRecord) {
    log.debug(
        "The offset store of subscription '{}' records no start ({}); the subscription goes by its"
            + " checkpoint alone",
        subscriptionName.value(),
        cannotRecord.getMessage());
  }
}
