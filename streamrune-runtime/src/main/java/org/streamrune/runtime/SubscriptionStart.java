package org.streamrune.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.EventListener;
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

  /**
   * How much older than this process an event may be and still not count as history. An event
   * carries the clock of the instance that appended it, and a job that fills a new system may run
   * shortly before the application.
   */
  static final Duration HISTORY_MARGIN = Duration.ofHours(1);

  private final SubscriptionName subscriptionName;
  private final ProjectionName checkpoint;
  private final StartPosition stated;
  private final boolean mustBeStated;
  private final EventStore eventStore;
  private final OffsetStore offsetStore;

  /** When this object was built: the start of the process where the platform hides it. */
  private final Instant built = Instant.now();

  // Written by the poll serialisation of the subscription, read by awaitBegun on any thread.
  private volatile boolean settled;

  // Touched under the poll serialisation only.
  private boolean accepted;
  private boolean recordFailureLogged;

  /**
   * @param subscriptionName the subscription's name, the key of its checkpoint
   * @param stated the position its builder states, or {@code null} for none
   * @param mustBeStated whether a subscription that states none is refused when it has no
   *     checkpoint and the event store holds history: a saga's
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
   *     never begun and the event store holds an event recorded more than an hour before this
   *     process started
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
      refuseHistory();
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

  /**
   * Whether {@code listener} is what {@link SagaRunner#asEventListener()} returns, so that its
   * subscription begins as one built with {@code sagaRunner(...)} does. A listener that wraps it is
   * not recognised.
   */
  public static boolean isSagaListener(EventListener listener) {
    return listener instanceof SagaRunner.PageListener;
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
    if (start.isPresent()) {
      // The two cases share the offset, so a warning would be wrong for every new application.
      log.info(
          "Subscription '{}' is configured with startAt(HEAD) and began at offset 0: the first"
              + " event, or the head of an empty event store. It continues from its checkpoint {}",
          subscriptionName.value(),
          position);
      return;
    }
    log.warn(
        "Subscription '{}' is configured with startAt(HEAD), but it began without a recorded start"
            + " and continues from its checkpoint {}. The option was not applied. To apply it: stop"
            + " every instance, discard the checkpoint (OffsetStore.discard(\"{}\")), start again",
        subscriptionName.value(),
        position,
        subscriptionName.value());
  }

  /**
   * Refuses to begin on history: the oldest stored event was recorded before this process started,
   * by more than {@link #HISTORY_MARGIN}. Events recorded since then are the application's own
   * start-up and are handled from the first one, whether the first poll comes before or after them.
   */
  private void refuseHistory() {
    List<EventEnvelope> oldest = eventStore.readGlobalStream(GlobalOffset.initial(), 1);
    if (oldest.isEmpty()) {
      return;
    }
    Instant recordedAt = oldest.getFirst().metadata().timestamp();
    Instant processStart = processStart(built);
    if (!recordedAt.isBefore(processStart.minus(HISTORY_MARGIN))) {
      log.warn(
          "Saga subscription '{}' states no start and begins at the first event: the event store"
              + " holds {}, the oldest recorded at {}, which is not before the start of this process"
              + " ({}, with a margin of one hour). The saga handles all of them. State"
              + " startAt(StartPosition.BEGINNING) or startAt(StartPosition.HEAD) on its builder to"
              + " make the choice explicit",
          subscriptionName.value(),
          storedEvents(),
          recordedAt,
          processStart);
      return;
    }
    if (hasBegun()) {
      return; // another instance recorded its start after the first look
    }
    throw refusal(
        "Saga subscription '"
            + subscriptionName.value()
            + "' has no recorded start and no checkpoint above 0, and the event store holds "
            + storedEvents()
            + ", the oldest recorded at "
            + recordedAt
            + ", before this process started. Nothing was delivered. State on its builder where it"
            + " starts:"
            + " startAt(StartPosition.HEAD) handles only events appended from now on;"
            + " startAt(StartPosition.BEGINNING) handles every stored event from the first one on,"
            + " and the saga sends its commands for them. If the subscription had a checkpoint that"
            + " was lost, for example in a restore, save its offset with OffsetStore.saveOffset"
            + " instead and start again.",
        null);
  }

  private String storedEvents() {
    try {
      return "events up to offset " + eventStore.lastGlobalOffset().value();
    } catch (UnsupportedOperationException _) {
      return "events";
    }
  }

  /**
   * The start of this process, or {@code fallback} when the platform hides it. Read when a decision
   * needs it and never kept in a static field: a native image can run static initialisers when it
   * is built, and every event recorded since that build would then pass as the application's own.
   */
  static Instant processStart(Instant fallback) {
    return ProcessHandle.current()
        .info()
        .startInstant()
        .filter(start -> start.isBefore(fallback))
        .orElse(fallback);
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
