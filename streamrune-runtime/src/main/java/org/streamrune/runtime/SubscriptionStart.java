package org.streamrune.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/**
 * Where one subscription starts: decided once per instance at the top of its poll loop, and
 * recorded in its {@link OffsetStore}. The subscriptions and the projection runners share it.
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
   * How much older than the consumer an event may be and still not count as history. An event
   * carries the clock of the instance that appended it, and a job that fills a new system may run
   * shortly before the application.
   */
  static final Duration HISTORY_MARGIN = Duration.ofHours(1);

  /** How long the check of an application's start waits for the stores. */
  private static final Duration CHECK_TIMEOUT = Duration.ofSeconds(5);

  /** Failed reads of the first event in a row that refuse a saga: one alone can be an outage. */
  static final int UNREADABLE_FIRST_EVENT_BOUND = 5;

  /** What begins, as the lines about its start name it. */
  private enum Subject {
    SUBSCRIPTION("Subscription", null, null, null),
    SAGA("Subscription", "Saga subscription", "on its builder", "the saga sends its commands"),
    PROJECTION("Projection", null, null, null),
    READ_MODEL("Projection", null, null, null),
    EXTERNAL_EFFECT(
        "Projection",
        "External-effect projection",
        "at its registration",
        "the projection causes its effects");

    private final String noun;

    /** The noun of one that has to state its start; {@code null} for one that has not. */
    private final String mustStateNoun;

    private final String where;
    private final String effect;

    Subject(String noun, String mustStateNoun, String where, String effect) {
      this.noun = noun;
      this.mustStateNoun = mustStateNoun;
      this.where = where;
      this.effect = effect;
    }

    boolean mustStateItsStart() {
      return mustStateNoun != null;
    }
  }

  private final Subject subject;
  private final String shown;
  private final ProjectionName checkpoint;
  private final StartPosition stated;
  private final EventStore eventStore;
  private final OffsetStore offsetStore;

  /** When the application built the subscription or the runner, on its clock. */
  private final Instant built;

  // Written by the poll serialisation of the subscription, read by awaitBegun on any thread.
  private volatile boolean settled;

  // Touched under the poll serialisation only.
  private boolean accepted;
  private boolean recordFailureLogged;
  private boolean oldestEventUnread; // the decision in progress failed to read it
  private boolean quiet;
  private final ReadPoisonStreak unreadableFirstEvent =
      new ReadPoisonStreak(UNREADABLE_FIRST_EVENT_BOUND);

  /**
   * Creates the start of a subscription, from its name, its stated position and the stores it
   * reads.
   *
   * @param subscriptionName the subscription's name, the key of its checkpoint
   * @param stated the position its builder states, or {@code null} for none
   * @param mustBeStated whether a subscription that states none is refused when it has no
   *     checkpoint and the event store holds history: a saga's
   * @param eventStore the store the subscription reads
   * @param offsetStore the store of its checkpoint
   * @param built when the subscription was built, on its clock: history is older than that
   */
  public SubscriptionStart(
      SubscriptionName subscriptionName,
      StartPosition stated,
      boolean mustBeStated,
      EventStore eventStore,
      OffsetStore offsetStore,
      Instant built) {
    this(
        mustBeStated ? Subject.SAGA : Subject.SUBSCRIPTION,
        ProjectionName.of(subscriptionName.value()),
        stated,
        eventStore,
        offsetStore,
        built);
  }

  private SubscriptionStart(
      Subject subject,
      ProjectionName checkpoint,
      StartPosition stated,
      EventStore eventStore,
      OffsetStore offsetStore,
      Instant built) {
    this.subject = subject;
    this.shown = LogSanitizer.sanitizeForLog(checkpoint.value());
    this.checkpoint = checkpoint;
    this.stated = stated;
    this.eventStore = Objects.requireNonNull(eventStore, "eventStore");
    this.offsetStore = Objects.requireNonNull(offsetStore, "offsetStore");
    this.built = Objects.requireNonNull(built, "built");
  }

  /**
   * The start of a projection. One with external effects must state it.
   *
   * @param name the projection, the key of its checkpoint
   * @param stated the position its registration states, or {@code null} for none
   * @param mode its delivery mode
   * @param eventStore the store its runner reads
   * @param checkpoints the store its runner reads its checkpoint from and commits it to: the start
   *     is recorded in the same row
   * @param built when its runner was built or started, on the runner's clock
   */
  static SubscriptionStart ofProjection(
      ProjectionName name,
      StartPosition stated,
      ProjectionDeliveryMode mode,
      EventStore eventStore,
      OffsetStore checkpoints,
      Instant built) {
    Subject subject =
        switch (mode) {
          case EXTERNAL_EFFECT -> Subject.EXTERNAL_EFFECT;
          case TRANSACTIONAL_LOCAL -> Subject.READ_MODEL;
          case AT_LEAST_ONCE_IDEMPOTENT -> Subject.PROJECTION;
        };
    return new SubscriptionStart(subject, name, stated, eventStore, checkpoints, built);
  }

  /**
   * Asks, before the runners of an application start, whether one of {@code starts} would refuse to
   * begin on history, so that the application does not start at all. It writes nothing. Stores that
   * give no answer, by a failure or within five seconds, hold up no start: the poll loop then
   * decides.
   *
   * @throws SubscriptionStartRefusedException naming every subscription that would be refused
   */
  static void requireStated(List<SubscriptionStart> starts) {
    requireStated(starts, CHECK_TIMEOUT);
  }

  static void requireStated(List<SubscriptionStart> starts, Duration timeout) {
    List<SubscriptionStart> toCheck =
        starts.stream()
            .filter(start -> start.stated == null && start.subject.mustStateItsStart())
            .toList();
    if (toCheck.isEmpty()) {
      return;
    }
    var answers = new LinkedBlockingQueue<Answer>();
    // Its own thread: a store without an answer must not hold up the start of the application.
    Thread.ofVirtual()
        .name("projection-start-check")
        .start(() -> toCheck.forEach(start -> answers.add(start.historyRefusal())));
    List<String> refused = new ArrayList<>();
    int passed = 0;
    long begin = System.nanoTime();
    for (int asked = 0; asked < toCheck.size(); asked++) {
      Answer answer;
      try {
        long left = timeout.toNanos() - (System.nanoTime() - begin);
        answer = answers.poll(Math.max(left, 0), TimeUnit.NANOSECONDS);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        break;
      }
      if (answer == null) {
        break;
      }
      if (answer.refusal() != null) {
        refused.add(answer.refusal());
      } else if (answer.known()) {
        passed++;
      }
    }
    if (!refused.isEmpty()) {
      throw refusal(String.join(System.lineSeparator(), refused), null);
    }
    if (passed < toCheck.size()) {
      log.info(
          "The stores did not answer whether {} of {} external-effect projections may start; each"
              + " of them decides when it runs",
          toCheck.size() - passed,
          toCheck.size());
    }
  }

  /**
   * What the stores said about one start.
   *
   * @param known whether they answered
   * @param refusal why it may not begin; null when it may, and without an answer
   */
  private record Answer(boolean known, String refusal) {}

  /** Whether this subscription may begin. */
  private Answer historyRefusal() {
    try {
      if (hasBegun()) {
        return new Answer(true, null);
      }
      return new Answer(
          true, oldestEvent().filter(this::isHistory).map(this::historyMessage).orElse(null));
    } catch (RuntimeException unanswered) {
      log.debug(
          "{} '{}': the stores did not answer whether it may start",
          subject.mustStateNoun,
          shown,
          unanswered);
      return new Answer(false, null);
    }
  }

  /** Reports a {@code HEAD} that is not applied at {@code DEBUG}: it has been reported before. */
  SubscriptionStart quietly() {
    quiet = true;
    return this;
  }

  /**
   * Whether {@link #decideBeforeLease()} has a decision to make.
   *
   * @return {@code true} if a decision is still to be made
   */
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
   *     never begun and the event store holds history
   */
  public boolean decideUnderLease() {
    return stated == null && !settled && decideUnderLease(offsetStore.getLastOffset(checkpoint));
  }

  /**
   * {@link #decideUnderLease()} for a projection runner, which has just read the checkpoint. A
   * projection that has begun costs no statement.
   *
   * @param position the checkpoint
   * @return the checkpoint to read on from: {@code position}, or after a decision the one stored
   *     then, because another instance may have recorded a start meanwhile
   */
  GlobalOffset decideUnderLeaseAt(GlobalOffset position) {
    oldestEventUnread = false;
    boolean decided = decideUnderLease(position);
    return decided && position.value() == 0 ? offsetStore.getLastOffset(checkpoint) : position;
  }

  private boolean decideUnderLease(GlobalOffset position) {
    if (stated != null || settled) {
      return false;
    }
    if (position.value() > 0) {
      settled = true;
      return true;
    }
    if (subject.mustStateItsStart() && !accepted && offsetStore.startOffset(checkpoint).isEmpty()) {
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
            "{} '{}' could not record that it begins at the first event. It delivers all"
                + " the same and tries again with its next poll",
            subject.noun,
            shown,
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
   * @return the recorded start, or why there is none
   */
  public AwaitedStart awaitBegun(Duration timeout, BooleanSupplier stopped) {
    Objects.requireNonNull(timeout, "timeout is required");
    long begin = System.nanoTime();
    // Saturates, for a caller that waits as long as it takes.
    long timeoutNanos = Math.max(0, TimeUnit.NANOSECONDS.convert(timeout));
    while (true) {
      boolean ended = stopped.getAsBoolean();
      boolean decided = settled;
      try {
        // Read before the start: a store records no start for a checkpoint above 0, so without one
        // now there will be none, on a standby too.
        boolean advanced = offsetStore.getLastOffset(checkpoint).value() > 0;
        Optional<GlobalOffset> start = offsetStore.startOffset(checkpoint);
        if (start.isPresent()) {
          return AwaitedStart.begun(start.get());
        }
        if ((decided || advanced) && !ended) {
          return AwaitedStart.runsWithoutRecord();
        }
      } catch (RuntimeException unanswered) {
        log.debug("The start of '{}' could not be read; reading again", shown, unanswered);
      }
      long leftMs = TimeUnit.NANOSECONDS.toMillis(timeoutNanos - (System.nanoTime() - begin));
      if (ended) {
        return AwaitedStart.ended();
      }
      if (leftMs <= 0) {
        return AwaitedStart.notYet();
      }
      try {
        Thread.sleep(Math.min(leftMs, AWAIT_INTERVAL_MS));
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        return AwaitedStart.notYet();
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
          subject.noun
              + " '"
              + shown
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
          subject.noun
              + " '"
              + shown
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
          "{} '{}' begins at the head of an empty event store: it delivers every event"
              + " appended from now on",
          subject.noun,
          shown);
    } else if (subject == Subject.READ_MODEL) {
      log.warn(
          "Projection '{}' begins at the head of the event store, after offset {}: its read model"
              + " does not contain the events up to that offset. To add them, reset the projection:"
              + " it then replays every event",
          shown,
          head.value());
    } else {
      log.info(
          "{} '{}' begins at the head of the event store, after offset {}: the events up"
              + " to that offset are not delivered",
          subject.noun,
          shown,
          head.value());
    }
  }

  private void decideBeginning() {
    if (hasBegun()) {
      log.debug("{} '{}' has begun before", subject.noun, shown);
      return;
    }
    try {
      if (offsetStore.beginAt(checkpoint, GlobalOffset.initial())) {
        log.info("{} '{}' begins at the first event", subject.noun, shown);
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
   *
   * @param listener the listener to check
   * @return {@code true} if the listener is a saga listener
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
          "{} '{}' began at the head, after offset {}, and continues from its checkpoint" + " {}",
          subject.noun,
          shown,
          start.get().value(),
          position);
      return;
    }
    if (quiet) {
      log.debug("{} '{}' did not begin at a head", subject.noun, shown);
      return;
    }
    if (start.isPresent()) {
      // The two cases share the offset, so a warning would be wrong for every new application.
      log.info(
          "{} '{}' is configured with startAt(HEAD) and began at offset 0: the first"
              + " event, or the head of an empty event store. It continues from its checkpoint {}",
          subject.noun,
          shown,
          position);
      return;
    }
    log.warn(
        "{} '{}' is configured with startAt(HEAD), but it began without a recorded start"
            + " and continues from its checkpoint {}. The option was not applied. To apply it: stop"
            + " every instance, discard the checkpoint (OffsetStore.discard(\"{}\")), start again",
        subject.noun,
        shown,
        position,
        shown);
  }

  /**
   * Refuses to begin on history: the oldest stored event was recorded before the application built
   * this consumer, by more than {@link #HISTORY_MARGIN}. Events recorded since then are the
   * application's own start-up and are handled from the first one, whether the first poll comes
   * before or after them.
   *
   * <p>A saga subscription is refused too when the oldest event cannot be read {@value
   * #UNREADABLE_FIRST_EVENT_BOUND} times in a row, by a failure that is no outage of the store: its
   * age is not known, and the read would fail the same way on every poll. A projection runner
   * bounds such reads itself.
   */
  private void refuseHistory() {
    Optional<Instant> oldest;
    try {
      oldest = oldestEvent();
    } catch (RuntimeException failed) {
      if (subject != Subject.SAGA
          || unreadableFirstEvent.record(shown, GlobalOffset.initial(), failed) == null) {
        throw failed;
      }
      if (hasBegun()) {
        return; // another instance recorded its start after the first look
      }
      throw refusal(unreadableMessage(failed), failed);
    }
    if (oldest.isEmpty()) {
      return;
    }
    Instant recordedAt = oldest.get();
    if (!isHistory(recordedAt)) {
      log.warn(
          "{} '{}' states no start and begins at the first event: the event store"
              + " holds {}, the oldest recorded at {}, which is no history: {} built at {}, and"
              + " history is more than one hour older than that. It handles all of them. State"
              + " startAt(StartPosition.BEGINNING) or startAt(StartPosition.HEAD) {} to"
              + " make the choice explicit.{}",
          subject.mustStateNoun,
          shown,
          storedEvents(),
          recordedAt,
          builtSubject(),
          built,
          subject.where,
          declaredStart());
      return;
    }
    if (hasBegun()) {
      return; // another instance recorded its start after the first look
    }
    throw refusal(historyMessage(recordedAt), null);
  }

  /** When the oldest stored event was recorded; empty on an empty event store. */
  private Optional<Instant> oldestEvent() {
    try {
      return eventStore.readGlobalStream(GlobalOffset.initial(), 1).stream()
          .findFirst()
          .map(event -> event.metadata().timestamp());
    } catch (Exception failed) { // a store in another language throws checked ones too
      oldestEventUnread = true;
      throw failed;
    }
  }

  /**
   * Whether the last {@link #decideUnderLeaseAt} that threw did so at the read of the oldest event,
   * and not at the checkpoints. Asked on the thread that decides.
   */
  boolean couldNotReadEvents() {
    return oldestEventUnread;
  }

  private boolean isHistory(Instant recordedAt) {
    return recordedAt.isBefore(built.minus(HISTORY_MARGIN));
  }

  private String historyMessage(Instant recordedAt) {
    return subject.mustStateNoun
        + " '"
        + shown
        + "' has no recorded start and no checkpoint above 0, and the event store holds "
        + storedEvents()
        + ", the oldest recorded at "
        + recordedAt
        + ", more than one hour before "
        + builtSubject()
        + " built ("
        + built
        + "). "
        + remedy();
  }

  private String unreadableMessage(RuntimeException failed) {
    return subject.mustStateNoun
        + " '"
        + shown
        + "' has no recorded start and no checkpoint above 0, and this replica cannot read the"
        + " first stored event, so whether the event store holds history is not known ("
        + LogSanitizer.sanitizeForLog(String.valueOf(failed.getMessage()))
        + "). "
        + remedy();
  }

  /** What was built, as the lines about history name it. */
  private String builtSubject() {
    return subject == Subject.EXTERNAL_EFFECT ? "its runner was" : "it was";
  }

  /** What to do about a refusal. */
  private String remedy() {
    return "Nothing was delivered. State "
        + subject.where
        + " where it starts:"
        + " startAt(StartPosition.HEAD) handles only events appended from now on;"
        + " startAt(StartPosition.BEGINNING) handles every stored event from the first one on,"
        + " and "
        + subject.effect
        + " for them."
        + declaredStart()
        + " If it had a checkpoint that"
        + " was lost, for example in a restore, save its offset with OffsetStore.saveOffset"
        + " instead and start again.";
  }

  /** Where a projection that an integration registers states its start; empty for a saga. */
  private String declaredStart() {
    return subject == Subject.EXTERNAL_EFFECT
        ? " A projection with @ProjectionConfig states it there, as startAt = Start.HEAD or startAt"
            + " = Start.BEGINNING, or with the property streamrune.projections."
            + shown
            + ".start-at, as head or beginning."
        : "";
  }

  private String storedEvents() {
    try {
      return "events up to offset " + eventStore.lastGlobalOffset().value();
    } catch (UnsupportedOperationException _) {
      return "events";
    }
  }

  private static SubscriptionStartRefusedException refusal(String message, Throwable cause) {
    return new SubscriptionStartRefusedException(message, cause);
  }

  private void logCannotRecord(UnsupportedOperationException cannotRecord) {
    log.debug(
        "The offset store of '{}' records no start ({}); it goes by its" + " checkpoint alone",
        shown,
        cannotRecord.getMessage());
  }
}
