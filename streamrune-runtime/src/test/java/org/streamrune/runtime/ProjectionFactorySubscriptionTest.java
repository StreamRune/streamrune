package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitUninterrupted;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.rowHeld;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.transientFailure;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionCheckpointSaveException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.PathHarness.Commit;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.ResilientPollLoop.BenignSignal;

/**
 * What the listener of a {@link ContinuousProjectionRunner.SubscriptionFactory} tells a
 * subscription that saves the checkpoint itself after each delivery that returned. It returns only
 * when the checkpoint is past the batch; whatever else becomes of the batch, it throws, so that no
 * event is saved past without having been processed or given up.
 */
@SuppressWarnings("deprecation") // the factory works until it is removed
class ProjectionFactorySubscriptionTest {

  /** Reads after the checkpoint, delivers, and saves; the test drives it page by page. */
  private static final class SavingSubscription implements EventSubscription {
    private final PathHarness harness;
    private final ProjectionName name;
    private final EventListener listener;
    private final OffsetStore checkpoints;
    private volatile boolean closed;

    SavingSubscription(
        PathHarness harness, ProjectionName name, EventListener listener, OffsetStore checkpoints) {
      this.harness = harness;
      this.name = name;
      this.listener = listener;
      this.checkpoints = checkpoints;
    }

    /** One delivery, on a thread of its own. Returns what the listener threw, or null. */
    Throwable deliver() throws InterruptedException {
      var thrown = new AtomicReference<Throwable>();
      Thread delivery = deliverTo(thrown);
      assertThat(delivery.join(PathHarness.LIMIT)).isTrue();
      return thrown.get();
    }

    Thread deliverTo(AtomicReference<Throwable> thrown) {
      return Thread.ofVirtual()
          .start(
              () -> {
                try {
                  GlobalOffset position = checkpoints.getLastOffset(name);
                  List<EventEnvelope> page = harness.events.readGlobalStream(position, 10);
                  listener.onEvents(page);
                  checkpoints.saveOffset(name, page.getLast().globalOffset());
                } catch (Throwable t) {
                  thrown.set(t);
                }
              });
    }

    @Override
    public void start() {
      // the test delivers
    }

    @Override
    public boolean isRunning() {
      return !closed;
    }

    @Override
    public void close() {
      closed = true;
    }
  }

  private static SavingSubscription liveWithTwoEvents(PathHarness harness) {
    var built = new AtomicReference<SavingSubscription>();
    harness.continuous(
        builder ->
            builder.subscriptionFactory(
                (name, listener, readPoisonBound, checkpoints) -> {
                  built.set(new SavingSubscription(harness, name, listener, checkpoints));
                  return built.get();
                }));
    harness.start();
    harness.awaitThat("live", () -> "LIVE".equals(harness.state()) && built.get() != null);
    harness.append(2);
    return built.get();
  }

  private static final RuntimeException BUG = new IllegalStateException("a bug");
  private static final RuntimeException BLIP = transientFailure();
  private static final RuntimeException STORE_AWAY = new IllegalStateException("the store is away");

  /** The first delivery of a batch fails in one of these ways, and the second one goes through. */
  private enum NotApplied {
    HALT_RETRIES(ProjectionErrorStrategy.HALT, BUG, failing(BUG)),
    SKIP_RETRIES(ProjectionErrorStrategy.SKIP, BLIP, failing(BLIP)),
    DLQ_RETRIES(ProjectionErrorStrategy.DLQ, BLIP, failing(BLIP)),
    CHECKPOINT_NOT_SAVED(
        ProjectionErrorStrategy.SKIP,
        ProjectionCheckpointSaveException.class,
        harness -> harness.atLeastOnce().offsetFaults.failOnce("saveOffset")),
    DEAD_LETTER_NOT_WRITTEN(
        ProjectionErrorStrategy.DLQ,
        BUG,
        failing(BUG).andThen(harness -> harness.deadLetterFaults.failOnce("save"))),
    NOT_MOVED_PAST_IT(
        ProjectionErrorStrategy.SKIP,
        STORE_AWAY,
        failing(BUG).andThen(rejecting(Commit::isAdvance, STORE_AWAY))),
    ROW_HELD(
        ProjectionErrorStrategy.SKIP, BenignSignal.class, rejecting(commit -> true, rowHeld())),
    ROW_HELD_AT_THE_MOVE(
        ProjectionErrorStrategy.SKIP,
        BenignSignal.class,
        failing(BUG).andThen(rejecting(Commit::isAdvance, rowHeld()))),
    REJECTED(
        ProjectionErrorStrategy.SKIP,
        BenignSignal.class,
        rejecting(commit -> true, fencedBy(Guard.OVERLAP))),
    REJECTED_AT_THE_MOVE(
        ProjectionErrorStrategy.SKIP,
        BenignSignal.class,
        failing(BUG).andThen(rejecting(Commit::isAdvance, fencedBy(Guard.MONOTONIC)))),
    FENCED(
        ProjectionErrorStrategy.SKIP,
        BenignSignal.class,
        rejecting(commit -> true, fencedBy(Guard.EPOCH_FENCE)));

    final ProjectionErrorStrategy strategy;
    final RuntimeException thrown;
    final Class<?> type;
    final Consumer<PathHarness> script;

    NotApplied(
        ProjectionErrorStrategy strategy, RuntimeException thrown, Consumer<PathHarness> script) {
      this.strategy = strategy;
      this.thrown = thrown;
      this.type = thrown.getClass();
      this.script = script;
    }

    NotApplied(ProjectionErrorStrategy strategy, Class<?> type, Consumer<PathHarness> script) {
      this.strategy = strategy;
      this.thrown = null;
      this.type = type;
      this.script = script;
    }

    private static Consumer<PathHarness> failing(RuntimeException failure) {
      return harness ->
          harness.onBatch(
              delivery -> {
                if (delivery.number() == 1) {
                  throw failure;
                }
              });
    }

    private static Consumer<PathHarness> rejecting(
        Predicate<Commit> which, RuntimeException rejection) {
      return harness ->
          harness.onCommit(
              (commit, store) -> {
                if (which.test(commit)) {
                  harness.onCommit((later, laterStore) -> laterStore.run());
                  throw rejection;
                }
                store.run();
              });
    }

    private static ProjectionCommitFencedException fencedBy(Guard guard) {
      return new ProjectionCommitFencedException(guard, "scripted");
    }
  }

  @ParameterizedTest
  @EnumSource(NotApplied.class)
  void aBatchThatIsNotApplied_isThrown_andNotSavedPast(NotApplied way) throws Exception {
    try (var harness = new PathHarness(Path.LIVE).strategy(way.strategy)) {
      way.script.accept(harness);
      SavingSubscription subscription = liveWithTwoEvents(harness);

      Throwable thrown = subscription.deliver();

      assertThat(thrown).isInstanceOf(way.type);
      if (way.thrown != null) {
        assertThat(thrown).isSameAs(way.thrown);
      }
      assertThat(harness.checkpoint()).isZero();

      assertThat(subscription.deliver()).isNull();
      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.state()).isEqualTo("LIVE");
    }
  }

  @Test
  void aBatchWithoutALease_isThrown_andNotSavedPast() throws Exception {
    try (var harness = new PathHarness(Path.LIVE).leased()) {
      SavingSubscription subscription = liveWithTwoEvents(harness);
      harness.leadership.revoke();

      assertThat(subscription.deliver())
          .isInstanceOf(BenignSignal.class)
          .hasMessageContaining("Leadership lost");

      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.deliveries()).isEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(ProjectionErrorStrategy.class)
  void aBatchThatFailsDuringTheStop_isThrown_andNotSavedPast(ProjectionErrorStrategy strategy)
      throws Exception {
    try (var harness = new PathHarness(Path.LIVE).strategy(strategy).bound(1)) {
      var inFlight = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      harness.onBatch(
          delivery -> {
            inFlight.countDown();
            awaitUninterrupted(release);
            throw BUG;
          });
      SavingSubscription subscription = liveWithTwoEvents(harness);
      var thrown = new AtomicReference<Throwable>();
      Thread delivery = subscription.deliverTo(thrown);
      inFlight.await();
      harness.stop(); // this subscription does not wait for its delivery
      release.countDown();
      assertThat(delivery.join(PathHarness.LIMIT)).isTrue();

      assertThat(thrown.get()).isInstanceOf(BenignSignal.class).hasMessageContaining("is stopping");
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.deadLetterEntries()).isEmpty();
      assertThat(harness.state()).isEqualTo("STOPPED");
    }
  }

  /** The subscription hears of the failure that halted, at each delivery until it is closed. */
  @Test
  void aBatchThatHaltsTheProjection_isThrownAtEachDelivery_andNeverCommitted() throws Exception {
    try (var harness = new PathHarness(Path.LIVE).bound(1)) {
      NotApplied.failing(BUG).accept(harness);
      SavingSubscription subscription = liveWithTwoEvents(harness);

      assertThat(subscription.deliver()).isSameAs(BUG);
      assertThat(harness.state()).isEqualTo("ERROR");
      assertThat(subscription.deliver()).isSameAs(BUG);

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.lastError()).isEqualTo("a bug");
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.deliveries()).hasSize(1);
    }
  }

  @Test
  void aRejectionThatRepeats_isThrownAtEachDelivery_andNeverCommitted() throws Exception {
    try (var harness = new PathHarness(Path.LIVE)) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() <= 2) {
              throw NotApplied.fencedBy(Guard.OVERLAP);
            }
            store.run();
          });
      SavingSubscription subscription = liveWithTwoEvents(harness);

      assertThat(subscription.deliver()).isInstanceOf(BenignSignal.class);
      Throwable second = subscription.deliver();
      assertThat(second).isInstanceOf(ProjectionCheckpointDivergedException.class);
      assertThat(subscription.deliver()).isSameAs(second);

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("ERROR");
      assertThat(harness.checkpoint()).isZero();
    }
  }

  @Test
  void anErrorOfTheProjection_isThrown_andNotSavedPast() throws Exception {
    try (var harness = new PathHarness(Path.LIVE).strategy(ProjectionErrorStrategy.SKIP)) {
      var error = new AssertionError("broken");
      harness.onBatch(
          delivery -> {
            throw error;
          });
      SavingSubscription subscription = liveWithTwoEvents(harness);

      assertThat(subscription.deliver()).isSameAs(error);
      assertThat(harness.checkpoint()).isZero();
    }
  }

  /** The checkpoint is at the batch's end already when the subscription saves it once more. */
  @ParameterizedTest
  @EnumSource(ProjectionErrorStrategy.class)
  void aBatchThatIsAppliedOrGivenUp_returns(ProjectionErrorStrategy strategy) throws Exception {
    boolean applied = strategy == ProjectionErrorStrategy.HALT;
    try (var harness = new PathHarness(Path.LIVE).strategy(strategy)) {
      if (!applied) {
        NotApplied.failing(BUG).accept(harness);
      }
      SavingSubscription subscription = liveWithTwoEvents(harness);

      assertThat(subscription.deliver()).isNull();

      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.allCalls(Op.COMMIT, Op.ADVANCE, Op.SAVE_CHECKPOINT))
          .extracting(PathHarness.Call::op)
          .containsExactlyElementsOf(
              applied
                  ? List.of(Op.COMMIT, Op.SAVE_CHECKPOINT)
                  : List.of(Op.COMMIT, Op.ADVANCE, Op.SAVE_CHECKPOINT));
      assertThat(harness.deadLetterEntries())
          .hasSize(strategy == ProjectionErrorStrategy.DLQ ? 1 : 0);
    }
  }
}
