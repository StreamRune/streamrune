package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxPublisher.BatchResult;
import org.streamrune.core.outbox.OutboxPublisher.FailureKind;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.test.FaultInjectingOutboxStore;
import org.streamrune.test.InMemoryOutboxStore;

/**
 * An outbox relay woken by an append signal. A relay here waits an hour after a cycle unless a test
 * says otherwise, so a delivery within the test's patience is the signal's doing; what a signal
 * must not bring forward (a failing transport, a retry delay, the store's backoff, the pause after
 * a drain budget) is shown by the relay never waiting on the signal.
 */
@Timeout(60)
class OutboxPollerWakeUpTest {

  private static final Duration HOUR = Duration.ofHours(1);
  private static final Duration PATIENCE = Duration.ofSeconds(20);
  private static final AggregateType TYPE = AggregateType.of("lamp");

  private final InMemoryOutboxStore entries = new InMemoryOutboxStore();
  private final ClaimCountingStore store = new ClaimCountingStore(entries);
  private final ManualAppendSignal signal = new ManualAppendSignal();
  private final ScriptedPublisher publisher = new ScriptedPublisher();
  private final List<OutboxPoller> relays = new ArrayList<>();

  @AfterEach
  void closeEveryRelay() {
    relays.forEach(OutboxPoller::close);
  }

  // ---------------------------------------------------------------- the wake-up

  @Test
  void aSignalledAppendIsPublishedOnTheRelaysThread_notOnTheSignallingOne() throws Exception {
    started(b -> b);
    signal.awaitIdle(1);

    appendAndSignal("a", "a-1");

    awaitDelivered("a-1");
    assertThat(publisher.thread.get().getName()).isEqualTo("outbox-poller");
  }

  @Test
  void everyFurtherAppendWakesTheRelayAgain() throws Exception {
    started(b -> b);
    for (int n = 1; n <= 5; n++) {
      signal.awaitIdle(1);
      appendAndSignal("a", "a-" + n);
      awaitDelivered("a-" + n);
    }
    assertThat(publisher.published).containsExactly("a-1", "a-2", "a-3", "a-4", "a-5");
  }

  /** The append commits and signals after the claim that found nothing has looked at the store. */
  @Test
  void aSignalBetweenTheLastEmptyClaimAndTheWait_isNotLost() {
    store.afterFirstEmptyClaim = () -> appendAndSignal("a", "a-1");

    started(b -> b);

    awaitDelivered("a-1");
  }

  /** The append commits after the claim, on the stream the batch delivers and on another one. */
  @Test
  void aSignalDuringADrainIsServedByTheDrainOrTheCycleAfterIt() {
    append("a", "a-1");
    publisher.duringFirstBatch =
        () -> {
          appendAndSignal("a", "a-2");
          appendAndSignal("b", "b-1");
        };

    started(b -> b);

    awaitDelivered("a-1", "a-2", "b-1");
  }

  /**
   * A partial batch of new arrivals ends the cycle with successors of its streams left in the
   * store: their appends were signalled before that batch was claimed, and no other append follows.
   */
  @Test
  void theSuccessorsANewArrivalsBatchLeftBehind_areNotLeftToTheInterval() {
    append("a", "a-1");
    publisher.duringFirstBatch =
        () -> {
          appendAndSignal("b", "b-1");
          appendAndSignal("b", "b-2");
        };

    started(b -> b);

    awaitDelivered("a-1", "b-1", "b-2");
    assertThat(publisher.published).containsExactly("a-1", "b-1", "b-2");
  }

  /**
   * A wake-up that a cycle has served is not served again: the next wait is a real wait. The test
   * signal counts a waiter only while it is parked on the value it was given, so the relay parks
   * after exactly one claim that found the entry and one that found nothing.
   */
  @Test
  void theRelayIsIdleAgainAfterTheWakeUpItServed() throws Exception {
    started(b -> b);
    signal.awaitIdle(1);
    appendAndSignal("a", "a-1");
    awaitDelivered("a-1");

    signal.awaitIdle(1);

    assertThat(store.claims).hasValue(3);
    assertThat(signal.waits()).isEqualTo(2);
  }

  @Test
  void twoCyclesAreTheMinimumIdleTimeApartHoweverManyAppendsAreSignalled() throws Exception {
    // Signals without entries: every cycle is one empty claim.
    whileSignalling(
        () -> {
          started(b -> b);
          await().atMost(PATIENCE).until(() -> store.claimedAt.size() >= 6);
        });

    assertClaimsApart(Duration.ofMillis(ManualAppendSignal.MIN_IDLE_MS), 6);
  }

  @Test
  void aPollIntervalBelowTheMinimumIdleTimeStaysTheInterval() {
    started(b -> b.pollInterval(Duration.ofMillis(2)));

    append("a", "a-1");

    awaitDelivered("a-1");
  }

  /** A partial batch of entries without a stream ends the cycle at once; it delivered them all. */
  @Test
  void aRelayOfEntriesWithoutAStreamIsWokenToo() throws Exception {
    var unordered =
        new ClaimCountingStore(
            new InMemoryOutboxStore(
                Clock.systemUTC(),
                InMemoryOutboxStore.DEFAULT_CLAIM_LEASE,
                OutboxOrderingMode.AVAILABILITY_FIRST));
    started(b -> b.outboxStore(unordered));
    for (int n = 1; n <= 3; n++) {
      signal.awaitIdle(1);
      String id = "n-" + n;
      unordered.save(OutboxEntry.pending(OutboxEntryId.of(id), "{}", "Event"));
      signal.signal();
      await().atMost(PATIENCE).until(() -> publisher.published.contains(id));
    }
  }

  // ---------------------------------------------------------------- the safety net

  /** The process stops between the commit and the signal: the entry is stored, nobody is told. */
  @Test
  void anAppendWhoseSignalIsLostIsPublishedByTheNextRelay() {
    append("a", "a-1");

    started(b -> b);

    awaitDelivered("a-1");
  }

  @Test
  void anAppendWhoseSignalIsLostIsPublishedAtTheInterval() throws Exception {
    started(b -> b.pollInterval(Duration.ofMillis(50)));
    signal.awaitIdle(1);

    append("a", "a-1");

    awaitDelivered("a-1");
  }

  @Test
  void aRelayWithoutASignalPollsOnItsInterval() {
    OutboxPoller relay =
        OutboxPoller.builder()
            .outboxStore(store)
            .publisher(publisher)
            .pollInterval(Duration.ofMillis(20))
            .build();
    relays.add(relay);
    relay.start();

    append("a", "a-1");

    awaitDelivered("a-1");
  }

  // ---------------------------------------------------------------- what a signal must not wake

  /** How a batch can end a cycle without having delivered everything it claimed. */
  enum Trouble {
    TRANSPORT {
      @Override
      BatchResult of(List<OutboxEntry> batch) {
        return failed(batch, 0);
      }
    },
    SCATTERED_TRANSPORT {
      @Override
      BatchResult of(List<OutboxEntry> batch) {
        return failed(batch, 1);
      }
    },
    IN_FLIGHT {
      @Override
      BatchResult of(List<OutboxEntry> batch) {
        return failed(batch, 1);
      }
    },
    /** Every entry rejected: nothing delivered. */
    ENTRY {
      @Override
      BatchResult of(List<OutboxEntry> batch) {
        return failed(batch, 0);
      }
    },
    /** The publish deadline left the last entry unattempted. */
    DEADLINE {
      @Override
      BatchResult of(List<OutboxEntry> batch) {
        return new BatchResult(confirmed(batch.subList(0, 1)), Map.of());
      }
    };

    abstract BatchResult of(List<OutboxEntry> batch);

    FailureKind kind() {
      return switch (this) {
        case ENTRY -> FailureKind.ENTRY;
        case IN_FLIGHT -> FailureKind.IN_FLIGHT;
        default -> FailureKind.TRANSPORT;
      };
    }

    /** The first {@code delivered} entries confirmed, the others failed. */
    private static BatchResult failed(List<OutboxEntry> batch, int delivered) {
      var failures = new LinkedHashMap<OutboxEntryId, Exception>();
      batch
          .subList(delivered, batch.size())
          .forEach(e -> failures.put(e.id(), new IllegalStateException("broker down")));
      return new BatchResult(confirmed(batch.subList(0, delivered)), failures);
    }
  }

  /** A cycle that ended on a failure is followed by the whole interval, whatever is signalled. */
  @ParameterizedTest
  @EnumSource(Trouble.class)
  void appendsDoNotDriveARelayWhoseLastCycleFailed(Trouble trouble) throws Exception {
    publisher.trouble = trouble;
    append("a", "a-1");
    append("b", "b-1");
    started(b -> b);
    awaitAsleep();

    assertThat(signal.waits()).as("asleep, and not on the signal").isZero();
    for (int n = 2; n <= 20; n++) {
      appendAndSignal("c" + n, "c-" + n);
    }

    assertThat(publisher.batches).hasValue(1);
    assertThat(store.claims).hasValue(1);
  }

  /** An append committed and signalled while the publish that fails is running. */
  @Test
  void aSignalDuringABrokerFailureWaitsOutTheInterval() throws Exception {
    publisher.trouble = Trouble.TRANSPORT;
    publisher.duringFirstBatch = () -> appendAndSignal("b", "b-1");
    append("a", "a-1");

    started(b -> b);
    awaitAsleep();

    assertThat(signal.waits()).as("asleep, and not on the signal").isZero();
    assertThat(publisher.batches).hasValue(1);
  }

  /** A failing broker is attempted once per interval under a steady stream of appends. */
  @Test
  void aFailingBrokerIsAttemptedAtMostOncePerInterval() throws Exception {
    publisher.trouble = Trouble.TRANSPORT;
    append("s0", "s-0");
    var n = new AtomicInteger();
    Duration interval = Duration.ofMillis(60);
    whileSignalling(
        () -> {
          started(b -> b.pollInterval(interval));
          await()
              .atMost(PATIENCE)
              .pollInterval(Duration.ofMillis(5))
              .until(
                  () -> {
                    append("s" + n.incrementAndGet(), "s-" + n.get());
                    return store.claimedAt.size() >= 6;
                  });
        });

    assertClaimsApart(interval, 6);
  }

  /**
   * The cycles after a failure that claim nothing (the entries sit in their backoff) say nothing
   * about the transport, so the relay stays on its interval until a cycle delivers again.
   */
  @Test
  void theRelayIsWokenAgainOnlyAfterACycleThatDelivers() throws Exception {
    publisher.trouble = Trouble.TRANSPORT;
    append("a", "a-1");
    started(
        b ->
            b.pollInterval(Duration.ofMillis(20))
                .retryPolicy(new RetryPolicy(10, HOUR, 2.0, false)));
    await().atMost(PATIENCE).until(() -> store.claims.get() >= 6);
    assertThat(publisher.batches).hasValue(1);
    assertThat(signal.waits()).isZero();

    publisher.trouble = null;
    append("b", "b-1");

    awaitDelivered("b-1");
    await().atMost(PATIENCE).until(() -> signal.waits() > 0);
  }

  /** The first backoff after a failed store call is the poll interval: an hour here. */
  @Test
  void aSignalDoesNotShortenTheBackoffAfterAFailedStoreCall() throws Exception {
    store.failClaims = true;
    started(b -> b);
    await().atMost(PATIENCE).until(() -> relays.getFirst().consecutiveFailures() == 1);
    awaitRelayAsleep();

    assertThat(signal.waits()).as("asleep, and not on the signal").isZero();
    for (int n = 1; n <= 20; n++) {
      appendAndSignal("a", "a-" + n);
    }
    assertThat(store.claims).hasValue(1);
  }

  /**
   * A claim that failed is the store's failure, not the transport's: once a claim returns, appends
   * wake the relay again.
   */
  @Test
  void aFailedClaimDoesNotKeepTheRelayOnItsInterval() {
    store.failingClaims.set(1);

    started(b -> b.pollInterval(Duration.ofMillis(20)));

    await().atMost(PATIENCE).until(() -> signal.waits() > 0);
    assertThat(store.claims.get()).isGreaterThanOrEqualTo(2);
  }

  /** A publish that threw is a failure of delivery: the relay stays on its interval. */
  @Test
  void aPublishThatThrowsKeepsTheRelayOnItsInterval() {
    publisher.throwing = true;
    append("a", "a-1");

    started(b -> b.pollInterval(Duration.ofMillis(20)));

    await().atMost(PATIENCE).until(() -> store.claims.get() >= 6);
    assertThat(publisher.batches).hasValue(1);
    assertThat(signal.waits()).isZero();
  }

  /** A drained budget yields to the schedule: the pause is not the idle wait of a relay at rest. */
  @Test
  void aSignalDoesNotShortenThePauseAfterADrainBudget() throws Exception {
    var ticker = new AtomicLong();
    publisher.onBatch = () -> ticker.addAndGet(HOUR.multipliedBy(20).toNanos());
    append("a", "a-1");
    append("a", "a-2");
    started(b -> b.drainTicker(ticker::get));
    awaitDelivered("a-1");
    awaitAsleep();

    assertThat(signal.waits()).as("asleep, and not on the signal").isZero();
    appendAndSignal("b", "b-1");
    assertThat(publisher.batches).hasValue(1);
  }

  /** The second batch claimed again the entry the first one failed: its retry is due at once. */
  @Test
  void aSignalDoesNotBringForwardTheCycleAfterARetryDueAtOnce() throws Exception {
    publisher.rejected = "poison";
    append("p", "poison");
    append("a", "a-1");
    append("a", "a-2");
    started(b -> b.retryPolicy(new RetryPolicy(10, Duration.ZERO, 1.0, false)));
    awaitDelivered("a-1", "a-2");
    awaitAsleep();

    assertThat(signal.waits()).as("asleep, and not on the signal").isZero();
    appendAndSignal("b", "b-1");
    assertThat(publisher.batches).hasValue(2);
  }

  /** An entry whose retry time has not come is not attempted by the cycles appends wake. */
  @Test
  void anEntryInItsBackoffIsNotAttemptedByAWokenCycle() throws Exception {
    publisher.rejected = "poison";
    append("p", "poison");
    append("a", "a-0");
    started(b -> b.retryPolicy(new RetryPolicy(10, HOUR, 2.0, false)));
    awaitDelivered("a-0");
    signal.awaitIdle(1);
    OutboxEntry armed = entries.findById(OutboxEntryId.of("poison")).orElseThrow();
    append("p", "behind-poison");

    for (int n = 1; n <= 5; n++) {
      appendAndSignal("a", "a-" + n);
      awaitDelivered("a-" + n);
      signal.awaitIdle(1);
    }

    assertThat(entries.findById(OutboxEntryId.of("poison")).orElseThrow()).isEqualTo(armed);
    assertThat(publisher.published)
        .filteredOn("poison"::equals)
        .as("attempted once, its successor never")
        .hasSize(1);
    assertThat(publisher.published).doesNotContain("behind-poison");
  }

  // ---------------------------------------------------------------- stopping

  @Test
  void closeEndsTheIdleWaitAtOnceAndLeavesNothingBehind() throws Exception {
    OutboxPoller relay = started(b -> b);
    signal.awaitIdle(1);

    assertTimeoutPreemptively(PATIENCE, relay::close);

    assertThat(signal.waiting()).isZero();
    assertThat(relay.isAlive()).isFalse();
    int claims = store.claims.get();
    appendAndSignal("a", "a-1");
    assertThat(store.claims).hasValue(claims);
  }

  /** The stop arrives while a batch is published and appends are signalled. */
  @Test
  void aSignalDuringAStopStartsNoFurtherCycle() throws Exception {
    append("a", "a-1");
    var relay = new AtomicReference<OutboxPoller>();
    var closer = new AtomicReference<Thread>();
    publisher.duringFirstBatch =
        () -> {
          Thread t = Thread.ofVirtual().start(() -> relay.get().close());
          closer.set(t);
          while (!Thread.currentThread().isInterrupted()) {
            Thread.yield();
          }
          appendAndSignal("b", "b-1");
        };
    OutboxPoller built = builder().build();
    relays.add(built);
    relay.set(built);
    built.start();

    await().atMost(PATIENCE).until(() -> closer.get() != null);
    closer.get().join(PATIENCE);

    assertThat(built.isAlive()).isFalse();
    assertThat(publisher.batches).hasValue(1);
    assertThat(entries.countByStatus(OutboxStatus.PENDING)).isEqualTo(1);

    // The entry is stored: the relay that starts next publishes it.
    built.start();
    awaitDelivered("b-1");
  }

  /** A stop is no failure: the restarted relay, which finds nothing, waits for the next append. */
  @Test
  void aRelayStoppedDuringAPublishIsWokenAfterItsRestart() throws Exception {
    append("a", "a-1");
    OutboxPoller relay = builder().build();
    relays.add(relay);
    var closer = new AtomicReference<Thread>();
    publisher.duringFirstBatch =
        () -> {
          closer.set(Thread.ofVirtual().start(relay::close));
          while (!Thread.currentThread().isInterrupted()) {
            Thread.yield();
          }
        };
    relay.start();
    await().atMost(PATIENCE).until(() -> closer.get() != null);
    closer.get().join(PATIENCE);

    relay.start();
    signal.awaitIdle(1);
    appendAndSignal("b", "b-1");

    awaitDelivered("a-1", "b-1");
  }

  @Test
  void aRestartedRelayIsWokenAgain() throws Exception {
    OutboxPoller relay = started(b -> b);
    signal.awaitIdle(1);
    relay.close();
    relay.start();
    signal.awaitIdle(1);

    appendAndSignal("a", "a-1");

    awaitDelivered("a-1");
  }

  // ---------------------------------------------------------------- the gauges

  /** A steady stream of appends does not multiply the once-per-cycle counts. */
  @Test
  void aWokenRelaySamplesItsGaugesAtMostOncePerInterval() throws Exception {
    var samples = new AtomicInteger();
    var ticker = new AtomicLong(Long.MAX_VALUE - 5); // wraps, as System.nanoTime may
    StreamRuneMetrics metrics =
        new StreamRuneMetrics() {
          @Override
          public void recordOutboxBacklog(long pending) {
            samples.incrementAndGet();
          }
        };
    started(b -> b.metrics(metrics).drainTicker(ticker::get));
    signal.awaitIdle(1);
    assertThat(samples).as("the first cycle samples").hasValue(1);
    for (int n = 1; n <= 3; n++) {
      ticker.addAndGet(HOUR.toNanos() / 4);
      appendAndSignal("a", "a-" + n);
      awaitDelivered("a-" + n);
      signal.awaitIdle(1);
    }
    assertThat(samples).as("three woken cycles inside the interval").hasValue(1);

    ticker.addAndGet(HOUR.toNanos() / 4);
    appendAndSignal("a", "a-4");
    awaitDelivered("a-4");

    assertThat(samples).as("a woken cycle one interval later").hasValue(2);
  }

  @Test
  void theSignalIsRequired() {
    assertThatThrownBy(() -> OutboxPoller.builder().appendSignal(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("appendSignal is required");
  }

  // ---------------------------------------------------------------- the wait itself

  @Test
  void theWaitWithoutASignalIsTheIntervalAndWakesNobody() throws Exception {
    long start = System.nanoTime();

    boolean woken = AppendWait.await(AppendSignal.NOOP, 7, Duration.ofMillis(30));

    assertThat(woken).isFalse();
    assertThat(System.nanoTime() - start).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(30));
  }

  @Test
  void theWaitTellsWhetherAnAppendEndedIt() throws Exception {
    long seen = signal.current();
    assertThat(AppendWait.await(signal, seen, Duration.ofMillis(30))).isFalse();
    signal.signal();
    assertThat(AppendWait.await(signal, seen, HOUR)).isTrue();
  }

  // ---------------------------------------------------------------- fixture

  private OutboxPoller.Builder builder() {
    return OutboxPoller.builder()
        .outboxStore(store)
        .publisher(publisher)
        .pollInterval(HOUR)
        .appendSignal(signal);
  }

  private OutboxPoller started(Function<OutboxPoller.Builder, OutboxPoller.Builder> options) {
    OutboxPoller relay = options.apply(builder()).build();
    relays.add(relay);
    relay.start();
    return relay;
  }

  private void append(String aggregate, String id) {
    entries.save(
        OutboxEntry.pending(
            OutboxEntryId.of(id), "{}", "Event", StreamId.of(TYPE, AggregateId.of(aggregate))));
  }

  private void appendAndSignal(String aggregate, String id) {
    append(aggregate, id);
    signal.signal();
  }

  /**
   * Waits until every entry is delivered. An entry a test appends from the relay's own thread may
   * not be stored yet when the wait begins: its absence is a failed assertion the wait polls past,
   * not an exception that ends it.
   */
  private void awaitDelivered(String... ids) {
    await()
        .atMost(PATIENCE)
        .pollInterval(Duration.ofMillis(2))
        .untilAsserted(
            () -> {
              for (String id : ids) {
                assertThat(entries.findById(OutboxEntryId.of(id)).map(OutboxEntry::status))
                    .as(id)
                    .contains(OutboxStatus.DELIVERED);
              }
            });
  }

  /** Waits until the relay has published a batch and sleeps. */
  private void awaitAsleep() {
    await().atMost(PATIENCE).until(() -> publisher.batches.get() > 0);
    awaitRelayAsleep();
  }

  /**
   * Waits until the relay's thread, the one that claims, sleeps: in a plain sleep, or on the test
   * signal, which {@code signal.waits()} then tells. A wakeable wait first sleeps its floor of
   * {@value ManualAppendSignal#MIN_IDLE_MS} ms before it reaches the signal, a sleep that looks the
   * same from outside: the first look comes ten floors after this wait begins, so a relay that
   * wrongly waits on the signal is on it by then.
   */
  private void awaitRelayAsleep() {
    await().atMost(PATIENCE).until(() -> store.thread.get() != null);
    Thread relay = store.thread.get();
    await()
        .atMost(PATIENCE)
        .pollDelay(Duration.ofMillis(10L * ManualAppendSignal.MIN_IDLE_MS))
        .until(() -> relay.getState() == Thread.State.TIMED_WAITING);
  }

  private void whileSignalling(Runnable body) throws InterruptedException {
    var signalling = new java.util.concurrent.atomic.AtomicBoolean(true);
    Thread appender =
        Thread.ofVirtual()
            .start(
                () -> {
                  while (signalling.get()) {
                    signal.signal();
                    Thread.yield();
                  }
                });
    try {
      body.run();
    } finally {
      signalling.set(false);
      appender.join();
    }
  }

  private void assertClaimsApart(Duration apart, int claims) {
    for (int i = 1; i < claims; i++) {
      assertThat(store.claimedAt.get(i) - store.claimedAt.get(i - 1))
          .isGreaterThanOrEqualTo(apart.toNanos());
    }
  }

  private static LinkedHashSet<OutboxEntryId> confirmed(List<OutboxEntry> batch) {
    var ids = new LinkedHashSet<OutboxEntryId>();
    batch.forEach(e -> ids.add(e.id()));
    return ids;
  }

  /** The in-memory store, counting its claims and, when told to, failing them. */
  private static final class ClaimCountingStore extends FaultInjectingOutboxStore {
    final AtomicInteger claims = new AtomicInteger();
    final List<Long> claimedAt = new CopyOnWriteArrayList<>();
    final AtomicReference<Thread> thread = new AtomicReference<>();
    final AtomicInteger failingClaims = new AtomicInteger();
    volatile boolean failClaims;
    volatile Runnable afterFirstEmptyClaim;

    ClaimCountingStore(InMemoryOutboxStore delegate) {
      super(delegate);
    }

    @Override
    public List<OutboxEntry> loadPending(int limit) {
      claimedAt.add(System.nanoTime());
      claims.incrementAndGet();
      thread.set(Thread.currentThread());
      if (failClaims || failingClaims.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
        throw new EventStoreException("store down");
      }
      List<OutboxEntry> claimed = super.loadPending(limit);
      Runnable after = afterFirstEmptyClaim;
      if (claimed.isEmpty() && after != null) {
        afterFirstEmptyClaim = null;
        after.run();
      }
      return claimed;
    }
  }

  /** Confirms every batch unless a test scripts a failure. */
  private static final class ScriptedPublisher implements OutboxPublisher {
    final List<String> published = new CopyOnWriteArrayList<>();
    final AtomicInteger batches = new AtomicInteger();
    final AtomicReference<Thread> thread = new AtomicReference<>();
    volatile Trouble trouble;
    volatile boolean throwing;
    volatile String rejected;
    volatile Runnable duringFirstBatch;
    volatile Runnable onBatch;

    @Override
    public void publish(OutboxEntry entry) {
      throw new UnsupportedOperationException("publishBatch is overridden");
    }

    @Override
    public BatchResult publishBatch(
        List<OutboxEntry> batch, Instant deadline, OutboxEntrySpans spans) {
      thread.set(Thread.currentThread());
      batch.forEach(e -> published.add(e.id().value()));
      Runnable during = duringFirstBatch;
      if (batches.getAndIncrement() == 0 && during != null) {
        during.run();
      }
      Runnable every = onBatch;
      if (every != null) {
        every.run();
      }
      if (throwing) {
        throw new IllegalStateException("publisher broken");
      }
      Trouble now = trouble;
      if (now != null) {
        return now.of(batch);
      }
      var delivered = confirmed(batch);
      if (rejected != null && delivered.remove(OutboxEntryId.of(rejected))) {
        return new BatchResult(
            delivered,
            Map.of(OutboxEntryId.of(rejected), new IllegalArgumentException("rejected")));
      }
      return new BatchResult(delivered, Map.of());
    }

    @Override
    public FailureKind classifyFailure(Exception failure) {
      return trouble != null ? trouble.kind() : FailureKind.ENTRY;
    }

    @Override
    public Duration inFlightHorizon() {
      return Duration.ofSeconds(1);
    }
  }
}
