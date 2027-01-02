package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * A polling subscription whose read of the global stream fails: it keeps running and retries the
 * read, and its health entry counts every failed read as an error, so it reads {@code DEGRADED}
 * instead of {@code UP} while it cannot advance. A read that succeeds ends the count.
 */
class PollingEventSubscriptionReadFailureTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Added.class).build();

  private static final String NAME = "payment-process-manager";
  private static final AggregateType TYPE = AggregateType.of("cart");

  record Added(String sku) implements DomainEvent {}

  private final InMemoryEventStore events = new InMemoryEventStore(TYPES);
  private final AtomicBoolean readFails = new AtomicBoolean(true);
  private final AtomicBoolean transientFailure = new AtomicBoolean();
  private final FaultInjectingEventStore store =
      new FaultInjectingEventStore(events) {
        @Override
        public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
          if (readFails.get()) {
            if (transientFailure.get()) {
              throw new org.streamrune.core.EventStoreException(
                  "connection reset", new java.sql.SQLException("08006"));
            }
            throw new UnknownEventTypeException("event type", "Refunded", List.of("Added"));
          }
          return super.readGlobalStream(afterOffset, maxCount);
        }
      };
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final SubscriptionHealthContributor contributor =
      new SubscriptionHealthContributor(events, offsets);
  private final List<PollingEventSubscription> subscriptions = new ArrayList<>();
  private final AtomicBoolean listenerFails = new AtomicBoolean();
  private final List<Long> delivered = new CopyOnWriteArrayList<>();
  private final Logger subscriptionLog =
      (Logger) LoggerFactory.getLogger(PollingEventSubscription.class);
  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  @BeforeEach
  void captureTheSubscriptionsLog() {
    log.start();
    subscriptionLog.addAppender(log);
  }

  @AfterEach
  void closeEverything() {
    subscriptionLog.detachAppender(log);
    subscriptions.forEach(PollingEventSubscription::close);
  }

  @Test
  void eachFailedReadIsAnError_theEntryIsDegraded_andTheSubscriptionKeepsRunning() {
    append(1);
    PollingEventSubscription subscription = startedAndFirstReadFailed();

    poll(subscription);
    poll(subscription);

    SubscriptionHealth health = entry().orElseThrow();
    assertThat(health.errorCount()).isEqualTo(3);
    assertThat(health.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
    assertThat(health.state()).isEqualTo(SubscriptionLifecycleState.RUNNING);
    assertThat(subscription.consecutiveReadFailures()).isEqualTo(3);
    assertThat(SubscriptionHealthContributor.overallStatus(contributor.health()))
        .isEqualTo(SubscriptionHealth.Status.DEGRADED);
    assertThat(delivered).isEmpty();
  }

  @Test
  void aReadThatSucceedsEndsTheCount_evenWhenItFindsNothingToDeliver() {
    PollingEventSubscription subscription = startedAndFirstReadFailed();
    poll(subscription);
    assertThat(entry().orElseThrow().errorCount()).isEqualTo(2);

    readFails.set(false);
    poll(subscription);

    SubscriptionHealth health = entry().orElseThrow();
    assertThat(health.errorCount()).isZero();
    assertThat(health.status()).isEqualTo(SubscriptionHealth.Status.UP);
    assertThat(subscription.consecutiveReadFailures()).isZero();
  }

  @Test
  void onceTheEventCanBeRead_theSubscriptionDeliversFromItsCheckpoint_andReadsUpAgain() {
    append(1);
    append(2);
    PollingEventSubscription subscription = startedAndFirstReadFailed();
    poll(subscription);

    readFails.set(false);
    poll(subscription);

    assertThat(delivered).containsExactly(1L, 2L);
    assertThat(entry().orElseThrow().status()).isEqualTo(SubscriptionHealth.Status.UP);
  }

  @Test
  void failedReadsAddToTheDeliveryErrorsBeforeThem_andADeliveredPageClearsBoth() {
    append(1);
    readFails.set(false);
    listenerFails.set(true);
    PollingEventSubscription subscription = started();
    await()
        .atMost(10, TimeUnit.SECONDS)
        .untilAsserted(() -> assertThat(entry().orElseThrow().errorCount()).isEqualTo(1));

    readFails.set(true);
    poll(subscription);
    poll(subscription);
    assertThat(entry().orElseThrow().errorCount()).isEqualTo(3);

    readFails.set(false);
    listenerFails.set(false);
    poll(subscription);

    assertThat(entry().orElseThrow().errorCount()).isZero();
    assertThat(delivered).containsExactly(1L);
  }

  @Test
  void theDefaultReadPoisonBoundNeverStopsTheSubscription() {
    PollingEventSubscription subscription = startedAndFirstReadFailed();
    for (int i = 0; i < 20; i++) {
      poll(subscription);
    }

    assertThat(subscription.state()).isEqualTo(SubscriptionLifecycleState.RUNNING);
    assertThat(subscription.readPoisonError()).isNull();
    assertThat(entry().orElseThrow().errorCount()).isEqualTo(21);
  }

  @Test
  void theFirstFailedReadAtACheckpointIsLoggedOnce_withTheCheckpoint() {
    append(1);
    readFails.set(false);
    PollingEventSubscription subscription = started();
    await().atMost(10, TimeUnit.SECONDS).until(() -> delivered.size() == 1);
    append(2);
    readFails.set(true);

    poll(subscription);
    poll(subscription);
    poll(subscription);

    List<String> warnings =
        log.list.stream()
            .filter(e -> e.getLevel() == Level.WARN)
            .map(ILoggingEvent::getFormattedMessage)
            .toList();
    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst())
        .contains("'" + NAME + "'")
        .contains("after offset 1")
        .contains("retries the read with backoff")
        .contains("a deployment makes it readable");

    readFails.set(false);
    poll(subscription);
    readFails.set(true);
    append(3);
    poll(subscription);

    assertThat(log.list.stream().filter(e -> e.getLevel() == Level.WARN)).hasSize(2);
  }

  @Test
  void aFailedReadThatIsNotDeterministic_isLoggedWithoutTheHintAboutUnreadableEvents() {
    transientFailure.set(true);
    PollingEventSubscription subscription = startedAndFirstReadFailed();
    poll(subscription);

    List<String> warnings =
        log.list.stream()
            .filter(e -> e.getLevel() == Level.WARN)
            .map(ILoggingEvent::getFormattedMessage)
            .toList();
    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst())
        .contains("cannot read the event stream after offset 0")
        .doesNotContain("deployment");
  }

  @Test
  void aStandbyCountsNoFailedRead_andCountsAfreshWhenItLeadsAgain() {
    String lease = "process-manager";
    RecordingLeadership leadership = new RecordingLeadership();
    leadership.grant(lease);
    AtomicLong clock = new AtomicLong(1_000_000_000L);
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(NAME))
            .eventStore(store)
            .offsetStore(offsets)
            .listener(listener())
            .config(SubscriptionConfig.pollingOnly(Duration.ofHours(1)))
            .lease(SubscriptionLease.of(leadership, SubscriptionName.of(lease), clock::get))
            .healthContributor(contributor)
            .build();
    subscriptions.add(subscription);
    subscription.start();
    await()
        .atMost(10, TimeUnit.SECONDS)
        .untilAsserted(() -> assertThat(entry().orElseThrow().errorCount()).isEqualTo(1));

    leadership.revoke(lease);
    clock.addAndGet(Duration.ofHours(2).toNanos());
    poll(subscription);

    SubscriptionHealth standby = entry().orElseThrow();
    assertThat(standby.role()).isEqualTo(LeaseRole.STANDBY);
    assertThat(standby.errorCount()).isZero();
    assertThat(standby.status()).isEqualTo(SubscriptionHealth.Status.UP);
    assertThat(subscription.consecutiveReadFailures()).isZero();

    leadership.grant(lease);
    clock.addAndGet(Duration.ofHours(2).toNanos());
    poll(subscription);

    SubscriptionHealth leading = entry().orElseThrow();
    assertThat(leading.role()).isEqualTo(LeaseRole.LEADING);
    assertThat(leading.errorCount()).isEqualTo(1);
    assertThat(leading.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
  }

  @Test
  void withoutAContributorTheSubscriptionStillCountsItsFailedReads() {
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(NAME))
            .eventStore(store)
            .offsetStore(offsets)
            .listener(listener())
            .config(SubscriptionConfig.pollingOnly(Duration.ofHours(1)))
            .build();
    subscriptions.add(subscription);

    poll(subscription);
    poll(subscription);

    assertThat(subscription.consecutiveReadFailures()).isEqualTo(2);
    assertThat(contributor.health()).isEmpty();
  }

  /** Starts a subscription that polls once an hour and waits until its first read failed. */
  // ---- a read its owner cuts short --------------------------------------------------------------

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aPageThatAPauseOrACloseCutsShort_isNoUnreadableEvent(boolean pause) throws Exception {
    append(1);
    var page = new WaitingPage(() -> new UncheckedIOException(new InterruptedIOException()));
    PollingEventSubscription subscription = reading(page);
    Thread poll = subscription.pollingThread();
    assertThat(page.waiting.await(10, TimeUnit.SECONDS)).isTrue();

    if (pause) {
      subscription.pause();
    } else {
      subscription.close();
    }

    assertThat(poll.join(Duration.ofSeconds(10))).isTrue();
    assertThat(subscription.readPoisonError()).isNull();
    assertThat(subscription.consecutiveReadFailures()).isZero();
    if (pause) {
      assertThat(subscription.state()).isEqualTo(SubscriptionLifecycleState.PAUSED);
      subscription.resume();
      await().atMost(10, TimeUnit.SECONDS).until(() -> delivered.equals(List.of(1L)));
    }
  }

  /** The state reads RUNNING again when the paused thread comes back from its read. */
  @Test
  void aPausedThreadThatComesBackAfterTheResume_ends() throws Exception {
    append(1);
    var resumed = new CountDownLatch(1);
    var page =
        new WaitingPage(
            () -> {
              try {
                resumed.await();
              } catch (InterruptedException _) {
                // Nobody interrupts it a second time.
              }
              return new InterruptedException();
            });
    PollingEventSubscription subscription = reading(page);
    Thread paused = subscription.pollingThread();
    assertThat(page.waiting.await(10, TimeUnit.SECONDS)).isTrue();

    subscription.pause();
    subscription.resume();
    resumed.countDown();

    assertThat(paused.join(Duration.ofSeconds(10))).isTrue();
    assertThat(subscription.pollingThread().isAlive()).isTrue();
    assertThat(subscription.consecutiveReadFailures()).isZero();
    await().atMost(10, TimeUnit.SECONDS).until(() -> delivered.equals(List.of(1L)));
  }

  /** A subscription whose first read returns {@code first}, and whose bound is one failure. */
  private PollingEventSubscription reading(List<EventEnvelope> first) {
    var once = new AtomicBoolean(true);
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(NAME))
            .eventStore(
                new FaultInjectingEventStore(events) {
                  @Override
                  public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
                    return once.getAndSet(false) ? first : super.readGlobalStream(after, limit);
                  }
                })
            .offsetStore(offsets)
            .listener(listener())
            .config(new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(5)))
            .readPoisonBound(1)
            .build();
    subscriptions.add(subscription);
    subscription.start();
    return subscription;
  }

  /** A page loaded on the first access, which waits until it is interrupted and then fails. */
  private static final class WaitingPage extends AbstractList<EventEnvelope> {
    final CountDownLatch waiting = new CountDownLatch(1);
    private final Supplier<Exception> failure;

    WaitingPage(Supplier<Exception> failure) {
      this.failure = failure;
    }

    @Override
    public int size() {
      waiting.countDown();
      try {
        new CountDownLatch(1).await();
      } catch (InterruptedException _) {
        throw WaitingPage.<RuntimeException>undeclared(failure.get());
      }
      return 1;
    }

    @Override
    public EventEnvelope get(int index) {
      throw new IndexOutOfBoundsException(index);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Exception> E undeclared(Exception failure) throws E {
      throw (E) failure;
    }
  }

  private PollingEventSubscription startedAndFirstReadFailed() {
    PollingEventSubscription subscription = started();
    await()
        .atMost(10, TimeUnit.SECONDS)
        .untilAsserted(() -> assertThat(entry().orElseThrow().errorCount()).isEqualTo(1));
    return subscription;
  }

  private PollingEventSubscription started() {
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(NAME))
            .eventStore(store)
            .offsetStore(offsets)
            .listener(listener())
            .config(SubscriptionConfig.pollingOnly(Duration.ofHours(1)))
            .healthContributor(contributor)
            .build();
    subscriptions.add(subscription);
    subscription.start();
    return subscription;
  }

  private EventListener listener() {
    return page -> {
      if (listenerFails.get()) {
        throw new IllegalStateException("the listener cannot handle the page");
      }
      page.forEach(e -> delivered.add(e.globalOffset().value()));
    };
  }

  /** One poll on this thread; a failed read or a failing listener is an expected outcome. */
  private static void poll(PollingEventSubscription subscription) {
    try {
      subscription.pollOnce();
    } catch (RuntimeException _) {
      // the read or the page failed; the checkpoint stays
    }
  }

  private Optional<SubscriptionHealth> entry() {
    return contributor.health().stream().filter(h -> NAME.equals(h.name().value())).findFirst();
  }

  private void append(int n) {
    StreamId stream = StreamId.of(TYPE, AggregateId.of("cart-" + n));
    events.append(
        stream,
        List.of(
            new EventEnvelope(
                GlobalOffset.of(n),
                stream,
                new Version(1),
                new EventType("Added"),
                new Added("X"),
                new EventMetadata(
                    EventId.of("evt_" + n),
                    CommandId.of("cmd_" + n),
                    null,
                    CorrelationId.of("corr"),
                    null,
                    null,
                    Instant.now()))),
        Version.initial());
  }
}
