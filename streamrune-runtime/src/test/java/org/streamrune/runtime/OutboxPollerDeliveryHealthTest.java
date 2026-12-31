package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.read.ListAppender;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.runtime.BackgroundRelayHealthContributor.ComponentHealth;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.test.InMemoryOutboxStore;

/**
 * What the outbox relay reports while its cycles complete and it delivers nothing, and the checks
 * and locks around its life cycle.
 */
class OutboxPollerDeliveryHealthTest {

  private static final Duration LEASE = Duration.ofMinutes(4);

  /** The relay's monotonic time; it stands still unless a test moves it. */
  private final AtomicLong nanos = new AtomicLong(1);

  private final InMemoryOutboxStore store =
      new InMemoryOutboxStore(Clock.systemUTC(), LEASE, OutboxOrderingMode.AVAILABILITY_FIRST);

  @Test
  void aBatchTheTransportRefusesReadsDegraded_untilABatchDelivers() {
    var publisher = new SwitchedPublisher(OutboxPublisher.FailureKind.TRANSPORT);
    try (var relay = startedRelay(publisher)) {
      store.save(entry("e-1"));
      relay.pollCycle();

      assertThat(health(relay).status()).isEqualTo(Status.DEGRADED);
      assertThat(health(relay).details()).containsKey("deliveries");
      assertThat(health(relay).consecutiveFailures()).isZero();

      publisher.failing = false;
      store.save(entry("e-2"));
      relay.pollCycle();

      assertThat(health(relay).status()).isEqualTo(Status.UP);
      assertThat(health(relay).details()).isEmpty();
    }
  }

  @Test
  void anUnconfirmedBatchReadsDegraded() {
    try (var relay = startedRelay(new SwitchedPublisher(OutboxPublisher.FailureKind.IN_FLIGHT))) {
      store.save(entry("e-1"));
      relay.pollCycle();

      assertThat(health(relay).status()).isEqualTo(Status.DEGRADED);
    }
  }

  @Test
  void anEntryRejectedForItselfDoesNotReadDegraded() {
    try (var relay = startedRelay(new SwitchedPublisher(OutboxPublisher.FailureKind.ENTRY))) {
      store.save(entry("e-1"));
      relay.pollCycle();

      assertThat(health(relay).status()).isEqualTo(Status.UP);
    }
  }

  @Test
  void aRelayWhoseEntriesAnotherRelayTookOverReadsUpAgain() {
    try (var relay = startedRelay(new SwitchedPublisher(OutboxPublisher.FailureKind.TRANSPORT))) {
      store.save(entry("e-1"));
      relay.pollCycle();

      nanos.addAndGet(Duration.ofMinutes(2).toNanos());
      assertThat(health(relay).status())
          .as("the entry may still come back")
          .isEqualTo(Status.DEGRADED);
      nanos.addAndGet(Duration.ofSeconds(10).toNanos()); // past the backoff and two poll intervals
      assertThat(health(relay).status()).isEqualTo(Status.UP);
    }
  }

  @Test
  void anUnconfirmedEntryIsAwaitedForTheLease() {
    try (var relay = startedRelay(new SwitchedPublisher(OutboxPublisher.FailureKind.IN_FLIGHT))) {
      store.save(entry("e-1"));
      relay.pollCycle();

      nanos.addAndGet(LEASE.plusMinutes(2).toNanos());
      assertThat(health(relay).status()).isEqualTo(Status.DEGRADED);
      nanos.addAndGet(1);
      assertThat(health(relay).status()).isEqualTo(Status.UP);
    }
  }

  @Test
  void anEntryThatWaitsWhileOthersAreDeliveredIsReportedAndNamed() {
    var publisher = new SwitchedPublisher(OutboxPublisher.FailureKind.TRANSPORT);
    publisher.failing = false;
    publisher.refused = Set.of(OutboxEntryId.of("a-waiting"), OutboxEntryId.of("refused-once"));
    var logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
    var appender = new ListAppender<ILoggingEvent>();
    appender.start();
    try (var relay = startedRelay(publisher)) {
      store.save(entry("a-waiting"));
      for (int cycle = 1; cycle <= 5; cycle++) {
        assertThat(health(relay).status()).as("before cycle %s", cycle).isEqualTo(Status.UP);
        if (cycle == 5) {
          logger.addAppender(appender);
          store.save(entry("refused-once"));
        }
        store.save(entry("delivered-" + cycle));
        relay.pollCycle();
      }

      assertThat(health(relay).status()).isEqualTo(Status.DEGRADED);
      assertThat(health(relay).details().get("deliveries")).contains("others: 1;");
      assertThat(appender.list)
          .extracting(ILoggingEvent::getFormattedMessage)
          .singleElement()
          .asString()
          .contains("entry a-waiting, failed 5 times in a row", "refused");

      nanos.addAndGet(Duration.ofMinutes(3).toNanos());
      assertThat(health(relay).status()).as("another relay has it").isEqualTo(Status.UP);
      relay.pollCycle();
      assertThat(health(relay).status()).isEqualTo(Status.DEGRADED);

      publisher.refused = Set.of();
      relay.pollCycle();
      assertThat(health(relay).status()).isEqualTo(Status.UP);
    } finally {
      logger.detachAppender(appender);
    }
  }

  @Test
  void aLongPublishDoesNotHideTheTroubleOfItsEntries() throws Exception {
    var publisher = new SwitchedPublisher(OutboxPublisher.FailureKind.TRANSPORT);
    try (var relay = startedRelay(publisher)) {
      store.save(entry("e-1"));
      relay.pollCycle();
      publisher.entered = new CountDownLatch(1);
      publisher.release = new CountDownLatch(1);
      Thread cycle = Thread.ofVirtual().start(relay::pollCycle);
      assertThat(publisher.entered.await(10, TimeUnit.SECONDS)).isTrue();

      nanos.addAndGet(Duration.ofMinutes(3).toNanos());
      var during = health(relay).status();
      publisher.release.countDown();
      cycle.join();

      assertThat(during).isEqualTo(Status.DEGRADED);
    }
  }

  @Test
  void aClosedRelayReportsNoDeliveries() {
    var relay = startedRelay(new SwitchedPublisher(OutboxPublisher.FailureKind.TRANSPORT));
    store.save(entry("e-1"));
    relay.pollCycle();
    relay.close();

    assertThat(health(relay).details()).isEmpty();
  }

  @Test
  void aRestartedRelayDoesNotReportTheDeliveriesOfItsLastRun() {
    var publisher = new SwitchedPublisher(OutboxPublisher.FailureKind.TRANSPORT);
    try (var relay = startedRelay(publisher)) {
      store.save(entry("e-1"));
      relay.pollCycle();
      assertThat(relay.deliveriesFailing()).isTrue();
      relay.close();
      store.delete(OutboxEntryId.of("e-1"));

      relay.start();

      await().untilAsserted(() -> assertThat(health(relay).status()).isEqualTo(Status.UP));
    }
  }

  @Test
  void aPublishLongerThanTheLeaseReadsDegraded_untilItReturns() throws Exception {
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    OutboxPublisher stuck =
        entry -> {
          entered.countDown();
          release.await();
        };
    store.save(entry("e-1"));
    try (var relay = relay(stuck).build()) {
      relay.start();
      assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();

      nanos.addAndGet(LEASE.toNanos());
      assertThat(health(relay).status()).as("within the lease").isEqualTo(Status.UP);
      nanos.addAndGet(1);
      assertThat(health(relay).status()).isEqualTo(Status.DEGRADED);
      assertThat(health(relay).details().get("deliveries")).contains("claim lease");

      release.countDown();
      await().untilAsserted(() -> assertThat(health(relay).status()).isEqualTo(Status.UP));
    }
  }

  @Test
  void aCloseDuringAStartLeavesNoRunningThread() throws Exception {
    var starting = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    // start() logs between taking the started flag and creating its thread; hold it there.
    var holder =
        new AppenderBase<ILoggingEvent>() {
          @Override
          protected void append(ILoggingEvent event) {
            if (event.getFormattedMessage().startsWith("Outbox relay started")) {
              starting.countDown();
              try {
                goOn.await(10, TimeUnit.SECONDS);
              } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
              }
            }
          }
        };
    var logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
    var level = logger.getLevel();
    logger.setLevel(Level.INFO);
    holder.start();
    logger.addAppender(holder);
    var relay = relay(new SwitchedPublisher(null)).build();
    try {
      Thread start = Thread.ofVirtual().start(relay::start);
      assertThat(starting.await(10, TimeUnit.SECONDS)).isTrue();
      Thread close = Thread.ofVirtual().start(relay::close);
      close.join(Duration.ofMillis(300));
      goOn.countDown();
      start.join();
      close.join();

      assertThat(relay.isAlive()).isFalse();
      assertThat(relay.isStarted()).isFalse();
    } finally {
      logger.detachAppender(holder);
      logger.setLevel(level);
      relay.close();
    }
  }

  @Test
  void aLeaseBarelyAboveTheHorizonIsRefused() {
    var publisher = new SwitchedPublisher(null);
    publisher.horizon = LEASE.minusMillis(999);
    assertThatIllegalStateException()
        .isThrownBy(() -> relay(publisher).build())
        .withMessageContaining("1000ms");

    publisher.horizon = LEASE.minusSeconds(1);
    relay(publisher).build().close();
  }

  @Test
  void anErrorTextOfTheTransportCannotForgeALogLine() {
    var logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
    var appender = new ListAppender<ILoggingEvent>();
    appender.start();
    logger.addAppender(appender);
    try {
      for (var kind :
          List.of(OutboxPublisher.FailureKind.TRANSPORT, OutboxPublisher.FailureKind.IN_FLIGHT)) {
        store.save(entry("e-" + kind));
        relay(new SwitchedPublisher(kind)).build().pollCycle();
      }
      assertThat(appender.list)
          .extracting(ILoggingEvent::getFormattedMessage)
          .filteredOn(line -> line.contains("refused"))
          .hasSizeGreaterThanOrEqualTo(2)
          .allSatisfy(line -> assertThat(line).doesNotContain("\n"));
    } finally {
      logger.detachAppender(appender);
    }
  }

  /** A started relay whose thread has run its first, empty cycle; the test runs the others. */
  private OutboxPoller startedRelay(OutboxPublisher publisher) {
    var firstWait = new CountDownLatch(1);
    var relay =
        relay(publisher)
            .appendSignal(
                new AppendSignal() {
                  @Override
                  public long current() {
                    return 0;
                  }

                  @Override
                  public boolean awaitChange(long seen, Duration timeout)
                      throws InterruptedException {
                    firstWait.countDown();
                    Thread.sleep(timeout);
                    return false;
                  }
                })
            .build();
    relay.start();
    try {
      assertThat(firstWait.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
    return relay;
  }

  private OutboxPoller.Builder relay(OutboxPublisher publisher) {
    return OutboxPoller.builder()
        .outboxStore(store)
        .publisher(publisher)
        .pollInterval(Duration.ofMinutes(1))
        .retryPolicy(new RetryPolicy(10, Duration.ofNanos(1), 1.0, false))
        .drainTicker(nanos::get);
  }

  private static ComponentHealth health(OutboxPoller relay) {
    var contributor = new BackgroundRelayHealthContributor();
    contributor.registerOutboxPoller(relay);
    return contributor.components().getFirst();
  }

  private static OutboxEntry entry(String id) {
    return OutboxEntry.pending(OutboxEntryId.of(id), "{}", "Event");
  }

  /** Confirms every entry, or fails every entry with a failure of the given kind. */
  private static final class SwitchedPublisher implements OutboxPublisher {
    private final FailureKind kind;
    private volatile boolean failing;
    private volatile CountDownLatch entered = new CountDownLatch(0);
    private volatile CountDownLatch release = new CountDownLatch(0);
    private volatile Set<OutboxEntryId> refused = Set.of();
    private Duration horizon = Duration.ofSeconds(1);

    SwitchedPublisher(FailureKind kind) {
      this.kind = kind;
      this.failing = kind != null;
    }

    @Override
    public void publish(OutboxEntry entry) {}

    @Override
    public BatchResult publishBatch(
        List<OutboxEntry> entries, Instant deadline, OutboxEntrySpans spans) {
      entered.countDown();
      try {
        release.await(10, TimeUnit.SECONDS);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
      }
      Set<OutboxEntryId> confirmed = new LinkedHashSet<>();
      Map<OutboxEntryId, Exception> failed = new LinkedHashMap<>();
      for (OutboxEntry entry : entries) {
        if (failing || refused.contains(entry.id())) {
          failed.put(entry.id(), new IllegalStateException("refused\nERROR forged line"));
        } else {
          confirmed.add(entry.id());
        }
      }
      return new BatchResult(confirmed, failed);
    }

    @Override
    public FailureKind classifyFailure(Exception failure) {
      return kind;
    }

    @Override
    public Duration inFlightHorizon() {
      return horizon;
    }
  }
}
