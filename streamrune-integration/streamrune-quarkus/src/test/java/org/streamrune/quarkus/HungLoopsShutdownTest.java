package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.integration.tck.Application;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.runtime.health.RelayComponentNames;
import org.streamrune.testsupport.HeldLoopsDataSource;

/**
 * Shutdowns of an application whose background loops hang: the framework asks all of them to stop
 * before it waits for the first, and closes what they use after the last.
 */
class HungLoopsShutdownTest {

  private static final List<String> BEANS =
      List.of(
          "outbox-poller",
          RelayComponentNames.INBOX_RETENTION_SWEEPER,
          RelayComponentNames.OUTBOX_RETENTION_SWEEPER,
          RelayComponentNames.SAGA_DEAD_LETTER_RETENTION_SWEEPER);

  private static final Set<Class<?>> APPLICATION =
      Set.of(
          ContractBeans.ContractEventTypes.class,
          ContractBeans.BackendOutboxStore.class,
          ContractBeans.ContractOutboxMapper.class,
          ContractBeans.AcceptingOutboxPublisher.class,
          ContractBeans.UngatedSagaRunner.class);

  private final QuarkusIntegrationWiringContractTest integration =
      new QuarkusIntegrationWiringContractTest();

  @AfterAll
  static void stopPostgres() {
    QuarkusIntegrationWiringContractTest.stopPostgres();
  }

  private Application start(HeldLoopsDataSource database, Duration stopTimeout, boolean leases) {
    Application application =
        integration.start(
            database.dataSource(),
            Map.of(
                "streamrune.background.stop-timeout",
                stopTimeout.toMillis() + "ms",
                "streamrune.outbox.enabled",
                "true",
                "streamrune.subscription.single-active-consumer.enabled",
                String.valueOf(leases)),
            APPLICATION);
    assertThat(application.started()).as(application.startupFailureMessage()).isTrue();
    return application;
  }

  /** One for the compensation retry, one for the other four; one after another they take five. */
  @Test
  void fiveHangingLoopsTakeTwoStopTimeouts() throws Exception {
    Duration stopTimeout = Duration.ofSeconds(4);
    List<String> loops = new ArrayList<>(BEANS);
    loops.add("saga-compensation-retry-");
    var database = new HeldLoopsDataSource(integration.database(), loops);
    try {
      long closingSince;
      try (var _ = start(database, stopTimeout, false)) {
        assertThat(database.awaitAllHeld()).as("loops that do not hang").isEmpty();
        closingSince = System.nanoTime();
      }
      Duration shutdown = Duration.ofNanos(System.nanoTime() - closingSince);

      assertThat(shutdown).isBetween(stopTimeout, stopTimeout.multipliedBy(3));
    } finally {
      database.release();
    }
  }

  @Test
  void whatTheLoopsUseStaysOpenUntilTheLastOfThemHasEnded() throws Exception {
    var database = new HeldLoopsDataSource(integration.database(), BEANS);
    ClassLoader before = Thread.currentThread().getContextClassLoader();
    Application application = start(database, Duration.ofSeconds(60), true);
    var leadership = application.bean(SubscriptionLeadership.class);
    var commandBus = application.bean(VirtualThreadCommandBus.class);
    Thread closer = null;
    try {
      assertThat(database.awaitAllHeld()).as("loops that do not hang").isEmpty();
      closer = Thread.ofPlatform().start(application::close);

      assertThat(database.awaitAllInterrupted()).as("loops not asked to stop").isEmpty();
      for (String loop : BEANS) {
        assertThat(leadership.tryAcquire(SubscriptionName.of("while-held-" + loop)))
            .as("a lease while %s runs", loop)
            .isPresent();
        assertThat(commandBus.isClosed()).as("the bus is closed while %s runs", loop).isFalse();
        assertThat(database.releaseAndAwaitTheEnd(loop)).as("%s ends", loop).isTrue();
      }
    } finally {
      database.release();
      if (closer == null) {
        application.close();
      } else {
        closer.join();
      }
      // The container puts it back on the thread that closes it, which is another one here.
      Thread.currentThread().setContextClassLoader(before);
    }
    assertThat(leadership.tryAcquire(SubscriptionName.of("after-the-shutdown"))).isEmpty();
    assertThat(commandBus.isClosed()).isTrue();
  }
}
