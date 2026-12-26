package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.integration.tck.IntegrationWiringContract.assertRefused;
import static org.streamrune.integration.tck.IntegrationWiringContract.assertStarted;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.integration.InProcessLockerNotice;
import org.streamrune.integration.StartupSettings;
import org.streamrune.integration.tck.ContractBeans.CommandInboxBean;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractEventTypes;
import org.streamrune.integration.tck.ContractBeans.ContractInlineProjection;
import org.streamrune.integration.tck.ContractBeans.ContractProjection;
import org.streamrune.integration.tck.ContractBeans.ContractScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.CryptoEngineBean;
import org.streamrune.integration.tck.ContractBeans.DeadLetterQueueBean;
import org.streamrune.integration.tck.ContractBeans.NoOffsetStore;
import org.streamrune.integration.tck.ParityBeans.FirstSnapshotPolicy;
import org.streamrune.integration.tck.ParityBeans.FirstSweptSaga;
import org.streamrune.integration.tck.ParityBeans.PreferredCryptoEngine;
import org.streamrune.integration.tck.ParityBeans.RecordingCommandBus;
import org.streamrune.integration.tck.ParityBeans.SecondCommandInbox;
import org.streamrune.integration.tck.ParityBeans.SecondCryptoEngine;
import org.streamrune.integration.tck.ParityBeans.SecondSnapshotPolicy;
import org.streamrune.integration.tck.ParityBeans.SecondSweptSaga;
import org.streamrune.integration.tck.ParityBeans.SweptSagaStore;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.OutboxPoller;

/**
 * Further rules the Spring, Quarkus and Micronaut integrations keep alike, beside {@link
 * IntegrationWiringContract}: the application's own command bus replays its dead letters, a bean
 * the integration takes one of is chosen or the start is refused, a value or a name the integration
 * cannot use refuses the start, and nothing the integration started outlives it.
 *
 * <p>A subclass names the {@link IntegrationWiringContract} of its framework, whose hooks start the
 * applications here.
 */
public abstract class IntegrationParityContract {

  private static final String LEASE = "streamrune.subscription.single-active-consumer.enabled";

  private static final Map<String, String> SWEEPING_FAST =
      Map.of("streamrune.saga.compensation-retry-interval", "20ms");

  /**
   * The wiring contract of the same integration.
   *
   * @return the contract whose {@link IntegrationWiringContract#start} starts the applications
   */
  protected abstract IntegrationWiringContract integration();

  private Application start(Map<String, String> properties, Class<?>... beans) {
    return integration().start(null, properties, Set.of(beans));
  }

  /**
   * An application that puts its own {@code CommandBus} in front of the integration's, to check a
   * tenant for example, sees a replayed dead letter on it as it saw the first dispatch.
   */
  @Test
  public void aDeadLetterIsReplayedOnTheApplicationsCommandBus() {
    try (Application application =
        start(
            Map.of(),
            ContractCommandRegistration.class,
            CommandInboxBean.class,
            DeadLetterQueueBean.class,
            RecordingCommandBus.class)) {
      assertStarted(application);
      var entry = CommandId.of("parity-command");
      application
          .bean(DeadLetterQueue.class)
          .publish(
              new DeadLetterQueue.DeadLetterPublishRequest(
                  "{\"id\":\"replayed\"}",
                  "ContractCommand",
                  entry,
                  StreamId.of(
                      AggregateType.of(ContractCommandRegistration.TYPE),
                      AggregateId.of("replayed")),
                  IllegalStateException.class.getName(),
                  "boom",
                  1,
                  Instant.now(),
                  null,
                  null,
                  null,
                  IdempotencyKey.of("parity-key")));

      var outcome = application.bean(DeadLetterRetryRunner.class).retry(entry);

      assertEquals(
          List.of(new ContractCommand("replayed")),
          application.bean(RecordingCommandBus.class).seen(),
          () -> "the commands the application's bus saw; the replay answered " + outcome);
    }
  }

  /** Two command inboxes: the bus takes one, and without a choice it would run without any. */
  @Test
  public void twoCommandInboxesRefuseStart() {
    try (Application application =
        start(
            Map.of(),
            ContractCommandRegistration.class,
            CommandInboxBean.class,
            SecondCommandInbox.class)) {
      assertRefused(application, "CommandInbox");
    }
  }

  /** Two snapshot policies: the bus takes one, and would otherwise ignore both. */
  @Test
  public void twoSnapshotPoliciesRefuseStart() {
    try (Application application =
        start(
            Map.of(),
            ContractCommandRegistration.class,
            FirstSnapshotPolicy.class,
            SecondSnapshotPolicy.class)) {
      assertRefused(application, "SnapshotPolicy");
    }
  }

  /** Of two crypto engines the integration takes the one the container prefers. */
  @Test
  public void oneOfTwoCryptoEnginesCanBePreferred() {
    try (Application application =
        integration()
            .start(
                integration().database(),
                Map.of("streamrune.gdpr.snapshot-purge", "none"),
                Set.of(
                    ContractCommandRegistration.class,
                    ContractEventTypes.class,
                    CryptoEngineBean.class,
                    PreferredCryptoEngine.class))) {
      assertStarted(application);
    }
  }

  /** Two crypto engines, none preferred, refuse the start. */
  @Test
  public void twoCryptoEnginesRefuseStart() {
    try (Application application =
        integration()
            .start(
                integration().database(),
                Map.of("streamrune.gdpr.snapshot-purge", "none"),
                Set.of(
                    ContractCommandRegistration.class,
                    ContractEventTypes.class,
                    CryptoEngineBean.class,
                    SecondCryptoEngine.class))) {
      assertRefused(application, "CryptoEngine");
    }
  }

  /**
   * A connection pool may refuse a connection with an unchecked exception, and an exception may
   * have no message: the health check reports {@code DOWN} either way.
   */
  @Test
  public void aPoolThatFailsWithAnUncheckedExceptionReadsDown() {
    var failure = new AtomicReference<RuntimeException>();
    try (Application application =
        integration().start(failing(integration().database(), failure), Map.of(), Set.of())) {
      assertStarted(application);
      assertEquals("UP", String.valueOf(application.health().get("status")));
      for (RuntimeException thrown :
          List.of(new IllegalStateException("pool closed"), new IllegalStateException())) {
        failure.set(thrown);
        Map<String, Object> health = application.health();
        assertEquals("DOWN", String.valueOf(health.get("status")), () -> thrown + ": " + health);
        String expected =
            thrown.getMessage() != null ? thrown.getMessage() : thrown.getClass().getName();
        assertTrue(health.toString().contains(expected), () -> thrown + ": " + health);
      }
      failure.set(null);
    }
  }

  /** {@code database}, whose connections fail with {@code failure} while it holds one. */
  private static DataSource failing(
      DataSource database, AtomicReference<RuntimeException> failure) {
    return (DataSource)
        Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              if (method.getName().equals("getConnection") && failure.get() != null) {
                throw failure.get();
              }
              if (method.getName().equals("equals")) {
                return proxy == args[0];
              }
              try {
                return method.invoke(database, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  /** A keepalive interval that rounds to no milliseconds refuses the start; zero writes none. */
  @Test
  public void aKeepAliveIntervalBelowOneMillisecondRefusesStart() {
    try (Application application =
        start(
            Map.of(
                "streamrune.sse.enabled",
                "true",
                StartupSettings.SSE_KEEP_ALIVE_INTERVAL,
                "PT0.0005S"))) {
      assertRefused(application, StartupSettings.SSE_KEEP_ALIVE_INTERVAL + " must be at least 1ms");
    }
    try (Application application =
        start(
            Map.of(
                "streamrune.sse.enabled", "true", StartupSettings.SSE_KEEP_ALIVE_INTERVAL, "0s"))) {
      assertStarted(application);
    }
  }

  /** A lag threshold below one refuses the start, whether or not anything reads the health. */
  @Test
  public void aLagThresholdBelowOneRefusesStart() {
    try (Application application = start(Map.of(StartupSettings.LAG_THRESHOLD, "0"))) {
      assertRefused(application, StartupSettings.LAG_THRESHOLD + " must be at least 1, got: 0");
    }
  }

  /**
   * A key of a projection the application does not have refuses the start with the names it has,
   * those of inline and disabled projections among them.
   */
  @Test
  public void aSettingOfAnUnknownProjectionRefusesStartListingTheKnownNames() {
    Map<String, String> values = Map.of("batch-size", "10", "fetch-size", "10", "start-at", "head");
    values.forEach(
        (setting, value) -> {
          String key = "streamrune.projections.contract_projektion." + setting;
          try (Application application =
              start(
                  Map.of(
                      key,
                      value,
                      "streamrune.projections." + ContractScheduledProjection.NAME + ".enabled",
                      "false"),
                  ContractProjection.class,
                  ContractScheduledProjection.class,
                  ContractInlineProjection.class)) {
            assertRefused(
                application,
                key + " names no @ProjectionConfig projection",
                ContractProjection.NAME,
                ContractScheduledProjection.NAME,
                ContractInlineProjection.NAME);
          }
        });
    try (Application application =
        start(
            Map.of(
                LEASE,
                "false",
                "streamrune.projections." + ContractProjection.NAME + ".batch-size",
                "10",
                "streamrune.projections." + ContractScheduledProjection.NAME + ".enabled",
                "false",
                "streamrune.projections." + ContractScheduledProjection.NAME + ".batch-size",
                "10"),
            ContractProjection.class,
            ContractScheduledProjection.class)) {
      assertStarted(application);
    }
  }

  /** An error strategy reads the same whatever the language of the machine. */
  @Test
  public void anErrorStrategyIsReadUnderATurkishLocale() {
    Locale locale = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    try (Application application =
        start(
            Map.of(
                LEASE,
                "false",
                "streamrune.projections." + ContractProjection.NAME + ".error-strategy",
                "skip"),
            ContractProjection.class)) {
      assertStarted(application);
    } finally {
      Locale.setDefault(locale);
    }
  }

  /**
   * A projection nothing can keep the position of refuses the start instead of never running. An
   * integration that always has an offset store, Quarkus, starts with it.
   */
  @Test
  public void aProjectionWithoutAnOffsetStoreRefusesStart() {
    for (Class<?> projection :
        List.of(ContractProjection.class, ContractScheduledProjection.class)) {
      try (Application application = start(Map.of(), NoOffsetStore.class, projection)) {
        if (application.started()) {
          assertNotNull(application.bean(OffsetStore.class), "the runners' offset store");
        } else {
          assertRefused(application, "OffsetStore");
        }
      }
    }
  }

  /**
   * The integration gives its leases up after the sweepers that work under them have stopped: a
   * sweep under way at shutdown ends with its lease. On PostgreSQL's leadership, a real lease.
   */
  @Test
  public void theLeadershipClosesAfterTheCompensationSweepers() throws InterruptedException {
    SweptSagaStore.reset(false);
    try (Application application =
        integration()
            .start(
                integration().database(),
                SWEEPING_FAST,
                Set.of(FirstSweptSaga.class, SweptSagaStore.class))) {
      assertStarted(application);
      SweptSagaStore.observe(application.bean(SubscriptionLeadership.class));
      long deadline = System.nanoTime() + integration().patience().toNanos();
      while (!SweptSagaStore.sweeping() && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      assertTrue(SweptSagaStore.sweeping(), "the sweeper must run");
      assertFalse(SweptSagaStore.leaseLost(), "the sweeper leads while the application runs");
    }
    assertFalse(SweptSagaStore.leaseLost(), "a sweep lost its lease at shutdown");
  }

  /** A start that fails at the second sweeper leaves the first one stopped. */
  @Test
  public void aStartRefusedAtTheSecondSweeperLeavesNoneRunning() throws InterruptedException {
    SweptSagaStore.reset(true);
    try (Application application =
        start(SWEEPING_FAST, FirstSweptSaga.class, SecondSweptSaga.class, SweptSagaStore.class)) {
      assertRefused(application, SweptSagaStore.REFUSAL);
    }
    Thread.sleep(200);
    long sweeps = SweptSagaStore.sweeps();
    Thread.sleep(400);
    assertEquals(sweeps, SweptSagaStore.sweeps(), "sweeps after the refused start");
  }

  /** The relay of an integration polls as often as one built with the builder's default. */
  @Test
  public void theOutboxPollsAtTheBuildersInterval() {
    try (Application application = start(Map.of())) {
      assertStarted(application);
      assertEquals(
          DefaultRendering.render(OutboxPoller.DEFAULT_POLL_INTERVAL),
          integration().configurationDefaults(application).get("streamrune.outbox.flush-interval"));
    }
  }

  /**
   * With a lease and the in-process locker the start says that commands of several instances are
   * not locked against each other: a {@code WARN} when the application switched the lease on, an
   * {@code INFO} when it is on by default, nothing without the lease.
   */
  @Test
  public void aLeaseBesideTheInProcessLockerIsReported() {
    assertEquals(List.of("WARN"), lockerNotices(Map.of(LEASE, "true")));
    assertEquals(List.of("INFO"), lockerNotices(Map.of()));
    assertEquals(List.of(), lockerNotices(Map.of(LEASE, "false")));
  }

  /** The levels at which a start with a command and a database logs the notice. */
  private List<String> lockerNotices(Map<String, String> properties) {
    try (Application application =
        integration()
            .start(
                integration().database(),
                properties,
                Set.of(ContractCommandRegistration.class, ContractEventTypes.class))) {
      assertStarted(application);
      return application.startupLogLines().stream()
          .filter(line -> line.endsWith(InProcessLockerNotice.TEXT))
          .map(line -> line.substring(0, line.indexOf(' ')))
          .toList();
    }
  }
}
