package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.integration.tck.IntegrationWiringContract.assertRefused;
import static org.streamrune.integration.tck.IntegrationWiringContract.assertStarted;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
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
import org.streamrune.integration.tck.ParityBeans.ApplicationLocker;
import org.streamrune.integration.tck.ParityBeans.DottedProjection;
import org.streamrune.integration.tck.ParityBeans.FirstSnapshotPolicy;
import org.streamrune.integration.tck.ParityBeans.FirstSweptSaga;
import org.streamrune.integration.tck.ParityBeans.HidingCommandBus;
import org.streamrune.integration.tck.ParityBeans.OneSweeperOnly;
import org.streamrune.integration.tck.ParityBeans.PreferredCryptoEngine;
import org.streamrune.integration.tck.ParityBeans.RecordingCommandBus;
import org.streamrune.integration.tck.ParityBeans.SecondCommandInbox;
import org.streamrune.integration.tck.ParityBeans.SecondCryptoEngine;
import org.streamrune.integration.tck.ParityBeans.SecondSnapshotPolicy;
import org.streamrune.integration.tck.ParityBeans.SweptSagaStore;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.test.InMemoryOffsetStore;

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

  /** Creates the contract. A subclass supplies the hooks of its framework. */
  public IntegrationParityContract() {}

  private static final Map<String, String> SWEEPING_FAST =
      Map.of("streamrune.saga.compensation-retry-interval", "20ms");

  /**
   * The wiring contract of the same integration.
   *
   * @return the contract whose {@link IntegrationWiringContract#start} starts the applications
   */
  protected abstract IntegrationWiringContract integration();

  /**
   * The ways the framework writes a projection name with a dot into a key, between {@code
   * streamrune.projections} and the setting, dots included.
   *
   * @param name the projection's name
   * @return the name as it is, {@code .name.}, and the framework's own form for it
   */
  protected List<String> spellingsOfADottedName(String name) {
    return List.of("." + name + ".");
  }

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
      var outcome = replayADeadLetter(application);

      assertEquals(
          List.of(new ContractCommand("replayed")),
          application.bean(RecordingCommandBus.class).seen(),
          () -> "the commands the application's bus saw; the replay answered " + outcome);
    }
  }

  /** Dead-letters a keyed command and replays it, as an operator does. */
  private static DeadLetterRetryRunner.RetryOutcome replayADeadLetter(Application application) {
    var entry = CommandId.of("parity-command");
    application
        .bean(DeadLetterQueue.class)
        .publish(
            new DeadLetterQueue.DeadLetterPublishRequest(
                "{\"id\":\"replayed\"}",
                "ContractCommand",
                entry,
                StreamId.of(
                    AggregateType.of(ContractCommandRegistration.TYPE), AggregateId.of("replayed")),
                IllegalStateException.class.getName(),
                "boom",
                1,
                Instant.now(),
                null,
                null,
                null,
                IdempotencyKey.of("parity-key")));
    return application.bean(DeadLetterRetryRunner.class).retry(entry);
  }

  /**
   * An application's command bus that does not forward {@code supportsIdempotentExecution()} is
   * named with what it has to forward: by the line of a start that replays on the bus it wraps, or
   * by the refusal of a start whose replays need the capability.
   */
  @Test
  public void aCommandBusThatHidesDeduplicationIsNamed() {
    try (Application application =
        integration()
            .start(
                integration().database(),
                Map.of(LEASE, "true"),
                Set.of(
                    ContractCommandRegistration.class,
                    ContractEventTypes.class,
                    DeadLetterQueueBean.class,
                    HidingCommandBus.class))) {
      if (!application.started()) {
        assertRefused(application, HidingCommandBus.class.getName(), "extend ForwardingCommandBus");
        return;
      }
      assertTrue(
          application.startupLogLines().stream()
              .anyMatch(
                  line ->
                      line.startsWith("WARN")
                          && line.contains(HidingCommandBus.class.getName())
                          && line.contains("extend ForwardingCommandBus")),
          () -> "a WARN must name the bus:\n" + String.join("\n", application.startupLogLines()));
      assertEquals(DeadLetterRetryRunner.RetryOutcome.REPLAYED, replayADeadLetter(application));
      assertEquals(List.of(), application.bean(HidingCommandBus.class).seen());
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

  /**
   * A key volume that is not mounted refuses the start of an application that requires its keys.
   *
   * @param keys a temporary directory for the key store
   */
  @Test
  public void aRequiredKeyStoreThatIsNotThereRefusesStart(@TempDir Path keys) {
    for (Path directory : List.of(keys, keys.resolve("away"))) {
      try (Application application = startWithKeys(directory, "true")) {
        assertRefused(application, "streamrune.crypto.filesystem.require-existing-store=true");
      }
    }
  }

  /**
   * The application starts on the key store it requires.
   *
   * @param keys a temporary directory for the key store
   * @throws IOException if the directory cannot be created
   */
  @Test
  public void aRequiredKeyStoreThatIsThereStarts(@TempDir Path keys) throws IOException {
    Files.createDirectory(keys.resolve("00"));
    try (Application application = startWithKeys(keys, "true")) {
      assertStarted(application);
    }
  }

  /**
   * Unless the application requires a key store, it starts a new one.
   *
   * @param keys a temporary directory for the key store
   */
  @Test
  public void aKeyStoreIsNotRequiredByDefault(@TempDir Path keys) {
    try (Application application = startWithKeys(keys.resolve("new"), null)) {
      assertStarted(application);
    }
  }

  private Application startWithKeys(Path keyDirectory, String required) {
    var configuration = new HashMap<String, String>();
    configuration.put("streamrune.gdpr.snapshot-purge", "none");
    configuration.put("streamrune.crypto.filesystem.enabled", "true");
    configuration.put("streamrune.crypto.filesystem.key-directory", keyDirectory.toString());
    if (required != null) {
      configuration.put("streamrune.crypto.filesystem.require-existing-store", required);
    }
    return integration()
        .start(
            integration().database(),
            configuration,
            Set.of(ContractCommandRegistration.class, ContractEventTypes.class));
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

  /**
   * The health check says why a subscription is degraded, here one whose checkpoint cannot be read,
   * and gives no reason for one that is well.
   */
  @Test
  public void aDegradedSubscriptionSaysWhyInTheHealth() {
    try (Application application =
        integration().start(integration().database(), Map.of(), Set.of())) {
      assertStarted(application);
      var contributor = application.bean(SubscriptionHealthContributor.class);
      contributor.register(
          SubscriptionName.of("well"), ParityBeans.running(), new InMemoryOffsetStore(), "well-db");
      contributor.register(
          SubscriptionName.of("unread"),
          ParityBeans.running(),
          ParityBeans.unreadableCheckpoints(),
          "unread-db");

      Map<String, Object> health = application.health();
      Map<String, Object> details = IntegrationWiringContract.details(health);
      assertEquals("UP", String.valueOf(health.get("status")), health::toString);
      assertEquals(
          "DEGRADED", String.valueOf(details.get("subscription.unread.status")), health::toString);
      assertTrue(
          String.valueOf(details.get("subscription.unread.reason"))
              .contains("the checkpoint cannot be read"),
          health::toString);
      assertEquals("UP", String.valueOf(details.get("subscription.well.status")), health::toString);
      assertFalse(details.containsKey("subscription.well.reason"), health::toString);
    }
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

  /**
   * A framework reads a key in more than one spelling, and not every framework in the same ones. In
   * each spelling the key is read or refuses the start: the value here is one that refuses the
   * start when it is read, so a start means that the key was ignored.
   */
  @Test
  public void aSettingOfAProjectionIsReadOrRefusedInEverySpelling() {
    String read = "streamrune.projections." + ContractProjection.NAME + ".batch-size";
    for (String key :
        List.of(
            read,
            "streamrune.projections.contract-projection.batch-size",
            "streamrune.projections.contractProjection.batch-size",
            "streamrune.projections.CONTRACT_PROJECTION.batch-size",
            "streamrune.projections." + ContractProjection.NAME + ".batchSize",
            "streamrune.projections." + ContractProjection.NAME + ".batch_size",
            "streamrune.projections." + ContractProjection.NAME + ".BATCH-SIZE",
            "streamrune.projections[" + ContractProjection.NAME + "].batch-size",
            "StreamRune.Projections." + ContractProjection.NAME + ".batch-size",
            "streamrune.projections.contract_projektion.batchSize",
            "streamrune.projections.contract_projektion.fetch_size",
            "streamrune.projections.contract_projektion.startAt",
            "STREAMRUNE.PROJECTIONS.CONTRACT_PROJEKTION.START-AT")) {
      try (Application application =
          start(Map.of(LEASE, "false", key, "0"), ContractProjection.class)) {
        assertFalse(application.started(), () -> key + " is neither read nor refused");
        String message = application.startupFailureMessage();
        assertTrue(message.contains(key) || message.contains(read), () -> key + ": " + message);
      }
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
   *
   * @throws Exception if the observation or the start fails
   */
  @Test
  public void theLeadershipClosesAfterTheCompensationSweepers() throws Exception {
    SweptSagaStore.reset();
    try (Application application =
        integration()
            .start(
                integration().database(),
                SWEEPING_FAST,
                Set.of(FirstSweptSaga.class, SweptSagaStore.class))) {
      assertStarted(application);
      SweptSagaStore.observe(application.bean(SubscriptionLeadership.class))
          .get(integration().patience().toMillis(), TimeUnit.MILLISECONDS);
    }
    assertTrue(
        SweptSagaStore.ledAtTheEnd()
            .get(integration().patience().toMillis(), TimeUnit.MILLISECONDS),
        "a sweep lost its lease at shutdown");
  }

  /**
   * A start that fails at the second sweeper stops the first one, which runs by then. Without a
   * lease, which a sweeper needs a database for.
   *
   * @throws Exception if a start or a stop fails
   */
  @Test
  public void aStartRefusedAtTheSecondSweeperLeavesNoneRunning() throws Exception {
    SweptSagaStore.reset();
    OneSweeperOnly.reset();
    try (Application application =
        start(
            Map.of(
                "streamrune.subscription.single-active-consumer.enabled", "false",
                "streamrune.saga.compensation-retry-enabled", "false"),
            OneSweeperOnly.One.class,
            OneSweeperOnly.Other.class,
            SweptSagaStore.class)) {
      assertStarted(application);
    }
    OneSweeperOnly.refuseTheSecondSweeper();
    try (Application application =
        start(
            Map.of(
                "streamrune.subscription.single-active-consumer.enabled", "false",
                "streamrune.saga.compensation-retry-interval", "20ms"),
            OneSweeperOnly.One.class,
            OneSweeperOnly.Other.class,
            SweptSagaStore.class)) {
      assertRefused(application, OneSweeperOnly.REFUSAL);
    }
    Thread sweeper =
        SweptSagaStore.sweeper().get(integration().patience().toMillis(), TimeUnit.MILLISECONDS);
    assertTrue(
        sweeper.join(integration().patience()), "the first sweeper runs after the refused start");
  }

  /**
   * The startup line names the locker bean: the default one locks inside one instance, which an
   * operator of several wants to see. It names the application's own also where the integration
   * builds no command bus, because the application builds one with that locker.
   */
  @Test
  public void theStartupLineNamesTheLockerBean() {
    try (Application application = start(Map.of(), ContractCommandRegistration.class)) {
      assertStarted(application);
      assertEquals(List.of("LocalStripedLocker"), lockers(application));
    }
    try (Application application = start(Map.of(), ApplicationLocker.class)) {
      assertStarted(application);
      assertEquals(List.of("OwnLocker"), lockers(application));
    }
  }

  /**
   * Every setting of a projection whose name has a dot is read in the forms the framework has for
   * such a name. A projection that is switched off is not built: a batch size it cannot have does
   * not refuse the start.
   */
  @Test
  public void theSettingsOfAProjectionWithADottedNameAreRead() {
    for (String name : spellingsOfADottedName(DottedProjection.NAME)) {
      String prefix = "streamrune.projections" + name;
      Map<String, String> unusable =
          Map.of(
              "batch-size", "0", "fetch-size", "0", "start-at", "never", "error-strategy", "never");
      unusable.forEach(
          (setting, value) -> {
            String key = prefix + setting;
            try (Application application =
                start(Map.of(LEASE, "false", key, value), DottedProjection.class)) {
              assertFalse(application.started(), () -> key + " is not read");
            }
          });
      try (Application application =
          start(
              Map.of(LEASE, "false", prefix + "enabled", "false", prefix + "batch-size", "0"),
              DottedProjection.class)) {
        assertStarted(application);
      }
    }
  }

  /** What each startup line of the application names as its locker. */
  private static List<String> lockers(Application application) {
    return application.startupLogLines().stream()
        .filter(line -> line.contains("| Projections: "))
        .map(line -> line.replaceAll(".* \\| Locker: (.*) \\| Projections: .*", "$1"))
        .toList();
  }
}
