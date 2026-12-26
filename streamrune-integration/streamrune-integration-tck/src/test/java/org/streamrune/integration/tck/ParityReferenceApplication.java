package org.streamrune.integration.tck;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandNames;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.integration.InProcessLockerNotice;
import org.streamrune.integration.ProjectionErrorStrategySetting;
import org.streamrune.integration.ProjectionNameCheck;
import org.streamrune.integration.StartupSettings;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ParityBeans.RecordingCommandBus;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.DerivedCommandTypes;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * An application that keeps every rule of {@link IntegrationParityContract} with a few lines each.
 * One started with a {@link Rule} in {@code broken} does not keep it, which is how the contract's
 * tests show that each test fails on an application that breaks its rule.
 */
final class ParityReferenceApplication implements Application {

  private static final String LEASE = "streamrune.subscription.single-active-consumer.enabled";

  /** The rules the application keeps unless told to break one. */
  enum Rule {
    REPLAY_ON_THE_APPLICATIONS_BUS,
    ONE_COMMAND_INBOX,
    ONE_SNAPSHOT_POLICY,
    PREFERRED_CRYPTO_ENGINE,
    ONE_CRYPTO_ENGINE,
    UNCHECKED_POOL_FAILURE_READS_DOWN,
    KEEP_ALIVE_INTERVAL,
    LAG_THRESHOLD,
    KNOWN_PROJECTIONS,
    LOCALE_FREE_ERROR_STRATEGY,
    OFFSET_STORE_NEEDED,
    LEASES_GIVEN_UP_LAST,
    REFUSED_START_STOPS_THE_SWEEPERS,
    RELAY_INTERVAL,
    LOCKER_NOTICE
  }

  private final DataSource dataSource;
  private final Map<String, String> properties;
  private final Set<Class<?>> beanClasses;
  private final Set<Rule> broken;
  private final List<Object> beans = new ArrayList<>();
  private final List<SagaCompensationRetrySweeper<?>> sweepers = new ArrayList<>();
  private final ScriptedSubscriptionLeadership leadership =
      ScriptedSubscriptionLeadership.granting();
  private String failure;

  ParityReferenceApplication(
      DataSource dataSource,
      Map<String, String> properties,
      Set<Class<?>> beanClasses,
      Set<Rule> broken) {
    this.dataSource = dataSource;
    this.properties = properties;
    this.beanClasses = beanClasses;
    this.broken = broken;
    try {
      beanClasses.stream()
          .filter(beanClass -> !ContractBeans.injected(beanClass))
          .map(ContractBeans::create)
          .forEach(beans::add);
      beans.add(leadership);
      checkValues();
      checkSeveralBeans();
      checkProjections();
      buildDeadLetterRetry();
      startSweepers();
    } catch (RuntimeException e) {
      failure = String.valueOf(e.getMessage());
      if (keeps(Rule.REFUSED_START_STOPS_THE_SWEEPERS)) {
        sweepers.forEach(SagaCompensationRetrySweeper::close);
      }
    }
  }

  private boolean keeps(Rule rule) {
    return !broken.contains(rule);
  }

  private <T> List<T> beansOf(Class<T> type) {
    return beans.stream().filter(type::isInstance).map(type::cast).toList();
  }

  private void checkValues() {
    String keepAlive = properties.get(StartupSettings.SSE_KEEP_ALIVE_INTERVAL);
    if (keepAlive != null && keeps(Rule.KEEP_ALIVE_INTERVAL)) {
      StartupSettings.requireSseKeepAliveInterval(
          keepAlive.equals("0s") ? Duration.ZERO : Duration.parse(keepAlive));
    }
    if (keeps(Rule.LAG_THRESHOLD)) {
      StartupSettings.requireLagThreshold(
          Long.parseLong(properties.getOrDefault(StartupSettings.LAG_THRESHOLD, "1000")));
    }
  }

  private void checkSeveralBeans() {
    if (beansOf(CommandInbox.class).size() > 1 && keeps(Rule.ONE_COMMAND_INBOX)) {
      throw new IllegalStateException("several CommandInbox beans");
    }
    if (beansOf(SnapshotPolicy.class).size() > 1 && keeps(Rule.ONE_SNAPSHOT_POLICY)) {
      throw new IllegalStateException("several SnapshotPolicy beans");
    }
    if (beansOf(CryptoEngine.class).size() > 1) {
      boolean preferred = beanClasses.stream().anyMatch(ContractBeans::preferred);
      if (preferred ? !keeps(Rule.PREFERRED_CRYPTO_ENGINE) : keeps(Rule.ONE_CRYPTO_ENGINE)) {
        throw new IllegalStateException("several CryptoEngine beans");
      }
    }
  }

  private void checkProjections() {
    List<ProjectionConfig> projections =
        beanClasses.stream()
            .map(beanClass -> beanClass.getAnnotation(ProjectionConfig.class))
            .filter(java.util.Objects::nonNull)
            .toList();
    Map<String, String> named = new TreeMap<>();
    for (String key : properties.keySet()) {
      if (key.startsWith(ProjectionNameCheck.PREFIX)) {
        String name =
            ProjectionNameCheck.nameOf(
                key.substring(ProjectionNameCheck.PREFIX.length()),
                ProjectionNameCheck.CHECKED_SUFFIXES);
        if (name != null) {
          named.put(key, name);
        }
      }
    }
    if (keeps(Rule.KNOWN_PROJECTIONS)) {
      ProjectionNameCheck.require(
          named, projections.stream().map(ProjectionConfig::name).toList(), String::equals);
    }
    for (ProjectionConfig projection : projections) {
      String strategy =
          properties.get(ProjectionNameCheck.PREFIX + projection.name() + ".error-strategy");
      if (keeps(Rule.LOCALE_FREE_ERROR_STRATEGY)) {
        ProjectionErrorStrategySetting.resolve(
            strategy, projection.errorStrategy(), projection.name());
      } else if (strategy != null) {
        ProjectionErrorStrategy.valueOf(strategy.toUpperCase(Locale.getDefault()));
      }
    }
    if (!beanClasses.contains(ContractBeans.NoOffsetStore.class)) {
      beans.add(new InMemoryOffsetStore());
    } else if (!projections.isEmpty() && keeps(Rule.OFFSET_STORE_NEEDED)) {
      throw new IllegalStateException("projections need an OffsetStore bean");
    }
  }

  private void buildDeadLetterRetry() {
    if (!beanClasses.contains(RecordingCommandBus.class)) {
      return;
    }
    var types =
        SimpleEventTypeRegistry.builder()
            .registerEvent(ContractBeans.ContractCommandExecuted.class)
            .registerState("ContractCommandState", ContractBeans.ContractCommandState.class)
            .build();
    var command = new ContractCommandRegistration().get();
    var bus =
        VirtualThreadCommandBus.builder()
            .eventStore(new InMemoryEventStore(types))
            .eventTypeRegistry(types)
            .commandInbox(bean(CommandInbox.class))
            .deadLetterQueue(bean(DeadLetterQueue.class))
            .objectMapper(DeadLetterRetryRunner.createObjectMapper(null))
            .register(
                command.aggregateType(),
                command.commandType(),
                command.idExtractor(),
                command.decider())
            .build();
    var recording = new RecordingCommandBus(bus);
    CommandBus replayBus = keeps(Rule.REPLAY_ON_THE_APPLICATIONS_BUS) ? recording : bus;
    beans.add(recording);
    beans.add(
        DeadLetterRetryRunner.builder()
            .deadLetterQueue(bean(DeadLetterQueue.class))
            .commandBus(replayBus)
            .commandTypeRegistry(
                DerivedCommandTypes.from(List.of(command), CommandNames.builder().build()))
            .objectMapper(DeadLetterRetryRunner.createObjectMapper(null))
            .policy(DeadLetterRetryPolicy.DEFAULT)
            .inboxRetentionMaxAge(Duration.ofDays(7))
            .build());
  }

  private void startSweepers() {
    for (SagaRunner<?> runner : beansOf(SagaRunner.class)) {
      startSweeper(runner);
    }
  }

  private <S extends org.streamrune.core.saga.SagaState> void startSweeper(SagaRunner<S> runner) {
    var sweeper =
        SagaCompensationRetrySweeper.<S>builder()
            .sagaRunner(runner)
            .sagaStore(bean(SagaStore.class))
            .retryInterval(Duration.ofMillis(20))
            .leadership(leadership)
            .build();
    sweepers.add(sweeper);
    sweeper.start();
  }

  Map<String, String> configurationDefaults() {
    return Map.of("streamrune.outbox.flush-interval", keeps(Rule.RELAY_INTERVAL) ? "1s" : "5s");
  }

  @Override
  public boolean started() {
    return failure == null;
  }

  @Override
  public String startupFailureMessage() {
    return failure;
  }

  @Override
  public <T> T bean(Class<T> type) {
    List<T> found = beansOf(type);
    if (found.size() != 1) {
      throw new AssertionError(found.size() + " beans of " + type.getName());
    }
    return found.getFirst();
  }

  @Override
  public HttpResponse http(String method, String path, Map<String, String> headers, String body) {
    throw new UnsupportedOperationException("the parity rules send no request");
  }

  @Override
  public Map<String, Object> health() {
    try {
      dataSource.getConnection();
      return Map.of("status", "UP");
    } catch (java.sql.SQLException e) {
      return Map.of("status", "DOWN", "error", String.valueOf(e.getMessage()));
    } catch (RuntimeException e) {
      if (!keeps(Rule.UNCHECKED_POOL_FAILURE_READS_DOWN)) {
        return Map.of();
      }
      String message = e.getMessage() != null ? e.getMessage() : e.getClass().getName();
      return Map.of("status", "DOWN", "error", message);
    }
  }

  @Override
  public List<String> startupLogLines() {
    String lease = properties.get(LEASE);
    if ("false".equals(lease) || !keeps(Rule.LOCKER_NOTICE)) {
      return List.of();
    }
    return Stream.of(lease == null ? "INFO" : "WARN")
        .map(level -> level + " org.streamrune.reference.Locker: " + InProcessLockerNotice.TEXT)
        .toList();
  }

  @Override
  public void close() {
    if (!started()) {
      return;
    }
    if (!keeps(Rule.LEASES_GIVEN_UP_LAST)) {
      leadership.revoke();
    }
    sweepers.forEach(SagaCompensationRetrySweeper::close);
    leadership.revoke();
  }

  /** Stops what an application that breaks its rule leaves running. */
  void closeLeftSweepers() {
    sweepers.forEach(SagaCompensationRetrySweeper::close);
  }
}
