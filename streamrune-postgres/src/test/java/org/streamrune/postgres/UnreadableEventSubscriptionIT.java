package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An event that no replica can read, and the subscriptions an application builds for a saga and a
 * process manager, wired as the saga guide wires them: {@code PollingEventSubscription} with {@code
 * sagaRunner(runner)}, or with a listener and the application's leadership, and the default read
 * bound. Two replicas over one PostgreSQL database; the event is of a type the replicas' registry
 * does not know, stored by a writer whose registry knows it.
 *
 * <p>The subscriptions stop at the page that holds the event and retry its read, the leader keeps
 * the saga type's deadlines, and the health of the replica that leads reads {@code DEGRADED} with
 * the failed reads as errors. Once the replicas can read the event, the subscriptions go on from
 * their checkpoints by themselves and their health reads {@code UP} again.
 */
@Testcontainers
@Timeout(value = 300, unit = TimeUnit.SECONDS)
class UnreadableEventSubscriptionIT {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("unreadable_event");

  record Started(String id) implements DomainEvent {}

  /** The type only the writer registers, until the replicas learn it. */
  record Refunded(String id) implements DomainEvent {}

  record Flow(SagaStatus status, String id) implements SagaState {}

  private static final AggregateType SOURCE = AggregateType.of("order");
  private static final SubscriptionName SAGA_SUB = SubscriptionName.of("order-fulfillment-saga");
  private static final SubscriptionName PM_SUB = SubscriptionName.of("payment-process-manager");

  private static final EventTypeRegistry WITHOUT_REFUNDED =
      SimpleEventTypeRegistry.builder().registerEvent(Started.class).build();
  private static final EventTypeRegistry WITH_REFUNDED =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Started.class)
          .registerEvent(Refunded.class)
          .build();

  /** The registry of the replicas: a deployment that registers the type switches it. */
  private final SwitchableRegistry replicaTypes = new SwitchableRegistry(WITHOUT_REFUNDED);

  private PGSimpleDataSource direct;
  private final List<AutoCloseable> toClose = new ArrayList<>();
  private PostgresEventStore writer;
  private int streams;

  @BeforeEach
  void schema() throws Exception {
    direct = new PGSimpleDataSource();
    direct.setUrl(PG.getJdbcUrl());
    direct.setUser(PG.getUsername());
    direct.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(direct, WITH_REFUNDED).create().close();
    try (Connection c = direct.getConnection();
        Statement st = c.createStatement()) {
      st.execute(
          "TRUNCATE saga_dead_letters, saga_state, command_inbox, event_stream,"
              + " subscription_checkpoint, subscription_leases");
    }
    writer = PostgresEventStore.builder().dataSource(direct).typeRegistry(WITH_REFUNDED).build();
    toClose.add(writer);
    streams = 0;
  }

  @AfterEach
  void close() {
    for (int i = toClose.size() - 1; i >= 0; i--) {
      try {
        toClose.get(i).close();
      } catch (Exception _) {
        // each resource is closed whatever the one before it did
      }
    }
    toClose.clear();
  }

  @Test
  void theLeaderReportsTheReadItCannotMake_keepsTheDeadlines_andGoesOnOnceTheEventCanBeRead()
      throws Exception {
    Replica a = new Replica();
    Replica b = new Replica();
    a.start();
    b.start();
    long first = append(new Started("s1"));
    await().atMost(20, TimeUnit.SECONDS).until(() -> checkpoint(SAGA_SUB) == first);
    await().atMost(20, TimeUnit.SECONDS).until(() -> checkpoint(PM_SUB) == first);

    // One transaction: the readable start event is in the page of the unreadable one.
    append(new Started("s2"), new Refunded("r"));
    long last = 0;
    for (int i = 3; i <= 8; i++) {
      last = append(new Started("s" + i));
    }
    long head = last;

    await()
        .atMost(20, TimeUnit.SECONDS)
        .until(() -> leaderOf(a, b, SAGA_SUB).isPresent() && leaderOf(a, b, PM_SUB).isPresent());
    for (SubscriptionName name : List.of(SAGA_SUB, PM_SUB)) {
      await()
          .atMost(20, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                SubscriptionHealth leading = leaderOf(a, b, name).orElseThrow().healthOf(name);
                assertThat(leading.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
                assertThat(leading.errorCount()).isPositive();
                assertThat(leading.state()).isEqualTo(SubscriptionLifecycleState.RUNNING);
                assertThat(leading.lag()).isEqualTo(head - first);
              });
    }
    Replica sagaLeader = leaderOf(a, b, SAGA_SUB).orElseThrow();
    assertThat(SubscriptionHealthContributor.overallStatus(sagaLeader.health.health()))
        .isEqualTo(SubscriptionHealth.Status.DEGRADED);
    assertThat(checkpoint(SAGA_SUB)).isEqualTo(first);
    assertThat(checkpoint(PM_SUB)).isEqualTo(first);
    assertThat(sagaStatus("s2")).isNull();
    // The leader still claims the deadline of the saga that started before the event.
    await()
        .atMost(20, TimeUnit.SECONDS)
        .until(() -> List.of("FAILED", "COMPENSATED").contains(String.valueOf(sagaStatus("s1"))));

    replicaTypes.switchTo(WITH_REFUNDED);

    await().atMost(90, TimeUnit.SECONDS).until(() -> checkpoint(SAGA_SUB) == head);
    await().atMost(90, TimeUnit.SECONDS).until(() -> checkpoint(PM_SUB) == head);
    assertThat(sagaStatus("s2")).isNotNull();
    assertThat(sagaStatus("s8")).isNotNull();
    for (Replica r : List.of(a, b)) {
      await()
          .atMost(20, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                for (SubscriptionName name : List.of(SAGA_SUB, PM_SUB)) {
                  SubscriptionHealth h = r.healthOf(name);
                  assertThat(h.errorCount()).isZero();
                  assertThat(h.status()).isEqualTo(SubscriptionHealth.Status.UP);
                }
              });
    }
    List<Long> processManagerSaw = new ArrayList<>(a.deliveredToProcessManager);
    processManagerSaw.addAll(b.deliveredToProcessManager);
    assertThat(processManagerSaw).containsAll(List.of(first, first + 1, first + 2, head));
  }

  /**
   * The operator's skip of an event that cannot be made readable: with a fetch size of 1 the
   * subscription stands right before the event, and moving its checkpoint to that offset passes the
   * event and nothing else. Hand-driven polls on an ungated subscription.
   */
  @Test
  void withAFetchSizeOfOne_movingTheCheckpointToTheUnreadableEventSkipsThatEventOnly() {
    HikariDataSource pool = pool();
    PostgresEventStore events =
        PostgresEventStore.builder().dataSource(pool).typeRegistry(WITHOUT_REFUNDED).build();
    toClose.add(events);
    PostgresOffsetStore offsets = new PostgresOffsetStore(pool);
    List<Long> delivered = new CopyOnWriteArrayList<>();
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(PM_SUB)
            .eventStore(events)
            .offsetStore(offsets)
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
            .fetchSize(1)
            .listener(page -> page.forEach(e -> delivered.add(e.globalOffset().value())))
            .build();
    toClose.add(subscription);

    long first = append(new Started("s1"));
    long second = append(new Started("s2"));
    long unreadable = append(new Refunded("r"));
    long after = append(new Started("s3"));
    pollExpectingAFailedRead(subscription);

    assertThat(delivered).containsExactly(first, second);
    assertThat(checkpoint(PM_SUB)).isEqualTo(unreadable - 1);
    assertThat(subscription.consecutiveReadFailures()).isEqualTo(1);

    offsets.saveOffset(ProjectionName.of(PM_SUB.value()), GlobalOffset.of(unreadable));
    subscription.triggerImmediatePoll();

    assertThat(delivered).containsExactly(first, second, after);
    assertThat(subscription.consecutiveReadFailures()).isZero();
  }

  private static void pollExpectingAFailedRead(PollingEventSubscription subscription) {
    try {
      subscription.triggerImmediatePoll();
      throw new AssertionError("the read of the unreadable event did not fail");
    } catch (RuntimeException _) {
      // the read of the page that holds the event fails; the pages before it are delivered
    }
  }

  /** One replica: its pool, its stores, a leased saga subscription and a leased process manager. */
  private final class Replica {
    final HikariDataSource pool;
    final PostgresEventStore events;
    final PostgresOffsetStore offsets;
    final LeaseBasedLeadership leadership;
    final SagaRunner<Flow> runner;
    final SagaTimeoutRunner<Flow> timeouts;
    final PollingEventSubscription sagaSubscription;
    final PollingEventSubscription processManager;
    final SubscriptionHealthContributor health;
    final List<Long> deliveredToProcessManager = new CopyOnWriteArrayList<>();

    Replica() {
      pool = pool();
      PostgresCommandInbox inbox = new PostgresCommandInbox(pool);
      events =
          PostgresEventStore.builder()
              .dataSource(pool)
              .typeRegistry(replicaTypes)
              .commandInbox(inbox)
              .build();
      toClose.add(events);
      offsets = new PostgresOffsetStore(pool);
      leadership = new LeaseBasedLeadership(pool, Duration.ofSeconds(2));
      toClose.add(leadership);
      health = new SubscriptionHealthContributor(events, offsets);
      VirtualThreadCommandBus bus =
          VirtualThreadCommandBus.builder()
              .eventStore(events)
              .eventTypeRegistry(replicaTypes)
              .commandInbox(inbox)
              .build();
      toClose.add(bus);
      PostgresSagaStore sagaStore =
          new PostgresSagaStore(pool, new ObjectMapper().registerModule(new JavaTimeModule()));
      runner =
          SagaRunner.<Flow>builder()
              .orchestrator(saga())
              .sagaStore(sagaStore)
              .commandBus(bus)
              .sagaDeadLetterStore(new PostgresSagaDeadLetterStore(pool))
              .leadership(leadership)
              .build();
      sagaSubscription =
          PollingEventSubscription.builder()
              .subscriptionName(SAGA_SUB)
              .eventStore(events)
              .offsetStore(offsets)
              .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
              .sagaRunner(runner)
              .startAt(StartPosition.BEGINNING)
              .healthContributor(health)
              .build();
      processManager =
          PollingEventSubscription.builder()
              .subscriptionName(PM_SUB)
              .eventStore(events)
              .offsetStore(offsets)
              .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
              .listener(
                  page ->
                      page.forEach(e -> deliveredToProcessManager.add(e.globalOffset().value())))
              .leadership(leadership)
              .healthContributor(health)
              .build();
      toClose.add(sagaSubscription);
      toClose.add(processManager);
      timeouts =
          SagaTimeoutRunner.<Flow>builder()
              .decider(decider(Duration.ofSeconds(2)))
              .sagaStore(sagaStore)
              .commandBus(bus)
              .pollInterval(Duration.ofMillis(200))
              .sagaRunner(runner)
              .build();
      toClose.add(timeouts);
    }

    void start() {
      sagaSubscription.start();
      processManager.start();
      timeouts.start();
    }

    SubscriptionHealth healthOf(SubscriptionName name) {
      return health.health().stream().filter(h -> h.name().equals(name)).findFirst().orElseThrow();
    }
  }

  /** The replica whose subscription {@code name} leads, if one does. */
  private static Optional<Replica> leaderOf(Replica a, Replica b, SubscriptionName name) {
    for (Replica r : List.of(a, b)) {
      if (r.healthOf(name).role() == LeaseRole.LEADING) {
        return Optional.of(r);
      }
    }
    return Optional.empty();
  }

  private HikariDataSource pool() {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(10);
    HikariDataSource pool = new HikariDataSource(config);
    toClose.add(pool);
    return pool;
  }

  private static SagaOrchestrator<Flow> saga() {
    return new SagaOrchestrator<>() {
      @Override
      public SagaType sagaType() {
        return SagaType.of("flow");
      }

      @Override
      public Class<Flow> stateType() {
        return Flow.class;
      }

      @Override
      public Flow initialState(SagaId sagaId) {
        return new Flow(SagaStatus.STARTED, sagaId.value());
      }

      @Override
      public boolean isStartEvent(EventEnvelope event) {
        return event.event() instanceof Started;
      }

      @Override
      public SagaId extractSagaId(EventEnvelope event) {
        return SagaId.of(((Started) event.event()).id());
      }

      @Override
      public Flow evolve(Flow state, EventEnvelope event) {
        return new Flow(SagaStatus.RUNNING, state.id());
      }

      @Override
      public List<SagaCommand> handle(Flow state, EventEnvelope event) {
        return List.of();
      }

      @Override
      public List<SagaCommand> compensate(Flow state, Throwable failure, SagaCommand failed) {
        return List.of();
      }
    };
  }

  private static SagaDecider<Flow> decider(Duration deadline) {
    SagaOrchestrator<Flow> saga = saga();
    return new SagaDecider<>() {
      @Override
      public SagaType sagaType() {
        return SagaType.of("flow");
      }

      @Override
      public Class<Flow> stateType() {
        return Flow.class;
      }

      @Override
      public Flow initialState(SagaId sagaId) {
        return saga.initialState(sagaId);
      }

      @Override
      public Flow evolve(Flow state, EventEnvelope event) {
        return saga.evolve(state, event);
      }

      @Override
      public List<SagaCommand> handle(Flow state, EventEnvelope event) {
        return saga.handle(state, event);
      }

      @Override
      public Optional<Duration> timeout() {
        return Optional.of(deadline);
      }
    };
  }

  /** Stores the events on one new stream, in one transaction; returns the last offset. */
  private long append(DomainEvent... events) {
    StreamId stream = StreamId.of(SOURCE, AggregateId.of("src-" + (++streams)));
    List<EventEnvelope> envelopes = new ArrayList<>();
    for (DomainEvent event : events) {
      envelopes.add(
          new EventEnvelope(
              GlobalOffset.initial(),
              stream,
              Version.initial(),
              WITH_REFUNDED.eventTypeOf(event.getClass()),
              event,
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  CorrelationId.of(IdGenerator.generateCommandId().value()),
                  null,
                  null,
                  Instant.now(),
                  Map.of())));
    }
    return writer.append(stream, envelopes, Version.initial()).globalOffsets().getLast().value();
  }

  private long checkpoint(SubscriptionName name) {
    return new PostgresOffsetStore(direct).getLastOffset(ProjectionName.of(name.value())).value();
  }

  private String sagaStatus(String sagaId) throws Exception {
    try (Connection c = direct.getConnection();
        Statement st = c.createStatement();
        ResultSet rs =
            st.executeQuery("SELECT status FROM saga_state WHERE saga_id = '" + sagaId + "'")) {
      return rs.next() ? rs.getString(1) : null;
    }
  }

  /** A registry that delegates to the one a deployment switches to. */
  private static final class SwitchableRegistry implements EventTypeRegistry {
    private volatile EventTypeRegistry current;

    SwitchableRegistry(EventTypeRegistry initial) {
      this.current = initial;
    }

    void switchTo(EventTypeRegistry next) {
      this.current = next;
    }

    @Override
    public Class<?> resolveEventType(EventType eventType) {
      return current.resolveEventType(eventType);
    }

    @Override
    public Class<?> resolveStateType(String stateType) {
      return current.resolveStateType(stateType);
    }

    @Override
    public EventType eventTypeOf(Class<?> eventClass) {
      return current.eventTypeOf(eventClass);
    }

    @Override
    public String stateTypeOf(Class<?> stateClass) {
      return current.stateTypeOf(stateClass);
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return current.registeredTypes();
    }
  }
}
