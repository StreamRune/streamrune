package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.throwable;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.AwaitedStart;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.runtime.SubscriptionLease;
import org.streamrune.runtime.SubscriptionStartRefusedException;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.ScriptedSubscriptionLeadership;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Where the notification and the hybrid subscription start, on the checkpoint table of PostgreSQL:
 * at the head or at the first event, with several instances at once, after a reset by a release
 * that knows no recorded start, and refused for a saga that states no position.
 */
@Testcontainers
class PostgresSubscriptionStartTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_start_test");

  record Happened(int number) implements DomainEvent {}

  private static final SubscriptionName NAME = SubscriptionName.of("order-mails");
  private static final ProjectionName KEY = ProjectionName.of("order-mails");

  /** Long before this process started. */
  private static final Instant BEFORE = Instant.now().minus(Duration.ofDays(30));

  private static final Duration PATIENCE = Duration.ofSeconds(20);
  private static final SubscriptionConfig FAST =
      new SubscriptionConfig(true, Duration.ofMillis(50), Duration.ZERO);

  private static HikariDataSource pool;

  private final EventStore events =
      PostgresEventStore.builder()
          .dataSource(pool)
          .typeRegistry(SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build())
          .build();
  private final OffsetStore offsets = new PostgresOffsetStore(pool);
  private final List<Long> delivered = new CopyOnWriteArrayList<>();
  private final List<AutoCloseable> opened = new CopyOnWriteArrayList<>();

  @BeforeAll
  static void migrate() {
    var config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(10);
    pool = new HikariDataSource(config);
    org.flywaydb.core.Flyway.configure()
        .dataSource(pool)
        .locations(PostgresEventStoreFactory.EVENT_STORE_MIGRATION_LOCATION)
        .table(PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE)
        .load()
        .migrate();
  }

  @AfterAll
  static void closePool() {
    pool.close();
  }

  @BeforeEach
  void emptyTheTables() throws SQLException {
    execute("DELETE FROM event_stream");
    execute("DELETE FROM subscription_checkpoint");
  }

  @AfterEach
  void closeEverything() throws Exception {
    for (AutoCloseable subscription : opened) {
      subscription.close();
    }
  }

  @Test
  void notification_atTheHead_deliversOnlyLaterEvents() {
    append(3);
    long head = head();
    var subscription = notification(offsets, this::receive, b -> b.startAt(StartPosition.HEAD));

    subscription.start();
    assertThat(subscription.awaitBegun(PATIENCE).offset()).contains(GlobalOffset.of(head));
    append(2);

    await().atMost(PATIENCE).until(() -> delivered.size() == 2);
    assertThat(delivered).containsExactly(head + 1, head + 2);
  }

  @Test
  void notification_withoutAPosition_beginsAtTheFirstEvent_andRecordsIt() {
    append(2);
    var subscription = notification(offsets, this::receive, b -> b);

    subscription.start();

    assertThat(subscription.awaitBegun(PATIENCE).offset()).contains(GlobalOffset.initial());
    await().atMost(PATIENCE).until(() -> delivered.size() == 2);
  }

  @Test
  void notification_aHeadThatCannotBeStoredYet_isTriedAgain_andNothingIsDelivered() {
    append(3);
    var outage = FaultSchedule.none().failAt("beginAt", 1).failAt("beginAt", 2);
    var subscription =
        notification(
            new FaultInjectingOffsetStore(offsets, outage),
            this::receive,
            b -> b.startAt(StartPosition.HEAD));

    subscription.start();

    assertThat(subscription.awaitBegun(PATIENCE).offset()).contains(GlobalOffset.of(head()));
    append(1);
    await().atMost(PATIENCE).until(() -> !delivered.isEmpty());
    assertThat(delivered).containsExactly(head());
    assertThat(outage.calls("beginAt")).isEqualTo(3);
  }

  @Test
  void notification_ofASagaWithoutAPosition_onAStoreWithHistory_stops() {
    append(3, BEFORE);
    var subscription = notification(offsets, null, b -> b.sagaRunner(sagaRunner()));

    subscription.start();

    await().atMost(PATIENCE).until(() -> !subscription.isRunning());
    assertThat(subscription.startRefusal())
        .get(throwable(SubscriptionStartRefusedException.class))
        .hasMessageContaining("startAt(StartPosition.HEAD)")
        .hasMessageContaining("startAt(StartPosition.BEGINNING)");
    assertThat(subscription.awaitBegun(PATIENCE).status()).isEqualTo(AwaitedStart.Status.ENDED);
    assertThat(delivered).isEmpty();
    assertThat(offsets.startOffset(KEY)).isEmpty();
  }

  @Test
  void notification_thatCannotRecordTheHead_stops() {
    append(1);
    var only100 =
        new OffsetStore() {
          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            return offsets.getLastOffset(name);
          }

          @Override
          public void saveOffset(ProjectionName name, GlobalOffset offset) {
            offsets.saveOffset(name, offset);
          }
        };
    var subscription = notification(only100, this::receive, b -> b.startAt(StartPosition.HEAD));

    subscription.start();

    await().atMost(PATIENCE).until(() -> !subscription.isRunning());
    assertThat(subscription.startRefusal())
        .get(throwable(SubscriptionStartRefusedException.class))
        .hasMessageContaining("cannot record a start");
  }

  @Test
  void notification_whoseLeaseLeavesDuringTheDecision_readsNothing() {
    append(2);
    var leadership = ScriptedSubscriptionLeadership.granting();
    var reads = FaultSchedule.none();
    var losing =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public boolean beginAt(ProjectionName name, GlobalOffset start) {
            leadership.revoke();
            return super.beginAt(name, start);
          }
        };
    var subscription =
        notification(
            losing,
            this::receive,
            b -> b.leadership(leadership).eventStore(new FaultInjectingEventStore(events, reads)));

    subscription.start();

    assertThat(subscription.awaitBegun(PATIENCE).offset()).contains(GlobalOffset.initial());
    subscription.close();
    assertThat(reads.calls("readGlobalStream")).isZero();
  }

  @Test
  void hybrid_atTheHead_deliversOnlyLaterEvents() {
    append(3);
    long head = head();
    var subscription = hybrid(b -> b.listener(this::receive).startAt(StartPosition.HEAD));

    subscription.start();
    assertThat(subscription.awaitBegun(PATIENCE).offset()).contains(GlobalOffset.of(head));
    append(2);

    await().atMost(PATIENCE).until(() -> delivered.size() == 2);
    assertThat(delivered).containsExactly(head + 1, head + 2);
    assertThat(subscription.startRefusal()).isEmpty();
  }

  @Test
  void hybrid_ofASagaWithoutAPosition_onAStoreWithHistory_stops_andItsHealthIsDown() {
    append(3, BEFORE);
    var health = new SubscriptionHealthContributor(events, offsets);
    var subscription = hybrid(b -> b.sagaRunner(sagaRunner()).healthContributor(health));

    subscription.start();

    await()
        .atMost(PATIENCE)
        .until(() -> subscription.state() == SubscriptionLifecycleState.STOPPED);
    assertThat(subscription.startRefusal())
        .get(throwable(SubscriptionStartRefusedException.class))
        .hasMessageContaining("Saga subscription 'order-mails'");
    assertThat(health.overallStatus()).isEqualTo(SubscriptionHealth.Status.DOWN);
    assertThat(delivered).isEmpty();
  }

  @Test
  void aRunnerWiredAsAListener_isASagaToo() {
    append(1, BEFORE);
    SagaRunner<?> runner = mock(SagaRunner.class);
    when(runner.asEventListener()).thenCallRealMethod();
    var hybrid = hybrid(b -> b.listener(runner.asEventListener()));
    var notification = notification(offsets, runner.asEventListener(), b -> b);

    hybrid.start();
    notification.start();

    await().atMost(PATIENCE).until(() -> hybrid.startRefusal().isPresent());
    await().atMost(PATIENCE).until(() -> notification.startRefusal().isPresent());
  }

  @Test
  void hybrid_ofASagaWithoutAPosition_onEventsOfThisProcess_deliversThem() {
    append(3);
    var subscription = hybrid(b -> b.sagaRunner(sagaRunner()));

    subscription.start();

    await().atMost(PATIENCE).until(() -> delivered.size() == 3);
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.initial());
  }

  @Test
  void hybrid_ofASagaAtTheFirstEvent_deliversTheHistory() {
    append(3, BEFORE);
    var subscription = hybrid(b -> b.sagaRunner(sagaRunner()).startAt(StartPosition.BEGINNING));

    subscription.start();

    await().atMost(PATIENCE).until(() -> delivered.size() == 3);
  }

  @Test
  void instancesThatStartTogether_whileOthersAppend_beginAtOneHead_andDeliverEveryLaterEvent() {
    append(5);
    var together = new CyclicBarrier(4);
    var meeting =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public boolean beginAt(ProjectionName name, GlobalOffset start) {
            try {
              together.await(20, TimeUnit.SECONDS);
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
            append(1);
            return super.beginAt(name, start);
          }
        };
    var standby = new ScriptedSubscriptionLeadership();
    for (int i = 0; i < 4; i++) {
      hybrid(
              b ->
                  b.offsetStore(meeting)
                      .listener(this::receive)
                      .leadership(standby)
                      .startAt(StartPosition.HEAD))
          .start();
    }
    await().atMost(PATIENCE).until(() -> offsets.startOffset(KEY).isPresent());
    await().atMost(PATIENCE).until(() -> head() == firstOffset() + 8);
    long begun = offsets.startOffset(KEY).orElseThrow().value();

    // One of the standbys takes the lease.
    var next = hybrid(b -> b.listener(this::receive).startAt(StartPosition.HEAD));
    next.start();

    await().atMost(PATIENCE).until(() -> delivered.contains(head()));
    assertThat(delivered.getFirst()).isEqualTo(begun + 1);
    assertThat(delivered).hasSize((int) (head() - begun));
  }

  @Test
  void aResetByARelease_thatKnowsNoRecordedStart_replaysFromTheFirstEvent() throws SQLException {
    append(3);
    long first = firstOffset();
    var before = hybrid(b -> b.listener(this::receive).startAt(StartPosition.HEAD));
    before.start();
    assertThat(before.awaitBegun(PATIENCE).offset()).contains(GlobalOffset.of(head()));
    append(1);
    await().atMost(PATIENCE).until(() -> offsets.getLastOffset(KEY).value() == head());
    before.close();
    delivered.clear();
    // The reset of 1.0.0.
    execute("UPDATE subscription_checkpoint SET last_offset = 0, updated_at = NOW()");

    var after = hybrid(b -> b.listener(this::receive).startAt(StartPosition.HEAD));
    after.start();

    await().atMost(PATIENCE).until(() -> delivered.size() == 4);
    assertThat(delivered.getFirst()).isEqualTo(first);
    assertThat(offsets.startOffset(KEY)).contains(GlobalOffset.of(first + 2));
  }

  private SagaRunner<?> sagaRunner() {
    SagaRunner<?> runner = mock(SagaRunner.class);
    when(runner.asEventListener()).thenReturn(this::receive);
    when(runner.lease()).thenReturn(SubscriptionLease.ungated());
    return runner;
  }

  private PostgresNotificationSubscription notification(
      OffsetStore offsetStore,
      EventListener listener,
      UnaryOperator<PostgresNotificationSubscription.Builder> settings) {
    var subscription =
        settings
            .apply(
                PostgresNotificationSubscription.builder(NAME)
                    .listenDataSource(PostgresNotificationSubscription.createListenDataSource(pool))
                    .eventStore(events)
                    .offsetStore(offsetStore)
                    .listener(listener)
                    .config(FAST)
                    .fetchSize(10))
            .build();
    opened.add(subscription);
    return subscription;
  }

  private HybridEventSubscription hybrid(UnaryOperator<HybridEventSubscription.Builder> settings) {
    var subscription =
        settings
            .apply(
                HybridEventSubscription.builder()
                    .subscriptionName(NAME)
                    .dataSource(pool)
                    .eventStore(events)
                    .offsetStore(offsets)
                    .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50))))
            .build();
    opened.add(subscription);
    return subscription;
  }

  private void receive(List<EventEnvelope> page) {
    page.forEach(event -> delivered.add(event.globalOffset().value()));
  }

  private long head() {
    return events.lastGlobalOffset().value();
  }

  private long firstOffset() {
    return events.readGlobalStream(GlobalOffset.initial(), 1).getFirst().globalOffset().value();
  }

  private void append(int count) {
    append(count, Instant.now());
  }

  private void append(int count, Instant recordedAt) {
    for (int i = 0; i < count; i++) {
      StreamId stream =
          StreamId.of(
              AggregateType.of("order"), AggregateId.of(IdGenerator.generateEventId().value()));
      events.append(
          stream,
          List.of(
              new EventEnvelope(
                  GlobalOffset.of(1),
                  stream,
                  new Version(1),
                  new EventType("Happened"),
                  new Happened(i),
                  new EventMetadata(
                      IdGenerator.generateEventId(),
                      IdGenerator.generateCommandId(),
                      null,
                      IdGenerator.generateCorrelationId(),
                      null,
                      null,
                      recordedAt))),
          Version.initial());
    }
  }

  private static void execute(String sql) throws SQLException {
    try (var connection = pool.getConnection();
        var statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }
}
