package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.CommandBus;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.postgres.SagaFenceNodes.Opened;
import org.streamrune.postgres.SagaFenceNodes.State;
import org.streamrune.runtime.ContinuousProjectionRunner;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Each component that takes a lease, closed while its acquire waits in the database, leaves the
 * lease free. The acquire commits after the {@code close()} has returned: it waits for another
 * session's uncommitted row of the same name, which the resign does not see.
 */
@Testcontainers
@Timeout(120)
class LeaseUsersStopIT {

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  private static HikariDataSource pool;

  @BeforeAll
  static void initSchema() {
    pool = new HikariDataSource();
    pool.setJdbcUrl(PG.getJdbcUrl());
    pool.setUsername(PG.getUsername());
    pool.setPassword(PG.getPassword());
    pool.setMaximumPoolSize(10);
    new PostgresEventStoreFactory(pool, SagaFenceNodes.REGISTRY).create();
  }

  @AfterAll
  static void closePool() {
    pool.close();
  }

  @BeforeEach
  void clean() throws Exception {
    try (var conn = pool.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM subscription_leases");
    }
  }

  /** A component that takes a lease, started; its close is the clean stop. */
  enum User {
    DEAD_LETTER_RETRY("dead-letter-retry") {
      @Override
      AutoCloseable start(SubscriptionLeadership leadership, SagaFenceNodes nodes) {
        var bus = mock(CommandBus.class);
        when(bus.supportsIdempotentExecution()).thenReturn(true);
        var runner =
            DeadLetterRetryRunner.builder()
                .deadLetterQueue(new PostgresDeadLetterQueue(pool))
                .commandBus(bus)
                .objectMapper(new ObjectMapper())
                .commandTypeRegistry(SimpleCommandTypeRegistry.builder().build())
                .inboxRetentionMaxAge(Duration.ZERO)
                .leadership(leadership)
                .pollInterval(Duration.ofMillis(5))
                .build();
        runner.start();
        return runner;
      }
    },
    COMPENSATION_RETRY("saga-compensation-retry:state") {
      @Override
      AutoCloseable start(SubscriptionLeadership leadership, SagaFenceNodes nodes) {
        var node = nodes.node("only", pool);
        var sweeper =
            SagaCompensationRetrySweeper.<State>builder()
                .sagaRunner(
                    SagaRunner.<State>builder()
                        .decider(node.saga)
                        .startWhen(event -> event.event() instanceof Opened)
                        .extractSagaId(
                            event -> SagaFenceNodes.sagaOf(((Opened) event.event()).orderId()))
                        .correlateByEventData((_, _) -> Optional.empty())
                        .sagaStore(node.sagaStore)
                        .commandBus(node.realBus)
                        .sagaDeadLetterStore(new PostgresSagaDeadLetterStore(pool))
                        .forwardFence(true)
                        .build())
                .sagaStore(node.sagaStore)
                .leadership(leadership)
                .retryInterval(Duration.ofMillis(5))
                .build();
        sweeper.start();
        return sweeper;
      }
    },
    POLLING_SUBSCRIPTION("the-lease") {
      @Override
      AutoCloseable start(SubscriptionLeadership leadership, SagaFenceNodes nodes) {
        var subscription =
            PollingEventSubscription.builder()
                .subscriptionName(SubscriptionName.of("the-lease"))
                .eventStore(store())
                .offsetStore(new PostgresOffsetStore(pool))
                .listener(_ -> {})
                .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(5)))
                .leadership(leadership)
                .build();
        subscription.start();
        return subscription;
      }
    },
    NOTIFICATION_SUBSCRIPTION("the-lease") {
      @Override
      AutoCloseable start(SubscriptionLeadership leadership, SagaFenceNodes nodes) {
        var subscription =
            PostgresNotificationSubscription.builder(SubscriptionName.of("the-lease"))
                .listenDataSource(PostgresNotificationSubscription.createListenDataSource(pool))
                .eventStore(store())
                .offsetStore(new PostgresOffsetStore(pool))
                .listener(_ -> {})
                .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
                .fetchSize(10)
                .leadership(leadership)
                .build();
        subscription.start();
        return subscription;
      }
    },
    CONTINUOUS_PROJECTION("the-lease") {
      @Override
      AutoCloseable start(SubscriptionLeadership leadership, SagaFenceNodes nodes) {
        var runner =
            ContinuousProjectionRunner.builder()
                .eventStore(store())
                .offsetStore(new PostgresOffsetStore(pool))
                .atomicProcessor(fencing())
                .leadership(leadership)
                .build();
        Thread.ofVirtual()
            .start(
                () ->
                    runner.run(
                        ProjectionName.of("the-lease"),
                        mock(Projection.class),
                        ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT));
        return runner;
      }
    },
    SCHEDULED_PROJECTION("the-lease") {
      @Override
      AutoCloseable start(SubscriptionLeadership leadership, SagaFenceNodes nodes) {
        var runner =
            ScheduledProjectionRunner.builder()
                .eventStore(store())
                .offsetStore(new PostgresOffsetStore(pool))
                .atomicProcessor(fencing())
                .leadership(leadership)
                .register(
                    ProjectionName.of("the-lease"),
                    mock(Projection.class),
                    "* * * * * *",
                    ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        runner.start();
        return runner;
      }
    };

    private final String lease;

    User(String lease) {
      this.lease = lease;
    }

    abstract AutoCloseable start(SubscriptionLeadership leadership, SagaFenceNodes nodes);

    private static PostgresEventStore store() {
      return PostgresEventStore.builder()
          .dataSource(pool)
          .typeRegistry(SagaFenceNodes.REGISTRY)
          .build();
    }

    private static AtomicBatchProcessor fencing() {
      var processor = mock(AtomicBatchProcessor.class);
      when(processor.fencesCheckpoint()).thenReturn(true);
      return processor;
    }
  }

  @ParameterizedTest
  @EnumSource(User.class)
  void aCloseDuringTheAcquireLeavesTheLeaseFree(User user) throws Exception {
    var nodes = new SagaFenceNodes(pool);
    try (var leadership = new LeaseBasedLeadership(pool, Duration.ofHours(1));
        var locker = pool.getConnection()) {
      locker.setAutoCommit(false);
      try (var ps =
          locker.prepareStatement("INSERT INTO subscription_leases VALUES (?, 'x', 1, now())")) {
        ps.setString(1, user.lease);
        ps.executeUpdate();
      }
      var started = user.start(leadership, nodes);
      await()
          .atMost(Duration.ofSeconds(30))
          .until(
              () ->
                  count(
                          "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                              + " AND query LIKE 'INSERT INTO subscription_leases%'")
                      == 1);
      long begin = System.nanoTime();
      started.close();
      assertThat(Duration.ofNanos(System.nanoTime() - begin))
          .as("the stop does not wait for the acquire")
          .isLessThan(Duration.ofSeconds(15));
      locker.rollback();

      await()
          .atMost(Duration.ofSeconds(30))
          .until(() -> count("SELECT count(*) FROM subscription_leases") == 1);
      await()
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(
              () ->
                  assertThat(
                          count(
                              "SELECT count(*) FROM subscription_leases"
                                  + " WHERE lease_until > clock_timestamp()"))
                      .as("live leases after the stop")
                      .isZero());
    } finally {
      nodes.closeAll();
    }
  }

  private static int count(String query) throws Exception {
    try (var conn = pool.getConnection();
        var stmt = conn.createStatement();
        var rs = stmt.executeQuery(query)) {
      rs.next();
      return rs.getInt(1);
    }
  }
}
