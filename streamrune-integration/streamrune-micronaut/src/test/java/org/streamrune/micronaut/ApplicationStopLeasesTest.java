package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Primary;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.ShutdownEvent;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.postgres.PostgresReadModelStore;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * What a context that closes leaves behind when the connection pools are beans of its own: no lease
 * another instance has to wait for, no failed resign, and no half-done work. The pools come in the
 * two shapes an application has them in. {@code factory} is the one of Micronaut's JDBC modules:
 * the {@code @Factory} closes its pools in its own {@code @PreDestroy}, and as no bean declares
 * that it needs the factory, Micronaut may destroy it first. {@code bean} is a
 * {@code @Bean(preDestroy = "close")} method.
 */
@Testcontainers
class ApplicationStopLeasesTest {

  private static final String SPEC = "ApplicationStopLeasesTest";
  private static final String OWN_SUBSCRIPTION = "own-subscription";

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_stop_leases");

  sealed interface Order extends Command {
    record Place(String id) implements Order {}
  }

  record OrderState() implements AggregateState {}

  sealed interface OrderEvent extends DomainEvent {
    record Placed(String id) implements OrderEvent {}
  }

  private static final AtomicInteger DATABASES = new AtomicInteger();
  private static volatile String database;

  /** Lets a test hold a command and a projection batch in flight. */
  static volatile CountDownLatch deciding;

  static volatile CountDownLatch projecting;
  static volatile long workMillis;

  /** How many warnings the start logged: they are not the stop's. */
  private int beforeTheStop;

  static final class OrderDecider implements Decider<Order, OrderState, OrderEvent> {
    @Override
    public OrderState initialState() {
      return new OrderState();
    }

    @Override
    public List<OrderEvent> decide(Order command, OrderState state) {
      deciding.countDown();
      work();
      return List.of(new OrderEvent.Placed(((Order.Place) command).id()));
    }

    @Override
    public OrderState evolve(OrderState state, OrderEvent event) {
      return state;
    }
  }

  /** Takes its time without heeding an interrupt, as a slow statement would. */
  static void work() {
    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(workMillis);
    while (System.nanoTime() < end) {
      Thread.onSpinWait();
    }
  }

  private static HikariDataSource pool(String name) {
    var config = new HikariConfig();
    config.setPoolName(name);
    config.setJdbcUrl(url());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(10);
    return new HikariDataSource(config);
  }

  /**
   * Named to come before the framework's beans, as {@code io.micronaut...DatasourceFactory} does.
   */
  @Factory
  @Requires(property = "spec.name", value = SPEC)
  @Requires(property = "spec.pools", value = "factory")
  static class APoolFactory {
    private final List<HikariDataSource> pools = new ArrayList<>();

    @Singleton
    @Primary
    DataSource main() {
      return opened("main");
    }

    @Singleton
    @Named("reports")
    DataSource reports() {
      return opened("reports");
    }

    private HikariDataSource opened(String name) {
      HikariDataSource pool = pool(name);
      pools.add(pool);
      return pool;
    }

    @PreDestroy
    void close() {
      pools.forEach(HikariDataSource::close);
    }
  }

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  @Requires(property = "spec.pools", value = "bean")
  static class APoolBeans {
    @Singleton
    @Primary
    @Bean(preDestroy = "close", typed = DataSource.class)
    HikariDataSource main() {
      return pool("main");
    }

    @Singleton
    @Named("reports")
    @Bean(preDestroy = "close", typed = DataSource.class)
    HikariDataSource reports() {
      return pool("reports");
    }
  }

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class Orders {
    @Singleton
    EventTypeRegistry registry() {
      return SimpleEventTypeRegistry.builder()
          .registerEvent("Placed", OrderEvent.Placed.class)
          .build();
    }

    @Singleton
    DeciderRegistration<Order, OrderState, OrderEvent> orders() {
      return new DeciderRegistration<>(
          AggregateType.of("order"),
          Order.class,
          command -> AggregateId.of(((Order.Place) command).id()),
          new OrderDecider());
    }

    /** The read models of a second database, reached through a pool of its own. */
    @Singleton
    @Named("reports")
    ReadModelStore reportsStore(@Named("reports") DataSource reports) {
      return PostgresReadModelStore.create("reports", reports, new ObjectMapper(), true, true);
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  @ProjectionConfig(
      name = "orders",
      deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
      readModelStore = "postgres")
  static class OrdersProjection extends Rows {
    OrdersProjection() {
      super("orders");
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  @ProjectionConfig(
      name = "reported_orders",
      deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
      readModelStore = "reports")
  static class ReportsProjection extends Rows {
    ReportsProjection() {
      super("reported_orders");
    }
  }

  abstract static class Rows implements Projection {
    private final ProjectionName view;

    Rows(String view) {
      this.view = ProjectionName.of(view);
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      throw new UnsupportedOperationException("writes through the repository it is handed");
    }

    @Override
    public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
      for (EventEnvelope envelope : batch) {
        repository.save(view, ((OrderEvent.Placed) envelope.event()).id(), "placed");
      }
      projecting.countDown();
      work();
    }

    @Override
    public boolean writesThroughRepository() {
      return true;
    }
  }

  /** A subscription the application starts, stopped where the README has it stopped. */
  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class OwnStart implements ApplicationEventListener<StartupEvent>, Ordered {
    final PollingEventSubscription subscription;

    OwnStart(EventStore events, OffsetStore offsets, SubscriptionLeadership leadership) {
      subscription =
          PollingEventSubscription.builder()
              .subscriptionName(SubscriptionName.of(OWN_SUBSCRIPTION))
              .eventStore(events)
              .offsetStore(offsets)
              .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
              .leadership(leadership)
              .listener(envelope -> {})
              .build();
    }

    @Override
    public void onApplicationEvent(StartupEvent event) {
      subscription.start();
    }

    @Override
    public int getOrder() {
      return 2000;
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class OwnStop implements ApplicationEventListener<ShutdownEvent> {
    private final OwnStart own;

    OwnStop(OwnStart own) {
      this.own = own;
    }

    @Override
    public void onApplicationEvent(ShutdownEvent event) {
      own.subscription.close();
    }
  }

  /** Every test on a database of its own: a lease one test leaves behind is not another's. */
  @BeforeEach
  void freshDatabase() throws SQLException {
    database = "stop_" + DATABASES.incrementAndGet();
    try (var connection =
            DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
        var statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + database);
    }
    deciding = new CountDownLatch(1);
    projecting = new CountDownLatch(2); // one batch of each projection
    workMillis = 0;
  }

  private static ApplicationContext start(String pools, String runnerLifecycle) {
    return ApplicationContext.run(
        Map.of(
            "spec.name", SPEC,
            "spec.pools", pools,
            "streamrune.event-store.schema.auto-initialize", "true",
            "streamrune.read-model.schema.auto-initialize", "true",
            "streamrune.runner-lifecycle-enabled", runnerLifecycle,
            "streamrune.polling-interval", "100ms",
            "streamrune.sse.enabled", "true"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"factory", "bean"})
  void everyLeaseIsFreeOnceTheContextIsClosed(String pools) throws Exception {
    try (var logs = new CapturedLogs()) {
      try (ApplicationContext context = start(pools, "true")) {
        await()
            .untilAsserted(
                () ->
                    assertThat(heldLeases())
                        .contains("orders", "reported_orders", OWN_SUBSCRIPTION));
        beforeTheStop = logs.atLeast(Level.WARN).size();
      }

      assertThat(heldLeases()).isEmpty();
      assertThat(warningsOfTheStop(logs)).isEmpty();
    }
  }

  /** The application runs the runners itself; a lease it left held is still resigned. */
  @ParameterizedTest
  @ValueSource(strings = {"factory", "bean"})
  void aLeaseIsFreeWithoutTheRunnerLifecycle(String pools) throws Exception {
    try (ApplicationContext context = start(pools, "false")) {
      assertThat(
              context
                  .getBean(SubscriptionLeadership.class)
                  .tryAcquire(SubscriptionName.of("left-held")))
          .isPresent();
      assertThat(heldLeases()).contains("left-held");
    }

    assertThat(heldLeases()).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"factory", "bean"})
  void aCommandInFlightEndsBeforeThePoolCloses(String pools) throws Exception {
    String id = "in-flight-" + pools;
    CompletableFuture<Void> command;
    try (ApplicationContext context = start(pools, "true")) {
      var bus = context.getBean(VirtualThreadCommandBus.class);
      workMillis = 500;
      command = CompletableFuture.runAsync(() -> bus.execute(new Order.Place(id)));
      assertThat(deciding.await(10, TimeUnit.SECONDS)).isTrue();
    }

    command.get(10, TimeUnit.SECONDS);
    assertThat(strings("SELECT aggregate_id FROM event_stream WHERE aggregate_id = '" + id + "'"))
        .containsExactly(id);
  }

  /** The batch commits, or nothing of it does: its rows and its checkpoint never disagree. */
  @ParameterizedTest
  @ValueSource(strings = {"factory", "bean"})
  void aProjectionBatchInFlightEndsBeforeThePoolCloses(String pools) throws Exception {
    String id = "batch-" + pools;
    try (var logs = new CapturedLogs()) {
      try (ApplicationContext context = start(pools, "true")) {
        await().untilAsserted(() -> assertThat(heldLeases()).contains("orders", "reported_orders"));
        beforeTheStop = logs.atLeast(Level.WARN).size();
        workMillis = 500;
        context.getBean(VirtualThreadCommandBus.class).execute(new Order.Place(id));
        assertThat(projecting.await(10, TimeUnit.SECONDS)).isTrue();
      }

      assertThat(warningsOfTheStop(logs)).isEmpty();
    }
    for (String view : List.of("orders", "reported_orders")) {
      boolean row = !strings("SELECT id FROM " + view + "_view WHERE id = '" + id + "'").isEmpty();
      boolean checkpoint =
          !strings(
                  "SELECT projection_name FROM readmodel_checkpoint WHERE projection_name = '"
                      + view
                      + "' AND last_offset = (SELECT max(global_offset) FROM event_stream)")
              .isEmpty();
      assertThat(row).as(view).isEqualTo(checkpoint);
    }
  }

  @Test
  void theLifecycleOfTheRunnersClosesOnce() {
    try (var logs = new CapturedLogs()) {
      start("bean", "true").close();

      assertThat(
              logs.texts().stream().filter(text -> text.contains("Closed MultiProjectionRunner")))
          .hasSize(1);
    }
  }

  /**
   * What StreamRune warned about since the stop began. HikariCP is left out: a subscription that is
   * closed while it reads is interrupted, and the pool then warns about the connection it drops.
   */
  private List<String> warningsOfTheStop(CapturedLogs logs) {
    return logs.atLeast(Level.WARN).stream()
        .skip(beforeTheStop)
        .filter(event -> event.getLoggerName().startsWith("org.streamrune"))
        .map(CapturedLogs::text)
        .toList();
  }

  private static String url() {
    return "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/" + database;
  }

  private static List<String> heldLeases() throws SQLException {
    return strings("SELECT consumer_name FROM subscription_leases WHERE lease_until > now()");
  }

  /** Reads on a connection of the test's own, so a closed pool does not matter. */
  private static List<String> strings(String sql) throws SQLException {
    try (var connection = DriverManager.getConnection(url(), PG.getUsername(), PG.getPassword());
        var statement = connection.createStatement();
        var rows = statement.executeQuery(sql)) {
      var found = new ArrayList<String>();
      while (rows.next()) {
        found.add(rows.getString(1));
      }
      return found;
    }
  }
}
