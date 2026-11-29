package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Where the module's README has an application stop what it started: in {@code stop()} of a {@link
 * SmartLifecycle} bean in a phase above {@link RunnerLifecycle#PHASE}. The subscription leadership
 * still grants a lease there and the command bus still takes commands. A bean that uses both is
 * destroyed before either, which is where its {@code @PreDestroy} method runs: the bus is still
 * open then and the leadership is closed already.
 */
@Testcontainers
class ApplicationStopOrderTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("streamrune_stop_order");

  /** What the application found when it was told to stop. */
  record Found(boolean leaseGranted, boolean busOpen) {}

  /** Looks for a lease and an open bus; a closed leadership grants nothing. */
  static final class Probe {
    private final ObjectProvider<SubscriptionLeadership> leadership;
    private final ObjectProvider<VirtualThreadCommandBus> commandBus;
    private SubscriptionLeadership resolvedLeadership;
    private VirtualThreadCommandBus resolvedBus;

    Probe(
        ObjectProvider<SubscriptionLeadership> leadership,
        ObjectProvider<VirtualThreadCommandBus> commandBus) {
      this.leadership = leadership;
      this.commandBus = commandBus;
    }

    void resolve() {
      resolvedLeadership = leadership.getObject();
      resolvedBus = commandBus.getObject();
    }

    Found look() {
      return new Found(
          resolvedLeadership.tryAcquire(SubscriptionName.of("application-stop-probe")).isPresent(),
          !resolvedBus.isClosed());
    }
  }

  static final class OwnComponent implements SmartLifecycle {
    private final Probe probe;
    private final AtomicReference<Found> found;
    private boolean running;

    OwnComponent(Probe probe, AtomicReference<Found> found) {
      this.probe = probe;
      this.found = found;
    }

    @Override
    public void start() {
      probe.resolve();
      running = true;
    }

    @Override
    public void stop() {
      found.set(probe.look());
      running = false;
    }

    @Override
    public boolean isRunning() {
      return running;
    }

    @Override
    public int getPhase() {
      return RunnerLifecycle.PHASE + 1;
    }
  }

  @Test
  void stopOfALifecycleBeanAboveTheRunnersPhaseFindsTheLeadershipAndTheBusOpen() {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    var atStop = new AtomicReference<Found>();
    var atDestruction = new AtomicReference<Found>();

    new ApplicationContextRunner()
        .withPropertyValues(SpringTestMocks.NO_SNAPSHOTS)
        .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
        .withBean(DataSource.class, () -> dataSource)
        .withBean(EventTypeRegistry.class, () -> SimpleEventTypeRegistry.builder().build())
        .withInitializer(
            context -> {
              var beans = (org.springframework.context.support.GenericApplicationContext) context;
              beans.registerBean(
                  Probe.class,
                  () ->
                      new Probe(
                          context.getBeanProvider(SubscriptionLeadership.class),
                          context.getBeanProvider(VirtualThreadCommandBus.class)));
              beans.registerBean(
                  OwnComponent.class, () -> new OwnComponent(context.getBean(Probe.class), atStop));
              // It looks both up while it is created, so Spring records that it depends on them
              // and destroys it before them: only a lifecycle bean can have closed either by then.
              beans.registerBean(
                  "usesBoth",
                  DisposableBean.class,
                  () -> {
                    Probe probe =
                        new Probe(
                            context.getBeanProvider(SubscriptionLeadership.class),
                            context.getBeanProvider(VirtualThreadCommandBus.class));
                    probe.resolve();
                    return () -> atDestruction.set(probe.look());
                  });
            })
        .run(context -> assertThat(context).hasNotFailed());

    assertThat(atStop.get()).isEqualTo(new Found(true, true));
    assertThat(atDestruction.get()).isEqualTo(new Found(false, true));
  }
}
