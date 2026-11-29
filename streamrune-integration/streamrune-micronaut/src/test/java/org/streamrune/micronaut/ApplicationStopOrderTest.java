package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.ShutdownEvent;
import jakarta.inject.Singleton;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Where the module's README has an application stop what it started: in an {@code
 * ApplicationEventListener<ShutdownEvent>}. The subscription leadership still grants a lease there
 * and the command bus still takes commands; once the context is closed, neither is so.
 */
@Testcontainers
class ApplicationStopOrderTest {

  private static final String SPEC = "ApplicationStopOrderTest";

  private static final SubscriptionName PROBE = SubscriptionName.of("application-stop-probe");

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("streamrune_stop_order");

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class Infrastructure {
    @Singleton
    DataSource dataSource() {
      var dataSource = new PGSimpleDataSource();
      dataSource.setUrl(PG.getJdbcUrl());
      dataSource.setUser(PG.getUsername());
      dataSource.setPassword(PG.getPassword());
      return dataSource;
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class OwnShutdown implements ApplicationEventListener<ShutdownEvent> {
    final SubscriptionLeadership leadership;
    final VirtualThreadCommandBus commandBus;
    volatile Boolean leaseGranted;
    volatile Boolean busOpen;

    OwnShutdown(SubscriptionLeadership leadership, VirtualThreadCommandBus commandBus) {
      this.leadership = leadership;
      this.commandBus = commandBus;
    }

    @Override
    public void onApplicationEvent(ShutdownEvent event) {
      leaseGranted = leadership.tryAcquire(PROBE).isPresent();
      busOpen = !commandBus.isClosed();
    }
  }

  @Test
  void aShutdownEventListenerFindsTheLeadershipAndTheBusOpen() {
    ApplicationContext context =
        ApplicationContext.run(
            Map.of("spec.name", SPEC, "streamrune.saga.compensation-retry-enabled", "false"));
    OwnShutdown shutdown;
    try {
      shutdown = context.getBean(OwnShutdown.class);
    } finally {
      context.close();
    }

    assertThat(shutdown.leaseGranted).isTrue();
    assertThat(shutdown.busOpen).isTrue();
    assertThat(shutdown.leadership.tryAcquire(PROBE)).isEmpty();
    assertThat(shutdown.commandBus.isClosed()).isTrue();
  }
}
