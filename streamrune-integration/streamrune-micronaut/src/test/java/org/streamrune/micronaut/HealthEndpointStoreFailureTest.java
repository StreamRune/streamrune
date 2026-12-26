package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.annotation.Requires;
import io.micronaut.management.health.indicator.HealthIndicator;
import io.micronaut.runtime.server.EmbeddedServer;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.TestEventTypes;

/**
 * The health endpoint while a database fails or does not answer: it answers {@code 200} within the
 * time the production guide gives, with every subscription in it and the reason of a degraded one.
 */
@MicronautTest
@Property(name = "spec.name", value = "HealthEndpointStoreFailureTest")
@Property(name = "micronaut.security.enabled", value = "false")
@Property(name = "endpoints.health.details-visible", value = "ANONYMOUS")
class HealthEndpointStoreFailureTest {

  /**
   * The production guide: 3 seconds for the connection test, 2 for the checkpoints, 2 for the head.
   */
  private static final Duration LIMIT = Duration.ofSeconds(7);

  private static final AtomicReference<Fault> FAULT = new AtomicReference<>(Fault.NONE);

  /** Holds the reads that hang until the test is over. */
  private static volatile CountDownLatch released = new CountDownLatch(1);

  @Inject EmbeddedServer server;

  /** What the databases do while the endpoint is asked. */
  enum Fault {
    NONE,
    READ_MODEL_FAILS,
    READ_MODEL_HANGS,
    HEAD_FAILS,
    HEAD_HANGS;

    boolean ofTheHead() {
      return this == HEAD_FAILS || this == HEAD_HANGS;
    }
  }

  @Factory
  @Requires(property = "spec.name", value = "HealthEndpointStoreFailureTest")
  static class Beans {

    @Singleton
    HealthIndicator indicator() throws Exception {
      EventStore events = events();
      return new StreamRuneHealthIndicator(
          dataSourceThatAnswers(), contributor(events), events, null);
    }
  }

  private static GlobalOffset answer(Fault failing, Fault hanging, Supplier<GlobalOffset> read) {
    Fault fault = FAULT.get();
    if (fault == failing) {
      throw new EventStoreException("the database is down");
    }
    if (fault == hanging) {
      try {
        released.await();
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
      }
    }
    return read.get();
  }

  private static EventStore events() {
    return new FaultInjectingEventStore(
        new InMemoryEventStore(TestEventTypes.simpleNames(), null), FaultSchedule.none()) {
      @Override
      public GlobalOffset lastGlobalOffset() {
        return answer(Fault.HEAD_FAILS, Fault.HEAD_HANGS, super::lastGlobalOffset);
      }
    };
  }

  private static SubscriptionHealthContributor contributor(EventStore events) {
    var contributor = new SubscriptionHealthContributor(events, new InMemoryOffsetStore(), 100);
    contributor.register(SubscriptionName.of("orders"), running());
    contributor.register(
        SubscriptionName.of("reporting"),
        running(),
        new FaultInjectingOffsetStore(new InMemoryOffsetStore(), FaultSchedule.none()) {
          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            return answer(
                Fault.READ_MODEL_FAILS, Fault.READ_MODEL_HANGS, () -> super.getLastOffset(name));
          }
        },
        "reporting-db");
    return contributor;
  }

  private static SubscriptionLifecycle running() {
    SubscriptionLifecycle subscription = mock(SubscriptionLifecycle.class);
    when(subscription.state()).thenReturn(SubscriptionLifecycleState.RUNNING);
    return subscription;
  }

  private static DataSource dataSourceThatAnswers() throws Exception {
    Connection connection = mock(Connection.class);
    when(connection.isValid(anyInt())).thenReturn(true);
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenReturn(connection);
    return dataSource;
  }

  @BeforeEach
  void hold() {
    released = new CountDownLatch(1);
  }

  @AfterEach
  void release() {
    FAULT.set(Fault.NONE);
    released.countDown();
  }

  @ParameterizedTest
  @EnumSource(Fault.class)
  void theHealthEndpointAnswers(Fault fault) throws Exception {
    assertAnswers("/health", fault);
  }

  @ParameterizedTest
  @EnumSource(Fault.class)
  void theReadinessEndpointAnswers(Fault fault) throws Exception {
    assertAnswers("/health/readiness", fault);
  }

  private void assertAnswers(String path, Fault fault) throws Exception {
    FAULT.set(fault);
    long asked = System.nanoTime();
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(server.getURI().resolve(path))
                    .timeout(Duration.ofSeconds(30))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
    Duration took = Duration.ofNanos(System.nanoTime() - asked);

    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(took).isLessThan(LIMIT);
    assertThat(response.body())
        .contains("subscription.orders")
        .contains(fault.ofTheHead() ? "eventStore.error" : "eventStore.lastGlobalOffset");
    if (fault == Fault.NONE) {
      assertThat(response.body()).doesNotContain("\"reason\"");
    } else {
      assertThat(response.body())
          .contains(
              "\"reason\":\"the "
                  + (fault.ofTheHead() ? "head of the event store" : "checkpoint")
                  + " cannot be read (");
    }
  }
}
