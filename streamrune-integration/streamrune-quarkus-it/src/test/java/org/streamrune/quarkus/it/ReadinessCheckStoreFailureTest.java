package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * {@code /q/health/ready} while a database fails or does not answer: the instance stays ready, and
 * the answer comes within the time the production guide gives.
 */
@QuarkusTest
@QuarkusTestResource(PostgresResource.class)
class ReadinessCheckStoreFailureTest {

  /**
   * The production guide: 3 seconds for the connection test, 2 for the checkpoints, 2 for the head.
   */
  private static final Duration LIMIT = Duration.ofSeconds(7);

  private static final SubscriptionName REPORTING = SubscriptionName.of("reporting");

  @TestHTTPResource("/q/health/ready")
  URI ready;

  @Inject SubscriptionHealthContributor contributor;

  @Inject DataSource dataSource;

  @AfterEach
  void unregister() {
    contributor.unregister(REPORTING);
  }

  @Test
  void theInstanceStaysReadyWhenOneReadModelsDatabaseIsDown() throws Exception {
    register(
        new FaultInjectingOffsetStore(
            new InMemoryOffsetStore(),
            FaultSchedule.none()
                .throwing(() -> new EventStoreException("the reporting database is down"))
                .failAlways("getLastOffset")));

    assertThat(readiness())
        .contains("subscription.reporting.reason")
        .contains("the checkpoint cannot be read (")
        .contains("eventStore.lastGlobalOffset");
  }

  @Test
  void theInstanceStaysReadyWhenOneReadModelsDatabaseHangs() throws Exception {
    var released = new CountDownLatch(1);
    register(
        new FaultInjectingOffsetStore(new InMemoryOffsetStore(), FaultSchedule.none()) {
          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            try {
              released.await();
            } catch (InterruptedException _) {
              Thread.currentThread().interrupt();
            }
            return super.getLastOffset(name);
          }
        });
    try {
      assertThat(readiness()).contains("the checkpoint cannot be read (no answer in time)");
    } finally {
      released.countDown();
    }
  }

  /** A lock on the event table keeps every read of the head waiting. */
  @Test
  void theInstanceStaysReadyWhenTheHeadOfTheEventStoreHangs() throws Exception {
    register(new InMemoryOffsetStore());
    try (Connection connection = dataSource.getConnection()) {
      connection.setAutoCommit(false);
      try (var statement = connection.createStatement()) {
        statement.execute("LOCK TABLE event_stream IN ACCESS EXCLUSIVE MODE");
        assertThat(readiness())
            .contains("eventStore.error")
            .contains("the head of the event store cannot be read (no answer in time)");
      } finally {
        connection.rollback();
      }
    }
  }

  private void register(OffsetStore checkpoints) {
    contributor.register(REPORTING, new Running(), checkpoints, "reporting-db");
  }

  private String readiness() throws Exception {
    long asked = System.nanoTime();
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(ready).timeout(Duration.ofSeconds(60)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    Duration took = Duration.ofNanos(System.nanoTime() - asked);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(took).isLessThan(LIMIT);
    return response.body();
  }

  private static final class Running implements SubscriptionLifecycle {
    @Override
    public void start() {}

    @Override
    public void pause() {}

    @Override
    public void resume() {}

    @Override
    public void close() {}

    @Override
    public boolean isRunning() {
      return true;
    }

    @Override
    public SubscriptionLifecycleState state() {
      return SubscriptionLifecycleState.RUNNING;
    }
  }
}
