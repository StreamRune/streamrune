package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.MultiProjectionRunner;

/**
 * Compiles and runs the samples of {@code docs/guide/testing.md} that drive a transactional
 * projection with a runner; when one changes, change the other.
 */
class ProjectionRunnerGuideSamplesTest {

  record OrderCreated(String orderId, String customerId) implements DomainEvent {}

  record OrderView(String orderId, String status) {}

  static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent("OrderCreated", OrderCreated.class).build();
  static final AggregateType ORDER = AggregateType.of("order");

  static class OrderProjection extends BaseProjection {
    OrderProjection(ProjectionRepository repository) {
      super(repository, "orders");
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      for (var envelope : batch) {
        if (envelope.event() instanceof OrderCreated e) {
          save(e.orderId(), new OrderView(e.orderId(), "NEW"));
        }
      }
    }
  }

  private final InMemoryEventStore eventStore = new InMemoryEventStore(TYPES);

  @BeforeEach
  void appendTheOrder() {
    var streamId = StreamId.of(ORDER, AggregateId.of("ord-1"));
    eventStore.append(
        streamId,
        List.of(
            EventStoreFixture.event(
                streamId,
                new Version(1),
                EventType.of("OrderCreated"),
                new OrderCreated("ord-1", "cust-42"))),
        Version.initial());
  }

  @Test
  void transactionalLocal_commitsTheRowAndTheCheckpointTogether() throws Exception {
    var repo = new InMemoryProjectionRepository();
    var projection = new OrderProjection(repo);
    try (var runner = runnerOf(eventStore, repo, projection)) {
      runner.start();
      waitUntil(() -> repo.committedOffset(ProjectionName.of("orders")).equals(GlobalOffset.of(1)));
    }

    assertTrue(repo.findById(ProjectionName.of("orders"), "ord-1", OrderView.class).isPresent());
  }

  @Test
  void transactionalLocal_rollsBackTheRowAndTheCheckpointTogether() throws Exception {
    var repo = new InMemoryProjectionRepository();
    var attempted = new AtomicBoolean();
    var failing =
        new BaseProjection(repo, "orders") {
          @Override
          public void process(List<EventEnvelope> batch) {
            save("ord-1", new OrderView("ord-1", "NEW"));
            attempted.set(true);
            throw new IllegalStateException("projection bug");
          }
        };
    try (var runner = runnerOf(eventStore, repo, failing)) {
      runner.start();
      waitUntil(attempted::get);
    }

    assertTrue(repo.findById(ProjectionName.of("orders"), "ord-1", OrderView.class).isEmpty());
    assertEquals(GlobalOffset.initial(), repo.committedOffset(ProjectionName.of("orders")));
  }

  static MultiProjectionRunner runnerOf(
      InMemoryEventStore eventStore, InMemoryProjectionRepository repo, BaseProjection projection) {
    return MultiProjectionRunner.builder()
        .eventStore(eventStore)
        .offsetStore(repo)
        .atomicProcessor(repo)
        .register(
            ProjectionName.of("orders"),
            projection,
            ProjectionErrorStrategy.HALT,
            ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
        .build();
  }

  static void waitUntil(BooleanSupplier reached) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!reached.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("not reached within 10 s");
      }
      Thread.sleep(10);
    }
  }
}
