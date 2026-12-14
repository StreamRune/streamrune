package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.ORDERS;
import static org.streamrune.runtime.NamingQuarantineFixtures.SHIPMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.runtime.NamingQuarantineFixtures.PlaceOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryEventSubscription;

/**
 * A dead-letter replay checks the stream of the command it replays, and of no other: a command the
 * replayed one dispatches while it runs, on the same thread, targets its own stream and runs as it
 * does outside a replay.
 */
class DeadLetterReplayNestedDispatchTest {

  static final AggregateType ORDER = AggregateType.of("nested_order");
  static final AggregateType STOCK_TYPE = AggregateType.of("nested_stock");

  public record Place(String orderId) implements Command {}

  public record Reserve(String sku) implements Command {}

  public record Happened(String id) implements DomainEvent {}

  public record Count(int n) implements AggregateState {}

  static final EventTypeRegistry EVENTS =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Happened.class)
          .registerState(Count.class)
          .build();

  private final InMemoryCommandInbox inbox = new InMemoryCommandInbox();
  private final InMemoryEventStore events = new InMemoryEventStore(EVENTS).withCommandInbox(inbox);
  private final InMemoryDeadLetterQueue deadLetters = new InMemoryDeadLetterQueue();
  private final CommandBus[] bus = new CommandBus[1];
  private final AtomicInteger nestedAttempts = new AtomicInteger();
  private final List<Throwable> nestedFailures = new ArrayList<>();

  private void dispatchTheFollowUp() {
    nestedAttempts.incrementAndGet();
    try {
      bus[0].execute(new Reserve("sku-1"));
    } catch (RuntimeException e) {
      nestedFailures.add(e);
      throw e;
    }
  }

  private VirtualThreadCommandBus.Builder builder() {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(EVENTS)
        .eventStore(events)
        .commandInbox(inbox)
        .deadLetterQueue(deadLetters)
        .objectMapper(new ObjectMapper())
        .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
        .register(
            ORDER,
            Place.class,
            c -> AggregateId.of(c.orderId()),
            DeciderFactory.<Place, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> List.of(new Happened(c.orderId())),
                (s, e) -> new Count(s.n() + 1)))
        .register(
            STOCK_TYPE,
            Reserve.class,
            c -> AggregateId.of(c.sku()),
            DeciderFactory.<Reserve, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> List.of(new Happened(c.sku())),
                (s, e) -> new Count(s.n() + 1)));
  }

  private RetryOutcome replayThePlaceEntry(VirtualThreadCommandBus replayingBus) {
    bus[0] = replayingBus;
    deadLetters.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"orderId\":\"o-1\"}",
            "Place",
            CommandId.of("c-1"),
            StreamId.of(ORDER, AggregateId.of("o-1")),
            "org.example.Transient",
            "boom",
            1,
            Instant.now(),
            null,
            null,
            null,
            IdempotencyKey.of("k-1")));
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(deadLetters)
        .commandBus(replayingBus)
        .objectMapper(new ObjectMapper())
        .policy(
            new DeadLetterRetryPolicy(
                3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
        .build()
        .retry(CommandId.of("c-1"));
  }

  private int stored(AggregateType type, String id) {
    return events.readStream(StreamId.of(type, AggregateId.of(id)), Version.initial(), 10).size();
  }

  @Test
  void aFollowUpAnInlineProcessManagerDispatchesFromAfterRunsDuringTheReplay() {
    Projection processManager =
        batch -> {
          if (batch.stream().anyMatch(e -> e.streamId().aggregateType().equals(ORDER))) {
            dispatchTheFollowUp();
          }
        };
    try (var replaying =
        builder()
            .interceptors(
                InlineProjectionInterceptor.builder()
                    .register(ProjectionName.of("process-manager"), processManager)
                    .build())
            .build()) {

      assertThat(replayThePlaceEntry(replaying)).isEqualTo(RetryOutcome.REPLAYED);
    }

    assertThat(nestedFailures).isEmpty();
    assertThat(nestedAttempts).hasValue(1);
    assertThat(stored(ORDER, "o-1")).isEqualTo(1);
    assertThat(stored(STOCK_TYPE, "sku-1")).as("the follow-up ran").isEqualTo(1);
    assertThat(deadLetters.all()).isEmpty();
  }

  @Test
  void aCommandAnInterceptorDispatchesFromBeforeDoesNotFailTheReplay() {
    CommandInterceptor dispatching =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if (ctx.command() instanceof Place) {
              dispatchTheFollowUp();
            }
            return true;
          }
        };
    try (var replaying = builder().interceptors(dispatching).build()) {

      assertThat(replayThePlaceEntry(replaying)).isEqualTo(RetryOutcome.REPLAYED);
    }

    assertThat(nestedFailures).isEmpty();
    assertThat(stored(ORDER, "o-1")).isEqualTo(1);
    assertThat(stored(STOCK_TYPE, "sku-1")).isEqualTo(1);
    assertThat(deadLetters.all()).as("the entry is replayed, not failed").isEmpty();
  }

  @Test
  void theReplayedCommandItselfIsStillRefusedOnAnotherStreamBeforeAnyInterceptorRuns() {
    var interceptorRuns = new AtomicInteger();
    CommandInterceptor counting =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            interceptorRuns.incrementAndGet();
            return true;
          }
        };
    try (var replaying = builder().interceptors(counting).build()) {
      bus[0] = replaying;
      deadLetters.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              "{\"orderId\":\"o-1\"}",
              "Place",
              CommandId.of("c-2"),
              StreamId.of(ORDER, AggregateId.of("elsewhere")),
              "org.example.Transient",
              "boom",
              1,
              Instant.now(),
              null,
              null,
              null,
              IdempotencyKey.of("k-2")));
      var outcome =
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(deadLetters)
              .commandBus(replaying)
              .objectMapper(new ObjectMapper())
              .policy(
                  new DeadLetterRetryPolicy(
                      3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
              .build()
              .retry(CommandId.of("c-2"));

      assertThat(outcome).isEqualTo(RetryOutcome.FAILED);
    }
    assertThat(interceptorRuns).as("refused before the chain").hasValue(0);
    assertThat(stored(ORDER, "o-1")).isZero();
    assertThat(stored(ORDER, "elsewhere")).isZero();
    assertThat(inbox.find(IdempotencyKey.of("k-2"))).isEmpty();
  }

  @Test
  void aSagaAReplayStartsOnTheAppendingThreadCompletesAsOneARequestStarts() {
    var world = new World();
    var node = world.node(FIXED);
    var subscription =
        new InMemoryEventSubscription(
            (InMemoryEventStore) world.events, node.runner().asEventListener());
    subscription.start();
    try {
      world.deadLetters.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              "{\"id\":\"o-1\",\"express\":false}",
              node.bus().commandTypes().commandTypeOf(PlaceOrder.class),
              CommandId.of("c-1"),
              StreamId.of(ORDERS, AggregateId.of("o-1")),
              "org.example.Transient",
              "boom",
              1,
              world.clock.instant(),
              null,
              null,
              null,
              IdempotencyKey.of("k-1")));
      var outcome =
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(world.deadLetters)
              .commandBus(node.bus())
              .objectMapper(new ObjectMapper())
              .clock(world.clock)
              .policy(
                  new DeadLetterRetryPolicy(
                      3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
              .build()
              .retry(CommandId.of("c-1"));

      assertThat(outcome).isEqualTo(RetryOutcome.REPLAYED);
      assertThat(world.stored(STOCK, "o-1")).containsExactly("StockReserved");
      assertThat(world.stored(SHIPMENTS, "o-1")).containsExactly("OrderShipped");
      assertThat(world.row("o-1").status().toString()).isEqualTo("COMPLETED");
    } finally {
      subscription.close();
      node.bus().close();
    }
  }
}
