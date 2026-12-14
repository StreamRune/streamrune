package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * Two command buses of two command roots share the inbox, the dead-letter queue and one {@code
 * CommandTypeRegistry} that names the commands of both, as the two-bus start-up refusal allows. A
 * runner on one bus replays an entry the other bus dead-lettered: its bus names the command and
 * routes it nowhere, so the replay is {@link RetryOutcome#NOT_ROUTED} and counts no attempt — the
 * other bus's healthy entry is neither exhausted nor discarded, and its own bus replays it.
 */
class DeadLetterNotRoutedTest {

  static final AggregateType ORDER = AggregateType.of("not_routed_order");
  static final AggregateType STOCK = AggregateType.of("not_routed_stock");

  public record ShipOrder(String orderId) implements Command {}

  public record Reserve(String sku) implements Command {}

  public record Shipped(String orderId) implements DomainEvent {}

  public record Reserved(String sku) implements DomainEvent {}

  public record Count(int n) implements AggregateState {}

  static final EventTypeRegistry EVENTS =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Shipped.class)
          .registerEvent(Reserved.class)
          .registerState(Count.class)
          .build();

  static final CommandTypeRegistry SHARED =
      SimpleCommandTypeRegistry.builder()
          .registerCommand(ShipOrder.class)
          .registerCommand(Reserve.class)
          .build();

  private final AtomicBoolean failing = new AtomicBoolean();
  private final InMemoryCommandInbox inbox = new InMemoryCommandInbox();
  private final InMemoryEventStore events = new InMemoryEventStore(EVENTS).withCommandInbox(inbox);
  private final InMemoryDeadLetterQueue dlq = new InMemoryDeadLetterQueue();

  /** The failed commands and duration samples a bus records. */
  static final class CountingMetrics implements org.streamrune.core.StreamRuneMetrics {
    final java.util.concurrent.atomic.AtomicInteger failed =
        new java.util.concurrent.atomic.AtomicInteger();
    final java.util.concurrent.atomic.AtomicInteger durations =
        new java.util.concurrent.atomic.AtomicInteger();

    @Override
    public void recordCommandFailed() {
      failed.incrementAndGet();
    }

    @Override
    public void recordCommandFailed(String commandType) {
      failed.incrementAndGet();
    }

    @Override
    public void recordCommandDuration(long durationNanos) {
      durations.incrementAndGet();
    }

    @Override
    public void recordCommandDuration(String commandType, long durationNanos) {
      durations.incrementAndGet();
    }
  }

  private final CountingMetrics ordersMetrics = new CountingMetrics();

  private <C extends Command> VirtualThreadCommandBus bus(
      AggregateType aggregate, Class<C> type, Function<C, String> id, DomainEvent event) {
    return bus(aggregate, type, id, event, org.streamrune.core.StreamRuneMetrics.NOOP);
  }

  private <C extends Command> VirtualThreadCommandBus bus(
      AggregateType aggregate,
      Class<C> type,
      Function<C, String> id,
      DomainEvent event,
      org.streamrune.core.StreamRuneMetrics metrics) {
    var builder =
        VirtualThreadCommandBus.builder()
            .metrics(metrics)
            .eventTypeRegistry(EVENTS)
            .eventStore(events)
            .commandInbox(inbox)
            .deadLetterQueue(dlq)
            .objectMapper(new ObjectMapper())
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .commandTypeRegistry(SHARED);
    builder.register(
        aggregate,
        type,
        c -> AggregateId.of(id.apply(c)),
        DeciderFactory.<C, Count, DomainEvent>of(
            () -> new Count(0),
            (c, s) -> {
              if (failing.get()) {
                throw new IllegalStateException("the warehouse is offline");
              }
              return List.of(event);
            },
            (s, e) -> new Count(s.n() + 1)));
    return builder.build();
  }

  private DeadLetterRetryRunner runner(org.streamrune.core.CommandBus bus, boolean discard) {
    return DeadLetterRetryRunner.builder()
        .commandTypeRegistry(SHARED)
        .deadLetterQueue(dlq)
        .commandBus(bus)
        .objectMapper(new ObjectMapper())
        .policy(
            new DeadLetterRetryPolicy(
                3, Duration.ZERO, 2.0, discard, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
        .build();
  }

  @Test
  void anEntryOfAnotherBus_isNotRouted_countsNoAttempt_andIsReplayedByItsOwnBus() throws Exception {
    try (var orders =
            bus(ORDER, ShipOrder.class, ShipOrder::orderId, new Shipped("o"), ordersMetrics);
        var stock = bus(STOCK, Reserve.class, Reserve::sku, new Reserved("s"))) {
      failing.set(true);
      try {
        stock.execute(new Reserve("sku-1"), IdempotencyKey.of("k-reserve"));
      } catch (RuntimeException expected) {
        // dead-lettered by the stock bus
      }
      failing.set(false);
      var entry = dlq.all().getFirst();

      for (boolean discard : List.of(false, true)) {
        var onOrders = runner(orders, discard);
        for (int retry = 1; retry <= 4; retry++) {
          assertThat(onOrders.retry(entry.commandId())).isEqualTo(RetryOutcome.NOT_ROUTED);
          assertThat(dlq.all())
              .as("the entry is kept, with no attempt counted")
              .singleElement()
              .satisfies(e -> assertThat(e.dlqAttempts()).isEqualTo(entry.dlqAttempts()));
        }
      }

      assertThat(ordersMetrics.failed)
          .as("answered before the dispatch: the bus counts no failed command")
          .hasValue(0);
      assertThat(ordersMetrics.durations).hasValue(0);

      assertThat(runner(stock, false).retry(entry.commandId())).isEqualTo(RetryOutcome.REPLAYED);
      assertThat(dlq.all()).isEmpty();
      assertThat(
              events.readStream(StreamId.of(STOCK, AggregateId.of("sku-1")), Version.initial(), 10))
          .hasSize(1);
    }
  }

  /** On the schedule, the entry of another bus is kept with its attempt count, poll after poll. */
  @Test
  void onTheSchedule_anEntryOfAnotherBus_isKeptWithItsAttemptCount() throws Exception {
    try (var orders = bus(ORDER, ShipOrder.class, ShipOrder::orderId, new Shipped("o"));
        var stock = bus(STOCK, Reserve.class, Reserve::sku, new Reserved("s"))) {
      failing.set(true);
      try {
        stock.execute(new Reserve("sku-2"), IdempotencyKey.of("k-reserve-2"));
      } catch (RuntimeException expected) {
        // dead-lettered by the stock bus
      }
      failing.set(false);
      int attempts = dlq.all().getFirst().dlqAttempts();
      var onOrders = runner(orders, true);

      for (int poll = 0; poll < 5; poll++) {
        onOrders.pollCycle();
      }

      assertThat(dlq.all())
          .singleElement()
          .satisfies(e -> assertThat(e.dlqAttempts()).isEqualTo(attempts));
    }
  }

  /**
   * Over a decorator bus the runner cannot read the deciders of, the dispatch answers: the bus's
   * refusal for the replayed command's class is {@code NOT_ROUTED} too.
   */
  @Test
  void overADecoratorBus_theDispatchsRefusalIsNotRouted() throws Exception {
    try (var orders = bus(ORDER, ShipOrder.class, ShipOrder::orderId, new Shipped("o"));
        var stock = bus(STOCK, Reserve.class, Reserve::sku, new Reserved("s"))) {
      failing.set(true);
      try {
        stock.execute(new Reserve("sku-3"), IdempotencyKey.of("k-reserve-3"));
      } catch (RuntimeException expected) {
        // dead-lettered by the stock bus
      }
      failing.set(false);
      var entry = dlq.all().getFirst();

      var overDecorator = runner(new org.streamrune.test.FaultInjectingCommandBus(orders), false);

      assertThat(overDecorator.retry(entry.commandId())).isEqualTo(RetryOutcome.NOT_ROUTED);
      assertThat(dlq.all())
          .singleElement()
          .satisfies(e -> assertThat(e.dlqAttempts()).isEqualTo(entry.dlqAttempts()));
    }
  }
}
