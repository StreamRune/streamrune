package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;

/**
 * Compiles and runs the samples of {@code docs/guide/testing.md} on {@link SagaFixture} and on
 * {@link InMemoryOutboxStore}; when one changes, change the other.
 */
class TestKitGuideSamplesTest {

  record OrderPlaced(String orderId) implements DomainEvent {}

  record StockReserved(String orderId) implements DomainEvent {}

  record ReserveStock(String orderId) implements Command {}

  record ChargePayment(String orderId) implements Command {}

  record ReleaseStock(String orderId) implements Command {}

  static final class OrderSaga {
    record State(SagaStatus status, String orderId) implements SagaState {}

    static Optional<SagaId> sagaOf(String orderId) {
      return orderId.isBlank() ? Optional.empty() : Optional.of(SagaId.of("order-saga-" + orderId));
    }
  }

  static final class OrderSagaDecider implements SagaDecider<OrderSaga.State> {
    @Override
    public SagaType sagaType() {
      return SagaType.of("order-saga");
    }

    @Override
    public Class<OrderSaga.State> stateType() {
      return OrderSaga.State.class;
    }

    @Override
    public OrderSaga.State initialState(SagaId sagaId) {
      return new OrderSaga.State(SagaStatus.STARTED, null);
    }

    @Override
    public OrderSaga.State evolve(OrderSaga.State state, EventEnvelope event) {
      return event.event() instanceof OrderPlaced placed
          ? new OrderSaga.State(SagaStatus.RUNNING, placed.orderId())
          : state;
    }

    @Override
    public List<SagaCommand> handle(OrderSaga.State state, EventEnvelope event) {
      return switch (event.event()) {
        case OrderPlaced e -> List.of(command(new ReserveStock(e.orderId()), e.orderId()));
        case StockReserved e -> List.of(command(new ChargePayment(e.orderId()), e.orderId()));
        default -> List.of();
      };
    }

    @Override
    public List<SagaCommand> compensate(
        OrderSaga.State state, Throwable failure, SagaCommand failed) {
      return List.of(command(new ReleaseStock(state.orderId()), state.orderId()));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofMinutes(30));
    }

    private static SagaCommand command(Command command, String orderId) {
      return SagaCommand.of(command, AggregateId.of(orderId));
    }
  }

  private static SagaFixture<OrderSaga.State> orderSagaFixture() {
    var decider = new OrderSagaDecider();
    return SagaFixture.of(
            OrderSaga.State.class,
            builder ->
                builder
                    .decider(decider)
                    .startWhen(
                        event ->
                            event.event() instanceof OrderPlaced e
                                && OrderSaga.sagaOf(e.orderId()).isPresent())
                    .extractSagaId(
                        event ->
                            OrderSaga.sagaOf(((OrderPlaced) event.event()).orderId())
                                .orElseThrow()))
        .withTimeouts(builder -> builder.decider(decider));
  }

  @Test
  void theOrderSagaReleasesTheStockWhenItsDeadlinePasses() {
    SagaFixture<OrderSaga.State> saga = orderSagaFixture();
    StreamId order = StreamId.of(AggregateType.of("order"), AggregateId.of("1"));
    SagaId orderSaga = OrderSaga.sagaOf("1").orElseThrow();

    saga.when(order, new OrderPlaced("1"))
        .expectCommands(new ReserveStock("1"))
        .expectState(orderSaga, state -> state.status() == SagaStatus.RUNNING)
        .replyingTo(orderSaga, new StockReserved("1"))
        .expectCommands(new ChargePayment("1"))
        .advance(Duration.ofMinutes(31))
        .runTimeouts()
        .expectCommands(new ReleaseStock("1"))
        .expectStatus(orderSaga, SagaStatus.COMPENSATED);
  }

  @Test
  void aCrashAfterTheFirstWriteConvergesOnRedelivery() {
    SagaFixture<OrderSaga.State> saga = orderSagaFixture();
    StreamId order = StreamId.of(AggregateType.of("order"), AggregateId.of("1"));
    SagaId orderSaga = OrderSaga.sagaOf("1").orElseThrow();

    saga.sagaStoreFaults().crashAfter("createGenesisPending");
    assertThrows(InjectedFaultException.class, () -> saga.when(order, new OrderPlaced("1")));
    saga.redeliver()
        .expectCommands(new ReserveStock("1"))
        .expectStatus(orderSaga, SagaStatus.RUNNING);
  }

  private static OutboxEntry orderPlacedEntry() {
    return OutboxEntry.pending(
        OutboxEntryId.of("entry-1"),
        "{\"orderId\":\"1\"}",
        "OrderPlaced",
        StreamId.of(AggregateType.of("order"), AggregateId.of("1")));
  }

  @Test
  void anEntryMarkedForRetryIsPendingAgainOnceTheClockReachesItsTime() {
    var clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
    var outbox = new InMemoryOutboxStore(clock);
    outbox.save(orderPlacedEntry());

    OutboxEntry claimed = outbox.loadPending(10).getFirst();
    outbox.markRetry(claimed.id(), 1, "timeout", Duration.ofSeconds(5), outbox.claimedBy());
    assertTrue(outbox.loadPending(10).isEmpty());

    clock.advance(Duration.ofSeconds(5));
    assertEquals(1, outbox.loadPending(10).size());
  }

  @Test
  void aFaultScheduleAndAnOverrideFailOneCall() {
    var failingDelivery =
        new FaultInjectingOutboxStore(
            new InMemoryOutboxStore(), FaultSchedule.none().failOnce("markDelivered"));
    var customised =
        new FaultInjectingOutboxStore(new InMemoryOutboxStore()) {
          @Override
          public boolean markDelivered(OutboxEntryId id, String claimedBy) {
            throw new IllegalStateException("simulated crash after the publish");
          }
        };

    for (var store : List.of(failingDelivery, customised)) {
      store.save(orderPlacedEntry());
      OutboxEntryId id = store.loadPending(10).getFirst().id();
      Class<? extends RuntimeException> failure =
          store == failingDelivery ? InjectedFaultException.class : IllegalStateException.class;
      assertThrows(failure, () -> store.markDelivered(id, store.claimedBy()));
    }
  }
}
