package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.MutableClock;

/**
 * A compensation of three commands: one is executed, one is rejected by its aggregate for good, one
 * meets a service that is down for a while. The last one is executed once the service is back, the
 * first one is not executed again, and the episode then ends {@code FAILED}.
 */
class SagaPartlyRejectedCompensationTest {

  private static final SagaType TYPE = SagaType.of("order");
  private static final SagaId SAGA = SagaId.of("order-1");

  record CancelShipment(String id) implements Command {}

  record RefundPayment(String id) implements Command {}

  record ReleaseStock(String id) implements Command {}

  record OrderState(SagaStatus status) implements SagaState {}

  static final class OrderSaga implements SagaDecider<OrderState> {
    @Override
    public SagaType sagaType() {
      return TYPE;
    }

    @Override
    public Class<OrderState> stateType() {
      return OrderState.class;
    }

    @Override
    public OrderState initialState(SagaId sagaId) {
      return new OrderState(SagaStatus.STARTED);
    }

    @Override
    public OrderState evolve(OrderState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(OrderState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        OrderState state, Throwable failure, SagaCommand failedCommand) {
      return List.of(
          SagaCommand.of(new ReleaseStock("1"), AggregateId.of("stock-1")),
          SagaCommand.of(new CancelShipment("1"), AggregateId.of("shipment-1")),
          SagaCommand.of(new RefundPayment("1"), AggregateId.of("payment-1")));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofHours(1));
    }
  }

  /** Executes a keyed command once; a rejected or failed one stores nothing under its key. */
  static final class Bus implements CommandBus {
    final List<Command> executed = new ArrayList<>();
    final List<Command> offered = new ArrayList<>();
    private final Set<IdempotencyKey> keys = new HashSet<>();
    boolean shipmentLeft;
    Supplier<RuntimeException> paymentFailure;

    @Override
    public boolean supportsIdempotentExecution() {
      return true;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      throw new UnsupportedOperationException("use keyed execute");
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      offered.add(command);
      if (command instanceof CancelShipment && shipmentLeft) {
        throw new DomainException("the shipment has left");
      }
      if (command instanceof RefundPayment && paymentFailure != null) {
        throw paymentFailure.get();
      }
      if (keys.add(key)) {
        executed.add(command);
      }
      return new CommandResult(
          List.of(),
          StreamId.of(AggregateType.of("order"), AggregateId.of("1")),
          Version.initial(),
          List.of());
    }
  }

  private final MutableClock clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
  private final InMemorySagaStore store = new InMemorySagaStore(clock);
  private final Bus bus = new Bus();
  private final SagaTimeoutRunner<OrderState> timeouts =
      SagaTimeoutRunner.<OrderState>builder()
          .decider(new OrderSaga())
          .sagaStore(store)
          .commandBus(bus)
          .stepLock(new SagaStepLock())
          .clock(clock)
          .build();

  private void theDeadlinePassesWhilePaymentsFailWith(Supplier<RuntimeException> failure) {
    store.create(SAGA, TYPE, new OrderState(SagaStatus.RUNNING), SagaStatus.RUNNING);
    bus.paymentFailure = failure;
    clock.advance(Duration.ofHours(2));
    timeouts.pollOnce();
  }

  private SagaStatus status() {
    return store.load(SAGA, TYPE, OrderState.class).orElseThrow().status();
  }

  /** The saga reaches its deadline during the outage; polls go on after it. */
  private SagaStatus statusAfterTheOutage() {
    theDeadlinePassesWhilePaymentsFailWith(
        () -> new CircuitBreakerOpenException("the payment service is down"));

    bus.paymentFailure = null;
    for (int i = 0; i < 3; i++) {
      clock.advance(Duration.ofHours(2));
      timeouts.pollOnce();
    }
    return status();
  }

  @Test
  void theRefundIsExecutedAfterTheOutage() {
    var status = statusAfterTheOutage();

    assertThat(bus.executed).as("status %s", status).contains(new RefundPayment("1"));
  }

  @Test
  void theRefundIsExecutedAfterTheOutageAlsoWhenTheCancellationIsRejected() {
    bus.shipmentLeft = true;

    var status = statusAfterTheOutage();

    assertThat(bus.executed).as("status %s", status).contains(new RefundPayment("1"));
  }

  @Test
  void theEpisodeEndsFailedOnceOnlyTheRejectionIsLeft_andNothingIsExecutedTwice() {
    bus.shipmentLeft = true;

    assertThat(statusAfterTheOutage()).isEqualTo(SagaStatus.FAILED);

    assertThat(bus.executed).containsExactly(new ReleaseStock("1"), new RefundPayment("1"));
    assertThat(bus.offered)
        .as("each re-drive offers the whole list again, until the episode ends")
        .containsExactly(
            new ReleaseStock("1"),
            new CancelShipment("1"),
            new RefundPayment("1"),
            new ReleaseStock("1"),
            new CancelShipment("1"),
            new RefundPayment("1"));
  }

  @Test
  void anOutageThatOutlastsTheSweeperFaultsTheSaga_andTheResumeEndsItFailed() {
    bus.shipmentLeft = true;
    theDeadlinePassesWhilePaymentsFailWith(() -> new IllegalStateException("payment timed out"));
    assertThat(status()).isEqualTo(SagaStatus.COMPENSATING);
    var runner = runner();
    var sweeper =
        SagaCompensationRetrySweeper.<OrderState>builder()
            .sagaRunner(runner)
            .sagaStore(store)
            .retryInterval(Duration.ofMinutes(1))
            .giveUpAfter(Duration.ofHours(1))
            .clock(clock)
            .build();

    for (int i = 0; i < 4; i++) {
      clock.advance(Duration.ofMinutes(30));
      sweeper.sweepOnce();
    }

    assertThat(status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(bus.executed).containsExactly(new ReleaseStock("1"));

    bus.paymentFailure = null;
    replayer(runner).resumeFaulted(SAGA);

    assertThat(status()).isEqualTo(SagaStatus.FAILED);
    assertThat(bus.executed).containsExactly(new ReleaseStock("1"), new RefundPayment("1"));
  }

  private SagaRunner<OrderState> runner() {
    return SagaRunner.<OrderState>builder()
        .decider(new OrderSaga())
        .startWhen(event -> false)
        .extractSagaId(event -> SAGA)
        .correlateByEventData((stream, event) -> Optional.empty())
        .sagaStore(store)
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(store))
        .commandBus(bus)
        .clock(clock)
        .parallelism(1)
        .forwardFence(false) // the bus stores nothing
        .build();
  }

  private SagaDeadLetterReplayer replayer(SagaRunner<OrderState> runner) {
    return SagaDeadLetterReplayer.builder()
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(store))
        .sagaStore(store)
        .eventStore(new InMemoryEventStore(SimpleEventTypeRegistry.builder().build()))
        .sagaRunner(runner)
        .clock(clock)
        .build();
  }
}
