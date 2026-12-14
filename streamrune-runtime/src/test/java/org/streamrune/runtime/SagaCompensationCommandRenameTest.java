package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.ORDERS;
import static org.streamrune.runtime.NamingQuarantineFixtures.PAYMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.SAGA_TYPE;
import static org.streamrune.runtime.NamingQuarantineFixtures.SHIPMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandNames;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.runtime.NamingQuarantineFixtures.Emit;
import org.streamrune.runtime.NamingQuarantineFixtures.FlowState;
import org.streamrune.runtime.NamingQuarantineFixtures.OrderPlaced;
import org.streamrune.runtime.NamingQuarantineFixtures.PaymentRefunded;
import org.streamrune.runtime.NamingQuarantineFixtures.PlaceOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.RefundPayment;
import org.streamrune.runtime.NamingQuarantineFixtures.ReserveStock;
import org.streamrune.runtime.NamingQuarantineFixtures.ShipOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.test.FaultInjectingCommandBus;

/**
 * A compensation command class renamed while its episode is open. Release N commits the
 * compensation command and loses the connection before the terminal write; release N+1 renamed the
 * class without keeping its stored name, so its key's row is recorded under a name it does not
 * know: the compensation is re-driven and counted, faulted at the give-up horizon, and {@code
 * resumeFaulted} completes it once a release pins the name, with the refund decided once.
 */
class SagaCompensationCommandRenameTest {

  /** RefundPayment after its rename. */
  public record IssueRefund(String id) implements Command {}

  /** The fixtures' flow, compensating with the class of its release. */
  static final class Flow implements SagaOrchestrator<FlowState>, SagaDecider<FlowState> {
    final boolean renamed;

    Flow(boolean renamed) {
      this.renamed = renamed;
    }

    @Override
    public SagaType sagaType() {
      return SAGA_TYPE;
    }

    @Override
    public Class<FlowState> stateType() {
      return FlowState.class;
    }

    @Override
    public FlowState initialState(SagaId sagaId) {
      return new FlowState(SagaStatus.STARTED, sagaId.value().substring("saga-".length()), false);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return event.event() instanceof OrderPlaced;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return sagaId(((OrderPlaced) event.event()).id());
    }

    @Override
    public FlowState evolve(FlowState state, EventEnvelope event) {
      return event.event() instanceof OrderPlaced p
          ? new FlowState(SagaStatus.RUNNING, p.id(), p.express())
          : state;
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      if (state.status() != SagaStatus.RUNNING || !(event.event() instanceof OrderPlaced)) {
        return List.of();
      }
      AggregateId id = AggregateId.of(state.id());
      return List.of(
          SagaCommand.of(new ReserveStock(state.id()), id),
          SagaCommand.of(new ShipOrder(state.id(), false), id));
    }

    @Override
    public List<SagaCommand> compensate(FlowState state, Throwable failure, SagaCommand failed) {
      Command refund = renamed ? new IssueRefund(state.id()) : new RefundPayment(state.id());
      return List.of(SagaCommand.of(refund, AggregateId.of(state.id())));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofMinutes(5));
    }
  }

  record Release(
      VirtualThreadCommandBus bus,
      SagaRunner<FlowState> runner,
      SagaCompensationRetrySweeper<FlowState> sweeper,
      SagaDeadLetterReplayer replayer) {}

  private static final Emit<IssueRefund> ISSUE = new Emit<>(c -> new PaymentRefunded(c.id()));

  static Release release(World w, boolean renamed, CommandNames names, boolean loseConnection) {
    var builder =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(FIXED)
            .eventStore(w.events)
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .objectMapper(new ObjectMapper())
            .deadLetterQueue(w.deadLetters)
            .commandInbox(w.inbox)
            .clock(w.clock)
            .commandNames(names)
            .register(ORDERS, PlaceOrder.class, c -> AggregateId.of(c.id()), w.deciders.place)
            .register(STOCK, ReserveStock.class, c -> AggregateId.of(c.id()), w.deciders.reserve)
            .register(SHIPMENTS, ShipOrder.class, c -> AggregateId.of(c.id()), w.deciders.ship);
    if (renamed) {
      builder.register(PAYMENTS, IssueRefund.class, c -> AggregateId.of(c.id()), ISSUE);
    } else {
      builder.register(
          PAYMENTS, RefundPayment.class, c -> AggregateId.of(c.id()), w.deciders.refund);
    }
    VirtualThreadCommandBus bus = builder.build();
    CommandBus sagaBus =
        !loseConnection
            ? bus
            : new FaultInjectingCommandBus(bus) {
              @Override
              public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
                CommandResult result = super.execute(command, key);
                if (command instanceof RefundPayment) {
                  throw new EventStoreException("connection lost after the commit");
                }
                return result;
              }
            };
    var flow = new Flow(renamed);
    SagaRunner<FlowState> runner =
        SagaRunner.<FlowState>builder()
            .orchestrator(flow)
            .sagaStore(w.sagas)
            .commandBus(sagaBus)
            .sagaDeadLetterStore(w.sagaDeadLetters)
            .clock(w.clock)
            .build();
    var sweeper =
        SagaCompensationRetrySweeper.<FlowState>builder()
            .sagaRunner(runner)
            .sagaStore(w.sagas)
            .leadership(SubscriptionLeadership.NOOP)
            .retryInterval(Duration.ofSeconds(30))
            .giveUpAfter(Duration.ofHours(1))
            .clock(w.clock)
            .build();
    var replayer =
        SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(w.sagaDeadLetters)
            .sagaStore(w.sagas)
            .eventStore(w.events)
            .sagaRunner(runner)
            .inboxRetentionMaxAge(Duration.ofDays(7))
            .clock(w.clock)
            .build();
    return new Release(bus, runner, sweeper, replayer);
  }

  static void deliver(World w, Release r) {
    List<EventEnvelope> page =
        new ArrayList<>(w.events.readGlobalStream(GlobalOffset.of(w.checkpoint), 100));
    if (!page.isEmpty()) {
      r.runner().asEventListener().onEvents(page);
      w.checkpoint = page.getLast().globalOffset().value();
    }
  }

  @Test
  void aRenamedCompensationCommandIsFaultedAtTheHorizonAndCompletedOnceThePinIsDeployed() {
    World w = new World();
    w.deciders.rejectShipping = true;

    Release n = release(w, false, CommandNames.builder().build(), true);
    n.bus().execute(new PlaceOrder("a", false));
    deliver(w, n);
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPENSATING);
    assertThat(w.stored(PAYMENTS, "a")).containsExactly("PaymentRefunded");
    var compensationKey =
        SagaCommandDispatch.episodeCompensationKey(
            SAGA_TYPE, sagaId("a"), w.row("a").episodeVersion(), 0);
    assertThat(w.inbox.find(compensationKey).orElseThrow().commandType())
        .isEqualTo("RefundPayment");
    n.bus().close();

    Release n1 = release(w, true, CommandNames.builder().build(), false);
    w.clock.advance(Duration.ofSeconds(31));
    n1.sweeper().sweepOnce();
    assertThat(w.row("a").status())
        .as("re-driven, still compensating")
        .isEqualTo(SagaStatus.COMPENSATING);
    w.clock.advance(Duration.ofMinutes(61));
    n1.sweeper().sweepOnce();
    assertThat(w.row("a").status())
        .as("faulted at the give-up horizon")
        .isEqualTo(SagaStatus.FAULTED);
    assertThat(n1.replayer().resumeFaulted(sagaId("a")).toString()).isEqualTo("NO_PROGRESS");
    assertThat(ISSUE.decisions.get()).isZero();
    n1.bus().close();

    Release pinned =
        release(
            w,
            true,
            CommandNames.builder().name("RefundPayment", IssueRefund.class).build(),
            false);
    assertThat(pinned.replayer().resumeFaulted(sagaId("a")).toString()).isEqualTo("RESUMED");
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPENSATED);
    assertThat(w.stored(PAYMENTS, "a")).containsExactly("PaymentRefunded");
    assertThat(w.deciders.refund.decisions.get()).as("the refund decided once").isEqualTo(1);
    assertThat(ISSUE.decisions.get()).isZero();
    assertThat(w.entries("a")).isEmpty();
    assertThat(w.deadLetters.all()).isEmpty();
    pinned.bus().close();
  }
}
