package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.ReservedCorrelationIdException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;

/**
 * Compiles and runs the samples of {@code docs/guide/testing.md}, <i>Testing a listener that
 * dispatches commands</i>; when one changes, change the other.
 */
class ListenerGuideSamplesTest {

  record CapturePayment(String paymentId) implements Command {}

  record PaymentInitiated(String paymentId) implements DomainEvent {}

  record PaymentCaptured(String paymentId) implements DomainEvent {}

  record PaymentState() implements AggregateState {}

  static final class PaymentDecider
      implements Decider<CapturePayment, PaymentState, PaymentCaptured> {
    @Override
    public PaymentState initialState() {
      return new PaymentState();
    }

    @Override
    public List<PaymentCaptured> decide(CapturePayment command, PaymentState state) {
      return List.of(new PaymentCaptured(command.paymentId()));
    }

    @Override
    public PaymentState evolve(PaymentState state, PaymentCaptured event) {
      return state;
    }
  }

  static final class OrderSaga {
    static final SagaType TYPE = SagaType.of("order-saga");
  }

  static final AggregateType PAYMENT = AggregateType.of("payment");

  static EventListener capturingListener(CommandBus commandBus) {
    return events -> {
      for (EventEnvelope event : events) {
        if (event.event() instanceof PaymentInitiated initiated) {
          StreamRuneContext.continuing(event)
              .run(
                  () ->
                      commandBus.execute(
                          new CapturePayment(initiated.paymentId()),
                          IdempotencyKey.of("capture:" + event.metadata().eventId().value())));
        }
      }
    };
  }

  static EventEnvelope initiated(StreamId payment) {
    return SagaEnvelopes.causedBy(
        OrderSaga.TYPE, SagaId.of("order-saga-42"), payment, new PaymentInitiated("pay-1"));
  }

  @Test
  void aListenerCapturesAPaymentTheOrderSagaInitiated_onceForTwoDeliveries() {
    EventTypeRegistry paymentTypes =
        SimpleEventTypeRegistry.builder()
            .registerEvent(PaymentInitiated.class)
            .registerEvent(PaymentCaptured.class)
            .build();
    StreamId payment = StreamId.of(PAYMENT, AggregateId.of("pay-1"));

    var inbox = new InMemoryCommandInbox();
    var eventStore = new InMemoryEventStore(paymentTypes).withCommandInbox(inbox);
    CommandBus commandBus =
        InMemoryCommandBus.builder()
            .eventStore(eventStore)
            .commandInbox(inbox)
            .register(
                new InMemoryCommandBus.DeciderRegistration<>(
                    PAYMENT,
                    CapturePayment.class,
                    c -> AggregateId.of(c.paymentId()),
                    new PaymentDecider()))
            .build();
    EventListener processManager = capturingListener(commandBus);
    EventEnvelope initiated = initiated(payment);

    processManager.onEvents(List.of(initiated));
    processManager.onEvents(List.of(initiated));

    assertEquals(1, eventStore.load(payment).events().size());
    EventMetadata captured = eventStore.load(payment).events().getLast().metadata();
    assertEquals(SagaId.of("order-saga-42"), captured.sagaOrigin().sagaId());
    assertEquals(1, captured.sagaOrigin().hop());
    assertEquals(CausationId.of(initiated.metadata().eventId().value()), captured.causationId());
  }

  static final class RecordingCommandBus implements CommandBus {
    final List<Command> executed = new ArrayList<>();

    @Override
    public boolean supportsIdempotentExecution() {
      return true;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      return execute(command, null);
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      StreamRuneContext.requireNoForeignReservedCorrelationId();
      executed.add(command);
      return new CommandResult(List.of(), null, null, null);
    }
  }

  @Test
  void theRecordingDoubleRecordsAContinuation_andRefusesACopiedReservedId() {
    var bus = new RecordingCommandBus();
    EventEnvelope initiated = initiated(StreamId.of(PAYMENT, AggregateId.of("pay-1")));

    capturingListener(bus).onEvents(List.of(initiated));
    assertEquals(List.of(new CapturePayment("pay-1")), bus.executed);
    assertTrue(bus.supportsIdempotentExecution());

    var copied =
        new StreamRuneContext.RequestContext(
            null,
            null,
            initiated.metadata().correlationId(),
            initiated.metadata().timestamp(),
            Map.of());
    assertThrows(
        ReservedCorrelationIdException.class,
        () ->
            ScopedValue.where(StreamRuneContext.CURRENT, copied)
                .run(() -> bus.execute(new CapturePayment("pay-2"))));
    assertEquals(1, bus.executed.size());
  }
}
