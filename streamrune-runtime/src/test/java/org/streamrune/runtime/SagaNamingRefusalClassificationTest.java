package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.runtime.NamingQuarantineFixtures.BROKEN;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.SagaCommandDispatch.ForwardVerdict.COMPENSATE;
import static org.streamrune.runtime.SagaCommandDispatch.ForwardVerdict.QUARANTINE;
import static org.streamrune.runtime.SagaCommandDispatch.ForwardVerdict.RETRY_LATER;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventSchemaAheadException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.ReservedCorrelationIdException;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.runtime.NamingQuarantineFixtures.ExpressShipped;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.ShipOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.runtime.SagaCommandDispatch.CompensationOutcome;
import org.streamrune.test.FaultInjectingCommandBus;

/**
 * The verdicts on a naming or registration refusal: the saga forward classifier quarantines it
 * whatever else its cause chain carries, the compensation classifier retries it and counts the
 * attempt, and the command bus raises every form of it as an {@link
 * UnregisteredEventClassException} before anything is written — dead-lettered for a request, not
 * counted by the circuit breaker.
 */
class SagaNamingRefusalClassificationTest {

  private static final UnregisteredEventClassException UNNAMED =
      UnregisteredEventClassException.forEvent(ExpressShipped.class);

  private static final UnknownEventTypeException UNKNOWN =
      new UnknownEventTypeException("event type", "ShipmentOpened", List.of("OrderShipped"));

  @Test
  void aNamingRefusalAnywhereInTheChainIsQuarantined() {
    assertThat(SagaCommandDispatch.forwardVerdict(UNNAMED)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.forwardVerdict(UNKNOWN)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.forwardVerdict(new EventStoreException("wrapped", UNKNOWN)))
        .isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.forwardVerdict(new IllegalArgumentException("outer", UNNAMED)))
        .as("a naming refusal outranks permanent evidence")
        .isEqualTo(QUARANTINE);
    DomainException rejected = new DomainException("rejected");
    rejected.initCause(UNKNOWN);
    assertThat(SagaCommandDispatch.forwardVerdict(rejected)).isEqualTo(QUARANTINE);
    CircuitBreakerOpenException open = new CircuitBreakerOpenException("open");
    open.initCause(new EventStoreException("x", UNNAMED));
    assertThat(SagaCommandDispatch.forwardVerdict(open))
        .as("and every retry-later marker")
        .isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.isRetryLater(UNNAMED)).isFalse();
  }

  @Test
  void theOtherVerdictsAreThoseOfTheRetryLaterSetAndTheCompensateDefault() {
    assertThat(SagaCommandDispatch.forwardVerdict(new CircuitBreakerOpenException("open")))
        .isEqualTo(RETRY_LATER);
    assertThat(
            SagaCommandDispatch.forwardVerdict(
                new IllegalArgumentException("bad", new CircuitBreakerOpenException("open"))))
        .as("permanent evidence outranks a retry-later marker")
        .isEqualTo(COMPENSATE);
    assertThat(SagaCommandDispatch.forwardVerdict(new IllegalStateException("bug")))
        .isEqualTo(COMPENSATE);
  }

  @Test
  void theOutermostNamingRefusalIsTheOneTheEntryRecords() {
    UnregisteredEventClassException outer =
        new UnregisteredEventClassException(
            ExpressShipped.class,
            "read back as another class",
            new UnknownEventTypeException(
                "event type", "express.shipped", List.of("OrderShipped")));
    assertThat(SagaCommandDispatch.namingRefusal(new EventStoreException("x", outer)))
        .isSameAs(outer);
    assertThat(SagaCommandDispatch.namingRefusal(new IllegalStateException("x"))).isNull();
  }

  @Test
  void aCompensationRefusedForANameIsRetriedAndCounted() {
    assertThat(SagaCommandDispatch.compensationVerdict(UNNAMED))
        .isEqualTo(CompensationOutcome.RETRY);
    assertThat(SagaCommandDispatch.compensationVerdict(UNKNOWN))
        .isEqualTo(CompensationOutcome.RETRY);
    assertThat(SagaCommandDispatch.compensationVerdict(new DomainException("no")))
        .isEqualTo(CompensationOutcome.FAILED);
    assertThat(SagaCommandDispatch.compensationVerdict(new ReservedCorrelationIdException()))
        .isEqualTo(CompensationOutcome.RETRY);
    assertThat(SagaCommandDispatch.compensationVerdict(new CircuitBreakerOpenException("open")))
        .isEqualTo(CompensationOutcome.RETRY_REFUSED);
    assertThat(
            SagaCommandDispatch.compensationVerdict(
                new EventSchemaAheadException("ahead", new EventType("X"), 2, 1)))
        .isEqualTo(CompensationOutcome.RETRY_REFUSED);
    assertThat(SagaCommandDispatch.compensationVerdict(new EventStoreException("blip")))
        .isEqualTo(CompensationOutcome.RETRY);
  }

  @Test
  void anEpisodeWhoseCompensationIsRefusedForANameStaysCompensatingAsAnAttempt() {
    World w = new World();
    Node node = w.node(BROKEN);
    CommandBus refusing =
        new FaultInjectingCommandBus(node.bus()) {
          @Override
          public <C extends org.streamrune.core.Command> CommandResult execute(
              C command, IdempotencyKey key) {
            throw UnregisteredEventClassException.forEvent(ExpressShipped.class);
          }
        };
    SagaOrigin origin =
        SagaOrigin.dispatchedBy(NamingQuarantineFixtures.SAGA_TYPE, SagaId.of("saga-c"));

    CompensationOutcome outcome =
        SagaCommandDispatch.compensateAndClassify(
            List.of(SagaCommand.of(new ShipOrder("c", true), AggregateId.of("c"))),
            refusing,
            origin,
            EventId.of("evt-c"),
            i -> IdempotencyKey.of("comp-c-" + i),
            LoggerFactory.getLogger(SagaNamingRefusalClassificationTest.class));

    assertThat(outcome).isEqualTo(CompensationOutcome.RETRY);
  }

  @Test
  void aRequestWhoseEventHasNoNameIsDeadLetteredAndNotCountedByTheBreaker() {
    World w = new World();
    Node node = w.node(BROKEN);

    assertThatThrownBy(() -> node.bus().execute(new ShipOrder("r", true)))
        .isInstanceOf(CommandDeadLetteredException.class)
        .cause()
        .isInstanceOf(UnregisteredEventClassException.class)
        .satisfies(
            failure ->
                assertThat(CommandFailureClassification.BREAKER_ELIGIBLE.test(failure)).isFalse());
    assertThat(w.deadLetters.all())
        .singleElement()
        .satisfies(
            entry ->
                assertThat(entry.errorType())
                    .isEqualTo(UnregisteredEventClassException.class.getName()));
    assertThat(w.stored(NamingQuarantineFixtures.SHIPMENTS, "r")).isEmpty();
  }

  @Test
  void aRequestWhoseEventClassTheRegistryCannotNameFailsAsAnUnnamedEvent() {
    World w = new World();
    Node node = w.node(new NamingQuarantineFixtures.CannotNameExpress(FIXED));

    assertThatThrownBy(
            () -> node.bus().execute(new ShipOrder("r", true), IdempotencyKey.of("ship-r")))
        .isInstanceOf(CommandDeadLetteredException.class)
        .cause()
        .isInstanceOf(UnregisteredEventClassException.class)
        .hasMessageContaining("cannot name " + ExpressShipped.class.getName())
        .hasCauseInstanceOf(UnsupportedOperationException.class)
        .satisfies(
            failure ->
                assertThat(CommandFailureClassification.BREAKER_ELIGIBLE.test(failure)).isFalse());
    assertThat(w.inbox.find(IdempotencyKey.of("ship-r"))).as("nothing written").isEmpty();
    assertThat(w.stored(NamingQuarantineFixtures.SHIPMENTS, "r")).isEmpty();

    node.bus().execute(new ShipOrder("s", false));
    assertThat(w.stored(NamingQuarantineFixtures.SHIPMENTS, "s"))
        .as("the classes the registry names are stored")
        .containsExactly("OrderShipped");
  }

  @Test
  void aRequestWhoseEventNameTheStoreDoesNotKnowFailsWithTheStoresRefusal() {
    World w = new World(FIXED);
    Node node = w.node(NamingQuarantineFixtures.registry(false, true, true));

    assertThatThrownBy(
            () -> node.bus().execute(new ShipOrder("r", true), IdempotencyKey.of("ship-r")))
        .isInstanceOf(CommandDeadLetteredException.class)
        .cause()
        .as("the store's refusal reaches the caller as the store raised it")
        .isInstanceOf(UnknownEventTypeException.class)
        .hasMessageContaining("'express.shipped'")
        .satisfies(
            failure ->
                assertThat(CommandFailureClassification.BREAKER_ELIGIBLE.test(failure)).isFalse());
    assertThat(w.deadLetters.all())
        .singleElement()
        .satisfies(
            entry ->
                assertThat(entry.errorType()).isEqualTo(UnknownEventTypeException.class.getName()));
    assertThat(w.inbox.find(IdempotencyKey.of("ship-r"))).as("nothing written").isEmpty();
    assertThat(w.stored(NamingQuarantineFixtures.SHIPMENTS, "r")).isEmpty();

    node.bus().execute(new ShipOrder("s", false));
    assertThat(w.stored(NamingQuarantineFixtures.SHIPMENTS, "s")).containsExactly("OrderShipped");
  }

  /**
   * A mixed chain: a naming refusal under an {@link IllegalArgumentException}, itself under a
   * retry-later marker. A quarantine member at any depth gives the quarantine verdict.
   */
  @Test
  void aNamingRefusalUnderPermanentAndRetryLaterEvidenceIsQuarantined() {
    IllegalArgumentException permanent =
        new IllegalArgumentException(
            "rejected",
            new EventStoreException(
                "store",
                new UnknownEventTypeException("event type", "Gone", List.of("OrderShipped"))));
    CircuitBreakerOpenException open = new CircuitBreakerOpenException("open");
    open.initCause(permanent);

    assertThat(SagaCommandDispatch.forwardVerdict(open)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.forwardVerdict(permanent)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.compensationVerdict(open)).isEqualTo(CompensationOutcome.RETRY);
  }
}
