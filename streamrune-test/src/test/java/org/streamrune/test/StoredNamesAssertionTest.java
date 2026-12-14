package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.SagaType;

class StoredNamesAssertionTest {

  record ShipOrder(String id) implements Command {}

  record Dispatch(String id) implements Command {}

  record CancelOrder(String id) implements Command {}

  record OrderShipped(String id) implements DomainEvent {}

  record ParcelSent(String id) implements DomainEvent {}

  record OrderState(int n) implements AggregateState {}

  record FulfillmentState(SagaStatus status) implements SagaState {}

  /** A saga that declares {@code name}. */
  record NamedSaga(SagaType sagaType) implements SagaDecider<FulfillmentState> {
    @Override
    public Class<FulfillmentState> stateType() {
      return FulfillmentState.class;
    }

    @Override
    public FulfillmentState initialState(SagaId sagaId) {
      return new FulfillmentState(SagaStatus.STARTED);
    }

    @Override
    public FulfillmentState evolve(
        FulfillmentState state, org.streamrune.core.EventEnvelope event) {
      return state;
    }

    @Override
    public java.util.List<SagaCommand> handle(
        FulfillmentState state, org.streamrune.core.EventEnvelope event) {
      return java.util.List.of();
    }
  }

  @TempDir Path dir;

  private static final CommandTypeRegistry RELEASE_N =
      SimpleCommandTypeRegistry.builder().registerCommand(ShipOrder.class).build();

  private static final EventTypeRegistry EVENTS =
      SimpleEventTypeRegistry.builder()
          .registerEvent(OrderShipped.class)
          .registerState(OrderState.class)
          .build();

  private Path file(String content) throws IOException {
    return Files.writeString(dir.resolve("stored-names.txt"), content);
  }

  @Test
  void theRenderedFileMatchesTheRegistriesItWasRenderedFor() throws IOException {
    String rendered =
        StoredNamesAssertion.of(dir.resolve("x")).commands(RELEASE_N).events(EVENTS).render();

    assertEquals(
        "# Stored names: a line per name this application writes.\n"
            + "command ShipOrder\n"
            + "event OrderShipped\n"
            + "state OrderState\n",
        rendered);
    Path names = file(rendered);
    assertDoesNotThrow(
        () -> StoredNamesAssertion.of(names).commands(RELEASE_N).events(EVENTS).assertMatches());
  }

  @Test
  void aRenameWithoutThePinFailsNamingThePinThatFixesIt() throws IOException {
    Path names = file("command ShipOrder\n");
    CommandTypeRegistry renamed =
        SimpleCommandTypeRegistry.builder().registerCommand(Dispatch.class).build();

    var failure =
        assertThrows(
            AssertionError.class,
            () -> StoredNamesAssertion.of(names).commands(renamed).assertMatches());

    String literal = Dispatch.class.getCanonicalName() + ".class";
    assertTrue(
        failure
            .getMessage()
            .contains(
                "Command name 'ShipOrder' is in the names file and no registered class answers to"
                    + " it: what is stored under it would not be read. If its class was renamed,"
                    + " keep the stored name: CommandNames.name(\"ShipOrder\", "
                    + literal
                    + "), or CommandNames.alias(\"ShipOrder\", "
                    + literal
                    + ") beside its new name"),
        failure.getMessage());
    assertTrue(
        failure
            .getMessage()
            .contains(
                "Command name 'Dispatch' of "
                    + literal
                    + " is written and not in the names file: if the class is new, add the line"
                    + " 'command Dispatch'; if it was renamed, pin its stored name (see above)"),
        failure.getMessage());
  }

  @Test
  void aRenameWithThePinOrAnAliasMatches() throws IOException {
    Path names = file("command ShipOrder\n");
    var pinned =
        SimpleCommandTypeRegistry.builder().registerCommand("ShipOrder", Dispatch.class).build();
    assertDoesNotThrow(() -> StoredNamesAssertion.of(names).commands(pinned).assertMatches());

    Path both = file("command ShipOrder\ncommand Dispatch\n");
    var aliased =
        SimpleCommandTypeRegistry.builder()
            .registerCommand(Dispatch.class)
            .registerCommandAlias("ShipOrder", Dispatch.class)
            .build();
    assertDoesNotThrow(() -> StoredNamesAssertion.of(both).commands(aliased).assertMatches());
  }

  @Test
  void aNewCommandFailsUntilItsLineIsAdded() throws IOException {
    Path names = file("# names\n\ncommand ShipOrder\n");
    var grown =
        SimpleCommandTypeRegistry.builder()
            .registerCommand(ShipOrder.class)
            .registerCommand(CancelOrder.class)
            .build();

    var failure =
        assertThrows(
            AssertionError.class,
            () -> StoredNamesAssertion.of(names).commands(grown).assertMatches());

    assertTrue(
        failure.getMessage().contains("add the line 'command CancelOrder'"), failure.getMessage());
    assertTrue(!failure.getMessage().contains("pin its stored name"), failure.getMessage());
  }

  @Test
  void anEventOrAStateNoClassAnswersToFailsNamingTheRegistration() throws IOException {
    Path names = file("event OrderShipped\nstate OrderState\nstate CartState\n");
    var renamed =
        SimpleEventTypeRegistry.builder()
            .registerEvent(ParcelSent.class)
            .registerState(OrderState.class)
            .build();

    var failure =
        assertThrows(
            AssertionError.class,
            () -> StoredNamesAssertion.of(names).events(renamed).assertMatches());

    assertTrue(
        failure
            .getMessage()
            .contains(
                "registerEvent(\"OrderShipped\", "
                    + ParcelSent.class.getCanonicalName()
                    + ".class), or registerEventAlias(\"OrderShipped\""),
        failure.getMessage());
    assertTrue(
        failure.getMessage().contains("registerState(\"CartState\", <the class>)"),
        failure.getMessage());
  }

  @Test
  void aMissingFileFailsWithTheContentToCommit() {
    var failure =
        assertThrows(
            AssertionError.class,
            () ->
                StoredNamesAssertion.of(dir.resolve("absent.txt"))
                    .commands(RELEASE_N)
                    .assertMatches());

    assertTrue(failure.getMessage().contains("does not exist"), failure.getMessage());
    assertTrue(failure.getMessage().endsWith("command ShipOrder\n"), failure.getMessage());
  }

  @Test
  void aMalformedLineAndAnAssertionWithoutRegistriesAreRefused() throws IOException {
    Path names = file("command\n");
    var malformed =
        assertThrows(
            AssertionError.class,
            () -> StoredNamesAssertion.of(names).commands(RELEASE_N).assertMatches());
    assertTrue(malformed.getMessage().startsWith("Line 1 of"), malformed.getMessage());

    assertThrows(IllegalStateException.class, () -> StoredNamesAssertion.of(names).assertMatches());
  }

  record OrderPlaced(String id) implements DomainEvent {}

  @Test
  void aNameWithASpaceIsWrittenAndReadBack() throws IOException {
    var spaced =
        SimpleEventTypeRegistry.builder()
            .registerEvent("Order Placed", OrderPlaced.class)
            .registerState(OrderState.class)
            .build();
    String rendered = StoredNamesAssertion.of(dir.resolve("x")).events(spaced).render();

    assertTrue(rendered.contains("event Order Placed\n"), rendered);
    Path names = file(rendered);
    assertDoesNotThrow(() -> StoredNamesAssertion.of(names).events(spaced).assertMatches());
  }

  @Test
  void aNameTheFileCannotHoldIsRefusedWhenRendered() {
    var padded =
        SimpleEventTypeRegistry.builder()
            .registerEvent(" Padded", OrderPlaced.class)
            .registerState(OrderState.class)
            .build();

    var refused =
        assertThrows(
            IllegalStateException.class,
            () -> StoredNamesAssertion.of(dir.resolve("x")).events(padded).render());
    assertTrue(
        refused.getMessage().contains("cannot be written to a names file"), refused.getMessage());
  }

  @Test
  void anUnansweredNameSaysToDeleteItsLineWhenTheNameIsRetired() throws IOException {
    Path names = file("command ShipOrder\ncommand Retired\n");

    var failure =
        assertThrows(
            AssertionError.class,
            () -> StoredNamesAssertion.of(names).commands(RELEASE_N).assertMatches());

    assertTrue(
        failure.getMessage().contains("If the name was retired on purpose")
            && failure.getMessage().contains("delete its line"),
        failure.getMessage());
  }

  @Test
  void onlyTheKindsGivenAreCompared() throws IOException {
    Path names = file("command ShipOrder\nevent SomethingElse\n");

    assertDoesNotThrow(() -> StoredNamesAssertion.of(names).commands(RELEASE_N).assertMatches());
  }

  @Test
  void theSagaNamesAreRenderedAndMatched() throws IOException {
    var sagas = java.util.List.of(new NamedSaga(SagaType.of("order-fulfillment")));
    String rendered = StoredNamesAssertion.of(dir.resolve("x")).timeoutDeciders(sagas).render();

    assertEquals(
        "# Stored names: a line per name this application writes.\n" + "saga order-fulfillment\n",
        rendered);
    Path names = file(rendered);
    assertDoesNotThrow(() -> StoredNamesAssertion.of(names).timeoutDeciders(sagas).assertMatches());
  }

  /** A saga whose sagaType() changed fails, naming the stored name to return again. */
  @Test
  void aChangedSagaNameFailsNamingTheStoredName() throws IOException {
    Path names = file("saga order-fulfillment\n");

    var failure =
        assertThrows(
            AssertionError.class,
            () ->
                StoredNamesAssertion.of(names)
                    .timeoutDeciders(java.util.List.of(new NamedSaga(SagaType.of("fulfillment"))))
                    .assertMatches());

    assertTrue(
        failure
            .getMessage()
            .contains("Saga name 'order-fulfillment' is in the names file and no saga declares it"),
        failure.getMessage());
    assertTrue(
        failure.getMessage().contains("returning SagaType.of(\"order-fulfillment\")"),
        failure.getMessage());
    assertTrue(failure.getMessage().contains("Saga name 'fulfillment' of "), failure.getMessage());
  }

  /** Another saga's state class. */
  record RefundState(SagaStatus status) implements SagaState {}

  /** A saga of {@link RefundState} that declares {@code name}. */
  record NamedRefund(SagaType sagaType) implements SagaDecider<RefundState> {
    @Override
    public Class<RefundState> stateType() {
      return RefundState.class;
    }

    @Override
    public RefundState initialState(SagaId sagaId) {
      return new RefundState(SagaStatus.STARTED);
    }

    @Override
    public RefundState evolve(RefundState state, org.streamrune.core.EventEnvelope event) {
      return state;
    }

    @Override
    public java.util.List<SagaCommand> handle(
        RefundState state, org.streamrune.core.EventEnvelope event) {
      return java.util.List.of();
    }
  }

  @Test
  void twoSagasOfOneNameOverTwoStateClassesAndANullAreRefused() {
    var assertion = StoredNamesAssertion.of(dir.resolve("x"));
    IllegalArgumentException twoSagas =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                assertion.timeoutDeciders(
                    java.util.List.of(
                        new NamedSaga(SagaType.of("a")), new NamedRefund(SagaType.of("a")))));
    org.junit.jupiter.api.Assertions.assertTrue(
        twoSagas
            .getMessage()
            .contains("Two sagas declare the saga name 'a' over two state classes"),
        twoSagas.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> assertion.timeoutDeciders(java.util.Arrays.asList((NamedSaga) null)));
  }

  /** The orchestrator and the timeout decider of one saga declare one name over one state class. */
  @Test
  void twoObjectsOfOneSagaListOneName() {
    String rendered =
        StoredNamesAssertion.of(dir.resolve("x"))
            .timeoutDeciders(
                java.util.List.of(new NamedSaga(SagaType.of("a")), new NamedSaga(SagaType.of("a"))))
            .render();
    org.junit.jupiter.api.Assertions.assertEquals(
        rendered.indexOf("saga a\n"), rendered.lastIndexOf("saga a\n"), rendered);
    org.junit.jupiter.api.Assertions.assertTrue(rendered.contains("saga a\n"), rendered);
  }

  /** An orchestrator of {@link FulfillmentState} that declares {@code name}. */
  record NamedOrchestrator(SagaType sagaType)
      implements org.streamrune.core.saga.SagaOrchestrator<FulfillmentState> {
    @Override
    public Class<FulfillmentState> stateType() {
      return FulfillmentState.class;
    }

    @Override
    public FulfillmentState initialState(SagaId sagaId) {
      return new FulfillmentState(SagaStatus.STARTED);
    }

    @Override
    public boolean isStartEvent(org.streamrune.core.EventEnvelope event) {
      return false;
    }

    @Override
    public SagaId extractSagaId(org.streamrune.core.EventEnvelope event) {
      return SagaId.of("unused");
    }

    @Override
    public FulfillmentState evolve(
        FulfillmentState state, org.streamrune.core.EventEnvelope event) {
      return state;
    }

    @Override
    public java.util.List<SagaCommand> handle(
        FulfillmentState state, org.streamrune.core.EventEnvelope event) {
      return java.util.List.of();
    }

    @Override
    public java.util.List<SagaCommand> compensate(
        FulfillmentState state, Throwable failure, SagaCommand failed) {
      return java.util.List.of();
    }
  }

  /** The orchestrator and the decider of one saga, given apart, list its name once. */
  @Test
  void theOrchestratorAndTheDeciderOfOneSagaListOneName() {
    String rendered =
        StoredNamesAssertion.of(dir.resolve("x"))
            .sagas(java.util.List.of(new NamedOrchestrator(SagaType.of("a"))))
            .timeoutDeciders(java.util.List.of(new NamedSaga(SagaType.of("a"))))
            .render();
    assertEquals("# Stored names: a line per name this application writes.\nsaga a\n", rendered);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            StoredNamesAssertion.of(dir.resolve("x"))
                .sagas(java.util.Arrays.asList((NamedOrchestrator) null)));
  }
}
