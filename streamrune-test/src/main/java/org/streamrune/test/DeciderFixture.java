package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;

/**
 * Fluent BDD-style testing DSL for {@link Decider} implementations.
 *
 * <p>Usage:
 *
 * <pre>{@code
 * DeciderFixture.of(new CartDecider())
 *     .given(new CartEvent.ItemAdded("SKU-1", 2))
 *     .when(new CartCommand.Checkout("cart-1"))
 *     .expectEvents(new CartEvent.CheckedOut())
 *     .expectState(state -> assertTrue(state.isClosed()));
 * }</pre>
 *
 * @param <C> Command type
 * @param <S> State type (must implement AggregateState)
 * @param <E> Event type (must implement DomainEvent)
 */
public final class DeciderFixture<
    C extends Command, S extends AggregateState, E extends DomainEvent> {

  private final Decider<C, S, E> decider;

  private DeciderFixture(Decider<C, S, E> decider) {
    this.decider = decider;
  }

  /**
   * Creates a new fixture for the given decider.
   *
   * @param <C> the command type
   * @param <S> the state type
   * @param <E> the event type
   * @param decider the decider under test
   * @return a fixture over the decider
   */
  public static <C extends Command, S extends AggregateState, E extends DomainEvent>
      DeciderFixture<C, S, E> of(Decider<C, S, E> decider) {
    return new DeciderFixture<>(decider);
  }

  /**
   * Sets up the initial state by applying the given events to the decider's initial state.
   *
   * @param events the events that set up the initial state
   * @return the given stage
   */
  @SafeVarargs
  public final GivenStage given(E... events) {
    S state = decider.initialState();
    for (E event : events) {
      state = decider.evolve(state, event);
    }
    return new GivenStage(state);
  }

  /**
   * Alias for {@link #given(DomainEvent...)} for a more expressive DSL.
   *
   * @param events the events that set up the initial state
   * @return the given stage
   */
  @SafeVarargs
  public final GivenStage givenEvents(E... events) {
    return given(events);
  }

  /** Intermediate stage after setting up preconditions. */
  public final class GivenStage {

    private final S state;

    GivenStage(S state) {
      this.state = state;
    }

    /**
     * Executes the command against the current state, capturing events or any thrown exception.
     *
     * @param command the command to execute
     * @return the when stage
     */
    public WhenStage when(C command) {
      try {
        List<E> events = decider.decide(command, state);
        return new WhenStage(state, events, null);
      } catch (Exception e) {
        return new WhenStage(state, null, e);
      }
    }

    /**
     * Alias for {@link #when(Command)} for a more expressive DSL.
     *
     * @param command the command to execute
     * @return the when stage
     */
    public WhenStage whenCommand(C command) {
      return when(command);
    }
  }

  /** Terminal stage for asserting expectations on produced events, state, or exceptions. */
  public final class WhenStage {

    private final S stateBefore;
    private final List<E> producedEvents;
    private final Exception exception;

    WhenStage(S stateBefore, List<E> producedEvents, Exception exception) {
      this.stateBefore = stateBefore;
      this.producedEvents = producedEvents;
      this.exception = exception;
    }

    /**
     * Asserts that exactly the given events were produced.
     *
     * @param expected the events that must have been produced, in order
     * @return this stage
     */
    @SafeVarargs
    public final WhenStage expectEvents(E... expected) {
      assertNull(exception, "Expected events but got exception: " + exception);
      assertEquals(Arrays.asList(expected), producedEvents);
      return this;
    }

    /**
     * Asserts that no events were produced.
     *
     * @return this stage
     */
    public WhenStage expectNoEvents() {
      assertNull(exception, "Expected no events but got exception: " + exception);
      assertTrue(producedEvents.isEmpty(), "Expected no events but got: " + producedEvents);
      return this;
    }

    /**
     * Asserts that an exception of the given type was thrown.
     *
     * @param <X> the type of the exception
     * @param exceptionType the type the exception must have
     * @return this stage
     */
    public <X extends Throwable> WhenStage expectException(Class<X> exceptionType) {
      assertNotNull(
          exception, "Expected " + exceptionType.getSimpleName() + " but none was thrown");
      assertInstanceOf(exceptionType, exception);
      return this;
    }

    /**
     * Asserts that an exception of the given type was thrown with a message containing the given
     * text.
     *
     * @param <X> the type of the exception
     * @param exceptionType the type the exception must have
     * @param messageContains the text the exception message must contain
     * @return this stage
     */
    @SuppressWarnings("unchecked")
    public <X extends Throwable> WhenStage expectFailedWith(
        Class<X> exceptionType, String messageContains) {
      assertNotNull(messageContains, "messageContains must not be null");
      X ex = (X) expectException(exceptionType).exception;
      assertTrue(
          ex.getMessage() != null && ex.getMessage().contains(messageContains),
          "Exception message should contain '" + messageContains + "' but was: " + ex.getMessage());
      return this;
    }

    /**
     * Evolves the state with produced events and passes the resulting state to the given assertion.
     *
     * @param assertion the check of the final state
     * @return this stage
     */
    public WhenStage expectState(Consumer<S> assertion) {
      assertNull(exception, "Expected state check but got exception: " + exception);
      S finalState = stateBefore;
      for (E event : producedEvents) {
        finalState = decider.evolve(finalState, event);
      }
      assertion.accept(finalState);
      return this;
    }

    /**
     * Asserts that the final state equals the expected state using equals().
     *
     * @param expected the expected final state
     * @return this stage
     */
    public WhenStage expectStateMatches(S expected) {
      assertNull(exception, "Expected state check but got exception: " + exception);
      S finalState = stateBefore;
      for (E event : producedEvents) {
        finalState = decider.evolve(finalState, event);
      }
      assertEquals(expected, finalState);
      return this;
    }

    /**
     * Combines event and state assertions in a single call.
     *
     * @param eventsAssertion the check of the produced events
     * @param stateAssertion the check of the final state
     * @return this stage
     */
    public WhenStage expectProduced(Consumer<List<E>> eventsAssertion, Consumer<S> stateAssertion) {
      assertNull(exception, "Expected produced events but got exception: " + exception);
      eventsAssertion.accept(producedEvents);
      S finalState = stateBefore;
      for (E event : producedEvents) {
        finalState = decider.evolve(finalState, event);
      }
      stateAssertion.accept(finalState);
      return this;
    }
  }
}
