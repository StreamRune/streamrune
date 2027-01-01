package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandNames;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.CommandDeadLetteredException;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.runtime.LocalStripedLocker;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * The names a {@link VirtualThreadCommandBus} stores its commands under, against a backend's event
 * store, command inbox and dead letter queue: the inbox row and the dead-letter entry hold the name
 * the bus's registry gives the command, a keyed re-send after a class rename is answered from the
 * inbox when the stored name is kept (a pin or an alias) and refused as a key conflict the bus
 * stamps otherwise, and a dead-letter entry stored under a former name stays replayable through an
 * alias.
 *
 * <p>The commands {@link ShipOrder} and {@link Dispatch} stand for one command before and after a
 * rename: the same JSON, the same stream, two classes. A subclass gives the three stores of one
 * backend, empty, for each test; the event store reads with {@link #EVENT_TYPES} and writes the
 * inbox rows to the inbox it returns.
 */
public abstract class CommandNamesContract {

  /** The aggregate type of every command of the suite. */
  protected static final AggregateType ORDER = AggregateType.of("cn_order");

  /** Creates the contract suite. */
  public CommandNamesContract() {}

  /** The registry the backend's event store must read with. */
  public static final EventTypeRegistry EVENT_TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(OrderShipped.class)
          .registerState(OrderState.class)
          .build();

  /** A command of the suite: it targets the order its id names. */
  public interface OrderCommand extends Command {
    /**
     * The order id.
     *
     * @return the order id of the command
     */
    String orderId();
  }

  /**
   * The command as release N names it.
   *
   * @param orderId the order the command names
   */
  public record ShipOrder(String orderId) implements OrderCommand {}

  /**
   * The same command after release N+1 renamed its class.
   *
   * @param orderId the order the command names
   */
  public record Dispatch(String orderId) implements OrderCommand {}

  /**
   * Another command of the same aggregate.
   *
   * @param orderId the order the command names
   */
  public record CancelOrder(String orderId) implements OrderCommand {}

  /**
   * The event every command of the suite appends.
   *
   * @param orderId the order that shipped
   */
  public record OrderShipped(String orderId) implements DomainEvent {}

  /**
   * The state of an order: how many events it holds.
   *
   * @param events the number of events applied to the order
   */
  public record OrderState(int events) implements AggregateState {}

  /**
   * The three stores of one backend.
   *
   * @param events the event store; it reads with {@link #EVENT_TYPES} and records keyed appends in
   *     {@code inbox}
   * @param inbox the command inbox
   * @param deadLetters the dead letter queue
   */
  public record Stores(EventStore events, CommandInbox inbox, DeadLetterQueue deadLetters) {}

  /**
   * The stores of one backend, empty: no event, no inbox row, no dead-letter entry. Called before
   * each test.
   *
   * @return the stores
   */
  protected abstract Stores openStores();

  private Stores stores;
  private final List<VirtualThreadCommandBus> buses = new ArrayList<>();
  private final ObjectMapper json = new ObjectMapper();

  /** Opens the stores of the test. */
  @BeforeEach
  void openTheStores() {
    stores = openStores();
  }

  /** Closes the buses the test built. */
  @AfterEach
  void closeTheBuses() {
    buses.forEach(VirtualThreadCommandBus::close);
  }

  private static final class Ship<C extends OrderCommand>
      implements Decider<C, OrderState, DomainEvent> {
    private final boolean failing;

    Ship(boolean failing) {
      this.failing = failing;
    }

    @Override
    public OrderState initialState() {
      return new OrderState(0);
    }

    @Override
    public List<DomainEvent> decide(C command, OrderState state) {
      if (failing) {
        throw new IllegalStateException("the warehouse system is offline");
      }
      return List.of(new OrderShipped(command.orderId()));
    }

    @Override
    public OrderState evolve(OrderState state, DomainEvent event) {
      return new OrderState(state.events() + 1);
    }
  }

  /** A bus over the test's stores that routes {@code commandClasses} to the orders' streams. */
  @SafeVarargs
  private VirtualThreadCommandBus bus(
      CommandNames names, boolean failing, Class<? extends OrderCommand>... commandClasses) {
    return bus(names, failing, OrderCommand::orderId, commandClasses);
  }

  @SafeVarargs
  private VirtualThreadCommandBus bus(
      CommandNames names,
      boolean failing,
      Function<OrderCommand, String> orderIdOf,
      Class<? extends OrderCommand>... commandClasses) {
    var builder =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(EVENT_TYPES)
            .eventStore(stores.events())
            .commandInbox(stores.inbox())
            .deadLetterQueue(stores.deadLetters())
            .objectMapper(json)
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .commandNames(names);
    for (Class<? extends OrderCommand> commandClass : commandClasses) {
      register(builder, commandClass, failing, orderIdOf);
    }
    var bus = builder.build();
    buses.add(bus);
    return bus;
  }

  private static <C extends OrderCommand> void register(
      VirtualThreadCommandBus.Builder builder,
      Class<C> commandClass,
      boolean failing,
      Function<OrderCommand, String> orderIdOf) {
    builder.register(
        ORDER, commandClass, c -> AggregateId.of(orderIdOf.apply(c)), new Ship<C>(failing));
  }

  private static CommandNames none() {
    return CommandNames.builder().build();
  }

  private DeadLetterRetryRunner runnerOn(CommandBus bus) {
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(stores.deadLetters())
        .commandBus(bus)
        .objectMapper(json)
        .policy(
            new DeadLetterRetryPolicy(
                5, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY))
        .build();
  }

  private int eventsOf(String orderId) {
    return stores
        .events()
        .readStream(StreamId.of(ORDER, AggregateId.of(orderId)), Version.initial(), 100)
        .size();
  }

  private DeadLetterQueue.DeadLetterEntry onlyEntry() {
    List<DeadLetterQueue.DeadLetterEntry> entries = stores.deadLetters().read(10);
    assertEquals(1, entries.size(), "one dead-letter entry: " + entries);
    return entries.getFirst();
  }

  /** Dead-letters {@code command} on a failing bus of release N, under {@code key}. */
  private void deadLetter(OrderCommand command, IdempotencyKey key, CommandNames names) {
    var failing = bus(names, true, ShipOrder.class);
    assertThrows(CommandDeadLetteredException.class, () -> failing.execute(command, key));
  }

  @Test
  void theInboxAndTheQueueHoldTheNameTheRegistryGivesTheCommand() {
    var names = CommandNames.builder().name("order.ship", ShipOrder.class).build();
    bus(names, false, ShipOrder.class).execute(new ShipOrder("a"), IdempotencyKey.of("k-a"));
    deadLetter(new ShipOrder("b"), IdempotencyKey.of("k-b"), names);

    assertEquals(
        "order.ship", stores.inbox().find(IdempotencyKey.of("k-a")).orElseThrow().commandType());
    assertEquals("order.ship", onlyEntry().commandType());
  }

  @Test
  void aKeyedResendAfterARenameWithThePinnedNameIsAnsweredFromTheInbox() {
    var key = IdempotencyKey.of("k-pin");
    bus(none(), false, ShipOrder.class).execute(new ShipOrder("a"), key);

    var resend =
        bus(CommandNames.builder().name("ShipOrder", Dispatch.class).build(), false, Dispatch.class)
            .execute(new Dispatch("a"), key);

    assertEquals(CommandBus.ShortCircuitReason.IDEMPOTENT_REPLAY, resend.reason());
    assertEquals(1, eventsOf("a"), "the command ran once");
  }

  @Test
  void aKeyedResendAfterARenameWithAnAliasIsAnsweredFromTheInbox() {
    var key = IdempotencyKey.of("k-alias");
    bus(none(), false, ShipOrder.class).execute(new ShipOrder("a"), key);

    var resend =
        bus(
                CommandNames.builder().alias("ShipOrder", Dispatch.class).build(),
                false,
                Dispatch.class)
            .execute(new Dispatch("a"), key);

    assertEquals(CommandBus.ShortCircuitReason.IDEMPOTENT_REPLAY, resend.reason());
    assertEquals(1, eventsOf("a"), "the command ran once");
  }

  @Test
  void aKeyedResendAfterARenameWithoutTheStoredNameIsAConflictStampedUnknown() {
    var key = IdempotencyKey.of("k-lost");
    bus(none(), false, ShipOrder.class).execute(new ShipOrder("a"), key);

    var conflict =
        assertThrows(
            IdempotencyKeyConflictException.class,
            () -> bus(none(), false, Dispatch.class).execute(new Dispatch("a"), key));

    assertEquals(IdempotencyKeyConflictException.RecordedName.UNKNOWN, conflict.recordedName());
    assertEquals("ShipOrder", conflict.recordedCommandType());
    assertEquals("Dispatch", conflict.presentedCommandType());
    assertTrue(conflict.sameStream());
    assertEquals(1, eventsOf("a"), "nothing more is appended");
    assertTrue(stores.deadLetters().read(10).isEmpty(), "a conflict is not dead-lettered");
  }

  @Test
  void aKeyRecordedForAnotherRegisteredCommandIsAConflictStampedKnown() {
    var key = IdempotencyKey.of("k-other");
    var bus = bus(none(), false, ShipOrder.class, CancelOrder.class);
    bus.execute(new ShipOrder("a"), key);

    var conflict =
        assertThrows(
            IdempotencyKeyConflictException.class, () -> bus.execute(new CancelOrder("a"), key));

    assertEquals(IdempotencyKeyConflictException.RecordedName.KNOWN, conflict.recordedName());
    assertEquals(1, eventsOf("a"));
  }

  @Test
  void twoOverlappingSendsOfOneCommandUnderTwoNamesAreAnsweredAsAReplay() {
    // Release N wins the claim while release N+1, which keeps the stored name as an alias, is
    // between its inbox lookups and its append: the store's claim-loser branch compares the names
    // exactly and refuses; the bus answers from the row the winner recorded.
    var key = IdempotencyKey.of("k-race");
    var winnerFirst =
        new FaultInjectingEventStore(stores.events()) {
          private boolean won;

          @Override
          public IdempotentAppendResult appendWithKey(
              StreamId streamId,
              List<EventEnvelope> events,
              Version expectedVersion,
              IdempotencyKey idempotencyKey,
              String commandType,
              SagaOrigin forwardOf) {
            if (!won) {
              won = true;
              delegate.appendWithKey(
                  streamId, List.of(), expectedVersion, idempotencyKey, "ShipOrder", null);
            }
            return super.appendWithKey(
                streamId, events, expectedVersion, idempotencyKey, commandType, forwardOf);
          }
        };
    var builder =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(EVENT_TYPES)
            .eventStore(winnerFirst)
            .commandInbox(stores.inbox())
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .commandNames(CommandNames.builder().alias("ShipOrder", Dispatch.class).build());
    register(builder, Dispatch.class, false, OrderCommand::orderId);
    var renamed = builder.build();
    buses.add(renamed);

    var result = renamed.execute(new Dispatch("a"), key);

    assertEquals(CommandBus.ShortCircuitReason.IDEMPOTENT_REPLAY, result.reason());
    assertEquals(0, eventsOf("a"), "the loser appended nothing");
    assertEquals("ShipOrder", stores.inbox().find(key).orElseThrow().commandType());
  }

  @Test
  void aDeadLetterEntryUnderAFormerNameIsReplayedThroughAnAlias() {
    var key = IdempotencyKey.of("k-dlq");
    deadLetter(new ShipOrder("a"), key, none());
    var entry = onlyEntry();
    assertEquals("ShipOrder", entry.commandType());

    var renamed =
        bus(
            CommandNames.builder().alias("ShipOrder", Dispatch.class).build(),
            false,
            Dispatch.class);
    var outcome = runnerOn(renamed).retry(entry.commandId());

    assertEquals(RetryOutcome.REPLAYED, outcome);
    assertTrue(stores.deadLetters().read(10).isEmpty(), "the replayed entry is discarded");
    assertEquals(1, eventsOf("a"));
    assertEquals(
        "Dispatch",
        stores.inbox().find(key).orElseThrow().commandType(),
        "the replay records the class's canonical name");
  }

  @Test
  void aDeadLetterEntryUnderAnUnknownNameCountsNoAttemptUntilTheNameIsKept() {
    var key = IdempotencyKey.of("k-unknown");
    deadLetter(new ShipOrder("a"), key, none());
    var entry = onlyEntry();

    var withoutTheName = bus(none(), false, Dispatch.class);
    assertEquals(
        RetryOutcome.UNKNOWN_COMMAND_TYPE, runnerOn(withoutTheName).retry(entry.commandId()));
    var kept = onlyEntry();
    assertEquals(entry.dlqAttempts(), kept.dlqAttempts(), "no attempt is counted");
    assertEquals(0, eventsOf("a"), "nothing is executed");

    var withTheName =
        bus(
            CommandNames.builder().name("ShipOrder", Dispatch.class).build(),
            false,
            Dispatch.class);
    assertEquals(RetryOutcome.REPLAYED, runnerOn(withTheName).retry(entry.commandId()));
    assertEquals(1, eventsOf("a"));
  }

  @Test
  void aReplayWhoseCommandTargetsAnotherStreamIsRefusedBeforeAnythingRuns() {
    var key = IdempotencyKey.of("k-stream");
    deadLetter(new ShipOrder("a"), key, none());
    var entry = onlyEntry();

    // The name is pinned on a class whose registration targets other orders.
    var elsewhere =
        bus(
            CommandNames.builder().name("ShipOrder", Dispatch.class).build(),
            false,
            c -> "elsewhere-" + c.orderId(),
            Dispatch.class);
    var outcome = runnerOn(elsewhere).retry(entry.commandId());

    assertEquals(RetryOutcome.FAILED, outcome);
    assertEquals(entry.dlqAttempts() + 1, onlyEntry().dlqAttempts(), "a failed attempt");
    assertEquals(0, eventsOf("a"));
    assertEquals(0, eventsOf("elsewhere-a"));
    assertTrue(stores.inbox().find(key).isEmpty(), "nothing is recorded under the key");
  }

  @Test
  void theQueueListsTheNamesItHoldsEntriesUnder() {
    deadLetter(new ShipOrder("a"), IdempotencyKey.of("k-1"), none());
    deadLetter(new ShipOrder("b"), IdempotencyKey.of("k-2"), none());

    assertEquals(Set.of("ShipOrder"), stores.deadLetters().storedCommandTypes());
  }
}
