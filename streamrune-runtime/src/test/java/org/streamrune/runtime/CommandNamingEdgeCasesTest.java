package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnregisteredCommandClassException;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.test.FaultInjectingCommandBus;
import org.streamrune.test.FaultInjectingDeadLetterQueue;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * The bus and the dead-letter runner around the names: which registry a runner reads, the rules a
 * custom registry's names are held to, a claimed key whose row is gone, the runner's start-up
 * check, a replay of a name nobody answers to, the start-up lines, and the dead-letter entries of
 * one command under two names.
 */
class CommandNamingEdgeCasesTest {

  static final AggregateType ORDER = AggregateType.of("naming_order");

  /** The command before a rename; its stored name stays "ShipOrder". */
  public record ShipOrder(String orderId) implements Command {}

  /** The same command after the rename. */
  public record Dispatch(String orderId) implements Command {}

  /** Another command of the order. */
  public record CancelOrder(String orderId) implements Command {}

  /** Commands of plug-ins, which a bus cannot list. */
  public interface PluginCommand extends Command {}

  public record Shipped(String orderId) implements DomainEvent {}

  public record Cancelled(String orderId) implements DomainEvent {}

  public record OrderState(int n) implements AggregateState {}

  static final EventTypeRegistry EVENTS =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Shipped.class)
          .registerEvent(Cancelled.class)
          .registerState(OrderState.class)
          .build();

  private final Logger busLog = (Logger) LoggerFactory.getLogger(VirtualThreadCommandBus.class);
  private final Logger runnerLog = (Logger) LoggerFactory.getLogger(DeadLetterRetryRunner.class);
  private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
  private final List<AutoCloseable> closing = new ArrayList<>();
  private final AtomicBoolean failing = new AtomicBoolean();
  private InMemoryCommandInbox inbox;
  private InMemoryEventStore events;
  private InMemoryDeadLetterQueue deadLetters;

  @BeforeEach
  void setUp() {
    inbox = new InMemoryCommandInbox();
    events = new InMemoryEventStore(EVENTS).withCommandInbox(inbox);
    deadLetters = new InMemoryDeadLetterQueue();
    logs.start();
    busLog.setLevel(Level.INFO);
    runnerLog.setLevel(Level.INFO);
    busLog.addAppender(logs);
    runnerLog.addAppender(logs);
  }

  @AfterEach
  void tearDown() throws Exception {
    busLog.detachAppender(logs);
    runnerLog.detachAppender(logs);
    busLog.setLevel(null);
    runnerLog.setLevel(null);
    for (AutoCloseable c : closing) {
      c.close();
    }
  }

  private <C extends Command> void route(
      VirtualThreadCommandBus.Builder builder,
      Class<C> type,
      java.util.function.Function<C, String> orderId,
      DomainEvent event) {
    builder.register(
        ORDER,
        type,
        c -> AggregateId.of(orderId.apply(c)),
        DeciderFactory.<C, OrderState, DomainEvent>of(
            () -> new OrderState(0),
            (c, s) -> {
              if (failing.get()) {
                throw new IllegalStateException("the warehouse is offline");
              }
              return List.of(event);
            },
            (s, e) -> new OrderState(s.n() + 1)));
  }

  private VirtualThreadCommandBus.Builder builder() {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(EVENTS)
        .eventStore(events)
        .commandInbox(inbox)
        .deadLetterQueue(deadLetters)
        .objectMapper(new ObjectMapper())
        .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0));
  }

  /** A bus of the release after the rename: Dispatch (former name ShipOrder) and CancelOrder. */
  private VirtualThreadCommandBus renamedBus(CommandNames names) {
    var builder = builder().commandNames(names);
    route(builder, Dispatch.class, Dispatch::orderId, new Shipped("a"));
    route(builder, CancelOrder.class, CancelOrder::orderId, new Cancelled("a"));
    return closed(builder.build());
  }

  private <T extends AutoCloseable> T closed(T closeable) {
    closing.add(closeable);
    return closeable;
  }

  private DeadLetterRetryRunner.Builder runner(CommandBus bus) {
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(deadLetters)
        .commandBus(bus)
        .objectMapper(new ObjectMapper())
        .policy(
            new DeadLetterRetryPolicy(
                5, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC));
  }

  private void publish(String id, String commandType, String orderId, Instant firstAttempt) {
    deadLetters.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"orderId\":\"" + orderId + "\"}",
            commandType,
            CommandId.of(id),
            StreamId.of(ORDER, AggregateId.of(orderId)),
            "org.example.Transient",
            "boom",
            1,
            firstAttempt,
            null,
            null,
            null,
            IdempotencyKey.of("k-" + id)));
  }

  private List<String> orderEvents(String orderId) {
    return events
        .readStream(StreamId.of(ORDER, AggregateId.of(orderId)), Version.initial(), 10)
        .stream()
        .map(e -> e.eventType().value())
        .toList();
  }

  private List<String> messages(Level level) {
    return logs.list.stream()
        .filter(e -> e.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  // ── The runner reads the bus's registry ──────────────────────────────

  @Test
  void aRunnerGivenARegistryBesideTheBusReadsTheBussRegistry() {
    // The given registry agrees with the bus on every canonical name and gives the former name of
    // Dispatch to CancelOrder: read with it, a dead-lettered ShipOrder would cancel the order.
    var bus = renamedBus(CommandNames.builder().alias("ShipOrder", Dispatch.class).build());
    var contradicting =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("Dispatch", Dispatch.class)
            .registerCommand("CancelOrder", CancelOrder.class)
            .registerCommandAlias("ShipOrder", CancelOrder.class)
            .build();
    publish("c-1", "ShipOrder", "a", Instant.now());

    var outcome = runner(bus).commandTypeRegistry(contradicting).build().retry(CommandId.of("c-1"));

    assertThat(outcome).isEqualTo(RetryOutcome.REPLAYED);
    assertThat(orderEvents("a")).containsExactly("Shipped");
    assertThat(inbox.find(IdempotencyKey.of("k-c-1")).orElseThrow().commandType())
        .isEqualTo("Dispatch");
  }

  @Test
  void aGivenRegistryWithAClassTheBusDoesNotNameIsRefused() {
    var bus = renamedBus(CommandNames.builder().build());
    var wider =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("Dispatch", Dispatch.class)
            .registerCommand("CancelOrder", CancelOrder.class)
            .registerCommand("ShipOrder", ShipOrder.class)
            .build();

    assertThatThrownBy(() -> runner(bus).commandTypeRegistry(wider).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(
            "the given registry names "
                + ShipOrder.class.getName()
                + " 'ShipOrder', and the"
                + " bus's registry resolves that name to no class");
  }

  // ── The rules a custom registry's names are held to ──────────────────

  /** A registry that answers one name for every class. */
  static final class FixedNameRegistry implements CommandTypeRegistry {
    final AtomicReference<String> name;

    FixedNameRegistry(String name) {
      this.name = new AtomicReference<>(name);
    }

    @Override
    public String commandTypeOf(Class<?> commandClass) {
      return name.get();
    }

    @Override
    public Optional<Class<?>> resolveCommandType(String commandType) {
      return Optional.empty();
    }

    @Override
    public boolean answersTo(Class<?> commandClass, String storedCommandType) {
      return false;
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return List.of(ShipOrder.class);
    }
  }

  @Test
  void anExplicitRegistryWhoseNameBreaksTheRulesIsRefusedAtBuild() {
    for (String bad : new String[] {" ", "GDPR_Ship", "order/Ship", "x".repeat(300)}) {
      var builder = builder().commandTypeRegistry(new FixedNameRegistry(bad));
      route(builder, ShipOrder.class, ShipOrder::orderId, new Shipped("a"));

      assertThatThrownBy(builder::build)
          .as(bad)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageStartingWith(
              "The command type registry " + FixedNameRegistry.class.getName() + " gave a name");
    }
  }

  @Test
  void aNameThatBreaksTheRulesAtDispatchRefusesTheCommandBeforeAnythingIsWritten() {
    var registry = new FixedNameRegistry("ShipOrder");
    var builder = builder().commandTypeRegistry(registry);
    route(builder, ShipOrder.class, ShipOrder::orderId, new Shipped("a"));
    var bus = closed(builder.build());
    failing.set(true);

    for (String bad : new String[] {null, " ", "x".repeat(300)}) {
      registry.name.set(bad);
      assertThatThrownBy(() -> bus.execute(new ShipOrder("a"), IdempotencyKey.of("k-bad")))
          .isInstanceOf(UnregisteredCommandClassException.class);
    }

    assertThat(deadLetters.all())
        .as("refused before the decider: nothing to dead-letter")
        .isEmpty();
    assertThat(inbox.find(IdempotencyKey.of("k-bad"))).isEmpty();
  }

  // ── A claimed key whose row is gone ──────────────────────────────────

  @Test
  void aClaimLostToARowThatIsGoneIsARetriableStoreFailureNotAConflict() {
    // The store refused the claim for a row recorded under the former name of the command, and
    // the row is pruned before the bus reads it.
    var vanishing =
        new FaultInjectingEventStore(events) {
          @Override
          public IdempotentAppendResult appendWithKey(
              StreamId streamId,
              List<EventEnvelope> envelopes,
              Version expectedVersion,
              IdempotencyKey key,
              String commandType,
              SagaOrigin forwardOf) {
            throw new IdempotencyKeyConflictException(
                key, "ShipOrder", streamId, commandType, streamId);
          }
        };
    var builder =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(EVENTS)
            .eventStore(vanishing)
            .commandInbox(inbox)
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .commandNames(CommandNames.builder().alias("ShipOrder", Dispatch.class).build());
    route(builder, Dispatch.class, Dispatch::orderId, new Shipped("a"));
    var bus = closed(builder.build());

    assertThatThrownBy(() -> bus.execute(new Dispatch("a"), IdempotencyKey.of("k-gone")))
        .isInstanceOf(EventStoreException.class)
        .hasMessageStartingWith("Inbox conflict but no row found for key");
  }

  // ── The runner's start-up check ──────────────────────────────────────

  @Test
  void aStartUpCheckThatFailsLeavesTheRunnerPolling() throws Exception {
    var bus = renamedBus(CommandNames.builder().build());
    CommandTypeRegistry strict =
        new CommandTypeRegistry() {
          @Override
          public String commandTypeOf(Class<?> c) {
            return bus.commandTypes().commandTypeOf(c);
          }

          @Override
          public Optional<Class<?>> resolveCommandType(String name) {
            if (name.contains("$")) {
              throw new IllegalArgumentException("not a command name: " + name);
            }
            return bus.commandTypes().resolveCommandType(name);
          }

          @Override
          public boolean answersTo(Class<?> c, String name) {
            return bus.commandTypes().answersTo(c, name);
          }

          @Override
          public Collection<Class<?>> registeredTypes() {
            return bus.commandTypes().registeredTypes();
          }
        };
    var queue =
        new FaultInjectingDeadLetterQueue(deadLetters) {
          @Override
          public Set<String> storedCommandTypes() {
            return Set.of("com.example.Orders$Place");
          }
        };
    var runner =
        closed(
            DeadLetterRetryRunner.builder()
                .deadLetterQueue(queue)
                .commandBus(new FaultInjectingCommandBus(bus))
                .commandTypeRegistry(strict)
                .objectMapper(new ObjectMapper())
                .pollInterval(Duration.ofMinutes(1))
                .build());

    runner.start();

    Awaitility.await()
        .atMost(Duration.ofSeconds(10))
        .until(
            () ->
                messages(Level.WARN).stream()
                    .anyMatch(m -> m.contains("start-up check of the command types")));
    assertThat(runner.isStarted()).isTrue();
    assertThat(runner.isRunning()).as("the poll thread runs").isTrue();
  }

  // ── A name nobody answers to ─────────────────────────────────────────

  @Test
  void aForcedRetryOfAStaleEntryWhoseNameIsUnknownAnnouncesNoRun() {
    var bus = renamedBus(CommandNames.builder().build());
    publish("c-1", "ShipOrder", "a", Instant.now().minus(Duration.ofDays(30)));
    var runner = runner(bus).inboxRetentionMaxAge(Duration.ofDays(7)).build();

    var outcome = runner.retry(CommandId.of("c-1"), true);

    assertThat(outcome).isEqualTo(RetryOutcome.UNKNOWN_COMMAND_TYPE);
    assertThat(messages(Level.WARN)).noneMatch(m -> m.startsWith("Forced replay"));
    assertThat(orderEvents("a")).isEmpty();
  }

  @Test
  void theUnknownNameLinesNameAnOlderReleaseBeforeAnyAdviceToDiscard() {
    var bus = renamedBus(CommandNames.builder().build());
    publish("c-1", "ShipOrder", "a", Instant.now());
    var runner = runner(bus).build();

    runner.reportUnansweredStoredNames();
    runner.pollCycle();

    String error = messages(Level.ERROR).getFirst();
    assertThat(error).contains("If this replica runs an older release than the one that stored");
    assertThat(error.indexOf("older release")).isLessThan(error.indexOf("discard"));
    assertThat(messages(Level.WARN))
        .anyMatch(m -> m.contains("A replica of an older release than the one that stored them"));
  }

  @Test
  void entriesOfUnknownNamesBeyondAPageDelayADueEntryByOnePollPerPage() {
    var bus = renamedBus(CommandNames.builder().build());
    // batchSize 1 reads pages of 10; 25 unknown entries stand ahead of the known one.
    Instant first = Instant.now().minus(Duration.ofMinutes(5));
    for (int i = 0; i < 25; i++) {
      publish("u-" + i, "LegacyCommand", "u" + i, first.plusMillis(i));
    }
    publish("c-known", "CancelOrder", "a", first.plusSeconds(1));
    var runner = runner(bus).batchSize(1).build();

    int polls = 0;
    while (orderEvents("a").isEmpty() && polls < 10) {
      runner.pollCycle();
      polls++;
    }

    assertThat(orderEvents("a")).as("the known entry is replayed").containsExactly("Cancelled");
    assertThat(polls).as("one poll per page of unknown entries ahead of it").isBetween(1, 4);
    assertThat(deadLetters.all()).hasSize(25).allSatisfy(e -> assertThat(e.dlqAttempts()).isZero());
  }

  // ── The start-up lines ───────────────────────────────────────────────

  @Test
  void aRegistrationThatRoutesNoNamedCommandIsAWarnAtBuild() {
    var builder = builder();
    builder.register(
        ORDER,
        PluginCommand.class,
        c -> AggregateId.of("a"),
        DeciderFactory.<PluginCommand, OrderState, DomainEvent>of(
            () -> new OrderState(0), (c, s) -> List.of(), (s, e) -> s));
    closed(builder.build());

    assertThat(messages(Level.WARN))
        .anyMatch(
            m ->
                m.startsWith(
                    "The decider registration of "
                        + PluginCommand.class.getName()
                        + " routes no command"));
  }

  @Test
  void theLineOfAnExplicitRegistryListsWhatItCannotEnumerate() {
    var builder =
        builder()
            .commandTypeRegistry(
                SimpleCommandTypeRegistry.builder()
                    .registerCommand("Plugin", Plugin.class)
                    .build());
    builder.register(
        ORDER,
        PluginCommand.class,
        c -> AggregateId.of("a"),
        DeciderFactory.<PluginCommand, OrderState, DomainEvent>of(
            () -> new OrderState(0), (c, s) -> List.of(), (s, e) -> s));
    closed(builder.build());

    assertThat(messages(Level.INFO))
        .anyMatch(
            m ->
                m.startsWith("Command names in use (explicit registry): ")
                    && m.endsWith(
                        ". Refused at dispatch unless the registry names them: implementations of "
                            + PluginCommand.class.getName()));
    assertThat(messages(Level.WARN)).noneMatch(m -> m.contains("routes no command"));
  }

  public record Plugin(String id) implements PluginCommand {}

  // ── The facade with an explicit registry ─────────────────────────────

  @Test
  void aFacadeBuiltWithAnExplicitRegistryNamesItsCommandsThroughIt() {
    var registry =
        SimpleCommandTypeRegistry.builder().registerCommand("order.ship", ShipOrder.class).build();
    var builder =
        StreamRune.builder()
            .eventStore(events)
            .eventTypeRegistry(EVENTS)
            .commandInbox(inbox)
            .commandTypeRegistry(registry);
    builder.register(
        ORDER,
        ShipOrder.class,
        c -> AggregateId.of(c.orderId()),
        DeciderFactory.<ShipOrder, OrderState, DomainEvent>of(
            () -> new OrderState(0), (c, s) -> List.of(new Shipped("a")), (s, e) -> s));
    try (var facade = builder.build()) {
      facade.execute(new ShipOrder("a"), IdempotencyKey.of("k-facade"));

      assertThat(facade.commandTypes()).isSameAs(registry);
      assertThat(inbox.find(IdempotencyKey.of("k-facade")).orElseThrow().commandType())
          .isEqualTo("order.ship");
    }
  }

  // ── One entry per command under a key, across a rename ───────────────

  @Test
  void aKeyedCommandFailingAgainOnAReleaseThatKnowsItsEntrysNameAsAnAliasStoresNoSecondEntry() {
    failing.set(true);
    var key = IdempotencyKey.of("k-twice");
    var releaseN = builder();
    route(releaseN, ShipOrder.class, ShipOrder::orderId, new Shipped("a"));
    var busN = closed(releaseN.build());
    assertThatThrownBy(() -> busN.execute(new ShipOrder("a"), key))
        .isInstanceOf(CommandDeadLetteredException.class);

    var busN1 = renamedBus(CommandNames.builder().alias("ShipOrder", Dispatch.class).build());
    var again =
        (CommandDeadLetteredException) catchThrown(() -> busN1.execute(new Dispatch("a"), key));

    assertThat(deadLetters.all())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.commandType()).isEqualTo("ShipOrder");
              assertThat(e.commandId()).isEqualTo(again.commandId());
            });
  }

  private static Throwable catchThrown(Runnable runnable) {
    try {
      runnable.run();
    } catch (Throwable t) {
      return t;
    }
    throw new AssertionError("expected a failure");
  }
}
