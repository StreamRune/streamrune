package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnregisteredCommandClassException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.FaultInjectingCommandBus;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * The bus names a command once, at dispatch, through its command type registry: the derived one or
 * an explicit one, and the dead-letter runner reads the bus's registry.
 */
class CommandNamingBusTest {

  static final AggregateType ORDER = AggregateType.of("naming_order");

  sealed interface OrderCommand extends Command {
    String orderId();

    record Place(String orderId) implements OrderCommand {}

    record Cancel(String orderId) implements OrderCommand {}

    /** Commands of plug-ins: implementations are not listed. */
    non-sealed interface Extension extends OrderCommand {}
  }

  record GiftWrap(String orderId) implements OrderCommand.Extension {}

  record OrderEvent(String orderId) implements DomainEvent {}

  record OrderState(int events) implements AggregateState {}

  static final EventTypeRegistry EVENTS =
      SimpleEventTypeRegistry.builder()
          .registerEvent(OrderEvent.class)
          .registerState(OrderState.class)
          .build();

  private final Logger busLog = (Logger) LoggerFactory.getLogger(VirtualThreadCommandBus.class);
  private final Logger runnerLog = (Logger) LoggerFactory.getLogger(DeadLetterRetryRunner.class);
  private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
  private final List<VirtualThreadCommandBus> buses = new ArrayList<>();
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
  void tearDown() {
    busLog.detachAppender(logs);
    busLog.setLevel(null);
    runnerLog.setLevel(null);
    runnerLog.detachAppender(logs);
    buses.forEach(VirtualThreadCommandBus::close);
  }

  private VirtualThreadCommandBus.Builder builder() {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(EVENTS)
        .eventStore(events)
        .commandInbox(inbox)
        .deadLetterQueue(deadLetters)
        .objectMapper(new ObjectMapper())
        .retryPolicy(new org.streamrune.core.RetryPolicy(1, Duration.ofMillis(1), 1.0))
        .register(
            ORDER,
            OrderCommand.class,
            c -> AggregateId.of(c.orderId()),
            DeciderFactory.<OrderCommand, OrderState, DomainEvent>of(
                () -> new OrderState(0),
                (c, s) -> List.of(new OrderEvent(c.orderId())),
                (s, e) -> new OrderState(s.events() + 1)));
  }

  private VirtualThreadCommandBus build(VirtualThreadCommandBus.Builder builder) {
    var bus = builder.build();
    buses.add(bus);
    return bus;
  }

  private List<String> messages(Level level) {
    return logs.list.stream()
        .filter(e -> e.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  /** Records the command type the interceptors see. */
  static final class SeenTypes implements CommandInterceptor {
    final List<String> seen = new ArrayList<>();

    @Override
    public boolean before(CommandContext ctx) {
      seen.add(ctx.commandType());
      return true;
    }
  }

  @Test
  void theInterceptorsAndTheMetricsSeeTheRegistryName() {
    var seen = new SeenTypes();
    var metrics = new org.streamrune.test.RecordingStreamRuneMetrics();
    var bus =
        build(
            builder()
                .interceptors(seen)
                .metrics(metrics)
                .commandNames(
                    CommandNames.builder().name("order.place", OrderCommand.Place.class).build()));

    bus.execute(new OrderCommand.Place("a"), IdempotencyKey.of("k"));
    bus.execute(new OrderCommand.Place("a"), IdempotencyKey.of("k"));

    assertEquals(List.of("order.place", "order.place"), seen.seen);
    assertEquals(
        1,
        metrics.count(
            org.streamrune.core.metrics.MetricNames.INBOX_REPLAY_HITS,
            org.streamrune.core.metrics.MetricNames.TAG_COMMAND_TYPE,
            "order.place"));
  }

  @Test
  void theBuildLogsTheNamesInUseAndWhereEachCameFrom() {
    build(
        builder()
            .commandNames(
                CommandNames.builder()
                    .name("order.place", OrderCommand.Place.class)
                    .name("GiftWrap", GiftWrap.class)
                    .build()));

    String line =
        messages(Level.INFO).stream()
            .filter(m -> m.startsWith("Command names in use"))
            .findFirst()
            .orElseThrow();
    assertEquals(
        "Command names in use: "
            + OrderCommand.Place.class.getName()
            + " -> order.place (CommandNames.name), "
            + OrderCommand.Cancel.class.getName()
            + " -> Cancel (default rule), "
            + GiftWrap.class.getName()
            + " -> GiftWrap (CommandNames.name). Refused at dispatch unless named with"
            + " CommandNames.name: implementations of "
            + OrderCommand.Extension.class.getName(),
        line);
  }

  @Test
  void anUnnamedImplementationOfANonSealedLeafIsRefusedBeforeAnythingIsWritten() {
    var seen = new SeenTypes();
    var bus = build(builder().interceptors(seen));

    var refused =
        assertThrows(
            UnregisteredCommandClassException.class,
            () -> bus.execute(new GiftWrap("a"), IdempotencyKey.of("k")));

    assertSame(GiftWrap.class, refused.type());
    assertTrue(seen.seen.isEmpty(), "no interceptor ran");
    assertTrue(inbox.find(IdempotencyKey.of("k")).isEmpty(), "no inbox row");
    assertTrue(deadLetters.all().isEmpty(), "not dead-lettered: it has no name to be stored under");
    assertTrue(
        events
            .readStream(StreamId.of(ORDER, AggregateId.of("a")), Version.initial(), 10)
            .isEmpty());
  }

  @Test
  void anAsyncCommandRunsOnAThreadNamedAfterItsRegistryName() throws Exception {
    var threads = new ArrayList<String>();
    var bus =
        build(
            builder()
                .interceptors(
                    new CommandInterceptor() {
                      @Override
                      public boolean before(CommandContext ctx) {
                        threads.add(Thread.currentThread().getName());
                        return true;
                      }
                    })
                .commandNames(
                    CommandNames.builder().name("order.place", OrderCommand.Place.class).build()));

    bus.executeAsync(new OrderCommand.Place("a")).get();
    var unnamed = bus.executeAsync(new GiftWrap("b"));

    assertEquals(List.of("streamrune-cmd-order.place"), threads);
    var failure = assertThrows(java.util.concurrent.ExecutionException.class, unnamed::get);
    assertInstanceOf(UnregisteredCommandClassException.class, failure.getCause());
  }

  @Test
  void aRegistryThatCannotNameAClassRefusesItsCommandAsUnnamed() {
    var cannotName = new FailingRegistry(OrderCommand.Place.class);
    var bus = build(builder().commandTypeRegistry(cannotName));
    cannotName.armed = true;

    var refused =
        assertThrows(
            UnregisteredCommandClassException.class,
            () -> bus.execute(new OrderCommand.Place("a")));

    assertInstanceOf(UnsupportedOperationException.class, refused.getCause());
    assertTrue(refused.getMessage().contains("threw UnsupportedOperationException"));
  }

  /** Names every class of its delegate but one, for which it throws. */
  static final class FailingRegistry implements CommandTypeRegistry {
    private final Class<?> refused;
    volatile boolean armed;
    private final CommandTypeRegistry delegate =
        SimpleCommandTypeRegistry.builder().registerSealed(OrderCommand.class).build();

    FailingRegistry(Class<?> refused) {
      this.refused = refused;
    }

    @Override
    public String commandTypeOf(Class<?> commandClass) {
      if (armed && commandClass == refused) {
        throw new UnsupportedOperationException("read only for " + commandClass.getSimpleName());
      }
      return delegate.commandTypeOf(commandClass);
    }

    @Override
    public Optional<Class<?>> resolveCommandType(String commandType) {
      return delegate.resolveCommandType(commandType);
    }

    @Override
    public boolean answersTo(Class<?> commandClass, String storedCommandType) {
      return delegate.answersTo(commandClass, storedCommandType);
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return delegate.registeredTypes();
    }
  }

  @Test
  void anExplicitRegistryIsUsedAndExposed() {
    var registry = SimpleCommandTypeRegistry.builder().registerSealed(OrderCommand.class).build();
    var bus = build(builder().commandTypeRegistry(registry));

    bus.execute(new OrderCommand.Cancel("a"), IdempotencyKey.of("k"));

    assertSame(registry, bus.commandTypes());
    assertEquals(Optional.of(registry), bus.commandTypeRegistry());
    assertEquals(Optional.empty(), bus.commandNames());
    assertEquals("Cancel", inbox.find(IdempotencyKey.of("k")).orElseThrow().commandType());
    assertTrue(
        messages(Level.INFO).stream()
            .anyMatch(m -> m.startsWith("Command names in use (explicit registry): ")));
  }

  @Test
  void anExplicitRegistryThatDoesNotNameARoutedCommandIsRefused() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("Place", OrderCommand.Place.class)
            .build();

    var refused =
        assertThrows(
            IllegalStateException.class, () -> builder().commandTypeRegistry(registry).build());

    assertTrue(
        refused
            .getMessage()
            .contains("names no command for " + OrderCommand.Cancel.class.getName()),
        refused.getMessage());
  }

  @Test
  void commandNamesBesideAnExplicitRegistryAreRefused() {
    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                builder()
                    .commandNames(CommandNames.builder().build())
                    .commandTypeRegistry(
                        SimpleCommandTypeRegistry.builder()
                            .registerSealed(OrderCommand.class)
                            .build())
                    .build());

    assertTrue(
        refused.getMessage().startsWith("The command bus is given both commandNames(...) and"),
        refused.getMessage());
  }

  @Test
  void theDerivedRegistryAndTheCommandNamesGivenAreExposed() {
    var names = CommandNames.builder().build();
    var bus = build(builder().commandNames(names));

    assertInstanceOf(DerivedCommandTypes.class, bus.commandTypes());
    assertEquals(Optional.of(names), bus.commandNames());
    assertEquals(Optional.empty(), bus.commandTypeRegistry());
  }

  // ── The dead-letter runner reads the bus's registry ──────────────────

  private DeadLetterRetryRunner.Builder runner(org.streamrune.core.CommandBus bus) {
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(deadLetters)
        .commandBus(bus)
        .objectMapper(new ObjectMapper())
        .policy(
            new DeadLetterRetryPolicy(
                3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC));
  }

  @Test
  void aRunnerOnADecoratedBusRequiresTheRegistryAndOneThatDisagreesWithTheBusIsRefused() {
    var bus = build(builder());
    var decorated = new FaultInjectingCommandBus(bus);

    assertThrows(IllegalArgumentException.class, () -> runner(decorated).build());
    assertSame(
        bus.commandTypes(),
        runner(decorated).commandTypeRegistry(bus.commandTypes()).build().commandTypes());
    assertSame(bus.commandTypes(), runner(bus).build().commandTypes());

    var disagreeing =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("Place", OrderCommand.Cancel.class)
            .registerCommand("Cancel", OrderCommand.Place.class)
            .build();
    var refused =
        assertThrows(
            IllegalArgumentException.class,
            () -> runner(bus).commandTypeRegistry(disagreeing).build());
    assertTrue(
        refused
            .getMessage()
            .contains(
                "its command bus names "
                    + OrderCommand.Place.class.getName()
                    + " 'Place', and the given registry resolves that name to "
                    + OrderCommand.Cancel.class.getName()),
        refused.getMessage());
  }

  @Test
  void aRunnerOnTheFacadeReadsTheFacadesRegistry() {
    try (var facade =
        StreamRune.builder()
            .eventStore(events)
            .eventTypeRegistry(EVENTS)
            .commandNames(
                CommandNames.builder().name("order.place", OrderCommand.Place.class).build())
            .register(
                ORDER,
                OrderCommand.class,
                c -> AggregateId.of(c.orderId()),
                DeciderFactory.<OrderCommand, OrderState, DomainEvent>of(
                    () -> new OrderState(0),
                    (c, s) -> List.of(new OrderEvent(c.orderId())),
                    (s, e) -> new OrderState(s.events() + 1)))
            .build()) {
      assertEquals("order.place", facade.commandTypes().commandTypeOf(OrderCommand.Place.class));
      assertSame(facade.commandTypes(), runner(facade).build().commandTypes());
    }
  }

  @Test
  void theFacadeRefusesUnresolvableCommandNamesBeforeItCreatesAnything() {
    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                StreamRune.builder()
                    .eventStore(events)
                    .eventTypeRegistry(EVENTS)
                    .commandNames(CommandNames.builder().build())
                    .commandTypeRegistry(
                        SimpleCommandTypeRegistry.builder()
                            .registerSealed(OrderCommand.class)
                            .build())
                    .register(
                        ORDER,
                        OrderCommand.class,
                        c -> AggregateId.of(c.orderId()),
                        DeciderFactory.<OrderCommand, OrderState, DomainEvent>of(
                            () -> new OrderState(0),
                            (c, s) -> List.of(new OrderEvent(c.orderId())),
                            (s, e) -> new OrderState(s.events() + 1)))
                    .build());
    assertTrue(refused.getMessage().startsWith("The command bus is given both"));
  }

  @Test
  void atStartTheRunnerNamesTheStoredCommandTypesNoRegisteredCommandAnswersTo() {
    var bus = build(builder());
    publish("Place");
    publish("ShipOrder");
    publish("LegacyCommand");
    publish("ShipOrder");

    runner(bus).build().reportUnansweredStoredNames();

    var errors = messages(Level.ERROR);
    assertEquals(1, errors.size(), errors.toString());
    assertTrue(
        errors
            .getFirst()
            .startsWith(
                "The dead letter queue holds entries under 2 command types that no registered command"
                    + " answers to: [LegacyCommand, ShipOrder]."),
        errors.getFirst());
  }

  @Test
  void theStartUpCheckIsSkippedForAQueueThatDoesNotListItsNames() {
    var bus = build(builder());
    var queue =
        new org.streamrune.test.FaultInjectingDeadLetterQueue(deadLetters) {
          @Override
          public java.util.Set<String> storedCommandTypes() {
            throw new UnsupportedOperationException("not listed");
          }
        };

    DeadLetterRetryRunner.builder()
        .deadLetterQueue(queue)
        .commandBus(bus)
        .objectMapper(new ObjectMapper())
        .build()
        .reportUnansweredStoredNames();

    assertTrue(messages(Level.ERROR).isEmpty());
    assertTrue(
        messages(Level.INFO).stream()
            .anyMatch(m -> m.contains("does not list its stored command types")));
  }

  @Test
  void aFailingStartUpReadIsReportedAndDoesNotStopTheRunner() {
    var bus = build(builder());
    var queue =
        new org.streamrune.test.FaultInjectingDeadLetterQueue(deadLetters) {
          @Override
          public java.util.Set<String> storedCommandTypes() {
            throw new IllegalStateException("database down");
          }
        };

    DeadLetterRetryRunner.builder()
        .deadLetterQueue(queue)
        .commandBus(bus)
        .objectMapper(new ObjectMapper())
        .build()
        .reportUnansweredStoredNames();

    assertTrue(messages(Level.WARN).stream().anyMatch(m -> m.contains("database down")));
  }

  @Test
  void aPollNamesTheUnknownStoredCommandTypesOnceInAWarn() {
    var bus = build(builder());
    publish("ShipOrder");
    publish("ShipOrder");
    publish("LegacyCommand");

    runner(bus).build().pollCycle();

    var warns =
        messages(Level.WARN).stream()
            .filter(m -> m.contains("no registered command answers"))
            .toList();
    assertEquals(1, warns.size(), warns.toString());
    assertTrue(warns.getFirst().startsWith("3 DLQ entries of this cycle's page were not replayed"));
    assertTrue(warns.getFirst().contains("ShipOrder, LegacyCommand"), warns.getFirst());
    deadLetters.all().forEach(e -> assertEquals(0, e.dlqAttempts()));
  }

  private int published;

  private void publish(String commandType) {
    deadLetters.publish(
        new org.streamrune.core.DeadLetterQueue.DeadLetterPublishRequest(
            "{\"orderId\":\"x\"}",
            commandType,
            org.streamrune.core.types.CommandId.of("c-" + published++),
            StreamId.of(ORDER, AggregateId.of("x")),
            "Err",
            "msg",
            1,
            java.time.Instant.now(),
            null,
            null,
            null,
            IdempotencyKey.of("k-" + published)));
  }
}
