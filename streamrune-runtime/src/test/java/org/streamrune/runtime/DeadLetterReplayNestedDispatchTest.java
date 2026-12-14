package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.ORDERS;
import static org.streamrune.runtime.NamingQuarantineFixtures.SHIPMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RequireRole;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UserAuthority;
import org.streamrune.core.UserRoleResolver;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.runtime.NamingQuarantineFixtures.PlaceOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryEventSubscription;

/**
 * A dead-letter replay is the replayed command's alone: the stream check, the exemption from a
 * second dead-letter entry and the {@code dlq-replay} system principal apply to it, and to no other
 * command. A command the replayed one dispatches while it runs, on the same thread or
 * asynchronously, targets its own stream, is dead-lettered when it fails and is authorized like any
 * other — refused when no principal can be resolved for it.
 */
class DeadLetterReplayNestedDispatchTest {

  static final AggregateType ORDER = AggregateType.of("nested_order");
  static final AggregateType STOCK_TYPE = AggregateType.of("nested_stock");

  public record Place(String orderId) implements Command {}

  public record Reserve(String sku) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedPlace(String orderId) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedReserve(String sku) implements Command {}

  public record FailingReserve(String sku) implements Command {}

  public record Happened(String id) implements DomainEvent {}

  public record Count(int n) implements AggregateState {}

  static final EventTypeRegistry EVENTS =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Happened.class)
          .registerState(Count.class)
          .build();

  private final InMemoryCommandInbox inbox = new InMemoryCommandInbox();
  private final InMemoryEventStore events = new InMemoryEventStore(EVENTS).withCommandInbox(inbox);
  private final InMemoryDeadLetterQueue deadLetters = new InMemoryDeadLetterQueue();
  private final CommandBus[] bus = new CommandBus[1];
  private final AtomicInteger nestedAttempts = new AtomicInteger();
  private final List<Throwable> nestedFailures = new ArrayList<>();

  private void dispatchTheFollowUp() {
    nestedAttempts.incrementAndGet();
    try {
      bus[0].execute(new Reserve("sku-1"));
    } catch (RuntimeException e) {
      nestedFailures.add(e);
      throw e;
    }
  }

  private VirtualThreadCommandBus.Builder builder() {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(EVENTS)
        .eventStore(events)
        .commandInbox(inbox)
        .deadLetterQueue(deadLetters)
        .objectMapper(new ObjectMapper())
        .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
        .register(
            ORDER,
            Place.class,
            c -> AggregateId.of(c.orderId()),
            DeciderFactory.<Place, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> List.of(new Happened(c.orderId())),
                (s, e) -> new Count(s.n() + 1)))
        .register(
            STOCK_TYPE,
            Reserve.class,
            c -> AggregateId.of(c.sku()),
            DeciderFactory.<Reserve, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> List.of(new Happened(c.sku())),
                (s, e) -> new Count(s.n() + 1)))
        .register(
            STOCK_TYPE,
            FailingReserve.class,
            c -> AggregateId.of(c.sku()),
            DeciderFactory.<FailingReserve, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> {
                  throw new IllegalStateException("stock service down");
                },
                (s, e) -> new Count(s.n() + 1)));
  }

  /** {@link #builder()} with the two commands that need the {@code ADMIN} role. */
  private VirtualThreadCommandBus.Builder guardedBuilder() {
    return builder()
        .register(
            ORDER,
            GuardedPlace.class,
            c -> AggregateId.of(c.orderId()),
            DeciderFactory.<GuardedPlace, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> List.of(new Happened(c.orderId())),
                (s, e) -> new Count(s.n() + 1)))
        .register(
            STOCK_TYPE,
            GuardedReserve.class,
            c -> AggregateId.of(c.sku()),
            DeciderFactory.<GuardedReserve, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> List.of(new Happened(c.sku())),
                (s, e) -> new Count(s.n() + 1)));
  }

  /** A resolver that can answer only on a request thread: off it, no authorities. */
  private static final UserRoleResolver REQUEST_SCOPED =
      new UserRoleResolver() {
        @Override
        public UserAuthority resolve(UserId userId) {
          return UserAuthority.EMPTY;
        }

        @Override
        public boolean requiresRequestContext() {
          return true;
        }
      };

  /**
   * Publishes an entry for {@code commandType} as a request of user-1 stored it, and replays it.
   */
  private RetryOutcome replayAsUser(
      VirtualThreadCommandBus replayingBus, String commandType, String commandId) {
    bus[0] = replayingBus;
    deadLetters.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"orderId\":\"o-1\"}",
            commandType,
            CommandId.of(commandId),
            StreamId.of(ORDER, AggregateId.of("o-1")),
            "org.example.Transient",
            "boom",
            1,
            Instant.now(),
            CorrelationId.of("corr-1"),
            UserId.of("user-1"),
            null,
            IdempotencyKey.of("key-" + commandId)));
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(deadLetters)
        .commandBus(replayingBus)
        .objectMapper(new ObjectMapper())
        .policy(
            new DeadLetterRetryPolicy(
                3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
        .build()
        .retry(CommandId.of(commandId));
  }

  private RetryOutcome replayThePlaceEntry(VirtualThreadCommandBus replayingBus) {
    bus[0] = replayingBus;
    deadLetters.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"orderId\":\"o-1\"}",
            "Place",
            CommandId.of("c-1"),
            StreamId.of(ORDER, AggregateId.of("o-1")),
            "org.example.Transient",
            "boom",
            1,
            Instant.now(),
            null,
            null,
            null,
            IdempotencyKey.of("k-1")));
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(deadLetters)
        .commandBus(replayingBus)
        .objectMapper(new ObjectMapper())
        .policy(
            new DeadLetterRetryPolicy(
                3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
        .build()
        .retry(CommandId.of("c-1"));
  }

  private int stored(AggregateType type, String id) {
    return events.readStream(StreamId.of(type, AggregateId.of(id)), Version.initial(), 10).size();
  }

  @Test
  void aFollowUpAnInlineProcessManagerDispatchesFromAfterRunsDuringTheReplay() {
    Projection processManager =
        batch -> {
          if (batch.stream().anyMatch(e -> e.streamId().aggregateType().equals(ORDER))) {
            dispatchTheFollowUp();
          }
        };
    try (var replaying =
        builder()
            .interceptors(
                InlineProjectionInterceptor.builder()
                    .register(ProjectionName.of("process-manager"), processManager)
                    .build())
            .build()) {

      assertThat(replayThePlaceEntry(replaying)).isEqualTo(RetryOutcome.REPLAYED);
    }

    assertThat(nestedFailures).isEmpty();
    assertThat(nestedAttempts).hasValue(1);
    assertThat(stored(ORDER, "o-1")).isEqualTo(1);
    assertThat(stored(STOCK_TYPE, "sku-1")).as("the follow-up ran").isEqualTo(1);
    assertThat(deadLetters.all()).isEmpty();
  }

  @Test
  void aCommandAnInterceptorDispatchesFromBeforeDoesNotFailTheReplay() {
    CommandInterceptor dispatching =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if (ctx.command() instanceof Place) {
              dispatchTheFollowUp();
            }
            return true;
          }
        };
    try (var replaying = builder().interceptors(dispatching).build()) {

      assertThat(replayThePlaceEntry(replaying)).isEqualTo(RetryOutcome.REPLAYED);
    }

    assertThat(nestedFailures).isEmpty();
    assertThat(stored(ORDER, "o-1")).isEqualTo(1);
    assertThat(stored(STOCK_TYPE, "sku-1")).isEqualTo(1);
    assertThat(deadLetters.all()).as("the entry is replayed, not failed").isEmpty();
  }

  @Test
  void aFollowUpThatFailsDuringTheReplayIsDeadLetteredLikeAnyOther() {
    Projection processManager =
        batch -> {
          if (batch.stream().anyMatch(e -> e.streamId().aggregateType().equals(ORDER))) {
            bus[0].execute(new FailingReserve("sku-1"));
          }
        };
    try (var replaying =
        builder()
            .interceptors(
                InlineProjectionInterceptor.builder()
                    .register(ProjectionName.of("process-manager"), processManager)
                    .build())
            .build()) {

      assertThat(replayThePlaceEntry(replaying)).isEqualTo(RetryOutcome.REPLAYED);
    }

    assertThat(stored(ORDER, "o-1")).isEqualTo(1);
    assertThat(deadLetters.all())
        .as("the follow-up's failure is an entry of its own; the replayed entry is gone")
        .singleElement()
        .satisfies(entry -> assertThat(entry.commandType()).isEqualTo("FailingReserve"));
  }

  @Test
  void aFollowUpThatNeedsARoleIsRefusedUnderARequestScopedResolverWhileTheReplayedCommandRuns() {
    List<Throwable> refused = new ArrayList<>();
    Projection processManager =
        batch -> {
          if (batch.stream().anyMatch(e -> e.streamId().aggregateType().equals(ORDER))) {
            try {
              bus[0].execute(new GuardedReserve("sku-1"));
            } catch (RuntimeException e) {
              refused.add(e);
            }
          }
        };
    try (var replaying =
        guardedBuilder()
            .interceptors(
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                InlineProjectionInterceptor.builder()
                    .register(ProjectionName.of("process-manager"), processManager)
                    .build())
            .build()) {

      assertThat(replayAsUser(replaying, "GuardedPlace", "c-3"))
          .as("the replayed command runs under the dlq-replay system principal")
          .isEqualTo(RetryOutcome.REPLAYED);
    }

    assertThat(stored(ORDER, "o-1")).isEqualTo(1);
    assertThat(refused)
        .as("the follow-up is checked as the replay's user, whose roles cannot be resolved here")
        .singleElement()
        .isInstanceOf(AuthorizationException.class);
    assertThat(stored(STOCK_TYPE, "sku-1")).isZero();
  }

  @Test
  void aCommandAnInterceptorDispatchesAsynchronouslyDuringTheReplayIsNotTheReplay()
      throws Exception {
    var future = new java.util.concurrent.CompletableFuture<CommandBus.CommandResult>();
    CommandInterceptor dispatching =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if (ctx.command() instanceof Place) {
              ((VirtualThreadCommandBus) bus[0])
                  .executeAsync(new FailingReserve("sku-1"))
                  .whenComplete(
                      (result, failure) -> {
                        if (failure != null) {
                          future.completeExceptionally(failure);
                        } else {
                          future.complete(result);
                        }
                      });
            }
            return true;
          }
        };
    try (var replaying = builder().interceptors(dispatching).build()) {
      assertThat(replayThePlaceEntry(replaying)).isEqualTo(RetryOutcome.REPLAYED);
      assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> future.get())).isNotNull();
    }
    assertThat(deadLetters.all())
        .singleElement()
        .satisfies(entry -> assertThat(entry.commandType()).isEqualTo("FailingReserve"));
  }

  @Test
  void theReplayedCommandIsTheReplayAlsoThroughADecoratorThatCopiesIt() {
    var interceptorRuns = new AtomicInteger();
    CommandInterceptor counting =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            interceptorRuns.incrementAndGet();
            return true;
          }
        };
    try (var replaying = builder().interceptors(counting).build()) {
      CommandBus copying =
          new CommandBus() {
            @Override
            public boolean supportsIdempotentExecution() {
              return true;
            }

            @Override
            public <C extends Command> CommandResult execute(C command) {
              return replaying.execute(copyOf(command));
            }

            @Override
            public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
              return replaying.execute(copyOf(command), key);
            }

            private Command copyOf(Command command) {
              return command instanceof Place place
                  ? new Place(place.orderId().toUpperCase(java.util.Locale.ROOT))
                  : command;
            }
          };
      bus[0] = replaying;
      deadLetters.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              "{\"orderId\":\"o-1\"}",
              "Place",
              CommandId.of("c-4"),
              StreamId.of(ORDER, AggregateId.of("o-1")),
              "org.example.Transient",
              "boom",
              1,
              Instant.now(),
              null,
              null,
              null,
              IdempotencyKey.of("k-4")));
      var outcome =
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(deadLetters)
              .commandBus(copying)
              .commandTypeRegistry(replaying.commandTypes())
              .objectMapper(new ObjectMapper())
              .policy(
                  new DeadLetterRetryPolicy(
                      3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
              .build()
              .retry(CommandId.of("c-4"));

      assertThat(outcome)
          .as("the rebuilt command targets O-1, not the entry's o-1: refused as the replay")
          .isEqualTo(RetryOutcome.FAILED);
    }
    assertThat(interceptorRuns).hasValue(0);
    assertThat(stored(ORDER, "O-1")).isZero();
    assertThat(deadLetters.all())
        .singleElement()
        .satisfies(e -> assertThat(e.commandType()).isEqualTo("Place"));
  }

  @Test
  void theReplayedCommandItselfIsStillRefusedOnAnotherStreamBeforeAnyInterceptorRuns() {
    var interceptorRuns = new AtomicInteger();
    CommandInterceptor counting =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            interceptorRuns.incrementAndGet();
            return true;
          }
        };
    try (var replaying = builder().interceptors(counting).build()) {
      bus[0] = replaying;
      deadLetters.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              "{\"orderId\":\"o-1\"}",
              "Place",
              CommandId.of("c-2"),
              StreamId.of(ORDER, AggregateId.of("elsewhere")),
              "org.example.Transient",
              "boom",
              1,
              Instant.now(),
              null,
              null,
              null,
              IdempotencyKey.of("k-2")));
      var outcome =
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(deadLetters)
              .commandBus(replaying)
              .objectMapper(new ObjectMapper())
              .policy(
                  new DeadLetterRetryPolicy(
                      3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
              .build()
              .retry(CommandId.of("c-2"));

      assertThat(outcome).isEqualTo(RetryOutcome.FAILED);
    }
    assertThat(interceptorRuns).as("refused before the chain").hasValue(0);
    assertThat(stored(ORDER, "o-1")).isZero();
    assertThat(stored(ORDER, "elsewhere")).isZero();
    assertThat(inbox.find(IdempotencyKey.of("k-2"))).isEmpty();
  }

  @Test
  void aSagaAReplayStartsOnTheAppendingThreadCompletesAsOneARequestStarts() {
    var world = new World();
    var node = world.node(FIXED);
    var subscription =
        new InMemoryEventSubscription(
            (InMemoryEventStore) world.events, node.runner().asEventListener());
    subscription.start();
    try {
      world.deadLetters.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              "{\"id\":\"o-1\",\"express\":false}",
              node.bus().commandTypes().commandTypeOf(PlaceOrder.class),
              CommandId.of("c-1"),
              StreamId.of(ORDERS, AggregateId.of("o-1")),
              "org.example.Transient",
              "boom",
              1,
              world.clock.instant(),
              null,
              null,
              null,
              IdempotencyKey.of("k-1")));
      var outcome =
          DeadLetterRetryRunner.builder()
              .deadLetterQueue(world.deadLetters)
              .commandBus(node.bus())
              .objectMapper(new ObjectMapper())
              .clock(world.clock)
              .policy(
                  new DeadLetterRetryPolicy(
                      3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC))
              .build()
              .retry(CommandId.of("c-1"));

      assertThat(outcome).isEqualTo(RetryOutcome.REPLAYED);
      assertThat(world.stored(STOCK, "o-1")).containsExactly("StockReserved");
      assertThat(world.stored(SHIPMENTS, "o-1")).containsExactly("OrderShipped");
      assertThat(world.row("o-1").status().toString()).isEqualTo("COMPLETED");
    } finally {
      subscription.close();
      node.bus().close();
    }
  }
}
