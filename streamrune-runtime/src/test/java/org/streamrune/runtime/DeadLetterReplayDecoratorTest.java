package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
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
import org.streamrune.core.StreamRuneContext;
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
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * Where the dead-letter replay exemption reaches, around a decorator between the runner and the bus
 * and while the replayed command runs. The resolver is request-scoped and grants nothing, so a
 * guarded command executes only under the dlq-replay system principal: the replayed command, and a
 * copy of it a decorator dispatches again after its dispatch returned. A decorator's own command of
 * another class under the replay's key, on a second bus, before or after the replayed command, is
 * refused, as is whatever is dispatched while the replayed command runs.
 */
class DeadLetterReplayDecoratorTest {

  static final AggregateType ORDER = AggregateType.of("rr_order");
  static final AggregateType STOCK_TYPE = AggregateType.of("rr_stock");

  public record Place(String orderId) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedPlace(String orderId) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedCancel(String orderId) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedReserve(String sku) implements Command {}

  public record Happened(String id) implements DomainEvent {}

  public record Count(int n) implements AggregateState {}

  static final EventTypeRegistry EVENTS =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Happened.class)
          .registerState(Count.class)
          .build();

  /** What each replay leaves: its outcome, and what was stored. */
  private static final Map<String, String> EXPECTED =
      Map.ofEntries(
          Map.entry(
              "r1",
              "outcome=REPLAYED storedA(o-1)=1 storedB(stock sku-1)=0 storedB(order o-1)=0 dlqA=0"),
          Map.entry(
              "r1s",
              "outcome=REPLAYED storedA(o-1)=1 storedB(stock sku-1)=0 storedB(order o-1)=0 dlqA=0"),
          Map.entry(
              "r1t",
              "outcome=REPLAYED storedA(o-1)=1 storedB(stock sku-1)=0 storedB(order o-1)=0 dlqA=0"),
          Map.entry(
              "r2",
              "outcome=REPLAYED storedA(o-1)=1 storedB(stock sku-1)=0 storedB(order o-1)=0 dlqA=0"),
          Map.entry("r3", "outcome=REPLAYED storedA(o-1)=2"),
          Map.entry("r4", "outcome=REPLAYED storedA(o-1)=2"),
          Map.entry("r5a", "outcome=REPLAYED storedA(o-1)=1 dlqA=0"),
          Map.entry("r5b", "outcome=REPLAYED storedA(o-1)=1 dlqA=0"),
          Map.entry("r5c", "outcome=REPLAYED storedA(o-1)=1 dlqA=0"),
          Map.entry("r6", "outcome=REPLAYED storedA(o-1)=1 storedA(o-2)=1"),
          Map.entry("r7", "outcome=REPLAYED storedA(o-1)=1 storedA(o-2)=1"),
          Map.entry("r8", "outcome=REPLAYED storedA(o-1)=1"));

  private final InMemoryCommandInbox inbox = new InMemoryCommandInbox();
  private final InMemoryEventStore events = new InMemoryEventStore(EVENTS).withCommandInbox(inbox);
  private final InMemoryDeadLetterQueue deadLetters = new InMemoryDeadLetterQueue();

  private final InMemoryCommandInbox inboxB = new InMemoryCommandInbox();
  private final InMemoryEventStore eventsB =
      new InMemoryEventStore(EVENTS).withCommandInbox(inboxB);
  private final InMemoryDeadLetterQueue deadLettersB = new InMemoryDeadLetterQueue();

  private final CommandBus[] bus = new CommandBus[1];
  private final List<String> seen = Collections.synchronizedList(new ArrayList<>());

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

  private static <C extends Command> org.streamrune.core.Decider<C, Count, DomainEvent> ok(
      java.util.function.Function<C, String> id) {
    return DeciderFactory.<C, Count, DomainEvent>of(
        () -> new Count(0),
        (c, s) -> List.of(new Happened(id.apply(c))),
        (s, e) -> new Count(s.n() + 1));
  }

  private VirtualThreadCommandBus.Builder builderA() {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(EVENTS)
        .eventStore(events)
        .commandInbox(inbox)
        .deadLetterQueue(deadLetters)
        .objectMapper(new ObjectMapper())
        .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
        .register(ORDER, Place.class, c -> AggregateId.of(c.orderId()), ok(Place::orderId))
        .register(
            ORDER, GuardedPlace.class, c -> AggregateId.of(c.orderId()), ok(GuardedPlace::orderId))
        .register(
            ORDER,
            GuardedCancel.class,
            c -> AggregateId.of(c.orderId()),
            ok(GuardedCancel::orderId));
  }

  private VirtualThreadCommandBus busB() {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(EVENTS)
        .eventStore(eventsB)
        .commandInbox(inboxB)
        .deadLetterQueue(deadLettersB)
        .objectMapper(new ObjectMapper())
        .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
        .interceptors(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED))
        .register(
            STOCK_TYPE, GuardedReserve.class, c -> AggregateId.of(c.sku()), ok(GuardedReserve::sku))
        // The same aggregate type and id as the replayed command's stream, in another store.
        .register(
            ORDER,
            GuardedCancel.class,
            c -> AggregateId.of(c.orderId()),
            ok(GuardedCancel::orderId))
        .build();
  }

  private static final DeadLetterRetryPolicy AUTOMATIC =
      new DeadLetterRetryPolicy(
          3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC);

  private void publish(
      String payload, String commandType, String commandId, StreamId stream, String key) {
    deadLetters.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            payload,
            commandType,
            CommandId.of(commandId),
            stream,
            "org.example.Transient",
            "boom",
            1,
            Instant.now(),
            CorrelationId.of("corr-1"),
            UserId.of("user-1"),
            null,
            key == null ? null : IdempotencyKey.of(key)));
  }

  private RetryOutcome retry(CommandBus replayOn, VirtualThreadCommandBus names, String id) {
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(deadLetters)
        .commandBus(replayOn)
        .commandTypeRegistry(names.commandTypes())
        .objectMapper(new ObjectMapper())
        .policy(AUTOMATIC)
        .build()
        .retry(CommandId.of(id));
  }

  private int stored(InMemoryEventStore store, AggregateType type, String id) {
    return store.readStream(StreamId.of(type, AggregateId.of(id)), Version.initial(), 10).size();
  }

  private static StreamId o1() {
    return StreamId.of(ORDER, AggregateId.of("o-1"));
  }

  private void attempt(String what, Runnable dispatch) {
    try {
      dispatch.run();
      seen.add(what + " EXECUTED");
    } catch (RuntimeException e) {
      Throwable cause =
          e instanceof java.util.concurrent.CompletionException && e.getCause() != null
              ? e.getCause()
              : e;
      String message = String.valueOf(cause.getMessage());
      seen.add(
          what
              + " refused: "
              + cause.getClass().getSimpleName()
              + ": "
              + (message.length() > 110 ? message.substring(0, 110) + "…" : message));
    }
  }

  private void report(String name, String outcome) {
    assertThat(outcome)
        .as(() -> "what was seen: " + List.copyOf(seen))
        .isEqualTo(EXPECTED.get(name));
  }

  /** A decorator between the runner and the bus that also dispatches a command of its own. */
  private CommandBus decorator(
      VirtualThreadCommandBus delegate, Runnable before, Runnable after, boolean keyed) {
    return new CommandBus() {
      @Override
      public <C extends Command> CommandResult execute(C command) {
        before.run();
        CommandResult result = delegate.execute(command);
        after.run();
        return result;
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        before.run();
        CommandResult result = delegate.execute(command, key);
        after.run();
        return result;
      }

      @Override
      public boolean supportsIdempotentExecution() {
        return keyed && delegate.supportsIdempotentExecution();
      }
    };
  }

  // ---- R1/R2: a decorator's own command under the replay's key, outside the replayed run -----

  private void decoratorsOwnCommandUnderTheKey(
      String label, boolean afterTheReplayedCommand, StreamId entryStream, Command own) {
    try (var other = busB();
        var replaying =
            builderA()
                .interceptors(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED))
                .build()) {
      Runnable ownDispatch =
          () ->
              attempt(
                  "decorator's " + own.getClass().getSimpleName() + " under the replay's key",
                  () -> other.execute(own, IdempotencyKey.of("key-" + label)));
      CommandBus decorated =
          decorator(
              replaying,
              afterTheReplayedCommand ? () -> {} : ownDispatch,
              afterTheReplayedCommand ? ownDispatch : () -> {},
              true);
      publish("{\"orderId\":\"o-1\"}", "Place", label, entryStream, "key-" + label);
      RetryOutcome outcome = retry(decorated, replaying, label);
      report(
          label,
          "outcome="
              + outcome
              + " storedA(o-1)="
              + stored(events, ORDER, "o-1")
              + " storedB(stock sku-1)="
              + stored(eventsB, STOCK_TYPE, "sku-1")
              + " storedB(order o-1)="
              + stored(eventsB, ORDER, "o-1")
              + " dlqA="
              + deadLetters.all().size());
    }
  }

  @Test
  void r1_afterTheReplayedCommand_entryWithoutAStream() {
    decoratorsOwnCommandUnderTheKey("r1", true, null, new GuardedReserve("sku-1"));
  }

  @Test
  void r1s_afterTheReplayedCommand_entryWithAStream_anotherStream() {
    decoratorsOwnCommandUnderTheKey("r1s", true, o1(), new GuardedReserve("sku-1"));
  }

  @Test
  void r1t_afterTheReplayedCommand_entryWithAStream_theSameStreamIdInAnotherStore() {
    decoratorsOwnCommandUnderTheKey("r1t", true, o1(), new GuardedCancel("o-1"));
  }

  @Test
  void r2_beforeTheReplayedCommand_entryWithoutAStream() {
    decoratorsOwnCommandUnderTheKey("r2", false, null, new GuardedReserve("sku-1"));
  }

  // ---- R3: a decorator dispatches the replayed command a second time -------------------------

  @Test
  void r3_aDecoratorDispatchesAnEqualCopyAfterTheReplayedCommand() {
    try (var replaying =
        builderA().interceptors(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED)).build()) {
      CommandBus decorated =
          decorator(
              replaying,
              () -> {},
              () ->
                  attempt(
                      "decorator's equal copy, unkeyed, after the replayed command",
                      () -> replaying.execute(new GuardedPlace("o-1"))),
              true);
      publish("{\"orderId\":\"o-1\"}", "GuardedPlace", "r3", o1(), "key-r3");
      RetryOutcome outcome = retry(decorated, replaying, "r3");
      report("r3", "outcome=" + outcome + " storedA(o-1)=" + stored(events, ORDER, "o-1"));
    }
  }

  // ---- R4: a decorator dispatches the command and an equal copy at the same time -------------

  @Test
  void r4_aDecoratorDispatchesTheCommandAndAnEqualCopyConcurrently() {
    try (var replaying =
        builderA().interceptors(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED)).build()) {
      CommandBus hedging =
          new CommandBus() {
            @Override
            public <C extends Command> CommandResult execute(C command) {
              var first = replaying.executeAsync(command);
              var second = replaying.executeAsync(new GuardedPlace("o-1"));
              attempt("hedged copy", second::join);
              return first.join();
            }

            @Override
            public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
              return execute(command);
            }

            @Override
            public boolean supportsIdempotentExecution() {
              return true;
            }
          };
      publish("{\"orderId\":\"o-1\"}", "GuardedPlace", "r4", o1(), "key-r4");
      RetryOutcome outcome = retry(hedging, replaying, "r4");
      report("r4", "outcome=" + outcome + " storedA(o-1)=" + stored(events, ORDER, "o-1"));
    }
  }

  // ---- R5: the claimed command dispatches itself again ---------------------------------------

  private void reentrant(String label, boolean keyed, boolean guarded) {
    AtomicBoolean once = new AtomicBoolean();
    CommandInterceptor dispatching =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if ((ctx.command() instanceof GuardedPlace || ctx.command() instanceof Place)
                && once.compareAndSet(false, true)) {
              attempt(
                  "the same instance again, " + (keyed ? "under the replay's key" : "unkeyed"),
                  () -> {
                    if (keyed) {
                      bus[0].execute(ctx.command(), IdempotencyKey.of("key-" + label));
                    } else {
                      bus[0].execute(ctx.command());
                    }
                  });
            }
            return true;
          }
        };
    try (var replaying =
        builderA()
            .interceptors(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED), dispatching)
            .build()) {
      bus[0] = replaying;
      publish(
          "{\"orderId\":\"o-1\"}", guarded ? "GuardedPlace" : "Place", label, o1(), "key-" + label);
      RetryOutcome outcome = retry(replaying, replaying, label);
      report(
          label,
          "outcome="
              + outcome
              + " storedA(o-1)="
              + stored(events, ORDER, "o-1")
              + " dlqA="
              + deadLetters.all().size());
    }
  }

  @Test
  void r5a_theSameGuardedInstanceAgain_unkeyed() {
    reentrant("r5a", false, true);
  }

  @Test
  void r5b_theSameGuardedInstanceAgain_underTheReplaysKey() {
    reentrant("r5b", true, true);
  }

  @Test
  void r5c_theSameUnguardedInstanceAgain_underTheReplaysKey() {
    reentrant("r5c", true, false);
  }

  // ---- R6: two levels down -------------------------------------------------------------------

  @Test
  void r6_anEqualCopyDispatchedTwoLevelsDown() {
    AtomicBoolean once = new AtomicBoolean();
    Projection processManager =
        batch -> {
          // Level 1: an unguarded follow-up of the replayed command.
          if (once.compareAndSet(false, true)) {
            attempt("level 1: unguarded Place(o-2)", () -> bus[0].execute(new Place("o-2")));
          } else if (stored(events, ORDER, "o-2") == 1 && stored(events, ORDER, "o-1") <= 1) {
            // Level 2, from the follow-up's own projection run: an equal copy of the replayed one.
            attempt(
                "level 2: equal copy GuardedPlace(o-1)",
                () -> bus[0].execute(new GuardedPlace("o-1")));
            attempt(
                "level 2: GuardedCancel(o-1) under the replay's key",
                () -> bus[0].execute(new GuardedCancel("o-1"), IdempotencyKey.of("key-r6")));
          }
        };
    try (var replaying =
        builderA()
            .interceptors(
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                InlineProjectionInterceptor.builder()
                    .register(ProjectionName.of("pm"), processManager)
                    .build())
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "GuardedPlace", "r6", o1(), "key-r6");
      RetryOutcome outcome = retry(replaying, replaying, "r6");
      report(
          "r6",
          "outcome="
              + outcome
              + " storedA(o-1)="
              + stored(events, ORDER, "o-1")
              + " storedA(o-2)="
              + stored(events, ORDER, "o-2"));
    }
  }

  // ---- R7: a stage chained on an async command's future --------------------------------------

  @Test
  void r7_aStageChainedOnAnAsyncCommandsFutureDispatchesAGuardedCommand() throws Exception {
    AtomicBoolean once = new AtomicBoolean();
    var done = new CompletableFuture<Void>();
    Projection processManager =
        batch -> {
          if (once.compareAndSet(false, true)) {
            ((VirtualThreadCommandBus) bus[0])
                .executeAsync(new Place("o-2"))
                .whenComplete(
                    (result, failure) -> {
                      seen.add(
                          "in the stage: DLQ_REPLAY="
                              + (VirtualThreadCommandBus.DLQ_REPLAY.isBound()
                                  ? VirtualThreadCommandBus.DLQ_REPLAY.get()
                                  : "unbound")
                              + " thread="
                              + Thread.currentThread().getName());
                      attempt(
                          "stage: equal copy GuardedPlace(o-1)",
                          () -> bus[0].execute(new GuardedPlace("o-1")));
                      attempt(
                          "stage: GuardedCancel(o-1) under the replay's key",
                          () ->
                              bus[0].execute(
                                  new GuardedCancel("o-1"), IdempotencyKey.of("key-r7")));
                      done.complete(null);
                    });
          }
        };
    try (var replaying =
        builderA()
            .interceptors(
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                InlineProjectionInterceptor.builder()
                    .register(ProjectionName.of("pm"), processManager)
                    .build())
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "GuardedPlace", "r7", o1(), "key-r7");
      RetryOutcome outcome = retry(replaying, replaying, "r7");
      done.get(10, TimeUnit.SECONDS);
      report(
          "r7",
          "outcome="
              + outcome
              + " storedA(o-1)="
              + stored(events, ORDER, "o-1")
              + " storedA(o-2)="
              + stored(events, ORDER, "o-2"));
    }
  }

  // ---- R8: a thread of the application's own, with the context wrapped -----------------------

  @Test
  void r8_aThreadOfTheApplicationsOwnWithTheContextWrapped() throws Exception {
    AtomicBoolean once = new AtomicBoolean();
    var done = new CompletableFuture<Void>();
    Projection processManager =
        batch -> {
          if (once.compareAndSet(false, true)) {
            Thread.ofVirtual()
                .start(
                    StreamRuneContext.wrap(
                        () -> {
                          attempt(
                              "wrapped thread: equal copy GuardedPlace(o-1)",
                              () -> bus[0].execute(new GuardedPlace("o-1")));
                          done.complete(null);
                        }));
            try {
              done.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
          }
        };
    try (var replaying =
        builderA()
            .interceptors(
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                InlineProjectionInterceptor.builder()
                    .register(ProjectionName.of("pm"), processManager)
                    .build())
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "GuardedPlace", "r8", o1(), "key-r8");
      RetryOutcome outcome = retry(replaying, replaying, "r8");
      report("r8", "outcome=" + outcome + " storedA(o-1)=" + stored(events, ORDER, "o-1"));
    }
  }
}
