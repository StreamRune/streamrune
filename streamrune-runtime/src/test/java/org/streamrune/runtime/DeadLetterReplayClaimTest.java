package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.Decider;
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
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * The dead-letter replay exemption is claimed for the run of a dispatch that is the replayed
 * command (the runner's instance, an equal copy, or a copy of its class under the replay's key).
 * Every command dispatched while it runs — whatever it equals, whatever key it carries, on the same
 * thread, asynchronously or on another bus — is a dispatch like any other: authorized as the
 * entry's user, denied when the resolver cannot answer, and dead-lettered when it fails.
 */
class DeadLetterReplayClaimTest {

  static final AggregateType ORDER = AggregateType.of("claim_order");
  static final AggregateType STOCK = AggregateType.of("claim_stock");

  public record Place(String orderId) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedPlace(String orderId) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedCancel(String orderId) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedReserve(String sku) implements Command {}

  public record Reserve(String sku) implements Command {}

  public record FailingNote(String orderId, String note) implements Command {}

  @RequireRole("ADMIN")
  public record GuardedNote(String orderId, String note) implements Command {}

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
  private final InMemoryCommandInbox inboxB = new InMemoryCommandInbox();
  private final InMemoryEventStore eventsB =
      new InMemoryEventStore(EVENTS).withCommandInbox(inboxB);
  private final InMemoryDeadLetterQueue deadLettersB = new InMemoryDeadLetterQueue();
  private final CommandBus[] bus = new CommandBus[1];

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

  private static final DeadLetterRetryPolicy AUTOMATIC =
      new DeadLetterRetryPolicy(
          3, Duration.ZERO, 2.0, false, DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC);

  private static <C extends Command> Decider<C, Count, DomainEvent> ok(
      java.util.function.Function<C, String> id) {
    return DeciderFactory.<C, Count, DomainEvent>of(
        () -> new Count(0),
        (c, s) -> List.of(new Happened(id.apply(c))),
        (s, e) -> new Count(s.n() + 1));
  }

  private VirtualThreadCommandBus.Builder busA(CommandInterceptor... interceptors) {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(EVENTS)
        .eventStore(events)
        .commandInbox(inbox)
        .deadLetterQueue(deadLetters)
        .objectMapper(new ObjectMapper())
        .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
        .interceptors(interceptors)
        .register(ORDER, Place.class, c -> AggregateId.of(c.orderId()), ok(Place::orderId))
        .register(
            ORDER, GuardedPlace.class, c -> AggregateId.of(c.orderId()), ok(GuardedPlace::orderId))
        .register(
            ORDER,
            GuardedCancel.class,
            c -> AggregateId.of(c.orderId()),
            ok(GuardedCancel::orderId))
        .register(
            ORDER, GuardedNote.class, c -> AggregateId.of(c.orderId()), ok(GuardedNote::orderId))
        .register(
            ORDER,
            FailingNote.class,
            c -> AggregateId.of(c.orderId()),
            DeciderFactory.<FailingNote, Count, DomainEvent>of(
                () -> new Count(0),
                (c, s) -> {
                  throw new IllegalStateException("store down");
                },
                (s, e) -> new Count(s.n() + 1)));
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
            STOCK, GuardedReserve.class, c -> AggregateId.of(c.sku()), ok(GuardedReserve::sku))
        .register(STOCK, Reserve.class, c -> AggregateId.of(c.sku()), ok(Reserve::sku))
        .build();
  }

  private static InlineProjectionInterceptor processManager(Projection projection) {
    return InlineProjectionInterceptor.builder()
        .register(ProjectionName.of("process-manager"), projection)
        .build();
  }

  /** An entry for the command, as a request of {@code userId} stored it. */
  private void publish(
      String payload, String commandType, String commandId, String key, UserId userId) {
    deadLetters.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            payload,
            commandType,
            CommandId.of(commandId),
            StreamId.of(ORDER, AggregateId.of("o-1")),
            "org.example.Transient",
            "boom",
            1,
            Instant.now(),
            CorrelationId.of("corr-1"),
            userId,
            null,
            IdempotencyKey.of(key)));
  }

  private void publish(String payload, String commandType, String commandId, String key) {
    publish(payload, commandType, commandId, key, UserId.of("user-1"));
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

  private static Projection once(Runnable action) {
    var done = new AtomicBoolean();
    return batch -> {
      if (done.compareAndSet(false, true)) {
        action.run();
      }
    };
  }

  @Test
  void anEqualCopyDispatchedWhileTheReplayRunsIsAuthorizedLikeAnyOther() {
    List<Throwable> refused = new ArrayList<>();
    try (var replaying =
        busA(
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                processManager(
                    once(
                        () -> {
                          try {
                            bus[0].execute(new GuardedPlace("o-1"));
                          } catch (RuntimeException e) {
                            refused.add(e);
                          }
                        })))
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "GuardedPlace", "c-1", "k-1");

      assertThat(retry(replaying, replaying, "c-1"))
          .as("the replayed command keeps the dlq-replay system principal")
          .isEqualTo(RetryOutcome.REPLAYED);
    }
    assertThat(refused).singleElement().isInstanceOf(AuthorizationException.class);
    assertThat(stored(events, ORDER, "o-1")).as("the copy was not executed").isEqualTo(1);
  }

  @Test
  void aFailingEqualCopyDispatchedWhileTheReplayRunsIsDeadLettered() {
    var done = new AtomicBoolean();
    CommandInterceptor dispatching =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if (ctx.command() instanceof FailingNote note && done.compareAndSet(false, true)) {
              try {
                bus[0].execute(new FailingNote(note.orderId(), note.note()));
              } catch (RuntimeException _) {
                // the copy's own failure, recorded in its own entry
              }
            }
            return true;
          }
        };
    try (var replaying =
        busA(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED), dispatching).build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\",\"note\":\"n\"}", "FailingNote", "c-2", "k-2");

      assertThat(retry(replaying, replaying, "c-2")).isEqualTo(RetryOutcome.FAILED);
    }
    assertThat(deadLetters.all())
        .as("the replayed entry, and an entry of its own for the copy")
        .hasSize(2)
        .allSatisfy(entry -> assertThat(entry.commandType()).isEqualTo("FailingNote"));
  }

  @Test
  void aCommandOfAnotherClassUnderTheReplaysKeyIsRefused() {
    List<Throwable> refused = new ArrayList<>();
    CommandInterceptor dispatching =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if (ctx.command() instanceof Place) {
              try {
                bus[0].execute(new GuardedCancel("o-1"), IdempotencyKey.of("k-3"));
              } catch (RuntimeException e) {
                refused.add(e);
              }
            }
            return true;
          }
        };
    try (var replaying =
        busA(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED), dispatching).build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "Place", "c-3", "k-3");

      assertThat(retry(replaying, replaying, "c-3")).isEqualTo(RetryOutcome.REPLAYED);
    }
    assertThat(refused).singleElement().isInstanceOf(AuthorizationException.class);
    assertThat(inbox.find(IdempotencyKey.of("k-3")))
        .hasValueSatisfying(row -> assertThat(row.commandType()).isEqualTo("Place"));
  }

  @Test
  void anEqualCopyDispatchedAsynchronouslyWhileTheReplayRunsIsRefused() throws Exception {
    var outcome = new CompletableFuture<Throwable>();
    try (var replaying =
        busA(
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                processManager(
                    once(
                        () ->
                            ((VirtualThreadCommandBus) bus[0])
                                .executeAsync(new GuardedPlace("o-1"))
                                .whenComplete((result, failure) -> outcome.complete(failure)))))
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "GuardedPlace", "c-4", "k-4");

      assertThat(retry(replaying, replaying, "c-4")).isEqualTo(RetryOutcome.REPLAYED);
      Throwable failure = outcome.get(10, TimeUnit.SECONDS);
      assertThat(
              failure instanceof java.util.concurrent.CompletionException completion
                  ? completion.getCause()
                  : failure)
          .isInstanceOf(AuthorizationException.class);
    }
    assertThat(stored(events, ORDER, "o-1")).isEqualTo(1);
  }

  @Test
  void aKeyedFollowUpOnASecondBusRunsAndIsNotTakenForTheReplay() {
    List<Throwable> refused = new ArrayList<>();
    try (var other = busB();
        var replaying =
            busA(
                    new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                    processManager(
                        once(
                            () -> {
                              try {
                                other.execute(new Reserve("sku-1"), IdempotencyKey.of("k-5"));
                              } catch (RuntimeException e) {
                                refused.add(e);
                              }
                            })))
                .build()) {
      publish("{\"orderId\":\"o-1\"}", "Place", "c-5", "k-5");

      assertThat(retry(replaying, replaying, "c-5")).isEqualTo(RetryOutcome.REPLAYED);
    }
    assertThat(refused).isEmpty();
    assertThat(stored(eventsB, STOCK, "sku-1")).as("the follow-up ran").isEqualTo(1);
  }

  @Test
  void aGuardedKeyedFollowUpOnASecondBusIsDeniedAsTheEntrysUser() {
    List<Throwable> refused = new ArrayList<>();
    try (var other = busB();
        var replaying =
            busA(
                    new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                    processManager(
                        once(
                            () -> {
                              try {
                                other.execute(
                                    new GuardedReserve("sku-1"), IdempotencyKey.of("k-6"));
                              } catch (RuntimeException e) {
                                refused.add(e);
                              }
                            })))
                .build()) {
      publish("{\"orderId\":\"o-1\"}", "Place", "c-6", "k-6");

      assertThat(retry(replaying, replaying, "c-6")).isEqualTo(RetryOutcome.REPLAYED);
    }
    assertThat(refused).singleElement().isInstanceOf(AuthorizationException.class);
    assertThat(stored(eventsB, STOCK, "sku-1")).isZero();
  }

  @Test
  void aNestedCommandIsAuthorizedAsTheEntrysUserByAResolverOfTheUserId() {
    List<UserId> asked = new ArrayList<>();
    UserRoleResolver byUserId =
        userId -> {
          asked.add(userId);
          return new UserAuthority(Set.of("ADMIN"), Set.of());
        };
    try (var replaying =
        busA(
                new AnnotationAuthorizationInterceptor(byUserId),
                processManager(once(() -> bus[0].execute(new GuardedPlace("o-2")))))
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "Place", "c-7", "k-7");

      assertThat(retry(replaying, replaying, "c-7")).isEqualTo(RetryOutcome.REPLAYED);
    }
    assertThat(asked).containsExactly(UserId.of("user-1"));
    assertThat(stored(events, ORDER, "o-2")).isEqualTo(1);
  }

  @Test
  void aNestedCommandOfAnEntryWithoutAUserIsRefused() {
    List<Throwable> refused = new ArrayList<>();
    try (var replaying =
        busA(
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED),
                processManager(
                    once(
                        () -> {
                          try {
                            bus[0].execute(new GuardedPlace("o-2"));
                          } catch (RuntimeException e) {
                            refused.add(e);
                          }
                        })))
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "Place", "c-8", "k-8", null);

      assertThat(retry(replaying, replaying, "c-8")).isEqualTo(RetryOutcome.REPLAYED);
    }
    assertThat(refused).singleElement().isInstanceOf(AuthorizationException.class);
    assertThat(refused.getFirst()).hasMessageContaining("Authentication required");
  }

  @Test
  void aRequestScopedResolverIsNotAskedForACommandDispatchedWhileTheReplayRuns() {
    var asked = new java.util.concurrent.atomic.AtomicInteger();
    UserRoleResolver counting =
        new UserRoleResolver() {
          @Override
          public UserAuthority resolve(UserId userId) {
            asked.incrementAndGet();
            return UserAuthority.EMPTY;
          }

          @Override
          public boolean requiresRequestContext() {
            return true;
          }
        };
    List<Throwable> refused = new ArrayList<>();
    try (var replaying =
        busA(
                new AnnotationAuthorizationInterceptor(counting),
                processManager(
                    once(
                        () -> {
                          try {
                            bus[0].execute(new GuardedPlace("o-2"));
                          } catch (RuntimeException e) {
                            refused.add(e);
                          }
                        })))
            .build()) {
      bus[0] = replaying;
      publish("{\"orderId\":\"o-1\"}", "Place", "c-13", "k-13");

      assertThat(retry(replaying, replaying, "c-13")).isEqualTo(RetryOutcome.REPLAYED);
    }
    assertThat(asked).as("denied at once, off-request").hasValue(0);
    assertThat(refused).singleElement().isInstanceOf(AuthorizationException.class);
    assertThat(refused.getFirst())
        .hasMessageContaining("A command dispatched while a dead-letter replay runs")
        .hasMessageContaining("A decorator between the runner and the bus");
  }

  /** A decorator that hands the bus a rebuilt command and no key: the runner replays unkeyed. */
  private static CommandBus rebuilding(VirtualThreadCommandBus delegate, boolean equal) {
    return new CommandBus() {
      @Override
      public <C extends Command> CommandResult execute(C command) {
        return delegate.execute(rebuilt(command));
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        return delegate.execute(rebuilt(command), key);
      }

      private Command rebuilt(Command command) {
        String note = equal ? null : "rebuilt";
        if (command instanceof FailingNote n) {
          return new FailingNote(n.orderId(), equal ? n.note() : note);
        }
        if (command instanceof GuardedNote n) {
          return new GuardedNote(n.orderId(), equal ? n.note() : note);
        }
        return command;
      }
    };
  }

  @Test
  void anEqualCopyFromADecoratorKeepsBothExemptions() {
    try (var replaying = busA(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED)).build()) {
      CommandBus copying = rebuilding(replaying, true);
      publish("{\"orderId\":\"o-1\",\"note\":\"n\"}", "GuardedNote", "c-9", "k-9");
      publish("{\"orderId\":\"o-1\",\"note\":\"n\"}", "FailingNote", "c-10", "k-10");

      assertThat(retry(copying, replaying, "c-9"))
          .as("the system principal")
          .isEqualTo(RetryOutcome.REPLAYED);
      assertThat(retry(copying, replaying, "c-10")).isEqualTo(RetryOutcome.FAILED);
    }
    assertThat(deadLetters.all())
        .as("no second entry for the failing copy")
        .singleElement()
        .satisfies(entry -> assertThat(entry.commandId()).isEqualTo(CommandId.of("c-10")));
  }

  @Test
  void anUnequalCopyWithoutTheKeyIsAnOrdinaryDispatchNeverTheReplay() {
    try (var replaying = busA(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED)).build()) {
      CommandBus rebuilding = rebuilding(replaying, false);
      publish("{\"orderId\":\"o-1\",\"note\":\"n\"}", "GuardedNote", "c-11", "k-11");

      assertThat(retry(rebuilding, replaying, "c-11"))
          .as("authorized as the entry's user, never under the dlq-replay principal")
          .isEqualTo(RetryOutcome.FAILED);
    }
    assertThat(stored(events, ORDER, "o-1")).isZero();
    assertThat(deadLetters.all()).as("the entry stays, one attempt more").hasSize(1);
  }

  /** A command whose {@code equals} answers {@code true} for a command of any class. */
  static final class Permissive implements Command {
    @Override
    public boolean equals(Object other) {
      return other instanceof Command;
    }

    @Override
    public int hashCode() {
      return 0;
    }
  }

  @Test
  void anEntryIsTheReplayOfItsInstanceAnEqualCommandOfItsClassOrItsKey() {
    var command = new Place("o-1");
    var key = IdempotencyKey.of("k-12");
    var entry = new VirtualThreadCommandBus.ReplayedEntry(command, null, key);

    assertThat(entry.isOf(command, null)).as("the same instance").isTrue();
    assertThat(entry.isOf(new Place("o-1"), null)).as("an equal command").isTrue();
    assertThat(entry.isOf(new Place("o-2"), null)).as("an unequal command").isFalse();
    assertThat(entry.isOf(new Place("o-2"), key)).as("under the replay's key").isTrue();
    assertThat(entry.isOf(new GuardedCancel("o-1"), key))
        .as("another class under the replay's key")
        .isFalse();
    assertThat(entry.isOf(new Place("o-2"), IdempotencyKey.of("other"))).isFalse();
    assertThat(
            new VirtualThreadCommandBus.ReplayedEntry(new Permissive(), null, key)
                .isOf(new Place("o-1"), null))
        .as("an equals of another class is not asked")
        .isFalse();
    assertThat(entry.claimed()).isFalse();
  }
}
