package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import ch.qos.logback.classic.spi.ILoggingEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.StopSignal;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.FaultInjectingDeadLetterQueue;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * A command whose thread is interrupted while the command runs: everything the bus does once the
 * outcome is decided runs without the interrupt, which would fail a JDBC call on a virtual thread,
 * and the caller finds its thread interrupted afterwards.
 */
class VirtualThreadCommandBusPendingInterruptTest {

  private static final AggregateType COUNTER = AggregateType.of("counter");

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Added.class)
          .registerState("Total", Total.class)
          .build();

  record Add(String id, String failure) implements Command {}

  record Added(int by) implements DomainEvent {}

  record Total(int value) implements AggregateState {}

  /** Interrupts its own thread, and fails as the command asks. */
  static final class InterruptedDecider implements Decider<Add, Total, Added> {
    @Override
    public Total initialState() {
      return new Total(0);
    }

    @Override
    public List<Added> decide(Add command, Total state) {
      Thread.currentThread().interrupt();
      return switch (command.failure()) {
        case "rejected" -> throw new DomainException("refused");
        case "broken" -> throw new IllegalStateException("broken");
        default -> List.of(new Added(1));
      };
    }

    @Override
    public Total evolve(Total state, Added event) {
      return new Total(state.value() + event.by());
    }
  }

  /** Whether the interrupt was pending at each step, by the name of the step. */
  private final Map<String, Boolean> interruptedAt = new ConcurrentHashMap<>();

  private void reached(String step) {
    interruptedAt.put(step, Thread.currentThread().isInterrupted());
  }

  private final InMemoryDeadLetterQueue deadLetters = new InMemoryDeadLetterQueue();

  private boolean interruptedInTheLookup;

  private final CommandInterceptor observer =
      new CommandInterceptor() {
        @Override
        public boolean before(CommandContext ctx) {
          return true;
        }

        @Override
        public void after(CommandContext ctx) {
          reached("after");
        }

        @Override
        public void onError(CommandContext ctx, Throwable error) {
          reached("onError");
        }
      };

  private VirtualThreadCommandBus.Builder bus(EventStore store) {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(TYPES)
        .eventStore(store)
        .locker((streamId, timeout) -> () -> reached("lock release"))
        .objectMapper(new ObjectMapper())
        .deadLetterQueue(
            new FaultInjectingDeadLetterQueue(deadLetters) {
              @Override
              public List<DeadLetterEntry> findByIdempotencyKey(IdempotencyKey key) {
                reached(deadLetters.all().isEmpty() ? "lookup before" : "lookup after");
                if (interruptedInTheLookup) {
                  Thread.currentThread().interrupt();
                }
                return super.findByIdempotencyKey(key);
              }

              @Override
              public void publish(DeadLetterPublishRequest request) {
                reached("dead letter");
                super.publish(request);
              }
            })
        .retryPolicy(new RetryPolicy(1, java.time.Duration.ZERO, 1.0))
        .snapshotPolicy(SnapshotPolicy.everyNEvents(1))
        .interceptors(observer)
        .register(COUNTER, Add.class, c -> AggregateId.of(c.id()), new InterruptedDecider());
  }

  private EventStore store(InMemoryCommandInbox inbox) {
    return new FaultInjectingEventStore(new InMemoryEventStore(TYPES).withCommandInbox(inbox)) {
      @Override
      public boolean saveSnapshot(
          StreamId streamId,
          Version version,
          AggregateState state,
          int snapshotVersion,
          long purgeCount) {
        reached("snapshot");
        return super.saveSnapshot(streamId, version, state, snapshotVersion, purgeCount);
      }
    };
  }

  @AfterEach
  void clearTheInterrupt() {
    var _ = Thread.interrupted();
  }

  @Test
  void theWorkAfterACommitRunsWithoutTheInterrupt_andTheCallerIsInterrupted() {
    try (var bus = bus(store(new InMemoryCommandInbox())).build()) {
      bus.execute(new Add("1", "none"));

      assertThat(Thread.interrupted()).as("visible to the caller").isTrue();
    }

    assertThat(interruptedAt)
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("snapshot", false, "after", false, "lock release", false));
  }

  @Test
  void aFailedCommandIsDeadLetteredWithoutTheInterrupt_andTheCallerIsInterrupted() {
    try (var bus = bus(store(new InMemoryCommandInbox())).build()) {
      Throwable failure = catchThrowable(() -> bus.execute(new Add("1", "broken")));

      assertThat(Thread.interrupted()).as("visible to the caller").isTrue();
      assertThat(failure).isInstanceOf(CommandDeadLetteredException.class);
    }

    assertThat(deadLetters.all()).hasSize(1);
    assertThat(interruptedAt)
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("dead letter", false, "onError", false, "lock release", false));
  }

  /** The interrupt comes between the lookup under the key and the insert. */
  @Test
  void anInterruptThatArrivesBeforeTheInsertDoesNotReachIt() {
    interruptedInTheLookup = true;
    var inbox = new InMemoryCommandInbox();
    try (var bus = bus(store(inbox)).commandInbox(inbox).build()) {
      Throwable failure =
          catchThrowable(() -> bus.execute(new Add("1", "broken"), IdempotencyKey.of("key-1")));

      assertThat(Thread.interrupted()).as("visible to the caller").isTrue();
      assertThat(failure).isInstanceOf(CommandDeadLetteredException.class);
    }

    assertThat(deadLetters.all()).hasSize(1);
    assertThat(interruptedAt)
        .containsEntry("lookup before", false)
        .containsEntry("dead letter", false)
        .containsEntry("lookup after", false);
  }

  @Test
  void theLookupOfARejectedKeyRunsWithoutTheInterrupt() {
    var recorded = new InMemoryCommandInbox();
    var inbox =
        new CommandInbox() {
          @Override
          public int deleteProcessedBefore(Instant cutoff, StopSignal stop) {
            return recorded.deleteProcessedBefore(cutoff, stop);
          }

          @Override
          public Optional<InboxResult> find(IdempotencyKey key) {
            reached("lookup"); // the last lookup is the one after the rejection
            return recorded.find(key);
          }
        };
    try (var bus = bus(store(recorded)).commandInbox(inbox).build()) {
      Throwable failure =
          catchThrowable(() -> bus.execute(new Add("1", "rejected"), IdempotencyKey.of("key-1")));

      assertThat(Thread.interrupted()).as("visible to the caller").isTrue();
      assertThat(failure).isInstanceOf(DomainException.class);
    }

    assertThat(interruptedAt).containsEntry("lookup", false);
  }

  /** The rejected command's key turns out to belong to another stream. */
  @Test
  void aKeyConflictFoundAfterARejectionIsLoggedAsAConflict_notAsAFailedLookup() {
    var recorded = new InMemoryCommandInbox();
    var inbox =
        new CommandInbox() {
          @Override
          public int deleteProcessedBefore(Instant cutoff, StopSignal stop) {
            return recorded.deleteProcessedBefore(cutoff, stop);
          }

          private int lookups;

          @Override
          public Optional<InboxResult> find(IdempotencyKey key) {
            return ++lookups <= 2
                ? Optional.empty()
                : Optional.of(
                    new InboxResult(
                        key,
                        "Add",
                        StreamId.of(COUNTER, AggregateId.of("another")),
                        Version.initial(),
                        List.of(),
                        Instant.EPOCH));
          }
        };
    var logger =
        (ch.qos.logback.classic.Logger)
            org.slf4j.LoggerFactory.getLogger(VirtualThreadCommandBus.class);
    var appender = new ch.qos.logback.core.read.ListAppender<ILoggingEvent>();
    appender.start();
    try (var bus = bus(store(recorded)).commandInbox(inbox).build()) {
      logger.addAppender(appender);
      logger.setLevel(ch.qos.logback.classic.Level.INFO);
      assertThat(
              catchThrowable(
                  () -> bus.execute(new Add("1", "rejected"), IdempotencyKey.of("key-1"))))
          .isInstanceOf(IdempotencyKeyConflictException.class);
    } finally {
      logger.setLevel(null);
      logger.detachAppender(appender);
    }

    assertThat(appender.list.stream().map(ILoggingEvent::getFormattedMessage))
        .anyMatch(line -> line.contains("is recorded for another command or stream"))
        .noneMatch(line -> line.contains("lookup"));
  }
}
