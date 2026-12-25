package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.DeadLetterQueue.DeadLetterEntry;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * A command carrying a value no event store stores, through the bus with the default circuit
 * breaker: the caller's invalid input, neither dead-lettered nor counted. A command dead-lettered
 * for a failure of its own whose payload no queue can hold is recorded with a JSON-null payload, so
 * every queue holds the same entry.
 */
class CommandBusUnstorableValueTest {

  public record Note(String id, String text, BigDecimal amount, String remark) implements Command {}

  public record Noted(String id, String text, BigDecimal amount) implements DomainEvent {}

  public record Count(int count) implements AggregateState {}

  static final class NoteDecider implements Decider<Note, Count, Noted> {
    @Override
    public Count initialState() {
      return new Count(0);
    }

    @Override
    public List<Noted> decide(Note command, Count state) {
      if (command.remark().startsWith("fail")) {
        throw new IllegalStateException("the downstream service is unavailable");
      }
      return List.of(new Noted(command.id(), command.text(), command.amount()));
    }

    @Override
    public Count evolve(Count state, Noted event) {
      return new Count(state.count() + 1);
    }
  }

  private static final AggregateType NOTE = AggregateType.of("note");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Noted.class)
          .registerState("Count", Count.class)
          .build();

  private final InMemoryCommandInbox inbox = new InMemoryCommandInbox();
  private final InMemoryEventStore store = new InMemoryEventStore(TYPES).withCommandInbox(inbox);
  private final InMemoryDeadLetterQueue deadLetters = new InMemoryDeadLetterQueue();
  private final CircuitBreakerCommandInterceptor breaker =
      new CircuitBreakerCommandInterceptor(5, Duration.ofSeconds(30));
  private final VirtualThreadCommandBus bus =
      VirtualThreadCommandBus.builder()
          .eventStore(store)
          .eventTypeRegistry(TYPES)
          .commandInbox(inbox)
          .deadLetterQueue(deadLetters)
          .objectMapper(new ObjectMapper())
          .interceptors(breaker)
          .register(NOTE, Note.class, c -> AggregateId.of(c.id()), new NoteDecider())
          .build();

  @AfterEach
  void close() {
    bus.close();
  }

  @Test
  void unstorableValues_areInvalidInput_neitherDeadLetteredNorCountedByTheBreaker() {
    List<Note> commands =
        List.of(
            new Note("n-1", "a\u0000b", BigDecimal.ONE, ""),
            new Note("n-2", "fine", new BigDecimal("1E+200000"), ""),
            new Note("n-3", "fine", new BigDecimal("1E+1000"), ""),
            new Note("n-4", "x\u0000", BigDecimal.ONE, ""),
            new Note("n-5", "y\u0000", BigDecimal.ONE, ""),
            new Note("n-6", "z\u0000", BigDecimal.ONE, ""));

    for (Note command : commands) {
      Throwable refused = catchThrowable(() -> bus.execute(command));
      assertThat(refused).isInstanceOf(UnstorableValueException.class).hasNoCause();
      assertThat(CommandFailureClassification.BREAKER_ELIGIBLE.test(refused)).isFalse();
      assertThat(CommandFailureClassification.DLQ_ELIGIBLE.test(refused)).isFalse();
    }
    assertThat(catchThrowable(() -> bus.execute(commands.getFirst(), IdempotencyKey.of("k-1"))))
        .isInstanceOf(UnstorableValueException.class);

    assertThat(breaker.circuitState()).isEqualTo("CLOSED");
    assertThat(deadLetters.read(10)).isEmpty();
    assertThat(catchThrowable(() -> bus.execute(new Note("good", "hello", BigDecimal.TEN, ""))))
        .isNull();
  }

  @Test
  void aDeadLetteredCommandWhosePayloadNoQueueHolds_isRecordedWithAJsonNullPayload() {
    Throwable failed =
        catchThrowable(() -> bus.execute(new Note("n-7", "fine", BigDecimal.ONE, "fail\u0000")));

    assertThat(failed).isInstanceOf(CommandDeadLetteredException.class);
    assertThat(((CommandDeadLetteredException) failed).pendingOutcome())
        .isEqualTo(CommandDeadLetteredException.PendingOutcome.AWAITING_OPERATOR);
    List<DeadLetterEntry> entries = deadLetters.read(10);
    assertThat(entries).hasSize(1);
    assertThat(entries.getFirst().commandPayload()).isEqualTo("null");
    assertThat(entries.getFirst().commandType()).isEqualTo("Note");
    assertThat(entries.getFirst().errorType()).isEqualTo(IllegalStateException.class.getName());
    assertThat(entries.getFirst().errorMessage())
        .isEqualTo(
            "[no payload recorded: the command's JSON cannot be stored: the string at /* holds"
                + " U+0000, which PostgreSQL's jsonb cannot store] the downstream service is"
                + " unavailable");
  }

  /** A mapper that escapes writes half of a surrogate pair as text {@code jsonb} refuses. */
  @Test
  void aDeadLetteredCommandWithAnEscapedHalfOfAPair_isRecordedWithAJsonNullPayload() {
    var escaping = new ObjectMapper();
    escaping.getFactory().enable(JsonGenerator.Feature.ESCAPE_NON_ASCII);
    try (var escapingBus =
        VirtualThreadCommandBus.builder()
            .eventStore(store)
            .eventTypeRegistry(TYPES)
            .deadLetterQueue(deadLetters)
            .objectMapper(escaping)
            .register(NOTE, Note.class, c -> AggregateId.of(c.id()), new NoteDecider())
            .build()) {
      Throwable failed =
          catchThrowable(
              () -> escapingBus.execute(new Note("n-8", "fine", BigDecimal.ONE, "fail\uD83D")));

      assertThat(failed).isInstanceOf(CommandDeadLetteredException.class);
    }
    List<DeadLetterEntry> entries = deadLetters.read(10);
    assertThat(entries).hasSize(1);
    assertThat(entries.getFirst().commandPayload()).isEqualTo("null");
    assertThat(entries.getFirst().errorMessage())
        .contains("the string at /* holds half of a surrogate pair written as an escape")
        .endsWith("the downstream service is unavailable");
  }

  /**
   * A keyed command whose entry holds no payload is not queued for replay: no replay can apply it,
   * so its caller is answered that it awaits an operator.
   */
  @Test
  void aKeyedCommandWithAMetadataOnlyEntry_awaitsAnOperator() {
    Throwable failed =
        catchThrowable(
            () ->
                bus.execute(
                    new Note("n-9", "fine", BigDecimal.ONE, "fail\u0000"),
                    IdempotencyKey.of("k-9")));
    Throwable again =
        catchThrowable(
            () ->
                bus.execute(
                    new Note("n-9", "fine", BigDecimal.ONE, "fail\u0000"),
                    IdempotencyKey.of("k-9")));

    for (Throwable outcome : List.of(failed, again)) {
      assertThat(outcome).isInstanceOf(CommandDeadLetteredException.class);
      assertThat(((CommandDeadLetteredException) outcome).pendingOutcome())
          .isEqualTo(CommandDeadLetteredException.PendingOutcome.AWAITING_OPERATOR);
    }
    assertThat(deadLetters.read(10)).hasSize(1);
  }

  @Test
  void aKeyedCommandWithAPayload_isQueuedForReplay() {
    Throwable failed =
        catchThrowable(
            () ->
                bus.execute(
                    new Note("n-10", "fine", BigDecimal.ONE, "fail"), IdempotencyKey.of("k-10")));

    assertThat(((CommandDeadLetteredException) failed).pendingOutcome())
        .isEqualTo(CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY);
  }

  @Test
  void aDeadLetteredCommandWhosePayloadAQueueHolds_keepsItsPayload() {
    catchThrowable(() -> bus.execute(new Note("n-8", "fine", BigDecimal.ONE, "fail")));

    assertThat(deadLetters.read(10).getFirst().commandPayload())
        .isEqualTo("{\"id\":\"n-8\",\"text\":\"fine\",\"amount\":1,\"remark\":\"fail\"}");
  }
}
