package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.runtime.CircuitBreakerCommandInterceptor;
import org.streamrune.runtime.CommandDeadLetteredException;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A command whose free text holds U+0000, or whose amount PostgreSQL's {@code numeric} cannot hold,
 * through the command bus over the PostgreSQL stores with the integrations' default circuit breaker
 * (five failures, 30 s): the caller's invalid input, refused before anything is written, neither
 * dead-lettered nor counted by the breaker. A command dead-lettered for another reason keeps its
 * entry when its payload holds a value the queue's {@code jsonb} column refuses.
 */
@Testcontainers
@Timeout(180)
class UnstorableCommandValueIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("unstorable_command");

  /** A note: its text is copied into the event, its remark is not. */
  public record Note(String id, String text, String remark) implements Command {}

  /** A price: its amount is copied into the event. */
  public record Price(String id, BigDecimal amount) implements Command {}

  public record Noted(String id, String text) implements DomainEvent {}

  public record Priced(String id, BigDecimal amount) implements DomainEvent {}

  public record Count(int count) implements AggregateState {}

  /** Records the note; a remark of {@code "fail"} fails it as an infrastructure failure would. */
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
      return List.of(new Noted(command.id(), command.text()));
    }

    @Override
    public Count evolve(Count state, Noted event) {
      return new Count(state.count() + 1);
    }
  }

  static final class PriceDecider implements Decider<Price, Count, Priced> {
    @Override
    public Count initialState() {
      return new Count(0);
    }

    @Override
    public List<Priced> decide(Price command, Count state) {
      return List.of(new Priced(command.id(), command.amount()));
    }

    @Override
    public Count evolve(Count state, Priced event) {
      return new Count(state.count() + 1);
    }
  }

  private static final AggregateType NOTE = AggregateType.of("unstorable_note");
  private static final AggregateType PRICE = AggregateType.of("unstorable_price");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Noted.class)
          .registerEvent(Priced.class)
          .registerState("Count", Count.class)
          .build();

  private static PGSimpleDataSource direct;
  private HikariDataSource pool;
  private PostgresEventStore store;
  private CircuitBreakerCommandInterceptor breaker;
  private VirtualThreadCommandBus bus;

  @BeforeAll
  static void schema() {
    direct = new PGSimpleDataSource();
    direct.setUrl(PG.getJdbcUrl());
    direct.setUser(PG.getUsername());
    direct.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(direct, TYPES).create().close();
  }

  @BeforeEach
  void fresh() throws SQLException {
    try (Connection conn = direct.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("TRUNCATE event_stream, dead_letter_queue, command_inbox");
      st.execute("UPDATE global_offset_sequence SET next_value = 0");
    }
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(8);
    pool = new HikariDataSource(config);
    store =
        PostgresEventStore.builder()
            .dataSource(pool)
            .typeRegistry(TYPES)
            .commandInbox(new PostgresCommandInbox(pool))
            .build();
    breaker = new CircuitBreakerCommandInterceptor(5, Duration.ofSeconds(30));
    bus =
        VirtualThreadCommandBus.builder()
            .eventStore(store)
            .eventTypeRegistry(TYPES)
            .commandInbox(new PostgresCommandInbox(pool))
            .deadLetterQueue(new PostgresDeadLetterQueue(pool))
            .objectMapper(new ObjectMapper())
            .interceptors(breaker)
            .register(NOTE, Note.class, c -> AggregateId.of(c.id()), new NoteDecider())
            .register(PRICE, Price.class, c -> AggregateId.of(c.id()), new PriceDecider())
            .build();
  }

  @AfterEach
  void close() {
    bus.close();
    store.close();
    pool.close();
  }

  @Test
  void aNulInAFreeTextField_isInvalidInput_neitherDeadLetteredNorCounted() throws Exception {
    Throwable unkeyed = catchThrowable(() -> bus.execute(new Note("n-1", "abc\u0000def", "")));
    Throwable keyed =
        catchThrowable(
            () -> bus.execute(new Note("n-1", "abc\u0000def", ""), IdempotencyKey.of("k-1")));

    for (Throwable refused : List.of(unkeyed, keyed)) {
      assertThat(refused)
          .isInstanceOf(UnstorableValueException.class)
          .hasMessageContaining("the string at /text holds U+0000")
          .hasNoCause();
      assertThat(refused.getSuppressed()).isEmpty();
      assertThat(CommandFailureClassification.BREAKER_ELIGIBLE.test(refused)).isFalse();
      assertThat(CommandFailureClassification.DLQ_ELIGIBLE.test(refused)).isFalse();
    }
    assertThat(count("SELECT count(*) FROM dead_letter_queue")).isZero();
    assertThat(count("SELECT count(*) FROM event_stream")).isZero();
    assertThat(count("SELECT count(*) FROM command_inbox")).isZero();
    assertThat(breaker.circuitState()).isEqualTo("CLOSED");
  }

  @Test
  void fiveCommandsCarryingANul_leaveTheCircuitClosedForEveryOtherCommand() {
    for (int i = 0; i < 5; i++) {
      String id = "bad-" + i;
      assertThat(catchThrowable(() -> bus.execute(new Note(id, "x\u0000", ""))))
          .isInstanceOf(UnstorableValueException.class);
    }

    assertThat(breaker.circuitState()).isEqualTo("CLOSED");
    assertThat(catchThrowable(() -> bus.execute(new Note("good", "hello", "")))).isNull();
  }

  /** {@code {"amount": 1e200000}} binds to this BigDecimal: jsonb refuses it (SQLState 22003). */
  @Test
  void anAmountNumericCannotHold_isInvalidInputToo() throws Exception {
    for (int i = 0; i < 5; i++) {
      String id = "huge-" + i;
      assertThat(catchThrowable(() -> bus.execute(new Price(id, new BigDecimal("1E+200000")))))
          .isInstanceOf(UnstorableValueException.class)
          .hasMessageContaining("the number at /amount");
    }

    assertThat(breaker.circuitState()).isEqualTo("CLOSED");
    assertThat(count("SELECT count(*) FROM dead_letter_queue")).isZero();
    assertThat(catchThrowable(() -> bus.execute(new Price("fine", new BigDecimal("19.90")))))
        .isNull();
  }

  /**
   * A command dead-lettered for a failure of its own whose payload holds a U+0000 in a field the
   * event does not copy: the queue's {@code jsonb} column would refuse the payload, so the entry is
   * stored with a JSON-null payload and the command's type, id and error, and the caller learns it
   * was dead-lettered.
   */
  @Test
  void aDeadLetteredCommandWhosePayloadJsonbRefuses_keepsAMetadataOnlyEntry() throws Exception {
    Throwable failed = catchThrowable(() -> bus.execute(new Note("n-2", "fine", "fail\u0000")));

    assertThat(failed).isInstanceOf(CommandDeadLetteredException.class);
    assertThat(failed.getSuppressed()).isEmpty();
    assertThat(count("SELECT count(*) FROM dead_letter_queue")).isOne();
    assertThat(
            count(
                "SELECT count(*) FROM dead_letter_queue WHERE payload = 'null'::jsonb AND"
                    + " command_type = '"
                    + Note.class.getName()
                    + "'"))
        .isOne();
  }

  private static long count(String sql) throws SQLException {
    try (Connection conn = direct.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }
}
