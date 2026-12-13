package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingViolationException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryCryptoEngine;

/**
 * An append the store refuses creates no subject key: every refusal comes before the first
 * {@code @Encrypted} field of the append is encrypted, as on PostgreSQL. Each append has two
 * events: the first carries an encrypted field of a subject without a key, the second (or its
 * outbox entry, or its audit row) is refused. Afterwards the subject has no key and nothing of the
 * append is stored, plain and keyed.
 */
class SqliteAppendRefusalBeforeEncryptionTest {

  record Mark(String value) implements DomainEvent {}

  record Secret(String subject, @Encrypted(subjectId = "subject") String text)
      implements DomainEvent {}

  private static final EventType MARK = EventType.of("Mark");
  private static final EventType SECRET = EventType.of("Secret");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("refused"));
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(MARK, Mark.class)
          .registerEvent(SECRET, Secret.class)
          .build();

  @TempDir Path dir;

  private SqliteDatabase database;
  private InMemoryCryptoEngine engine;
  private EventStore store;

  @BeforeEach
  void openStore() {
    database = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("refusals.db")));
    engine = new InMemoryCryptoEngine();
    store =
        new SqliteEventStoreFactory(database, TYPES)
            .cryptoEngine(engine)
            .eventAuditStore(new SqliteEventAuditStore(database))
            // STRICT_PER_AGGREGATE, the default ordering mode.
            .outboxStore(new SqliteOutboxStore(database))
            .outboxEventMapper(
                event ->
                    List.of(
                        OutboxEntry.pending(
                            OutboxEntryId.of("ob-" + event.metadata().eventId().value()),
                            event.event() instanceof Mark m && m.value().equals("bad-outbox")
                                ? "{\"e\":\"\\u0000\"}"
                                : "{\"e\":1}",
                            "Mark",
                            event.event() instanceof Mark m && m.value().equals("no-stream")
                                ? null
                                : event.streamId())))
            .commandInbox(new SqliteCommandInbox(database))
            .create();
  }

  @AfterEach
  void closeDatabase() {
    database.close();
  }

  static Stream<Arguments> refusals() {
    return Stream.of(
        Arguments.of(
            "a name the registry does not know",
            envelope(2, EventType.of("Nope"), new Mark("m"), Instant.now()),
            UnknownEventTypeException.class),
        Arguments.of(
            "a name of another class",
            envelope(2, SECRET, new Mark("m"), Instant.now()),
            UnregisteredEventClassException.class),
        Arguments.of(
            "U+0000 in a payload",
            envelope(2, MARK, new Mark("a\u0000b"), Instant.now()),
            UnstorableValueException.class),
        Arguments.of(
            "an outbox payload holding U+0000",
            envelope(2, MARK, new Mark("bad-outbox"), Instant.now()),
            UnstorableValueException.class),
        Arguments.of(
            "an outbox entry without a stream on the strict channel",
            envelope(2, MARK, new Mark("no-stream"), Instant.now()),
            OutboxOrderingViolationException.class),
        Arguments.of(
            "an audit time beyond epoch microseconds",
            envelope(2, MARK, new Mark("m"), Instant.MAX),
            EventStoreException.class));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("refusals")
  void aRefusedAppendCreatesNoSubjectKeyAndStoresNothing(
      String what, EventEnvelope refused, Class<? extends Throwable> expected) throws SQLException {
    List<EventEnvelope> events =
        List.of(envelope(1, SECRET, new Secret("subject-plain", "pii"), Instant.now()), refused);

    Throwable thrown = catchThrowable(() -> store.append(STREAM, events, Version.initial()));

    assertThat(thrown).as(what).isInstanceOf(expected);
    assertThat(engine.isKeyAvailable(SubjectId.of("subject-plain"))).as(what).isFalse();
    assertNothingStored(what);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("refusals")
  void aRefusedKeyedAppendCreatesNoSubjectKeyAndClaimsNoKey(
      String what, EventEnvelope refused, Class<? extends Throwable> expected) throws SQLException {
    List<EventEnvelope> events =
        List.of(envelope(1, SECRET, new Secret("subject-keyed", "pii"), Instant.now()), refused);

    Throwable thrown =
        catchThrowable(
            () ->
                store.appendWithKey(
                    STREAM, events, Version.initial(), IdempotencyKey.of("k-1"), "Cmd"));

    assertThat(thrown).as(what).isInstanceOf(expected);
    assertThat(engine.isKeyAvailable(SubjectId.of("subject-keyed"))).as(what).isFalse();
    assertNothingStored(what);
  }

  private void assertNothingStored(String what) throws SQLException {
    for (String table :
        List.of("event_stream", "event_audit_log", "outbox_events", "command_inbox")) {
      assertThat(scalar("SELECT count(*) FROM " + table)).as(what + ": " + table).isZero();
    }
    assertThat(scalar("SELECT next_value FROM global_offset_counter")).as(what).isZero();
  }

  private long scalar(String sql) throws SQLException {
    try (Connection conn = TestDatabases.dataSource(dir.resolve("refusals.db")).getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static EventEnvelope envelope(
      long version, EventType type, DomainEvent event, Instant at) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        STREAM,
        new Version(version),
        type,
        event,
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of(UUID.randomUUID().toString()),
            null,
            null,
            at));
  }
}
