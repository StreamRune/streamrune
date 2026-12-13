package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.backend.AppendMode;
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
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An append the store refuses creates no subject key, in both append modes: every refusal comes
 * before the first {@code @Encrypted} field of the append is encrypted. Each append has two events:
 * the first carries an encrypted field of a subject without a key, the second (or its outbox entry,
 * or its audit row) is refused. Afterwards the subject has no key and nothing of the append is
 * stored, plain and keyed.
 */
@Testcontainers
class PostgresAppendRefusalBeforeEncryptionIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("refusals");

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
  private static final AtomicInteger SCHEMAS = new AtomicInteger();

  static Stream<Arguments> refusals() {
    List<Arguments> cases = new ArrayList<>();
    for (AppendMode mode : AppendMode.values()) {
      for (boolean keyed : new boolean[] {false, true}) {
        cases.add(
            Arguments.of(
                mode,
                keyed,
                "a name the registry does not know",
                envelope(2, EventType.of("Nope"), new Mark("m"), Instant.now()),
                UnknownEventTypeException.class));
        cases.add(
            Arguments.of(
                mode,
                keyed,
                "a name of another class",
                envelope(2, SECRET, new Mark("m"), Instant.now()),
                UnregisteredEventClassException.class));
        cases.add(
            Arguments.of(
                mode,
                keyed,
                "U+0000 in a payload",
                envelope(2, MARK, new Mark("a\u0000b"), Instant.now()),
                UnstorableValueException.class));
        cases.add(
            Arguments.of(
                mode,
                keyed,
                "an outbox payload holding U+0000",
                envelope(2, MARK, new Mark("bad-outbox"), Instant.now()),
                UnstorableValueException.class));
        cases.add(
            Arguments.of(
                mode,
                keyed,
                "an outbox entry without a stream on the strict channel",
                envelope(2, MARK, new Mark("no-stream"), Instant.now()),
                OutboxOrderingViolationException.class));
        cases.add(
            Arguments.of(
                mode,
                keyed,
                "an audit time beyond epoch microseconds",
                envelope(2, MARK, new Mark("m"), Instant.MAX),
                EventStoreException.class));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0}, keyed={1}: {2}")
  @MethodSource("refusals")
  void aRefusedAppendCreatesNoSubjectKeyAndStoresNothing(
      AppendMode mode,
      boolean keyed,
      String what,
      EventEnvelope refused,
      Class<? extends Throwable> expected)
      throws SQLException {
    PGSimpleDataSource ds = schema("refusal_" + SCHEMAS.incrementAndGet());
    var engine = new InMemoryCryptoEngine();
    PostgresEventStore store =
        new PostgresEventStoreFactory(ds, TYPES)
            .cryptoEngine(engine)
            .appendMode(mode)
            .eventAuditStore(new PostgresEventAuditStore(ds))
            // STRICT_PER_AGGREGATE, the default ordering mode.
            .outboxStore(new PostgresOutboxStore(ds))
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
            .commandInbox(new PostgresCommandInbox(ds))
            .create();
    List<EventEnvelope> events =
        List.of(envelope(1, SECRET, new Secret("subject-1", "pii"), Instant.now()), refused);
    Throwable thrown;
    try {
      thrown =
          catchThrowable(
              () -> {
                if (keyed) {
                  store.appendWithKey(
                      STREAM, events, Version.initial(), IdempotencyKey.of("k-1"), "Cmd");
                } else {
                  store.append(STREAM, events, Version.initial());
                }
              });
    } finally {
      store.close();
    }

    assertThat(thrown).as(what).isInstanceOf(expected);
    assertThat(engine.isKeyAvailable(SubjectId.of("subject-1"))).as(what).isFalse();
    for (String table :
        List.of("event_stream", "event_audit_log", "outbox_events", "command_inbox")) {
      assertThat(count(ds, table)).as(what + ": " + table).isZero();
    }
  }

  private static PGSimpleDataSource schema(String name) throws SQLException {
    PGSimpleDataSource admin = dataSource(null);
    try (Connection conn = admin.getConnection();
        Statement st = conn.createStatement()) {
      st.execute("CREATE SCHEMA " + name);
    }
    return dataSource(name);
  }

  private static PGSimpleDataSource dataSource(String schema) {
    PGSimpleDataSource ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl());
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    if (schema != null) {
      ds.setCurrentSchema(schema);
    }
    return ds;
  }

  private static long count(PGSimpleDataSource ds, String table) throws SQLException {
    try (Connection conn = ds.getConnection();
        Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("SELECT count(*) FROM " + table)) {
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
