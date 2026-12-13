package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.EventDeserializationException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.EventStoreContract.ContractEvent;

/**
 * Where a failure of a store operation comes from decides what the caller sees: a failure of the
 * storage is an {@link EventStoreException} with the original as its cause; a stored value that
 * does not decode is a plain {@link EventStoreException} with the decode failure as its direct
 * cause; an unchecked failure raised between the storage calls is the store's or the caller's, and
 * passes unchanged.
 */
class SqliteStoreFailureOriginTest {

  private static final StreamId ORDER =
      StreamId.of(AggregateType.of("order"), AggregateId.of("order-1"));

  record OriginState(String step) implements SagaState {
    @Override
    public SagaStatus status() {
      return SagaStatus.RUNNING;
    }
  }

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();

  /** What the statements of the connections fail with from now on; {@code null} for nothing. */
  private final AtomicReference<Supplier<RuntimeException>> statements = new AtomicReference<>();

  @AfterEach
  void close() {
    handles.forEach(SqliteDatabase::close);
  }

  /** A migrated database whose connections' statements fail once {@link #statements} is set. */
  private SqliteDatabase database(String file) {
    DataSource real = TestDatabases.dataSource(dir.resolve(file));
    DataSource switchable =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  Object result = invoke(real, method, args);
                  if (!(result instanceof Connection conn)) {
                    return result;
                  }
                  return Proxy.newProxyInstance(
                      Connection.class.getClassLoader(),
                      new Class<?>[] {Connection.class},
                      (p, m, a) -> {
                        Supplier<RuntimeException> fault = statements.get();
                        if (fault != null && m.getName().startsWith("prepare")) {
                          throw fault.get();
                        }
                        return invoke(conn, m, a);
                      });
                });
    SqliteDatabase database = SqliteDatabase.open(switchable);
    handles.add(database);
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    return database;
  }

  private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args)
      throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  private static void execute(SqliteDatabase database, String sql) throws SQLException {
    try (Connection conn = database.dataSource().getConnection();
        Statement st = conn.createStatement()) {
      st.execute(sql);
    }
  }

  /**
   * An unchecked exception raised inside an operation, outside the borrow and the decode of a row,
   * is not a storage failure the store knows about: it reaches the caller as the same instance, on
   * the write path ({@link SqliteWriter#write}) and the read path alike.
   */
  @Test
  void anUncheckedFailureBetweenTheStorageCallsPassesUnchanged() {
    SqliteDatabase database = database("bug.db");
    var outbox = new SqliteOutboxStore(database);
    var sagas = new SqliteSagaStore(database, new ObjectMapper());
    var audit = new SqliteAuditStore(database);
    var eventAudit = new SqliteEventAuditStore(database);
    var inbox = new SqliteCommandInbox(database);
    var deadLetters = new SqliteDeadLetterQueue(database);
    var id = OutboxEntryId.of("origin-1");
    var sagaId = SagaId.of("origin-saga-1");
    var type = SagaType.of("Origin");
    var bug = new IllegalStateException("a bug in the statement layer");
    statements.set(() -> bug);

    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put("outbox save", () -> outbox.save(OutboxEntry.pending(id, "{}", "Event", ORDER)));
    calls.put("outbox claim", () -> outbox.loadPending(10));
    calls.put("outbox mark delivered", () -> outbox.markDelivered(id, "me"));
    calls.put("outbox mark retry", () -> outbox.markRetry(id, 1, "e", Duration.ZERO, "me"));
    calls.put("outbox delete", () -> outbox.delete(id));
    calls.put("outbox find", () -> outbox.findById(id));
    calls.put("outbox find by status", () -> outbox.findByStatus(OutboxStatus.FAILED, 10));
    calls.put(
        "saga create",
        () -> sagas.create(sagaId, type, new OriginState("one"), SagaStatus.RUNNING));
    calls.put("saga load", () -> sagas.load(sagaId, type, OriginState.class));
    calls.put("saga row facts", () -> sagas.loadRowFacts(sagaId, type));
    calls.put("saga by status", () -> sagas.findByStatus(type, SagaStatus.RUNNING, 10));
    calls.put("saga compensating", () -> sagas.findCompensating(type, Instant.EPOCH, 10));
    calls.put(
        "audit save",
        () ->
            audit.save(
                new AuditEntry(
                    CommandId.of("c-1"),
                    "Place",
                    null,
                    null,
                    null,
                    Instant.EPOCH,
                    AuditOutcome.SUCCESS,
                    null,
                    0,
                    null)));
    calls.put(
        "event audit save",
        () ->
            eventAudit.saveAll(
                List.of(
                    new EventAuditEntry(
                        EventId.of("e-1"),
                        EventType.of("Placed"),
                        ORDER,
                        new Version(1),
                        CommandId.of("c-1"),
                        CorrelationId.of("corr"),
                        null,
                        null,
                        Instant.EPOCH))));
    calls.put("inbox find", () -> inbox.find(IdempotencyKey.of("k-1")));
    calls.put("dead letter read", () -> deadLetters.read(10));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run).as(call.getKey()).isSameAs(bug);
    }
  }

  /**
   * The runners read an {@link UnsupportedOperationException} from a counting or lookup read as
   * "this store cannot answer" and switch a gauge or a lookup off for the process. One the driver
   * raises is a failure of the storage, so those reads keep reporting it as a store failure.
   */
  @Test
  void anUnsupportedOperationOfTheDriverInASamplingReadIsAStoreFailure() {
    SqliteDatabase database = database("unsupported.db");
    var outbox = new SqliteOutboxStore(database);
    var sagas = new SqliteSagaStore(database, new ObjectMapper());
    var deadLetters = new SqliteDeadLetterQueue(database);
    var refused = new UnsupportedOperationException("not supported by this proxy");
    statements.set(() -> refused);

    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put("outbox count", () -> outbox.countByStatus(OutboxStatus.PENDING));
    calls.put("outbox blockage", outbox::sampleBlockage);
    calls.put("saga count", () -> sagas.countByStatus(SagaType.of("Origin"), SagaStatus.FAULTED));
    calls.put("dead letter count", deadLetters::countPending);
    calls.put(
        "dead letter by key", () -> deadLetters.findByIdempotencyKey(IdempotencyKey.of("k-1")));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventStoreException.class)
          .cause()
          .isSameAs(refused);
    }
  }

  /**
   * The saga dead-letter replayer reads an {@link UnsupportedOperationException} from the shield
   * clear, a write, as "this store does not implement it". One the driver raises in a store write
   * is a failure of the storage, so every write reports it as a store failure.
   */
  @Test
  void anUnsupportedOperationOfTheDriverInAWriteIsAStoreFailure() {
    SqliteDatabase database = database("unsupported-write.db");
    var sagaDeadLetters = new SqliteSagaDeadLetterStore(database);
    var refused = new UnsupportedOperationException("not supported by this proxy");
    statements.set(() -> refused);

    assertThatThrownBy(
            () -> sagaDeadLetters.clearShieldIfDrained(SagaId.of("s-1"), SagaType.of("Origin")))
        .isExactlyInstanceOf(EventStoreException.class)
        .cause()
        .isSameAs(refused);
  }

  /** A stored row the types refuse on decode is a store failure, not an argument error. */
  @Test
  void aStoredRowTheTypesRefuseIsAStoreFailureWithTheRefusalAsItsDirectCause() throws Exception {
    SqliteDatabase database = database("corrupt.db");
    execute(
        database,
        "INSERT INTO outbox_events (entry_id, payload, payload_type, status, created_at)"
            + " VALUES ('corrupt-1', '{}', 'Event', 'NOT_A_STATUS', 0)");
    // A blank id, which OutboxEntryId refuses, on a row the claim and a status read find.
    execute(
        database,
        "INSERT INTO outbox_events (entry_id, payload, payload_type, status, created_at,"
            + " aggregate_type, aggregate_id) VALUES ('', '{}', 'Event', 'PENDING', 0, 'order',"
            + " 'corrupt-2')");
    execute(
        database,
        "INSERT INTO saga_state (saga_id, saga_type, status, state_json, created_at, updated_at,"
            + " deadline_from) VALUES ('corrupt-saga-1', 'Corrupt', 'NOT_A_STATUS', '{}', 0, 0, 0)");
    execute(
        database,
        "INSERT INTO saga_state (saga_id, saga_type, status, state_json, created_at, updated_at,"
            + " deadline_from) VALUES ('', 'Corrupt', 'RUNNING', '{}', 0, 0, 0)");
    execute(
        database,
        "INSERT INTO dead_letter_queue (command_id, command_type, payload, error_type, attempts,"
            + " first_attempt_at, published_at) VALUES ('', 'Place', '{}', 'E', 1, 0, 0)");
    execute(
        database,
        "INSERT INTO command_inbox (idempotency_key, command_type, aggregate_type, aggregate_id,"
            + " final_version, global_offsets, processed_at)"
            + " VALUES ('k-corrupt', 'Place', 'order', 'o-1', 1, '[-1]', 0)");
    execute(
        database,
        "INSERT INTO projection_dead_letters (projection_name, from_offset, to_offset, batch_size,"
            + " error_type, attempts, failed_at) VALUES ('', 1, 2, 2, 'E', 1, 0)");

    var outbox = new SqliteOutboxStore(database);
    var sagas = new SqliteSagaStore(database, new ObjectMapper());
    var corruptSaga = SagaId.of("corrupt-saga-1");
    var corruptType = SagaType.of("Corrupt");
    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put("outbox find", () -> outbox.findById(OutboxEntryId.of("corrupt-1")));
    calls.put("outbox find by status", () -> outbox.findByStatus(OutboxStatus.PENDING, 100));
    calls.put("outbox claim", () -> outbox.loadPending(100));
    calls.put("saga load", () -> sagas.load(corruptSaga, corruptType, OriginState.class));
    calls.put("saga row facts", () -> sagas.loadRowFacts(corruptSaga, corruptType));
    calls.put("saga by status", () -> sagas.findByStatus(corruptType, SagaStatus.RUNNING, 100));
    calls.put("dead letter read", () -> new SqliteDeadLetterQueue(database).read(100));
    calls.put(
        "inbox find", () -> new SqliteCommandInbox(database).find(IdempotencyKey.of("k-corrupt")));
    calls.put(
        "projection dead letter", () -> new SqliteProjectionDeadLetterStore(database).readAll(100));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventStoreException.class)
          .hasCauseInstanceOf(IllegalArgumentException.class);
    }
  }

  /**
   * A stored offset the types refuse (a hand-edited checkpoint or event row) is a store failure,
   * not an argument error.
   */
  @Test
  void aStoredOffsetTheTypesRefuseIsAStoreFailureWithTheRefusalAsItsDirectCause() throws Exception {
    SqliteDatabase database = database("offsets.db");
    execute(
        database,
        "INSERT INTO subscription_checkpoint (projection_name, last_offset)"
            + " VALUES ('corrupt_view', -1)");
    execute(
        database,
        "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
            + " event_type, payload, metadata, created_at)"
            + " VALUES (-5, 'order', 'corrupt-1', 1, 'ContractEvent', '{}', '{}', 0)");
    var events =
        new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
            .create();
    var offsets = new SqliteOffsetStore(database);

    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put("checkpoint read", () -> offsets.getLastOffset(ProjectionName.of("corrupt_view")));
    calls.put("last global offset", events::lastGlobalOffset);
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventStoreException.class)
          .hasCauseExactlyInstanceOf(IllegalArgumentException.class);
    }
  }

  /**
   * A stored event whose type the types refuse is an unreadable stored event on every read, never a
   * top-level argument error.
   */
  @Test
  void aStoredEventTypeTheTypesRefuseIsAnUnreadableStoredEvent() throws Exception {
    SqliteDatabase database = database("event-type.db");
    var events =
        new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
            .create();
    events.append(ORDER, List.of(envelope(1, Instant.EPOCH)), Version.initial());
    execute(database, "UPDATE event_stream SET event_type = '' WHERE aggregate_id = 'order-1'");

    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put("load", () -> events.load(ORDER));
    calls.put("readStream", () -> events.readStream(ORDER, Version.initial(), 10));
    calls.put("readGlobalStream", () -> events.readGlobalStream(GlobalOffset.initial(), 10));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventDeserializationException.class)
          .hasCauseExactlyInstanceOf(IllegalArgumentException.class);
    }
  }

  /** A snapshot whose stored version the types refuse is not used: the load replays the events. */
  @Test
  void aSnapshotWhoseStoredVersionTheTypesRefuseIsNotUsed() throws Exception {
    SqliteDatabase database = database("snapshot-version.db");
    var events =
        new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
            .create();
    events.append(ORDER, List.of(envelope(1, Instant.EPOCH)), Version.initial());
    events.saveSnapshot(ORDER, new Version(1), new EventStoreContract.ContractState("snap"));
    execute(database, "UPDATE snapshot_store SET version = -1 WHERE aggregate_id = 'order-1'");

    var history = events.load(ORDER);

    assertThat(history.snapshotState()).isNull();
    assertThat(history.events()).hasSize(1);
    assertThat(history.version()).isEqualTo(new Version(1));
  }

  /**
   * An offset counter the types refuse fails the append as a store failure, and nothing is stored.
   */
  @Test
  void anAppendFromACounterTheTypesRefuseIsAStoreFailureAndStoresNothing() throws Exception {
    SqliteDatabase database = database("counter.db");
    var events =
        new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
            .create();
    // After the factory's schema validation, which refuses a counter behind the stored events.
    execute(database, "UPDATE global_offset_counter SET next_value = -10 WHERE id = 1");

    assertThatThrownBy(
            () -> events.append(ORDER, List.of(envelope(1, Instant.EPOCH)), Version.initial()))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasCauseExactlyInstanceOf(IllegalArgumentException.class);
    assertThat(events.readStream(ORDER, Version.initial(), 10)).isEmpty();
  }

  /**
   * A caller's instant the store cannot keep is the caller's argument error, refused before any
   * statement runs.
   */
  @Test
  void aCallerInstantTheStoreCannotKeepIsRefusedBeforeAnyStatement() {
    SqliteDatabase database = database("instant.db");
    var audit = new SqliteAuditStore(database);
    var eventAudit = new SqliteEventAuditStore(database);
    statements.set(() -> new IllegalStateException("no statement may run"));

    assertThatThrownBy(
            () ->
                audit.save(
                    new AuditEntry(
                        CommandId.of("c-1"),
                        "Place",
                        null,
                        null,
                        null,
                        Instant.MAX,
                        AuditOutcome.SUCCESS,
                        null,
                        0,
                        null)))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> eventAudit.saveAll(List.of(eventAuditEntry(Instant.MAX))))
        .isExactlyInstanceOf(IllegalArgumentException.class);
  }

  /**
   * On the append path the audit time comes from the envelope the append was handed; one the store
   * cannot keep fails the append as a store failure, as on PostgreSQL, and nothing is stored.
   */
  @Test
  void anAppendWhoseAuditTimeCannotBeKeptIsAStoreFailureAndStoresNothing() {
    SqliteDatabase database = database("append-instant.db");
    var events =
        new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
            .eventAuditStore(new SqliteEventAuditStore(database))
            .create();

    assertThatThrownBy(
            () -> events.append(ORDER, List.of(envelope(1, Instant.MAX)), Version.initial()))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to save event audit entries")
        .hasCauseExactlyInstanceOf(IllegalArgumentException.class);
    assertThat(events.lastGlobalOffset()).isEqualTo(GlobalOffset.initial());
  }

  private static EventAuditEntry eventAuditEntry(Instant occurredAt) {
    return new EventAuditEntry(
        EventId.of("e-1"),
        EventType.of("Placed"),
        ORDER,
        new Version(1),
        CommandId.of("c-1"),
        CorrelationId.of("corr"),
        null,
        null,
        occurredAt);
  }

  private static EventEnvelope envelope(long version, Instant occurredAt) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        ORDER,
        new Version(version),
        EventStoreContract.EVENT_TYPE,
        new ContractEvent("v" + version),
        new EventMetadata(
            EventId.of("e-" + version),
            CommandId.of("c-" + version),
            null,
            CorrelationId.of("corr"),
            null,
            null,
            occurredAt));
  }
}
