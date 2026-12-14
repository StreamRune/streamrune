package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventDeserializationException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.backend.AppendMode;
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
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Where a failure of a store operation comes from decides what the caller sees: a failure of the
 * storage is an {@link EventStoreException} with the original as its cause; a stored value that
 * does not decode is a plain {@link EventStoreException} with the decode failure as its direct
 * cause; an unchecked failure raised between the storage calls is the store's or the caller's, and
 * passes unchanged.
 */
@Testcontainers
class PostgresStoreFailureOriginTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("failure_origin");

  static PGSimpleDataSource dataSource;

  record OriginState(String step) implements SagaState {
    @Override
    public SagaStatus status() {
      return SagaStatus.RUNNING;
    }
  }

  @BeforeAll
  static void migrate() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    org.flywaydb.core.Flyway.configure()
        .dataSource(dataSource)
        .locations(PostgresEventStoreFactory.EVENT_STORE_MIGRATION_LOCATION)
        .table(PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE)
        .load()
        .migrate();
  }

  /**
   * {@link #dataSource}'s connections, with every statement preparation failing with {@code fault}.
   */
  private static DataSource statementsFailWith(Supplier<RuntimeException> fault) {
    return faulty((method, args) -> method.startsWith("prepare") ? fault.get() : null);
  }

  /** Which connection call fails, and with what; {@code null} lets the call through. */
  @FunctionalInterface
  private interface Fault {
    Throwable of(String method, Object[] args);
  }

  /** {@link #dataSource}'s connections, with the calls {@code fault} picks failing. */
  private static DataSource faulty(Fault fault) {
    return (DataSource)
        Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              Object result;
              try {
                result = method.invoke(dataSource, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
              if (!"getConnection".equals(method.getName())) {
                return result;
              }
              Connection real = (Connection) result;
              return Proxy.newProxyInstance(
                  Connection.class.getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (p, m, a) -> {
                    Throwable failure = fault.of(m.getName(), a);
                    if (failure != null) {
                      throw failure;
                    }
                    try {
                      return m.invoke(real, a);
                    } catch (InvocationTargetException e) {
                      throw e.getCause();
                    }
                  });
            });
  }

  private static void execute(String sql) throws SQLException {
    try (Connection conn = dataSource.getConnection();
        Statement st = conn.createStatement()) {
      st.execute(sql);
    }
  }

  /**
   * An unchecked exception raised inside an operation, outside the borrow and the decode of a row,
   * is not a storage failure the store knows about: it reaches the caller as the same instance.
   */
  @Test
  void anUncheckedFailureBetweenTheStorageCallsPassesUnchanged() {
    var bug = new IllegalStateException("a bug in the statement layer");
    DataSource failing = statementsFailWith(() -> bug);
    var outbox = new PostgresOutboxStore(failing);
    var sagas = new PostgresSagaStore(failing, new ObjectMapper());
    var audit = new PostgresAuditStore(failing);
    var eventAudit = new PostgresEventAuditStore(failing);
    var id = OutboxEntryId.of("origin-1");
    var sagaId = SagaId.of("origin-saga-1");
    var type = SagaType.of("origin");
    var state = new OriginState("one");

    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put(
        "outbox save",
        () -> outbox.save(OutboxEntry.pending(id, "{}", "Event", TestStreams.stream("o-1"))));
    calls.put("outbox claim", () -> outbox.loadPending(10));
    calls.put("outbox mark delivered", () -> outbox.markDelivered(id, "me"));
    calls.put("outbox mark failed", () -> outbox.markFailed(id, 1, "e", "me"));
    calls.put(
        "outbox mark retry", () -> outbox.markRetry(id, 1, "e", java.time.Duration.ZERO, "me"));
    calls.put("outbox delete", () -> outbox.delete(id));
    calls.put("outbox find", () -> outbox.findById(id));
    calls.put("outbox find by status", () -> outbox.findByStatus(OutboxStatus.FAILED, 10));
    calls.put("outbox reset", () -> outbox.resetFailedToPending(id));
    calls.put("outbox skip", () -> outbox.skipFailed(id, "operator", "reason"));
    calls.put("saga create", () -> sagas.create(sagaId, type, state, SagaStatus.RUNNING));
    calls.put("saga update", () -> sagas.update(sagaId, type, state, SagaStatus.RUNNING, 1L));
    calls.put("saga mark faulted", () -> sagas.markFaulted(sagaId, type, 1L));
    calls.put("saga shield", () -> sagas.setDeadLetterPending(sagaId, type, true));
    calls.put("saga load", () -> sagas.load(sagaId, type, OriginState.class));
    calls.put("saga row facts", () -> sagas.loadRowFacts(sagaId, type));
    calls.put("saga delete", () -> sagas.delete(sagaId, type));
    calls.put("saga timed out", () -> sagas.findTimedOut(type, Instant.EPOCH, 10));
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
                    new org.streamrune.core.audit.EventAuditEntry(
                        org.streamrune.core.types.EventId.of("e-1"),
                        new org.streamrune.core.types.EventType("Placed"),
                        TestStreams.stream("order-1"),
                        new org.streamrune.core.types.Version(1),
                        CommandId.of("c-1"),
                        org.streamrune.core.types.CorrelationId.of("corr"),
                        null,
                        null,
                        Instant.EPOCH))));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run).as(call.getKey()).isSameAs(bug);
    }
  }

  /**
   * The runners read an {@link UnsupportedOperationException} from a sampling read as "this store
   * cannot answer" and switch the gauge off for the process. One the driver raises is a failure of
   * the storage, so those reads keep reporting it as a store failure.
   */
  @Test
  void anUnsupportedOperationOfTheDriverInASamplingReadIsAStoreFailure() {
    var refused = new UnsupportedOperationException("not supported by this proxy");
    DataSource failing = statementsFailWith(() -> refused);
    var outbox = new PostgresOutboxStore(failing);
    var sagas = new PostgresSagaStore(failing, new ObjectMapper());

    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put("outbox count", () -> outbox.countByStatus(OutboxStatus.PENDING));
    calls.put("outbox blockage", outbox::sampleBlockage);
    calls.put("saga count", () -> sagas.countByStatus(SagaType.of("origin"), SagaStatus.FAULTED));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventStoreException.class)
          .cause()
          .isSameAs(refused);
    }
  }

  /** A stored row the types refuse on decode is a store failure, not an argument error. */
  @Test
  void aStoredRowTheTypesRefuseIsAStoreFailureWithTheRefusalAsItsDirectCause() throws Exception {
    execute(
        "INSERT INTO outbox_events (entry_id, payload, payload_type, status)"
            + " VALUES ('corrupt-1', '{}', 'Event', 'NOT_A_STATUS')");
    // A blank id, which OutboxEntryId refuses, on a row the claim and a status read find.
    execute(
        "INSERT INTO outbox_events (entry_id, payload, payload_type, status, aggregate_type,"
            + " aggregate_id) VALUES ('', '{}', 'Event', 'PENDING', 'test', 'corrupt-2')");
    execute(
        "INSERT INTO saga_state (saga_id, saga_type, status, state_json)"
            + " VALUES ('corrupt-saga-1', 'corrupt', 'NOT_A_STATUS', '{}')");
    execute(
        "INSERT INTO dead_letter_queue (command_id, command_type, payload, error_type, attempts,"
            + " first_attempt_at) VALUES ('', 'Place', '{}', 'E', 1, NOW())");
    execute(
        "INSERT INTO audit_log (command_id, command_type, occurred_at, outcome)"
            + " VALUES ('corrupt-c-1', 'Place', NOW(), 'NOT_AN_OUTCOME')");
    execute(
        "INSERT INTO projection_dead_letters (projection_name, from_offset, to_offset,"
            + " batch_size, error_type, attempts) VALUES ('', 1, 2, 2, 'E', 1)");

    var outbox = new PostgresOutboxStore(dataSource);
    var sagas = new PostgresSagaStore(dataSource, new ObjectMapper());
    var corruptSaga = SagaId.of("corrupt-saga-1");
    var corruptType = SagaType.of("corrupt");
    Map<String, Runnable> calls = new LinkedHashMap<>();
    calls.put("outbox find", () -> outbox.findById(OutboxEntryId.of("corrupt-1")));
    calls.put("outbox find by status", () -> outbox.findByStatus(OutboxStatus.PENDING, 100));
    calls.put("outbox claim", () -> outbox.loadPending(100));
    calls.put("saga load", () -> sagas.load(corruptSaga, corruptType, OriginState.class));
    calls.put("saga row facts", () -> sagas.loadRowFacts(corruptSaga, corruptType));
    calls.put("dead letter read", () -> new PostgresDeadLetterQueue(dataSource).read(100));
    calls.put(
        "command audit",
        () ->
            new PostgresCommandAuditQuery(dataSource).findByCommandId(CommandId.of("corrupt-c-1")));
    calls.put(
        "projection dead letter",
        () -> new PostgresProjectionDeadLetterStore(dataSource).readAll(100));
    for (var call : calls.entrySet()) {
      assertThatThrownBy(call.getValue()::run)
          .as(call.getKey())
          .isExactlyInstanceOf(EventStoreException.class)
          .hasCauseInstanceOf(IllegalArgumentException.class);
    }
  }

  /**
   * A restore of autoCommit that fails unchecked after a failed read is suppressed on the read's
   * failure; a connection that throws the read's own failure again from its rollback changes
   * nothing (no self-suppression).
   */
  @Test
  void aCleanupFailureAfterAFailedReadNeverReplacesTheReadsFailure() {
    var statement = new SQLException("injected read failure", "XX000");
    var restore = new IllegalStateException("injected autoCommit restore failure");
    DataSource restoreFails =
        faulty(
            (method, args) -> {
              if ("setAutoCommit".equals(method) && Boolean.TRUE.equals(args[0])) {
                return restore;
              }
              return isLoadRead(method, args) ? statement : null;
            });
    var events =
        PostgresEventStore.builder()
            .dataSource(restoreFails)
            .typeRegistry(EventStoreContract.Setup.defaults().registry())
            .build();
    assertThatThrownBy(() -> events.load(TestStreams.stream("cleanup-restore")))
        .isExactlyInstanceOf(EventStoreException.class)
        .satisfies(
            thrown -> {
              assertThat(thrown.getCause()).isSameAs(statement);
              assertThat(statement.getSuppressed()).containsExactly(restore);
            });

    var again = new SQLException("injected read failure, thrown again", "XX000");
    DataSource sameInstance =
        faulty(
            (method, args) -> "rollback".equals(method) || isLoadRead(method, args) ? again : null);
    var sameEvents =
        PostgresEventStore.builder()
            .dataSource(sameInstance)
            .typeRegistry(EventStoreContract.Setup.defaults().registry())
            .build();
    assertThatThrownBy(() -> sameEvents.load(TestStreams.stream("cleanup-same")))
        .isExactlyInstanceOf(EventStoreException.class)
        .satisfies(
            thrown -> {
              assertThat(thrown.getCause()).isSameAs(again);
              assertThat(again.getSuppressed()).isEmpty();
            });
  }

  private static boolean isLoadRead(String method, Object[] args) {
    return method.startsWith("prepare") && ((String) args[0]).startsWith("SELECT global_offset");
  }

  /**
   * After an append's rollback, an unchecked failure to restore autoCommit never replaces the
   * append's own failure, in single flight and in group commit.
   */
  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void anUncheckedRestoreAfterAnAppendsRollbackNeverReplacesTheAppendsFailure(AppendMode mode) {
    var statement = new SQLException("injected append failure", "XX000");
    DataSource failing =
        faulty(
            (method, args) -> {
              if ("setAutoCommit".equals(method) && Boolean.TRUE.equals(args[0])) {
                return new IllegalStateException("injected autoCommit restore failure");
              }
              return method.startsWith("prepare") ? statement : null;
            });
    try (var events =
        PostgresEventStore.builder()
            .dataSource(failing)
            .typeRegistry(EventStoreContract.Setup.defaults().registry())
            .appendMode(mode)
            .build()) {
      var stream = TestStreams.stream("restore-" + mode);
      assertThatThrownBy(
              () ->
                  events.append(
                      stream,
                      List.of(
                          EventStoreFixture.event(
                              stream,
                              new Version(1),
                              EventStoreContract.EVENT_TYPE,
                              new EventStoreContract.ContractEvent("v1"))),
                      Version.initial()))
          .isInstanceOf(EventStoreException.class)
          .satisfies(
              thrown ->
                  assertThat(
                          java.util.stream.Stream.iterate(
                              thrown.getCause(), c -> c != null, Throwable::getCause))
                      .anyMatch(cause -> cause == statement));
    }
  }

  /**
   * A read whose statement fails and whose rollback then fails too reports the statement's failure,
   * with the rollback's attached as suppressed: a cleanup never replaces the failure in flight.
   */
  @Test
  void aFailedRollbackAfterAFailedReadIsSuppressedOnTheReadsFailure() {
    var statement = new SQLException("injected read failure", "XX000");
    var rollback = new SQLException("injected rollback failure", "08006");
    DataSource failing =
        faulty(
            (method, args) -> {
              if ("rollback".equals(method)) {
                return rollback;
              }
              boolean read =
                  method.startsWith("prepare")
                      && (((String) args[0]).startsWith("SELECT global_offset")
                          || ((String) args[0]).startsWith("SELECT data FROM"));
              return read ? statement : null;
            });
    var events =
        new PostgresEventStoreFactory(failing, EventStoreContract.Setup.defaults().registry())
            .create();
    var readModels = new JdbcProjectionRepository(failing);

    assertThatThrownBy(() -> events.load(TestStreams.stream("cleanup-1")))
        .isExactlyInstanceOf(EventStoreException.class)
        .satisfies(
            thrown -> {
              assertThat(thrown.getCause()).isSameAs(statement);
              assertThat(statement.getSuppressed()).containsExactly(rollback);
            });
    assertThatThrownBy(() -> readModels.findAll(ProjectionName.of("cleanup_view"), Object.class))
        .isExactlyInstanceOf(EventStoreException.class)
        .satisfies(
            thrown -> {
              assertThat(thrown.getCause()).isSameAs(statement);
              assertThat(thrown.getSuppressed()).containsExactly(rollback);
            });
  }

  /**
   * A saga type a conflicting create finds stored, but that does not decode, is a store failure.
   * The baseline's CHECK refuses such a row; a schema made without it can hold one.
   */
  @Test
  void aConflictingRowWhoseTypeDoesNotDecodeIsAStoreFailure() throws Exception {
    execute("ALTER TABLE saga_state DROP CONSTRAINT saga_state_saga_type_syntax");
    try {
      execute(
          "INSERT INTO saga_state (saga_id, saga_type, status, state_json)"
              + " VALUES ('blank-type-1', ' ', 'RUNNING', '{}')");
      var sagas = new PostgresSagaStore(dataSource, new ObjectMapper());

      assertThatThrownBy(
              () ->
                  sagas.create(
                      SagaId.of("blank-type-1"),
                      SagaType.of("origin"),
                      new OriginState("one"),
                      SagaStatus.RUNNING))
          .isExactlyInstanceOf(EventStoreException.class)
          .hasCauseInstanceOf(IllegalArgumentException.class);
    } finally {
      execute("DELETE FROM saga_state WHERE saga_id = 'blank-type-1'");
      execute(
          "ALTER TABLE saga_state ADD CONSTRAINT saga_state_saga_type_syntax"
              + " CHECK (saga_type ~ '^[a-z][a-z0-9._-]{0,99}$')");
    }
  }

  /**
   * A stored offset the types refuse (a hand-edited checkpoint or event row) is a store failure,
   * not an argument error.
   */
  @Test
  void aStoredOffsetTheTypesRefuseIsAStoreFailureWithTheRefusalAsItsDirectCause() throws Exception {
    execute(
        "INSERT INTO subscription_checkpoint (projection_name, last_offset)"
            + " VALUES ('corrupt_view', -1)");
    execute(
        "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
            + " event_type, payload, metadata)"
            + " VALUES (-5, 'test', 'corrupt-offset-1', 1, 'TestEvent', '{}', '{}')");
    try {
      // Without the validation, which refuses a checkpoint above the highest stored offset.
      var events =
          new PostgresEventStoreFactory(dataSource, EventStoreContract.Setup.defaults().registry())
              .validateSchema(false)
              .create();
      var offsets = new PostgresOffsetStore(dataSource);

      Map<String, Runnable> calls = new LinkedHashMap<>();
      calls.put("checkpoint read", () -> offsets.getLastOffset(ProjectionName.of("corrupt_view")));
      calls.put("last global offset", events::lastGlobalOffset);
      for (var call : calls.entrySet()) {
        assertThatThrownBy(call.getValue()::run)
            .as(call.getKey())
            .isExactlyInstanceOf(EventStoreException.class)
            .hasCauseExactlyInstanceOf(IllegalArgumentException.class);
      }
    } finally {
      execute("DELETE FROM event_stream WHERE global_offset = -5");
    }
  }

  /**
   * A stored event whose type the types refuse is an unreadable stored event on every read, never a
   * top-level argument error.
   */
  @Test
  void aStoredEventTypeTheTypesRefuseIsAnUnreadableStoredEvent() throws Exception {
    var events =
        new PostgresEventStoreFactory(dataSource, EventStoreContract.Setup.defaults().registry())
            .create();
    var stream = StreamId.of(AggregateType.of("origin"), AggregateId.of("blank-type"));
    events.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream,
                new Version(1),
                EventStoreContract.EVENT_TYPE,
                new EventStoreContract.ContractEvent("v1"))),
        Version.initial());
    execute("UPDATE event_stream SET event_type = '' WHERE aggregate_id = 'blank-type'");
    try {
      Map<String, Runnable> calls = new LinkedHashMap<>();
      calls.put("load", () -> events.load(stream));
      calls.put("readStream", () -> events.readStream(stream, Version.initial(), 10));
      calls.put("readGlobalStream", () -> events.readGlobalStream(GlobalOffset.initial(), 10_000));
      for (var call : calls.entrySet()) {
        assertThatThrownBy(call.getValue()::run)
            .as(call.getKey())
            .isExactlyInstanceOf(EventDeserializationException.class)
            .hasCauseExactlyInstanceOf(IllegalArgumentException.class);
      }
    } finally {
      execute("DELETE FROM event_stream WHERE aggregate_id = 'blank-type'");
    }
  }

  /** A snapshot whose stored version the types refuse is not used: the load replays the events. */
  @Test
  void aSnapshotWhoseStoredVersionTheTypesRefuseIsNotUsed() throws Exception {
    var events =
        new PostgresEventStoreFactory(dataSource, EventStoreContract.Setup.defaults().registry())
            .create();
    var stream = StreamId.of(AggregateType.of("origin"), AggregateId.of("bad-snapshot"));
    try {
      events.append(
          stream,
          List.of(
              EventStoreFixture.event(
                  stream,
                  new Version(1),
                  EventStoreContract.EVENT_TYPE,
                  new EventStoreContract.ContractEvent("v1"))),
          Version.initial());
      events.saveSnapshot(stream, new Version(1), new EventStoreContract.ContractState("snap"));
      execute("UPDATE snapshot_store SET version = -1 WHERE aggregate_id = 'bad-snapshot'");

      var history = events.load(stream);

      assertThat(history.snapshotState()).isNull();
      assertThat(history.events()).hasSize(1);
      assertThat(history.version()).isEqualTo(new Version(1));
    } finally {
      execute("DELETE FROM snapshot_store WHERE aggregate_id = 'bad-snapshot'");
      execute("DELETE FROM event_stream WHERE aggregate_id = 'bad-snapshot'");
    }
  }

  /**
   * A caller's instant the store cannot keep is the caller's argument error, refused before the
   * store borrows a connection.
   */
  @Test
  void aCallerInstantTheStoreCannotKeepIsRefusedBeforeTheBorrow() {
    DataSource noBorrow =
        (DataSource)
            Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                  throw new IllegalStateException("no connection may be borrowed");
                });
    var audit = new PostgresAuditStore(noBorrow);
    var eventAudit = new PostgresEventAuditStore(noBorrow);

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
    assertThatThrownBy(
            () ->
                eventAudit.saveAll(
                    List.of(
                        new EventAuditEntry(
                            EventId.of("e-1"),
                            EventType.of("Placed"),
                            TestStreams.stream("instant-1"),
                            new Version(1),
                            CommandId.of("c-1"),
                            CorrelationId.of("corr"),
                            null,
                            null,
                            Instant.MAX))))
        .isExactlyInstanceOf(IllegalArgumentException.class);
  }
}
