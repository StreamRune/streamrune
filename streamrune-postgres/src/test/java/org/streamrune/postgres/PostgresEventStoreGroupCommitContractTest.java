package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStore;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.EventStoreValueContract;
import org.streamrune.test.PartitionedReadContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The shared event-store contract against {@link PostgresEventStore} in {@link
 * AppendMode#GROUP_COMMIT group-commit mode}, set up as {@link PostgresEventStoreContractTest} sets
 * up a single-flight store: on the shipped baseline, with a command inbox and a transactional
 * outbox, its snapshots purged by {@link PostgresSnapshotStorePurger} and its writes killed by
 * {@link PostgresCrashPoints}. Every store a case builds is closed after it, so that no batcher
 * thread outlives its case.
 */
@Testcontainers
class PostgresEventStoreGroupCommitContractTest extends EventStoreContract {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("event_store_group_commit_contract");

  static PGSimpleDataSource dataSource;

  static PostgresCrashPoints crashPoints;

  /** The stores built for the running case, closed after it. */
  private final List<PostgresEventStore> built = new ArrayList<>();

  @BeforeAll
  static void initSchema() {
    dataSource = connections();
    new PostgresEventStoreFactory(dataSource, Setup.defaults().registry()).create();
    crashPoints = new PostgresCrashPoints(dataSource);
    crashPoints.install();
  }

  @AfterEach
  void closeStores() {
    built.forEach(PostgresEventStore::close);
    built.clear();
  }

  /** A data source of its own over the container's database: one process's connections. */
  private static PGSimpleDataSource connections() {
    var connections = new PGSimpleDataSource();
    connections.setUrl(PG.getJdbcUrl());
    connections.setUser(PG.getUsername());
    connections.setPassword(PG.getPassword());
    return connections;
  }

  /** Empties the tables, as a freshly created database has them, with no crash point armed. */
  @Override
  protected EventStore newStore(Setup setup) {
    crashPoints.disarm();
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("TRUNCATE event_stream, command_inbox, snapshot_store, outbox_events");
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
    return build(dataSource, setup);
  }

  /**
   * A new store over the same database, with a data source of its own, as another process would
   * build it; nothing is emptied.
   */
  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    return build(connections(), setup);
  }

  /** A group-commit store over {@code source}, whose connections die when a point is armed. */
  private EventStore build(PGSimpleDataSource source, Setup setup) {
    DataSource connections = crashPoints.connections(source);
    PostgresEventStore store =
        PostgresEventStore.builder()
            .dataSource(connections)
            .typeRegistry(setup.registry())
            .cryptoEngine(setup.crypto())
            .upcasters(setup.upcasters())
            .migrations(setup.migrations())
            .commandInbox(new PostgresCommandInbox(connections))
            .outboxStore(new PostgresOutboxStore(connections))
            .outboxEventMapper(OUTBOX_MAPPER)
            .appendMode(AppendMode.GROUP_COMMIT)
            .build();
    built.add(store);
    return store;
  }

  @Override
  protected boolean supportsCrashInjection() {
    return true;
  }

  @Override
  protected void crashAt(EventStore store, CrashPoint point) {
    crashPoints.arm(point);
  }

  @Override
  protected boolean supportsTransactionalOutbox() {
    return true;
  }

  @Override
  protected OutboxStore outboxOf(EventStore store) {
    return new PostgresOutboxStore(dataSource);
  }

  @Override
  protected boolean purgeSnapshot(StreamId streamId) {
    new PostgresSnapshotStorePurger(dataSource, subject -> List.of(streamId))
        .purge(SubjectId.of("contract-subject"));
    return true;
  }

  /**
   * The global offsets are gap-free in this mode too: the rows of a batch that died before its
   * commit are rolled back with it, and the next append takes the offset right above the head.
   */
  @Test
  void theNextAppendTakesTheOffsetsOfAnAppendKilledBeforeItsCommit() {
    store.append(A, events(A, 1, 2), Version.initial());
    crashAt(store, CrashPoint.AFTER_FIRST_EVENT_WRITE);
    assertThrows(Throwable.class, () -> store.append(A, events(A, 3, 2), new Version(2)));

    EventStore restarted = reopen(store, Setup.defaults());

    assertEquals(
        List.of(GlobalOffset.of(3), GlobalOffset.of(4)),
        restarted.append(B, events(B, 1, 2), Version.initial()).globalOffsets());
  }

  @Test
  void aNewStoreHandsOutOffsetOneAgain() {
    store.append(A, events(A, 1, 2), Version.initial());

    EventStore fresh = newStore(Setup.defaults());

    assertEquals(
        List.of(GlobalOffset.of(1)),
        fresh.append(B, events(B, 1, 1), Version.initial()).globalOffsets(),
        "the first event of emptied storage takes offset 1, as in a freshly created database");
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A group-commit store over a data source of its own that fails every borrow. */
  @Override
  protected EventStore storeWithFailingStorage(StorageFailure kind) {
    var failing = new FaultInjectingDataSource(dataSource).failEveryCall(kind);
    PostgresEventStore store =
        PostgresEventStore.builder()
            .dataSource(failing)
            .typeRegistry(Setup.defaults().registry())
            .commandInbox(new PostgresCommandInbox(failing))
            .appendMode(AppendMode.GROUP_COMMIT)
            .build();
    built.add(store);
    return store;
  }

  /** {@link EventStoreValueContract} on the same store. */
  @Nested
  class StoredValues extends EventStoreValueContract {
    @Override
    protected EventStore newStore(Setup setup) {
      return PostgresEventStoreGroupCommitContractTest.this.newStore(setup);
    }

    @Override
    protected EventStore reopen(EventStore store, Setup setup) {
      return PostgresEventStoreGroupCommitContractTest.this.reopen(store, setup);
    }
  }

  /** {@link PartitionedReadContract} on the same store. */
  @Nested
  class PartitionedRead extends PartitionedReadContract {
    @Override
    protected EventStore newStore(EventStoreContract.Setup setup) {
      return PostgresEventStoreGroupCommitContractTest.this.newStore(setup);
    }
  }
}
