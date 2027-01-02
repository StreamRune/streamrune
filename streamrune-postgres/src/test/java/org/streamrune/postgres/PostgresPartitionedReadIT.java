package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.test.EventStoreContract.EVENT_TYPE;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.PartitionPage;
import org.streamrune.core.projection.StreamPartition;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreContract.ContractEvent;
import org.streamrune.test.EventStoreContract.Setup;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * What the partitioned read of {@link PostgresEventStore} does beyond its contract: the bucket the
 * database computes is the one Java computes, one statement scans a bounded range, a hole does not
 * end a page, and an append in progress is not passed.
 */
@Testcontainers
class PostgresPartitionedReadIT {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("partitioned_read");

  private static final AggregateType TYPE = AggregateType.of("partitioned");

  static PGSimpleDataSource dataSource;

  private PostgresEventStore store;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(dataSource, Setup.defaults().registry()).create();
  }

  @BeforeEach
  void emptyStore() throws SQLException {
    execute("TRUNCATE event_stream");
    store =
        PostgresEventStore.builder()
            .dataSource(dataSource)
            .typeRegistry(Setup.defaults().registry())
            .build();
  }

  private static void execute(String... statements) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      for (String sql : statements) {
        stmt.execute(sql);
      }
    }
  }

  private void append(StreamId stream, long version) {
    store.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream, new Version(version), EVENT_TYPE, new ContractEvent("v" + version))),
        new Version(version - 1));
  }

  private static StreamId stream(String id) {
    return StreamId.of(TYPE, new AggregateId(id));
  }

  private static List<Long> offsets(PartitionPage page) {
    return page.events().stream().map(e -> e.globalOffset().value()).toList();
  }

  @Test
  void theDatabaseComputesTheBucketOfJava() throws SQLException {
    List<StreamId> streams = new ArrayList<>();
    for (String id :
        List.of(
            "1",
            "a:b",
            ":",
            "'",
            "\\",
            "%",
            "\u010D. 2027/15",
            "\uD83D\uDCE6-7",
            "e\u0301",
            "\u00E9",
            "y".repeat(255),
            "\uD83D\uDE00".repeat(255))) {
      streams.add(stream(id));
    }
    for (int i = 0; i < 300; i++) {
      streams.add(stream("order-" + i));
    }
    streams.forEach(stream -> append(stream, 1));

    List<Integer> stored = new ArrayList<>();
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs =
            stmt.executeQuery(
                "SELECT "
                    + PostgresEventStore.STREAM_BUCKET
                    + " FROM event_stream ORDER BY global_offset")) {
      while (rs.next()) {
        stored.add(rs.getInt(1));
      }
    }

    assertEquals(streams.stream().map(StreamPartition::bucketOf).toList(), stored);
  }

  @Test
  void oneReadScansNoMoreThanItsWindow() {
    StreamId only = stream("only");
    for (long version = 1; version <= 20; version++) {
      append(only, version);
    }
    var other = new StreamPartition(2, 1 - StreamPartition.bucketOf(only) % 2);

    PartitionPage first = store.readGlobalStream(GlobalOffset.initial(), 1, other);

    assertEquals(List.of(), first.events());
    assertEquals(GlobalOffset.of(8), first.scannedTo(), "1 event x 2 partitions x 4");
    assertFalse(first.drained());

    PartitionPage last = store.readGlobalStream(GlobalOffset.of(16), 1, other);

    assertEquals(GlobalOffset.of(20), last.scannedTo());
    assertTrue(last.drained());
  }

  @Test
  void aPageThatReachesTheHeadIsDrainedWithItsEvents() {
    StreamId stream = stream("one");
    append(stream, 1);
    append(stream, 2);

    PartitionPage page =
        store.readGlobalStream(GlobalOffset.initial(), 10, new StreamPartition(1, 0));

    assertEquals(List.of(1L, 2L), offsets(page));
    assertTrue(page.drained());
  }

  @Test
  void aFullPageIsScannedToItsLastEvent() {
    StreamId stream = stream("one");
    for (long version = 1; version <= 5; version++) {
      append(stream, version);
    }

    PartitionPage page = store.readGlobalStream(GlobalOffset.of(1), 2, new StreamPartition(1, 0));

    assertEquals(List.of(2L, 3L), offsets(page));
    assertEquals(GlobalOffset.of(3), page.scannedTo());
    assertFalse(page.drained());
  }

  @Test
  void aHoleDoesNotEndAPage() throws SQLException {
    StreamId stream = stream("one");
    for (long version = 1; version <= 6; version++) {
      append(stream, version);
    }
    execute("DELETE FROM event_stream WHERE global_offset IN (1, 3, 4)");

    PartitionPage page =
        store.readGlobalStream(GlobalOffset.initial(), 10, new StreamPartition(1, 0));

    assertEquals(List.of(2L, 5L, 6L), offsets(page));
    assertEquals(GlobalOffset.of(6), page.scannedTo());
  }

  @Test
  void anAppendInProgressIsNotPassed() throws SQLException {
    StreamId first = stream("first");
    append(first, 1);
    append(first, 2);
    var all = new StreamPartition(1, 0);

    try (Connection open = dataSource.getConnection()) {
      open.setAutoCommit(false);
      try (var stmt = open.createStatement()) {
        stmt.execute("SELECT streamrune_take_offsets(1)");
        stmt.execute(
            "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version,"
                + " event_type, payload, metadata, schema_version) SELECT 3, aggregate_type,"
                + " 'second', 1, event_type, payload, metadata, schema_version FROM event_stream"
                + " WHERE global_offset = 1");
      }

      PartitionPage before = store.readGlobalStream(GlobalOffset.initial(), 10, all);
      assertEquals(List.of(1L, 2L), offsets(before));
      assertEquals(GlobalOffset.of(2), before.scannedTo(), "offset 3 may still become readable");

      open.commit();

      assertEquals(List.of(3L), offsets(store.readGlobalStream(before.scannedTo(), 10, all)));
    }
  }

  @Test
  void theLargestPageAndOffsetDoNotOverflow() {
    append(stream("one"), 1);
    var partition = new StreamPartition(StreamPartition.MAX_COUNT, 0);

    PartitionPage wide =
        store.readGlobalStream(GlobalOffset.initial(), Integer.MAX_VALUE, partition);
    PartitionPage far =
        store.readGlobalStream(GlobalOffset.of(Long.MAX_VALUE), Integer.MAX_VALUE, partition);

    assertTrue(wide.drained());
    assertTrue(far.drained());
    assertEquals(GlobalOffset.of(Long.MAX_VALUE), far.scannedTo());
  }

  @Test
  void aLargePageDoesNotWidenTheScanWithoutLimit() throws SQLException {
    append(stream("one"), 1);
    execute(
        "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version, event_type,"
            + " payload, metadata, schema_version) SELECT 3000000, aggregate_type, 'far', 1,"
            + " event_type, payload, metadata, schema_version FROM event_stream");

    PartitionPage page =
        store.readGlobalStream(
            GlobalOffset.initial(), Integer.MAX_VALUE, new StreamPartition(1, 0));

    assertEquals(List.of(1L), offsets(page));
    assertEquals(GlobalOffset.of(1_000_000), page.scannedTo());
    assertFalse(page.drained());
  }

  @Test
  void theReadWalksThePrimaryKey() throws SQLException {
    append(stream("seed"), 1);
    execute(
        "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version, event_type,"
            + " payload, metadata, schema_version) SELECT n, aggregate_type, 'bulk-' || n, 1,"
            + " event_type, payload, metadata, schema_version FROM event_stream,"
            + " generate_series(2, 20000) n",
        "VACUUM ANALYZE event_stream");
    String primaryKey;
    try (var conn = dataSource.getConnection()) {
      try (var stmt = conn.createStatement();
          var rs =
              stmt.executeQuery(
                  "SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE"
                      + " i.indrelid = 'event_stream'::regclass AND i.indisprimary")) {
        rs.next();
        primaryKey = rs.getString(1);
      }
      // A generic plan does not see the values, as one the server keeps for a repeated statement.
      String sql = PostgresEventStore.READ_GLOBAL_PARTITION;
      for (int i = 1; i <= 5; i++) {
        sql = sql.replaceFirst("\\?", "\\$" + i);
      }
      try (var stmt = conn.createStatement()) {
        stmt.execute("SET plan_cache_mode = force_generic_plan");
        stmt.execute("PREPARE partition_read (bigint, bigint, int, int, int) AS " + sql);
      }
      var plan = ExplainPlans.explainJson(conn, "EXECUTE partition_read (10400, 10000, 4, 1, 100)");

      assertNotNull(ExplainPlans.findIndexScan(plan, primaryKey), plan.toPrettyString());
      assertFalse(ExplainPlans.containsNodeType(plan, "Seq Scan"), plan.toPrettyString());
    }

    List<EventEnvelope> read = new ArrayList<>();
    for (int index = 0; index < 4; index++) {
      GlobalOffset after = GlobalOffset.initial();
      PartitionPage page;
      do {
        page = store.readGlobalStream(after, 1000, new StreamPartition(4, index));
        read.addAll(page.events());
        after = page.scannedTo();
      } while (!page.drained());
    }
    assertEquals(20000, read.stream().map(EventEnvelope::globalOffset).distinct().count());
  }
}
