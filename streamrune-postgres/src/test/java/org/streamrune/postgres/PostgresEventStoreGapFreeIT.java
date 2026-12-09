package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Instant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Gate test for the lock-free, gap-free global read backed by the gapless commit-ordered offsets of
 * the global write lane ({@code global_offset_lock}) and the contiguous-prefix guard in {@link
 * PostgresEventStore#readGlobalStream}: a permanent hole that no append made, rows inserted by hand
 * at chosen offsets, must not wedge the reader.
 */
@Testcontainers
class PostgresEventStoreGapFreeIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("streamrune_gapfree");

  static PGSimpleDataSource dataSource;
  static ObjectMapper objectMapper;
  static EventTypeRegistry typeRegistry;
  PostgresEventStore store;

  record TestEvent(String value) implements DomainEvent {}

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    typeRegistry =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return TestEvent.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return TestEvent.class;
          }

          @Override
          public java.util.Collection<Class<?>> registeredTypes() {
            return java.util.List.of(TestEvent.class);
          }
        };
    new PostgresEventStoreFactory(dataSource, typeRegistry).create();
  }

  @BeforeEach
  void setUp() throws Exception {
    store = PostgresEventStore.builder().dataSource(dataSource).typeRegistry(typeRegistry).build();
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM event_stream");
    }
  }

  private static final String INSERT =
      "INSERT INTO event_stream (global_offset, aggregate_type, aggregate_id, version, event_type,"
          + " payload, metadata, schema_version)"
          + " VALUES (?, 'test', ?, 1, 'TestEvent', ?::jsonb, ?::jsonb, 1)";

  /** Inserts one event at {@code offset} on the given connection; returns the offset. */
  private long insert(java.sql.Connection conn, long offset, String stream, String value)
      throws Exception {
    String payload = objectMapper.writeValueAsString(new TestEvent(value));
    String metadata =
        objectMapper.writeValueAsString(
            new EventMetadata(
                IdGenerator.generateEventId(),
                IdGenerator.generateCommandId(),
                null,
                CorrelationId.of("gapfree"),
                null,
                null,
                Instant.now()));
    try (var ps = conn.prepareStatement(INSERT)) {
      ps.setLong(1, offset);
      ps.setString(2, stream);
      ps.setString(3, payload);
      ps.setString(4, metadata);
      ps.executeUpdate();
    }
    return offset;
  }

  @Test
  void readGlobalStreamPagesOverPermanentHoles() throws Exception {
    // Rows inserted by hand above the highest offset, or rows deleted out of band, leave
    // PERMANENT holes in event_stream that will never be filled. The reader must page OVER such a
    // hole and deliver every committed event, never treating the hole as the end of the stream.
    // (The gapless append forms no holes — offset assignment is serialized on the global write
    // lane, so a committed higher offset proves the lower ones settled — but an out-of-band hole
    // must not wedge global delivery.)
    try (var conn = dataSource.getConnection()) {
      conn.setAutoCommit(true);
      assertEquals(1, insert(conn, 1, "hole-1", "e1"));
      assertEquals(2, insert(conn, 2, "hole-2", "e2"));
      // Offset 3 is skipped: a permanent hole (an out-of-band skip or deleted row).
      assertEquals(4, insert(conn, 4, "hole-3", "e3"));
      assertEquals(5, insert(conn, 5, "hole-4", "e4"));
    }

    // Page the whole stream following the checkpoint; the permanent hole at offset 3 must not
    // stall delivery — every committed event is returned across successive polls.
    var delivered = new java.util.ArrayList<Long>();
    long cursor = 0;
    for (int i = 0; i < 10 && delivered.size() < 4; i++) {
      var batch = store.readGlobalStream(GlobalOffset.of(cursor), 500);
      if (batch.isEmpty()) {
        break;
      }
      batch.forEach(e -> delivered.add(e.globalOffset().value()));
      cursor = batch.getLast().globalOffset().value();
    }
    assertEquals(
        java.util.List.of(1L, 2L, 4L, 5L),
        delivered,
        "reader must page over the permanent hole at offset 3 and deliver every committed event");
  }
}
