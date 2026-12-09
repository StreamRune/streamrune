package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * The names {@link SqliteEventStore} writes, read from the columns of a database file: an event's
 * {@code event_type} is the name the registry gives its class, a snapshot's {@code state_type} the
 * name the registry gives the state class, and a command bus that names an event with another
 * registry than the store's is refused with no row written.
 */
class SqliteEventStoreTypeNamesTest {

  private static final AggregateType ORDER = AggregateType.of("order");

  record PlaceOrder(String orderId) implements Command {}

  record OrderPlaced(String orderId) implements DomainEvent {}

  record OrderState(int placed) implements AggregateState {}

  @TempDir Path dir;

  private Path file;
  private SqliteDatabase database;

  @BeforeEach
  void open() {
    file = dir.resolve("type-names.db");
    database = SqliteDatabase.open(TestDatabases.dataSource(file));
  }

  @AfterEach
  void close() {
    database.close();
  }

  @Test
  void theEventTypeColumnHoldsTheCanonicalName() throws SQLException {
    EventTypeRegistry registry =
        SimpleEventTypeRegistry.builder().registerEvent("order.placed", OrderPlaced.class).build();

    try (var bus = bus(store(registry), registry)) {
      bus.execute(new PlaceOrder("o-1"));
    }

    assertThat(column("SELECT event_type FROM event_stream WHERE aggregate_id = ?", "o-1"))
        .containsExactly("order.placed");
  }

  @Test
  void theStateTypeColumnHoldsTheRegisteredName() throws SQLException {
    EventTypeRegistry registry =
        SimpleEventTypeRegistry.builder()
            .registerEvent(OrderPlaced.class)
            .registerState("order-state", OrderState.class)
            .build();

    store(registry)
        .saveSnapshot(StreamId.of(ORDER, AggregateId.of("o-2")), new Version(1), new OrderState(1));

    assertThat(column("SELECT state_type FROM snapshot_store WHERE aggregate_id = ?", "o-2"))
        .containsExactly("order-state");
  }

  @Test
  void aBusWithAnotherRegistryThanTheStoreIsRefusedAndWritesNothing() throws SQLException {
    EventTypeRegistry storeNames =
        SimpleEventTypeRegistry.builder().registerEvent(OrderPlaced.class).build();
    EventTypeRegistry busNames =
        SimpleEventTypeRegistry.builder().registerEvent("order.placed", OrderPlaced.class).build();

    try (var bus = bus(store(storeNames), busNames)) {
      assertThrows(
          UnknownEventTypeException.class,
          () -> bus.execute(new PlaceOrder("o-3"), IdempotencyKey.of("k-3")));
    }

    assertThat(rows("event_stream")).isZero();
    assertThat(rows("command_inbox")).isZero();
  }

  private EventStore store(EventTypeRegistry registry) {
    return new SqliteEventStoreFactory(database, registry)
        .commandInbox(new SqliteCommandInbox(database))
        .create();
  }

  private VirtualThreadCommandBus bus(EventStore store, EventTypeRegistry registry) {
    return VirtualThreadCommandBus.builder()
        .eventStore(store)
        .eventTypeRegistry(registry)
        .commandInbox(new SqliteCommandInbox(database))
        .register(
            ORDER,
            PlaceOrder.class,
            command -> AggregateId.of(command.orderId()),
            DeciderFactory.<PlaceOrder, OrderState, OrderPlaced>of(
                () -> new OrderState(0),
                (command, state) -> List.of(new OrderPlaced(command.orderId())),
                (state, event) -> new OrderState(state.placed() + 1)))
        .build();
  }

  private int rows(String table) throws SQLException {
    try (var conn = TestDatabases.dataSource(file).getConnection();
        var stmt = conn.createStatement();
        var rs = stmt.executeQuery("SELECT count(*) FROM " + table)) {
      rs.next();
      return rs.getInt(1);
    }
  }

  private List<String> column(String sql, String parameter) throws SQLException {
    List<String> values = new ArrayList<>();
    try (var conn = TestDatabases.dataSource(file).getConnection();
        var ps = conn.prepareStatement(sql)) {
      ps.setString(1, parameter);
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          values.add(rs.getString(1));
        }
      }
    }
    return values;
  }
}
