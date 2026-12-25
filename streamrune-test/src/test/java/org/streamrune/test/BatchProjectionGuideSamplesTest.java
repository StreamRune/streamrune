package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.LockMode;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelRows;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.PollingProjectionRunner;

/**
 * Compiles and runs the code samples of the section "Reading and writing a batch at once" of {@code
 * docs/guide/read-model-stores.md}: the same projection written per event, with {@link
 * ReadModelRows} and with a plain map. The code between here and {@link #TYPES} is the code of the
 * guide; when one changes, change the other.
 */
class BatchProjectionGuideSamplesTest {

  sealed interface OrderEvent extends DomainEvent {
    String orderId();
  }

  record OrderPlaced(String orderId) implements OrderEvent {}

  record OrderConfirmed(String orderId) implements OrderEvent {}

  record OrderPurged(String orderId) implements OrderEvent {}

  record OrderView(String orderId, String status) {}

  static class OrdersPerEvent extends BaseProjection {

    OrdersPerEvent(ProjectionRepository repository) {
      super(repository, "orders");
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      for (var envelope : batch) {
        switch (envelope.event()) {
          case OrderPlaced e -> save(e.orderId(), new OrderView(e.orderId(), "PLACED"));
          case OrderConfirmed e -> {
            if (findById(e.orderId(), OrderView.class).isPresent()) {
              save(e.orderId(), new OrderView(e.orderId(), "CONFIRMED"));
            }
          }
          case OrderPurged e -> delete(e.orderId());
          default -> {}
        }
      }
    }
  }

  static class OrdersPerBatch extends BaseProjection {

    OrdersPerBatch(ProjectionRepository repository) {
      super(repository, "orders");
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      // 1. Which rows does the batch touch?
      var ids = new LinkedHashSet<String>();
      for (var envelope : batch) {
        if (envelope.event() instanceof OrderEvent e) {
          ids.add(e.orderId());
        }
      }
      // 2. Read them in one call.
      ReadModelRows<OrderView> orders = loadRows(ids, OrderView.class);
      // 3. Apply the events in order, in memory.
      for (var envelope : batch) {
        switch (envelope.event()) {
          case OrderPlaced e -> orders.put(e.orderId(), new OrderView(e.orderId(), "PLACED"));
          case OrderConfirmed e -> {
            if (orders.get(e.orderId()).isPresent()) {
              orders.put(e.orderId(), new OrderView(e.orderId(), "CONFIRMED"));
            }
          }
          case OrderPurged e -> orders.remove(e.orderId());
          default -> {}
        }
      }
      // 4. Write the result: one saveAll, one deleteAllById.
      writeRows(orders);
    }
  }

  static class OrdersWithAMap extends BaseProjection {

    OrdersWithAMap(ProjectionRepository repository) {
      super(repository, "orders");
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      var ids = new LinkedHashSet<String>();
      for (var envelope : batch) {
        if (envelope.event() instanceof OrderEvent e) {
          ids.add(e.orderId());
        }
      }
      Map<String, OrderView> orders = new HashMap<>(findAllById(ids, OrderView.class));
      var changed = new HashSet<String>();
      var removed = new HashSet<String>();
      for (var envelope : batch) {
        switch (envelope.event()) {
          case OrderPlaced e -> {
            orders.put(e.orderId(), new OrderView(e.orderId(), "PLACED"));
            changed.add(e.orderId());
            removed.remove(e.orderId());
          }
          case OrderConfirmed e -> {
            if (orders.containsKey(e.orderId())) {
              orders.put(e.orderId(), new OrderView(e.orderId(), "CONFIRMED"));
              changed.add(e.orderId());
            }
          }
          case OrderPurged e -> {
            orders.remove(e.orderId());
            changed.remove(e.orderId());
            removed.add(e.orderId());
          }
          default -> {}
        }
      }
      orders.keySet().retainAll(changed);
      saveAll(orders);
      deleteAllById(removed);
    }
  }

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(OrderPlaced.class)
          .registerEvent(OrderConfirmed.class)
          .registerEvent(OrderPurged.class)
          .build();

  private static final AggregateType ORDER = AggregateType.of("order");
  private static final ProjectionName ORDERS = ProjectionName.of("orders");

  private final InMemoryEventStore eventStore = new InMemoryEventStore(TYPES);
  private final InMemoryProjectionRepository repository = new InMemoryProjectionRepository();
  private final Map<String, Long> versions = new HashMap<>();

  static Stream<Arguments> projectionsAndBatchSizes() {
    return Stream.<Function<ProjectionRepository, BaseProjection>>of(
            OrdersPerEvent::new, OrdersPerBatch::new, OrdersWithAMap::new)
        .flatMap(
            projection ->
                Stream.of(1, 2, 3, 50).map(batchSize -> Arguments.of(projection, batchSize)));
  }

  @ParameterizedTest
  @MethodSource("projectionsAndBatchSizes")
  void everyFormLeavesTheSameRows(
      Function<ProjectionRepository, BaseProjection> projection, int batchSize) {
    append(new OrderPlaced("confirmed"));
    append(new OrderPlaced("purged"));
    append(new OrderConfirmed("confirmed"));
    append(new OrderPurged("purged"));
    append(new OrderConfirmed("purged"));
    append(new OrderPlaced("placed-again"));
    append(new OrderPurged("placed-again"));
    append(new OrderPlaced("placed-again"));
    append(new OrderConfirmed("never-placed"));
    append(new OrderPlaced("placed"));

    run(projection.apply(repository), batchSize);

    assertEquals(
        Set.of(
            new OrderView("confirmed", "CONFIRMED"),
            new OrderView("placed-again", "PLACED"),
            new OrderView("placed", "PLACED")),
        Set.copyOf(repository.findAll(ORDERS, OrderView.class)));
  }

  record CategoryView(String name, String parentId) {}

  /** The sample of {@code loadMore}, writing the parents' names in upper case. */
  static class ParentsInUpperCase extends BaseProjection {

    private final Set<String> ids;

    ParentsInUpperCase(ProjectionRepository repository, Set<String> ids) {
      super(repository, "categories");
      this.ids = ids;
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      ReadModelRows<CategoryView> categories = loadRows(ids, CategoryView.class);
      var parents = new LinkedHashSet<String>();
      for (String id : ids) {
        categories.get(id).map(CategoryView::parentId).ifPresent(parents::add);
      }
      loadMore(categories, parents);
      for (String parent : parents) {
        var row = categories.get(parent).orElseThrow();
        categories.put(parent, new CategoryView(row.name().toUpperCase(), row.parentId()));
      }
      writeRows(categories);
    }
  }

  @Test
  void loadMoreReadsTheRowsTheFirstOnesReveal() {
    var name = ProjectionName.of("categories");
    repository.save(name, "root", new CategoryView("all", null));
    repository.save(name, "books", new CategoryView("books", "root"));

    new ParentsInUpperCase(repository, Set.of("books", "root")).process(List.of());

    assertEquals(
        Set.of(new CategoryView("ALL", null), new CategoryView("books", "root")),
        Set.copyOf(repository.findAll(name, CategoryView.class)));
  }

  @Test
  void versionCountsWritesAndNotEvents() {
    append(new OrderPlaced("a"));
    append(new OrderConfirmed("a"));

    run(new OrdersPerEvent(repository), 50);
    assertEquals(1, version("a"), "saved once per event");

    repository.delete(ORDERS, "a");
    repository.reset(ORDERS);
    run(new OrdersPerBatch(repository), 50);
    assertEquals(0, version("a"), "saved once in the batch");
  }

  private void run(BaseProjection projection, int batchSize) {
    new PollingProjectionRunner(eventStore, repository, 50, batchSize, repository)
        .run(ORDERS, projection, ProjectionDeliveryMode.TRANSACTIONAL_LOCAL);
  }

  private long version(String id) {
    return repository
        .findById(ORDERS, id, OrderView.class, LockMode.OPTIMISTIC)
        .orElseThrow()
        .version();
  }

  private void append(OrderEvent event) {
    var stream = StreamId.of(ORDER, AggregateId.of(event.orderId()));
    long head = versions.getOrDefault(event.orderId(), 0L);
    eventStore.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream, new Version(head + 1), TYPES.eventTypeOf(event.getClass()), event)),
        new Version(head));
    versions.put(event.orderId(), head + 1);
  }
}
