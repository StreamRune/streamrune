package org.streamrune.core.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.streamrune.core.types.ProjectionName;

/**
 * The bulk methods a {@link ProjectionRepository} inherits: which single-row calls they make, in
 * which order, and what they refuse before the first one.
 */
class ProjectionRepositoryBulkDefaultsTest {

  private static final ProjectionName ORDERS = ProjectionName.of("orders");

  /** U+FFFD and U+1F600: {@link String#compareTo} orders them the other way round. */
  private static final String BMP = "\uFFFD";

  private static final String SUPPLEMENTARY = "\uD83D\uDE00";

  /** Records every single-row call; inherits the bulk methods. */
  private static final class CallLog extends BaseProjectionTest.RecordingRepository {
    private final List<String> calls = new ArrayList<>();
    private String failingId;

    private void log(String call, ProjectionName name, String id) {
      assertEquals(ORDERS, name);
      calls.add(call + " " + id);
      if (id.equals(failingId)) {
        throw new IllegalStateException("store failure on " + id);
      }
    }

    @Override
    public <T> void save(ProjectionName name, String id, T readModel) {
      log("save", name, id);
      super.save(name, id, readModel);
    }

    @Override
    public <T> Optional<T> findById(ProjectionName name, String id, Class<T> type) {
      log("find", name, id);
      return super.findById(name, id, type);
    }

    @Override
    public void delete(ProjectionName name, String id) {
      log("delete", name, id);
      super.delete(name, id);
    }
  }

  private final CallLog repo = new CallLog();

  private static Map<String, String> rows(String... ids) {
    var rows = new LinkedHashMap<String, String>();
    for (String id : ids) {
      rows.put(id, "v-" + id);
    }
    return rows;
  }

  @Test
  void findAllById_readsEachIdOnceInAscendingOrder_andReturnsTheRowsInFirstOccurrenceOrder() {
    repo.store.putAll(Map.of("orders:a", "A", "orders:b", "B", "orders:c", "C"));

    Map<String, String> found =
        repo.findAllById(ORDERS, List.of("c", "missing", "a", "c", "b", "a"), String.class);

    assertEquals(List.of("find a", "find b", "find c", "find missing"), repo.calls);
    assertEquals(List.of("c", "a", "b"), List.copyOf(found.keySet()));
    assertEquals(Map.of("a", "A", "b", "B", "c", "C"), found);
    assertFalse(found.containsKey("missing"));
  }

  @Test
  void theResultOfFindAllByIdIsUnmodifiable() {
    repo.store.put("orders:a", "A");
    Map<String, String> found = repo.findAllById(ORDERS, List.of("a"), String.class);
    assertThrows(UnsupportedOperationException.class, () -> found.put("b", "B"));
  }

  @Test
  void saveAll_savesEachEntryInAscendingOrder() {
    repo.saveAll(ORDERS, rows("c", "a", "b"));

    assertEquals(List.of("save a", "save b", "save c"), repo.calls);
    assertEquals(Map.of("orders:a", "v-a", "orders:b", "v-b", "orders:c", "v-c"), repo.store);
  }

  @Test
  void deleteAllById_deletesEachIdOnceInAscendingOrder() {
    repo.store.putAll(Map.of("orders:a", "A", "orders:b", "B"));

    repo.deleteAllById(ORDERS, List.of("b", "missing", "b"));

    assertEquals(List.of("delete b", "delete missing"), repo.calls);
    assertEquals(Map.of("orders:a", "A"), repo.store);
  }

  @Test
  void theOrderIsByCodePoint_notByUtf16Unit() {
    assertTrue(SUPPLEMENTARY.compareTo(BMP) < 0, "UTF-16 order puts the surrogate pair first");
    var ids = List.of(SUPPLEMENTARY, "a" + SUPPLEMENTARY, "a" + BMP, BMP, "a");
    var ascending = List.of("a", "a" + BMP, "a" + SUPPLEMENTARY, BMP, SUPPLEMENTARY);

    repo.saveAll(ORDERS, rows(ids.toArray(String[]::new)));
    repo.findAllById(ORDERS, ids, String.class);
    repo.deleteAllById(ORDERS, ids);

    var expected = new ArrayList<String>();
    for (String call : List.of("save ", "find ", "delete ")) {
      ascending.forEach(id -> expected.add(call + id));
    }
    assertEquals(expected, repo.calls);
  }

  /** A sorted map has an order and an equality of its own; neither reaches the store. */
  @Test
  void theOrderOfASortedInputMapDoesNotMatter() {
    var descending = new TreeMap<String, String>(java.util.Comparator.reverseOrder());
    descending.putAll(rows("a", "b"));
    repo.saveAll(ORDERS, descending);
    assertEquals(List.of("save a", "save b"), repo.calls);
  }

  @Test
  void emptyInputMakesNoCall() {
    assertEquals(Map.of(), repo.findAllById(ORDERS, List.of(), String.class));
    repo.saveAll(ORDERS, Map.of());
    repo.deleteAllById(ORDERS, List.of());
    assertEquals(List.of(), repo.calls);
  }

  @Test
  void illegalArgumentsAreRefusedBeforeTheFirstCall() {
    refused("projectionName cannot be null", () -> repo.findAllById(null, ids("a"), String.class));
    refused("ids cannot be null", () -> repo.findAllById(ORDERS, null, String.class));
    refused("type cannot be null", () -> repo.findAllById(ORDERS, ids("a"), null));
    refused("type cannot be null", () -> repo.findAllById(ORDERS, List.of(), null));
    refused("projectionName cannot be null", () -> repo.saveAll(null, rows("a")));
    refused("projectionName cannot be null", () -> repo.saveAll(null, Map.of()));
    refused("readModels cannot be null", () -> repo.saveAll(ORDERS, null));
    refused("projectionName cannot be null", () -> repo.deleteAllById(null, ids("a")));
    refused("ids cannot be null", () -> repo.deleteAllById(ORDERS, null));
    for (String illegal : new String[] {null, "", " \t"}) {
      String message = "id cannot be null or blank";
      refused(message, () -> repo.findAllById(ORDERS, ids("a", illegal), String.class));
      refused(message, () -> repo.deleteAllById(ORDERS, ids("a", illegal)));
      var readModels = new HashMap<>(rows("a"));
      readModels.put(illegal, "v");
      refused(message, () -> repo.saveAll(ORDERS, readModels));
    }
    var withNullValue = rows("a", "z");
    withNullValue.put("z", null);
    refused("readModel cannot be null", () -> repo.saveAll(ORDERS, withNullValue));
    var twice = new IdentityHashMap<String, String>();
    twice.put(new String("a"), "one");
    twice.put(new String("a"), "two");
    assertEquals(2, twice.size());
    refused("readModels holds one id twice", () -> repo.saveAll(ORDERS, twice));
  }

  private static Collection<String> ids(String... ids) {
    return Arrays.asList(ids);
  }

  private void refused(String message, Executable call) {
    var refused = assertThrows(IllegalArgumentException.class, call);
    assertEquals(message, refused.getMessage());
    assertEquals(List.of(), repo.calls, "nothing was read or written");
  }

  @Test
  void aStoreFailurePropagates_andTheSameCallAgainConverges() {
    repo.failingId = "b";
    var failure =
        assertThrows(IllegalStateException.class, () -> repo.saveAll(ORDERS, rows("c", "b", "a")));
    assertEquals("store failure on b", failure.getMessage());
    assertEquals(Map.of("orders:a", "v-a"), repo.store, "the rows before the failure are stored");

    repo.failingId = null;
    repo.saveAll(ORDERS, rows("c", "b", "a"));
    assertEquals(3, repo.store.size());
  }

  /** Runs one batch whose body the test supplies. */
  private static final class BulkProjection extends BaseProjection {
    private Map<String, String> found;

    BulkProjection(ProjectionRepository repository) {
      super(repository, "orders");
    }

    @Override
    public void process(List<org.streamrune.core.EventEnvelope> batch) {
      saveAll(Map.of("a", "A", "b", "B"));
      deleteAllById(List.of("a"));
      found = findAllById(List.of("b", "a"), String.class);
    }
  }

  /** Overrides the bulk methods, as a store does that has a statement for them. */
  private static final class NativeBulk extends BaseProjectionTest.RecordingRepository {
    private final List<String> calls = new ArrayList<>();
    private final Map<String, Object> answer = Map.of("b", "from the store");

    @Override
    @SuppressWarnings("unchecked")
    public <T> Map<String, T> findAllById(
        ProjectionName name, Collection<String> ids, Class<T> type) {
      calls.add("findAllById " + name.value() + " " + ids + " " + type.getSimpleName());
      return (Map<String, T>) answer;
    }

    @Override
    public <T> void saveAll(ProjectionName name, Map<String, T> readModels) {
      calls.add("saveAll " + name.value() + " " + new TreeMap<>(readModels));
    }

    @Override
    public void deleteAllById(ProjectionName name, Collection<String> ids) {
      calls.add("deleteAllById " + name.value() + " " + ids);
    }
  }

  private static final List<String> BULK_CALLS =
      List.of(
          "saveAll orders {a=A, b=B}",
          "deleteAllById orders [a]",
          "findAllById orders [b, a] String");

  @Test
  void theHelpersOfABaseProjectionCallTheBulkMethodsOfTheBatchsRepository() {
    var captured = new NativeBulk();
    var transactionScoped = new NativeBulk();
    var projection = new BulkProjection(captured);

    projection.process(List.of(), transactionScoped);

    assertEquals(BULK_CALLS, transactionScoped.calls);
    assertEquals(List.of(), captured.calls, "nothing runs outside the batch's transaction");
    assertSame(transactionScoped.answer, projection.found);
  }

  @Test
  void theHelpersOfABaseProjectionUseTheCapturedRepositoryOutsideABatch() {
    var captured = new NativeBulk();
    var projection = new BulkProjection(captured);

    projection.process(List.of(), null);
    assertEquals(BULK_CALLS, captured.calls);

    projection.process(List.of(), new NativeBulk());
    projection.process(List.of());
    assertEquals(2 * BULK_CALLS.size(), captured.calls.size(), "the batch's binding has ended");
  }
}
