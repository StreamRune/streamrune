package org.streamrune.core.projection;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import org.streamrune.core.types.LogSanitizer;

/**
 * The rows one batch of a {@link BaseProjection} works on, held in memory: the projection loads
 * them with {@link BaseProjection#loadRows loadRows}, applies the batch's events to them in order,
 * and writes what the events left with {@link BaseProjection#writeRows writeRows}.
 *
 * <pre>{@code
 * ReadModelRows<OrderView> orders = loadRows(orderIds, OrderView.class);
 * for (EventEnvelope envelope : batch) {
 *   switch (envelope.event()) {
 *     case OrderPlaced e -> orders.put(e.orderId(), new OrderView(e.orderId(), "PLACED"));
 *     case OrderConfirmed e ->
 *         orders.get(e.orderId()).ifPresent(v -> orders.put(e.orderId(), v.withStatus("CONFIRMED")));
 *     case OrderPurged e -> orders.remove(e.orderId());
 *     default -> {}
 *   }
 * }
 * writeRows(orders);
 * }</pre>
 *
 * <p><b>No method of this class reads or writes the store.</b> {@link #get} answers from memory, so
 * an event sees what the events before it in the batch did, and it throws for an id that was never
 * asked for instead of reading one row. The last {@link #put} or {@link #remove} of an id decides
 * what {@code writeRows} does with it.
 *
 * <p><b>Only {@code put} marks a row for saving.</b> {@code get} returns the instance this object
 * holds, not a copy. A mutable read model that is changed in place shows the change to the next
 * {@code get}, but {@code writeRows} does not save it until it is {@code put} under its id. A
 * {@code put} saves the row even when the value equals the loaded one.
 *
 * <p><b>One instance per batch, written once.</b> A second {@code writeRows} with the same instance
 * throws an {@link IllegalStateException}. So an instance kept in a field fails at the second batch
 * instead of overwriting rows with the values of an earlier one. A projection that has to write
 * twice in a batch loads a second {@code ReadModelRows}, which reads what the first one wrote.
 *
 * <p>Not thread-safe: use it on the thread that runs {@code process}. The three helpers of {@code
 * BaseProjection} find the batch's transaction on that thread only.
 *
 * @param <T> the read-model type
 */
public final class ReadModelRows<T> {

  private final Class<T> type;

  /** The value of every known id; empty for a row that is missing in the store or removed here. */
  private final Map<String, Optional<T>> rows = new LinkedHashMap<>();

  /** The ids {@link #put} or {@link #remove} was called for. */
  private final Set<String> written = new LinkedHashSet<>();

  /** Whether a {@code writeRows} of this instance has succeeded. */
  private boolean stored;

  ReadModelRows(Class<T> type) {
    this.type = type;
  }

  Class<T> type() {
    return type;
  }

  /**
   * Refuses rows that were written.
   *
   * @throws IllegalStateException if {@link #markStored} was called
   */
  void requireNotStored() {
    if (stored) {
      throw new IllegalStateException(
          "These rows were written: load the rows of each batch with loadRows, and call writeRows"
              + " once");
    }
  }

  /** Records that both calls of {@code writeRows} returned. */
  void markStored() {
    stored = true;
  }

  /** The ids of {@code ids} that are neither loaded, put nor removed. */
  List<String> unknown(Collection<String> ids) {
    return ids.stream().filter(id -> !rows.containsKey(id)).toList();
  }

  /** Takes in the answer to a read of {@code ids}, which are all unknown. */
  void loaded(Collection<String> ids, Map<String, T> found) {
    ids.forEach(id -> rows.put(id, Optional.ofNullable(found.get(id))));
  }

  /**
   * The row as the batch has left it so far: the last value {@link #put}, else the loaded one.
   *
   * @param id the id of the row
   * @return the read model, or empty when the store has no row for the id or the batch removed it
   * @throws IllegalArgumentException if {@code id} is {@code null} or blank
   * @throws IllegalStateException if the id was neither loaded, put nor removed: add it to the ids
   *     of {@link BaseProjection#loadRows loadRows}, or load it with {@link BaseProjection#loadMore
   *     loadMore}
   */
  public Optional<T> get(String id) {
    Optional<T> row = rows.get(requireId(id));
    if (row == null) {
      throw new IllegalStateException(
          "Row '"
              + LogSanitizer.sanitizeForLog(id)
              + "' was not loaded: pass its id to loadRows or loadMore before get");
    }
    return row;
  }

  /**
   * Sets the row to {@code readModel} and marks it for saving. The id need not be loaded: a value
   * that does not depend on the stored row needs no read.
   *
   * @param id the id of the row
   * @param readModel the new value
   * @throws IllegalArgumentException if {@code id} is {@code null} or blank
   * @throws NullPointerException if {@code readModel} is {@code null}; use {@link #remove} to
   *     delete a row
   */
  public void put(String id, T readModel) {
    requireId(id);
    Objects.requireNonNull(readModel, "readModel is required; use remove to delete a row");
    rows.put(id, Optional.of(readModel));
    written.add(id);
  }

  /**
   * Removes the row and marks it for deletion. The id need not be loaded, and a row the store does
   * not have is no error.
   *
   * @param id the id of the row
   * @throws IllegalArgumentException if {@code id} is {@code null} or blank
   */
  public void remove(String id) {
    rows.put(requireId(id), Optional.empty());
    written.add(id);
  }

  /**
   * The rows to save: the final value of every id whose last operation was {@link #put}.
   *
   * @return an unmodifiable copy, by id
   */
  public Map<String, T> changed() {
    var changed = new LinkedHashMap<String, T>();
    written.forEach(id -> rows.get(id).ifPresent(readModel -> changed.put(id, readModel)));
    return Collections.unmodifiableMap(changed);
  }

  /**
   * The rows to delete: every id whose last operation was {@link #remove}.
   *
   * @return an unmodifiable copy
   */
  public Set<String> removed() {
    var removed = new LinkedHashSet<String>();
    written.stream().filter(id -> rows.get(id).isEmpty()).forEach(removed::add);
    return Collections.unmodifiableSet(removed);
  }

  private static String requireId(String id) {
    if (id == null || id.isBlank()) {
      throw new IllegalArgumentException("id cannot be null or blank");
    }
    return id;
  }
}
