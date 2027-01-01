package org.streamrune.core.projection;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import org.streamrune.core.LockMode;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.Page;
import org.streamrune.core.PageRequest;
import org.streamrune.core.Versioned;
import org.streamrune.core.types.ProjectionName;

/**
 * Repository for storing and retrieving projection read models: the write API a projection uses,
 * whatever store keeps the rows (see {@link ReadModelStore}).
 *
 * <p><b>One read-model type per projection name.</b> Rows are keyed by {@code (projectionName, id)}
 * only — the stored payload carries no type discriminator, and the {@code Class<T>} token passed to
 * the find methods drives deserialization, not filtering. Saving values of different Java types
 * under the same {@code projectionName} is therefore unsupported: a colliding id either fails at
 * deserialization/cast time or, with structurally compatible payloads, silently maps one type onto
 * another. Use a distinct projection name per read-model type.
 *
 * <p><b>Bulk methods.</b> {@link #findAllById}, {@link #saveAll} and {@link #deleteAllById} take
 * the rows of many ids in one call. Four rules hold for all three:
 *
 * <ul>
 *   <li><b>Arguments.</b> A {@code null} argument, id or read model, a blank id and a map that
 *       holds one id twice are refused before the first read or write. A read model the store
 *       cannot write is not among them: it fails the call as it fails {@code save}, possibly after
 *       other rows were written. Empty input reads and writes nothing.
 *   <li><b>Atomicity.</b> Through a repository bound to a transaction (the one a transactional
 *       batch is handed) the writes commit or roll back with that transaction, as those of {@link
 *       #save(ProjectionName, String, Object)} do. Outside a transaction this interface promises
 *       less: a call that fails may have stored or deleted any subset of its rows, and {@code
 *       findAllById} may read its rows at different moments. A repository may promise more. The
 *       same {@code saveAll} or {@code deleteAllById} call made again converges: afterwards every
 *       row is as the call asks, though a row the failed call had saved counts one more save in its
 *       {@code version}.
 *   <li><b>Lock order.</b> A repository that locks the rows it writes takes the locks of one {@code
 *       saveAll} or {@code deleteAllById} call in ascending order of the ids by Unicode code point,
 *       so two such calls that overlap do not deadlock on their common rows. Two bulk calls in one
 *       transaction, or one mixed with single-row writes, take their locks in call order. {@code
 *       findAllById} promises no order in which it reads.
 *   <li><b>Decorators.</b> The default methods call this repository's own single-row {@code
 *       findById}, {@code save} and {@code delete} once per row. A decorator that does not override
 *       them therefore stays correct: what it adds to the single-row methods applies to every row,
 *       and the wrapped repository gets one call per row. To hand the wrapped repository one call
 *       instead, override all three, apply to every row what the single-row methods add, and
 *       forward. A proxy that forwards every method ({@link java.lang.reflect.Proxy}, an
 *       interceptor on {@code save}) forwards the bulk methods too, so what it adds to {@code save}
 *       does not apply to the rows of a {@code saveAll}.
 * </ul>
 */
public interface ProjectionRepository {

  /**
   * Saves a read model (upsert). Implementation must handle idempotency.
   *
   * @param projectionName the name of the projection
   * @param id the unique identifier of the read model
   * @param readModel the read model to save
   * @param <T> the read model type
   * @throws IllegalArgumentException if {@code id} is {@code null}, blank or holds an unpaired
   *     surrogate
   * @throws org.streamrune.core.ReadModelSerializationException if the read model cannot be written
   *     as JSON
   */
  <T> void save(ProjectionName projectionName, String id, T readModel);

  /**
   * Finds a read model by ID.
   *
   * @param projectionName the name of the projection
   * @param id the unique identifier of the read model
   * @param type the class type of the read model
   * @return an Optional containing the read model if found, empty otherwise
   * @param <T> the read model type
   * @throws IllegalArgumentException if {@code id} is {@code null}, blank or holds an unpaired
   *     surrogate
   */
  <T> Optional<T> findById(ProjectionName projectionName, String id, Class<T> type);

  /**
   * Finds all read models for a projection.
   *
   * @param projectionName the name of the projection
   * @param type the class type of the read model
   * @return a list of all read models for the projection, empty if none
   * @param <T> the read model type
   */
  <T> List<T> findAll(ProjectionName projectionName, Class<T> type);

  /**
   * Deletes a read model by ID. Silently succeeds if the ID does not exist.
   *
   * @param projectionName the name of the projection
   * @param id the unique identifier of the read model to delete
   * @throws IllegalArgumentException if {@code id} is {@code null}, blank or holds an unpaired
   *     surrogate
   */
  void delete(ProjectionName projectionName, String id);

  /**
   * Finds the read models stored under {@code ids}. An id without a row is absent from the result,
   * and an id that occurs more than once counts once. The class javadoc states the rules of the
   * bulk methods.
   *
   * <p>The default calls {@link #findById(ProjectionName, String, Class)} once per distinct id.
   *
   * @param projectionName the name of the projection
   * @param ids the ids to find, in any order
   * @param type the class type of the read model
   * @param <T> the read-model type
   * @return the read models found, by id, iterating in the order in which the ids first occur in
   *     {@code ids}; empty if none was found. The map is unmodifiable
   * @throws IllegalArgumentException if an argument is {@code null}, or an id is {@code null},
   *     blank or holds an unpaired surrogate
   */
  default <T> Map<String, T> findAllById(
      ProjectionName projectionName, Collection<String> ids, Class<T> type) {
    Set<String> distinct = BulkArguments.idsToFind(projectionName, ids, type);
    var ascending = new TreeSet<>(BulkArguments.CODE_POINT_ORDER);
    ascending.addAll(distinct);
    var found = new HashMap<String, T>();
    for (String id : ascending) {
      findById(projectionName, id, type).ifPresent(readModel -> found.put(id, readModel));
    }
    return BulkArguments.inOrderOf(distinct, found);
  }

  /**
   * Saves every read model under its id (upsert), as {@link #save(ProjectionName, String, Object)}
   * would. The class javadoc states the rules of the bulk methods.
   *
   * <p><b>Version.</b> One call is one save of each of its rows: a row it inserts has {@code
   * version} 0, and a row it updates gets {@code version + 1}, however many events the new value
   * takes in. {@code version} counts saves, not events.
   *
   * <p>The default calls {@link #save(ProjectionName, String, Object)} once per entry.
   *
   * @param projectionName the name of the projection
   * @param readModels the read models to save, by id
   * @param <T> the read-model type
   * @throws IllegalArgumentException if an argument is {@code null}, an id is {@code null}, blank
   *     or holds an unpaired surrogate, a read model is {@code null}, or the map holds equal ids
   *     twice (an {@link java.util.IdentityHashMap} can)
   */
  default <T> void saveAll(ProjectionName projectionName, Map<String, T> readModels) {
    BulkArguments.readModelsToSave(projectionName, readModels)
        .forEach((id, readModel) -> save(projectionName, id, readModel));
  }

  /**
   * Deletes the read models stored under {@code ids}. An id without a row is skipped silently, and
   * an id that occurs more than once counts once. The class javadoc states the rules of the bulk
   * methods.
   *
   * <p>The default calls {@link #delete(ProjectionName, String)} once per distinct id.
   *
   * @param projectionName the name of the projection
   * @param ids the ids to delete, in any order
   * @throws IllegalArgumentException if an argument is {@code null}, or an id is {@code null},
   *     blank or holds an unpaired surrogate
   */
  default void deleteAllById(ProjectionName projectionName, Collection<String> ids) {
    BulkArguments.idsToDelete(projectionName, ids).forEach(id -> delete(projectionName, id));
  }

  /**
   * Finds one page of a projection's read models, in the order of {@code pageRequest.sort()}.
   *
   * <p><b>Columns.</b> Besides the read model, every row has three columns: {@code id}, the row id;
   * {@code version}, the number of saves of the row after its first; {@code updated_at}, the time
   * of its last save (on PostgreSQL the start of the saving transaction, so the rows of one
   * transaction tie). The three names are reserved: a sort order or an index key of that name
   * orders by the column, so a read-model field named {@code id}, {@code version} or {@code
   * updated_at} can be neither sorted nor filtered nor indexed.
   *
   * <p><b>Order.</b> A sort order names a top-level field of the read model, or one of the three
   * columns; a field outside {@code [A-Za-z0-9_]+} (nested paths included), and an {@code
   * Encrypted} record component of {@code type} (its stored text is ciphertext), are refused with
   * an {@link IllegalArgumentException}. A field sorts by its text, as the stored JSON renders it
   * ({@code data->>'field'} on PostgreSQL; see {@link FieldEquals} for numbers), compared by
   * Unicode code point — byte order, PostgreSQL's {@code COLLATE "C"} — not by the database's
   * linguistic collation and not by value: {@code "B"} sorts before {@code "a"}, the number {@code
   * 10} before {@code 9}, and an ISO-8601 instant whose printed fraction is the beginning of
   * another's sorts after it, though it is earlier ({@code "…00.123Z"} after {@code "…00.123456Z"},
   * {@code "…00Z"} after {@code "…00.500Z"}). A missing or JSON-{@code null} field sorts after
   * every value ascending and before every value descending. The id breaks every tie: a sort that
   * does not order by {@code id} is followed by {@code id} ascending, so the order is total and a
   * row appears on exactly one page of a stable table. An unsorted request orders by id.
   *
   * <p><b>Consistency.</b> {@link Page#content()} and {@link Page#totalElements()} come from one
   * view of the table: a write committed while the page is read changes both or neither.
   *
   * <p>A page beyond the last is empty and still carries the total.
   *
   * @param projectionName the name of the projection
   * @param type the class type of the read model
   * @param pageRequest pagination and sort parameters
   * @return a page of read models
   * @param <T> the read model type
   */
  <T> Page<T> findAll(ProjectionName projectionName, Class<T> type, PageRequest pageRequest);

  /**
   * Finds one page of the read models whose top-level field holds a value, in the order of {@code
   * pageRequest.sort()}. Order, consistency and the page beyond the last are as for {@link
   * #findAll(ProjectionName, Class, PageRequest)}; the total counts the matching read models. The
   * filter compares text (see {@link FieldEquals}).
   *
   * <p>On PostgreSQL the read is fast only with an index that starts with the filtered field and
   * continues with the sort: declare it with {@link ProjectionIndex#forFilter}. Without one, every
   * page and its count read the whole table.
   *
   * @param projectionName the name of the projection
   * @param type the class type of the read model
   * @param filter the field and the value it must hold
   * @param pageRequest pagination and sort parameters
   * @return a page of the matching read models
   * @param <T> the read model type
   * @throws IllegalArgumentException if an argument is {@code null}, or the filter or a sort order
   *     names a field the repository refuses (outside {@code [A-Za-z0-9_]+}, or an {@code
   *     Encrypted} record component of {@code type})
   */
  <T> Page<T> findAllBy(
      ProjectionName projectionName, Class<T> type, FieldEquals filter, PageRequest pageRequest);

  /**
   * Declares an index the projection's reads need (see {@link ProjectionIndex}). A repository that
   * stores read models in a database creates it if it does not exist, with the projection's
   * storage; one that does not checks its keys and records it. Idempotent. Call it at wiring,
   * before the application serves reads: the Spring, Quarkus and Micronaut integrations call it at
   * startup for every {@code ProjectionIndex} bean, on whatever {@code ProjectionRepository} bean
   * the application uses. A decorator must forward it to the repository it wraps. A
   * transaction-scoped repository (the one handed to a batch) refuses it with an {@link
   * IllegalStateException}.
   *
   * @param index the index
   * @throws IllegalArgumentException if {@code index} is {@code null} or a key is outside the field
   *     rule
   * @throws IllegalStateException if this repository is bound to a transaction
   */
  void declareIndex(ProjectionIndex index);

  /**
   * Finds a read model by ID with the specified lock mode. Returns a {@link Versioned} wrapper
   * including the current version.
   *
   * <p>{@link LockMode#PESSIMISTIC} acquires a row-level exclusive lock (SELECT FOR UPDATE). The
   * lock is released when the enclosing transaction commits or rolls back. If there is no active
   * transaction, the lock releases immediately after the statement.
   *
   * @param projectionName the name of the projection
   * @param id the unique identifier of the read model
   * @param type the class type of the read model
   * @param lockMode the lock mode to use
   * @return an Optional containing the versioned read model if found, empty otherwise
   * @param <T> the read model type
   * @throws IllegalArgumentException if {@code id} is {@code null}, blank or holds an unpaired
   *     surrogate
   */
  <T> Optional<Versioned<T>> findById(
      ProjectionName projectionName, String id, Class<T> type, LockMode lockMode);

  /**
   * Saves a read model with optimistic version check. The save succeeds only if the current stored
   * version matches {@code expectedVersion}. On success, the version is incremented.
   *
   * @param projectionName the name of the projection
   * @param id the unique identifier of the read model
   * @param readModel the read model to save
   * @param expectedVersion the version expected to be in the store
   * @param <T> the read model type
   * @throws IllegalArgumentException if {@code id} is {@code null}, blank or holds an unpaired
   *     surrogate
   * @throws OptimisticLockException if the current version does not match expectedVersion
   * @throws org.streamrune.core.ReadModelSerializationException if the read model cannot be written
   *     as JSON
   */
  <T> void save(ProjectionName projectionName, String id, T readModel, long expectedVersion);

  /**
   * An object that identifies the store this repository writes to. Two repositories with equal
   * identities write to the same place; {@link AtomicBatchProcessor#writesTo} compares them so the
   * delivery policy can refuse a {@code TRANSACTIONAL_LOCAL} projection whose store is not the
   * processor's. The default is this repository object (reference identity); a repository bound to
   * a store that several instances share (a JDBC repository over one {@code DataSource}) returns a
   * value that names the store instead, and a transaction-scoped view returns its owner's identity.
   *
   * @return the write-target identity; never {@code null}
   */
  default Object writeTargetIdentity() {
    return this;
  }

  /**
   * Runs {@code action} once the writes made through this repository are committed, so that other
   * readers can see them.
   *
   * <p>The default runs {@code action} at once. It assumes that the writes made through this
   * repository are visible when the write call returns, as they are for a repository that is not
   * bound to an open transaction and commits each write as it makes it. A repository whose writes
   * become visible only later (a search index that shows them after its next refresh, for example)
   * overrides this too, and runs {@code action} once they are visible.
   *
   * <p>A repository bound to an open transaction (the one a transactional {@link
   * AtomicBatchProcessor} hands to its {@link AtomicBatchProcessor.ProjectionUpdater}) must
   * override this: it queues {@code action}, runs it after that transaction commits, and discards
   * it if the transaction rolls back. Running it earlier lets a concurrent reader act on the read
   * model as it was before the transaction: a query cache evicted before the commit is refilled
   * from the old rows by a query that lands before the commit, and serves them until its TTL runs
   * out. A decorator of a {@code ProjectionRepository} must forward this method to the repository
   * it wraps; inheriting the default would run the action before the wrapped transaction commits.
   *
   * <p>The action runs on the thread that committed. Keep it short and non-blocking, and do not
   * write through this repository from it: the transaction it was registered in is over.
   *
   * @param action what to run after the commit; must not be {@code null}
   */
  default void afterCommit(Runnable action) {
    action.run();
  }
}
