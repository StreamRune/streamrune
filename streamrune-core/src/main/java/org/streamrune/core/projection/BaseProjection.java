package org.streamrune.core.projection;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.types.ProjectionName;

/**
 * Base projection class that receives a repository for storing read models. Subclasses can use the
 * repository to persist read models in PostgreSQL.
 *
 * <p>The projection name namespaces this projection's read models in the {@link
 * ProjectionRepository}: every projection passes its name to the constructor, and the name is not
 * derived from the class, so renaming or moving the class leaves the read models where they are.
 * Two projections with the same name silently share (and overwrite) each other's read models, so
 * names must be unique across the application. All read models saved under one name must also be of
 * a single Java type (see the one-type-per-projection-name contract on {@link
 * ProjectionRepository}). The name should also match the name the projection is registered under
 * for offset tracking (e.g. {@code @ProjectionConfig.name()} or the name passed to a projection
 * runner); otherwise offsets and read models are tracked under different keys.
 *
 * <p><b>Atomic offset checkpointing.</b> When a runner drives this projection through an {@link
 * AtomicBatchProcessor} it invokes {@link #process(List, ProjectionRepository)} with a
 * transaction-scoped repository. {@code BaseProjection} routes every inherited {@code
 * save()/findById()/delete()} call, every {@code saveAll()/findAllById()/deleteAllById()} call and
 * every {@code loadRows()/loadMore()/writeRows()} call through that repository for the duration of
 * the batch, so the read-model write and the offset checkpoint commit — or roll back — together
 * under the monotonic guard. A re-delivered/already-applied batch (or a superseded split-brain
 * leader) therefore rolls the read-model write back instead of committing it a second time.
 * Subclasses only implement {@link #process(List)} and use these helpers; the routing is
 * transparent. When no transaction-scoped repository is supplied — an {@link
 * ProjectionDeliveryMode#AT_LEAST_ONCE_IDEMPOTENT} registration, the nonatomic processor, or a
 * direct call to {@code process(batch)} — the helpers write through the captured {@link
 * #repository}, autocommit, outside any checkpoint transaction.
 *
 * <p><b>Inside {@code process}, write only through the helpers.</b> The {@link #repository} field
 * is the captured repository, never the batch's transaction: any write through it, such as {@code
 * repository.save(...)} or {@code repository.deleteAllById(...)}, from {@code process} under a
 * {@link ProjectionDeliveryMode#TRANSACTIONAL_LOCAL} registration runs outside the transaction. It
 * cannot see the rows the batch has written but not yet committed, so a delete misses a row the
 * same batch inserted, and on JDBC it opens a second connection that can wait forever on a row lock
 * the batch's own transaction holds. Use the field outside a batch, for example for the query
 * methods a projection offers its read side.
 *
 * <p><b>Call the helpers on the thread that runs {@code process}.</b> The batch's transaction is
 * bound to that thread. On any other one, in {@code batch.parallelStream()} or on a thread {@code
 * process} starts, a helper writes through the captured repository: the write commits on its own,
 * without an error, and is applied a second time when the batch rolls back and is delivered again.
 * Compute on other threads if you need to, and write on this one.
 */
public abstract class BaseProjection implements Projection {

  /**
   * The repository this projection was constructed with. Outside a batch the helpers write through
   * it; inside {@code process} write through the helpers only (see the class javadoc).
   */
  protected final ProjectionRepository repository;

  private final ProjectionName projectionName;

  /**
   * The transaction-scoped repository supplied by an {@link AtomicBatchProcessor} for the duration
   * of the current {@link #process(List, ProjectionRepository)} call, or {@code null} outside one.
   *
   * <p><b>Thread-confined</b> via a {@link ThreadLocal}. A plain field is unsafe because the SAME
   * projection instance can be driven by more than one thread concurrently through
   * framework-sanctioned flows — a {@code ProjectionDeadLetterReplayer.replay(...)} running while
   * the owning runner is LIVE, or the javadoc-recommended inline+runner dual registration — and an
   * unsynchronized field read could observe the OTHER thread's binding, routing a {@code save()}
   * into the wrong open transaction (a silent lost write or JDBC-connection corruption). Confining
   * the binding to a ThreadLocal gives each thread its own transaction-scoped repository; the
   * per-call save/restore below still supports re-entrancy on a single thread.
   */
  private final ThreadLocal<ProjectionRepository> transactionalRepository = new ThreadLocal<>();

  /**
   * Creates the projection with its name.
   *
   * @param repository the repository the projection's read models are stored in
   * @param projectionName the projection's name, the namespace of its read models; keep it when the
   *     class is renamed or moved
   * @throws IllegalArgumentException if {@code projectionName} is null or blank
   */
  protected BaseProjection(ProjectionRepository repository, String projectionName) {
    this.repository = repository;
    this.projectionName = ProjectionName.of(projectionName); // validates non-blank
  }

  /**
   * Processes a batch through the transaction-scoped repository supplied by an {@link
   * AtomicBatchProcessor}, so this base class's {@code save()/delete()} writes commit — or roll
   * back — together with the offset checkpoint. Binds {@code repository} for the duration of the
   * {@link #process(List)} call, then restores the previous binding; a {@code null} repository (an
   * at-least-once registration or the nonatomic processor) leaves the helpers writing through the
   * captured {@link #repository}.
   */
  @Override
  public final void process(List<EventEnvelope> batch, ProjectionRepository repository) {
    ProjectionRepository previous = this.transactionalRepository.get();
    this.transactionalRepository.set(repository);
    try {
      process(batch);
    } finally {
      // Restore the previous binding (re-entrancy); remove when there was none so the ThreadLocal
      // does not leak a stale reference on this (possibly pooled) thread.
      if (previous != null) {
        this.transactionalRepository.set(previous);
      } else {
        this.transactionalRepository.remove();
      }
    }
  }

  /**
   * The repository the read and write helpers use: the transaction-scoped one bound by {@link
   * #process(List, ProjectionRepository)} when present, else the captured {@link #repository}.
   */
  private ProjectionRepository activeRepository() {
    ProjectionRepository bound = transactionalRepository.get();
    return bound != null ? bound : repository;
  }

  /**
   * Always {@code true}: the final {@link #process(List, ProjectionRepository)} above routes every
   * helper call, single-row or bulk, through the repository it is handed.
   */
  @Override
  public boolean writesThroughRepository() {
    return true;
  }

  /** The captured repository: what the read and write helpers use outside a batch. */
  @Override
  public Optional<ProjectionRepository> writeTarget() {
    return Optional.ofNullable(repository);
  }

  /**
   * Saves a read model with upsert semantics (idempotent).
   *
   * @param <T> the read model type
   * @param id the ID of the read model
   * @param readModel the read model to save
   */
  protected <T> void save(String id, T readModel) {
    activeRepository().save(projectionName(), id, readModel);
  }

  /**
   * Finds a read model by ID.
   *
   * @param <T> the read model type
   * @param id the ID of the read model
   * @param type the class of the read model
   * @return the read model, or empty if there is none with that ID
   */
  protected <T> Optional<T> findById(String id, Class<T> type) {
    return activeRepository().findById(projectionName(), id, type);
  }

  /**
   * Deletes a read model by ID, through the batch's transaction-scoped repository when one is bound
   * (like {@link #save(String, Object)}). Deleting a missing ID is a no-op.
   *
   * @param id the ID of the read model to delete
   */
  protected void delete(String id) {
    activeRepository().delete(projectionName(), id);
  }

  /**
   * Finds the read models of {@code ids} in one call, through the batch's transaction-scoped
   * repository when one is bound (like {@link #findById(String, Class)}). A missing row is absent
   * from the unmodifiable map, which iterates in the order of the ids; see {@link
   * ProjectionRepository#findAllById}.
   *
   * @param ids the ids to find
   * @param type the class type of the read model
   * @param <T> the read-model type
   * @return the read models found, by id
   */
  protected <T> Map<String, T> findAllById(Collection<String> ids, Class<T> type) {
    return activeRepository().findAllById(projectionName(), ids, type);
  }

  /**
   * Saves every read model under its id in one call, with upsert semantics, through the batch's
   * transaction-scoped repository when one is bound (like {@link #save(String, Object)}). The call
   * adds one to a row's {@code version}, however many events the read model takes in; see {@link
   * ProjectionRepository#saveAll}.
   *
   * @param readModels the read models to save, by id
   * @param <T> the read-model type
   */
  protected <T> void saveAll(Map<String, T> readModels) {
    activeRepository().saveAll(projectionName(), readModels);
  }

  /**
   * Deletes the read models of {@code ids} in one call, through the batch's transaction-scoped
   * repository when one is bound (like {@link #delete(String)}). A missing id is skipped; see
   * {@link ProjectionRepository#deleteAllById}.
   *
   * @param ids the ids to delete
   */
  protected void deleteAllById(Collection<String> ids) {
    activeRepository().deleteAllById(projectionName(), ids);
  }

  /**
   * Loads the rows of {@code ids} with one {@link ProjectionRepository#findAllById findAllById}, to
   * apply a batch's events to them in memory. Every id counts as loaded, also one without a row.
   * Reads through the batch's transaction-scoped repository when one is bound, and not through
   * {@link #findAllById(Collection, Class)}, so an override of that helper does not apply here.
   *
   * @param ids the ids of the rows the batch touches
   * @param type the class type of the read model
   * @param <T> the read-model type
   * @return the rows, for this batch only; see {@link ReadModelRows}
   * @throws NullPointerException if an argument is {@code null}
   * @throws IllegalArgumentException if an id is {@code null}, blank or holds an unpaired surrogate
   */
  protected <T> ReadModelRows<T> loadRows(Collection<String> ids, Class<T> type) {
    Objects.requireNonNull(ids, "ids is required");
    Objects.requireNonNull(type, "type is required");
    Collection<String> distinct = BulkArguments.idsToFind(projectionName(), ids, type);
    var rows = new ReadModelRows<>(type);
    rows.loaded(distinct, activeRepository().findAllById(projectionName(), distinct, type));
    return rows;
  }

  /**
   * Loads more rows into {@code rows} with one {@link ProjectionRepository#findAllById
   * findAllById}, for ids that only the rows loaded first reveal. An id that {@code rows} already
   * knows is not read again: a loaded, put or removed row stays as the batch has left it. When
   * every id is known, nothing is read. Reads through the same repository as {@link #loadRows}.
   *
   * @param rows the rows of this batch
   * @param ids the ids to add
   * @param <T> the read-model type
   * @throws NullPointerException if an argument is {@code null}
   * @throws IllegalArgumentException if an id is {@code null}, blank or holds an unpaired surrogate
   */
  protected <T> void loadMore(ReadModelRows<T> rows, Collection<String> ids) {
    Objects.requireNonNull(rows, "rows is required");
    Objects.requireNonNull(ids, "ids is required");
    List<String> unknown =
        rows.unknown(BulkArguments.idsToFind(projectionName(), ids, rows.type()));
    if (!unknown.isEmpty()) {
      rows.loaded(unknown, activeRepository().findAllById(projectionName(), unknown, rows.type()));
    }
  }

  /**
   * Writes what the batch changed: one {@link ProjectionRepository#saveAll saveAll} of {@link
   * ReadModelRows#changed()}, then one {@link ProjectionRepository#deleteAllById deleteAllById} of
   * {@link ReadModelRows#removed()}. Call it once, at the end of {@code process}: a second call
   * with the same {@code rows} throws. A call that failed can be repeated. A saved row's {@code
   * version} grows by one, however many events its value takes in.
   *
   * <p>Each of the two calls locks its rows in ascending id order, the pair does not. Two writers
   * of the same rows, both in a transaction, can therefore deadlock; one projection has one writer.
   *
   * <p>Writes through the batch's transaction-scoped repository when one is bound, and not through
   * {@link #saveAll(Map)} and {@link #deleteAllById(Collection)}, so an override of those helpers
   * does not apply here. Without a batch transaction ({@link
   * ProjectionDeliveryMode#AT_LEAST_ONCE_IDEMPOTENT}) the two calls commit separately: a crash
   * between them leaves the saves without the deletes until the batch is delivered again.
   *
   * @param rows the rows of this batch
   * @param <T> the read-model type
   * @throws NullPointerException if {@code rows} is {@code null}
   * @throws IllegalArgumentException if {@code rows} holds an id with an unpaired surrogate
   * @throws IllegalStateException if {@code rows} was written
   */
  protected <T> void writeRows(ReadModelRows<T> rows) {
    Objects.requireNonNull(rows, "rows is required");
    rows.requireNotStored();
    activeRepository().saveAll(projectionName(), rows.changed());
    activeRepository().deleteAllById(projectionName(), rows.removed());
    rows.markStored();
  }

  /**
   * Returns the projection name, the namespace of its read models in the repository.
   *
   * @return the projection name, which is the namespace of its read models
   */
  protected ProjectionName projectionName() {
    return projectionName;
  }
}
