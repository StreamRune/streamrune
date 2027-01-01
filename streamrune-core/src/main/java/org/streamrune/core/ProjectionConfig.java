package org.streamrune.core;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;

/**
 * Marks a {@link org.streamrune.core.projection.Projection} bean for framework auto-registration.
 *
 * <p>Per-projection properties at {@code streamrune.projections.<name>.*} override annotation
 * values (precedence: properties &gt; annotation) for {@code enabled}, {@code error-strategy},
 * {@code batch-size}, {@code fetch-size} and {@code start-at}; the delivery mode has no property
 * override.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface ProjectionConfig {

  /**
   * Projection name. Required. Used as offset-store key + ops handle.
   *
   * @return the projection name
   */
  String name();

  /**
   * Execution mode. Default {@link Mode#CONTINUOUS}.
   *
   * @return the execution mode
   */
  Mode mode() default Mode.CONTINUOUS;

  /**
   * Cron expression in Spring 6-field format ("sec min hr dom mon dow"), read in UTC whatever the
   * time zone of the JVM. Required iff {@code mode == SCHEDULED}; ignored otherwise.
   *
   * @return the cron expression, or an empty string
   */
  String cron() default "";

  /**
   * Error strategy. Default {@link ProjectionErrorStrategy#HALT}.
   *
   * @return the error strategy
   */
  ProjectionErrorStrategy errorStrategy() default ProjectionErrorStrategy.HALT;

  /**
   * The most events the projection is handed at a time, at least 1. {@code -1}, the default, stands
   * for the runner's 50, or for {@link #fetchSize()} when that is given alone and smaller. The
   * batch is what {@code SKIP} and {@code DLQ} leave out when they give it up. While the projection
   * catches up, a batch holds at most the fetch size: a batch size above a given fetch size refuses
   * the start. An {@link Mode#INLINE} projection has no such size, its batch is the events of one
   * command: a value given there is not read, and the start logs one WARN.
   *
   * @return the batch size, or {@code -1} for the default
   */
  int batchSize() default -1;

  /**
   * The most events the runner reads and holds in memory at a time while the projection catches up,
   * and on each page of a {@link Mode#SCHEDULED} one, at least 1. {@code -1}, the default, stands
   * for the runner's 100, or for {@link #batchSize()} when that is larger. Not read for an {@link
   * Mode#INLINE} projection, as {@link #batchSize()}.
   *
   * @return the fetch size, or {@code -1} for the default
   */
  int fetchSize() default -1;

  /**
   * Where the projection begins when it has never run: at the first event of the global stream, or
   * at its head, so that only events appended from then on reach it. The start is recorded once, in
   * the checkpoint of the projection; one that has begun goes on from its checkpoint, whatever is
   * stated here.
   *
   * <p>{@link Start#NOT_STATED}, the default, begins at the first event. Except for an {@link
   * ProjectionDeliveryMode#EXTERNAL_EFFECT} projection: when it has never begun and the oldest
   * stored event was recorded more than an hour before the application started, the application
   * refuses to start, because the projection would repeat its effects for all of history. State
   * {@link Start#HEAD} or {@link Start#BEGINNING} for such a projection.
   *
   * <p>An {@link Mode#INLINE} projection has no checkpoint and so no start: a value given there
   * refuses the start of the application.
   *
   * @return the stated start
   */
  Start startAt() default Start.NOT_STATED;

  /**
   * The delivery guarantee this projection declares. Required — there is no default: a missing
   * attribute is a compile error. The mode declares what this projection promises; the integration
   * chooses the processor that can honour it, or refuses to start. An INLINE projection declares
   * {@link ProjectionDeliveryMode#AT_LEAST_ONCE_IDEMPOTENT} — it has no checkpoint to be
   * transactional with; the other two values are refused at discovery.
   *
   * <table>
   *   <caption>Delivery modes</caption>
   *   <tr><th>mode</th><th>framework guarantees</th><th>projection promises</th></tr>
   *   <tr><td>{@code TRANSACTIONAL_LOCAL}</td><td>read-model writes and checkpoint are all-or-nothing;
   *   a redelivered or split-brain batch is rejected before any write</td><td>writes only through the
   *   handed repository during {@code process}</td></tr>
   *   <tr><td>{@code AT_LEAST_ONCE_IDEMPOTENT}</td><td>the checkpoint advances only after {@code
   *   process} returned; a crash or a rejected checkpoint redelivers; the projection is never handed
   *   a transaction-scoped repository</td><td>applying the same event twice yields the same read
   *   model</td></tr>
   *   <tr><td>{@code EXTERNAL_EFFECT}</td><td>as {@code TRANSACTIONAL_LOCAL}, for the outbox row</td>
   *   <td>no external call in {@code process}; the receiver dedups by event id</td></tr>
   * </table>
   *
   * @return the declared delivery mode
   */
  ProjectionDeliveryMode deliveryMode();

  /**
   * The {@link org.streamrune.core.projection.ReadModelStore} this projection is routed to, by its
   * {@link org.streamrune.core.projection.ReadModelStore#name() name}. Empty (the default) leaves
   * the choice to routing: the store whose repository the projection's {@link
   * org.streamrune.core.projection.Projection#writeTarget() writeTarget()} is, otherwise the single
   * transactional store for a transactional mode, otherwise the event store's subscription
   * checkpoint for an at-least-once one.
   *
   * <p>{@link org.streamrune.core.projection.ReadModelStore#DEFAULT} ({@code "default"}) is the
   * alias of the default store, the selected backend's: it routes the projection there whatever the
   * backend names that store ({@code "postgres"} on PostgreSQL). No store may carry the alias as
   * its name.
   *
   * <p>A name no store carries is a startup error, and so is a declaration that disagrees with the
   * projection's own {@code writeTarget()}. Declare it when routing cannot decide alone — several
   * transactional stores. A {@code writeTarget()} that no store owns is refused even with a
   * declaration: define a store over that repository, or write through the store's repository.
   *
   * @return the name of the read-model store, or empty to let routing choose
   */
  String readModelStore() default "";

  /**
   * Whether the integration notifies the application's {@code CacheInvalidator} bean of every batch
   * this projection has processed, which evicts the cached results of the queries whose {@link
   * Cacheable#invalidateOn()} lists one of the batch's event types. Default {@code false}: the
   * projection's batches evict nothing.
   *
   * <p>The auto-registration of the Spring Boot, Quarkus and Micronaut integrations reads it, in
   * all three modes: it registers the projection inside a {@code
   * org.streamrune.runtime.CacheAwareProjection}, under the projection's own name, delivery mode
   * and error strategy. The eviction follows a successful batch: under {@link
   * ProjectionDeliveryMode#TRANSACTIONAL_LOCAL} and {@link ProjectionDeliveryMode#EXTERNAL_EFFECT}
   * it runs after the batch's transaction has committed, and not at all when the transaction rolls
   * back; under {@link ProjectionDeliveryMode#AT_LEAST_ONCE_IDEMPOTENT} it runs as soon as {@code
   * process} has returned.
   *
   * <p>The query cache lives in one JVM: only the application instance that processed the batch
   * evicts, and the others answer from their own cache until {@link Cacheable#ttlSeconds()} has
   * passed. With several instances set {@code ttlSeconds} to the oldest answer you accept.
   *
   * <p>It has no effect when the application has no {@code CacheInvalidator} bean, as with the
   * query cache switched off ({@code streamrune.query-cache.enabled}, default {@code false}): the
   * projection runs without the eviction, and the start logs that at INFO. A runner the application
   * builds itself does not read it: register a {@code CacheAwareProjection} there.
   *
   * @return {@code true} to evict cached query results after each processed batch
   */
  boolean invalidatesQueryCache() default false;

  /**
   * The start a projection states. A registration on a runner takes the last two as a {@link
   * org.streamrune.core.subscription.StartPosition}; an annotation needs a value for its default
   * too.
   */
  enum Start {
    /** None is stated. */
    NOT_STATED,
    /** The first event of the global stream. */
    BEGINNING,
    /** The head of the global stream at the moment the projection first starts. */
    HEAD
  }

  /** When and where a projection runs. */
  enum Mode {
    /** Continuous polling — runs on {@code MultiProjectionRunner}. */
    CONTINUOUS,
    /** Cron-triggered drain — runs on {@code ScheduledProjectionRunner}. */
    SCHEDULED,
    /**
     * Synchronous after command — runs via {@code InlineProjectionInterceptor}, on the command's
     * own thread, immediately after its events commit.
     *
     * <p><b>Explicit contract:</b> post-commit, same-JVM, and ordered per-aggregate (the command
     * bus holds the aggregate's lock through the projection call, so two commands on the same
     * aggregate apply in commit order — see {@code InlineProjectionInterceptor}'s javadoc). INLINE
     * has <b>no recovery path</b>: a projection failure is logged and swallowed, and the command
     * still reports success. Use CONTINUOUS or SCHEDULED with a transactional repository for any
     * read model that must be authoritative; treat INLINE as a best-effort latency optimization
     * only.
     *
     * <p>An INLINE registration declares {@link ProjectionDeliveryMode#AT_LEAST_ONCE_IDEMPOTENT}:
     * it has no checkpoint to be transactional with, and a failure is logged and the batch is not
     * retried.
     */
    INLINE
  }
}
