package org.streamrune.runtime;

import static org.streamrune.runtime.RunnerLeaseRole.consumerName;

import java.time.Clock;
import java.util.List;
import org.slf4j.Logger;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;

/**
 * The live phase of one run of a {@link ContinuousProjectionRunner}: it delivers events to the
 * run's consumer through an {@link EventSubscription}, shows that subscription in the health view,
 * and returns when the run is told to stop or loses its lease. A subscription that stops by itself
 * ends it with a failure. The run's thread calls {@link #subscribeToLiveEvents}; the subscription's
 * own threads apply the batches.
 */
final class HostedLivePhase {

  // The runner's: these log lines carry its logger name.
  private final Logger logger;
  private final EventStore eventStore;
  private final ProjectionBatching sizes;
  private final ContinuousProjectionRunner.SubscriptionFactory subscriptionFactory;
  private final Clock clock;
  private final int maxReadPoisonRetries;
  private final SubscriptionLeadership leadership;
  private final ProjectionRunnerMetrics runnerMetrics;
  private final SubscriptionHealthContributor healthContributor;

  HostedLivePhase(
      Logger logger,
      EventStore eventStore,
      ProjectionBatching sizes,
      ContinuousProjectionRunner.SubscriptionFactory subscriptionFactory,
      Clock clock,
      int maxReadPoisonRetries,
      SubscriptionLeadership leadership,
      ProjectionRunnerMetrics runnerMetrics,
      SubscriptionHealthContributor healthContributor) {
    this.logger = logger;
    this.eventStore = eventStore;
    this.sizes = sizes;
    this.subscriptionFactory = subscriptionFactory;
    this.clock = clock;
    this.maxReadPoisonRetries = maxReadPoisonRetries;
    this.leadership = leadership;
    this.runnerMetrics = runnerMetrics;
    this.healthContributor = healthContributor;
  }

  /**
   * Signals that leadership was lost before a live batch could be committed, or before the
   * checkpoint could move past one that is given up. The subscription does not advance, and the
   * live phase ends at its next look at the lease. Whoever leads next reads again from the last
   * committed checkpoint (safe under at-least-once). Also thrown for a batch that outlasted the
   * lease it began under.
   */
  private static final class LeadershipLostException extends RuntimeException
      implements ResilientPollLoop.BenignSignal {
    LeadershipLostException(String name) {
      super("Leadership lost for projection '" + name + "' before commit");
    }
  }

  /**
   * Signals that a live commit was rejected by the processor's overlap or monotonic guard: the
   * checkpoint is ahead of the one the batch was read from, and leadership is not in question. The
   * subscription does not advance and reads again from the checkpoint. A second rejection at the
   * same checkpoint halts the runner instead.
   */
  private static final class CommitRejectedAtCheckpointException extends RuntimeException
      implements ResilientPollLoop.BenignSignal {
    CommitRejectedAtCheckpointException(String name) {
      super(
          "Commit for projection '"
              + LogSanitizer.sanitizeForLog(name)
              + "' was rejected at the checkpoint; reading again from it");
    }
  }

  /** Signals that a live batch waits for its checkpoint row; the runner has logged the wait. */
  private static final class CheckpointRowWaitException extends RuntimeException
      implements ResilientPollLoop.BenignSignal {
    CheckpointRowWaitException(RuntimeException held) {
      super("the checkpoint row is held by another transaction", held);
    }
  }

  /** Signals that a live batch failed while the runner stops: nothing is skipped or recorded. */
  private static final class StoppingException extends RuntimeException
      implements ResilientPollLoop.BenignSignal {
    StoppingException(String name) {
      super("Projection '" + LogSanitizer.sanitizeForLog(name) + "' is stopping");
    }
  }

  /**
   * Hands a live batch to the run's consumer and returns only when the checkpoint is past it. A
   * subscription saves its own offset after a listener that returned, so whatever else became of
   * the batch is thrown: the subscription then waits and delivers from the checkpoint again. What
   * is no failure of the projection is a {@link ResilientPollLoop.BenignSignal}, which the
   * subscription logs in one line.
   */
  private static void processLiveBatch(
      ProjectionName projectionName,
      ProjectionConsumer consumer,
      ProjectionConsumer.Term term,
      List<EventEnvelope> events) {
    switch (consumer.applyDelivered(events, term)) {
      case ChunkOutcome.Committed _, ChunkOutcome.GivenUp _ -> {
        // The checkpoint is at the batch's end: the subscription's own save changes nothing.
      }
      case ChunkOutcome.Retry retry -> throw retry.cause();
      case ChunkOutcome.RowHeld held -> throw new CheckpointRowWaitException(held.cause());
      case ChunkOutcome.Rejected _ ->
          throw new CommitRejectedAtCheckpointException(projectionName.value());
      case ChunkOutcome.LeaseLost _ -> throw new LeadershipLostException(projectionName.value());
      case ChunkOutcome.Stopping _ -> throw new StoppingException(projectionName.value());
      case ChunkOutcome.Terminal terminal -> throw haltSignal(terminal);
    }
  }

  /**
   * What a live subscription is told once the projection has halted: the batch's own failure, as at
   * the tries before (a checked one as the cause of the halt), or the repeated rejection. It is
   * told so at each delivery until the runner closes it.
   */
  private static RuntimeException haltSignal(ChunkOutcome.Terminal terminal) {
    RuntimeException failure = terminal.failure();
    return !(failure instanceof ProjectionCheckpointDivergedException)
            && failure.getCause() instanceof RuntimeException ofTheBatch
        ? ofTheBatch
        : failure;
  }

  /**
   * Applies events as they are appended, until the run is told to stop, its thread is interrupted
   * or the lease is lost.
   *
   * @param appendSignal wakes the subscription this phase builds itself
   * @param subscriptionConfig its polling interval
   */
  void subscribeToLiveEvents(
      ProjectionName projectionName,
      ProjectionConsumer consumer,
      AppendSignal appendSignal,
      SubscriptionConfig subscriptionConfig) {
    EventSubscription subscription;

    // Build the FULLY-WRAPPED live EventListener once: this run's consumer applies the configured
    // error strategy + the atomic checkpoint + the leadership pre-commit gate, and feeds each batch
    // outcome to the health contributor itself. Both the default polling path and the factory path
    // use this listener, so a factory-built HybridEventSubscription gets the identical pipeline.
    // A factory handed the RAW projection would silently drop the error strategy, atomic
    // checkpoint, leadership gate and health tracking — a poison live batch would spin forever
    // (offset frozen, nothing dead-lettered, health stuck UP), a crash would double-apply, and a
    // superseded split-brain leader would have no pre-commit re-check.
    //
    // Health is deliberately NOT layered on as a HealthTrackingEventListener wrapper any
    // more. The wrapper recorded a SUCCESS on every normal return — and the SKIP and DLQ arms of
    // the listener return normally by design (so the subscription advances past the failed
    // batch), so a dead-lettered or skipped batch was recorded as a success, resetting the error
    // count the arm had just earned. The projection stayed health-UP while its checkpoint moved
    // past events that were never applied. The consumer records the error BEFORE the
    // strategy runs and a success only for a genuinely clean batch, exactly like
    // ScheduledProjectionRunner.
    // The live phase counts its failures from none, and a batch of an earlier one stays apart.
    // Called before the subscription exists, whose thread applies the batches and which waits by
    // its own schedule.
    // The listener belongs to this live phase: a subscription that delivers after its close, with
    // a page it read before, must not do so under the lease of a later one.
    ProjectionConsumer.Term term = consumer.beginTerm(ProjectionConsumer.Waits.OF_THE_CALLER);
    EventListener liveListener = events -> processLiveBatch(projectionName, consumer, term, events);

    if (subscriptionFactory != null) {
      // Use factory if provided (for HybridEventSubscription). It receives the runner's wrapped
      // listener so processLiveBatch/health/leadership/atomic-checkpoint all apply; thread
      // this runner's read-poison bound so the factory-built live subscription HALTs a
      // deterministic read-poison instead of retrying it forever — the same bound the
      // default-polling path uses. It also receives this run's checkpoints — the half of the pair
      // processLiveBatch commits through — so the live subscription reads its start position from
      // the store catch-up just committed to, exactly like the default-polling path below. A
      // subscription reading any other offset store would start where that store says: re-deliver
      // what catch-up committed (the overlap guard then halts the run as diverged), or skip events
      // when that store is ahead.
      subscription =
          subscriptionFactory.create(
              projectionName,
              liveListener,
              maxReadPoisonRetries,
              consumer.checkpoint().checkpoints());
      warnIfFactorySubscriptionCannotSignalReadPoison(projectionName, subscription);
    } else {
      // Create default polling subscription with the same wrapped listener.
      PollingEventSubscription.Builder live =
          PollingEventSubscription.builder()
              .subscriptionName(consumerName(projectionName))
              .eventStore(eventStore)
              .offsetStore(consumer.checkpoint().checkpoints())
              .listener(liveListener)
              .config(subscriptionConfig)
              .fetchSize(sizes.batchSize())
              .appendSignal(appendSignal)
              // Bound deterministic read poison on the live path too, with
              // the SAME bound catch-up uses. Without this a poison event appended AFTER the
              // projection goes LIVE (rolling deploy new type / corrupt payload) is retried forever
              // by the resilient poll loop — offset frozen, nothing dead-lettered, health stuck UP.
              .readPoisonBound(maxReadPoisonRetries);
      if (clock != null) {
        live.clock(clock);
      }
      subscription = live.build();
    }

    // Register the live subscription with the health contributor so health() lists it and
    // overallStatus() reflects its state (a STOPPED/dead subscription reports DOWN). Only lifecycle
    // subscriptions expose the state() the contributor reads; the default polling subscription and
    // HybridEventSubscription both qualify. This REPLACES the view the runner registered for
    // the run; a factory subscription that is not a SubscriptionLifecycle simply leaves that
    // standby view in place, so the projection stays visible either way. Swapped back to the
    // standby view on a non-error return. No-op when no contributor is wired.
    registerHealth(projectionName, consumer, subscription);
    consumer.countReadsOf(
        !(subscription instanceof SubscriptionLifecycle)
                && subscription instanceof ReadFailureAware reads
            ? reads
            : null);
    try {
      subscription.start();
      // Wait until closed, watching for the underlying subscription dying. Without this check a
      // dead subscription would leave the runner reporting LIVE forever while no events flow.
      // A start that delivers on this thread may return with the interrupt flag set. The run ends
      // then, and a subscription that has stopped for the interrupt has not died.
      while (consumer.isRunning() && !Thread.currentThread().isInterrupted()) {
        // Sample the projection dead-letter backlog, at most once per interval and store,
        // the projection analog of DeadLetterRetryRunner.sampleObservability. The runner advances
        // its checkpoint past dead-lettered ranges and stays health-UP, so this gauge is the only
        // standing signal that N ranges are un-replayed after a failure burst.
        runnerMetrics.sampleDeadLetterBacklog();
        // Leadership loss in live mode: stop the subscription and return so the outer loop drops to
        // STANDBY (do NOT error — a failover is expected). Returning here closes the subscription
        // via the finally block; the next leader resumes from the last committed checkpoint. NOOP
        // is always leader, so this never fires in single-instance deployments.
        if (leadership.current(consumerName(projectionName)).isEmpty()) {
          logger.info(
              "Projection '{}' lost leadership in live mode; stopping subscription and standing by",
              projectionName.value());
          return;
        }
        if (!subscription.isRunning()) {
          // A poison-bounded live reader stops itself terminally
          // when a deterministic read/deserialization poison persists past the bound, as the reads
          // of a catch-up do. Surface it as a distinct read-poison ERROR rather than the generic
          // "stopped unexpectedly" signal. Recognize ANY {@link
          // ReadPoisonAware} subscription (the default PollingEventSubscription AND the documented
          // factory/Hybrid path's HybridEventSubscription), not only a PollingEventSubscription —
          // otherwise a Hybrid live read-poison would be misreported as a generic subscription
          // death.
          ProjectionReadPoisonException poison =
              subscription instanceof ReadPoisonAware rpa ? rpa.readPoisonError() : null;
          if (poison != null) {
            logger.error(
                "Projection '{}' halting on a read/deserialization poison in LIVE mode after {}"
                    + " attempt(s) — the offending event can never be read on retry; not spinning"
                    + " forever",
                projectionName.value(),
                maxReadPoisonRetries,
                poison);
            consumer.halt(poison, poison.getMessage());
            throw poison;
          }
          var dead =
              new IllegalStateException(
                  "Live subscription for projection '"
                      + projectionName.value()
                      + "' stopped unexpectedly — the projection receives no events");
          consumer.fail(dead.getMessage()); // first, so that the entry keeps the dead subscription
          throw dead;
        }
        Thread.sleep(1000);
      }
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    } catch (StoppingException stopping) {
      // A start that delivers on this thread let the listener's answer out.
      if (consumer.isRunning() && !Thread.currentThread().isInterrupted()) {
        throw stopping;
      }
    } finally {
      if (consumer.phase() != ProjectionConsumer.Phase.ERROR) {
        // Before the close: a closed subscription is STOPPED, and a health call that found its
        // view would report a DOWN while a lease passes on or the application stops.
        restoreStandbyHealthViewPreservingHealth(projectionName, consumer);
      }
      // Held so the subscription's join is not cut short by close()'s interrupt (an interrupted
      // join returns at once and would let this run finish while a live batch is still being
      // delivered); the interrupt is restored afterwards.
      consumer.heldFromClose(
          () -> {
            subscription.close();
            return null;
          });
      if (consumer.isRunning()) {
        // The lease was lost: this phase ends before the next one is asked for; see the listener.
        // A stopped run asks for none, and a batch of it may still complete.
        consumer.beginTerm();
      }
      consumer.countReadsOf(null);
      if (consumer.phase() != ProjectionConsumer.Phase.ERROR) {
        // Again, for a subscription that unregisters its name when it closes.
        // On a NON-error return — a deliberate stop (the run was told to stop)
        // or a leadership-loss return (drops back to STANDBY, which is healthy) — swap the health
        // entry back to the runner's own standby view instead of UNREGISTERING it. Unregistering
        // made a replica vanish from /health the moment it stopped leading, which is exactly the
        // silent window a swap closes; leaving the just-CLOSED live subscription registered would
        // be equally wrong (its state() reads STOPPED, i.e. a spurious DOWN over a healthy
        // standby). The runner still unregisters on the clean stop. A permanent ERROR exit
        // (HALT exhaustion, dead subscription) keeps the live subscription registered so the
        // runner can force it terminally DOWN — /health must stay DOWN while the read model is
        // frozen, not flip UP because the entry was replaced or removed.
        //
        // PRESERVING the accrued health across this swap (not a fresh registration) — see
        // restoreStandbyHealthViewPreservingHealth. A DLQ'd/skipped chunk right before leadership
        // is lost left the LIVE entry DEGRADED (registerHealth already preserves the
        // symmetric catch-up->live direction); wiping it back to 0 here, with no clean batch ever
        // having run since, reported UP over exactly the same hole the departing leader just
        // observed. The standby reports DEGRADED until it next processes a clean batch —
        // truthful, since the hole is real and this replica has no evidence it closed.
        restoreStandbyHealthViewPreservingHealth(projectionName, consumer);
      }
    }
  }

  /**
   * Puts the view of the run back in place of the live subscription's when the lease is lost or the
   * run is told to stop, with the errors the entry has accrued. A fresh registration would set them
   * to 0: a live batch that was skipped or dead-lettered right before the lease was lost is a hole
   * in the read model, and an instance that stands by has no evidence that it closed. The entry
   * reads DEGRADED until this instance processes a clean batch.
   */
  private void restoreStandbyHealthViewPreservingHealth(
      ProjectionName projectionName, ProjectionConsumer consumer) {
    healthContributor.replaceLifecycle(consumerName(projectionName), consumer.healthView());
  }

  /**
   * Registers a view of the live subscription ({@link LiveHealthView}: its state and push path,
   * this runner's lease role) with the health contributor when the subscription exposes lifecycle
   * state. Replaces the runner's standby view for the duration of LIVE mode; when the subscription
   * is not a {@link SubscriptionLifecycle} (a custom factory subscription) the standby view stays
   * registered, so the projection is never invisible.
   *
   * <p>Uses {@link SubscriptionHealthContributor#replaceLifecycle} rather than {@code register} —
   * the standby view being replaced may have just accrued a catch-up error count (see {@link
   * ProjectionConsumer#recordHealthError}), and a plain {@code register} silently reset it to 0 the
   * instant the runner reported itself LIVE, even though no clean batch had run since.
   */
  private void registerHealth(
      ProjectionName projectionName, ProjectionConsumer consumer, EventSubscription subscription) {
    if (!(subscription instanceof SubscriptionLifecycle lifecycle)) {
      return;
    }
    healthContributor.replaceLifecycle(
        consumerName(projectionName), new LiveHealthView(projectionName, consumer, lifecycle));
  }

  /**
   * Makes the {@link SubscriptionFactory} read-poison contract observable instead of purely
   * advisory. The factory javadoc says a factory-built subscription MUST thread the {@code
   * readPoisonBound} it is handed, but nothing checks it — and a subscription that does not is
   * undetectable at runtime: it keeps {@code isRunning() == true} while the read model is frozen at
   * a poison checkpoint, so the liveness check at the bottom of the LIVE loop never fires, the
   * {@link ReadPoisonAware} branch cannot apply, and (when the subscription is not a {@link
   * SubscriptionLifecycle} either) the runner's own health view keeps mapping LIVE to UP. The
   * projection then sits frozen and healthy until lag crosses the health threshold — which for a
   * low-volume projection never happens.
   *
   * <p>This WARNs rather than refuses: a third-party subscription may legitimately bound poison its
   * own way, or read from a source that cannot poison at all, and refusing would break those. The
   * message names the class and the exact guarantee that is missing, so the gap shows up in the
   * logs at boot rather than as a silent freeze months later.
   */
  private void warnIfFactorySubscriptionCannotSignalReadPoison(
      ProjectionName projectionName, EventSubscription subscription) {
    if (maxReadPoisonRetries <= 0 || subscription instanceof ReadPoisonAware) {
      return;
    }
    logger.warn(
        "Projection '{}' has a SubscriptionFactory returning {}, which does not implement"
            + " ReadPoisonAware. A deterministic read/deserialization poison (an unregistered event"
            + " type after a rolling deploy, a corrupt payload) can then freeze this projection at"
            + " its checkpoint while the subscription still reports running and /health reports UP,"
            + " because this runner has no way to observe the poison. Thread the readPoisonBound"
            + " ({}) the factory is handed into the subscription and implement ReadPoisonAware —"
            + " HybridEventSubscription, PollingEventSubscription and"
            + " PostgresNotificationSubscription all do.",
        projectionName.value(),
        subscription.getClass().getName(),
        maxReadPoisonRetries);
  }

  /**
   * The live subscription as the health contributor sees it: its lifecycle state and its push path
   * (a hybrid subscription's), and the role of this runner under its lease. The subscription the
   * runner builds takes no lease of its own — the runner holds it — so its own role would read
   * {@code UNGATED} on a replica that leads under a lease. A runner without a lease reports the
   * subscription's own role ({@code UNGATED} for the default polling one, a factory-built
   * subscription's role when it delivers under a lease of its own). Its errors survive a standby,
   * as the runner's own view's do ({@link StandbyKeepsErrors}). The reads of the live subscription
   * that failed in a row count as errors while they last ({@link ReadFailureAware}).
   */
  private final class LiveHealthView
      implements SubscriptionLifecycle,
          LeaseRoleAware,
          PushHealthAware,
          ReadFailureAware,
          StandbyKeepsErrors {

    private final ProjectionName projectionName;
    private final ProjectionConsumer consumer;
    private final SubscriptionLifecycle live;

    LiveHealthView(
        ProjectionName projectionName, ProjectionConsumer consumer, SubscriptionLifecycle live) {
      this.projectionName = projectionName;
      this.consumer = consumer;
      this.live = live;
    }

    @Override
    public LeaseRole leaseRole() {
      if (leadership == SubscriptionLeadership.NOOP && live instanceof LeaseRoleAware aware) {
        return aware.leaseRole();
      }
      return RunnerLeaseRole.of(leadership, projectionName);
    }

    @Override
    public PushPathStatus pushPathStatus() {
      return live instanceof PushHealthAware push
          ? push.pushPathStatus()
          : PushPathStatus.NOT_CONFIGURED;
    }

    @Override
    public int consecutiveReadFailures() {
      return consumer.rowWaits()
          + (live instanceof ReadFailureAware reads ? reads.consecutiveReadFailures() : 0);
    }

    @Override
    public SubscriptionLifecycleState state() {
      return live.state();
    }

    @Override
    public boolean isRunning() {
      return live.isRunning();
    }

    @Override
    public void start() {
      throw new UnsupportedOperationException("lifecycle owned by ContinuousProjectionRunner");
    }

    @Override
    public void pause() {
      throw new UnsupportedOperationException("continuous projections cannot be paused here");
    }

    @Override
    public void resume() {
      throw new UnsupportedOperationException("continuous projections cannot be resumed here");
    }

    @Override
    public void close() {
      // No-op: the runner closes the live subscription itself.
    }
  }
}
