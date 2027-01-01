package org.streamrune.quarkus;

import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.BeforeDestroyed;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.Reception;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Named;
import jakarta.interceptor.Interceptor;
import java.util.Arrays;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.runtime.BackgroundStop;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.InboxRetentionSweeper;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.OutboxRetentionSweeper;
import org.streamrune.runtime.SagaDeadLetterRetentionSweeper;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * Explicit lifecycle for StreamRune background components in Quarkus.
 *
 * <p>On {@link StartupEvent}, materializes and starts every runner whose bean exists: {@link
 * MultiProjectionRunner}, {@link ScheduledProjectionRunner}, {@link OutboxPoller}, {@link
 * OutboxRetentionSweeper}, {@link InboxRetentionSweeper}, {@link SagaDeadLetterRetentionSweeper},
 * {@link DeadLetterRetentionSweeper} and {@link DeadLetterRetryRunner}. On {@link ShutdownEvent},
 * stops them in reverse order, closes the {@link SubscriptionLeadership} and closes the {@link
 * VirtualThreadCommandBus} if it was created. After a failed start, which fires no {@link
 * ShutdownEvent}, it does the same when the container shuts down ({@link #stopBeforeDestroy}), with
 * {@link #stopOnDestroy()} as the fallback.
 *
 * <p><b>Stop order.</b> CDI notifies the observers of one event in ascending priority, and an
 * observer that sets none has {@code Interceptor.Priority.APPLICATION + 500}. The framework's stop
 * observers of both events run in two steps around the application's own. At {@link
 * #STOP_BEFORE_APPLICATION_PRIORITY}, before them, {@link SagaCompensationRetryLifecycle} stops the
 * compensation-retry sweepers, which follow the lease of the saga's subscription the application
 * stops, and {@link SseEventFeedLifecycle} stops the SSE event feed, which only publishes to the
 * {@code SseEventPublisher}. At {@link #STOP_AFTER_APPLICATION_PRIORITY}, after them, this
 * lifecycle asks its background loops to stop, so that loops that hang take one stop timeout
 * together, stops its runners and then closes the shared leadership and the command bus, and last
 * asks the {@link BackendStores} bundle, if the container created it, to return the connections it
 * holds for its lifetime ({@link BackendStores#releaseConnections()}): Arc may destroy the
 * application's {@code DataSource} before the singleton context where the bundle closes, so the
 * pool closes with every connection back. A subscription the application stops at a lower priority
 * therefore still holds its lease and can still dispatch through the command bus until its last
 * batch ends.
 *
 * <p>The runners are dependent-scoped optional beans ({@link FrameworkRunners}): when a feature is
 * disabled or has no registrations, {@link Instance#get()} yields {@code null} and that component
 * is simply skipped. The container holds one runner of each type, so the runner an application
 * injects is the one this bean started: its {@code start()} throws, its {@code stop()} or {@code
 * close()} stops what runs, and this bean then finds it stopped at shutdown.
 */
@ApplicationScoped
public class StreamRuneLifecycle {

  private static final Logger logger = LoggerFactory.getLogger(StreamRuneLifecycle.class);

  /**
   * The priority the compensation-retry sweepers and the SSE event feed stop at, on the shutdown
   * event and on the before-destroyed event: before the application's observers of those events. A
   * sweeper of a saga whose subscription holds the lease follows that lease, and the application
   * stops the subscription in its own observer, which gives the lease up: the sweeper stops first,
   * ending the re-drive in flight and starting no other, so it does not re-drive a compensation
   * after the lease is gone. The SSE feed only publishes to the {@code SseEventPublisher} and has
   * no order to keep against the application.
   */
  static final int STOP_BEFORE_APPLICATION_PRIORITY = Interceptor.Priority.LIBRARY_BEFORE + 100;

  /**
   * The priority this lifecycle stops its runners at, then closes the shared {@link
   * SubscriptionLeadership} and the {@link VirtualThreadCommandBus}: after the application's
   * observers of the shutdown event and of the before-destroyed event, which may still use both
   * while they stop what they started.
   */
  static final int STOP_AFTER_APPLICATION_PRIORITY = Interceptor.Priority.LIBRARY_AFTER + 500;

  private final Instance<MultiProjectionRunner> multiProjectionRunnerInstance;
  private final Instance<ScheduledProjectionRunner> scheduledProjectionRunnerInstance;
  private final Instance<OutboxPoller> outboxPollerInstance;
  private final Instance<OutboxRetentionSweeper> outboxRetentionSweeperInstance;
  private final Instance<InboxRetentionSweeper> inboxRetentionSweeperInstance;
  private final Instance<SagaDeadLetterRetentionSweeper> sagaDeadLetterRetentionSweeperInstance;
  private final Instance<DeadLetterRetentionSweeper> deadLetterRetentionSweeperInstance;
  private final Instance<DeadLetterRetryRunner> deadLetterRetryRunnerInstance;
  private final Instance<org.streamrune.core.subscription.SubscriptionLeadership>
      leadershipInstance;
  private final Instance<VirtualThreadCommandBus> commandBusInstance;
  private final BeanManager beanManager;

  private MultiProjectionRunner multiProjectionRunner;
  private ScheduledProjectionRunner scheduledProjectionRunner;
  private OutboxPoller outboxPoller;
  private OutboxRetentionSweeper outboxRetentionSweeper;
  private InboxRetentionSweeper inboxRetentionSweeper;
  private SagaDeadLetterRetentionSweeper sagaDeadLetterRetentionSweeper;
  private DeadLetterRetentionSweeper deadLetterRetentionSweeper;
  private DeadLetterRetryRunner deadLetterRetryRunner;
  private org.streamrune.core.subscription.SubscriptionLeadership leadership;
  private boolean stopped;

  /**
   * Creates the lifecycle with the runners and the beans it starts and stops.
   *
   * @param multiProjectionRunnerInstance the runner of the continuous projections, if one exists
   * @param scheduledProjectionRunnerInstance the runner of the scheduled projections, if one exists
   * @param outboxPollerInstance the outbox poller, if one exists
   * @param outboxRetentionSweeperInstance the outbox retention sweeper, if one exists
   * @param inboxRetentionSweeperInstance the inbox retention sweeper, if one exists
   * @param sagaDeadLetterRetentionSweeperInstance the saga dead-letter retention sweeper, if one
   *     exists
   * @param deadLetterRetentionSweeperInstance the dead-letter retention sweeper, if one exists
   * @param deadLetterRetryRunnerInstance the dead-letter retry runner, if one exists
   * @param leadershipInstance the single-active-consumer leadership, if one exists
   * @param commandBusInstance the command bus, if one exists
   * @param beanManager the CDI bean manager
   */
  @jakarta.inject.Inject
  public StreamRuneLifecycle(
      // Inject the framework-assembled runners BY NAME so this lifecycle starts/stops only
      // the runner the framework built from @ProjectionConfig beans — a user-supplied (unqualified)
      // MultiProjectionRunner bean is never injected here and is therefore never started/stopped by
      // the framework (the user owns it), matching Spring's named-bean ownership contract. And,
      // as on Spring (@ConditionalOnMissingBean) and Micronaut (@Requires(missingBeans)), the
      // framework runner is not even built then (see below): two runners over the same
      // projections would apply every event twice.
      @jakarta.inject.Named(ProjectionProducer.FRAMEWORK_MULTI_RUNNER)
          Instance<MultiProjectionRunner> multiProjectionRunnerInstance,
      @jakarta.inject.Named(ProjectionProducer.FRAMEWORK_SCHEDULED_RUNNER)
          Instance<ScheduledProjectionRunner> scheduledProjectionRunnerInstance,
      // Inject the remaining framework-assembled runners BY NAME too, so a user-supplied
      // (unqualified) OutboxPoller / DeadLetterRetryRunner / sweeper bean, which the user owns and
      // starts, is never started by the framework. The name alone is not enough on Arc: a
      // @DefaultBean is suppressed only where it would be AMBIGUOUS with another bean, and the
      // user's bean does not carry the framework name, so this injection point still resolves the
      // framework producer. onStart therefore asks the BeanManager first (applicationOwns) and
      // neither creates nor starts the framework runner of a type the application supplies.
      @jakarta.inject.Named(StreamRuneProducers.FRAMEWORK_OUTBOX_POLLER)
          Instance<OutboxPoller> outboxPollerInstance,
      @jakarta.inject.Named(StreamRuneProducers.FRAMEWORK_OUTBOX_RETENTION_SWEEPER)
          Instance<OutboxRetentionSweeper> outboxRetentionSweeperInstance,
      @jakarta.inject.Named(StreamRuneProducers.FRAMEWORK_INBOX_RETENTION_SWEEPER)
          Instance<InboxRetentionSweeper> inboxRetentionSweeperInstance,
      @jakarta.inject.Named(StreamRuneProducers.FRAMEWORK_SAGA_DEAD_LETTER_RETENTION_SWEEPER)
          Instance<SagaDeadLetterRetentionSweeper> sagaDeadLetterRetentionSweeperInstance,
      @jakarta.inject.Named(StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETENTION_SWEEPER)
          Instance<DeadLetterRetentionSweeper> deadLetterRetentionSweeperInstance,
      @jakarta.inject.Named(StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETRY_RUNNER)
          Instance<DeadLetterRetryRunner> deadLetterRetryRunnerInstance,
      Instance<org.streamrune.core.subscription.SubscriptionLeadership> leadershipInstance,
      Instance<VirtualThreadCommandBus> commandBusInstance,
      BeanManager beanManager) {
    this.multiProjectionRunnerInstance = multiProjectionRunnerInstance;
    this.scheduledProjectionRunnerInstance = scheduledProjectionRunnerInstance;
    this.outboxPollerInstance = outboxPollerInstance;
    this.outboxRetentionSweeperInstance = outboxRetentionSweeperInstance;
    this.inboxRetentionSweeperInstance = inboxRetentionSweeperInstance;
    this.sagaDeadLetterRetentionSweeperInstance = sagaDeadLetterRetentionSweeperInstance;
    this.deadLetterRetentionSweeperInstance = deadLetterRetentionSweeperInstance;
    this.deadLetterRetryRunnerInstance = deadLetterRetryRunnerInstance;
    this.leadershipInstance = leadershipInstance;
    this.commandBusInstance = commandBusInstance;
    this.beanManager = beanManager;
  }

  /**
   * Client-proxy constructor — see {@link StreamRuneConfigValidator#StreamRuneConfigValidator()}
   * for the rationale. Never used for a real instance.
   */
  protected StreamRuneLifecycle() {
    this.multiProjectionRunnerInstance = null;
    this.scheduledProjectionRunnerInstance = null;
    this.outboxPollerInstance = null;
    this.outboxRetentionSweeperInstance = null;
    this.inboxRetentionSweeperInstance = null;
    this.sagaDeadLetterRetentionSweeperInstance = null;
    this.deadLetterRetentionSweeperInstance = null;
    this.deadLetterRetryRunnerInstance = null;
    this.leadershipInstance = null;
    this.commandBusInstance = null;
    this.beanManager = null;
  }

  /**
   * Starts the runners once the validators have passed.
   *
   * @param event the startup event
   */
  // Strictly greater than the validators' Interceptor.Priority.LIBRARY_BEFORE so
  // CDI/Arc always notifies StreamRuneConfigValidator, StreamRuneAuthorizationValidator,
  // StreamRuneCommandNamesValidator and SagaStateCryptoValidator FIRST — without an explicit
  // @Priority their relative order was
  // unspecified, so the runners started below (whose first poll, ResilientPollLoop, is immediate)
  // could persist data before a fail-closed validator ever ran. Mirrors Spring, where
  // SmartInitializingSingleton (the validators) always completes before any SmartLifecycle (the
  // runners) starts.
  //
  // @Priority must sit on the EVENT PARAMETER, not the method — see
  // StreamRuneConfigValidator#validate for why. `public` for the same cross-classloader reason as
  // the constructor above.
  public void onStart(
      @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE + 100) StartupEvent event) {
    // All of them first, so that stop() finds each one when this start is refused below, also a
    // runner the application started itself and this method has not come to yet. A runner that
    // cannot be built refuses the start before any runner has started.
    multiProjectionRunner =
        frameworkRunnerOrNull(
            multiProjectionRunnerInstance,
            MultiProjectionRunner.class,
            ProjectionProducer.FRAMEWORK_MULTI_RUNNER);
    scheduledProjectionRunner =
        frameworkRunnerOrNull(
            scheduledProjectionRunnerInstance,
            ScheduledProjectionRunner.class,
            ProjectionProducer.FRAMEWORK_SCHEDULED_RUNNER);
    outboxPoller =
        frameworkRunnerOrNull(
            outboxPollerInstance, OutboxPoller.class, StreamRuneProducers.FRAMEWORK_OUTBOX_POLLER);
    outboxRetentionSweeper =
        frameworkRunnerOrNull(
            outboxRetentionSweeperInstance,
            OutboxRetentionSweeper.class,
            StreamRuneProducers.FRAMEWORK_OUTBOX_RETENTION_SWEEPER);
    inboxRetentionSweeper =
        frameworkRunnerOrNull(
            inboxRetentionSweeperInstance,
            InboxRetentionSweeper.class,
            StreamRuneProducers.FRAMEWORK_INBOX_RETENTION_SWEEPER);
    sagaDeadLetterRetentionSweeper =
        frameworkRunnerOrNull(
            sagaDeadLetterRetentionSweeperInstance,
            SagaDeadLetterRetentionSweeper.class,
            StreamRuneProducers.FRAMEWORK_SAGA_DEAD_LETTER_RETENTION_SWEEPER);
    deadLetterRetentionSweeper =
        frameworkRunnerOrNull(
            deadLetterRetentionSweeperInstance,
            DeadLetterRetentionSweeper.class,
            StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETENTION_SWEEPER);
    deadLetterRetryRunner =
        frameworkRunnerOrNull(
            deadLetterRetryRunnerInstance,
            DeadLetterRetryRunner.class,
            StreamRuneProducers.FRAMEWORK_DEAD_LETTER_RETRY_RUNNER);

    // Both before the first of them starts.
    if (multiProjectionRunner != null) {
      multiProjectionRunner.requireStatedStarts();
    }
    if (scheduledProjectionRunner != null) {
      scheduledProjectionRunner.requireStatedStarts();
    }
    if (multiProjectionRunner != null) {
      startRunner(multiProjectionRunner::start, MultiProjectionRunner.class);
      logger.info("StreamRune: started MultiProjectionRunner");
    }
    if (scheduledProjectionRunner != null) {
      startRunner(scheduledProjectionRunner::start, ScheduledProjectionRunner.class);
      logger.info("StreamRune: started ScheduledProjectionRunner");
    }
    if (outboxPoller != null) {
      startRunner(outboxPoller::start, OutboxPoller.class);
      logger.info("StreamRune: started OutboxPoller");
    }
    if (outboxRetentionSweeper != null) {
      startRunner(outboxRetentionSweeper::start, OutboxRetentionSweeper.class);
      logger.info("StreamRune: started OutboxRetentionSweeper");
    }
    if (inboxRetentionSweeper != null) {
      startRunner(inboxRetentionSweeper::start, InboxRetentionSweeper.class);
      logger.info("StreamRune: started InboxRetentionSweeper");
    }
    if (sagaDeadLetterRetentionSweeper != null) {
      startRunner(sagaDeadLetterRetentionSweeper::start, SagaDeadLetterRetentionSweeper.class);
      logger.info("StreamRune: started SagaDeadLetterRetentionSweeper");
    }
    if (deadLetterRetentionSweeper != null) {
      startRunner(deadLetterRetentionSweeper::start, DeadLetterRetentionSweeper.class);
      logger.info("StreamRune: started DeadLetterRetentionSweeper");
    }
    if (deadLetterRetryRunner != null) {
      startRunner(deadLetterRetryRunner::start, DeadLetterRetryRunner.class);
      logger.info("StreamRune: started DeadLetterRetryRunner");
    }

    // Materialize the leadership bean (if produced) so this lifecycle owns the single instance and
    // can stop its renew heartbeat and resign the held leases on shutdown, after the runners stop.
    // The runners resolve the same singleton and acquire leadership lazily; nothing to start here.
    // An unsatisfied instance leaves nothing for this lifecycle to close.
    leadership =
        leadershipInstance.isUnsatisfied() ? null : LeadershipInstances.resolve(leadershipInstance);
  }

  /** So that loops that hang take one stop timeout together: each one's counts from here. */
  private void askTheBackgroundLoopsToStop() {
    BackgroundStop.askToStop(
        Arrays.asList( // which takes the null of a loop that does not run
            deadLetterRetryRunner,
            deadLetterRetentionSweeper,
            sagaDeadLetterRetentionSweeper,
            inboxRetentionSweeper,
            outboxRetentionSweeper,
            outboxPoller));
  }

  /**
   * Stops the runners after the application's own shutdown observers run.
   *
   * @param event the shutdown event
   */
  // After the application's own shutdown observers (see the class javadoc). public for the same
  // cross-classloader reason as onStart.
  public void onStop(@Observes @Priority(STOP_AFTER_APPLICATION_PRIORITY) ShutdownEvent event) {
    stop();
  }

  /**
   * Stops what {@link #onStart} started when the container shuts down. Quarkus fires no {@link
   * ShutdownEvent} after a failed start: when a startup observer refuses the start (one of the
   * framework's checks, some of which run after the runners started, or one of the application's),
   * Quarkus still shuts the container down, and without this the runners would outlive it. In
   * production the process exits; in dev mode and in a test JVM it does not, and a live reload
   * would start a second set beside them.
   *
   * <p>Arc fires this event before it destroys any application-scoped bean, the application's
   * {@code DataSource} among them, and before the singleton context, where the backend stores close
   * the leadership: the runners stop while what they use is still open. Notified at {@link
   * #STOP_AFTER_APPLICATION_PRIORITY}, after the application's own before-destroyed observers, as
   * on the shutdown event. After a {@link ShutdownEvent} there is nothing left to stop. Notified
   * only if this bean exists: a start refused before {@link #onStart} ran started nothing here.
   * {@code public} for the same reason as {@link #onStart}.
   *
   * @param event the container's before-destroyed event
   */
  public void stopBeforeDestroy(
      @Observes(notifyObserver = Reception.IF_EXISTS)
          @Priority(STOP_AFTER_APPLICATION_PRIORITY)
          @BeforeDestroyed(ApplicationScoped.class)
          Object event) {
    stop();
  }

  /**
   * Stops what is still running when the container destroys this bean: the fallback for a shutdown
   * whose before-destroyed observers did not all run, as an observer that throws ends the
   * notification. It may run after the {@code DataSource} closed, and after a dependent-scoped
   * projection the runners use was destroyed with {@link FrameworkRunners}, as Arc destroys the
   * application-scoped beans in no fixed order. Otherwise {@link #stopBeforeDestroy} has stopped
   * everything already. {@code public} for the same reason as {@link #onStart}.
   */
  @PreDestroy
  public void stopOnDestroy() {
    stop();
  }

  /** Stops everything this lifecycle started, once; never throws. */
  private void stop() {
    if (stopped) {
      return;
    }
    stopped = true;
    askTheBackgroundLoopsToStop();
    closeQuietly(deadLetterRetryRunner, "DeadLetterRetryRunner");
    deadLetterRetryRunner = null;
    closeQuietly(deadLetterRetentionSweeper, "DeadLetterRetentionSweeper");
    deadLetterRetentionSweeper = null;
    closeQuietly(sagaDeadLetterRetentionSweeper, "SagaDeadLetterRetentionSweeper");
    sagaDeadLetterRetentionSweeper = null;
    closeQuietly(inboxRetentionSweeper, "InboxRetentionSweeper");
    inboxRetentionSweeper = null;
    closeQuietly(outboxRetentionSweeper, "OutboxRetentionSweeper");
    outboxRetentionSweeper = null;
    closeQuietly(outboxPoller, "OutboxPoller");
    outboxPoller = null;
    closeQuietly(scheduledProjectionRunner, "ScheduledProjectionRunner");
    scheduledProjectionRunner = null;
    closeQuietly(multiProjectionRunner, "MultiProjectionRunner");
    multiProjectionRunner = null;

    // Stop the renew heartbeat and resign the held leases AFTER every runner has stopped, so a
    // runner never loses leadership mid-batch: this lifecycle's runners above, the sweepers that
    // retry compensations before the application's observers, and the application's own
    // subscriptions in its observers. The shutdown event and the before-destroyed event both come
    // before the DataSource closes, so the resign still reaches the database (the @PreDestroy
    // fallback may not).
    closeQuietly(leadership, "SubscriptionLeadership");
    leadership = null;

    closeQuietly(existingCommandBus(), "VirtualThreadCommandBus");

    // Last: the SQLite backend holds a write connection for the bundle's lifetime, and Arc may
    // destroy the DataSource before the singleton context where the bundle closes. Its stores stay
    // usable (a later write borrows a connection for itself), and it keeps the instance guard.
    releaseBackendConnections();
  }

  private void releaseBackendConnections() {
    BackendConnections.releaseIfCreated(beanManager, logger);
  }

  /**
   * The command bus if the container has created it, or {@code null}. Looked up in its context, so
   * a bus nothing used is not created during shutdown only to be closed; a failure to look it up is
   * logged, never thrown, so the rest of the shutdown still runs.
   */
  private VirtualThreadCommandBus existingCommandBus() {
    try {
      if (!commandBusInstance.isResolvable()) {
        return null;
      }
      Bean<VirtualThreadCommandBus> bean = commandBusInstance.getHandle().getBean();
      return beanManager.getContext(bean.getScope()).get(bean);
    } catch (RuntimeException e) {
      logger.warn("StreamRune: failed to look up the VirtualThreadCommandBus to stop it", e);
      return null;
    }
  }

  /**
   * Returns the started {@link MultiProjectionRunner}, or {@code null} when none is running.
   *
   * @return the started runner, or {@code null} when none is running
   */
  public MultiProjectionRunner multiProjectionRunner() {
    return multiProjectionRunner;
  }

  /**
   * Returns the started {@link ScheduledProjectionRunner}, or {@code null} when none.
   *
   * @return the started runner, or {@code null} when none is running
   */
  public ScheduledProjectionRunner scheduledProjectionRunner() {
    return scheduledProjectionRunner;
  }

  /**
   * Returns the started {@link OutboxPoller}, or {@code null} when none is running.
   *
   * @return the started poller, or {@code null} when none is running
   */
  public OutboxPoller outboxPoller() {
    return outboxPoller;
  }

  /**
   * Returns the started {@link OutboxRetentionSweeper}, or {@code null} when none is running.
   *
   * @return the started sweeper, or {@code null} when none is running
   */
  public OutboxRetentionSweeper outboxRetentionSweeper() {
    return outboxRetentionSweeper;
  }

  /**
   * Returns the started {@link InboxRetentionSweeper}, or {@code null} when none is running.
   *
   * @return the started sweeper, or {@code null} when none is running
   */
  public InboxRetentionSweeper inboxRetentionSweeper() {
    return inboxRetentionSweeper;
  }

  /**
   * Returns the started {@link SagaDeadLetterRetentionSweeper}, or {@code null} when none is
   * running.
   *
   * @return the started sweeper, or {@code null} when none is running
   */
  public SagaDeadLetterRetentionSweeper sagaDeadLetterRetentionSweeper() {
    return sagaDeadLetterRetentionSweeper;
  }

  /**
   * Returns the started {@link DeadLetterRetentionSweeper}, or {@code null} when none is running.
   *
   * @return the started sweeper, or {@code null} when none is running
   */
  public DeadLetterRetentionSweeper deadLetterRetentionSweeper() {
    return deadLetterRetentionSweeper;
  }

  /**
   * Returns the started {@link DeadLetterRetryRunner}, or {@code null} when none is running.
   *
   * @return the started runner, or {@code null} when none is running
   */
  public DeadLetterRetryRunner deadLetterRetryRunner() {
    return deadLetterRetryRunner;
  }

  private static <T> T resolveOrNull(Instance<T> instance) {
    return instance.isUnsatisfied() ? null : instance.get();
  }

  /**
   * The framework runner of {@code type}, or {@code null} when the application supplies its own
   * bean of that type (which the application starts and stops) or the framework produced none.
   * Checked before the named instance is resolved, so the framework producer never runs then.
   */
  private <T> T frameworkRunnerOrNull(
      Instance<T> frameworkInstance, Class<T> type, String frameworkBeanName) {
    if (applicationOwns(type, frameworkBeanName)) {
      logger.info(
          "StreamRune: the application supplies its own {} bean, so the framework neither creates"
              + " nor starts one; the application starts and stops its own",
          type.getSimpleName());
      return null;
    }
    return resolveOrNull(frameworkInstance);
  }

  /**
   * Starts a framework runner. One that is started already was started by the application, which
   * was handed it before this lifecycle's observer ran: the start is refused with a message that
   * says so, as the runner's own reads like a fault of the framework.
   */
  private static void startRunner(Runnable start, Class<?> type) {
    try {
      start.run();
    } catch (IllegalStateException e) {
      if (e.getMessage() == null || !e.getMessage().contains("already started")) {
        throw e;
      }
      throw new IllegalStateException(
          "The application started the framework's "
              + type.getSimpleName()
              + " before StreamRuneLifecycle did. Remove the application's call to start(): the"
              + " framework starts and stops its runners. To start and stop a "
              + type.getSimpleName()
              + " yourself, declare your own bean of that type.",
          e);
    }
  }

  /** Whether a bean of {@code type} other than the framework's named one exists. */
  private boolean applicationOwns(Class<?> type, String frameworkBeanName) {
    return applicationOwns(beanManager, type, frameworkBeanName);
  }

  /**
   * Whether {@code beanManager} knows a bean of {@code type} other than the framework's bean named
   * {@code frameworkBeanName}: the application supplies its own, which it starts and stops. Reads
   * the bean definitions only; no bean is created.
   */
  static boolean applicationOwns(BeanManager beanManager, Class<?> type, String frameworkBeanName) {
    for (Bean<?> bean : beanManager.getBeans(type, Any.Literal.INSTANCE)) {
      boolean framework =
          bean.getQualifiers().stream()
              .anyMatch(q -> q instanceof Named named && frameworkBeanName.equals(named.value()));
      if (!framework) {
        return true;
      }
    }
    return false;
  }

  private static void closeQuietly(AutoCloseable closeable, String name) {
    if (closeable == null) {
      return;
    }
    try {
      closeable.close();
      logger.info("StreamRune: stopped {}", name);
    } catch (Exception e) {
      logger.warn("StreamRune: failed to stop {}", name, e);
    }
  }
}
