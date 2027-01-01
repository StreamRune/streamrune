package org.streamrune.quarkus;

import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.interceptor.Interceptor;

/**
 * Validates StreamRune configuration at startup and throws {@link IllegalStateException} with a
 * clear message when the configuration is invalid.
 */
@ApplicationScoped
public class StreamRuneConfigValidator {
  private final StreamRuneQuarkusProperties properties;
  private final Instance<org.streamrune.core.outbox.OutboxStore> outboxStore;
  private final Instance<org.streamrune.core.outbox.OutboxPublisher> outboxPublisher;
  private final BeanManager beanManager;
  private final Instance<org.streamrune.core.saga.SagaDeadLetterStore> sagaDeadLetterStore;
  private final Instance<org.streamrune.runtime.gdpr.ForgetSubjectService> forgetSubjectService;
  private final Instance<org.streamrune.core.CommandInbox> commandInbox;
  private final Instance<org.streamrune.core.DeadLetterQueue> deadLetterQueue;

  /**
   * Creates the validator with the configuration and the optional instances it checks.
   *
   * @param properties the StreamRune configuration
   * @param outboxStore the outbox store, if one exists
   * @param outboxPublisher the outbox publisher, if one exists
   * @param beanManager the CDI bean manager
   * @param sagaDeadLetterStore the saga dead-letter store, if one exists
   * @param forgetSubjectService the forget service, if one exists
   * @param commandInbox the command inbox, if one exists
   * @param deadLetterQueue the dead-letter queue, if one exists
   */
  @jakarta.inject.Inject
  public StreamRuneConfigValidator(
      StreamRuneQuarkusProperties properties,
      Instance<org.streamrune.core.outbox.OutboxStore> outboxStore,
      Instance<org.streamrune.core.outbox.OutboxPublisher> outboxPublisher,
      BeanManager beanManager,
      Instance<org.streamrune.core.saga.SagaDeadLetterStore> sagaDeadLetterStore,
      Instance<org.streamrune.runtime.gdpr.ForgetSubjectService> forgetSubjectService,
      Instance<org.streamrune.core.CommandInbox> commandInbox,
      Instance<org.streamrune.core.DeadLetterQueue> deadLetterQueue) {
    this.properties = properties;
    this.outboxStore = outboxStore;
    this.outboxPublisher = outboxPublisher;
    this.beanManager = beanManager;
    this.sagaDeadLetterStore = sagaDeadLetterStore;
    this.forgetSubjectService = forgetSubjectService;
    this.commandInbox = commandInbox;
    this.deadLetterQueue = deadLetterQueue;
  }

  /**
   * A validator that resolves the given command inbox and dead letter queue and does not build the
   * forget service on the startup event — for tests of the dead-letter retention check.
   */
  StreamRuneConfigValidator(
      StreamRuneQuarkusProperties properties,
      Instance<org.streamrune.core.outbox.OutboxStore> outboxStore,
      Instance<org.streamrune.core.saga.SagaDeadLetterStore> sagaDeadLetterStore,
      Instance<org.streamrune.core.CommandInbox> commandInbox,
      Instance<org.streamrune.core.DeadLetterQueue> deadLetterQueue) {
    this(
        properties,
        outboxStore,
        null,
        null,
        sagaDeadLetterStore,
        null,
        commandInbox,
        deadLetterQueue);
  }

  /** A validator without a command inbox or dead letter queue — for tests of the other checks. */
  StreamRuneConfigValidator(
      StreamRuneQuarkusProperties properties,
      Instance<org.streamrune.core.outbox.OutboxStore> outboxStore,
      Instance<org.streamrune.core.saga.SagaDeadLetterStore> sagaDeadLetterStore,
      Instance<org.streamrune.runtime.gdpr.ForgetSubjectService> forgetSubjectService) {
    this(
        properties, outboxStore, null, null, sagaDeadLetterStore, forgetSubjectService, null, null);
  }

  /**
   * A validator that does not build the forget service on the startup event — for tests of the
   * outbox checks.
   */
  StreamRuneConfigValidator(
      StreamRuneQuarkusProperties properties,
      Instance<org.streamrune.core.outbox.OutboxStore> outboxStore,
      Instance<org.streamrune.core.outbox.OutboxPublisher> outboxPublisher,
      BeanManager beanManager,
      Instance<org.streamrune.core.saga.SagaDeadLetterStore> sagaDeadLetterStore) {
    this(
        properties,
        outboxStore,
        outboxPublisher,
        beanManager,
        sagaDeadLetterStore,
        null,
        null,
        null);
  }

  /**
   * A validator for tests of the checks that do not involve the outbox: it sees no publisher and no
   * poller, so it refuses an enabled outbox.
   */
  StreamRuneConfigValidator(
      StreamRuneQuarkusProperties properties,
      Instance<org.streamrune.core.outbox.OutboxStore> outboxStore,
      Instance<org.streamrune.core.saga.SagaDeadLetterStore> sagaDeadLetterStore) {
    this(properties, outboxStore, null, null, sagaDeadLetterStore, null, null, null);
  }

  /**
   * Client-proxy constructor. A normal-scoped bean needs a non-private no-arg constructor for its
   * client proxy; Quarkus's build step adds one by bytecode transformation, but the module's
   * container-level tests ({@code RealArcTestContainer}) run the raw Arc processor without a
   * transformer, so the bean must be proxyable as written. {@code protected} rather than
   * package-private: the proxy is a generated SUBCLASS that may live in a different classloader (a
   * different runtime package), where only protected access reaches a {@code super()} constructor.
   * Never used for a real instance — the injecting constructor above is the one Arc actually calls.
   */
  protected StreamRuneConfigValidator() {
    this.properties = null;
    this.outboxStore = null;
    this.outboxPublisher = null;
    this.beanManager = null;
    this.sagaDeadLetterStore = null;
    this.forgetSubjectService = null;
    this.commandInbox = null;
    this.deadLetterQueue = null;
  }

  /**
   * Fails startup when the configuration is invalid, before any runner starts.
   *
   * @param event the startup event
   */
  // Without an explicit @Priority, CDI/Arc observer ordering among the several
  // @Observes StartupEvent methods in this module is UNSPECIFIED, so this fail-closed check could
  // run AFTER StreamRuneLifecycle.onStart had already started the runners — whose first poll
  // (ResilientPollLoop, immediate) can persist data before an invalid configuration is ever
  // reported. LIBRARY_BEFORE puts every validator strictly ahead of StreamRuneLifecycle's own
  // (higher-numbered, later) priority. Mirrors Spring, where SmartInitializingSingleton always
  // completes before any SmartLifecycle starts.
  //
  // @Priority must sit on the EVENT PARAMETER, not the method. Arc's observer-priority
  // resolution (io.quarkus.arc.processor.ObserverInfo.create) reads @Priority from
  // Annotations.getParameterAnnotations(...) on the observed-event parameter only — a method-level
  // @Priority compiles (CDI 4 permits @Priority on a method, for producer/alternative
  // prioritization) but is silently ignored for observer ordering, so on the method it would
  // have no effect on dispatch order at all. `public` (not package-private), for the same
  // cross-classloader reason as the constructor above: the observer invoker Arc generates is a
  // separate class that may live in a different classloader.
  public void validate(
      @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event) {
    // Every application, also one that builds its own command bus: a JVM that runs the Graal JIT,
    // which is not reliable with StreamRune, refuses to start (the bus builder runs the same
    // check).
    org.streamrune.runtime.GraalJitGuard.check(properties.jvm().allowGraalJit());
    org.streamrune.runtime.JdkUpdateCheck.warnIfAffected();
    if (properties.snapshotEveryNEvents() <= 0) {
      throw new IllegalStateException(
          "streamrune.snapshot-every-n-events must be > 0, got: "
              + properties.snapshotEveryNEvents());
    }
    // streamrune.lock-timeout is handed verbatim to whichever AggregateLocker is wired
    // and nothing on the wiring path rejects it (VirtualThreadCommandBus.Builder takes it as-is).
    // A NEGATIVE value would therefore mean two different things: LocalStripedLocker (the
    // auto-configured default) does tryLock(negativeMillis) — one attempt, no wait — while
    // PgAdvisoryLocker (the documented multi-replica upgrade) would substitute a 30s default
    // and BLOCK. Moving to multi-replica would silently change the behaviour of an unchanged
    // config.
    // The frozen rule is "zero means do not wait; a negative duration is never a valid StreamRune
    // value", and the operator must learn it at startup rather than under contention. Identical
    // check and message on Spring and Micronaut.
    //
    // The rule covers the (0ms, 1ms) band too, which a negative check alone lets through. Quarkus
    // accepts "PT0.0005S"; the value is positive, so a negative check passes it, and
    // PgAdvisoryLocker would turn it into lock_timeout = '0ms' — PostgreSQL's spelling of DISABLED,
    // i.e. wait forever — while LocalStripedLocker on the same value makes a single attempt.
    // Delegated to AggregateLocker#requireValidTimeout so the five enforcement points (two lockers,
    // three boot validators) share ONE rule and ONE message and cannot drift apart the way the
    // negative arm's three hand-copied checks could; the IAE is translated to the
    // IllegalStateException this validator contracts to throw.
    java.time.Duration lockTimeout = properties.lockTimeout();
    failStartupIfInvalid(
        () ->
            org.streamrune.core.AggregateLocker.requireValidTimeout(
                lockTimeout, "streamrune.lock-timeout"));
    // Read here too: an application may have none of the background loops that take it.
    org.streamrune.integration.StartupSettings.requireBackgroundStopTimeout(
        properties.background().stopTimeout());
    // The contributor that reads the threshold is built only when something injects it.
    org.streamrune.integration.StartupSettings.requireLagThreshold(
        properties.subscription().health().lagThreshold());
    if (properties.sse().enabled()) {
      org.streamrune.integration.StartupSettings.requireSseKeepAliveInterval(
          properties.sse().keepAliveInterval());
    }
    // streamrune.subscription.single-active-consumer.enabled is bound as text and parsed where it
    // is read — the leadership producer, which runs only when something injects the leadership,
    // and the saga forward fence. Parsing it here makes an unknown spelling fail every startup,
    // with or without a DataSource, as binding does on Spring and Micronaut; an explicit on with
    // streamrune.backend=sqlite fails here too (IllegalStateException: SQLite is single-instance).
    failStartupIfInvalid(
        () ->
            org.streamrune.integration.SingleActiveConsumerSetting.enabled(
                properties.subscription().singleActiveConsumer().enabled().orElse(null),
                org.streamrune.integration.BackendSelection.parse(properties.backend())));
    // streamrune.subscription.listen-notify.enabled, parsed here for the same reason: the append
    // signal that reads it is built only when something injects it, and never without a DataSource.
    failStartupIfInvalid(
        () ->
            org.streamrune.integration.ListenNotifySetting.enabled(
                properties.subscription().listenNotify().enabled()));
    // streamrune.web.authorization-exception-mapping.enabled, parsed here for the same reason: the
    // exception mapper reads it when a denial arrives.
    failStartupIfInvalid(
        () ->
            org.streamrune.integration.AuthorizationExceptionMapping.enabled(
                properties.web().authorizationExceptionMapping().enabled()));
    // streamrune.gdpr.snapshot-purge, parsed here for the same reason: the forget service that
    // reads it is a dependent bean built only when injected.
    failStartupIfInvalid(
        () ->
            org.streamrune.integration.SnapshotPurgeSetting.parse(
                properties.gdpr().snapshotPurge()));
    // streamrune.dead-letter.unkeyed-replay, parsed here for the same reason: the retry runner that
    // reads it is a dependent bean built only when the lifecycle resolves it.
    failStartupIfInvalid(
        () ->
            org.streamrune.integration.DeadLetterUnkeyedReplaySetting.parse(
                properties.deadLetter().unkeyedReplay()));
    // The produced ForgetSubjectService refuses to build without a snapshot purger bean (or with
    // one under snapshot-purge=none). Building it here makes that a startup failure: an
    // application may inject the service only into a request-time resource, where the refusal
    // would surface on the first erasure request instead.
    if (forgetSubjectService != null && forgetSubjectService.isResolvable()) {
      forgetSubjectService.get();
    }
    if (properties.outbox().enabled()) {
      validateOutboxWiring();
    }
    // The command dead-letter twin of the saga check below: a keyed entry must not outlive the
    // inbox row that deduplicates its replay. Checked whenever both stores resolve to a real
    // instance — independent of streamrune.dead-letter.enabled, which switches only the automatic
    // retry, and before the saga kill switch, which has nothing to do with it. Resolve, then
    // null-check: a producer may resolve and still hand back null.
    if (resolvesToInstance(commandInbox) && resolvesToInstance(deadLetterQueue)) {
      org.streamrune.integration.CommandDeadLetterRetentionValidator.validate(
          properties.deadLetter().retentionMaxAge(), properties.inbox().retentionMaxAge());
    }
    // The saga dead-letter-retention <= inbox-retention invariant is a
    // REPLAY-safety invariant — it protects SagaDeadLetterReplayer, not the compensation-retry
    // sweeper — so it MUST be validated whenever saga dead-letter replay support is configured (a
    // SagaDeadLetterStore bean is present), independent of
    // streamrune.saga.compensation-retry-enabled (SagaCompensationRetryLifecycle.startSweepers(),
    // the only other place this fires, runs whatever that knob says, which only switches its
    // sweepers to sampling-only). Validating here keeps the fail-fast
    // independent of startSweepers(), which returns before its own check when no SagaRunner beans
    // exist or no SagaStore resolves, so a deployment with replay support but without those beans
    // still fails fast.
    //
    // But the documented saga kill switch disarms it. With streamrune.saga.enabled=false
    // there is no replayer to protect, so a saga invariant must never fail the boot of an app that
    // does not use sagas — the same config boots on Spring and Micronaut, and this asymmetry made
    // Quarkus refuse a legitimate "sagas off + tuned inbox retention" deployment. Two independent
    // holes are closed here:
    //   1. the kill switch itself (checked first, before any bean lookup), and
    //   2. isResolvable() is NOT a presence proxy for these producers. StreamRuneProducers
    //      .sagaDeadLetterStore is a dependent-scoped @DefaultBean producer that returns NULL when
    //      sagas are disabled (the null-product contract its class javadoc warns about), so the
    //      bean DEFINITION always resolves while get() hands back null. Resolve, then null-check —
    //      the same pattern already applied in SagaCompensationRetryLifecycle.startSweepers().
    if (!properties.saga().enabled()) {
      return;
    }
    org.streamrune.core.saga.SagaDeadLetterStore resolvedDeadLetterStore =
        sagaDeadLetterStore.isResolvable() ? sagaDeadLetterStore.get() : null;
    if (resolvedDeadLetterStore != null) {
      org.streamrune.integration.SagaRetentionValidator.validateDeadLetterRetention(
          properties.saga().deadLetterRetentionMaxAge(), properties.inbox().retentionMaxAge());
    }
  }

  /**
   * Runs {@code check} of a property value, turning the {@link IllegalArgumentException} it throws
   * for an invalid one into the {@link IllegalStateException} this validator contracts to throw,
   * with the same message.
   */
  private static void failStartupIfInvalid(Runnable check) {
    try {
      check.run();
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(e.getMessage(), e);
    }
  }

  /** Refuses an enabled outbox without a store, or with nothing to relay its entries. */
  private void validateOutboxWiring() {
    if (!outboxStore.isResolvable()) {
      throw new IllegalStateException(org.streamrune.integration.OutboxWiringMessages.noStore());
    }
    // Without a publisher the framework poller is never produced, so the entries the event
    // store writes would stay PENDING with nothing relaying them. An application poller brings
    // its own.
    boolean publisher = outboxPublisher != null && outboxPublisher.isResolvable();
    boolean applicationPoller =
        beanManager != null
            && StreamRuneLifecycle.applicationOwns(
                beanManager,
                org.streamrune.runtime.OutboxPoller.class,
                StreamRuneProducers.FRAMEWORK_OUTBOX_POLLER);
    if (!publisher && !applicationPoller) {
      throw new IllegalStateException(missingPublisherMessage());
    }
  }

  /**
   * Why an enabled outbox has no publisher to relay its entries. The framework producer resolves
   * the publisher the same way, so an ambiguous or only qualified publisher relays nothing either;
   * say which it is.
   */
  private String missingPublisherMessage() {
    if (outboxPublisher != null && outboxPublisher.isAmbiguous()) {
      return org.streamrune.integration.OutboxWiringMessages.ambiguousPublisher();
    }
    if (beanManager != null
        && !beanManager
            .getBeans(
                org.streamrune.core.outbox.OutboxPublisher.class,
                jakarta.enterprise.inject.Any.Literal.INSTANCE)
            .isEmpty()) {
      return org.streamrune.integration.OutboxWiringMessages.qualifiedPublisherOnly();
    }
    return org.streamrune.integration.OutboxWiringMessages.noPublisher();
  }

  /**
   * Whether {@code instance} resolves to a non-null bean. Resolved through a handle that is closed
   * at once: for a {@code @Dependent} producer — the framework's command inbox is one — that
   * destroys the instance this check created, instead of leaving it to live as long as the
   * validator.
   */
  private static boolean resolvesToInstance(Instance<?> instance) {
    if (instance == null || !instance.isResolvable()) {
      return false;
    }
    try (var handle = instance.getHandle()) {
      return handle.get() != null;
    }
  }
}
