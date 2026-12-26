package org.streamrune.spring;

import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;

/**
 * Validates StreamRune configuration at startup and throws {@link IllegalStateException} with a
 * clear message when the configuration is invalid.
 */
public class StreamRuneConfigValidator implements SmartInitializingSingleton {
  private static final org.slf4j.Logger logger =
      org.slf4j.LoggerFactory.getLogger(StreamRuneConfigValidator.class);

  private final StreamRuneProperties properties;
  private final ApplicationContext ctx;
  private final Environment env;

  public StreamRuneConfigValidator(
      StreamRuneProperties properties, ApplicationContext ctx, Environment env) {
    this.properties = properties;
    this.ctx = ctx;
    this.env = env;
  }

  @Override
  public void afterSingletonsInstantiated() {
    // First, so every later check reads the value the operator meant: a misspelled name Spring
    // would ignore, a duration without its unit Spring would read as milliseconds, a switch Spring
    // would bind one way while a bean condition reads it the other (ConfigurationSpellingCheck).
    org.streamrune.integration.ConfigurationSpelling.refuse(
        ConfigurationSpellingCheck.problems(env));
    // Every application, also one that builds its own command bus: a JVM that runs the Graal JIT,
    // which is not reliable with StreamRune, refuses to start (the bus builder runs the same
    // check).
    org.streamrune.runtime.GraalJitGuard.check(properties.jvm().allowGraalJit());
    org.streamrune.runtime.JdkUpdateCheck.warnIfAffected();
    int snapshotN =
        env.getProperty(
            "streamrune.snapshot-every-n-events", Integer.class, properties.snapshotEveryNEvents());
    if (snapshotN <= 0) {
      throw new IllegalStateException(
          "streamrune.snapshot-every-n-events must be > 0, got: " + snapshotN);
    }
    // streamrune.lock-timeout is handed verbatim to whichever AggregateLocker is wired
    // and nothing on the wiring path rejects it (VirtualThreadCommandBus.Builder takes it as-is).
    // A NEGATIVE value would therefore mean two different things: LocalStripedLocker (the
    // auto-configured default) does tryLock(negativeMillis) — one attempt, no wait — while
    // PgAdvisoryLocker (the documented multi-replica upgrade) would substitute a 30s default
    // and BLOCK. Moving to multi-replica would silently change the behaviour of an unchanged
    // config.
    // The frozen rule is "zero means do not wait; a negative duration is never a valid StreamRune
    // value", and the operator must learn it at startup rather than under contention.
    // Read from the bound properties, not the Environment: the bound value is the one that actually
    // reaches the command bus, and Environment#getProperty(String, Class) cannot convert the
    // compact duration form ("5s") that the property binder accepts.
    //
    // The rule covers the (0ms, 1ms) band too, which a negative check alone lets through. Spring's
    // DurationStyle accepts "500us"/"500ns"; the value is positive, so a negative check passes it,
    // and PgAdvisoryLocker would turn it into lock_timeout = '0ms' — PostgreSQL's spelling of
    // DISABLED, i.e. wait forever — while LocalStripedLocker on the same value makes a single
    // attempt. Delegated to AggregateLocker#requireValidTimeout so the five enforcement points (two
    // lockers, three boot validators) share ONE rule and ONE message and cannot drift apart the way
    // the negative arm's three hand-copied checks could; the IAE is translated to the
    // IllegalStateException this validator contracts to throw.
    java.time.Duration lockTimeout = properties.lockTimeout();
    try {
      org.streamrune.core.AggregateLocker.requireValidTimeout(
          lockTimeout, "streamrune.lock-timeout");
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(e.getMessage(), e);
    }
    org.streamrune.integration.StartupSettings.requireLagThreshold(
        properties.subscription().health().lagThreshold());
    // Only while the discovery that reads the keys is there.
    if (ctx.getBeanNamesForType(ProjectionAutoConfig.class).length > 0) {
      ProjectionNameProperties.check(
          env,
          () ->
              ProjectionAutoConfig.declaredNames(
                  ctx.getBeansOfType(org.streamrune.core.projection.Projection.class).values()));
    }
    // streamrune.subscription.listen-notify.*, read here as on Quarkus and Micronaut: the append
    // signal that reads both keys is a lazy bean, built only when something waits on it.
    ListenNotifyProperties.minInterval(env);
    try {
      org.streamrune.integration.ListenNotifySetting.enabled(
          env.getProperty(org.streamrune.integration.ListenNotifySetting.PROPERTY));
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(e.getMessage(), e);
    }
    // Read again here: the condition that reads it first is evaluated in a servlet web application
    // only, and a value it cannot read is refused in every application.
    try {
      org.streamrune.integration.AuthorizationExceptionMapping.enabled(
          env.getProperty(org.streamrune.integration.AuthorizationExceptionMapping.PROPERTY));
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(e.getMessage(), e);
    }
    boolean outboxEnabled =
        env.getProperty("streamrune.outbox.enabled", Boolean.class, properties.outbox().enabled());
    if (outboxEnabled) {
      if (ctx.getBeanNamesForType(org.streamrune.core.outbox.OutboxStore.class).length == 0) {
        throw new IllegalStateException(org.streamrune.integration.OutboxWiringMessages.noStore());
      }
      // The framework's poller is conditional on an OutboxPublisher bean, so without one the
      // entries the event store writes would stay PENDING with nothing relaying them and health
      // UP. An application poller brings its own publisher.
      if (ctx.getBeanNamesForType(org.streamrune.core.outbox.OutboxPublisher.class).length == 0
          && ctx.getBeanNamesForType(org.streamrune.runtime.OutboxPoller.class).length == 0) {
        throw new IllegalStateException(
            org.streamrune.integration.OutboxWiringMessages.noPublisher());
      }
    }
    // The saga dead-letter-retention <= inbox-retention invariant is a
    // REPLAY-safety invariant — it protects SagaDeadLetterReplayer, not the compensation-retry
    // sweeper — so it MUST be validated whenever saga dead-letter replay support is configured (a
    // SagaDeadLetterStore bean is present), independent of
    // streamrune.saga.compensation-retry-enabled (the SagaCompensationRetryLifecycle bean, the
    // only other place this fires, has no condition on that knob, which only switches its
    // sweepers to sampling-only). Validating here keeps the fail-fast
    // independent of that lifecycle bean, which exists only when streamrune.saga.enabled is on and
    // SagaRunner and SagaStore beans are present, so a deployment with replay support but without
    // those beans still fails fast.
    //
    // But the documented saga kill switch disarms it, identically on all three frameworks.
    // Gating on bean PRESENCE alone was only accidentally correct here: the framework's own
    // sagaDeadLetterStore is @ConditionalOnProperty(streamrune.saga.enabled), yet a USER-supplied
    // SagaDeadLetterStore bean (custom schema/store, left wired while sagas are switched off) still
    // satisfies the gate and re-armed a replay invariant for a replayer that can never run.
    boolean sagaEnabled =
        env.getProperty("streamrune.saga.enabled", Boolean.class, properties.saga().enabled());
    if (sagaEnabled
        && !ctx.getBeansOfType(org.streamrune.core.saga.SagaDeadLetterStore.class).isEmpty()) {
      org.streamrune.integration.SagaRetentionValidator.validateDeadLetterRetention(
          properties.saga().deadLetterRetentionMaxAge(), properties.inbox().retentionMaxAge());
    }
    // The command-side twin: a keyed dead-letter entry must not outlive the inbox row that
    // deduplicates its replay. Checked whenever both stores exist — not only when the automatic
    // retry is on, because streamrune.dead-letter.enabled switches only that retry, and an
    // operator's retry of a retained entry is exactly the replay that would miss the inbox.
    if (!ctx.getBeansOfType(org.streamrune.core.CommandInbox.class).isEmpty()
        && !ctx.getBeansOfType(org.streamrune.core.DeadLetterQueue.class).isEmpty()) {
      org.streamrune.integration.CommandDeadLetterRetentionValidator.validate(
          properties.deadLetter().retentionMaxAge(), properties.inbox().retentionMaxAge());
    }
    if (ctx.getBeanNamesForType(org.streamrune.runtime.DeciderRegistration.class).length > 0) {
      org.streamrune.integration.InProcessLockerNotice.log(
          env.getProperty(org.streamrune.integration.SingleActiveConsumerSetting.PROPERTY),
          ctx.getBeanProvider(org.streamrune.core.subscription.SubscriptionLeadership.class)
              .getIfUnique(),
          ctx.getBeanProvider(org.streamrune.core.AggregateLocker.class).getIfUnique()
              instanceof org.streamrune.runtime.LocalStripedLocker,
          logger);
    }
  }
}
