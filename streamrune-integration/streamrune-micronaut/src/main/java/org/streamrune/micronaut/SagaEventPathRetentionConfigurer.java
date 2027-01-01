package org.streamrune.micronaut;

import io.micronaut.context.BeanProvider;
import io.micronaut.context.annotation.Property;
import io.micronaut.context.env.Environment;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.annotation.Nullable;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.integration.SagaForwardFenceSetting;
import org.streamrune.integration.StartupSettings;
import org.streamrune.runtime.BackgroundRelayHealthContributor;
import org.streamrune.runtime.BackgroundStopTimeout;
import org.streamrune.runtime.SagaAppendSignal;
import org.streamrune.runtime.SagaEventPathRetention;
import org.streamrune.runtime.SagaForwardFenceDefault;
import org.streamrune.runtime.SagaLeaseWiring;
import org.streamrune.runtime.SagaParallelismDefault;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.SagaTypeOwnership;

/**
 * Supplies {@code streamrune.inbox.retention-max-age} to every application {@link SagaRunner}
 * bean's <b>event-path</b> key-age guard.
 *
 * <p>Every other consumer of that window is configured for you — {@code
 * SagaCompensationRetrySweeper} by {@link SagaCompensationRetryLifecycle} — but a {@code
 * SagaRunner} is application-constructed, so before this configurer a deployment that set the
 * property got the guard on the sweeper and NOT on the event path: the only re-driver with no
 * leadership gate, running on every replica, and therefore the likeliest of the four to fire.
 *
 * <p>An application that named {@code SagaRunner.Builder.inboxRetentionMaxAge} itself keeps its
 * value — including a deliberate zero/negative "leave the guard off".
 *
 * <p><b>One runner per saga type.</b> The same startup hook first refuses two {@link SagaRunner}
 * beans that drive one saga type — one name their sagas declare — over the same {@code SagaStore}
 * ({@link SagaTypeOwnership#requireOneRunnerPerSagaType}): the application does not start, and the
 * message names the saga type and what each runner is built from. Two such runners load and write
 * the same rows, and each takes the replies to the other's commands for its own. One store is one
 * instance, or two instances that keep the same rows ({@code SagaStore.storageIdentity()}: two
 * {@code PostgresSagaStore}s over one {@code DataSource}).
 *
 * <p><b>Forward fence.</b> The same hook applies {@code streamrune.saga.forward-fence} to every
 * runner whose builder named no forward fence ({@link SagaForwardFenceDefault}): {@code on} and
 * {@code off} as written, {@code auto} (the default) as {@code
 * streamrune.subscription.single-active-consumer.enabled} says. A runner that named its fence keeps
 * it. An unknown value fails startup.
 *
 * <p><b>Parallelism.</b> The same hook applies {@code streamrune.saga.parallelism} and {@code
 * streamrune.saga.subscriptions.<name>.parallelism} ({@link SagaParallelismDefault}): the
 * subscription property wins over the builder, the builder over the global property. An unreadable
 * value fails startup; a subscription name no runner is bound to fails it later, in {@link
 * SagaParallelismStartupCheck}, once every subscription is built.
 *
 * <p><b>Append signal.</b> The same hook hands the {@link AppendSignal} bean to every runner
 * ({@link SagaAppendSignal}), so a saga's polling subscription that names no signal itself is woken
 * by an append: on SQLite through the database file's signal, on PostgreSQL through the event
 * store's {@code NOTIFY} unless {@code streamrune.subscription.listen-notify.enabled=false}.
 *
 * <p><b>Stop timeout.</b> The same hook applies {@code streamrune.background.stop-timeout} to every
 * {@code SagaTimeoutRunner} bean whose builder names no stop timeout ({@link
 * BackgroundStopTimeout#applyDefault}).
 *
 * <p><b>Saga types nobody drives.</b> The same hook refuses a start while the saga stores hold
 * sagas that are not over, or saga dead letters, of a saga type no {@link SagaRunner} bean drives
 * ({@link SagaTypeOwnership#requireNoUnclaimedRows}), unless {@code
 * streamrune.saga.other-service-types} lists the type or another process holds its lease live, and
 * reports a {@code SagaTimeoutRunner} bean of a saga type no {@code SagaRunner} bean drives. It
 * reads the stores after the schema migration: it obtains the {@link EventStore} bean first, whose
 * creation applies the migration of the selected backend, so a first start on a fresh database
 * reads empty tables; a store whose saga types cannot be read refuses the start. The report sees
 * the {@code SagaTimeoutRunner} beans Micronaut injects into a {@code List}: beans of a factory or
 * a {@code @Singleton} class, not runtime singletons registered with {@code registerSingleton}.
 * With {@code streamrune.saga.enabled=false} the process keeps no sagas and runs no check. After
 * the check passes, the hook registers the watch over the same rows as the health component {@code
 * saga-types} ({@link SagaTypeOwnership#watchUnclaimedRows}).
 *
 * <p><b>Leadership.</b> With a real {@link SubscriptionLeadership} bean (not the always-leading
 * {@code NOOP}), the same hook logs one WARN per {@link SagaRunner} that carries no lease: its saga
 * type is delivered on every replica ({@code SagaLeaseWiring.warnUngatedUnderLeadership}). The
 * runner is reported, not refused.
 *
 * <p>Deliberately not gated on {@code streamrune.saga.compensation-retry-enabled}: the event path
 * has no enable knob of its own, so the guard must not disappear with the sweeper. Mirrors the
 * {@link SagaStateCryptoValidator} startup-hook pattern, its order included: the hook runs with the
 * startup validators, ahead of the listeners that start the integration's runners and sweepers.
 */
@Singleton
public class SagaEventPathRetentionConfigurer
    implements ApplicationEventListener<StartupEvent>, Ordered {

  private static final Logger LOG = LoggerFactory.getLogger(SagaEventPathRetentionConfigurer.class);

  private final List<SagaRunner<?>> sagaRunners;
  private final StreamRuneMicronautProperties properties;
  private final SubscriptionLeadership leadership;
  private final Environment environment;
  // Resolved when there is a runner to hand it to: creating it opens the backend's stores.
  private final BeanProvider<AppendSignal> appendSignal;
  private final List<SagaTimeoutRunner<?>> timeoutRunners;
  private final BeanProvider<SagaStore> sagaStore;
  private final BeanProvider<SagaDeadLetterStore> deadLetterStore;
  private final List<String> otherServiceTypes;
  private final BeanProvider<EventStore> eventStore;
  private final BeanProvider<BackgroundRelayHealthContributor> relayHealth;
  private Duration stopTimeout = StartupSettings.BACKGROUND_STOP_TIMEOUT_DEFAULT;

  /**
   * Creates the configurer with the runners, the stores and the settings it reads.
   *
   * @param sagaRunners the saga runners of the application
   * @param properties the StreamRune configuration
   * @param leadership the single-active-consumer leadership, if one exists
   * @param environment the Micronaut environment
   * @param appendSignal the signal that wakes the runner after an append, if one exists
   * @param timeoutRunners the saga timeout runners of the application
   * @param sagaStore the saga store, if one exists
   * @param deadLetterStore the saga dead-letter store, if one exists
   * @param otherServiceTypes the saga types another service drives over the same database
   * @param eventStore the event store
   * @param relayHealth the relay health contributor, if one exists
   */
  public SagaEventPathRetentionConfigurer(
      List<SagaRunner<?>> sagaRunners,
      StreamRuneMicronautProperties properties,
      @Nullable SubscriptionLeadership leadership,
      Environment environment,
      BeanProvider<AppendSignal> appendSignal,
      List<SagaTimeoutRunner<?>> timeoutRunners,
      BeanProvider<SagaStore> sagaStore,
      BeanProvider<SagaDeadLetterStore> deadLetterStore,
      @Nullable @Property(name = "streamrune.saga.other-service-types")
          List<String> otherServiceTypes,
      BeanProvider<EventStore> eventStore,
      BeanProvider<BackgroundRelayHealthContributor> relayHealth) {
    this.sagaRunners = sagaRunners;
    this.properties = properties;
    this.environment = environment;
    this.appendSignal = appendSignal;
    this.leadership = leadership != null ? leadership : SubscriptionLeadership.NOOP;
    this.timeoutRunners = timeoutRunners != null ? timeoutRunners : List.of();
    this.sagaStore = sagaStore;
    this.deadLetterStore = deadLetterStore;
    this.otherServiceTypes = otherServiceTypes != null ? otherServiceTypes : List.of();
    this.eventStore = eventStore;
    this.relayHealth = relayHealth;
  }

  /** What a stop of a {@link SagaTimeoutRunner} waits that names no stop timeout itself. */
  @Inject
  void stopTimeout(
      @Property(name = StartupSettings.BACKGROUND_STOP_TIMEOUT, defaultValue = "30s")
          Duration stopTimeout) {
    this.stopTimeout = stopTimeout;
  }

  // The validators' tier: a lower value than the listeners that start the integration's runners
  // and sweepers (1100), so an application this hook refuses has started none of them, and a
  // sweeper never runs before its runner has the configured window.
  @Override
  public int getOrder() {
    return 1000;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    apply(sagaRunners);
  }

  /**
   * The startup check for sagas of a saga type nothing drives, and its watch registered as the
   * health component {@code saga-types}. With two {@code SagaStore} beans and none primary the
   * check cannot tell which one to read: it is skipped with a WARN.
   */
  private void checkSagaTypes(List<SagaRunner<?>> runners) {
    List<SagaStore> stores = sagaStore.stream().toList();
    List<SagaDeadLetterStore> deadLetters =
        deadLetterStore != null ? deadLetterStore.stream().toList() : List.of();
    SagaTypeOwnership.requireNoUnclaimedRows(
        runners, timeoutRunners, stores, deadLetters, leadership, otherServiceTypes);
    if (relayHealth != null
        && relayHealth.isUnique()
        && !(stores.isEmpty() && runners.isEmpty() && timeoutRunners.isEmpty())) {
      relayHealth
          .get()
          .registerSagaTypeWatch(
              SagaTypeOwnership.watchUnclaimedRows(
                  runners, timeoutRunners, stores, deadLetters, leadership, otherServiceTypes));
    }
  }

  /**
   * Package-private seam: refuses two of {@code runners} that share a saga type and a store, and a
   * start while the saga stores hold sagas or saga dead letters of a saga type none of them drives,
   * then applies the configured window and forward fence to them.
   */
  void apply(List<SagaRunner<?>> runners) {
    SagaTypeOwnership.requireOneRunnerPerSagaType(runners);
    SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas(runners, timeoutRunners);
    BackgroundStopTimeout.applyDefault(
        timeoutRunners, StartupSettings.requireBackgroundStopTimeout(stopTimeout));
    if (properties.sagaEnabled() && sagaStore != null) {
      // The event store's creation applies the schema migration: the stores are read after it.
      if (eventStore != null) {
        eventStore.orElse(null);
      }
      checkSagaTypes(runners);
    }
    SagaLeaseWiring.warnUngatedUnderLeadership(runners, leadership);
    if (!runners.isEmpty()) {
      SagaAppendSignal.supply(runners, appendSignal.orElse(AppendSignal.NOOP));
    }
    Duration window = properties.inboxRetentionMaxAge();
    int applied = SagaEventPathRetention.applyDefault(runners, window);
    if (applied > 0) {
      LOG.debug(
          "StreamRune: applied streamrune.inbox.retention-max-age={} as the event-path"
              + " compensation key-age bound on {} SagaRunner bean(s)",
          window,
          applied);
    }
    SagaForwardFenceSetting fence = SagaForwardFenceSetting.parse(properties.sagaForwardFence());
    boolean singleActiveConsumer =
        org.streamrune.integration.SingleActiveConsumerSetting.enabled(
            properties.subscriptionSingleActiveConsumerEnabled(),
            org.streamrune.integration.BackendSelection.parse(properties.backend()));
    boolean fenceOn = fence.enabled(singleActiveConsumer);
    int fenced = SagaForwardFenceDefault.applyDefault(runners, fenceOn);
    if (fenced > 0) {
      LOG.info(
          "StreamRune: saga forward fence {} on {} SagaRunner bean(s) that name none themselves"
              + " (streamrune.saga.forward-fence={}{})",
          fenceOn ? "on" : "off",
          fenced,
          fence.name().toLowerCase(Locale.ROOT),
          fence == SagaForwardFenceSetting.AUTO
              ? ", following streamrune.subscription.single-active-consumer.enabled="
                  + singleActiveConsumer
              : "");
    }
    SagaParallelismDefault.apply(
        runners, SagaParallelismProperties.read(environment, properties.sagaParallelism()));
  }
}
