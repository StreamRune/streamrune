package org.streamrune.spring;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.core.env.Environment;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.integration.SagaForwardFenceSetting;
import org.streamrune.integration.SingleActiveConsumerSetting;
import org.streamrune.runtime.SagaAppendSignal;
import org.streamrune.runtime.SagaEventPathRetention;
import org.streamrune.runtime.SagaForwardFenceDefault;
import org.streamrune.runtime.SagaLeaseWiring;
import org.streamrune.runtime.SagaParallelismDefault;
import org.streamrune.runtime.SagaRunner;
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
 * <p><b>One runner per saga type.</b> The same hook first refuses two {@link SagaRunner} beans that
 * drive one saga type — one name their sagas declare — over the same {@code SagaStore} ({@link
 * SagaTypeOwnership#requireOneRunnerPerSagaType}): the context does not start, and the message
 * names the saga type and what each runner is built from. Two such runners load and write the same
 * rows, and each takes the replies to the other's commands for its own. One store is one instance,
 * or two instances that keep the same rows ({@code SagaStore.storageIdentity()}: two {@code
 * PostgresSagaStore}s over one {@code DataSource}).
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
 * <p><b>Leadership.</b> With a real {@link SubscriptionLeadership} bean (not the always-leading
 * {@code NOOP}), the same hook logs one WARN per {@link SagaRunner} that carries no lease: its saga
 * type is delivered on every replica ({@code SagaLeaseWiring.warnUngatedUnderLeadership}). The
 * runner is reported, not refused.
 *
 * <p>Runs after all singletons are instantiated so every {@link SagaRunner} bean is visible, and
 * before {@code SmartLifecycle} starts any subscription — the same hook, for the same reason, as
 * {@link SagaStateCryptoValidator}.
 */
public class SagaEventPathRetentionConfigurer implements SmartInitializingSingleton {

  private static final Logger logger =
      LoggerFactory.getLogger(SagaEventPathRetentionConfigurer.class);

  private final ObjectProvider<SagaRunner<?>> sagaRunnerProvider;
  private final StreamRuneProperties properties;
  private final ObjectProvider<SubscriptionLeadership> leadershipProvider;
  private final Environment environment;
  private final ObjectProvider<AppendSignal> appendSignalProvider;

  /**
   * Creates the configurer, which applies the settings described above to the saga runners at
   * startup.
   *
   * @param sagaRunnerProvider the saga runners, if any are registered
   * @param properties the StreamRune settings
   * @param leadershipProvider the subscription leadership, if one is registered
   * @param environment the Spring environment
   * @param appendSignalProvider the append signal, if one is registered
   */
  public SagaEventPathRetentionConfigurer(
      ObjectProvider<SagaRunner<?>> sagaRunnerProvider,
      StreamRuneProperties properties,
      ObjectProvider<SubscriptionLeadership> leadershipProvider,
      Environment environment,
      ObjectProvider<AppendSignal> appendSignalProvider) {
    this.sagaRunnerProvider = sagaRunnerProvider;
    this.properties = properties;
    this.leadershipProvider = leadershipProvider;
    this.environment = environment;
    this.appendSignalProvider = appendSignalProvider;
  }

  @Override
  public void afterSingletonsInstantiated() {
    List<SagaRunner<?>> sagaRunners = sagaRunnerProvider.orderedStream().toList();
    SagaTypeOwnership.requireOneRunnerPerSagaType(sagaRunners);
    SagaLeaseWiring.warnUngatedUnderLeadership(
        sagaRunners, LeadershipBeans.resolve(leadershipProvider));
    if (!sagaRunners.isEmpty()) {
      SagaAppendSignal.supply(sagaRunners, AppendSignalBeans.resolve(appendSignalProvider));
    }
    Duration window = properties.inbox().retentionMaxAge();
    int applied = SagaEventPathRetention.applyDefault(sagaRunners, window);
    if (applied > 0) {
      logger.debug(
          "StreamRune: applied streamrune.inbox.retention-max-age={} as the event-path"
              + " compensation key-age bound on {} SagaRunner bean(s)",
          window,
          applied);
    }
    SagaForwardFenceSetting fence = SagaForwardFenceSetting.parse(properties.saga().forwardFence());
    boolean singleActiveConsumer =
        SingleActiveConsumerSetting.enabled(
            properties.subscription().singleActiveConsumer().enabled(),
            BackendName.read(environment));
    boolean fenceOn = fence.enabled(singleActiveConsumer);
    int fenced = SagaForwardFenceDefault.applyDefault(sagaRunners, fenceOn);
    if (fenced > 0) {
      logger.info(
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
        sagaRunners, SagaParallelismProperties.read(environment, properties));
  }
}
