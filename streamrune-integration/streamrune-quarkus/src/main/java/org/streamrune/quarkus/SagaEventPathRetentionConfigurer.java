package org.streamrune.quarkus;

import io.quarkus.arc.All;
import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.interceptor.Interceptor;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import org.eclipse.microprofile.config.Config;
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
 * subscription property wins over the builder, the builder over the global property; the
 * per-subscription keys are read from the application's {@code Config} bean. An unreadable value
 * fails startup; a subscription name no runner is bound to fails it later, in {@link
 * SagaParallelismStartupCheck}, once every subscription is built.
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
 * reads empty tables; a store whose saga types cannot be read refuses the start. With {@code
 * streamrune.saga.enabled=false} the process keeps no sagas and runs no check.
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
 * <p>Deliberately not gated on {@code streamrune.saga.compensation-retry-enabled}: the event path
 * has no enable knob of its own, so the guard must not disappear with the sweeper. Mirrors the
 * {@link SagaStateCryptoValidator} startup-hook pattern.
 *
 * <p><b>Startup-order parity.</b> {@link #apply} carries
 * {@code @Priority(Interceptor.Priority.LIBRARY_BEFORE)} on the event parameter, mirroring {@link
 * SagaStateCryptoValidator}. Without a {@code @Priority} (CDI default 2500), with Arc honouring the
 * two runner starters' own priorities ({@link StreamRuneLifecycle#onStart} and {@link
 * SagaCompensationRetryLifecycle#onStart}, both {@code LIBRARY_BEFORE + 100}), this configurer
 * would run DETERMINISTICALLY AFTER them — the event-path key-age guard would land only after the
 * framework-hosted runners had started, so a backlog of events delivered to the saga event path
 * during that window would see the guard still inert. Spring's sibling ({@code
 * SmartInitializingSingleton}) and Micronaut's ({@code Ordered}, the validators' order) both run
 * before their runners start, as this one does.
 */
@ApplicationScoped
public class SagaEventPathRetentionConfigurer {

  private static final Logger logger =
      LoggerFactory.getLogger(SagaEventPathRetentionConfigurer.class);

  private final List<SagaRunner<?>> sagaRunners;
  private final StreamRuneQuarkusProperties properties;
  private final Instance<SubscriptionLeadership> leadership;
  private final Instance<Config> config;
  private final Instance<AppendSignal> appendSignal;
  private final Instance<SagaTimeoutRunner<?>> timeoutRunners;
  private final Instance<SagaStore> sagaStore;
  private final Instance<SagaDeadLetterStore> deadLetterStore;
  private final Instance<EventStore> eventStore;
  private final Instance<BackgroundRelayHealthContributor> relayHealth;

  /**
   * Creates the configurer with the saga runners, the settings and the instances it reads.
   *
   * @param sagaRunners the saga runners of the application
   * @param properties the StreamRune configuration
   * @param leadership the single-active-consumer leadership, if one exists
   * @param config the configuration of the application
   * @param appendSignal the signal that wakes the runner after an append, if one exists
   * @param timeoutRunners the saga timeout runners of the application
   * @param sagaStore the saga store, if one exists
   * @param deadLetterStore the saga dead-letter store, if one exists
   * @param eventStore the event store
   * @param relayHealth the relay health contributor, if one exists
   */
  @jakarta.inject.Inject
  public SagaEventPathRetentionConfigurer(
      @All List<SagaRunner<?>> sagaRunners,
      StreamRuneQuarkusProperties properties,
      Instance<SubscriptionLeadership> leadership,
      Instance<Config> config,
      Instance<AppendSignal> appendSignal,
      @Any Instance<SagaTimeoutRunner<?>> timeoutRunners,
      @Any Instance<SagaStore> sagaStore,
      @Any Instance<SagaDeadLetterStore> deadLetterStore,
      Instance<EventStore> eventStore,
      Instance<BackgroundRelayHealthContributor> relayHealth) {
    this.sagaRunners = sagaRunners;
    this.properties = properties;
    this.leadership = leadership;
    this.config = config;
    this.appendSignal = appendSignal;
    this.timeoutRunners = timeoutRunners;
    this.sagaStore = sagaStore;
    this.deadLetterStore = deadLetterStore;
    this.eventStore = eventStore;
    this.relayHealth = relayHealth;
  }

  /**
   * Client-proxy constructor. A normal-scoped bean needs a non-private no-arg constructor for its
   * client proxy; Quarkus's build step adds one by bytecode transformation, but the module's
   * container-level test ({@code RealArcTestContainer}) runs the raw Arc processor without a
   * transformer, so the bean must be proxyable as written. {@code protected} rather than
   * package-private: the proxy is a generated SUBCLASS that may live in a different classloader (a
   * different runtime package), where only protected access reaches a {@code super()} constructor.
   * Never used for a real instance — the injecting constructor above is the {@code @Inject} one.
   */
  protected SagaEventPathRetentionConfigurer() {
    this.sagaRunners = List.of();
    this.properties = null;
    this.leadership = null;
    this.config = null;
    this.appendSignal = null;
    this.timeoutRunners = null;
    this.sagaStore = null;
    this.deadLetterStore = null;
    this.eventStore = null;
    this.relayHealth = null;
  }

  /**
   * The startup check for sagas of a saga type nothing drives, and its watch registered as the
   * health component {@code saga-types}. It reads every {@code SagaStore} and {@code
   * SagaDeadLetterStore} bean, whatever its qualifiers, and every store a runner uses, each once.
   */
  private void checkSagaTypes(List<SagaTimeoutRunner<?>> timeouts) {
    // Every store, whatever its qualifiers, as the timeout runners are read.
    List<SagaStore> stores = sagaStore.stream().toList();
    List<SagaDeadLetterStore> deadLetters = deadLetterStore.stream().toList();
    SubscriptionLeadership lead = LeadershipInstances.resolve(leadership);
    List<String> otherServiceTypes = properties.saga().otherServiceTypes().orElse(List.of());
    SagaTypeOwnership.requireNoUnclaimedRows(
        sagaRunners, timeouts, stores, deadLetters, lead, otherServiceTypes);
    if (relayHealth != null
        && relayHealth.isResolvable()
        && !(stores.isEmpty() && sagaRunners.isEmpty() && timeouts.isEmpty())) {
      relayHealth
          .get()
          .registerSagaTypeWatch(
              SagaTypeOwnership.watchUnclaimedRows(
                  sagaRunners, timeouts, stores, deadLetters, lead, otherServiceTypes));
    }
  }

  /**
   * Startup observer. {@code public}: the observer invoker Arc generates is a separate class that
   * may live in a different classloader than this bean — as in the module's raw-Arc container test
   * — where package-private access does not reach; the visibility is otherwise inert.
   *
   * <p>{@code @Priority} sits on the EVENT PARAMETER, not the method — see {@code
   * StreamRuneConfigValidator#validate} for why Arc only reads it there.
   *
   * @param event the startup event
   */
  public void apply(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event) {
    SagaTypeOwnership.requireOneRunnerPerSagaType(sagaRunners);
    // Every timeout runner, whatever its qualifiers, as the command-name validators read the buses.
    List<SagaTimeoutRunner<?>> timeouts = timeoutRunners.stream().toList();
    SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas(sagaRunners, timeouts);
    BackgroundStopTimeout.applyDefault(
        timeouts,
        StartupSettings.requireBackgroundStopTimeout(properties.background().stopTimeout()));
    if (properties.saga().enabled()) {
      // The event store's creation applies the schema migration: the stores are read after it.
      if (eventStore.isResolvable()) {
        eventStore.get();
      }
      checkSagaTypes(timeouts);
    }
    SagaLeaseWiring.warnUngatedUnderLeadership(
        sagaRunners, LeadershipInstances.resolve(leadership));
    if (!sagaRunners.isEmpty()) {
      SagaAppendSignal.supply(sagaRunners, AppendSignalInstances.resolve(appendSignal));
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
        org.streamrune.integration.SingleActiveConsumerSetting.enabled(
            properties.subscription().singleActiveConsumer().enabled().orElse(null),
            org.streamrune.integration.BackendSelection.parse(properties.backend()));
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
        sagaRunners,
        SagaParallelismProperties.read(
            SagaParallelismProperties.applicationConfig(config), properties.saga().parallelism()));
  }
}
