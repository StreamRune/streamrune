package org.streamrune.spring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.ApplicationContext;
import org.streamrune.core.AggregateLocker;
import org.streamrune.integration.StartupSummary;

/**
 * Logs a single startup summary line after all StreamRune beans have been initialized. {@code
 * Projections: <n> active} counts the {@link org.streamrune.core.ProjectionConfig} projections the
 * integration runs: not a disabled one, none while auto-discovery is off, and none of a mode whose
 * runner or inline interceptor the application declares itself. The line counts an {@code INLINE}
 * projection registered on the integration's interceptor, also where the application builds its own
 * command bus, which runs it only with that interceptor.
 *
 * <p>{@code Locker: <class>} names the {@link org.streamrune.core.AggregateLocker} bean, which the
 * integration's command bus takes: {@code LocalStripedLocker}, the default, locks inside one
 * instance, {@code PgAdvisoryLocker} across instances; {@code none} without such a bean. A command
 * bus the application builds has the locker the application gives it.
 *
 * <p>{@code EventStore: <backend>} names the backend of {@code streamrune.backend} ({@code
 * postgres} or {@code sqlite}) when the event store and its factory are the beans {@link
 * StreamRuneAutoConfiguration} declares, read from their bean definitions; {@code present} for any
 * other event store, one the application supplies as an {@link
 * org.streamrune.core.EventStoreFactory} or an {@link org.streamrune.core.EventStore} under any
 * bean name, and one whose bean definition does not name the configuration that declares it (an
 * ahead-of-time processed context may leave it out); {@code none} when there is no event store.
 */
public class StreamRuneStartupLogger implements SmartInitializingSingleton {

  private static final Logger LOG = LoggerFactory.getLogger(StreamRuneStartupLogger.class);

  /** The event store bean the integration declares. */
  private static final String EVENT_STORE_BEAN = "eventStore";

  /** The event store factory the integration builds from the backend's stores. */
  private static final String BACKEND_EVENT_STORE_FACTORY_BEAN = "postgresEventStoreFactory";

  private final ApplicationContext ctx;

  /**
   * Creates the logger of the startup summary.
   *
   * @param ctx the application context
   */
  public StreamRuneStartupLogger(ApplicationContext ctx) {
    this.ctx = ctx;
  }

  @Override
  public void afterSingletonsInstantiated() {
    String version = getClass().getPackage().getImplementationVersion();
    if (version == null) {
      version = "dev";
    }

    String eventStoreType = eventStoreType(ctx);

    // Count bean definitions instead of fetching the bean: getBean threw on two
    // engines (and on a lazy engine that failed to create), and the swallowed exception logged
    // "none" for an application with encryption configured. It also instantiated a lazy bean just
    // to log a line.
    String crypto =
        ctx.getBeanNamesForType(org.streamrune.core.crypto.CryptoEngine.class).length > 0
            ? "active"
            : "none";

    LOG.info(
        "StreamRune v{} | EventStore: {} | Crypto: {} | Locker: {} | Projections: {} active",
        version,
        eventStoreType,
        crypto,
        locker(ctx),
        ProjectionAutoConfig.runningProjectionCount(ctx));
  }

  /** The text for the locker bean: none without one. */
  private static String locker(ApplicationContext ctx) {
    AggregateLocker locker = ctx.getBeanProvider(AggregateLocker.class).getIfUnique();
    return locker == null && ctx.getBeanNamesForType(AggregateLocker.class).length > 1
        ? StartupSummary.SEVERAL_LOCKERS
        : StartupSummary.locker(locker);
  }

  /**
   * The backend's name when the event store and its factory are the beans the integration declares,
   * {@code present} for any other event store, {@code none} without one.
   */
  static String eventStoreType(ApplicationContext ctx) {
    if (ctx.getBeanNamesForType(org.streamrune.core.EventStore.class).length == 0) {
      return "none";
    }
    String[] stores =
        ctx.getBeanNamesForType(org.streamrune.core.backend.BackendStores.class, false, false);
    if (stores.length == 1
        && declaredByTheIntegration(ctx, EVENT_STORE_BEAN)
        && declaredByTheIntegration(ctx, BACKEND_EVENT_STORE_FACTORY_BEAN)) {
      return ctx.getBean(stores[0], org.streamrune.core.backend.BackendStores.class).backendName();
    }
    return "present";
  }

  /**
   * Whether the bean definition named {@code beanName} is a bean method of {@link
   * StreamRuneAutoConfiguration}: an application bean under the same name is not.
   */
  private static boolean declaredByTheIntegration(ApplicationContext ctx, String beanName) {
    return ctx.getAutowireCapableBeanFactory() instanceof ConfigurableListableBeanFactory factory
        && factory.containsBeanDefinition(beanName)
        && StreamRuneAutoConfiguration.class
            .getName()
            .equals(factory.getBeanDefinition(beanName).getFactoryBeanName());
  }
}
