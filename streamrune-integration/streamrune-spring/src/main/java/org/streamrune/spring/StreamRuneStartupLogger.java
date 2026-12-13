package org.streamrune.spring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ApplicationContext;

/**
 * Logs a single startup summary line after all StreamRune beans have been initialized. {@code
 * Projections: <n> active} counts the {@link org.streamrune.core.ProjectionConfig} projections the
 * integration runs: not a disabled one, none while auto-discovery is off, and none of a mode whose
 * runner or inline interceptor the application declares itself. The line counts an {@code INLINE}
 * projection registered on the integration's interceptor, also where the application builds its own
 * command bus, which runs it only with that interceptor.
 *
 * <p>{@code EventStore: <backend>} names the backend of {@code streamrune.backend} ({@code
 * postgres} or {@code sqlite}) when the integration builds the event store from it, {@code present}
 * when the application supplies its own {@link org.streamrune.core.EventStoreFactory} or {@link
 * org.streamrune.core.EventStore}, and {@code none} when there is no event store.
 */
public class StreamRuneStartupLogger implements SmartInitializingSingleton {

  private static final Logger LOG = LoggerFactory.getLogger(StreamRuneStartupLogger.class);

  /** The event store bean the integration declares. */
  private static final String EVENT_STORE_BEAN = "eventStore";

  /** The event store factory the integration builds from the backend's stores. */
  private static final String BACKEND_EVENT_STORE_FACTORY_BEAN = "postgresEventStoreFactory";

  private final ApplicationContext ctx;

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
        "StreamRune v{} | EventStore: {} | Crypto: {} | Projections: {} active",
        version,
        eventStoreType,
        crypto,
        ProjectionAutoConfig.runningProjectionCount(ctx));
  }

  /**
   * The backend's name when the event store is the one the integration builds from the backend's
   * stores, {@code present} for an event store the application supplies, {@code none} without one.
   */
  static String eventStoreType(ApplicationContext ctx) {
    if (ctx.getBeanNamesForType(org.streamrune.core.EventStore.class).length == 0) {
      return "none";
    }
    String[] stores =
        ctx.getBeanNamesForType(org.streamrune.core.backend.BackendStores.class, false, false);
    if (stores.length == 1
        && ctx.containsBean(EVENT_STORE_BEAN)
        && ctx.containsBean(BACKEND_EVENT_STORE_FACTORY_BEAN)) {
      return ctx.getBean(stores[0], org.streamrune.core.backend.BackendStores.class).backendName();
    }
    return "present";
  }
}
