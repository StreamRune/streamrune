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
 */
public class StreamRuneStartupLogger implements SmartInitializingSingleton {

  private static final Logger LOG = LoggerFactory.getLogger(StreamRuneStartupLogger.class);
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

    String eventStoreType = ctx.containsBean("eventStore") ? "postgres" : "none";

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
}
