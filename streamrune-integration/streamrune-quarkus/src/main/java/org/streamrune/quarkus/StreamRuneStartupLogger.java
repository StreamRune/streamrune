package org.streamrune.quarkus;

import io.quarkus.arc.ClientProxy;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.BeanManager;
import org.eclipse.microprofile.config.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.EventStore;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.projection.Projection;
import org.streamrune.integration.StartupSummary;

/**
 * Logs a single StreamRune startup summary line on {@link StartupEvent} — the Quarkus counterpart
 * of the Spring integration's {@code StreamRuneStartupLogger}.
 *
 * <p>{@code Projections: <n> active} counts the {@link org.streamrune.core.ProjectionConfig}
 * projections the integration runs: not a disabled one, none while auto-discovery is off, and none
 * of a mode whose runner or inline interceptor the application declares itself. The line counts an
 * {@code INLINE} projection registered on the integration's interceptor, also where the application
 * builds its own command bus, which runs it only with that interceptor.
 *
 * <p>{@code Locker: <class>} names the {@link org.streamrune.core.AggregateLocker} bean, which the
 * integration's command bus takes: {@code LocalStripedLocker}, the default, locks inside one
 * instance, {@code PgAdvisoryLocker} across instances; {@code none} without such a bean. A command
 * bus the application builds has the locker the application gives it.
 *
 * <p>Controlled by {@code streamrune.startup-log} (default {@code true}). The flag is checked at
 * runtime so it can be flipped per environment without a rebuild.
 */
@ApplicationScoped
public class StreamRuneStartupLogger {

  private static final Logger LOG = LoggerFactory.getLogger(StreamRuneStartupLogger.class);

  private final StreamRuneQuarkusProperties properties;
  private final Instance<EventStore> eventStore;
  private final Instance<CryptoEngine> cryptoEngine;
  private final Instance<Projection> projections;
  private final Config config;
  private final BeanManager beanManager;

  /**
   * Creates the logger with the configuration and the instances it reports.
   *
   * @param properties the StreamRune configuration
   * @param eventStore the event store
   * @param cryptoEngine the crypto engine, if one exists
   * @param projections the projections of the application
   * @param config the configuration of the application
   * @param beanManager the CDI bean manager
   */
  @jakarta.inject.Inject
  public StreamRuneStartupLogger(
      StreamRuneQuarkusProperties properties,
      Instance<EventStore> eventStore,
      Instance<CryptoEngine> cryptoEngine,
      Instance<Projection> projections,
      Config config,
      BeanManager beanManager) {
    this.properties = properties;
    this.eventStore = eventStore;
    this.cryptoEngine = cryptoEngine;
    this.projections = projections;
    this.config = config;
    this.beanManager = beanManager;
  }

  /**
   * Client-proxy constructor — see {@link StreamRuneConfigValidator#StreamRuneConfigValidator()}
   * for the rationale. Never used for a real instance.
   */
  protected StreamRuneStartupLogger() {
    this.properties = null;
    this.eventStore = null;
    this.cryptoEngine = null;
    this.projections = null;
    this.config = null;
    this.beanManager = null;
  }

  /**
   * Logs the StreamRune banner when the application starts, unless the startup log is off.
   *
   * @param event the startup event
   */
  // public: the observer invoker Arc generates may live in another classloader (see the
  // client-proxy constructor's rationale).
  public void onStart(@Observes StartupEvent event) {
    if (!properties.startupLog()) {
      return;
    }
    String version = getClass().getPackage().getImplementationVersion();
    if (version == null) {
      version = "dev";
    }
    LOG.info(
        "StreamRune v{} | EventStore: {} | Crypto: {} | Locker: {} | Projections: {} active",
        version,
        eventStore.isResolvable() ? "present" : "none",
        cryptoEngine.isResolvable() ? "active" : "none",
        locker(),
        ProjectionProducer.runningProjectionCount(projections, config, beanManager));
  }

  /** The text for the locker bean: none without one. */
  private String locker() {
    Instance<AggregateLocker> lockers = beanManager.createInstance().select(AggregateLocker.class);
    if (lockers.isAmbiguous()) {
      return StartupSummary.SEVERAL_LOCKERS;
    }
    return StartupSummary.locker(lockers.isResolvable() ? ClientProxy.unwrap(lockers.get()) : null);
  }
}
