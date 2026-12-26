package org.streamrune.micronaut;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.context.exceptions.NonUniqueBeanException;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.EventStore;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.integration.StartupSummary;
import org.streamrune.runtime.DeciderRegistration;

/**
 * Logs a single StreamRune startup summary line on {@link StartupEvent} — the Micronaut counterpart
 * of the Spring integration's {@code StreamRuneStartupLogger}.
 *
 * <p>{@code Projections: <n> active} counts the {@link org.streamrune.core.ProjectionConfig}
 * projections the integration runs: not a disabled one, none while auto-discovery is off, none of a
 * mode whose runner or inline interceptor the application declares itself, and no {@code
 * CONTINUOUS} or {@code SCHEDULED} one with {@code streamrune.runner-lifecycle-enabled=false},
 * which leaves the runners unstarted. The line counts an {@code INLINE} projection registered on
 * the integration's interceptor, also where the application builds its own command bus, which runs
 * it only with that interceptor.
 *
 * <p>{@code Locker: <class>} names the {@link org.streamrune.core.AggregateLocker} the command bus
 * takes: {@code LocalStripedLocker}, the default, locks inside one instance, {@code
 * PgAdvisoryLocker} across instances; {@code none} without a decider.
 *
 * <p>Disabled with {@code streamrune.startup-log=false}. The event store and crypto checks use bean
 * definitions. The projection count evaluates the projection factory's bean conditions, which read
 * each projection bean's configuration from its declared type, creating only a bean whose type does
 * not show it.
 */
@Singleton
@Requires(property = "streamrune.startup-log", notEquals = "false")
public class StreamRuneStartupLogger implements ApplicationEventListener<StartupEvent> {

  private static final Logger LOG = LoggerFactory.getLogger(StreamRuneStartupLogger.class);

  private final ApplicationContext ctx;

  /**
   * Creates the startup logger.
   *
   * @param ctx the application context used for bean presence checks
   */
  public StreamRuneStartupLogger(ApplicationContext ctx) {
    this.ctx = ctx;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    String version = getClass().getPackage().getImplementationVersion();
    if (version == null) {
      version = "dev";
    }
    LOG.info(
        "StreamRune v{} | EventStore: {} | Crypto: {} | Locker: {} | Projections: {} active",
        version,
        ctx.containsBean(EventStore.class) ? "present" : "none",
        ctx.containsBean(CryptoEngine.class) ? "active" : "none",
        StartupSummary.locker(locker()),
        ProjectionFactory.runningProjectionCount(ctx));
  }

  /**
   * The locker the command bus takes; {@code null} without a decider, without a locker or with
   * several of which none is primary.
   */
  private AggregateLocker locker() {
    if (!ctx.containsBean(DeciderRegistration.class)) {
      return null;
    }
    try {
      return ctx.findBean(AggregateLocker.class).orElse(null);
    } catch (NonUniqueBeanException _) {
      return null;
    }
  }
}
