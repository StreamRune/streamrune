package org.streamrune.quarkus;

import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.interceptor.Interceptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.Internal;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.integration.InProcessLockerNotice;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.LocalStripedLocker;

/**
 * Logs {@link InProcessLockerNotice} for an application with commands, a single-active-consumer
 * lease and the in-process aggregate locker.
 *
 * @hidden
 */
@Internal
@ApplicationScoped
public class InProcessLockerCheck {

  private static final Logger logger = LoggerFactory.getLogger(InProcessLockerCheck.class);

  private final StreamRuneQuarkusProperties properties;
  private final Instance<DeciderRegistration<?, ?, ?>> registrations;
  private final Instance<SubscriptionLeadership> leadership;
  private final Instance<AggregateLocker> locker;

  /**
   * @param properties the StreamRune configuration
   * @param registrations the application's deciders
   * @param leadership the leadership the integration's runners take
   * @param locker the locker the command bus takes
   */
  @jakarta.inject.Inject
  public InProcessLockerCheck(
      StreamRuneQuarkusProperties properties,
      Instance<DeciderRegistration<?, ?, ?>> registrations,
      Instance<SubscriptionLeadership> leadership,
      Instance<AggregateLocker> locker) {
    this.properties = properties;
    this.registrations = registrations;
    this.leadership = leadership;
    this.locker = locker;
  }

  /**
   * Client-proxy constructor — see {@link StreamRuneConfigValidator#StreamRuneConfigValidator()}
   * for the rationale. Never used for a real instance.
   */
  protected InProcessLockerCheck() {
    this.properties = null;
    this.registrations = null;
    this.leadership = null;
    this.locker = null;
  }

  /**
   * Startup observer. {@code public} for the cross-classloader reason given on {@link
   * StreamRuneConfigValidator#validate}.
   *
   * @param event the Quarkus startup event
   */
  public void check(@Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event) {
    if (registrations.isUnsatisfied() || !leadership.isResolvable() || !locker.isResolvable()) {
      return;
    }
    InProcessLockerNotice.log(
        properties.subscription().singleActiveConsumer().enabled().orElse(null),
        leadership.get(),
        locker.get() instanceof LocalStripedLocker,
        logger);
  }
}
