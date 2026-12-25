package org.streamrune.micronaut;

import io.micronaut.context.BeanContext;
import io.micronaut.context.BeanRegistration;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.ShutdownEvent;
import io.micronaut.core.order.Ordered;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.InboxRetentionSweeper;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.OutboxRetentionSweeper;
import org.streamrune.runtime.SagaDeadLetterRetentionSweeper;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * Stops what the integration runs while every bean of the application still exists: on {@link
 * ShutdownEvent}, which the context publishes before it destroys the first bean, and after the
 * application's own listeners of that event.
 *
 * <p>The beans' {@code @PreDestroy} methods cannot do it. Micronaut destroys a bean before the
 * beans it declares as required, and orders beans without such a relation by the name of their
 * definition. A connection pool may be closed by a bean nothing requires, as the pools of
 * Micronaut's own JDBC module are by the {@code DatasourceFactory} that made them. That factory
 * goes before {@code org.streamrune}, and the leadership is then left without a connection to give
 * its leases back on. The {@code @PreDestroy} methods stay as the fallback for an event that did
 * not reach this listener, and find nothing left to do after it.
 *
 * <p>Looks at the beans the context holds and creates none.
 */
@Singleton
final class StreamRuneShutdown implements ApplicationEventListener<ShutdownEvent>, Ordered {

  private static final Logger logger = LoggerFactory.getLogger(StreamRuneShutdown.class);

  /**
   * What {@link StreamRuneLifecycle} closes, in its order. Without that bean the application starts
   * these, and the integration still releases the ones it made.
   */
  private static final List<Class<? extends AutoCloseable>> RUNNERS =
      List.of(
          DeadLetterRetryRunner.class,
          DeadLetterRetentionSweeper.class,
          SagaDeadLetterRetentionSweeper.class,
          InboxRetentionSweeper.class,
          OutboxRetentionSweeper.class,
          OutboxPoller.class,
          ScheduledProjectionRunner.class,
          MultiProjectionRunner.class,
          SubscriptionLeadership.class);

  private final BeanContext context;

  StreamRuneShutdown(BeanContext context) {
    this.context = context;
  }

  /**
   * After the listeners of the application. Micronaut sorts by the order of the bean registration,
   * where a listener without an order has 0, and then, keeping ties, by the order of the bean
   * itself, where it has this one: it stays before this listener. Only one that states {@link
   * Ordered#LOWEST_PRECEDENCE} may come later.
   */
  @Override
  public int getOrder() {
    return Ordered.LOWEST_PRECEDENCE;
  }

  @Override
  public void onApplicationEvent(ShutdownEvent event) {
    close(SagaCompensationRetryLifecycle.class, any -> true);
    close(SseEventFeedLifecycle.class, any -> true);
    if (context.getActiveBeanRegistrations(StreamRuneLifecycle.class).isEmpty()) {
      RUNNERS.forEach(runner -> close(runner, StreamRuneShutdown::madeByTheIntegration));
    } else {
      close(StreamRuneLifecycle.class, any -> true);
    }
    close(VirtualThreadCommandBus.class, StreamRuneShutdown::madeByTheIntegration);
    close(AppendSignalLifecycle.class, any -> true);
    // The SQLite backend holds a connection of the pool until its bundle closes.
    forEach(BackendStores.class, any -> true, BackendStores::releaseConnections);
  }

  private <T extends AutoCloseable> void close(
      Class<T> type, Predicate<BeanRegistration<?>> filter) {
    forEach(type, filter, AutoCloseable::close);
  }

  /** Never throws: on Micronaut 5.2 that would end the context's stop with every bean alive. */
  private <T> void forEach(
      Class<T> type, Predicate<BeanRegistration<?>> filter, Step<? super T> step) {
    for (BeanRegistration<T> registration : context.getActiveBeanRegistrations(type)) {
      if (filter.test(registration)) {
        try {
          step.apply(registration.getBean());
        } catch (Exception e) {
          logger.warn("Failed to stop {}", type.getSimpleName(), e);
        }
      }
    }
  }

  private static boolean madeByTheIntegration(BeanRegistration<?> registration) {
    Class<?> factory = registration.getBeanDefinition().getDeclaringType().orElse(null);
    return factory == StreamRuneMicronautModule.class || factory == ProjectionFactory.class;
  }

  @FunctionalInterface
  private interface Step<T> {
    void apply(T bean) throws Exception;
  }
}
