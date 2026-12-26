package org.streamrune.integration;

import java.util.Collection;
import org.streamrune.core.CommandBus;
import org.streamrune.core.Internal;

/**
 * The application's {@code CommandBus} bean that wraps the integration's and does not forward
 * {@link CommandBus#supportsIdempotentExecution()}: the dead-letter retry runner cannot replay on
 * it as on the bus it wraps. The Spring integration replays on the wrapped bus and logs {@link
 * #passedBy}; Quarkus and Micronaut refuse the start with {@link #refused} where the runner works
 * under a lease, which needs the capability.
 *
 * @hidden
 */
@Internal
public final class ReplayBus {

  private static final String REMEDY =
      "extend ForwardingCommandBus, or forward supportsIdempotentExecution(),"
          + " sagaFenceStorageIdentity() and execute(command, key) to the bus it wraps";

  private ReplayBus() {}

  /**
   * Whether {@code commandBus} answers that it does not deduplicate by key while the one bus the
   * integration builds does.
   *
   * @param commandBus the bus an injected {@code CommandBus} is
   * @param built the application's {@code VirtualThreadCommandBus} beans
   * @return whether the capability is there and {@code commandBus} hides it
   */
  public static boolean hidesDeduplication(
      CommandBus commandBus, Collection<? extends CommandBus> built) {
    return !commandBus.supportsIdempotentExecution()
        && built.size() == 1
        && built.iterator().next().supportsIdempotentExecution();
  }

  /**
   * The line for a replay on the wrapped bus.
   *
   * @param commandBus the class of the bus that is passed by
   * @return the message
   */
  public static String passedBy(Class<?> commandBus) {
    return "Dead-lettered commands are replayed on the VirtualThreadCommandBus bean and do not pass"
        + " through the preferred CommandBus bean "
        + commandBus.getName()
        + ", whose supportsIdempotentExecution() answers false. To replay them through it, "
        + REMEDY
        + ".";
  }

  /**
   * The refusal of a replay under a lease.
   *
   * @param commandBus the class of the bus the runner would replay on
   * @return the message
   */
  public static String refused(Class<?> commandBus) {
    return "The dead-letter retry runner replays on the CommandBus bean "
        + commandBus.getName()
        + " under a lease, which needs keyed execution, and the bean's"
        + " supportsIdempotentExecution() answers false although the VirtualThreadCommandBus bean"
        + " answers true. In that class, "
        + REMEDY
        + "; or declare a DeadLetterRetryRunner bean of your own, or set"
        + " streamrune.dead-letter.enabled=false.";
  }
}
