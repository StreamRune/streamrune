package org.streamrune.integration;

import org.streamrune.core.AggregateLocker;
import org.streamrune.core.Internal;

/**
 * What the startup line of Spring, Quarkus and Micronaut says alike.
 *
 * @hidden
 */
@Internal
public final class StartupSummary {

  /**
   * The text after {@code Locker:} for several lockers of which the container prefers none: no
   * component of the integration takes one of them. Only a Spring Boot application that builds its
   * own command bus runs with such beans, and only that bus knows its locker.
   */
  public static final String SEVERAL_LOCKERS = "several beans, none preferred";

  private StartupSummary() {}

  /**
   * The text after {@code Locker:}: how the command bus keeps two commands on one aggregate apart.
   *
   * @param locker the locker the command bus takes, {@code null} for an application without a
   *     decider or a locker
   * @return the simple name of the locker's class, {@code LocalStripedLocker} for the default one,
   *     which locks inside one instance; {@code none} for {@code null}
   */
  public static String locker(AggregateLocker locker) {
    if (locker == null) {
      return "none";
    }
    String name = locker.getClass().getSimpleName();
    return name.isEmpty() ? locker.getClass().getName() : name;
  }
}
