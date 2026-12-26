package org.streamrune.quarkus;

import jakarta.enterprise.inject.Instance;
import java.util.stream.Collectors;

/** The bean of a type of which the integration takes one, and an application may declare none. */
final class OneBean {

  private OneBean() {}

  /**
   * The bean the container chooses.
   *
   * @param instance the beans of the type
   * @param type the bean type, for the message
   * @param <T> the bean type
   * @return the bean, or {@code null} when there is none
   * @throws IllegalStateException when there are several and the container cannot choose; the
   *     message names them and what to do
   */
  static <T> T orNull(Instance<T> instance, Class<T> type) {
    if (instance.isUnsatisfied()) {
      return null;
    }
    if (instance.isAmbiguous()) {
      throw new IllegalStateException(
          "Several "
              + type.getSimpleName()
              + " beans are @Default and StreamRune takes one: "
              + instance
                  .handlesStream()
                  .map(handle -> LeadershipInstances.describe(handle.getBean()))
                  .collect(Collectors.joining(", "))
              + ". Keep one of them @Default and give every other one a qualifier of its own, or"
              + " make one an @Alternative with a @Priority.");
    }
    return instance.get();
  }
}
