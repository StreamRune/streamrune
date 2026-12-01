package org.streamrune.spring;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.streamrune.integration.BackendSelection;

/**
 * The one place the Spring integration reads {@code streamrune.backend}: the beans and conditions
 * that depend on the backend all take the name from here, so they cannot disagree on the default or
 * on which values are valid.
 */
final class BackendName {

  private BackendName() {}

  /**
   * The backend {@code streamrune.backend} names.
   *
   * @param environment the environment the property is read from
   * @return {@code postgres} (the default, when the property is unset or blank) or {@code sqlite}
   * @throws IllegalStateException if the property names no backend
   */
  static String read(Environment environment) {
    return BackendSelection.parse(
        Binder.get(environment).bind(BackendSelection.PROPERTY, String.class).orElse(null));
  }
}
