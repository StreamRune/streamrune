package org.streamrune.quarkus.it;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import org.streamrune.core.CommandNames;

/**
 * The application's command names, in the application scope: Quarkus makes the final {@code
 * CommandNames} proxyable at build time and injects the bean as its one client proxy, so the
 * command bus and the start-up check of the names see the same instance.
 */
public class CommandNamesBean {

  @Produces
  @ApplicationScoped
  CommandNames commandNames() {
    return CommandNames.builder().build();
  }
}
