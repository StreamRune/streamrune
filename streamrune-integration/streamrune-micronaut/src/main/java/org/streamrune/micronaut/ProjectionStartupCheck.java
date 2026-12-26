package org.streamrune.micronaut;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.inject.Singleton;

/**
 * Refuses the start of an application whose discovered projections cannot run as configured: a key
 * of a projection it does not have ({@link ProjectionFactory#requireKnownNames}), or a projection
 * without an {@code OffsetStore} ({@link ProjectionFactory#requireOffsetStore}). It runs with
 * {@link StreamRuneConfigValidator}, before any runner starts.
 */
@Singleton
class ProjectionStartupCheck implements ApplicationEventListener<StartupEvent>, Ordered {

  private final ApplicationContext context;

  ProjectionStartupCheck(ApplicationContext context) {
    this.context = context;
  }

  @Override
  public int getOrder() {
    return 1000;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    ProjectionFactory.requireKnownNames(context);
    ProjectionFactory.requireOffsetStore(context);
  }
}
