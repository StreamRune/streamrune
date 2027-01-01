package org.streamrune.quarkus;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;

/**
 * Does nothing. Quarkus Dev Services and {@code streamrune.event-store.schema.auto-initialize} work
 * without it.
 *
 * @deprecated nothing in the framework uses this bean; remove what refers to it
 */
@Deprecated(since = "1.1.0", forRemoval = true)
@ApplicationScoped
public class StreamRuneDevServicesConfig {

  /** Creates the bean. Its one observer does nothing. */
  public StreamRuneDevServicesConfig() {}

  /**
   * Does nothing.
   *
   * @param event the startup event
   */
  public void onStartup(@Observes StartupEvent event) {}
}
