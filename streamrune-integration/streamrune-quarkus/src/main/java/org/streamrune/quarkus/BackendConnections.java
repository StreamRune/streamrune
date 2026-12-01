package org.streamrune.quarkus;

import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import org.slf4j.Logger;
import org.streamrune.core.backend.BackendStores;

/**
 * Asks the {@link BackendStores} bundle the container created to return the connections it holds
 * for its lifetime ({@link BackendStores#releaseConnections()}). Arc may destroy the application's
 * {@code DataSource} before the singleton context where the bundle closes, so this runs on the
 * shutdown path, after the framework's runners stopped. Shared by {@link StreamRuneLifecycle} and
 * the producers' own before-destroyed observer, which also covers a refused start, where the
 * lifecycle bean may never have been created.
 */
final class BackendConnections {

  private BackendConnections() {}

  /**
   * Returns the bundle's connections if the container has created the bundle. Looked up in its
   * context, so a bundle nothing used is not opened during shutdown; a failure is logged, never
   * thrown, so the rest of the shutdown still runs. The release is idempotent.
   *
   * @param beanManager the container's bean manager
   * @param logger where a failure is logged
   */
  static void releaseIfCreated(BeanManager beanManager, Logger logger) {
    try {
      Bean<?> bean = beanManager.resolve(beanManager.getBeans(BackendStores.class));
      if (bean == null) {
        return;
      }
      if (beanManager.getContext(bean.getScope()).get(bean) instanceof BackendStores stores) {
        stores.releaseConnections();
      }
    } catch (RuntimeException e) {
      logger.warn("StreamRune: failed to return the connections the backend stores hold", e);
    }
  }
}
