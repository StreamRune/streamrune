package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.arc.InjectableBean;
import io.quarkus.arc.RemovedBean;
import io.quarkus.arc.impl.ArcContainerImpl;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.eclipse.microprofile.health.Readiness;
import org.junit.jupiter.api.Test;

/**
 * {@link StreamRuneHealthCheck} is a bean only in an application with the Quarkus MicroProfile
 * Health extension. Without the extension Arc must not discover it at all: a discovered bean that
 * nothing uses is removed at build time, and Arc loads every removed bean's types when it starts,
 * which logs a WARN about {@code org.eclipse.microprofile.health.HealthCheck} in an application
 * that does not have it.
 */
class QuarkusHealthCheckDiscoveryTest {

  @Test
  void withoutTheHealthExtensionTheCheckIsNeitherABeanNorARemovedOne() throws Exception {
    try (var arc =
        RealArcTestContainer.bootRemovingUnusedBeans(
            List.of(StreamRuneHealthCheck.class, Readiness.class), Map.of(), Set.of(), false)) {
      assertThat(arc.container().select(StreamRuneHealthCheck.class).isUnsatisfied()).isTrue();
      List<RemovedBean> removed = ((ArcContainerImpl) arc.container()).getRemovedBeans();
      assertThat(removed)
          .as("removed beans, whose types Arc loads when it starts")
          .noneMatch(bean -> bean.getTypes().contains(StreamRuneHealthCheck.class));
    }
  }

  @Test
  void withTheHealthExtensionTheCheckIsASingletonReadinessBean() throws Exception {
    try (var arc =
        RealArcTestContainer.bootRemovingUnusedBeans(
            List.of(StreamRuneHealthCheck.class, Readiness.class),
            Map.of(),
            Set.of(StreamRuneHealthCheck.class),
            true)) {
      var handle =
          arc.container().instance(StreamRuneHealthCheck.class, Readiness.Literal.INSTANCE);
      assertThat(handle.isAvailable()).isTrue();
      InjectableBean<StreamRuneHealthCheck> bean = handle.getBean();
      assertThat(bean.getScope()).isEqualTo(Singleton.class);
      assertThat(handle.get().call().getName()).isEqualTo("streamrune");
    }
  }
}
