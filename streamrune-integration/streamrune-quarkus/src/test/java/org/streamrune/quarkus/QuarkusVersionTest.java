package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.arc.Arc;
import io.quarkus.arc.deployment.BeanArchiveProcessor;
import io.quarkus.runtime.Quarkus;
import io.quarkus.security.runtime.SecurityIdentityAssociation;
import io.quarkus.smallrye.health.runtime.SmallRyeHealthRecorder;
import io.quarkus.test.QuarkusExtensionTest;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.vertx.runtime.VertxProducer;
import org.jboss.resteasy.reactive.server.core.Deployment;
import org.jboss.resteasy.reactive.server.processor.ResteasyReactiveDeploymentManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The tests of this module run on the Quarkus version the build names, every Quarkus module alike.
 * The {@code quarkus-4} CI job claims "the Quarkus integration works on Quarkus 4", and that claim
 * is only worth its name if {@code -PquarkusTestVersion} cannot quietly run them on Quarkus 3, or
 * on a mix of the two. The build passes the version, so the test runs through Gradle.
 */
class QuarkusVersionTest {

  private static final String EXPECTED = System.getProperty("expected-quarkus-version");

  @ParameterizedTest
  @ValueSource(
      classes = {
        Quarkus.class,
        Arc.class,
        VertxProducer.class,
        SecurityIdentityAssociation.class,
        SmallRyeHealthRecorder.class,
        Deployment.class,
        ResteasyReactiveDeploymentManager.class,
        BeanArchiveProcessor.class,
        QuarkusTest.class,
        QuarkusExtensionTest.class
      })
  void everyQuarkusModuleIsAtTheVersionTheBuildNames(Class<?> type) {
    assertThat(EXPECTED).as("the version the Gradle build passes").isNotBlank();
    assertThat(type.getProtectionDomain().getCodeSource().getLocation().getPath())
        .endsWith("-" + EXPECTED + ".jar");
  }
}
