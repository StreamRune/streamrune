package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.agroal.runtime.DataSources;
import io.quarkus.arc.Arc;
import io.quarkus.runtime.Quarkus;
import io.quarkus.smallrye.health.runtime.SmallRyeHealthRecorder;
import io.quarkus.test.junit.QuarkusTest;
import org.jboss.resteasy.reactive.server.core.Deployment;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The application under test runs on the Quarkus version the build names ({@code
 * -PquarkusTestVersion} or the one streamrune-quarkus is compiled against), so that a run on
 * Quarkus 4 cannot quietly be one on Quarkus 3. The build passes the version.
 */
class QuarkusVersionTest {

  private static final String EXPECTED = System.getProperty("expected-quarkus-version");

  @ParameterizedTest
  @ValueSource(
      classes = {
        Quarkus.class,
        Arc.class,
        Deployment.class,
        DataSources.class,
        SmallRyeHealthRecorder.class,
        QuarkusTest.class
      })
  void everyQuarkusModuleIsAtTheVersionTheBuildNames(Class<?> type) {
    assertThat(EXPECTED).as("the version the Gradle build passes").isNotBlank();
    assertThat(type.getProtectionDomain().getCodeSource().getLocation().getPath())
        .endsWith("-" + EXPECTED + ".jar");
  }
}
