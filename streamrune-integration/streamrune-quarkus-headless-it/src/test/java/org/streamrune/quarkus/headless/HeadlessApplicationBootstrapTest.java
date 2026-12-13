package org.streamrune.quarkus.headless;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;

/**
 * Builds and starts a Quarkus application on streamrune-quarkus and streamrune-sqlite with none of
 * the integration's optional extensions: no Quarkus REST (a headless worker), no Agroal (a HikariCP
 * pool the application produces) and no MicroProfile Health. The build runs Quarkus's checks over
 * the whole index, the start creates every bean the application uses, and neither may name a type
 * of an extension the application does not have: either failure fails the start of this test.
 */
@QuarkusTest
class HeadlessApplicationBootstrapTest {

  @Inject EventStore eventStore;

  @Test
  void theOptionalExtensionsAreReallyAbsent() {
    for (String absent :
        List.of(
            "jakarta.ws.rs.container.ContainerRequestFilter",
            "io.agroal.api.AgroalDataSource",
            "org.eclipse.microprofile.health.HealthCheck")) {
      assertThatThrownBy(() -> Class.forName(absent))
          .as(absent)
          .isInstanceOf(ClassNotFoundException.class);
    }
  }

  @Test
  void theApplicationStartsOnTheSqliteBackend() {
    assertThat(eventStore.lastGlobalOffset().value()).isZero();
    assertThat(eventStore.getClass().getName()).contains("Sqlite");
  }

  /**
   * The runtime log of the start: the file handler starts with the application's runtime logging,
   * so the file holds what the application logs once it runs, not what the build (augmentation)
   * printed before. The readiness check's absence without MicroProfile Health is held by {@code
   * QuarkusHealthCheckDiscoveryTest} in streamrune-quarkus, on real Arc with bean removal.
   */
  @Test
  void theRuntimeLogOfTheStartHasNoWarning() throws Exception {
    String log =
        Files.readString(Path.of(System.getProperty("headless.start-log")), StandardCharsets.UTF_8);

    assertThat(log).contains("started in");
    assertThat(log)
        .doesNotContain("NoClassDefFoundError")
        .doesNotContain(" WARN ")
        .doesNotContain(" ERROR ");
  }
}
