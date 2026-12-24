package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import io.micronaut.context.ApplicationContext;
import io.micronaut.core.version.VersionUtils;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.server.netty.NettyHttpServer;
import io.micronaut.http.sse.Event;
import io.micronaut.json.JsonMapper;
import io.micronaut.management.health.indicator.HealthIndicator;
import io.micronaut.runtime.Micronaut;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The tests of this module run on the micronaut-core version the build names, every core module
 * alike. The {@code micronaut-5.3} CI job claims "the Micronaut integration works on 5.3", and that
 * claim is only worth its name if {@code -PmicronautTestVersion} cannot quietly run them on 5.2, or
 * on a mix of the two. The build passes the version, so the test runs through Gradle.
 */
class MicronautVersionTest {

  private static final String EXPECTED = System.getProperty("streamrune.test.micronaut-version");

  @ParameterizedTest
  @ValueSource(
      classes = {
        VersionUtils.class,
        ApplicationContext.class,
        Micronaut.class,
        Event.class,
        NettyHttpServer.class,
        HttpClient.class,
        JsonMapper.class,
        HealthIndicator.class
      })
  void everyCoreModuleIsAtTheVersionTheBuildNames(Class<?> type) {
    assertThat(EXPECTED).as("the version the Gradle build passes").isNotBlank();
    assertThat(type.getProtectionDomain().getCodeSource().getLocation().getPath())
        .endsWith("-" + EXPECTED + ".jar");
  }
}
