package org.streamrune.spring;

import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.streamrune.integration.tck.LoopbackBinding;

/**
 * An embedded server of this module's tests listens on {@code localhost}, which the tests call, and
 * nowhere else: {@code src/test/resources/application.properties} sets {@code server.address}.
 */
class EmbeddedServerBindingTest {

  @Configuration(proxyBeanMethods = false)
  @ImportAutoConfiguration(TomcatServletWebServerAutoConfiguration.class)
  static class Application {}

  private static ConfigurableApplicationContext start() {
    return new SpringApplicationBuilder(Application.class)
        .web(WebApplicationType.SERVLET)
        .registerShutdownHook(false)
        .properties("server.port=0")
        .run();
  }

  private static int portOf(ConfigurableApplicationContext context) {
    return ((WebServerApplicationContext) context).getWebServer().getPort();
  }

  @Test
  void noOtherListenerCanTakeTheServersPortOnLocalhost() throws Exception {
    try (ConfigurableApplicationContext context = start()) {
      LoopbackBinding.assertTheLoopbackPortIsHeld(portOf(context));
    }
  }

  @Test
  void theServerDoesNotListenOnTheHostsOtherAddresses() throws Exception {
    try (ConfigurableApplicationContext context = start()) {
      LoopbackBinding.assertTheHostAddressDoesNotServe(portOf(context));
    }
  }
}
