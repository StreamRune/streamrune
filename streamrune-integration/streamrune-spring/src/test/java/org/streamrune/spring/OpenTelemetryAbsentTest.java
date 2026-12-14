package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.context.LifecycleAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.http.converter.autoconfigure.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.webmvc.autoconfigure.DispatcherServletAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.WebMvcAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.TracingCommandInterceptor;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryEventStoreFactory;

/**
 * The auto-configuration on a classpath without any OpenTelemetry jar, an application that does not
 * use OpenTelemetry: the context starts, its tracing is {@link StreamRuneTracing#NOOP}, and a
 * command runs untraced; a servlet application starts on Tomcat and serves a request through {@link
 * ScopedValueFilter}; and every class of the module, except the ones only an application with
 * OpenTelemetry loads, can be introspected the way Spring introspects a bean class. Runs under the
 * {@code openTelemetryAbsentTest} Gradle task, which removes the jars from the test runtime
 * classpath; the normal {@code test} task leaves this class out.
 */
class OpenTelemetryAbsentTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(StreamRuneAutoConfiguration.class, ProjectionAutoConfig.class))
          .withUserConfiguration(Infrastructure.class);

  @Test
  void preconditionOpenTelemetryIsReallyAbsent() {
    assertThatThrownBy(() -> Class.forName("io.opentelemetry.api.OpenTelemetry"))
        .isInstanceOf(ClassNotFoundException.class);
    assertThatThrownBy(() -> Class.forName("io.opentelemetry.context.Context"))
        .isInstanceOf(ClassNotFoundException.class);
  }

  @Test
  void theContextStartsAndACommandRunsUntraced() {
    runner.run(
        ctx -> {
          assertThat(ctx).hasNotFailed();
          assertThat(ctx.getBean(StreamRuneTracing.class)).isSameAs(StreamRuneTracing.NOOP);
          VirtualThreadCommandBus bus = ctx.getBean(VirtualThreadCommandBus.class);
          assertThat(bus.interceptors()).noneMatch(TracingCommandInterceptor.class::isInstance);
          CommandBus.CommandResult result = bus.execute(new Probe("absent-1"));
          assertThat(result).isNotNull();
        });
  }

  /**
   * The classes of this module that name an OpenTelemetry type in a declared method, field or
   * constructor, the synthetic methods of lambdas included: the nested configuration behind
   * {@code @ConditionalOnClass}, which only an application with OpenTelemetry loads.
   */
  private static final Set<String> LOADED_ONLY_WITH_OPENTELEMETRY =
      Set.of("org.streamrune.spring.StreamRuneAutoConfiguration$OpenTelemetryConfiguration");

  /**
   * Spring reads the declared methods, fields and constructors of every bean class before it
   * creates the bean, and {@code Class#getDeclaredMethods} resolves the parameter and return types
   * of every declared method, the synthetic ones of lambdas included. A class that names an
   * OpenTelemetry type there and is a bean in an application without OpenTelemetry stops that
   * application at startup. Every class of the module is read here; only the ones listed in {@link
   * #LOADED_ONLY_WITH_OPENTELEMETRY} may fail, and each of them must, so the list stays exact.
   */
  @Test
  void everyClassOfTheModuleCanBeIntrospectedWithoutOpenTelemetry() throws Exception {
    List<String> classNames = moduleClassNames();
    assertThat(classNames)
        .as("the module's own classes are found")
        .contains(ScopedValueFilter.class.getName(), StreamRuneAutoConfiguration.class.getName());

    var failing = new TreeSet<String>();
    var loader = OpenTelemetryAbsentTest.class.getClassLoader();
    for (String name : classNames) {
      try {
        Class<?> type = Class.forName(name, false, loader);
        type.getDeclaredMethods();
        type.getDeclaredFields();
        type.getDeclaredConstructors();
      } catch (LinkageError | ClassNotFoundException e) {
        failing.add(name);
      }
    }
    assertThat(failing)
        .as(
            "classes that cannot be introspected without OpenTelemetry; an OpenTelemetry type"
                + " belongs in a class only an application with OpenTelemetry loads")
        .isEqualTo(new TreeSet<>(LOADED_ONLY_WITH_OPENTELEMETRY));
  }

  /**
   * The servlet application of the quick start, without OpenTelemetry: Tomcat, Spring MVC and the
   * auto-configuration start, and each request passes {@link ScopedValueFilter} with its own
   * correlation id and no baggage and runs a command. The first request finds no OpenTelemetry API,
   * the second skips the read.
   */
  @Test
  void aServletApplicationStartsAndServesARequestThroughTheFilter() throws Exception {
    try (ConfigurableApplicationContext context =
            new SpringApplicationBuilder(ServletApplication.class)
                .web(WebApplicationType.SERVLET)
                .registerShutdownHook(false)
                .properties("server.port=0", "server.address=localhost")
                .run();
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
      assertThat(context.getBean(ScopedValueFilter.class)).isNotNull();
      int port = ((WebServerApplicationContext) context).getWebServer().getPort();

      for (String correlationId : List.of("corr-absent-1", "corr-absent-2")) {
        HttpResponse<String> response =
            client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/probes"))
                    .timeout(Duration.ofSeconds(10))
                    .header("X-Correlation-Id", correlationId)
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo(correlationId + " baggage=0");
      }
    }
  }

  /** The binary names of every class of this module, read from where its classes are loaded. */
  private static List<String> moduleClassNames() throws IOException {
    Path location;
    try {
      location =
          Path.of(
              StreamRuneAutoConfiguration.class
                  .getProtectionDomain()
                  .getCodeSource()
                  .getLocation()
                  .toURI());
    } catch (java.net.URISyntaxException e) {
      throw new IOException(e);
    }
    if (Files.isDirectory(location)) {
      return classNamesUnder(location);
    }
    try (FileSystem jar = FileSystems.newFileSystem(location, Map.of())) {
      return classNamesUnder(jar.getPath("/"));
    }
  }

  private static List<String> classNamesUnder(Path root) throws IOException {
    var names = new ArrayList<String>();
    try (Stream<Path> files = Files.walk(root)) {
      files
          .filter(file -> file.toString().endsWith(".class"))
          .map(file -> root.relativize(file).toString())
          .filter(relative -> !relative.startsWith("META-INF"))
          .map(relative -> relative.substring(0, relative.length() - ".class".length()))
          .map(relative -> relative.replace('/', '.').replace('\\', '.'))
          .filter(name -> !name.endsWith("package-info") && !name.endsWith("module-info"))
          .forEach(names::add);
    }
    return names;
  }

  /**
   * Runs a command for the request and answers with the correlation id the filter bound and the
   * number of baggage entries.
   */
  @RestController
  static class ProbeController {
    private final VirtualThreadCommandBus bus;

    ProbeController(VirtualThreadCommandBus bus) {
      this.bus = bus;
    }

    @PostMapping("/probes")
    String probe() {
      bus.execute(new Probe("servlet-1"));
      StreamRuneContext.RequestContext bound = StreamRuneContext.CURRENT.get();
      return bound.correlationId().value() + " baggage=" + bound.baggage().size();
    }
  }

  /**
   * Tomcat, Spring MVC and the StreamRune auto-configuration, as a servlet application has them.
   */
  @Configuration(proxyBeanMethods = false)
  @ImportAutoConfiguration({
    PropertyPlaceholderAutoConfiguration.class,
    LifecycleAutoConfiguration.class,
    TomcatServletWebServerAutoConfiguration.class,
    DispatcherServletAutoConfiguration.class,
    WebMvcAutoConfiguration.class,
    HttpMessageConvertersAutoConfiguration.class,
    JacksonAutoConfiguration.class,
    StreamRuneAutoConfiguration.class,
    ProjectionAutoConfig.class
  })
  @Import(Infrastructure.class)
  static class ServletApplication {
    @Bean
    ProbeController probeController(VirtualThreadCommandBus bus) {
      return new ProbeController(bus);
    }
  }

  record Probe(String id) implements Command {}

  record ProbeState() implements AggregateState {}

  record Probed(String id) implements DomainEvent {}

  static final class ProbeDecider implements Decider<Probe, ProbeState, Probed> {
    @Override
    public ProbeState initialState() {
      return new ProbeState();
    }

    @Override
    public List<Probed> decide(Probe command, ProbeState state) {
      return List.of(new Probed(command.id()));
    }

    @Override
    public ProbeState evolve(ProbeState state, Probed event) {
      return state;
    }
  }

  @Configuration
  static class Infrastructure {
    @Bean
    DataSource dataSource() {
      return mock(DataSource.class, org.mockito.Answers.RETURNS_DEEP_STUBS);
    }

    /** The application's event types: the bus names the events through them. */
    @Bean
    EventTypeRegistry eventTypeRegistry() {
      return SimpleEventTypeRegistry.builder()
          .registerEvent(Probed.class)
          .registerState("ProbeState", ProbeState.class)
          .build();
    }

    @Bean
    EventStoreFactory eventStoreFactory(EventTypeRegistry typeRegistry) {
      return InMemoryEventStoreFactory.builder(typeRegistry).build();
    }

    @Bean
    DeciderRegistration<Probe, ProbeState, Probed> probeRegistration() {
      return new DeciderRegistration<>(
          AggregateType.of("probe"), Probe.class, p -> AggregateId.of(p.id()), new ProbeDecider());
    }
  }
}
