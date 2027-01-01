package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.ClientProxy;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.resteasy.reactive.common.runtime.ArcThreadSetupAction;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.context.RequestScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.spi.InjectionPoint;
import jakarta.enterprise.util.TypeLiteral;
import jakarta.inject.Singleton;
import jakarta.interceptor.Interceptor;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import jakarta.ws.rs.ext.Providers;
import java.io.PrintWriter;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.Readiness;
import org.jboss.resteasy.reactive.server.ServerExceptionMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.integration.tck.Application;
import org.streamrune.integration.tck.ConfigurationDocs;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;
import org.streamrune.integration.tck.IntegrationWiringContract;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The integration wiring contract on Quarkus. Each start boots a real Arc container ({@link
 * RealArcTestContainer}) over every bean class of the module, with the build-time conditions of the
 * application's configuration evaluated, then fires the startup event a Quarkus application fires;
 * closing fires the shutdown event and shuts the container down. What a Quarkus application has and
 * raw Arc does not is supplied the way the Quarkus extensions supply it: the SmallRye configuration
 * (with Quarkus' duration converter) and its two mappings, and the {@code DataSource}, which the
 * container disposes of when it shuts down, as quarkus-agroal closes its pool. An application
 * without a database declares the test kit's in-memory event store and offset store, and its {@code
 * DataSource} is {@link NoDatabase}. A plain contract bean is a {@code Singleton} class bean (Arc
 * injects the single constructor of a constructor-injected one, {@link ContractBeans#injected}), a
 * supplied one a synthetic bean of the type it supplies.
 *
 * <p>The HTTP endpoints are served by Quarkus REST over HTTP ({@link QuarkusRestTestServer}) as a
 * Quarkus application serves them: the resource and the providers are the container's beans — the
 * {@link SseController} bean, which exists when the build-time condition {@code
 * streamrune.sse.enabled=true} holds, and the {@link StreamRuneRequestFilter} provider and the
 * {@link AuthorizationExceptionMapper}, which Quarkus REST registers as beans ({@link
 * #REST_PROVIDERS}) — and each request runs inside a CDI request context of its own, active on
 * every thread the request runs on, so the filter writes the request-scoped holder the resource
 * reads. The runtime value of {@code streamrune.sse.enabled}, which the controller injects, comes
 * from the configuration ({@link ConfigPropertyValues}). The contract's {@link
 * ContractBeans.DispatchingRoute} is {@link DispatchingResource}, served the same way. The health
 * check is the container's {@link StreamRuneHealthCheck} bean.
 *
 * <p>Arc is one container per JVM, and {@link ApplicationInfrastructure} hands it the current
 * start's configuration through static fields: the tests run one start at a time, in one thread.
 */
@Execution(ExecutionMode.SAME_THREAD)
class QuarkusIntegrationWiringContractTest extends IntegrationWiringContract {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(ContractBeans.ContractCommandExecuted.class)
          .registerState("ContractCommandState", ContractBeans.ContractCommandState.class)
          .build();

  /**
   * Every class of the module's main sources that Quarkus makes a bean, other than the JAX-RS
   * providers Quarkus REST registers ({@link #REST_PROVIDERS}). The {@link SseController} resource
   * is a bean of an application whose build-time configuration enables SSE.
   */
  @SuppressWarnings("removal") // StreamRuneDevServicesConfig
  static final List<Class<?>> FRAMEWORK_BEANS =
      List.of(
          SseController.class,
          StreamRuneProducers.class,
          ProjectionProducer.class,
          FrameworkRunners.class,
          StreamRuneCryptoProducers.CryptoBackendProducer.class,
          StreamRuneCryptoProducers.FileSystemCryptoProducer.class,
          StreamRuneCryptoProducers.PostgresCryptoProducer.class,
          StreamRuneCryptoProducers.SqliteCryptoProducer.class,
          StreamRuneCryptoProducers.VaultCryptoProducer.class,
          StreamRuneCryptoProducers.AwsKmsCryptoProducer.class,
          StreamRuneLifecycle.class,
          StreamRuneConfigValidator.class,
          ProjectionKeysValidator.class,
          StreamRuneAuthorizationValidator.class,
          CommandValidationStartupCheck.class,
          StreamRuneCommandNamesValidator.class,
          StreamRuneRequestIdentityValidator.class,
          ProjectionIndexDeclarer.class,
          SagaStateCryptoValidator.class,
          SagaEventPathRetentionConfigurer.class,
          SagaParallelismStartupCheck.class,
          SagaCompensationRetryLifecycle.class,
          SagaTimeoutRunnerHealthRegistrar.class,
          CryptoForgetListenHealthRegistrar.class,
          SseEventFeedLifecycle.class,
          StreamRuneHealthCheck.class,
          StreamRuneStartupLogger.class,
          StreamRuneDevServicesConfig.class,
          StreamRuneRequestContextHolder.class);

  /**
   * The module's JAX-RS providers and its class with a {@code ServerExceptionMapper} method, which
   * Quarkus REST registers as {@code Singleton} beans.
   */
  static final List<Class<?>> REST_PROVIDERS =
      List.of(StreamRuneRequestFilter.class, AuthorizationExceptionMapper.class);

  /**
   * Started by the first behaviour that needs PostgreSQL, stopped after the class; the multi-store
   * scenario's test class shares it.
   */
  private static PostgreSQLContainer postgres;

  private static final AtomicInteger DATABASES = new AtomicInteger();

  @AfterAll
  static synchronized void stopPostgres() {
    if (postgres != null) {
      postgres.stop();
      postgres = null;
    }
  }

  /**
   * What a Quarkus application's extensions supply and raw Arc does not: the configuration, its
   * mappings and the {@code DataSource}. The adapter sets the fields before each boot, which holds
   * while one start runs at a time.
   */
  @ApplicationScoped
  public static class ApplicationInfrastructure {
    /** Produced by the Quarkus REST extension in an application. */
    @Produces
    @Singleton
    public Providers providers() {
      return new QuarkusRestTestServer.CurrentProviders();
    }

    static volatile SmallRyeConfig config;
    static volatile DataSource dataSource;

    @Produces
    @Singleton
    public org.eclipse.microprofile.config.Config config() {
      return config;
    }

    @Produces
    @Singleton
    public StreamRuneQuarkusProperties properties() {
      return config.getConfigMapping(StreamRuneQuarkusProperties.class);
    }

    @Produces
    @Singleton
    public StreamRuneQuarkusCryptoProperties cryptoProperties() {
      return config.getConfigMapping(StreamRuneQuarkusCryptoProperties.class);
    }

    @Produces
    @Singleton
    public DataSource dataSource() {
      return dataSource;
    }

    /** Closes the DataSource as quarkus-agroal closes its pool when the container shuts down. */
    public void closeDataSource(@Disposes DataSource dataSource) throws Exception {
      if (dataSource instanceof AutoCloseable closeable) {
        closeable.close();
      }
    }
  }

  /**
   * A configuration property injected by name, {@code @ConfigProperty}, as Quarkus' configuration
   * supplies one ({@link #valueOf}). A {@code Provider} of it reads the configuration again on each
   * {@code get()}.
   */
  @ApplicationScoped
  public static class ConfigPropertyValues {

    @Produces
    @Dependent
    @ConfigProperty
    public Boolean booleanValue(InjectionPoint injectionPoint) {
      ConfigProperty property =
          injectionPoint.getQualifiers().stream()
              .filter(ConfigProperty.class::isInstance)
              .map(ConfigProperty.class::cast)
              .findFirst()
              .orElseThrow();
      return valueOf(ApplicationInfrastructure.config, property);
    }

    /**
     * The value of {@code property} as Quarkus' configuration supplies it: the one {@code config}
     * holds, else the default the injection point names, converted as a configured value is. A
     * property with neither fails with the configuration's {@code NoSuchElementException}, as it
     * fails a Quarkus application.
     */
    static Boolean valueOf(SmallRyeConfig config, ConfigProperty property) {
      if (ConfigProperty.UNCONFIGURED_VALUE.equals(property.defaultValue())) {
        return config.getValue(property.name(), Boolean.class);
      }
      return config
          .getOptionalValue(property.name(), Boolean.class)
          .orElseGet(
              () ->
                  config
                      .getConverter(Boolean.class)
                      .orElseThrow()
                      .convert(property.defaultValue()));
    }
  }

  /**
   * A property injected by name that the configuration does not hold and that names no default
   * fails, as it fails a Quarkus application, instead of reading as {@code false}; a default is
   * converted as a configured value is.
   */
  @Test
  void aPropertyInjectedByNameWithNeitherAValueNorADefaultFails() throws Exception {
    SmallRyeConfig empty = configuration(Map.of());
    ConfigProperty withoutDefault = injectedAs("withoutDefault");
    ConfigProperty defaultYes = injectedAs("defaultYes");

    assertThrows(
        NoSuchElementException.class,
        () -> ConfigPropertyValues.valueOf(empty, withoutDefault),
        "a property with neither a value nor a default");
    assertEquals(true, ConfigPropertyValues.valueOf(empty, defaultYes));
    assertEquals(
        false,
        ConfigPropertyValues.valueOf(
            configuration(Map.of("example.default-yes", "false")), defaultYes));
  }

  private static ConfigProperty injectedAs(String field) throws NoSuchFieldException {
    return InjectionPoints.class.getDeclaredField(field).getAnnotation(ConfigProperty.class);
  }

  /** The injection points of {@link #aPropertyInjectedByNameWithNeitherAValueNorADefaultFails}. */
  @SuppressWarnings("unused")
  private static final class InjectionPoints {
    @ConfigProperty(name = "example.without-default")
    Boolean withoutDefault;

    @ConfigProperty(name = "example.default-yes", defaultValue = "yes")
    Boolean defaultYes;
  }

  /**
   * The stores of an application without a database: the test kit's in-memory ones, a read-model
   * store named {@code postgres} among them, which replaces the integration's default store by its
   * name as the in-memory event store replaces its event store.
   */
  @ApplicationScoped
  public static class InMemoryStores {

    @Produces
    @Singleton
    public org.streamrune.core.projection.ReadModelStore readModelStore() {
      var repository = new org.streamrune.test.InMemoryProjectionRepository();
      return org.streamrune.core.projection.ReadModelStore.of(
          "postgres", repository, repository, repository);
    }

    @Produces
    @Singleton
    public EventStore eventStore() {
      return new InMemoryEventStore(TYPES);
    }
  }

  /** Declared beside {@link InMemoryStores} unless the start lists {@code NoOffsetStore}. */
  @ApplicationScoped
  public static class InMemoryOffsets {

    @Produces
    @Singleton
    public OffsetStore offsetStore() {
      return new InMemoryOffsetStore();
    }
  }

  /**
   * The registry the in-memory store reads with, which names the events the bus appends: declared
   * beside {@link InMemoryStores} unless the start lists {@link ContractBeans.NoEventTypeRegistry}.
   */
  @ApplicationScoped
  public static class InMemoryEventTypes {

    @Produces
    @Singleton
    public EventTypeRegistry eventTypeRegistry() {
      return TYPES;
    }
  }

  /**
   * The contract's {@link ContractBeans.BackendOutboxStore} as a Quarkus application declares it: a
   * producer that builds the outbox store from the {@code BackendStores} bean.
   */
  @ApplicationScoped
  public static class BackendOutboxProducer {

    @Produces
    @Singleton
    public org.streamrune.core.outbox.OutboxStore outboxStore(
        org.streamrune.core.backend.BackendStores stores) {
      return ContractBeans.BackendOutboxStore.from(stores);
    }
  }

  /** Makes a supplied contract bean: the class named by the {@code bean} parameter supplies it. */
  public static class SuppliedBean implements BeanCreator<Object> {
    @Override
    public Object create(SyntheticCreationalContext<Object> context) {
      try {
        return ContractBeans.create(Class.forName((String) context.getParams().get("bean")));
      } catch (ClassNotFoundException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  @Override
  protected Application start(
      DataSource dataSource, Map<String, String> properties, Set<Class<?>> extraBeans) {
    // A Quarkus application refuses to start on a configuration SmallRye cannot map: a value it
    // cannot convert, or a streamrune.* name the mapping does not declare.
    try {
      ApplicationInfrastructure.config = configuration(properties);
    } catch (RuntimeException refused) {
      return new QuarkusApplication(null, null, messages(refused), List.of());
    }
    ApplicationInfrastructure.dataSource = dataSource != null ? dataSource : new NoDatabase();
    List<Class<?>> beans = new ArrayList<>(FRAMEWORK_BEANS);
    // The qualifiers SmallRye Health and the configuration register: indexed, Arc reads them as
    // qualifiers.
    beans.add(Readiness.class);
    beans.add(ConfigProperty.class);
    beans.add(ApplicationInfrastructure.class);
    beans.add(ConfigPropertyValues.class);
    if (dataSource == null) {
      beans.add(InMemoryStores.class);
      if (!extraBeans.contains(ContractBeans.NoOffsetStore.class)) {
        beans.add(InMemoryOffsets.class);
      }
      if (!extraBeans.contains(ContractBeans.NoEventTypeRegistry.class)) {
        beans.add(InMemoryEventTypes.class);
      }
    }
    List<Class<?>> classes = new ArrayList<>();
    List<RealArcTestContainer.SyntheticBean> supplied = new ArrayList<>();
    boolean dispatchingRoute = false;
    List<Class<?>> applicationMappers = new ArrayList<>();
    for (Class<?> beanClass : extraBeans) {
      if (beanClass == ContractBeans.NoEventTypeRegistry.class
          || beanClass == ContractBeans.NoOffsetStore.class) {
        continue;
      }
      if (beanClass == ContractBeans.DispatchingRoute.class) {
        dispatchingRoute = true;
      } else if (beanClass == ContractBeans.ApplicationAuthorizationHandler.class) {
        applicationMappers.add(ApplicationAuthorizationMapper.class);
      } else if (beanClass == ContractBeans.ApplicationDomainExceptionHandler.class) {
        applicationMappers.add(ApplicationDomainExceptionMapper.class);
      } else if (beanClass == ContractBeans.BackendOutboxStore.class) {
        beans.add(BackendOutboxProducer.class);
      } else if (Supplier.class.isAssignableFrom(beanClass)) {
        supplied.add(
            new RealArcTestContainer.SyntheticBean(
                ContractBeans.beanType(beanClass),
                ContractBeans.beanClassOf(beanClass),
                SuppliedBean.class,
                Map.of("bean", beanClass.getName()),
                ContractBeans.preferred(beanClass)));
      } else {
        classes.add(beanClass);
      }
    }
    CapturedLog log = new CapturedLog();
    RealArcTestContainer arc = null;
    boolean startupFired = false;
    try {
      arc =
          RealArcTestContainer.bootApplication(
              beans, properties, REST_PROVIDERS, classes, supplied);
      startupFired = true;
      arc.container().beanManager().getEvent().select(StartupEvent.class).fire(new StartupEvent());
      QuarkusRestTestServer server = null;
      // As a Quarkus application serves a resource: the resource and the request filter are the
      // container's beans, and the filter writes the request-scoped holder of the request's own
      // CDI request context, active on every thread the request runs on. Without a resource bean
      // (its build-time condition does not hold) nothing is served, and every request is a 404.
      var sse = arc.container().instance(SseController.class);
      Object resource =
          dispatchingRoute
              ? new DispatchingResource(arc.container().instance(CommandBus.class).get())
              : sse.isAvailable() ? sse.get() : null;
      if (resource != null) {
        List<Object> providers = new ArrayList<>();
        for (Class<?> provider : REST_PROVIDERS) {
          providers.add(arc.container().instance(provider).get());
        }
        server =
            QuarkusRestTestServer.start(
                resource,
                providers,
                new ArcThreadSetupAction(arc.container().requestContext()),
                applicationMappers.toArray(Class<?>[]::new));
      }
      return new QuarkusApplication(arc, server, null, log.close());
    } catch (Throwable failure) {
      List<String> lines = log.close();
      if (arc != null) {
        try {
          if (startupFired) {
            stopWhatTheStartupObserversStarted(arc);
          }
        } finally {
          arc.close();
        }
      }
      return new QuarkusApplication(null, null, messages(failure), lines);
    }
  }

  /**
   * Fires the shutdown event on a container whose startup event failed. Quarkus does not fire it
   * when a startup observer throws, so a start refused by a late observer would leave the runners
   * an earlier observer started running in the test JVM; the framework's stop observers stop only
   * what was started.
   */
  static void stopWhatTheStartupObserversStarted(RealArcTestContainer arc) {
    arc.container().beanManager().getEvent().select(ShutdownEvent.class).fire(new ShutdownEvent());
  }

  /**
   * A startup observer in the runners' tier that records being started and stopped, standing in for
   * what the integration's own lifecycle observers start. An application class: the adapter makes
   * it a singleton bean.
   */
  public static class StartedTier {
    static volatile boolean started;
    static volatile boolean stopped;

    public void onStart(
        @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE + 100) StartupEvent event) {
      started = true;
    }

    public void onStop(@Observes ShutdownEvent event) {
      stopped = true;
    }
  }

  @Test
  void aStartRefusedByTheLateSagaCheckStopsWhatAnEarlierStartupObserverStarted() {
    StartedTier.started = false;
    StartedTier.stopped = false;
    Application application =
        start(
            null,
            Map.of("streamrune.saga.subscriptions.nope.parallelism", "2"),
            Set.of(StartedTier.class));
    application.close();
    assertFalse(application.started(), "the late check must refuse the start");
    assertTrue(
        StartedTier.started,
        () ->
            "the observer must have started before the refusal: "
                + application.startupFailureMessage());
    assertTrue(StartedTier.stopped, "the refused start must stop the started observer");
  }

  /**
   * The contract's {@link ContractBeans.DispatchingRoute} as a Quarkus application writes it: a
   * resource that executes the command through the command bus bean and binds nothing itself.
   */
  @Path(ContractBeans.DispatchingRoute.PATH)
  public static final class DispatchingResource {

    private final CommandBus commandBus;

    DispatchingResource(CommandBus commandBus) {
      this.commandBus = commandBus;
    }

    @POST
    @Path("/{id}")
    public String dispatch(@PathParam("id") String id) {
      commandBus.execute(new ContractBeans.ContractCommand(id));
      return "executed";
    }
  }

  /** The contract's {@link ContractBeans.ApplicationAuthorizationHandler} as a JAX-RS mapper. */
  @Provider
  public static final class ApplicationAuthorizationMapper
      implements ExceptionMapper<AuthorizationException> {

    @Override
    public Response toResponse(AuthorizationException denial) {
      return Response.status(ContractBeans.ApplicationAuthorizationHandler.STATUS)
          .entity("the application's answer")
          .build();
    }
  }

  /** The contract's {@link ContractBeans.ApplicationDomainExceptionHandler} as a JAX-RS mapper. */
  @Provider
  public static final class ApplicationDomainExceptionMapper
      implements ExceptionMapper<DomainException> {

    @Override
    public Response toResponse(DomainException rejection) {
      return Response.status(ContractBeans.ApplicationDomainExceptionHandler.STATUS)
          .entity("the application's answer")
          .build();
    }
  }

  /** The application's configuration as a Quarkus application binds it. */
  private static SmallRyeConfig configuration(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withMapping(StreamRuneQuarkusProperties.class)
        .withMapping(StreamRuneQuarkusCryptoProperties.class)
        .withConverter(Duration.class, 100, new DurationConverter())
        .withSources(new PropertiesConfigSource(properties, "application.properties", 250))
        .build();
  }

  /** No Bean Validation provider is on this module's test class path. */
  @Override
  protected boolean logsThatCommandValidationHasNothingToCheck() {
    return true;
  }

  /**
   * No Bean Validation provider is on this module's test class path (an application adds
   * quarkus-hibernate-validator for one).
   */
  @Override
  protected boolean checksConstraintsOfAPlainCommand() {
    return false;
  }

  @Override
  protected DataSource database() {
    synchronized (QuarkusIntegrationWiringContractTest.class) {
      if (postgres == null) {
        postgres = PostgresTestImage.container();
        postgres.start();
      }
    }
    String database = "contract_" + DATABASES.incrementAndGet();
    try (Connection admin =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        var statement = admin.createStatement()) {
      statement.execute("CREATE DATABASE " + database);
    } catch (SQLException e) {
      throw new IllegalStateException("cannot create the database " + database, e);
    }
    var dataSource = new PGSimpleDataSource();
    dataSource.setServerNames(new String[] {postgres.getHost()});
    dataSource.setPortNumbers(
        new int[] {postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)});
    dataSource.setDatabaseName(database);
    dataSource.setUser(postgres.getUsername());
    dataSource.setPassword(postgres.getPassword());
    return dataSource;
  }

  @Override
  protected String healthCheckName() {
    return "streamrune";
  }

  @Override
  protected List<SagaCompensationRetrySweeper<?>> compensationRetrySweepers(
      Application application) {
    // The client proxy of the lifecycle does not pass its package-private method on.
    return ClientProxy.unwrap(application.bean(SagaCompensationRetryLifecycle.class)).sweepers();
  }

  @Override
  protected Map<String, String> configurationDefaults(Application application) {
    var oracle =
        ConfigurationDocLintTest.oracleOf(
            application.bean(StreamRuneQuarkusProperties.class),
            application.bean(StreamRuneQuarkusCryptoProperties.class));
    assertEquals(List.of(), oracle.conflicts());
    return oracle.keys();
  }

  /**
   * Every class of the module's main sources that Quarkus makes a bean is in {@link
   * #FRAMEWORK_BEANS} or {@link #REST_PROVIDERS}: a new bean does not stay out of the contract.
   */
  @Test
  void theContainerHoldsEveryBeanClassOfTheModule() throws Exception {
    Set<String> beanClasses = new TreeSet<>();
    moduleBeanClasses().forEach(c -> beanClasses.add(c.getName()));
    Set<String> covered = new TreeSet<>();
    FRAMEWORK_BEANS.forEach(c -> covered.add(c.getName()));
    REST_PROVIDERS.forEach(c -> covered.add(c.getName()));
    assertEquals(beanClasses, covered);
  }

  /**
   * Every class of the module's main sources, nested ones included, that Quarkus makes a bean: a
   * scope annotation, a readiness check (a bean with the MicroProfile Health extension, which these
   * tests model), a JAX-RS provider, a JAX-RS resource or a {@code ServerExceptionMapper} method.
   */
  private static List<Class<?>> moduleBeanClasses() throws ClassNotFoundException {
    List<Class<?>> beanClasses = new ArrayList<>();
    for (String type : ConfigurationDocs.typesDeclaredIn(java.nio.file.Path.of("src/main/java"))) {
      collectBeanClasses(
          Class.forName(type, false, QuarkusIntegrationWiringContractTest.class.getClassLoader()),
          beanClasses);
    }
    return beanClasses;
  }

  /**
   * Every bean class of the module is proxyable and observable as Arc meets it here, where the
   * classes Arc generates live in another classloader and no bytecode transformation makes a class
   * proxyable (a Quarkus application can switch that transformation off too): a normal-scoped one
   * is not final, has no final method a client proxy would have to override, has a non-private
   * no-argument constructor and marks its injecting constructor {@code Inject}, and every observer,
   * disposer and lifecycle callback ({@code PostConstruct}, {@code PreDestroy}) method is public:
   * the bean class Arc generates calls it from another classloader.
   */
  @Test
  void everyBeanClassIsProxyableAndObservableAsWritten() throws Exception {
    List<String> problems = new ArrayList<>();
    for (Class<?> bean : moduleBeanClasses()) {
      boolean normalScoped =
          bean.isAnnotationPresent(ApplicationScoped.class)
              || bean.isAnnotationPresent(RequestScoped.class);
      if (normalScoped && Modifier.isFinal(bean.getModifiers())) {
        problems.add(bean.getName() + " is final");
      }
      var constructors = List.of(bean.getDeclaredConstructors());
      if (normalScoped
          && constructors.stream()
              .noneMatch(
                  c -> c.getParameterCount() == 0 && !Modifier.isPrivate(c.getModifiers()))) {
        problems.add(bean.getName() + " has no non-private no-argument constructor");
      }
      if (normalScoped
          && constructors.stream().anyMatch(c -> c.getParameterCount() > 0)
          && constructors.stream()
              .noneMatch(c -> c.isAnnotationPresent(jakarta.inject.Inject.class))) {
        problems.add(bean.getName() + " marks no constructor @Inject");
      }
      for (Method method : bean.getDeclaredMethods()) {
        boolean observesOrDisposes =
            Arrays.stream(method.getParameters())
                .anyMatch(
                    p ->
                        p.isAnnotationPresent(jakarta.enterprise.event.Observes.class)
                            || p.isAnnotationPresent(Disposes.class));
        boolean lifecycleCallback =
            method.isAnnotationPresent(jakarta.annotation.PostConstruct.class)
                || method.isAnnotationPresent(jakarta.annotation.PreDestroy.class);
        if ((observesOrDisposes || lifecycleCallback)
            && !Modifier.isPublic(method.getModifiers())) {
          problems.add(bean.getName() + "#" + method.getName() + " is not public");
        }
        int modifiers = method.getModifiers();
        if (normalScoped
            && Modifier.isFinal(modifiers)
            && !Modifier.isPrivate(modifiers)
            && !Modifier.isStatic(modifiers)) {
          problems.add(bean.getName() + "#" + method.getName() + " is final");
        }
      }
    }
    assertEquals(List.of(), problems);
  }

  private static void collectBeanClasses(Class<?> type, List<Class<?>> into) {
    if (!type.isAnnotation()
        && (type.isAnnotationPresent(ApplicationScoped.class)
            || type.isAnnotationPresent(Singleton.class)
            || type.isAnnotationPresent(Dependent.class)
            || type.isAnnotationPresent(RequestScoped.class)
            || type.isAnnotationPresent(Readiness.class)
            || type.isAnnotationPresent(StreamRuneComponent.class)
            || type.isAnnotationPresent(Provider.class)
            || type.isAnnotationPresent(Path.class)
            || Arrays.stream(type.getDeclaredMethods())
                .anyMatch(m -> m.isAnnotationPresent(ServerExceptionMapper.class)))) {
      into.add(type);
    }
    for (Class<?> nested : type.getDeclaredClasses()) {
      collectBeanClasses(nested, into);
    }
  }

  private static String messages(Throwable failure) {
    List<String> messages = new ArrayList<>();
    for (Throwable t = failure; t != null; t = t.getCause()) {
      String message = t.getMessage() != null ? t.getMessage() : t.getClass().getName();
      if (!messages.contains(message)) {
        messages.add(message);
      }
      if (t.getCause() == t) {
        break;
      }
    }
    return String.join("\n", messages);
  }

  /**
   * The log records of level WARNING and above, and those of level INFO of the framework's loggers
   * (under {@code org.streamrune}), while it is open, through a java.util.logging handler on the
   * root logger: this module's tests bind SLF4J to JBoss LogManager, a JUL provider.
   */
  private static final class CapturedLog {
    private final Logger root = Logger.getLogger("");
    private final Logger framework = Logger.getLogger("org.streamrune");
    private final Level frameworkLevel = framework.getLevel();
    private final List<String> lines = new CopyOnWriteArrayList<>();
    private final Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord logRecord) {
            int level = logRecord.getLevel().intValue();
            String logger = logRecord.getLoggerName();
            if (level >= Level.WARNING.intValue()) {
              lines.add(
                  (level >= Level.SEVERE.intValue() ? "ERROR" : "WARN")
                      + " "
                      + logger
                      + ": "
                      + logRecord.getMessage());
            } else if (level == Level.INFO.intValue()
                && logger != null
                && logger.startsWith("org.streamrune")) {
              lines.add("INFO " + logger + ": " + logRecord.getMessage());
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };

    CapturedLog() {
      root.addHandler(handler);
      framework.setLevel(Level.INFO);
    }

    List<String> close() {
      root.removeHandler(handler);
      framework.setLevel(frameworkLevel);
      return List.copyOf(lines);
    }
  }

  /**
   * The DataSource of an application without a database. The Quarkus producers inject a {@code
   * DataSource}, so such an application still has a bean of the type, and the integration builds
   * its PostgreSQL stores on it and starts their retention sweepers. Its connections answer every
   * statement with nothing, no row read and none written, so those sweepers poll quietly, as Spring
   * and Micronaut, which build no store without a {@code DataSource}, start none.
   */
  static final class NoDatabase implements DataSource {
    @Override
    public Connection getConnection() {
      return nothing(Connection.class);
    }

    @Override
    public Connection getConnection(String username, String password) {
      return getConnection();
    }

    /**
     * A JDBC object that does nothing: a statement it creates updates no row, a query reads none, a
     * number is zero, a flag false.
     */
    private static <T> T nothing(Class<T> type) {
      return type.cast(
          Proxy.newProxyInstance(
              type.getClassLoader(),
              new Class<?>[] {type},
              (proxy, method, args) -> {
                Class<?> returns = method.getReturnType();
                return switch (method.getName()) {
                  case "equals" -> proxy == args[0];
                  case "hashCode" -> System.identityHashCode(proxy);
                  case "toString" -> "no database: " + type.getSimpleName();
                  default -> {
                    if (returns.isInterface() && "java.sql".equals(returns.getPackageName())) {
                      yield nothing(returns);
                    }
                    yield zero(returns);
                  }
                };
              }));
    }

    private static Object zero(Class<?> type) {
      if (type == boolean.class) {
        return false;
      }
      if (type == int.class || type == short.class || type == byte.class) {
        return 0;
      }
      if (type == long.class) {
        return 0L;
      }
      if (type == double.class) {
        return 0.0d;
      }
      if (type == float.class) {
        return 0.0f;
      }
      if (type == char.class) {
        return (char) 0;
      }
      return null;
    }

    @Override
    public PrintWriter getLogWriter() {
      return null;
    }

    @Override
    public void setLogWriter(PrintWriter out) {}

    @Override
    public void setLoginTimeout(int seconds) {}

    @Override
    public int getLoginTimeout() {
      return 0;
    }

    @Override
    public java.util.logging.Logger getParentLogger() {
      return java.util.logging.Logger.getGlobal();
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
      throw new SQLException("not a wrapper");
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
      return false;
    }
  }

  /** A started Quarkus application, or a refused start. */
  private final class QuarkusApplication implements Application {

    private final RealArcTestContainer arc;
    private final QuarkusRestTestServer server;
    private final String failure;
    private final List<String> logLines;

    QuarkusApplication(
        RealArcTestContainer arc,
        QuarkusRestTestServer server,
        String failure,
        List<String> logLines) {
      this.arc = arc;
      this.server = server;
      this.failure = failure;
      this.logLines = logLines;
    }

    @Override
    public boolean started() {
      return arc != null;
    }

    @Override
    public String startupFailureMessage() {
      return failure;
    }

    @Override
    public <T> T bean(Class<T> type) {
      if (type == SagaRunner.class) {
        // CDI does not assign a bean of a parameterized type to the raw one.
        return type.cast(
            arc.container()
                .instance(new TypeLiteral<SagaRunner<ContractBeans.ContractSagaState>>() {})
                .get());
      }
      if (type == SagaTimeoutRunner.class) {
        return type.cast(
            arc.container()
                .select(new TypeLiteral<SagaTimeoutRunner<?>>() {}, Any.Literal.INSTANCE)
                .get());
      }
      if (type == MultiProjectionRunner.class) {
        // The runner bean is dependent-scoped: the one that runs is the lifecycle's.
        MultiProjectionRunner started =
            arc.container().instance(StreamRuneLifecycle.class).get().multiProjectionRunner();
        if (started != null) {
          return type.cast(started);
        }
      }
      return arc.container().instance(type).get();
    }

    @Override
    public HttpResponse http(String method, String path, Map<String, String> headers, String body) {
      if (server == null) {
        return new HttpResponse(404, Map.of(), "no resource of the application serves " + path);
      }
      return ContractHttp.send(server.port(), method, path, headers, body);
    }

    @Override
    public Map<String, Object> health() {
      HealthCheckResponse response =
          arc.container()
              .select(StreamRuneHealthCheck.class, Readiness.Literal.INSTANCE)
              .get()
              .call();
      if (!healthCheckName().equals(response.getName())) {
        return Map.of();
      }
      Map<String, Object> health = new LinkedHashMap<>();
      health.put("status", response.getStatus().name());
      health.put("details", response.getData().orElse(Map.of()));
      return health;
    }

    @Override
    public List<String> startupLogLines() {
      return logLines;
    }

    @Override
    public void close() {
      if (arc == null) {
        return;
      }
      try {
        // As a Quarkus application stops: the HTTP server first, then the shutdown event, then
        // the container, which destroys the beans (the SSE resource stops its scheduler then).
        if (server != null) {
          server.close();
        }
        arc.container()
            .beanManager()
            .getEvent()
            .select(ShutdownEvent.class)
            .fire(new ShutdownEvent());
      } catch (Exception e) {
        throw new IllegalStateException(e);
      } finally {
        arc.close();
      }
    }
  }
}
