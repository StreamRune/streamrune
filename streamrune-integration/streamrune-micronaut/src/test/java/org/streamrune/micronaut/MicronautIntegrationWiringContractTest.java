package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Primary;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.Produces;
import io.micronaut.http.server.exceptions.ExceptionHandler;
import io.micronaut.runtime.server.EmbeddedServer;
import jakarta.inject.Singleton;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.integration.tck.Application;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandExecuted;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractCommandState;
import org.streamrune.integration.tck.ContractBeans.ContractSagaState;
import org.streamrune.integration.tck.ContractBeans.DispatchingRoute;
import org.streamrune.integration.tck.ContractBeans.SagaWithBuilderParallelism;
import org.streamrune.integration.tck.ContractBeans.SagaWithSubscription;
import org.streamrune.integration.tck.ContractBeans.UngatedSagaRunner;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;
import org.streamrune.integration.tck.IntegrationWiringContract;
import org.streamrune.integration.tck.MultiReadModelStoreScenario.DefaultStoreProjection;
import org.streamrune.integration.tck.ParityBeans;
import org.streamrune.integration.tck.SingleInstanceMultiReadModelStoreScenario.AtLeastOnceStoreProjection;
import org.streamrune.integration.tck.SingleInstanceMultiReadModelStoreScenario.LookupProjection;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The integration wiring contract on Micronaut. Each start is an {@code ApplicationContext} with
 * its embedded Netty server on a free port and the management health endpoint, Micronaut Security
 * switched off. The application's own beans are registered as singletons before the context starts,
 * so every bean condition sees them: without a database the test kit's in-memory event store and
 * offset store, and the contract's beans. Two are declared at compile time in {@link
 * ApplicationBeans} instead, as an application declares them: a {@code SagaRunner}, because
 * Micronaut does not reliably collect a runtime singleton into an injected {@code List}, and the
 * {@code DataSource}, because the context closes a bean through its {@code preDestroy} method. A
 * contract bean of another type that Micronaut collects into an injected {@code List} needs a
 * method there too, and so does a constructor-injected one ({@link ContractBeans#injected}): a
 * runtime singleton is built before the context exists.
 *
 * <p>{@link ApplicationBeans} hands the context the current start's {@code DataSource} through a
 * static field: the tests run one start at a time, in one thread.
 */
@Execution(ExecutionMode.SAME_THREAD)
class MicronautIntegrationWiringContractTest extends IntegrationWiringContract {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(ContractBeans.ContractCommandExecuted.class)
          .registerState("ContractCommandState", ContractBeans.ContractCommandState.class)
          .build();

  /** The property that declares the {@link ApplicationBeans#dataSource()} of a start. */
  static final String DATA_SOURCE = "contract.data-source";

  /** The property that declares the {@link ApplicationBeans#ungatedSagaRunner()} of a start. */
  static final String UNGATED_SAGA_RUNNER = "contract.ungated-saga-runner";

  static final String SAGA_STORE_NOBODY_DRIVES = "contract.saga-store-nobody-drives";
  static final String UNREADABLE_SAGA_STORE = "contract.unreadable-saga-store";
  static final String UPCASTER_OF_AN_UNKNOWN_TYPE = "contract.upcaster-of-an-unknown-type";
  static final String UPCASTER_BELOW_VERSION_ONE = "contract.upcaster-below-version-one";
  static final String TIMEOUT_RUNNER_NOBODY_DRIVES = "contract.timeout-runner-nobody-drives";

  /** The property that declares the {@link ApplicationBeans#sagaWithSubscription()} of a start. */
  static final String SAGA_WITH_SUBSCRIPTION = "contract.saga-with-subscription";

  /**
   * The property that declares the {@link ApplicationBeans#sagaWithBuilderParallelism()} of a
   * start.
   */
  static final String SAGA_WITH_BUILDER_PARALLELISM = "contract.saga-with-builder-parallelism";

  /**
   * The property that declares the {@link ApplicationBeans#contractCommandRegistration()} of a
   * start: a {@code DeciderRegistration}, which Micronaut collects into an injected {@code List}.
   */
  static final String COMMAND_REGISTRATION = "contract.command-registration";

  static final String CONSTRAINED_COMMAND_REGISTRATION =
      "contract.constrained-command-registration";

  /** The property that declares the {@link AuthorizationHandler} of a start. */
  static final String AUTHORIZATION_HANDLER = "contract.authorization-handler";

  /** The property that declares the {@link DomainExceptionHandler} of a start. */
  static final String DOMAIN_EXCEPTION_HANDLER = "contract.domain-exception-handler";

  /** The property that declares the {@link DispatchingController} of a start. */
  static final String DISPATCHING_ROUTE = "contract.dispatching-route";

  /**
   * The property that declares the {@link ApplicationBeans#defaultStoreProjection} of a start: a
   * constructor-injected contract bean ({@link ContractBeans#injected}), which a runtime singleton
   * cannot be.
   */
  static final String DEFAULT_STORE_PROJECTION = "contract.default-store-projection";

  /** Declares the contract's {@link ContractBeans.BusInlineProjection}. */
  static final String BUS_INLINE_PROJECTION = "contract.bus-inline-projection";

  /** Declares the contract's {@link ContractBeans.BusContinuousProjection}. */
  static final String BUS_CONTINUOUS_PROJECTION = "contract.bus-continuous-projection";

  /** Declares the contract's {@link ContractBeans.BusQueryAuthorizer}. */
  static final String BUS_QUERY_AUTHORIZER = "contract.bus-query-authorizer";

  /** The property that declares the {@link StartedTier} of a start. */
  static final String STARTED_TIER = "contract.started-tier";

  /**
   * A startup listener in the runners' tier that records being started and stopped, standing in for
   * what the integration's own lifecycle listeners start.
   */
  @Singleton
  @Requires(property = STARTED_TIER, value = "true")
  static class StartedTier
      implements ApplicationEventListener<StartupEvent>, AutoCloseable, Ordered {
    static volatile boolean started;
    static volatile boolean stopped;

    @Override
    public int getOrder() {
      return 1100;
    }

    @Override
    public void onApplicationEvent(StartupEvent event) {
      started = true;
    }

    @Override
    public void close() {
      stopped = true;
    }
  }

  @Test
  void aStartRefusedByTheLateSagaCheckStopsWhatAnEarlierStartupListenerStarted() {
    StartedTier.started = false;
    StartedTier.stopped = false;
    Application application =
        start(
            null,
            Map.of(STARTED_TIER, "true", "streamrune.saga.subscriptions.nope.parallelism", "2"),
            Set.of());
    application.close();
    assertFalse(application.started(), "the late check must refuse the start");
    assertTrue(StartedTier.started, "the listener must have started before the refusal");
    assertTrue(StartedTier.stopped, "the refused start must stop the started listener");
  }

  /**
   * With {@code streamrune.runner-lifecycle-enabled=false} nothing starts the integration's
   * projection runners, so the startup line counts no runner projection; the inline projection
   * still runs in the command bus.
   */
  @Test
  void theStartupLineLeavesOutTheRunnersNothingStartsWithTheLifecycleOff() {
    try (Application application =
        start(
            null,
            Map.of(
                "streamrune.runner-lifecycle-enabled",
                "false",
                "streamrune.subscription.single-active-consumer.enabled",
                "false"),
            Set.of(
                ContractBeans.ContractProjection.class,
                ContractBeans.ContractScheduledProjection.class,
                ContractBeans.ContractInlineProjection.class))) {
      assertTrue(application.started(), application::startupFailureMessage);
      List<String> lines =
          application.startupLogLines().stream()
              .filter(line -> line.contains("| Projections: "))
              .toList();
      assertEquals(1, lines.size(), () -> String.join("\n", application.startupLogLines()));
      assertTrue(lines.getFirst().endsWith("| Projections: 1 active"), lines::getFirst);
    }
  }

  /**
   * The property that declares the {@link ApplicationBeans#lookupProjection} of a start: a
   * constructor-injected bean of the single-instance scenario.
   */
  static final String LOOKUP_PROJECTION = "contract.lookup-projection";

  /**
   * The property that declares the {@link ApplicationBeans#atLeastOnceStoreProjection} of a start:
   * a constructor-injected bean of the single-instance scenario.
   */
  static final String AT_LEAST_ONCE_STORE_PROJECTION = "contract.at-least-once-store-projection";

  /**
   * The property that declares the {@link ApplicationBeans#backendOutboxStore} of a start: the
   * contract's {@link ContractBeans.BackendOutboxStore}, an outbox store built from the {@code
   * BackendStores} bean.
   */
  static final String BACKEND_OUTBOX_STORE = "contract.backend-outbox-store";

  static final String RECORDING_COMMAND_BUS = "contract.recording-command-bus";
  static final String HIDING_COMMAND_BUS = "contract.hiding-command-bus";
  static final String CRYPTO_ENGINE = "contract.crypto-engine";
  static final String PREFERRED_CRYPTO_ENGINE = "contract.preferred-crypto-engine";
  static final String SECOND_CRYPTO_ENGINE = "contract.second-crypto-engine";
  static final String SWEPT_SAGA_STORE = "contract.swept-saga-store";
  static final String FIRST_SWEPT_SAGA = "contract.first-swept-saga";
  static final String ONE_SWEEPER_ONLY_ONE = "contract.one-sweeper-only-one";
  static final String ONE_SWEEPER_ONLY_OTHER = "contract.one-sweeper-only-other";

  /**
   * The property that declares each bean of the parity contract that {@code ApplicationBeans}
   * makes.
   */
  private static final Map<Class<?>, String> PARITY_BEANS =
      Map.of(
          ParityBeans.RecordingCommandBus.class, RECORDING_COMMAND_BUS,
          ParityBeans.HidingCommandBus.class, HIDING_COMMAND_BUS,
          ContractBeans.CryptoEngineBean.class, CRYPTO_ENGINE,
          ParityBeans.PreferredCryptoEngine.class, PREFERRED_CRYPTO_ENGINE,
          ParityBeans.SecondCryptoEngine.class, SECOND_CRYPTO_ENGINE,
          ParityBeans.SweptSagaStore.class, SWEPT_SAGA_STORE,
          ParityBeans.FirstSweptSaga.class, FIRST_SWEPT_SAGA,
          ParityBeans.OneSweeperOnly.One.class, ONE_SWEEPER_ONLY_ONE,
          ParityBeans.OneSweeperOnly.Other.class, ONE_SWEEPER_ONLY_OTHER);

  /**
   * The application's beans that Micronaut must know at compile time, each declared only for a
   * start that sets its property.
   */
  @Factory
  static class ApplicationBeans {

    /** The DataSource of the current start; one start runs at a time. */
    static volatile DataSource current;

    @Singleton
    @Bean(preDestroy = "close")
    @Requires(property = DATA_SOURCE, value = "true")
    ApplicationDataSource dataSource() {
      return new ApplicationDataSource(current);
    }

    @Singleton
    @Requires(property = UNGATED_SAGA_RUNNER, value = "true")
    SagaRunner<ContractSagaState> ungatedSagaRunner() {
      return new UngatedSagaRunner().get();
    }

    @Singleton
    @Primary
    @Requires(property = RECORDING_COMMAND_BUS, value = "true")
    ParityBeans.RecordingCommandBus recordingCommandBus(VirtualThreadCommandBus bus) {
      return new ParityBeans.RecordingCommandBus(bus);
    }

    @Singleton
    @Primary
    @Requires(property = HIDING_COMMAND_BUS, value = "true")
    ParityBeans.HidingCommandBus hidingCommandBus(VirtualThreadCommandBus bus) {
      return new ParityBeans.HidingCommandBus(bus);
    }

    @Singleton
    @Requires(property = CRYPTO_ENGINE, value = "true")
    CryptoEngine cryptoEngine() {
      return new ContractBeans.CryptoEngineBean().get();
    }

    @Singleton
    @Primary
    @Requires(property = PREFERRED_CRYPTO_ENGINE, value = "true")
    CryptoEngine preferredCryptoEngine() {
      return new ParityBeans.PreferredCryptoEngine().get();
    }

    @Singleton
    @Requires(property = SECOND_CRYPTO_ENGINE, value = "true")
    CryptoEngine secondCryptoEngine() {
      return new ParityBeans.SecondCryptoEngine().get();
    }

    @Singleton
    @Requires(property = SWEPT_SAGA_STORE, value = "true")
    org.streamrune.core.saga.SagaStore sweptSagaStore() {
      return new ParityBeans.SweptSagaStore().get();
    }

    @Singleton
    @Requires(property = FIRST_SWEPT_SAGA, value = "true")
    SagaRunner<ContractSagaState> firstSweptSaga() {
      return new ParityBeans.FirstSweptSaga().get();
    }

    @Singleton
    @Requires(property = ONE_SWEEPER_ONLY_ONE, value = "true")
    SagaRunner<ContractSagaState> oneSweeperOnlyOne() {
      return new ParityBeans.OneSweeperOnly.One().get();
    }

    @Singleton
    @Requires(property = ONE_SWEEPER_ONLY_OTHER, value = "true")
    SagaRunner<ContractSagaState> oneSweeperOnlyOther() {
      return new ParityBeans.OneSweeperOnly.Other().get();
    }

    @Singleton
    @Requires(property = SAGA_STORE_NOBODY_DRIVES, value = "true")
    org.streamrune.core.saga.SagaStore sagaStoreWithASagaNobodyDrives() {
      return new ContractBeans.SagaStoreWithASagaNobodyDrives().get();
    }

    @Singleton
    @Requires(property = UNREADABLE_SAGA_STORE, value = "true")
    org.streamrune.core.saga.SagaStore unreadableSagaStore() {
      return new ContractBeans.UnreadableSagaStore().get();
    }

    @Singleton
    @Requires(property = UPCASTER_OF_AN_UNKNOWN_TYPE, value = "true")
    org.streamrune.core.upcasting.EventUpcaster upcasterOfAnUnknownType() {
      return new ContractBeans.UpcasterOfAnUnknownType().get();
    }

    @Singleton
    @Requires(property = UPCASTER_BELOW_VERSION_ONE, value = "true")
    org.streamrune.core.upcasting.EventUpcaster upcasterBelowVersionOne() {
      return new ContractBeans.UpcasterBelowVersionOne().get();
    }

    @Singleton
    @Requires(property = TIMEOUT_RUNNER_NOBODY_DRIVES, value = "true")
    org.streamrune.runtime.SagaTimeoutRunner<ContractSagaState> timeoutRunnerOfASagaNobodyDrives() {
      return new ContractBeans.TimeoutRunnerOfASagaNobodyDrives().get();
    }

    @Singleton
    @Requires(property = SAGA_WITH_SUBSCRIPTION, value = "true")
    SagaRunner<ContractSagaState> sagaWithSubscription() {
      return new SagaWithSubscription().get();
    }

    @Singleton
    @Requires(property = SAGA_WITH_BUILDER_PARALLELISM, value = "true")
    SagaRunner<ContractSagaState> sagaWithBuilderParallelism() {
      return new SagaWithBuilderParallelism().get();
    }

    @Singleton
    @Requires(property = COMMAND_REGISTRATION, value = "true")
    DeciderRegistration<ContractCommand, ContractCommandState, ContractCommandExecuted>
        contractCommandRegistration() {
      return new ContractCommandRegistration().get();
    }

    @Singleton
    @Requires(property = CONSTRAINED_COMMAND_REGISTRATION, value = "true")
    DeciderRegistration<
            ContractBeans.ConstrainedCommand, ContractCommandState, ContractCommandExecuted>
        constrainedCommandRegistration() {
      return new ContractBeans.ConstrainedCommandRegistration().get();
    }

    @Singleton
    @Requires(property = DEFAULT_STORE_PROJECTION, value = "true")
    DefaultStoreProjection defaultStoreProjection(ProjectionRepository repository) {
      return new DefaultStoreProjection(repository);
    }

    @Singleton
    @Requires(property = BUS_INLINE_PROJECTION, value = "true")
    ContractBeans.BusInlineProjection busInlineProjection(CommandBus bus) {
      return new ContractBeans.BusInlineProjection(bus);
    }

    @Singleton
    @Requires(property = BUS_CONTINUOUS_PROJECTION, value = "true")
    ContractBeans.BusContinuousProjection busContinuousProjection(CommandBus bus) {
      return new ContractBeans.BusContinuousProjection(bus);
    }

    @Singleton
    @Requires(property = BUS_QUERY_AUTHORIZER, value = "true")
    ContractBeans.BusQueryAuthorizer busQueryAuthorizer(CommandBus bus) {
      return new ContractBeans.BusQueryAuthorizer(bus);
    }

    @Singleton
    @Requires(property = LOOKUP_PROJECTION, value = "true")
    LookupProjection lookupProjection(ProjectionRepository repository) {
      return new LookupProjection(repository);
    }

    @Singleton
    @Requires(property = AT_LEAST_ONCE_STORE_PROJECTION, value = "true")
    AtLeastOnceStoreProjection atLeastOnceStoreProjection(ProjectionRepository repository) {
      return new AtLeastOnceStoreProjection(repository);
    }

    @Singleton
    @Requires(property = BACKEND_OUTBOX_STORE, value = "true")
    OutboxStore backendOutboxStore(BackendStores stores) {
      return ContractBeans.BackendOutboxStore.from(stores);
    }
  }

  /**
   * The contract's {@link DispatchingRoute} as a Micronaut application writes it: a controller that
   * executes the command through the command bus bean and binds nothing itself.
   */
  @Controller(DispatchingRoute.PATH)
  @Requires(property = DISPATCHING_ROUTE, value = "true")
  static class DispatchingController {

    private final CommandBus commandBus;

    DispatchingController(CommandBus commandBus) {
      this.commandBus = commandBus;
    }

    @Post("/{id}")
    io.micronaut.http.HttpResponse<String> dispatch(String id) {
      commandBus.execute(new ContractCommand(id));
      return io.micronaut.http.HttpResponse.ok("executed");
    }
  }

  /** The contract's {@link ContractBeans.ApplicationAuthorizationHandler} on Micronaut. */
  @Singleton
  @Produces
  @Requires(property = AUTHORIZATION_HANDLER, value = "true")
  static class AuthorizationHandler
      implements ExceptionHandler<AuthorizationException, io.micronaut.http.HttpResponse<?>> {

    @Override
    public io.micronaut.http.HttpResponse<?> handle(
        HttpRequest request, AuthorizationException denial) {
      return io.micronaut.http.HttpResponse.status(
              ContractBeans.ApplicationAuthorizationHandler.STATUS, "refused")
          .body("the application's answer");
    }
  }

  /** The contract's {@link ContractBeans.ApplicationDomainExceptionHandler} on Micronaut. */
  @Singleton
  @Produces
  @Requires(property = DOMAIN_EXCEPTION_HANDLER, value = "true")
  static class DomainExceptionHandler
      implements ExceptionHandler<DomainException, io.micronaut.http.HttpResponse<?>> {

    @Override
    public io.micronaut.http.HttpResponse<?> handle(
        HttpRequest request, DomainException rejection) {
      return io.micronaut.http.HttpResponse.status(
              ContractBeans.ApplicationDomainExceptionHandler.STATUS, "rejected")
          .body("the application's answer");
    }
  }

  /**
   * The application's DataSource as a bean the context closes: every call goes to the given one,
   * and closing it closes that one when it is closeable, as closing a connection pool does.
   */
  static final class ApplicationDataSource implements DataSource, AutoCloseable {

    private final DataSource delegate;

    ApplicationDataSource(DataSource delegate) {
      this.delegate = delegate;
    }

    @Override
    public java.sql.Connection getConnection() throws SQLException {
      return delegate.getConnection();
    }

    @Override
    public java.sql.Connection getConnection(String username, String password) throws SQLException {
      return delegate.getConnection(username, password);
    }

    @Override
    public java.io.PrintWriter getLogWriter() throws SQLException {
      return delegate.getLogWriter();
    }

    @Override
    public void setLogWriter(java.io.PrintWriter out) throws SQLException {
      delegate.setLogWriter(out);
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
      delegate.setLoginTimeout(seconds);
    }

    @Override
    public int getLoginTimeout() throws SQLException {
      return delegate.getLoginTimeout();
    }

    @Override
    public java.util.logging.Logger getParentLogger()
        throws java.sql.SQLFeatureNotSupportedException {
      return delegate.getParentLogger();
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
      return type.isInstance(this) ? type.cast(this) : delegate.unwrap(type);
    }

    @Override
    public boolean isWrapperFor(Class<?> type) throws SQLException {
      return type.isInstance(this) || delegate.isWrapperFor(type);
    }

    @Override
    public void close() throws Exception {
      if (delegate instanceof AutoCloseable closeable) {
        closeable.close();
      }
    }
  }

  /**
   * Started by the first behaviour that needs PostgreSQL, stopped after the class; the multi-store
   * scenario's test class shares it.
   */
  private static PostgreSQLContainer postgres;

  private static final AtomicInteger DATABASES = new AtomicInteger();

  private static final ObjectMapper JSON = new ObjectMapper();

  @AfterAll
  static synchronized void stopPostgres() {
    if (postgres != null) {
      postgres.stop();
      postgres = null;
    }
  }

  @Override
  protected Application start(
      DataSource dataSource, Map<String, String> properties, Set<Class<?>> extraBeans) {
    Map<String, Object> configuration = new HashMap<>(properties);
    configuration.put("micronaut.server.port", "-1");
    configuration.put("micronaut.security.enabled", "false");
    configuration.put("endpoints.health.details-visible", "ANONYMOUS");
    List<Object> singletons = new ArrayList<>();
    if (dataSource == null) {
      singletons.add(new InMemoryEventStore(TYPES));
      if (!extraBeans.contains(ContractBeans.NoEventTypeRegistry.class)) {
        // The registry the in-memory store reads with names the events the bus appends.
        singletons.add(TYPES);
      }
      if (!extraBeans.contains(ContractBeans.NoOffsetStore.class)) {
        singletons.add(new InMemoryOffsetStore());
      }
    } else {
      ApplicationBeans.current = dataSource;
      configuration.put(DATA_SOURCE, "true");
    }
    for (Class<?> beanClass : extraBeans) {
      if (beanClass == ContractBeans.NoEventTypeRegistry.class
          || beanClass == ContractBeans.NoOffsetStore.class) {
        continue;
      }
      String declaredBy = PARITY_BEANS.get(beanClass);
      if (declaredBy != null) {
        configuration.put(declaredBy, "true");
        continue;
      }
      if (beanClass == UngatedSagaRunner.class) {
        configuration.put(UNGATED_SAGA_RUNNER, "true");
      } else if (beanClass == ContractBeans.SagaStoreWithASagaNobodyDrives.class) {
        configuration.put(SAGA_STORE_NOBODY_DRIVES, "true");
      } else if (beanClass == ContractBeans.UnreadableSagaStore.class) {
        configuration.put(UNREADABLE_SAGA_STORE, "true");
      } else if (beanClass == ContractBeans.UpcasterOfAnUnknownType.class) {
        configuration.put(UPCASTER_OF_AN_UNKNOWN_TYPE, "true");
      } else if (beanClass == ContractBeans.UpcasterBelowVersionOne.class) {
        configuration.put(UPCASTER_BELOW_VERSION_ONE, "true");
      } else if (beanClass == ContractBeans.TimeoutRunnerOfASagaNobodyDrives.class) {
        configuration.put(TIMEOUT_RUNNER_NOBODY_DRIVES, "true");
      } else if (beanClass == SagaWithSubscription.class) {
        configuration.put(SAGA_WITH_SUBSCRIPTION, "true");
      } else if (beanClass == SagaWithBuilderParallelism.class) {
        configuration.put(SAGA_WITH_BUILDER_PARALLELISM, "true");
      } else if (beanClass == ContractCommandRegistration.class) {
        configuration.put(COMMAND_REGISTRATION, "true");
      } else if (beanClass == ContractBeans.ConstrainedCommandRegistration.class) {
        configuration.put(CONSTRAINED_COMMAND_REGISTRATION, "true");
      } else if (beanClass == DispatchingRoute.class) {
        configuration.put(DISPATCHING_ROUTE, "true");
      } else if (beanClass == ContractBeans.ApplicationAuthorizationHandler.class) {
        configuration.put(AUTHORIZATION_HANDLER, "true");
      } else if (beanClass == ContractBeans.ApplicationDomainExceptionHandler.class) {
        configuration.put(DOMAIN_EXCEPTION_HANDLER, "true");
      } else if (beanClass == DefaultStoreProjection.class) {
        configuration.put(DEFAULT_STORE_PROJECTION, "true");
      } else if (beanClass == ContractBeans.BusInlineProjection.class) {
        configuration.put(BUS_INLINE_PROJECTION, "true");
      } else if (beanClass == ContractBeans.BusContinuousProjection.class) {
        configuration.put(BUS_CONTINUOUS_PROJECTION, "true");
      } else if (beanClass == ContractBeans.BusQueryAuthorizer.class) {
        configuration.put(BUS_QUERY_AUTHORIZER, "true");
      } else if (beanClass == LookupProjection.class) {
        configuration.put(LOOKUP_PROJECTION, "true");
      } else if (beanClass == AtLeastOnceStoreProjection.class) {
        configuration.put(AT_LEAST_ONCE_STORE_PROJECTION, "true");
      } else if (beanClass == ContractBeans.BackendOutboxStore.class) {
        configuration.put(BACKEND_OUTBOX_STORE, "true");
      } else if (ContractBeans.injected(beanClass)) {
        throw new IllegalArgumentException(
            beanClass.getName()
                + " is constructor-injected: declare it in ApplicationBeans, gated by a property");
      } else {
        singletons.add(ContractBeans.create(beanClass));
      }
    }
    Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
    ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    root.addAppender(log);
    // The framework's INFO lines are part of what the start logged, see startupLogLines(); the
    // test logging configuration keeps the root at WARN.
    Logger framework = (Logger) LoggerFactory.getLogger("org.streamrune");
    Level frameworkLevel = framework.getLevel();
    framework.setLevel(Level.INFO);
    ApplicationContext context = null;
    try {
      context =
          ApplicationContext.builder()
              .properties(configuration)
              .singletons(singletons.toArray())
              .build();
      context.start();
      EmbeddedServer server = context.getBean(EmbeddedServer.class);
      server.start();
      return new MicronautApplication(context, server, null, lines(log));
    } catch (RuntimeException e) {
      if (context != null) {
        if (context.isRunning()) {
          context.close();
        } else {
          stopStartedListeners(context);
        }
      }
      return new MicronautApplication(null, null, messages(e), lines(log));
    } finally {
      root.detachAppender(log);
      framework.setLevel(frameworkLevel);
    }
  }

  /**
   * Stops what the startup listeners of a start that failed have started. Micronaut does not stop a
   * context whose start threw ({@code stop()} acts on a running context only), so a start refused
   * by a late startup listener would leave the runners an earlier listener started running in the
   * test JVM: every startup listener that has been created and is {@code AutoCloseable} is closed,
   * as the context's shutdown closes it, {@link AppendSignalLifecycle} among them.
   */
  static void stopStartedListeners(ApplicationContext context) {
    for (var registration : context.getActiveBeanRegistrations(ApplicationEventListener.class)) {
      if (registration.bean() instanceof AutoCloseable started) {
        try {
          started.close();
        } catch (Exception e) {
          throw new IllegalStateException("cannot stop " + started.getClass().getName(), e);
        }
      }
    }
  }

  /** Micronaut's validator is always there: micronaut-validation is a dependency of the module. */
  @Override
  protected boolean logsThatCommandValidationHasNothingToCheck() {
    return false;
  }

  /**
   * The integration validates through Micronaut's validator, which reads only classes with a bean
   * introspection, and the contract's command has none.
   */
  @Override
  protected boolean checksConstraintsOfAPlainCommand() {
    return false;
  }

  @Override
  protected DataSource database() {
    synchronized (MicronautIntegrationWiringContractTest.class) {
      if (postgres == null) {
        postgres = PostgresTestImage.container();
        postgres.start();
      }
    }
    String database = "contract_" + DATABASES.incrementAndGet();
    try (var admin =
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
    return application.bean(SagaCompensationRetryLifecycle.class).sweepers();
  }

  @Override
  protected Map<String, String> configurationDefaults(Application application) {
    try {
      var oracle =
          ConfigurationDocLintTest.oracleOf(
              application.bean(StreamRuneMicronautProperties.class),
              application.bean(StreamRuneMicronautCryptoProperties.class));
      assertEquals(List.of(), oracle.conflicts());
      return oracle.keys();
    } catch (ClassNotFoundException e) {
      throw new IllegalStateException(e);
    }
  }

  private static List<String> lines(ListAppender<ILoggingEvent> log) {
    List<String> lines = new ArrayList<>();
    for (ILoggingEvent event : List.copyOf(log.list)) {
      if (event.getLevel().isGreaterOrEqual(Level.WARN)
          || (event.getLevel() == Level.INFO
              && event.getLoggerName().startsWith("org.streamrune"))) {
        lines.add(
            event.getLevel() + " " + event.getLoggerName() + ": " + event.getFormattedMessage());
      }
    }
    return lines;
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

  /** A started Micronaut application, or a refused start. */
  private final class MicronautApplication implements Application {

    private final ApplicationContext context;
    private final EmbeddedServer server;
    private final String failure;
    private final List<String> logLines;

    MicronautApplication(
        ApplicationContext context, EmbeddedServer server, String failure, List<String> logLines) {
      this.context = context;
      this.server = server;
      this.failure = failure;
      this.logLines = logLines;
    }

    @Override
    public boolean started() {
      return context != null;
    }

    @Override
    public String startupFailureMessage() {
      return failure;
    }

    @Override
    public <T> T bean(Class<T> type) {
      return context.getBean(type);
    }

    @Override
    public HttpResponse http(String method, String path, Map<String, String> headers, String body) {
      return ContractHttp.send(server.getPort(), method, path, headers, body);
    }

    @Override
    public Map<String, Object> health() {
      HttpResponse response = http("GET", "/health", Map.of("Accept", "application/json"), null);
      Map<String, Object> endpoint;
      try {
        endpoint = JSON.readValue(response.body(), new TypeReference<Map<String, Object>>() {});
      } catch (IOException e) {
        throw new UncheckedIOException("the health endpoint answered " + response, e);
      }
      if (endpoint.get("details") instanceof Map<?, ?> checks
          && checks.get(healthCheckName()) instanceof Map<?, ?> check) {
        Map<String, Object> health = new LinkedHashMap<>();
        health.put("status", check.get("status"));
        health.put("details", check.get("details"));
        return health;
      }
      return Map.of();
    }

    @Override
    public List<String> startupLogLines() {
      return logLines;
    }

    @Override
    public void close() {
      if (context != null) {
        server.stop();
        context.close();
      }
    }
  }
}
