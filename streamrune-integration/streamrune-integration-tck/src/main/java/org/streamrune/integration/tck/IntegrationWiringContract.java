package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.QueryBus;
import org.streamrune.core.ValidationException;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.integration.AuthorizationExceptionMapping;
import org.streamrune.integration.CommandNamesWiring;
import org.streamrune.integration.EventTypeRegistryWiringMessages;
import org.streamrune.integration.MisspelledPropertyNames;
import org.streamrune.integration.OutboxWiringMessages;
import org.streamrune.integration.ProjectionDiscoveryMessages;
import org.streamrune.integration.RequestIdentityPolicy;
import org.streamrune.integration.SnapshotPurgeSetting;
import org.streamrune.integration.tck.ContractBeans.AcceptingOutboxPublisher;
import org.streamrune.integration.tck.ContractBeans.ApplicationAppendSignal;
import org.streamrune.integration.tck.ContractBeans.ApplicationAuthorizationHandler;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandBus;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandBusNamedOtherwise;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandBusOfAnotherContext;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandBusOfAnotherContextNamedApart;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandBusOfAnotherContextWithBothContextsTypes;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandBusWithBothContextsTypes;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandBusWithTheNames;
import org.streamrune.integration.tck.ContractBeans.ApplicationCommandInterceptor;
import org.streamrune.integration.tck.ContractBeans.ApplicationContinuousRunner;
import org.streamrune.integration.tck.ContractBeans.ApplicationDomainExceptionHandler;
import org.streamrune.integration.tck.ContractBeans.ApplicationInlineInterceptor;
import org.streamrune.integration.tck.ContractBeans.ApplicationLocker;
import org.streamrune.integration.tck.ContractBeans.ApplicationScheduledRunner;
import org.streamrune.integration.tck.ContractBeans.ApplicationTracing;
import org.streamrune.integration.tck.ContractBeans.BackendOutboxStore;
import org.streamrune.integration.tck.ContractBeans.BatchRecordingProjection;
import org.streamrune.integration.tck.ContractBeans.BothContextsCommandTypes;
import org.streamrune.integration.tck.ContractBeans.BusContinuousProjection;
import org.streamrune.integration.tck.ContractBeans.BusInlineProjection;
import org.streamrune.integration.tck.ContractBeans.BusQueryAuthorizer;
import org.streamrune.integration.tck.ContractBeans.CacheAwareProjectionBean;
import org.streamrune.integration.tck.ContractBeans.CommandInboxBean;
import org.streamrune.integration.tck.ContractBeans.ConstrainedCommand;
import org.streamrune.integration.tck.ContractBeans.ConstrainedCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandExecuted;
import org.streamrune.integration.tck.ContractBeans.ContractCommandNames;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractCommandTypes;
import org.streamrune.integration.tck.ContractBeans.ContractEventTypes;
import org.streamrune.integration.tck.ContractBeans.ContractInlineProjection;
import org.streamrune.integration.tck.ContractBeans.ContractOutboxMapper;
import org.streamrune.integration.tck.ContractBeans.ContractProjection;
import org.streamrune.integration.tck.ContractBeans.ContractScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.CryptoEngineBean;
import org.streamrune.integration.tck.ContractBeans.DeadLetterQueueBean;
import org.streamrune.integration.tck.ContractBeans.DefaultAliasProjection;
import org.streamrune.integration.tck.ContractBeans.DenyingPolicy;
import org.streamrune.integration.tck.ContractBeans.DispatchingRoute;
import org.streamrune.integration.tck.ContractBeans.EffectRecordingProjection;
import org.streamrune.integration.tck.ContractBeans.EventsProcessed;
import org.streamrune.integration.tck.ContractBeans.EvictingInlineProjection;
import org.streamrune.integration.tck.ContractBeans.EvictingProjection;
import org.streamrune.integration.tck.ContractBeans.EvictingScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.FirstLeadership;
import org.streamrune.integration.tck.ContractBeans.HeadStartInlineProjection;
import org.streamrune.integration.tck.ContractBeans.HeadStartProjection;
import org.streamrune.integration.tck.ContractBeans.HeadStartScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.IdentifiedCallers;
import org.streamrune.integration.tck.ContractBeans.NameResolvingEventTypes;
import org.streamrune.integration.tck.ContractBeans.NoEventTypeRegistry;
import org.streamrune.integration.tck.ContractBeans.OpenTelemetryBean;
import org.streamrune.integration.tck.ContractBeans.OtherContext;
import org.streamrune.integration.tck.ContractBeans.OtherContractCommandNames;
import org.streamrune.integration.tck.ContractBeans.OtherContractCommandTypes;
import org.streamrune.integration.tck.ContractBeans.OutboxStoreBean;
import org.streamrune.integration.tck.ContractBeans.RecordingAuditStore;
import org.streamrune.integration.tck.ContractBeans.RecordingCacheInvalidator;
import org.streamrune.integration.tck.ContractBeans.RefusingEvictingProjection;
import org.streamrune.integration.tck.ContractBeans.SagaWithBuilderParallelism;
import org.streamrune.integration.tck.ContractBeans.SagaWithSubscription;
import org.streamrune.integration.tck.ContractBeans.SecondCacheInvalidator;
import org.streamrune.integration.tck.ContractBeans.SecondLeadership;
import org.streamrune.integration.tck.ContractBeans.SizedInlineProjection;
import org.streamrune.integration.tck.ContractBeans.SizedProjection;
import org.streamrune.integration.tck.ContractBeans.SizedScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.UngatedSagaRunner;
import org.streamrune.integration.tck.ContractBeans.UnsizedProjection;
import org.streamrune.integration.tck.ContractBeans.UnsizedScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.UnstatedStartProjection;
import org.streamrune.integration.tck.ContractBeans.UnstatedStartScheduledProjection;
import org.streamrune.integration.tck.ContractBeans.ZeroSizedProjection;
import org.streamrune.runtime.BackgroundStopTimeout;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.DeadLetterRetentionSweeper;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.GraalJitGuard;
import org.streamrune.runtime.InboxRetentionSweeper;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.OutboxRetentionSweeper;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.ProjectionState;
import org.streamrune.runtime.PushListenerAware;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaDeadLetterRetentionSweeper;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.SseEventFeed;
import org.streamrune.runtime.SseEventPublisher;
import org.streamrune.runtime.TracingCommandInterceptor;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * The wiring rules the Spring, Quarkus and Micronaut integrations keep alike, as tests that run in
 * each integration's own test sources against its own container. A subclass implements the hooks
 * below over its framework, and inherits the tests: each starts an application through {@link
 * #start} and asserts what the application's user observes — a refused start and its message, an
 * HTTP answer, the health check, a startup log line, the order of shutdown, the bound defaults.
 *
 * <p>A rule that crosses the three integrations gets its test here, so an integration that drifts
 * from the others shows as the red test of its subclass. Each integration keeps its own tests of
 * how it implements a rule; these are the floor the three share.
 *
 * <p>An application starts without a database unless its rule needs one: the test kit's in-memory
 * event store, and the beans of {@link ContractBeans} in the place of the stores the rule involves.
 * The health check, the shutdown order and the backend's stores ({@code BackendStores}, the default
 * read-model store's alias, an outbox built from the stores) run on a database of the backend the
 * subclass selects ({@link #database()}): PostgreSQL, the default backend, or SQLite.
 *
 * <p>A subclass on a backend that serves one application instance per database, SQLite, answers
 * {@link #supportsMultiInstance()} with {@code false}: the parts of a rule that need what only a
 * backend serving several instances has (a real single-active-consumer lease, with its epochs above
 * 0, LISTEN/NOTIFY, advisory locks, a second process on the database) are then left out, each where
 * its test says so, and what the single-instance backend does in their place is asserted.
 */
public abstract class IntegrationWiringContract {

  /**
   * The stream the SSE requests of {@link #failClosedIdentityAnswers403WithoutAnIdentity} ask for.
   */
  static final String STREAM = "/api/sse/order/order-1";

  /** Creates the contract. */
  public IntegrationWiringContract() {}

  /**
   * Starts an application of this integration, the way an application with this configuration and
   * these beans starts.
   *
   * <p>Without a {@code dataSource} the application has no database: its event store and offset
   * store are the test kit's in-memory ones, declared as an application declares its own, and the
   * {@code EventTypeRegistry} the event store reads with is declared beside them, unless {@code
   * extraBeans} lists {@link ContractBeans.NoEventTypeRegistry}, which declares nothing itself.
   * With one, it is the application's {@code DataSource}: the integration builds the selected
   * backend's event store and stores on it, and the container closes it when the application
   * closes, at the point where it closes an application's connection pool. A subclass on another
   * backend than {@code postgres} selects it ({@code streamrune.backend}) for each start on a
   * database.
   *
   * @param dataSource the application's {@code DataSource}, or {@code null} for an application
   *     without a database
   * @param properties the application's configuration, keys and values as a properties file writes
   *     them
   * @param extraBeans the beans the application declares, classes of {@link ContractBeans} read as
   *     {@link ContractBeans#beanType(Class)} and {@link ContractBeans#create(Class)} read them
   * @return the application, started or refused: a refused start is an application whose {@link
   *     Application#started()} is {@code false}, not an exception
   */
  protected abstract Application start(
      DataSource dataSource, Map<String, String> properties, Set<Class<?>> extraBeans);

  /**
   * A {@code DataSource} on an empty database of the backend this subclass runs on, one that no
   * earlier call returned: a PostgreSQL database, or a SQLite database file with the connection
   * settings the SQLite backend requires.
   *
   * @return the data source
   */
  protected abstract DataSource database();

  /**
   * A {@code DataSource} on the same database as {@code database}, for an application that starts
   * after the container of an earlier one closed it.
   *
   * @param database a data source {@link #database()} returned
   * @return {@code database} itself, unless a subclass hands out one that a container closes
   */
  protected DataSource reopened(DataSource database) {
    return database;
  }

  /**
   * The name of the backend the applications started on {@link #database()} run on, as their {@code
   * BackendStores} bean reports it.
   *
   * @return {@code postgres}, the default backend, unless a subclass selects another
   */
  protected String backendName() {
    return "postgres";
  }

  /**
   * Whether the backend this subclass runs on serves several application instances on one database.
   * PostgreSQL does: a real single-active-consumer lease with epochs above 0, LISTEN/NOTIFY,
   * advisory locks, a second process on the same database. SQLite does not: its leadership is
   * {@code NOOP} (no lease is taken, every epoch is 0), it polls, and its instance guard refuses a
   * second process. Where this answers {@code false}, a test leaves out the part of its rule that
   * needs several instances, and says so.
   *
   * @return {@code true} unless a subclass runs on a single-instance backend
   */
  protected boolean supportsMultiInstance() {
    return true;
  }

  /**
   * Whether the applications started on {@link #database()} run on a PostgreSQL server: one whose
   * event store sends {@code NOTIFY}, whose sessions {@code pg_stat_activity} lists, and on which a
   * test may terminate a session. The push-delivery tests read the server; where this answers
   * {@code false} on a backend that serves several instances, they leave their rule out.
   *
   * @return {@link #supportsMultiInstance()}, unless a subclass runs on a database that only stands
   *     in for PostgreSQL
   */
  protected boolean runsOnPostgresServer() {
    return supportsMultiInstance();
  }

  /**
   * The name under which this integration's health endpoint reports the StreamRune check, as the
   * production guide's table of health checks states it.
   *
   * @return the check name
   */
  protected abstract String healthCheckName();

  /**
   * The configuration defaults of a started application, read with {@link ConfigurationOracle}: the
   * integration's properties beans, taken from the application, merged ({@link
   * ConfigurationOracle#merge}) with the keys the integration reads outside them, its bean
   * conditions and its lookups, as its {@code ConfigurationDocLintTest} reads them.
   *
   * @param application a started application with no configuration of its own
   * @return each key with its default as {@link DefaultRendering} writes it
   */
  protected abstract Map<String, String> configurationDefaults(Application application);

  /**
   * The compensation-retry sweepers of a started application, one per {@code SagaRunner} bean. They
   * are no beans: the integration builds and owns them.
   *
   * @param application a started application
   * @return the sweepers that the integration builds for the application
   */
  protected abstract List<SagaCompensationRetrySweeper<?>> compensationRetrySweepers(
      Application application);

  /**
   * Whether the integration, as this test JVM runs it, checks the Jakarta constraints of {@link
   * ContractBeans.ConstrainedCommand}, a plain record with no framework annotation: a Bean
   * Validation provider is on the class path, and the validator the integration builds reads the
   * record by reflection. Where it does not, a start that registers the command with command
   * validation enabled is refused.
   *
   * @return {@code true} when the command's constraints are checked on dispatch
   */
  protected abstract boolean checksConstraintsOfAPlainCommand();

  /**
   * Whether the integration, as this test JVM runs it, has no Bean Validation provider to build its
   * command validation interceptor with, and therefore logs, on a start whose commands declare no
   * constraint, the INFO line {@code CommandConstraints.NOTHING_TO_VALIDATE}. A test JVM can only
   * show the side of the rule its class path allows: one with a provider shows a constrained
   * command checked, one without shows it refused.
   *
   * @return {@code true} on Spring Boot and Quarkus without a provider
   */
  protected abstract boolean logsThatCommandValidationHasNothingToCheck();

  /**
   * How long a test waits for a running application to reach the state it asserts: its projection
   * runner to report its subscription, or to poll the database.
   *
   * @return twenty seconds, unless a subclass waits otherwise
   */
  protected Duration patience() {
    return Duration.ofSeconds(20);
  }

  /**
   * With the outbox enabled, an outbox store, and neither an {@code OutboxPublisher} nor an
   * application's {@code OutboxPoller}, nothing would relay the entries the event store writes: the
   * start is refused with the message of {@code OutboxWiringMessages.noPublisher}.
   */
  @Test
  public void outboxEnabledWithoutRelayRefusesStart() {
    try (Application application =
        start(null, Map.of("streamrune.outbox.enabled", "true"), Set.of(OutboxStoreBean.class))) {
      assertRefused(application, OutboxWiringMessages.noPublisher());
    }
  }

  /**
   * An application that registers a decider and declares no {@code EventTypeRegistry} could not
   * name the events that decider returns: the start is refused with the message of {@code
   * EventTypeRegistryWiringMessages.noRegistry}.
   */
  @Test
  public void decidersWithoutAnEventTypeRegistryRefuseStart() {
    try (Application application =
        start(
            null, Map.of(), Set.of(NoEventTypeRegistry.class, ContractCommandRegistration.class))) {
      assertRefused(application, EventTypeRegistryWiringMessages.noRegistry(1));
    }
  }

  /**
   * An application that registers a decider and declares a registry that only resolves names,
   * leaving {@code EventTypeRegistry#eventTypeOf} to its default, could name no event that decider
   * returns: every command would fail after its decider ran. The start is refused, and the refusal
   * names the method to implement.
   */
  @Test
  public void decidersWithARegistryThatCannotNameEventsRefuseStart() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                NoEventTypeRegistry.class,
                NameResolvingEventTypes.class,
                ContractCommandRegistration.class))) {
      assertRefused(application, "eventTypeOf(Class) threw UnsupportedOperationException");
    }
  }

  /**
   * A {@code CommandNames} bean reaches the command bus the integration builds: the bus stores the
   * contract command under the name the bean pins, not under its simple class name.
   */
  @Test
  public void aCommandNamesBeanNamesTheCommandsOfTheIntegrationsBus() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(ContractCommandRegistration.class, ContractCommandNames.class))) {
      assertStarted(application);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      assertEquals(
          ContractCommandNames.NAME,
          bus.commandTypes().commandTypeOf(ContractCommand.class),
          "the bus must name the contract command as the CommandNames bean pins it");
    }
  }

  /**
   * A {@code CommandTypeRegistry} bean reaches the command bus the integration builds, which names
   * every command through it.
   */
  @Test
  public void aCommandTypeRegistryBeanNamesTheCommandsOfTheIntegrationsBus() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(ContractCommandRegistration.class, ContractCommandTypes.class))) {
      assertStarted(application);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      assertEquals(
          ContractCommandTypes.NAME,
          bus.commandTypes().commandTypeOf(ContractCommand.class),
          "the bus must name the contract command through the CommandTypeRegistry bean");
    }
  }

  /**
   * The integration hands the {@code EventUpcaster} beans to the event store it builds, which
   * refuses one that never runs, for an event type the registry does not know, and one whose schema
   * versions start below 1: the start is refused and names the event type.
   */
  @Test
  public void anUpcasterTheEventStoreRefusesRefusesStart() {
    try (Application application =
        start(
            database(),
            Map.of(),
            Set.of(ContractEventTypes.class, ContractBeans.UpcasterOfAnUnknownType.class))) {
      assertRefused(
          application,
          "An upcaster is registered for event type " + ContractBeans.UpcasterOfAnUnknownType.TYPE,
          "does not know");
    }
    try (Application application =
        start(
            database(),
            Map.of(),
            Set.of(ContractEventTypes.class, ContractBeans.UpcasterBelowVersionOne.class))) {
      assertRefused(
          application,
          new ContractEventTypes().get().eventTypeOf(ContractCommandExecuted.class).value(),
          "currentVersion() 0");
    }
  }

  /**
   * A {@code CommandNames} bean beside a {@code CommandTypeRegistry} bean: the names apply to the
   * registry the bus derives, an explicit registry names every command itself, so the start is
   * refused with the message of {@code CommandNamesWiring.bothDeclared}.
   */
  @Test
  public void commandNamesBesideACommandTypeRegistryRefuseStart() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                ContractCommandRegistration.class,
                ContractCommandNames.class,
                ContractCommandTypes.class))) {
      assertRefused(application, CommandNamesWiring.bothDeclared());
    }
  }

  /**
   * Two {@code CommandNames} beans: which names the bus stored would depend on the order the
   * container lists them in, so the start is refused with the message of {@code
   * CommandNamesWiring.twoCommandNames}.
   */
  @Test
  public void twoCommandNamesBeansRefuseStart() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                ContractCommandRegistration.class,
                ContractCommandNames.class,
                OtherContractCommandNames.class))) {
      assertRefused(application, CommandNamesWiring.twoCommandNames(2));
    }
  }

  /**
   * Two {@code CommandTypeRegistry} beans: which registry the bus named commands through would
   * depend on the order the container lists them in, so the start is refused with the message of
   * {@code CommandNamesWiring.twoCommandTypeRegistries}.
   */
  @Test
  public void twoCommandTypeRegistryBeansRefuseStart() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                ContractCommandRegistration.class,
                ContractCommandTypes.class,
                OtherContractCommandTypes.class))) {
      assertRefused(application, CommandNamesWiring.twoCommandTypeRegistries(2));
    }
  }

  /**
   * A command bus the application builds itself takes the place of the integration's. A {@code
   * CommandNames} or {@code CommandTypeRegistry} bean it was not built with would be silently
   * unused, so the start is refused with the message of {@code
   * CommandNamesWiring.ignoredCommandNames} or {@code ignoredCommandTypeRegistry}.
   */
  @Test
  public void aBeanThatTheApplicationsOwnBusWasNotBuiltWithRefusesStart() {
    try (Application application =
        start(null, Map.of(), Set.of(ApplicationCommandBus.class, ContractCommandNames.class))) {
      assertRefused(application, CommandNamesWiring.ignoredCommandNames(1, 1));
    }
    try (Application application =
        start(null, Map.of(), Set.of(ApplicationCommandBus.class, ContractCommandTypes.class))) {
      assertRefused(application, CommandNamesWiring.ignoredCommandTypeRegistry(1, 1));
    }
  }

  /**
   * An application that builds its own command buses gives its {@code CommandNames} bean to each:
   * with the bean given to its one bus the application starts and the bus names the contract
   * command as the bean pins it; with a second bus that lacks the bean the start is refused with
   * the message of {@code CommandNamesWiring.ignoredCommandNames}.
   */
  @Test
  public void everyCommandBusOfTheApplicationIsBuiltWithTheCommandNamesBean() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(ApplicationCommandBusWithTheNames.class, ContractCommandNames.class))) {
      assertStarted(application);
      assertEquals(
          ContractCommandNames.NAME,
          application
              .bean(VirtualThreadCommandBus.class)
              .commandTypes()
              .commandTypeOf(ContractCommand.class));
    }
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                ApplicationCommandBusWithTheNames.class,
                ApplicationCommandBus.class,
                ContractCommandNames.class))) {
      assertRefused(application, CommandNamesWiring.ignoredCommandNames(1, 2));
    }
  }

  /**
   * Two command buses that give one command class two names would store two names for it in the
   * inbox, the dead-letter queue and the audit log they share: the start is refused, and the
   * refusal names the class and both names.
   */
  @Test
  public void twoCommandBusesThatNameACommandDifferentlyRefuseStart() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(ApplicationCommandBus.class, ApplicationCommandBusNamedOtherwise.class))) {
      assertRefused(
          application,
          "Two VirtualThreadCommandBus beans name " + ContractCommand.class.getName(),
          "'" + ContractCommand.class.getSimpleName() + "'",
          "'" + ApplicationCommandBusNamedOtherwise.NAME + "'");
    }
  }

  /**
   * Two command buses that give one name to two classes — two bounded contexts, each with a command
   * of one simple name — would store two commands under one name in the dead-letter queue and the
   * audit log they share, and a runner would replay one as the other: the start is refused, and the
   * refusal names the name and both classes.
   */
  @Test
  public void twoCommandBusesThatGiveOneNameToTwoClassesRefuseStart() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(ApplicationCommandBus.class, ApplicationCommandBusOfAnotherContext.class))) {
      assertRefused(
          application,
          "Two VirtualThreadCommandBus beans give the name '"
              + ContractCommand.class.getSimpleName()
              + "' to two classes",
          ContractCommand.class.getName(),
          OtherContext.ContractCommand.class.getName());
    }
  }

  /**
   * What the refusal of two buses that give one name to two classes suggests starts: one {@code
   * CommandTypeRegistry} bean that names the commands of both buses, every bus built with it; or
   * command names of its own, no bean's, on the bus that registers the class.
   */
  @Test
  public void twoCommandBusesOfOtherRootsStartWithTheFixTheRefusalSuggests() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                BothContextsCommandTypes.class,
                ApplicationCommandBusWithBothContextsTypes.class,
                ApplicationCommandBusOfAnotherContextWithBothContextsTypes.class))) {
      assertStarted(application);
    }
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                ApplicationCommandBus.class,
                ApplicationCommandBusOfAnotherContextNamedApart.class))) {
      assertStarted(application);
    }
  }

  /**
   * The dead-letter retry runner reads stored command names with the registry the command bus names
   * commands with: a name the {@code CommandNames} bean pins resolves to its class.
   */
  @Test
  public void theRetryRunnerReadsTheNamesOfTheCommandBus() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                ContractCommandRegistration.class,
                ContractCommandNames.class,
                CommandInboxBean.class,
                DeadLetterQueueBean.class))) {
      assertStarted(application);
      DeadLetterRetryRunner runner = application.bean(DeadLetterRetryRunner.class);
      assertEquals(
          ContractCommandNames.NAME, runner.commandTypes().commandTypeOf(ContractCommand.class));
      assertEquals(
          Optional.of(ContractCommand.class),
          runner.commandTypes().resolveCommandType(ContractCommandNames.NAME));
    }
  }

  /**
   * Two {@code SubscriptionLeadership} beans with none marked the default: the integration threads
   * one leadership into every runner and does not pick one, so the start is refused, and the
   * refusal names both.
   */
  @Test
  public void twoLeadershipBeansRefuseStart() {
    try (Application application =
        start(null, Map.of(), Set.of(FirstLeadership.class, SecondLeadership.class))) {
      assertRefused(
          application,
          FirstLeadership.class.getSimpleName(),
          SecondLeadership.class.getSimpleName());
    }
  }

  /**
   * With a crypto engine the integration builds a {@code ForgetSubjectService}; without a snapshot
   * purger and without {@code streamrune.gdpr.snapshot-purge=none} a forget would leave a subject's
   * data in the snapshots, so the start is refused with the message that says what to declare. With
   * {@code none} the same application starts.
   */
  @Test
  public void forgetServiceWithoutPurgeDecisionRefusesStart() {
    try (Application application = start(null, Map.of(), Set.of(CryptoEngineBean.class))) {
      assertRefused(
          application,
          "has no snapshot purger",
          "Declare a SnapshotPurger bean",
          SnapshotPurgeSetting.PROPERTY + "=none");
    }
    try (Application application =
        start(
            null, Map.of(SnapshotPurgeSetting.PROPERTY, "none"), Set.of(CryptoEngineBean.class))) {
      assertStarted(application);
    }
  }

  /**
   * With a command inbox and a command dead-letter queue, a dead-letter retention longer than the
   * inbox retention would let an entry outlive the inbox row that deduplicates its replay: the
   * start is refused, and the refusal names both properties.
   */
  @Test
  public void deadLetterRetentionAboveInboxRetentionRefusesStart() {
    try (Application application =
        start(
            null,
            Map.of("streamrune.dead-letter.retention-max-age", "PT720H"),
            Set.of(CommandInboxBean.class, DeadLetterQueueBean.class))) {
      assertRefused(
          application,
          "streamrune.dead-letter.retention-max-age (PT720H)",
          "must not exceed streamrune.inbox.retention-max-age (PT168H)");
    }
  }

  /**
   * A value the integration cannot read as the type of its property refuses the start, and the
   * refusal names the property and the value: no integration binds the property's default in its
   * place. Durations, numbers, a duration bound outside the properties types, the switch of push
   * delivery, whose reader is built only when something waits on it, and the switch of the answer
   * to an unhandled denial, which some integrations read only on a denial, alike.
   */
  @Test
  public void anUnreadableValueRefusesStartNamingThePropertyAndTheValue() {
    for (Map.Entry<String, String> unreadable :
        List.of(
            Map.entry("streamrune.outbox.flush-interval", "soon"),
            Map.entry("streamrune.inbox.retention-max-age", "a week"),
            Map.entry("streamrune.saga.compensation-retry-interval", "often"),
            Map.entry("streamrune.subscription.listen-notify.min-interval", "shortly"),
            Map.entry("streamrune.background.stop-timeout", "patiently"),
            Map.entry("streamrune.subscription.listen-notify.enabled", "maybe"),
            Map.entry(AuthorizationExceptionMapping.PROPERTY, "maybe"),
            Map.entry("streamrune.stripe-count", "many"))) {
      try (Application application =
          start(null, Map.of(unreadable.getKey(), unreadable.getValue()), Set.of())) {
        assertRefused(application, unreadable.getKey(), unreadable.getValue());
      }
    }
  }

  /**
   * A name that reads like a StreamRune property but that no integration binds — a duration
   * property with a {@code -ms} suffix, the outbox retry multiplier under a shorter name — refuses
   * the start and the refusal names it: no integration runs on the default of the property the
   * application meant.
   */
  @Test
  public void aMisspelledPropertyNameRefusesStart() {
    List<String> names = new ArrayList<>();
    for (String duration :
        List.of(
            "streamrune.retry-initial-delay",
            "streamrune.polling-interval",
            "streamrune.polling-jitter",
            "streamrune.lock-timeout",
            "streamrune.dead-letter.retry-interval",
            "streamrune.outbox.flush-interval",
            "streamrune.outbox.retry-initial-delay",
            "streamrune.sse.polling-interval")) {
      names.add(duration + "-ms");
    }
    names.addAll(MisspelledPropertyNames.OTHER_NAMES.keySet());
    for (String name : names) {
      try (Application application = start(null, Map.of(name, "5"), Set.of())) {
        assertRefused(application, name);
      }
    }
  }

  /**
   * A duration written as a number without its unit refuses the start on every integration, and the
   * refusal names the property and the value: Spring would read it as milliseconds, Quarkus as
   * seconds, and Micronaut cannot read it. Zero too.
   */
  @Test
  public void aDurationWithoutItsUnitRefusesStart() {
    for (Map.Entry<String, String> bare :
        List.of(
            Map.entry("streamrune.outbox.flush-interval", "5000"),
            Map.entry("streamrune.inbox.retention-max-age", "0"),
            Map.entry("streamrune.polling-jitter", "0"),
            Map.entry("streamrune.subscription.listen-notify.min-interval", "0"),
            Map.entry("streamrune.subscription.listen-notify.min-interval", "250"),
            Map.entry("streamrune.background.stop-timeout", "30"),
            Map.entry("streamrune.saga.compensation-retry-interval", "60"))) {
      try (Application application =
          start(null, Map.of(bare.getKey(), bare.getValue()), Set.of())) {
        assertRefused(
            application,
            bare.getKey(),
            bare.getValue(),
            "a duration needs its unit, such as 5000ms, 30s or 0s");
      }
    }
  }

  /**
   * A bare zero dead-letter retention beside a finite inbox retention never starts: whichever way
   * an integration reads the {@code 0}, the refusal names the property. An integration that bound
   * the default in its place would start and prune the rows the application asked to keep.
   */
  @Test
  public void aBareZeroDeadLetterRetentionRefusesStart() {
    try (Application application =
        start(
            null,
            Map.of("streamrune.dead-letter.retention-max-age", "0"),
            Set.of(CommandInboxBean.class, DeadLetterQueueBean.class))) {
      assertRefused(application, "streamrune.dead-letter.retention-max-age");
    }
  }

  /** A bare negative lock timeout never starts: the refusal names the property. */
  @Test
  public void aBareNegativeLockTimeoutRefusesStart() {
    try (Application application = start(null, Map.of("streamrune.lock-timeout", "-5"), Set.of())) {
      assertRefused(application, "streamrune.lock-timeout");
    }
  }

  /**
   * A switch is {@code true} or {@code false}, in lower case, on every integration: any other
   * spelling refuses the start, naming the property and the value. The frameworks read {@code
   * TRUE}, {@code yes} or {@code 1} differently from one another, and a bean condition can compare
   * the text where the bound settings read a boolean: {@code streamrune.crypto.cache.enabled=FALSE}
   * could keep the decrypted-plaintext cache while the settings read it as off, and {@code
   * streamrune.validation-enabled=TRUE} could leave out the Bean Validation interceptor while they
   * read it as on.
   */
  @Test
  public void aSwitchSpelledOtherThanTrueOrFalseRefusesStart() {
    for (Map.Entry<String, String> spelling :
        List.of(
            Map.entry("streamrune.crypto.cache.enabled", "FALSE"),
            Map.entry("streamrune.validation-enabled", "TRUE"),
            Map.entry("streamrune.saga.enabled", "yes"),
            Map.entry("streamrune.outbox.enabled", "1"),
            Map.entry("streamrune.subscription.listen-notify.enabled", "off"),
            Map.entry(AuthorizationExceptionMapping.PROPERTY, "no"),
            Map.entry("streamrune.tracing.enabled", "off"))) {
      try (Application application =
          start(null, Map.of(spelling.getKey(), spelling.getValue()), Set.of())) {
        assertRefused(
            application,
            spelling.getKey(),
            spelling.getValue(),
            "a switch is true or false, in lower case");
      }
    }
  }

  /** The same switches spelled {@code true} and {@code false} start. */
  @Test
  public void aSwitchSpelledTrueOrFalseStarts() {
    try (Application application =
        start(
            null,
            Map.of(
                "streamrune.crypto.cache.enabled", "false",
                "streamrune.validation-enabled", "true",
                "streamrune.tracing.enabled", "false"),
            Set.of())) {
      assertStarted(application);
    }
  }

  /**
   * Zero written with its unit, {@code 0s}, is zero on every integration: a zero dead-letter
   * retention beside a finite inbox retention reaches the check that refuses it, where a value the
   * integration bound as its default would start.
   */
  @Test
  public void zeroWithItsUnitReachesTheRetentionCheck() {
    try (Application application =
        start(
            null,
            Map.of("streamrune.dead-letter.retention-max-age", "0s"),
            Set.of(CommandInboxBean.class, DeadLetterQueueBean.class))) {
      assertRefused(
          application,
          "streamrune.dead-letter.retention-max-age (PT0S (pruning disabled))",
          "must not exceed streamrune.inbox.retention-max-age (PT168H)");
    }
  }

  /** A negative lock timeout refuses the start on every integration, naming the property. */
  @Test
  public void aNegativeLockTimeoutRefusesStart() {
    try (Application application =
        start(null, Map.of("streamrune.lock-timeout", "-5s"), Set.of())) {
      assertRefused(application, "streamrune.lock-timeout must not be negative", "PT-5S");
    }
  }

  /**
   * The command bus answers a keyed command that fails again under its key by the dead-letter retry
   * runner's rules — whether the entry stored for the key is still replayed on the schedule — and
   * the integration builds the bus and the runner from the same keys: the runner, which compares
   * its {@code maxRetries} and inbox window with its bus's when it is built, logs no warning about
   * them, with the defaults and with values of the application's own.
   */
  @Test
  public void theCommandBusAnswersAKeyedReSendByTheRetryRunnersRules() {
    List<Map<String, String>> configurations =
        List.of(
            Map.of(),
            Map.of(
                "streamrune.dead-letter.max-retries",
                "3",
                "streamrune.inbox.retention-max-age",
                "PT240H"));
    for (Map<String, String> properties : configurations) {
      try (Application application =
          start(null, properties, Set.of(CommandInboxBean.class, DeadLetterQueueBean.class))) {
        assertStarted(application);
        DeadLetterRetryRunner runner = application.bean(DeadLetterRetryRunner.class);
        assertEquals(
            Integer.parseInt(properties.getOrDefault("streamrune.dead-letter.max-retries", "5")),
            runner.policy().maxRetries(),
            "the runner replays by the configured maxRetries");
        List<String> lines = application.startupLogLines();
        assertTrue(
            lines.stream().noneMatch(line -> line.contains(BUS_RULES_DIFFER)),
            () ->
                "the bus and the runner must answer by the same rules; the start logged:\n  "
                    + String.join("\n  ", lines));
      }
    }
  }

  /**
   * The opt-out of the JVM check, {@value GraalJitGuard#ALLOW_PROPERTY}, is one key in the three
   * integrations, and it reaches the command bus the integration builds: unset, the bus is built
   * without it; set to {@code true}, with it. The JVM the tests run on is one the check accepts, so
   * both start.
   */
  @Test
  public void theOptOutOfTheJvmCheckReachesTheCommandBus() {
    for (boolean allow : List.of(false, true)) {
      Map<String, String> properties =
          allow ? Map.of(GraalJitGuard.ALLOW_PROPERTY, "true") : Map.of();
      try (Application application = start(null, properties, Set.of())) {
        assertStarted(application);
        assertEquals(
            allow,
            application.bean(VirtualThreadCommandBus.class).allowsGraalJit(),
            "the bus is built with the configured opt-out");
      }
    }
  }

  /** What the retry runner's warning names when its bus answers a keyed re-send by other rules. */
  private static final String BUS_RULES_DIFFER =
      "VirtualThreadCommandBus.Builder.deadLetterRetryPolicy";

  /**
   * The request identity fails closed: without an authenticated principal and without {@code
   * streamrune.security.trust-user-id-header=true}, an {@code X-User-Id} header is no identity, and
   * the SSE endpoint, whose authorizer admits identified callers only, answers {@code 403}. Behind
   * a trusted gateway the same request carries its identity and its stream opens, so the {@code
   * 403} is the missing identity's.
   *
   * <p>The Spring adapter runs it in the {@code AUTHENTICATED_PRINCIPAL} mode (spring-security-core
   * is on that module's test classpath, and an unauthenticated request is anonymous), the Quarkus
   * and Micronaut adapters in the {@code ANONYMOUS} mode; both fail closed.
   */
  @Test
  public void failClosedIdentityAnswers403WithoutAnIdentity() {
    Map<String, String> request =
        Map.of(RequestIdentityPolicy.USER_ID_HEADER, "alice", "Accept", "text/event-stream");
    try (Application application =
        start(null, Map.of("streamrune.sse.enabled", "true"), Set.of(IdentifiedCallers.class))) {
      assertStarted(application);
      HttpResponse response = application.http("GET", STREAM, request, null);
      assertEquals(
          403,
          response.status(),
          () -> "a request without an identity must be refused: " + response);
    }
    try (Application application =
        start(
            null,
            Map.of(
                "streamrune.sse.enabled",
                "true",
                RequestIdentityPolicy.TRUST_USER_ID_HEADER_PROPERTY,
                "true"),
            Set.of(IdentifiedCallers.class))) {
      assertStarted(application);
      HttpResponse response = application.http("GET", STREAM, request, null);
      assertEquals(
          200,
          response.status(),
          () ->
              "behind a trusted gateway the header is the identity and the stream opens: "
                  + response);
      String type = response.header("Content-Type");
      assertTrue(
          type != null && type.startsWith("text/event-stream"),
          () -> "the stream is an event stream: " + response);
    }
  }

  /**
   * A command a route of the application dispatches through the integration's command bus is
   * audited as the request's caller, though the route binds nothing around the dispatch: the
   * request filter identifies the caller, and the integration hands that identity to the command
   * the route dispatches, on whatever thread its framework runs the route. Behind a trusted gateway
   * the {@code X-User-Id} header is the caller.
   */
  @Test
  public void aCommandDispatchedFromARouteIsAuditedAsTheCaller() {
    try (Application application =
        start(
            null,
            Map.of(RequestIdentityPolicy.TRUST_USER_ID_HEADER_PROPERTY, "true"),
            Set.of(
                DispatchingRoute.class,
                ContractCommandRegistration.class,
                RecordingAuditStore.class))) {
      assertStarted(application);
      HttpResponse response =
          application.http(
              "POST",
              DispatchingRoute.PATH + "/order-1",
              Map.of(RequestIdentityPolicy.USER_ID_HEADER, "alice"),
              null);
      assertEquals(200, response.status(), () -> "the route must execute the command: " + response);
      List<AuditEntry> entries = application.bean(RecordingAuditStore.class).entries();
      assertEquals(1, entries.size(), () -> "the command must be audited once: " + entries);
      assertEquals(
          UserId.of("alice"),
          entries.getFirst().userId(),
          () -> "the audit row must name the request's caller: " + entries);
    }
  }

  /**
   * A command the authorization refuses, dispatched from a route of an application that handles no
   * exception itself, answers {@code 403} with the fixed content type and body of {@link
   * AuthorizationExceptionMapping}, and nothing in the response carries the message of the denial.
   */
  @Test
  public void aRefusedCommandAnswers403() {
    try (Application application = startDenying(Map.of())) {
      HttpResponse response = dispatch(application);
      assertEquals(
          AuthorizationExceptionMapping.STATUS,
          response.status(),
          () -> "an unhandled denial must be answered with 403: " + response);
      assertEquals(AuthorizationExceptionMapping.CONTENT_TYPE, response.header("Content-Type"));
      assertEquals(AuthorizationExceptionMapping.BODY, response.body());
      assertGivesNothingAway(response);
    }
  }

  /**
   * With {@code streamrune.web.authorization-exception-mapping.enabled=false} an unhandled denial
   * ends as every unhandled exception of the framework does, in {@code 500}.
   */
  @Test
  public void theMappingOfDenialsCanBeSwitchedOff() {
    try (Application application =
        startDenying(Map.of(AuthorizationExceptionMapping.PROPERTY, "false"))) {
      HttpResponse response = dispatch(application);
      assertEquals(
          500, response.status(), () -> "switched off, the framework must answer: " + response);
      assertGivesNothingAway(response);
    }
  }

  /** The application's handler for {@code AuthorizationException} answers a denial. */
  @Test
  public void anApplicationHandlerOfAuthorizationExceptionWins() {
    try (Application application = startDenying(Map.of(), ApplicationAuthorizationHandler.class)) {
      HttpResponse response = dispatch(application);
      assertEquals(
          ApplicationAuthorizationHandler.STATUS,
          response.status(),
          () -> "the application's own handler must answer: " + response);
    }
  }

  /**
   * The application's handler for {@code DomainException}, a supertype of {@code
   * AuthorizationException}, answers a denial: the integration's answer is the last resort, not the
   * most specific handler.
   */
  @Test
  public void anApplicationHandlerOfASupertypeWins() {
    try (Application application =
        startDenying(Map.of(), ApplicationDomainExceptionHandler.class)) {
      HttpResponse response = dispatch(application);
      assertEquals(
          ApplicationDomainExceptionHandler.STATUS,
          response.status(),
          () -> "the application's handler of the supertype must answer: " + response);
    }
  }

  /**
   * An application with a route whose command {@link DenyingPolicy} refuses. Behind a trusted
   * gateway, because an application that authorizes without an identity source does not start.
   */
  private Application startDenying(Map<String, String> properties, Class<?>... handlers) {
    Map<String, String> configuration = new HashMap<>(properties);
    configuration.put(RequestIdentityPolicy.TRUST_USER_ID_HEADER_PROPERTY, "true");
    Set<Class<?>> beans = new LinkedHashSet<>(List.of(handlers));
    beans.addAll(
        List.of(DispatchingRoute.class, ContractCommandRegistration.class, DenyingPolicy.class));
    Application application = start(null, configuration, beans);
    assertStarted(application);
    return application;
  }

  private static HttpResponse dispatch(Application application) {
    return application.http(
        "POST",
        DispatchingRoute.PATH + "/order-1",
        Map.of(RequestIdentityPolicy.USER_ID_HEADER, "alice"),
        null);
  }

  private static void assertGivesNothingAway(HttpResponse response) {
    assertFalse(
        response.toString().contains(DenyingPolicy.MARKER),
        () -> "the response must not carry the message of the denial: " + response);
  }

  /**
   * The health endpoint reports the StreamRune check under the name the production guide states,
   * {@code UP}, with the head of the event store ({@code eventStore.lastGlobalOffset}) and one
   * detail per subscription carrying its lease role ({@code subscription.<name>.role}): the role
   * the contract's projection runner plays under its lease. With a {@code DataSource} the
   * single-active-consumer lease is on by default and the only replica holds it: {@code LEADING}
   * (the runner reports {@code STANDBY} until it takes the lease). With the lease switched off the
   * runner takes none and delivers on every replica: {@code UNGATED}.
   *
   * <p>On a single-instance backend ({@link #supportsMultiInstance()} {@code false}) there is no
   * lease to lead under: the {@code LEADING} case is left out, and with the default properties the
   * runner reports {@code UNGATED}, since the lease is off by default there. An explicit {@code
   * streamrune.subscription.single-active-consumer.enabled=true} asks for a lease the backend
   * cannot give, so the start is refused, and the refusal says that SQLite is single-instance.
   */
  @Test
  public void healthCarriesTheDocumentedNameAndKeys() {
    List<String> documented = documentedCheckNames();
    assertTrue(
        documented.contains(healthCheckName()),
        () ->
            "the production guide's health table must state the check name "
                + healthCheckName()
                + ": it states "
                + documented);
    if (supportsMultiInstance()) {
      assertTheProjectionReports("LEADING", Map.of());
    } else {
      assertTheProjectionReports("UNGATED", Map.of());
      try (Application application =
          start(
              database(),
              Map.of("streamrune.subscription.single-active-consumer.enabled", "true"),
              Set.of(ContractProjection.class))) {
        assertRefused(application, "SQLite is single-instance");
      }
    }
    assertTheProjectionReports(
        "UNGATED", Map.of("streamrune.subscription.single-active-consumer.enabled", "false"));
  }

  private void assertTheProjectionReports(String expectedRole, Map<String, String> properties) {
    String role = "subscription." + ContractProjection.NAME + ".role";
    try (Application application =
        start(database(), properties, Set.of(ContractProjection.class))) {
      assertStarted(application);
      Map<String, Object> health =
          awaitHealth(
              application, details -> expectedRole.equals(String.valueOf(details.get(role))));
      assertEquals(
          "UP", String.valueOf(health.get("status")), () -> "the check must be UP: " + health);
      Map<String, Object> details = details(health);
      assertTrue(
          details.containsKey("eventStore.lastGlobalOffset"),
          () -> "the check must carry eventStore.lastGlobalOffset: " + health);
      assertTrue(
          details.containsKey(role),
          () -> "the check must carry " + role + " for the running projection: " + health);
      assertEquals(
          expectedRole,
          String.valueOf(details.get(role)),
          () ->
              "with "
                  + (properties.isEmpty() ? "the default properties" : properties)
                  + " the running projection reports the role "
                  + expectedRole
                  + ": "
                  + health);
    }
  }

  /**
   * The health check reports the head of the event store on every backend. Once a command has
   * stored an event, {@code eventStore.lastGlobalOffset} is the offset the application's {@code
   * EventStore} reports as its last, and the check carries no {@code eventStore.error}: the head is
   * read through the event store, never with the SQL of one backend.
   */
  @Test
  public void healthReportsTheHeadOfTheEventStoreWithoutAnError() {
    try (Application application =
        start(
            database(),
            Map.of(),
            Set.of(ContractEventTypes.class, ContractCommandRegistration.class))) {
      assertStarted(application);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("head-1"));
      long head = application.bean(EventStore.class).lastGlobalOffset().value();
      assertTrue(head > 0, "the command stored an event: the head is " + head);

      Map<String, Object> health =
          awaitHealth(
              application,
              details ->
                  String.valueOf(head)
                      .equals(String.valueOf(details.get("eventStore.lastGlobalOffset"))));
      Map<String, Object> details = details(health);
      assertFalse(
          details.containsKey("eventStore.error"),
          () -> "the check must read the head of the event store without an error: " + health);
      assertEquals(
          String.valueOf(head),
          String.valueOf(details.get("eventStore.lastGlobalOffset")),
          () -> "the check must report the head of the event store: " + health);
      assertEquals(
          "UP", String.valueOf(health.get("status")), () -> "the check must be UP: " + health);
    }
  }

  /**
   * Command validation is enabled by default. A registered command that declares Jakarta
   * constraints the integration cannot check refuses the start: the refusal names the command and
   * the property that switches command validation off. Where the integration checks them, the
   * application starts and a command that breaks them is rejected before its decider runs.
   */
  @Test
  public void commandValidationRefusesACommandWhoseConstraintsWouldNotBeChecked() {
    try (Application application =
        start(null, Map.of(), Set.of(ConstrainedCommandRegistration.class))) {
      if (checksConstraintsOfAPlainCommand()) {
        assertStarted(application);
        VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
        assertThrows(
            ValidationException.class,
            () -> bus.execute(new ConstrainedCommand("an-id-longer-than-eight")));
      } else {
        assertRefused(
            application, ConstrainedCommand.class.getName(), "streamrune.validation-enabled=false");
      }
    }
  }

  /**
   * With command validation switched off, a command that declares constraints starts whether or not
   * the integration could check them.
   */
  @Test
  public void commandValidationSwitchedOffStartsWithAConstrainedCommand() {
    try (Application application =
        start(
            null,
            Map.of("streamrune.validation-enabled", "false"),
            Set.of(ConstrainedCommandRegistration.class))) {
      assertStarted(application);
    }
  }

  /**
   * A command without constraints gives command validation nothing to check: the application
   * starts, and its start logs no warning about command validation, whether or not the integration
   * could check constraints.
   */
  @Test
  public void commandValidationWithNothingToCheckStartsWithoutAWarning() {
    try (Application application =
        start(null, Map.of(), Set.of(ContractCommandRegistration.class))) {
      assertStarted(application);
      List<String> lines = application.startupLogLines();
      List<String> warnings =
          lines.stream()
              .filter(line -> line.startsWith("WARN") || line.startsWith("ERROR"))
              .filter(line -> line.toLowerCase(Locale.ROOT).contains("validation"))
              .toList();
      assertTrue(
          warnings.isEmpty(),
          () -> "the start must log no warning about validation; it logged:\n  " + warnings);
      if (logsThatCommandValidationHasNothingToCheck()) {
        assertTrue(
            lines.stream()
                .anyMatch(
                    line ->
                        line.startsWith("INFO")
                            && line.contains(CommandConstraints.NOTHING_TO_VALIDATE)),
            () ->
                "the start must log \""
                    + CommandConstraints.NOTHING_TO_VALIDATE
                    + "\"; it logged:\n  "
                    + String.join("\n  ", lines));
      }
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      assertDoesNotThrow(
          () -> bus.execute(new ContractBeans.ContractCommand("unchecked")),
          "a command without constraints must run");
    }
  }

  /**
   * With a real {@code SubscriptionLeadership} bean, a {@code SagaRunner} that carries no lease
   * delivers its saga type on every replica, and the start logs the {@code WARN} the production
   * guide quotes, naming the saga type. The runner is reported, not refused.
   */
  @Test
  public void sagaRunnerWithoutLeadershipLogsTheDocumentedWarn() {
    String documented = documentedUngatedSagaWarning();
    String expected =
        documented.replace("Saga type X", "Saga type " + ContractBeans.CONTRACT_SAGA.value());
    try (Application application =
        start(null, Map.of(), Set.of(FirstLeadership.class, UngatedSagaRunner.class))) {
      assertStarted(application);
      List<String> lines = application.startupLogLines();
      assertTrue(
          lines.stream().anyMatch(line -> line.startsWith("WARN") && line.contains(expected)),
          () ->
              "the start must log the WARN \""
                  + expected
                  + "\"; it logged:\n  "
                  + String.join("\n  ", lines));
    }
  }

  /**
   * A saga that is not over, stored under a saga type no {@code SagaRunner} of the application
   * drives, refuses the start: nothing would deliver its replies, time it out or compensate it. The
   * refusal names the type and prints the property line that lifts it.
   */
  @Test
  public void aSagaOfATypeNoRunnerDrivesRefusesStartWithTheLineToAdd() {
    try (Application application =
        start(null, Map.of(), Set.of(ContractBeans.SagaStoreWithASagaNobodyDrives.class))) {
      assertRefused(
          application,
          ContractBeans.SAGA_NOBODY_DRIVES.value() + ": RUNNING=1",
          "streamrune.saga.other-service-types=" + ContractBeans.SAGA_NOBODY_DRIVES.value());
    }
  }

  /**
   * A saga store whose saga types cannot be read (an unreachable database, a schema that does not
   * exist) refuses the start: the check cannot tell it from a store that holds nothing it refuses.
   */
  @Test
  public void aSagaStoreThatCannotBeReadRefusesStart() {
    try (Application application =
        start(null, Map.of(), Set.of(ContractBeans.UnreadableSagaStore.class))) {
      assertRefused(
          application,
          "cannot be read, so the startup check for sagas of a saga type no SagaRunner drives",
          "Failed to read the stored saga types");
    }
  }

  /**
   * The check runs after the schema migration: a first start on a fresh database reads the saga
   * tables the migration created and logs no warning about them.
   */
  @Test
  public void aFirstStartOnAFreshDatabaseReadsTheSagaStoresWithoutAWarning() {
    try (Application application = start(database(), Map.of(), Set.of())) {
      assertStarted(application);
      List<String> lines = application.startupLogLines();
      assertTrue(
          lines.stream()
              .noneMatch(line -> line.startsWith("WARN") && line.contains("SagaTypeOwnership")),
          () ->
              "the start must log no WARN of the saga type check; it logged:\n  "
                  + String.join("\n  ", lines));
    }
  }

  /**
   * A saga type {@code streamrune.saga.other-service-types} lists is another service's: its sagas
   * are left alone and the start goes on.
   */
  @Test
  public void aSagaTypeListedAsAnotherServicesStarts() {
    try (Application application =
        start(
            null,
            Map.of("streamrune.saga.other-service-types", ContractBeans.SAGA_NOBODY_DRIVES.value()),
            Set.of(ContractBeans.SagaStoreWithASagaNobodyDrives.class))) {
      assertStarted(application);
    }
  }

  /**
   * After a start that passes the check for sagas of a saga type nothing drives, the health check
   * carries the watch over the stored saga types, the component {@code saga-types}, {@code UP} on a
   * database that holds no saga.
   */
  @Test
  public void theHealthCarriesTheWatchOverTheStoredSagaTypes() {
    try (Application application = start(database(), Map.of(), Set.of())) {
      assertStarted(application);
      Map<String, Object> health =
          awaitHealth(application, details -> details.containsKey("relay.saga-types.status"));
      assertEquals(
          "UP",
          String.valueOf(details(health).get("relay.saga-types.status")),
          () -> "the health check must carry the component saga-types, UP: " + health);
    }
  }

  /**
   * The check asks the application's leadership: a saga type whose lease another process holds live
   * (a replica of another release that drives it, during a rollout) lets the start go on, although
   * no runner of the application drives it and the property does not list it.
   */
  @Test
  public void aSagaTypeWhoseLeaseAnotherProcessHoldsLiveStarts() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                ContractBeans.SagaStoreWithASagaNobodyDrives.class,
                ContractBeans.LeadershipOfAnotherRelease.class))) {
      assertStarted(application);
    }
  }

  /**
   * A {@code SagaTimeoutRunner} bean whose saga type no {@code SagaRunner} bean drives is reported
   * at {@code WARN}, naming the type: its decider names another saga, or the runner of its saga is
   * missing.
   */
  @Test
  public void aTimeoutRunnerOfASagaNoRunnerDrivesIsReported() {
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                UngatedSagaRunner.class, ContractBeans.TimeoutRunnerOfASagaNobodyDrives.class))) {
      assertStarted(application);
      List<String> lines = application.startupLogLines();
      String expected =
          "["
              + ContractBeans.SAGA_NOBODY_DRIVES.value()
              + "] match no SagaRunner of this application";
      assertTrue(
          lines.stream().anyMatch(line -> line.startsWith("WARN") && line.contains(expected)),
          () ->
              "the start must log the WARN \""
                  + expected
                  + "\"; it logged:\n  "
                  + String.join("\n  ", lines));
    }
  }

  /**
   * The startup line's {@code Projections: <n> active} counts the {@code @ProjectionConfig}
   * projections the integration runs, whatever their mode: not one that {@code
   * streamrune.projections.<name>.enabled=false} disables, and none while projection auto-discovery
   * is off. The health check agrees: it carries a subscription detail for each runner projection
   * the line counts and for no other. (An {@code INLINE} projection runs in the command bus and has
   * no subscription.) It runs on a database, where each integration has its health check.
   */
  @Test
  public void theStartupLineCountsTheProjectionsTheIntegrationRuns() {
    Set<Class<?>> oneOfEachMode =
        Set.of(
            ContractProjection.class,
            ContractScheduledProjection.class,
            ContractInlineProjection.class);
    Set<String> bothSubscriptions =
        Set.of(ContractProjection.NAME, ContractScheduledProjection.NAME);
    assertTheStartupLineCounts(database(), 3, Map.of(), oneOfEachMode, bothSubscriptions);
    assertTheStartupLineCounts(
        database(),
        1,
        Map.of(disabling(ContractInlineProjection.NAME), "false"),
        Set.of(ContractProjection.class, ContractInlineProjection.class),
        Set.of(ContractProjection.NAME));
    assertTheStartupLineCounts(
        database(),
        2,
        Map.of(disabling(ContractProjection.NAME), "false"),
        oneOfEachMode,
        Set.of(ContractScheduledProjection.NAME));
    assertTheStartupLineCounts(
        database(),
        2,
        Map.of(disabling(ContractScheduledProjection.NAME), "false"),
        oneOfEachMode,
        Set.of(ContractProjection.NAME));
    assertTheStartupLineCounts(
        database(),
        2,
        Map.of(disabling(ContractInlineProjection.NAME), "false"),
        oneOfEachMode,
        bothSubscriptions);
    assertTheStartupLineCounts(
        database(),
        0,
        Map.of("streamrune.projections.auto-discovery.enabled", "false"),
        oneOfEachMode,
        Set.of());
  }

  /**
   * A runner or an inline interceptor the application declares replaces the integration's, which
   * then runs no projection of that mode and every projection of the other two: the startup line
   * counts those.
   */
  @Test
  public void theStartupLineLeavesOutTheModeTheApplicationReplaced() {
    Map<Class<?>, Class<?>> replacements =
        Map.of(
            ApplicationContinuousRunner.class, ContractProjection.class,
            ApplicationScheduledRunner.class, ContractScheduledProjection.class,
            ApplicationInlineInterceptor.class, ContractInlineProjection.class);
    replacements.forEach(
        (replacement, replaced) -> {
          // Only the replaced mode's projection: nothing is left to count.
          assertTheStartupLineCounts(null, 0, Map.of(), Set.of(replaced, replacement), null);
          // The projections of the other two modes: both are counted.
          Set<Class<?>> others = new LinkedHashSet<>(replacements.values());
          others.remove(replaced);
          others.add(replacement);
          assertTheStartupLineCounts(null, 2, Map.of(), others, null);
        });
  }

  /**
   * An {@code INLINE} projection runs in the command bus, which is built from the inline
   * projections: one that needs the bus when it is created can be created neither before nor after
   * it. The integration refuses the start, naming the projection, instead of starting without it.
   */
  @Test
  public void anInlineProjectionThatNeedsTheCommandBusRefusesStart() {
    try (Application application = start(null, Map.of(), Set.of(BusInlineProjection.class))) {
      assertRefused(application, "'" + BusInlineProjection.NAME + "'", "CommandBus");
    }
  }

  /**
   * A disabled {@code INLINE} projection that needs the command bus is not created: the application
   * starts and runs no projection.
   */
  @Test
  public void aDisabledInlineProjectionThatNeedsTheCommandBusStarts() {
    assertTheStartupLineCounts(
        null,
        0,
        Map.of(disabling(BusInlineProjection.NAME), "false"),
        Set.of(BusInlineProjection.class),
        null);
  }

  /**
   * A {@code CONTINUOUS} projection that needs the command bus is not created while the bus is
   * built: the application starts and runs it.
   */
  @Test
  public void aContinuousProjectionThatNeedsTheCommandBusStarts() {
    assertTheStartupLineCounts(null, 1, Map.of(), Set.of(BusContinuousProjection.class), null);
    try (Application application =
        start(
            null,
            Map.of("streamrune.subscription.single-active-consumer.enabled", "false"),
            Set.of(BusContinuousProjection.class))) {
      assertStarted(application);
      assertTrue(
          application
              .bean(MultiProjectionRunner.class)
              .status()
              .containsKey(ProjectionName.of(BusContinuousProjection.NAME)),
          "the projection runner must register the projection");
    }
  }

  // ---- batch size and fetch size of a projection ----------------------------------------------

  /**
   * The sizes a continuous projection declares are the ones it runs with. Live, a page is a batch,
   * so 7 events arrive as 3, 3 and 1. While it catches up, a page of 4 is cut into batches of 3, so
   * they arrive as 3, 1 and 3.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aContinuousProjectionRunsWithTheSizesItDeclares() throws InterruptedException {
    assertContinuousBatches(SizedProjection.class, Map.of(), 7, List.of(3, 3, 1), List.of(3, 1, 3));
  }

  /**
   * The properties of a projection take the place of the sizes it declares, each on its own.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void theSizePropertiesOfAContinuousProjectionWinOverItsAnnotation()
      throws InterruptedException {
    assertContinuousBatches(
        SizedProjection.class,
        sizes(SizedProjection.NAME, "2", "5"),
        7,
        List.of(2, 2, 2, 1),
        List.of(2, 2, 1, 2));
    // The batch size alone: the declared page of 4 stays.
    assertContinuousBatches(
        SizedProjection.class,
        sizes(SizedProjection.NAME, "1", null),
        5,
        List.of(1, 1, 1, 1, 1),
        List.of(1, 1, 1, 1, 1));
  }

  /**
   * The same for a scheduled projection, which reads a page and cuts it on each tick.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aScheduledProjectionRunsWithItsSizes() throws InterruptedException {
    assertScheduledBatches(SizedScheduledProjection.class, Map.of(), 7, List.of(3, 1, 3));
    assertScheduledBatches(
        SizedScheduledProjection.class,
        sizes(SizedScheduledProjection.NAME, "2", "5"),
        7,
        List.of(2, 2, 1, 2));
  }

  /**
   * A projection without sizes runs with batches of 50. With a batch size alone, the page grows
   * with it, so that a batch above the default page of 100 is reached while the projection catches
   * up too. With a fetch size alone below 50, the batch shrinks with it.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aSizeThatIsNotGivenFollowsTheOther() throws InterruptedException {
    assertContinuousBatches(
        UnsizedProjection.class, Map.of(), 120, List.of(50, 50, 20), List.of(50, 50, 20));
    assertContinuousBatches(
        UnsizedProjection.class,
        sizes(UnsizedProjection.NAME, "110", null),
        120,
        List.of(110, 10),
        List.of(110, 10));
    assertContinuousBatches(
        UnsizedProjection.class,
        sizes(UnsizedProjection.NAME, null, "20"),
        50,
        List.of(20, 20, 10),
        List.of(20, 20, 10));
    assertScheduledBatches(
        UnsizedScheduledProjection.class,
        sizes(UnsizedScheduledProjection.NAME, "110", null),
        120,
        List.of(110, 10));
  }

  /**
   * A batch size above the fetch size refuses the start, wherever the two are written: the message
   * names the projection and both places.
   */
  @Test
  public void aBatchSizeAboveTheFetchSizeRefusesStart() {
    String batchKey = "streamrune.projections." + SizedProjection.NAME + ".batch-size";
    String fetchKey = "streamrune.projections." + SizedProjection.NAME + ".fetch-size";
    try (Application application =
        start(
            null,
            promptly(sizes(SizedProjection.NAME, "5", null)),
            Set.of(SizedProjection.class))) {
      assertRefused(
          application, SizedProjection.NAME, "5", batchKey, "4", "@ProjectionConfig.fetchSize");
    }
    try (Application application =
        start(
            null,
            promptly(sizes(SizedProjection.NAME, null, "2")),
            Set.of(SizedProjection.class))) {
      assertRefused(
          application, SizedProjection.NAME, "3", "@ProjectionConfig.batchSize", "2", fetchKey);
    }
    try (Application application =
        start(
            null,
            promptly(sizes(SizedScheduledProjection.NAME, "300", "200")),
            Set.of(SizedScheduledProjection.class))) {
      assertRefused(
          application,
          SizedScheduledProjection.NAME,
          "300",
          "streamrune.projections." + SizedScheduledProjection.NAME + ".batch-size",
          "200",
          "streamrune.projections." + SizedScheduledProjection.NAME + ".fetch-size");
    }
  }

  /** A size that is not a whole number of at least 1 refuses the start, naming where it is set. */
  @Test
  public void aSizeThatIsNoPositiveNumberRefusesStart() {
    for (String text : List.of("0", "-1", "many", "99999999999")) {
      try (Application application =
          start(
              null,
              promptly(sizes(UnsizedProjection.NAME, text, null)),
              Set.of(UnsizedProjection.class))) {
        assertRefused(
            application,
            "streamrune.projections." + UnsizedProjection.NAME + ".batch-size",
            "'" + text + "'");
      }
    }
    try (Application application =
        start(null, promptly(Map.of()), Set.of(ZeroSizedProjection.class))) {
      assertRefused(application, ZeroSizedProjection.NAME, "@ProjectionConfig.batchSize", "'0'");
    }
  }

  /**
   * An inline projection has neither size: its batch is the events of one command. Sizes written
   * for it, readable or not, are not read, and the start says so in one {@code WARN}.
   */
  @Test
  public void theSizesOfAnInlineProjectionAreNotReadAndTheStartSaysSo() {
    for (Map<String, String> properties :
        List.of(
            Map.<String, String>of(),
            sizes(SizedInlineProjection.NAME, "0", null),
            sizes(SizedInlineProjection.NAME, "5", "many"))) {
      try (Application application =
          start(
              null,
              promptly(properties),
              Set.of(SizedInlineProjection.class, ContractCommandRegistration.class))) {
        assertStarted(application);
        List<String> lines = application.startupLogLines();
        assertEquals(
            1,
            lines.stream()
                .filter(line -> line.startsWith("WARN") && line.contains(INLINE_SIZES))
                .count(),
            () -> "one WARN, with " + properties + "; it logged:\n  " + String.join("\n  ", lines));
        application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("sized-1"));
        application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("sized-2"));
        assertEquals(List.of(1, 1), application.bean(SizedInlineProjection.class).batches());
      }
    }
  }

  private static final String INLINE_SIZES =
      "Projection '"
          + SizedInlineProjection.NAME
          + "': batchSize and fetchSize do not apply to an INLINE projection";

  /** The sizes of a disabled projection are not read, so no value of them refuses the start. */
  @Test
  public void theSizesOfADisabledProjectionAreNotRead() {
    Map<String, String> properties =
        new LinkedHashMap<>(promptly(sizes(UnsizedProjection.NAME, "0", null)));
    properties.put(disabling(UnsizedProjection.NAME), "false");
    try (Application application = start(null, properties, Set.of(UnsizedProjection.class))) {
      assertStarted(application);
    }
  }

  /** The size properties of one projection; {@code null} leaves one out. */
  private static Map<String, String> sizes(String projection, String batchSize, String fetchSize) {
    Map<String, String> properties = new LinkedHashMap<>();
    if (batchSize != null) {
      properties.put("streamrune.projections." + projection + ".batch-size", batchSize);
    }
    if (fetchSize != null) {
      properties.put("streamrune.projections." + projection + ".fetch-size", fetchSize);
    }
    return properties;
  }

  /** {@link #PROMPT_RUNNERS} with {@code properties}. */
  private static Map<String, String> promptly(Map<String, String> properties) {
    Map<String, String> all = new LinkedHashMap<>(PROMPT_RUNNERS);
    all.putAll(properties);
    return all;
  }

  /**
   * Stores {@code count} events at once while the projection is live, then has it catch up on them
   * from the start, and compares the batches it was handed each time.
   */
  private void assertContinuousBatches(
      Class<? extends BatchRecordingProjection> beanClass,
      Map<String, String> properties,
      int count,
      List<Integer> live,
      List<Integer> catchingUp)
      throws InterruptedException {
    ProjectionName name = nameOf(beanClass);
    try (Application application = start(null, promptly(properties), Set.of(beanClass))) {
      assertStarted(application);
      BatchRecordingProjection projection = application.bean(beanClass);
      MultiProjectionRunner runner = application.bean(MultiProjectionRunner.class);
      await(
          () -> runner.status().get(name).state() == ProjectionState.LIVE,
          name.value() + " must go live");
      storeAtOnce(application, count);
      awaitEvents(projection, count);
      assertEquals(live, projection.batches(), "live, with " + properties);

      runner.stop();
      projection.forget();
      runner.reset(name);
      runner.start();
      awaitEvents(projection, count);
      assertEquals(catchingUp, projection.batches(), "catching up, with " + properties);
    }
  }

  /** Stores {@code count} events at once and compares the batches the next tick hands over. */
  private void assertScheduledBatches(
      Class<? extends BatchRecordingProjection> beanClass,
      Map<String, String> properties,
      int count,
      List<Integer> expected)
      throws InterruptedException {
    try (Application application = start(null, promptly(properties), Set.of(beanClass))) {
      assertStarted(application);
      storeAtOnce(application, count);
      BatchRecordingProjection projection = application.bean(beanClass);
      awaitEvents(projection, count);
      assertEquals(expected, projection.batches(), "on a tick, with " + properties);
    }
  }

  private void awaitEvents(BatchRecordingProjection projection, int count)
      throws InterruptedException {
    // Three seconds more than a test's own patience: a cron that fires every second.
    long deadline = System.nanoTime() + patience().plusSeconds(3).toNanos();
    while (projection.batches().stream().mapToInt(Integer::intValue).sum() < count) {
      if (System.nanoTime() > deadline) {
        fail("the projection must be handed " + count + " events; it was " + projection.batches());
      }
      Thread.sleep(20);
    }
  }

  // ---- where a projection starts -------------------------------------------------------------

  /**
   * On an event store with history, projections that declare {@code startAt = Start.HEAD} and a
   * saga whose subscription states it are handed no event of the history and every one appended
   * after they began. The projections record that start in the checkpoints of their read-model
   * store; the saga's subscription, which the application builds, in the checkpoint store the
   * integration hands out.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aProjectionThatDeclaresTheHeadIsHandedNoHistory() throws InterruptedException {
    DataSource database = databaseWithHistory();
    try (Application application =
        start(
            database,
            promptly(Map.of()),
            Set.of(
                ContractEventTypes.class,
                HeadStartProjection.class,
                HeadStartScheduledProjection.class))) {
      assertStarted(application);
      EventStore events = application.bean(EventStore.class);
      BackendStores stores = application.bean(BackendStores.class);
      GlobalOffset head = events.lastGlobalOffset();
      List<Long> handledBySaga = new CopyOnWriteArrayList<>();
      try (PollingEventSubscription saga =
          PollingEventSubscription.builder()
              .subscriptionName(SubscriptionName.of("contract-head-start-saga"))
              .eventStore(events)
              .offsetStore(stores.offsetStore())
              .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
              .sagaRunner(ContractBeans.sagaRunnerHandling(handledBySaga::add))
              .startAt(StartPosition.HEAD)
              .build()) {
        saga.start();
        assertEquals(Optional.of(head), saga.awaitBegun(patience()).offset());
        OffsetStore checkpoints = stores.defaultReadModelStore().checkpoints();
        for (Class<?> projection :
            List.of(HeadStartProjection.class, HeadStartScheduledProjection.class)) {
          await(
              () -> checkpoints.startOffset(nameOf(projection)).equals(Optional.of(head)),
              nameOf(projection).value() + " must begin at the head, " + head.value());
        }

        List<Long> appended = storeRecordedAt(application, 2, Instant.now());

        for (Class<? extends EffectRecordingProjection> projection :
            List.of(HeadStartProjection.class, HeadStartScheduledProjection.class)) {
          awaitOffsets(application.bean(projection), appended);
        }
        await(() -> handledBySaga.size() >= appended.size(), "the saga must handle new events");
        assertEquals(appended, handledBySaga);
      }
    }
  }

  /**
   * {@code streamrune.projections.<name>.start-at} takes the place of the declared start.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void theStartPropertyOfAProjectionWinsOverItsAnnotation() throws InterruptedException {
    DataSource database = databaseWithHistory();
    try (Application application =
        start(
            database,
            promptly(
                Map.of(
                    startKey(HeadStartProjection.NAME), "beginning",
                    startKey(HeadStartScheduledProjection.NAME), "BEGINNING",
                    startKey(UnstatedStartProjection.NAME), "head")),
            Set.of(
                ContractEventTypes.class,
                HeadStartProjection.class,
                HeadStartScheduledProjection.class,
                UnstatedStartProjection.class))) {
      assertStarted(application);
      List<Long> history =
          application.bean(EventStore.class).readGlobalStream(GlobalOffset.initial(), 10).stream()
              .map(event -> event.globalOffset().value())
              .toList();
      awaitOffsets(application.bean(HeadStartProjection.class), history);
      awaitOffsets(application.bean(HeadStartScheduledProjection.class), history);
      assertEquals(List.of(), application.bean(UnstatedStartProjection.class).offsets());
    }
  }

  /**
   * An external-effect projection that states no start and has never begun, on an event store with
   * history, refuses the start of the application. The message names the projection and the two
   * places where its start is stated.
   */
  @Test
  public void anExternalEffectWithoutAStartOnHistoryRefusesStart() {
    for (Map.Entry<String, Class<?>> projection :
        List.<Map.Entry<String, Class<?>>>of(
            Map.entry(UnstatedStartProjection.NAME, UnstatedStartProjection.class),
            Map.entry(
                UnstatedStartScheduledProjection.NAME, UnstatedStartScheduledProjection.class))) {
      try (Application application =
          start(
              databaseWithHistory(),
              promptly(Map.of()),
              Set.of(ContractEventTypes.class, projection.getValue()))) {
        assertRefused(
            application,
            projection.getKey(),
            "@ProjectionConfig",
            "startAt = Start.HEAD",
            startKey(projection.getKey()));
      }
    }
  }

  /** A start that is neither position refuses the start, naming the property and its value. */
  @Test
  public void aStartThatIsNoPositionRefusesStart() {
    for (String text : List.of("now", "0", "not-stated")) {
      try (Application application =
          start(
              null,
              promptly(Map.of(startKey(UnsizedProjection.NAME), text)),
              Set.of(UnsizedProjection.class))) {
        assertRefused(
            application, startKey(UnsizedProjection.NAME), "'" + text + "'", "beginning", "head");
      }
    }
  }

  /**
   * An inline projection has no checkpoint and so no start: one stated for it, in its annotation or
   * by the property, refuses the start.
   */
  @Test
  public void aStartOfAnInlineProjectionRefusesStart() {
    try (Application application =
        start(
            null,
            promptly(Map.of()),
            Set.of(HeadStartInlineProjection.class, ContractCommandRegistration.class))) {
      assertRefused(
          application, HeadStartInlineProjection.NAME, "@ProjectionConfig.startAt", "INLINE");
    }
    try (Application application =
        start(
            null,
            promptly(Map.of(startKey(ContractInlineProjection.NAME), "beginning")),
            Set.of(ContractInlineProjection.class, ContractCommandRegistration.class))) {
      assertRefused(
          application,
          ContractInlineProjection.NAME,
          startKey(ContractInlineProjection.NAME),
          "INLINE");
    }
  }

  /** A disabled projection does not start, so neither its start nor the lack of one is refused. */
  @Test
  public void theStartOfADisabledProjectionIsNotRead() {
    DataSource database = databaseWithHistory();
    try (Application application =
        start(
            database,
            promptly(
                Map.of(
                    disabling(UnstatedStartProjection.NAME), "false",
                    disabling(HeadStartProjection.NAME), "false",
                    startKey(HeadStartProjection.NAME), "now")),
            Set.of(
                ContractEventTypes.class,
                UnstatedStartProjection.class,
                HeadStartProjection.class))) {
      assertStarted(application);
    }
  }

  private static String startKey(String projection) {
    return "streamrune.projections." + projection + ".start-at";
  }

  /** A database whose event store holds three events recorded two days ago. */
  private DataSource databaseWithHistory() {
    DataSource database = database();
    try (Application filling = start(database, Map.of(), Set.of(ContractEventTypes.class))) {
      assertStarted(filling);
      storeRecordedAt(filling, 3, Instant.now().minus(Duration.ofDays(2)));
    }
    return reopened(database);
  }

  private void awaitOffsets(EffectRecordingProjection projection, List<Long> expected)
      throws InterruptedException {
    // Three seconds more than a test's own patience: a cron that fires every second.
    long deadline = System.nanoTime() + patience().plusSeconds(3).toNanos();
    while (projection.offsets().size() < expected.size() && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertEquals(expected, projection.offsets(), nameOf(projection.getClass()).value());
  }

  private static ProjectionName nameOf(Class<?> projection) {
    return ProjectionName.of(projection.getAnnotation(ProjectionConfig.class).name());
  }

  /** One append of {@code count} events, so that a reader finds all of them or none. */
  private static void storeAtOnce(Application application, int count) {
    storeRecordedAt(application, count, Instant.now());
  }

  /** As {@link #storeAtOnce}, recorded at {@code recordedAt}; answers the events' offsets. */
  private static List<Long> storeRecordedAt(
      Application application, int count, Instant recordedAt) {
    EventStore store = application.bean(EventStore.class);
    StreamId stream = contractStream("sized");
    EventType type = new ContractEventTypes().get().eventTypeOf(ContractCommandExecuted.class);
    Version stored = store.load(stream).version();
    GlobalOffset before = store.lastGlobalOffset();
    List<EventEnvelope> events = new ArrayList<>();
    for (int i = 1; i <= count; i++) {
      events.add(
          new EventEnvelope(
              GlobalOffset.of(0),
              stream,
              new Version(stored.value() + i),
              type,
              new ContractCommandExecuted("sized-" + i),
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  IdGenerator.generateCorrelationId(),
                  null,
                  null,
                  recordedAt)));
    }
    store.append(stream, events, stored);
    return store.readGlobalStream(before, count).stream()
        .map(event -> event.globalOffset().value())
        .toList();
  }

  // ---- projections that evict cached query results -------------------------------------------

  /** Runners that poll often, without the lease an in-memory checkpoint cannot be fenced under. */
  private static final Map<String, String> EVICTION =
      Map.of(
          "streamrune.polling-interval",
          "50ms",
          "streamrune.polling-jitter",
          "10ms",
          "streamrune.subscription.single-active-consumer.enabled",
          "false");

  /**
   * A continuous projection that declares {@code invalidatesQueryCache} is registered once, under
   * its own name, and the application's {@code CacheInvalidator} is notified once of the batch it
   * processed. A projection that does not declare it processes the same event and notifies nobody.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aProjectionThatDeclaresItEvictsAfterEachBatch() throws InterruptedException {
    try (Application application =
        start(
            null,
            EVICTION,
            Set.of(
                EvictingProjection.class,
                ContractProjection.class,
                RecordingCacheInvalidator.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      assertProjectionsActive(application, 2);
      assertLoggedOnce(
          application,
          ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO,
          EvictingProjection.NAME);
      assertEquals(
          0,
          logged(
              application,
              ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO,
              ContractProjection.NAME));

      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("evict-1"));

      awaitProcessed(application, EvictingProjection.NAME);
      awaitProcessed(application, ContractProjection.NAME);
      assertEquals(
          List.of(List.of(new ContractCommandExecuted("evict-1"))),
          application.bean(RecordingCacheInvalidator.class).batches(),
          "one notification, for the batch of the projection that declares it");
    }
  }

  /**
   * The same for a {@code SCHEDULED} projection: a drained chunk is a batch.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aScheduledProjectionThatDeclaresItEvictsAfterEachBatch() throws InterruptedException {
    try (Application application =
        start(
            null,
            EVICTION,
            Set.of(
                EvictingScheduledProjection.class,
                RecordingCacheInvalidator.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      assertProjectionsActive(application, 1);
      assertLoggedOnce(
          application,
          ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO,
          EvictingScheduledProjection.NAME);

      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("evict-2"));

      awaitProcessed(application, EvictingScheduledProjection.NAME);
      assertEquals(
          List.of(new ContractCommandExecuted("evict-2")),
          application.bean(RecordingCacheInvalidator.class).events(),
          "one notification, for the chunk the schedule drained");
    }
  }

  /**
   * The same for an {@code INLINE} projection: the batch is the events of one command, and the
   * invalidator has been notified when the command returns.
   */
  @Test
  public void anInlineProjectionThatDeclaresItEvictsAfterEachBatch() {
    try (Application application =
        start(
            null,
            EVICTION,
            Set.of(
                EvictingInlineProjection.class,
                ContractInlineProjection.class,
                RecordingCacheInvalidator.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      assertProjectionsActive(application, 2);
      assertLoggedOnce(
          application,
          ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO,
          EvictingInlineProjection.NAME);

      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("evict-3"));

      assertEquals(
          List.of(List.of(new ContractCommandExecuted("evict-3"))),
          application.bean(RecordingCacheInvalidator.class).batches(),
          "one notification, before the command returns");
    }
  }

  /**
   * A projection that declares {@code invalidatesQueryCache} keeps the registration of its bean:
   * the checkpoint under its name, its delivery mode on the gauge, and its error strategy with the
   * property override, here {@code SKIP} over the declared {@code HALT}: the runner moves past the
   * batch the projection fails on, which evicts nothing, and goes on to the next.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aDeclaredProjectionKeepsItsRegistration() throws InterruptedException {
    ContractBeans.ApplicationMetrics.reset();
    Map<String, String> skipping = new LinkedHashMap<>(EVICTION);
    skipping.put(
        "streamrune.projections." + RefusingEvictingProjection.NAME + ".error-strategy", "SKIP");
    try (Application application =
        start(
            null,
            skipping,
            Set.of(
                RefusingEvictingProjection.class,
                ContractBeans.ApplicationMetrics.class,
                RecordingCacheInvalidator.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      bus.execute(new ContractCommand(RefusingEvictingProjection.REFUSED_ID));
      awaitProcessed(application, RefusingEvictingProjection.NAME);
      bus.execute(new ContractCommand("accepted"));

      RecordingCacheInvalidator invalidator = application.bean(RecordingCacheInvalidator.class);
      await(
          () -> !invalidator.events().isEmpty(),
          "the batch after the skipped one must reach the invalidator");
      assertEquals(
          List.of(new ContractCommandExecuted("accepted")),
          invalidator.events(),
          "the batch the projection failed on evicts nothing");
      assertEquals(
          java.util.OptionalLong.of(1),
          ContractBeans.ApplicationMetrics.recorded()
              .lastGauge(
                  MetricNames.PROJECTIONS_DELIVERY_MODE,
                  MetricNames.TAG_PROJECTION_NAME,
                  RefusingEvictingProjection.NAME,
                  MetricNames.TAG_DELIVERY_MODE,
                  "AT_LEAST_ONCE_IDEMPOTENT"),
          "the delivery mode is the one the projection declares");
    } finally {
      ContractBeans.ApplicationMetrics.reset();
    }
  }

  /**
   * Without a {@code CacheInvalidator} bean, as with the query cache switched off, projections that
   * declare {@code invalidatesQueryCache} run without the eviction: the application starts, says so
   * once per projection at {@code INFO}, and the projections process their events.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aDeclaredProjectionWithoutAnInvalidatorStartsAndRuns() throws InterruptedException {
    try (Application application =
        start(
            null,
            EVICTION,
            Set.of(
                EvictingProjection.class,
                EvictingScheduledProjection.class,
                EvictingInlineProjection.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      assertProjectionsActive(application, 3);
      for (String name :
          List.of(
              EvictingProjection.NAME,
              EvictingScheduledProjection.NAME,
              EvictingInlineProjection.NAME)) {
        assertLoggedOnce(application, ProjectionDiscoveryMessages.NO_CACHE_INVALIDATOR_INFO, name);
        assertEquals(
            0, logged(application, ProjectionDiscoveryMessages.EVICTS_QUERY_CACHE_INFO, name));
      }

      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("evict-4"));

      awaitProcessed(application, EvictingProjection.NAME);
      awaitProcessed(application, EvictingScheduledProjection.NAME);
    }
  }

  /**
   * With the query cache on, the invalidator is the query bus's: a cached answer is served until
   * the projection that declares {@code invalidatesQueryCache} has processed an event of the
   * query's {@code invalidateOn}, and is computed again after that.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void aProjectionThatDeclaresItEvictsTheCachedAnswer() throws InterruptedException {
    Map<String, String> cached = new LinkedHashMap<>(EVICTION);
    cached.put("streamrune.query-cache.enabled", "true");
    try (Application application =
        start(null, cached, Set.of(EvictingProjection.class, ContractCommandRegistration.class))) {
      assertStarted(application);
      EvictingProjection projection = application.bean(EvictingProjection.class);
      AtomicInteger computed = new AtomicInteger();
      QueryBus queries = application.bean(QueryBus.class);
      queries.register(
          EventsProcessed.class,
          _ -> {
            computed.incrementAndGet();
            return projection.processed();
          });
      assertEquals(0L, queries.dispatch(new EventsProcessed()));
      assertEquals(0L, queries.dispatch(new EventsProcessed()));
      assertEquals(1, computed.get(), "the second answer is the cached one");

      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("evict-5"));

      await(
          () -> queries.dispatch(new EventsProcessed()) == 1L,
          "the cached answer must be evicted once the projection has processed the event");
    }
  }

  /**
   * The same for an {@code INLINE} projection, whose invalidator, the query cache's own, is
   * resolved while the command bus is built: the application starts, and the cached answer is
   * evicted before the command returns.
   */
  @Test
  public void anInlineProjectionThatDeclaresItEvictsTheCachedAnswer() {
    Map<String, String> cached = new LinkedHashMap<>(EVICTION);
    cached.put("streamrune.query-cache.enabled", "true");
    try (Application application =
        start(
            null,
            cached,
            Set.of(EvictingInlineProjection.class, ContractCommandRegistration.class))) {
      assertStarted(application);
      AtomicInteger computed = new AtomicInteger();
      QueryBus queries = application.bean(QueryBus.class);
      queries.register(EventsProcessed.class, _ -> (long) computed.incrementAndGet());
      assertEquals(1L, queries.dispatch(new EventsProcessed()));
      assertEquals(1L, queries.dispatch(new EventsProcessed()), "the cached answer");

      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("evict-6"));

      assertEquals(
          2L, queries.dispatch(new EventsProcessed()), "evicted before the command returns");
    }
  }

  /** Two {@code CacheInvalidator} beans, neither the default, leave the choice open: refused. */
  @Test
  public void twoCacheInvalidatorBeansRefuseStart() {
    for (Class<?> projection :
        List.of(
            EvictingProjection.class,
            EvictingScheduledProjection.class,
            EvictingInlineProjection.class)) {
      try (Application application =
          start(
              null,
              EVICTION,
              Set.of(projection, RecordingCacheInvalidator.class, SecondCacheInvalidator.class))) {
        assertRefused(application, "CacheInvalidator");
      }
    }
  }

  /**
   * An {@code INLINE} projection that declares {@code invalidatesQueryCache} is registered with the
   * invalidator while the command bus is built. An invalidator that needs the bus, here through the
   * query cache's {@code QueryAuthorizer}, can be built neither before nor after it: the start is
   * refused, naming the projection and the bus. A {@code CONTINUOUS} projection has no such cycle.
   */
  @Test
  public void anInlineProjectionWhoseInvalidatorNeedsTheCommandBusRefusesStart() {
    Map<String, String> cached = new LinkedHashMap<>(EVICTION);
    cached.put("streamrune.query-cache.enabled", "true");
    try (Application application =
        start(null, cached, Set.of(EvictingInlineProjection.class, BusQueryAuthorizer.class))) {
      assertRefused(
          application, "'" + EvictingInlineProjection.NAME + "'", "CacheInvalidator", "CommandBus");
    }
    try (Application application =
        start(null, cached, Set.of(EvictingProjection.class, BusQueryAuthorizer.class))) {
      assertStarted(application);
    }
  }

  /**
   * A {@code CacheAwareProjection} bean is not discovered, whatever it wraps: its class carries no
   * {@code @ProjectionConfig}. An application registers one with a runner of its own.
   */
  @Test
  public void aCacheAwareProjectionBeanIsNotDiscovered() {
    assertTheStartupLineCounts(null, 0, Map.of(), Set.of(CacheAwareProjectionBean.class), null);
  }

  /** Waits until the projection's checkpoint has passed the first event. */
  private void awaitProcessed(Application application, String projection)
      throws InterruptedException {
    // Three seconds more than a test's own patience: a cron that fires every second.
    long deadline = System.nanoTime() + patience().plusSeconds(3).toNanos();
    OffsetStore checkpoints = application.bean(OffsetStore.class);
    while (checkpoints.getLastOffset(ProjectionName.of(projection)).value() == 0) {
      if (System.nanoTime() > deadline) {
        fail(projection + " must move its checkpoint, held under its own name, past the event");
      }
      Thread.sleep(20);
    }
  }

  private static void assertProjectionsActive(Application application, int expected) {
    List<String> lines = application.startupLogLines();
    assertTrue(
        lines.stream().anyMatch(line -> line.endsWith("| Projections: " + expected + " active")),
        () -> "the startup line must count " + expected + ":\n  " + String.join("\n  ", lines));
  }

  private static void assertLoggedOnce(Application application, String line, String projection) {
    assertEquals(
        1,
        logged(application, line, projection),
        () ->
            "the start must log once \""
                + line.replace("{}", projection)
                + "\"; it logged:\n  "
                + String.join("\n  ", application.startupLogLines()));
  }

  /** How many {@code INFO} records of the start are {@code line} for {@code projection}. */
  private static long logged(Application application, String line, String projection) {
    String expected = line.replace("{}", projection);
    return application.startupLogLines().stream()
        .filter(logged -> logged.startsWith("INFO") && logged.endsWith(expected))
        .count();
  }

  private static String disabling(String projectionName) {
    return "streamrune.projections." + projectionName + ".enabled";
  }

  /**
   * Starts without the single-active-consumer lease, which the in-memory checkpoint of a start
   * without a database cannot be fenced under, and asserts the startup line's count.
   *
   * @param dataSource as {@link #start}'s
   * @param subscriptions the runner projections the health check must carry a subscription detail
   *     for, of the contract's two; {@code null} leaves the health check unread
   */
  private void assertTheStartupLineCounts(
      DataSource dataSource,
      int expected,
      Map<String, String> properties,
      Set<Class<?>> beans,
      Set<String> subscriptions) {
    Map<String, String> configuration = new LinkedHashMap<>(properties);
    configuration.put("streamrune.subscription.single-active-consumer.enabled", "false");
    try (Application application = start(dataSource, configuration, beans)) {
      assertStarted(application);
      List<String> lines =
          application.startupLogLines().stream()
              .filter(line -> line.contains("| Projections: "))
              .toList();
      Supplier<String> start =
          () ->
              "with the properties "
                  + properties
                  + " and the beans "
                  + beans.stream().map(Class::getSimpleName).sorted().toList();
      assertTrue(
          lines.size() == 1 && lines.getFirst().endsWith("| Projections: " + expected + " active"),
          () ->
              start.get()
                  + " the start must log one startup line ending in \"Projections: "
                  + expected
                  + " active\"; it logged "
                  + (lines.isEmpty() ? application.startupLogLines() : lines));
      if (subscriptions == null) {
        return;
      }
      // The expected ones first: a runner's subscription may appear a moment after the start, so
      // the absent ones are read once the others are there.
      for (String name :
          Stream.of(ContractProjection.NAME, ContractScheduledProjection.NAME)
              .sorted(Comparator.comparing(subscriptions::contains).reversed())
              .toList()) {
        String detail = "subscription." + name + ".";
        Predicate<Map<String, Object>> reported =
            details -> details.keySet().stream().anyMatch(key -> key.startsWith(detail));
        boolean runs = subscriptions.contains(name);
        Map<String, Object> health =
            awaitHealth(application, details -> reported.test(details) == runs);
        assertEquals(
            runs,
            reported.test(details(health)),
            () -> start.get() + " the health check and the subscription " + name + ": " + health);
      }
    }
  }

  /**
   * {@code streamrune.saga.parallelism} reaches a saga runner that names no parallelism: the start
   * logs the runner's line with the value and the property it came from.
   */
  @Test
  public void theGlobalSagaParallelismReachesARunnerThatNamedNothing() {
    try (Application application =
        start(
            null, Map.of("streamrune.saga.parallelism", "8"), Set.of(SagaWithSubscription.class))) {
      assertStarted(application);
      assertSagaLine(application, "parallelism 8 (streamrune.saga.parallelism)");
    }
  }

  /**
   * A saga runner that names its parallelism on its builder keeps it against {@code
   * streamrune.saga.parallelism}.
   */
  @Test
  public void aRunnerThatNamedItsParallelismKeepsItAgainstTheGlobalProperty() {
    try (Application application =
        start(
            null,
            Map.of("streamrune.saga.parallelism", "8"),
            Set.of(SagaWithBuilderParallelism.class))) {
      assertStarted(application);
      assertSagaLine(application, "parallelism 2 (SagaRunner.Builder.parallelism)");
    }
  }

  /**
   * {@code streamrune.saga.subscriptions.<name>.parallelism} of the subscription a saga runner is
   * bound to wins over the runner's builder.
   */
  @Test
  public void aSubscriptionPropertyWinsOverTheBuilder() {
    String property =
        "streamrune.saga.subscriptions." + SagaWithSubscription.SUBSCRIPTION + ".parallelism";
    try (Application application =
        start(null, Map.of(property, "16"), Set.of(SagaWithBuilderParallelism.class))) {
      assertStarted(application);
      assertSagaLine(application, "parallelism 16 (" + property + ")");
    }
  }

  /**
   * A per-subscription parallelism that names no subscription a saga runner is bound to refuses the
   * start, and the refusal lists the unknown name and the known ones.
   */
  @Test
  public void anUnknownSagaSubscriptionNameRefusesStartListingTheKnownNames() {
    try (Application application =
        start(
            null,
            Map.of("streamrune.saga.subscriptions.nope.parallelism", "2"),
            Set.of(SagaWithSubscription.class))) {
      assertRefused(application, "[nope]", "[" + SagaWithSubscription.SUBSCRIPTION + "]");
    }
  }

  /** The start logged the saga runner's {@code INFO} line, and it contains {@code fragment}. */
  private static void assertSagaLine(Application application, String fragment) {
    List<String> lines = application.startupLogLines();
    String type = "saga type " + ContractBeans.CONTRACT_SAGA.value();
    assertTrue(
        lines.stream()
            .anyMatch(
                line -> line.startsWith("INFO") && line.contains(type) && line.contains(fragment)),
        () ->
            "the start must log the saga runner's INFO line with \""
                + fragment
                + "\"; it logged:\n  "
                + String.join("\n  ", lines));
  }

  /**
   * Closing the application stops the integration's runners before the container closes the
   * database the event store reads: the projection runner polls the database while the application
   * runs; when the container closes the {@code DataSource}, every connection taken from it has been
   * returned, so no runner is in the middle of a poll; and no thread asks it for a connection
   * afterwards.
   *
   * <p>The assertion is a necessary condition of the order, not the order itself: a runner stopped
   * within one idle interval after the close, with its poll thread asleep, passes unobserved; the
   * 20 ms interval keeps that window small.
   *
   * <p>It runs twice: with the backend's default — on PostgreSQL the single-active-consumer lease,
   * so the leadership the integration builds also releases its leases before the database closes;
   * on SQLite no lease — and with the lease switched off, where a projection runner the integration
   * does not stop keeps polling, because no closed leadership parks it in standby.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void shutdownStopsRunnersBeforeTheEventStoreCloses() throws InterruptedException {
    Map<String, String> polling =
        Map.of("streamrune.polling-interval", "PT0.02S", "streamrune.polling-jitter", "PT0S");
    assertRunnersStopBeforeTheDatabaseCloses(polling);
    Map<String, String> withoutLease = new LinkedHashMap<>(polling);
    withoutLease.put("streamrune.subscription.single-active-consumer.enabled", "false");
    assertRunnersStopBeforeTheDatabaseCloses(withoutLease);
  }

  private void assertRunnersStopBeforeTheDatabaseCloses(Map<String, String> properties)
      throws InterruptedException {
    RecordingDataSource database = new RecordingDataSource(database());
    try (Application application = start(database, properties, Set.of(ContractProjection.class))) {
      assertStarted(application);
      long afterStart = database.connectionsGranted();
      await(
          () -> database.connectionsGranted() > afterStart + 5,
          "the projection runner must poll the database while the application runs " + properties);
    }
    assertTrue(
        database.isClosed(),
        "the container must close the DataSource when the application closes " + properties);
    assertEquals(
        0,
        database.connectionsInUseAtClose(),
        "every connection must be returned before the container closes the DataSource: a runner"
            + " still running a poll is not stopped "
            + properties);
    // A runner still alive asks for its next page within a few polling intervals.
    Thread.sleep(500);
    assertEquals(
        List.of(),
        database.requestsAfterClose(),
        "no thread may ask the closed DataSource for a connection: every runner must be stopped"
            + " before the container closes it "
            + properties);
  }

  /**
   * The background runner an application gets from the container is the one the integration
   * started, however often it asks: it reports the projection as live, refuses a {@code reset},
   * which would rewind the checkpoint under the running projection, and refuses a second {@code
   * start}, which would run every projection twice in one process. The rebuild an operator does on
   * it, {@code stop}, {@code reset}, {@code start}, replays the projection that runs.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void anInjectedRunnerIsTheRunningOne() throws InterruptedException {
    Map<String, String> properties = new LinkedHashMap<>(PROMPT_RUNNERS);
    properties.put("streamrune.outbox.enabled", "true");
    try (Application application =
        start(
            null,
            properties,
            Set.of(
                EvictingProjection.class,
                EvictingScheduledProjection.class,
                ContractCommandRegistration.class,
                OutboxStoreBean.class,
                AcceptingOutboxPublisher.class))) {
      assertStarted(application);

      MultiProjectionRunner runner = application.bean(MultiProjectionRunner.class);
      assertSame(runner, application.bean(MultiProjectionRunner.class));
      ProjectionName continuous = ProjectionName.of(EvictingProjection.NAME);
      await(
          () -> runner.status().get(continuous).state() == ProjectionState.LIVE,
          "the projection runner the application injects must be the running one");
      assertThrows(IllegalStateException.class, () -> runner.reset(continuous));
      assertThrows(IllegalStateException.class, runner::start);

      ScheduledProjectionRunner scheduled = application.bean(ScheduledProjectionRunner.class);
      assertSame(scheduled, application.bean(ScheduledProjectionRunner.class));
      ProjectionName onSchedule = ProjectionName.of(EvictingScheduledProjection.NAME);
      assertThrows(IllegalStateException.class, () -> scheduled.reset(onSchedule));
      assertThrows(IllegalStateException.class, scheduled::start);

      OutboxPoller relay = application.bean(OutboxPoller.class);
      assertSame(relay, application.bean(OutboxPoller.class));
      assertTrue(relay.isStarted(), "the outbox relay the application injects must be started");
      assertThrows(IllegalStateException.class, relay::start);

      EvictingProjection projection = application.bean(EvictingProjection.class);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("injected-1"));
      await(() -> projection.processed() == 1, "the projection must process the event");
      runner.stop();
      runner.reset(continuous);
      runner.start();
      await(() -> projection.processed() == 2, "the projection must replay the event once");
    }
  }

  /**
   * A started application with no configuration of its own has the defaults the configuration
   * reference states, the one table that holds the three integrations to the same defaults: every
   * key of the reference, a projection's keys aside, is a key of the application's configuration,
   * with the stated default.
   */
  @Test
  public void configurationDefaultsEqualTheOracle() {
    try (Application application = start(null, Map.of(), Set.of())) {
      assertStarted(application);
      Map<String, String> bound = new TreeMap<>(configurationDefaults(application));
      assertEquals(
          "7d", bound.get("streamrune.dead-letter.retention-max-age"), () -> String.valueOf(bound));
      assertEquals(
          "7d", bound.get("streamrune.inbox.retention-max-age"), () -> String.valueOf(bound));
      assertEquals(
          "5m",
          bound.get("streamrune.crypto.cache.expire-after-write"),
          () -> String.valueOf(bound));

      Map<String, String> stated = configurationReference();
      List<String> problems = new ArrayList<>();
      stated.forEach(
          (key, statedDefault) -> {
            String bindsDefault = bound.get(key);
            if (bindsDefault == null) {
              if (!key.contains("<")) {
                problems.add(key + ": the reference states " + statedDefault + ", not bound");
              }
            } else if (!bindsDefault.equals(statedDefault)) {
              problems.add(
                  key + ": the reference states " + statedDefault + ", bound " + bindsDefault);
            }
          });
      if (!problems.isEmpty()) {
        fail(
            problems.size()
                + " key(s) of docs/guide/configuration.md the application binds differently:\n  "
                + String.join("\n  ", problems));
      }
    }
  }

  // ---- the backend SPI ---------------------------------------------------------------------

  /** Runners that poll often enough for a test. */
  private static final Map<String, String> PROMPT_POLLING =
      Map.of("streamrune.polling-interval", "50ms", "streamrune.polling-jitter", "10ms");

  /**
   * With a {@code DataSource} the integration opens its stores through the selected backend —
   * {@code postgres} when {@code streamrune.backend} is not set, {@link #backendName()} — and
   * exposes that bundle as the {@code BackendStores} bean an application builds its optional
   * infrastructure from. The stores the integration wires are the bundle's own: its subscription
   * checkpoint is the bundle's offset store, not a second instance.
   */
  @Test
  public void backendStoresBeanIsExposed() {
    try (Application application = start(database(), Map.of(), Set.of())) {
      assertStarted(application);
      BackendStores stores = application.bean(BackendStores.class);
      assertEquals(backendName(), stores.backendName(), "the bundle is the selected backend's");
      assertSame(
          stores.offsetStore(),
          application.bean(OffsetStore.class),
          "the subscription checkpoint the integration wires is the bundle's offset store");
    }
  }

  /**
   * A projection that declares {@code readModelStore = ReadModelStore.DEFAULT} is routed to the
   * default read-model store, the backend's, whatever its name: its position is held in that
   * store's checkpoints, and the event store's subscription checkpoint holds none for it. The
   * application registers its event types, which the projection runner reads back.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void defaultAliasRoutesToDefaultStore() throws InterruptedException {
    try (Application application =
        start(
            database(),
            PROMPT_POLLING,
            Set.of(
                ContractEventTypes.class,
                DefaultAliasProjection.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("alias-1"));
      BackendStores stores = application.bean(BackendStores.class);
      ReadModelStore defaultStore = stores.defaultReadModelStore();
      ProjectionName name = ProjectionName.of(DefaultAliasProjection.NAME);
      await(
          () -> defaultStore.checkpoints().getLastOffset(name).value() > 0,
          "the projection declaring the alias must checkpoint in the default store "
              + defaultStore.name());
      assertEquals(stores.backendName(), defaultStore.name(), "the default store is the backend's");
      assertEquals(
          0L,
          stores.offsetStore().getLastOffset(name).value(),
          "the subscription checkpoint must hold no position for a projection routed to a store");
    }
  }

  /** Runners and a feed that poll so seldom that what they receive in a test woke them. */
  private static final Map<String, String> WOKEN_ONLY =
      Map.of(
          "streamrune.polling-interval", "1h",
          "streamrune.polling-jitter", "0ms",
          "streamrune.sse.enabled", "true",
          "streamrune.sse.polling-interval", "1h");

  /**
   * The application's {@code AppendSignal} bean wakes the projection runner, a saga subscription
   * built on a {@code SagaRunner} bean, and the SSE feed after a committed append: all three poll
   * once an hour here, and each receives every event of a series, of which its first poll can have
   * read the first one only. On SQLite the bean is the backend's ({@code
   * BackendStores.appendSignal()}), the signal of the database file. On PostgreSQL it is the push
   * listener ({@code PostgresAppendSignal}, a {@link PushListenerAware}), which hears the event
   * store's {@code NOTIFY} on one {@code LISTEN} connection for the whole application, however many
   * subscriptions wait on it, and which the health check reports as {@code event-notify-listen}.
   * The projection's catch-up after each command is measured and printed, and must take well under
   * a second; it is asserted below two.
   *
   * @throws Exception if the application or the test setup fails
   */
  @Test
  public void anAppendWakesTheSubscriptions() throws Exception {
    if (supportsMultiInstance() && !runsOnPostgresServer()) {
      return;
    }
    DataSource database = database();
    try (Application application =
        start(
            database,
            WOKEN_ONLY,
            Set.of(
                ContractEventTypes.class,
                DefaultAliasProjection.class,
                ContractCommandRegistration.class,
                UngatedSagaRunner.class,
                IdentifiedCallers.class))) {
      assertStarted(application);
      AppendSignal signal = application.bean(AppendSignal.class);
      BackendStores stores = application.bean(BackendStores.class);
      assertNotSame(AppendSignal.NOOP, signal, "the backend signals its appends");
      if (runsOnPostgresServer()) {
        PushListenerAware listener =
            assertInstanceOf(
                PushListenerAware.class, signal, "on PostgreSQL the signal is the push listener");
        await(
            () -> listener.pushListenerState() == PushListenerAware.PushListenerState.LISTENING,
            "the push listener must listen");
      } else {
        assertSame(stores.appendSignal(), signal, "the append signal is the backend's");
      }

      EventStore events = application.bean(EventStore.class);
      OffsetStore projected = stores.defaultReadModelStore().checkpoints();
      InMemoryOffsetStore handled = new InMemoryOffsetStore();
      List<Long> sent = new CopyOnWriteArrayList<>();
      List<Long> catchUpMillis = new ArrayList<>();
      application
          .bean(SseEventPublisher.class)
          .subscribe(
              contractStream("wake-1"), envelope -> sent.add(envelope.globalOffset().value()));
      SagaRunner<?> sagaRunner = application.bean(SagaRunner.class);
      try (PollingEventSubscription saga =
          PollingEventSubscription.builder()
              .subscriptionName(SubscriptionName.of("contract-woken-saga"))
              .eventStore(events)
              .offsetStore(handled)
              .config(SubscriptionConfig.pollingOnly(Duration.ofHours(1)))
              .sagaRunner(sagaRunner)
              .build()) {
        saga.start();
        for (int append = 1; append <= 5; append++) {
          application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("wake-1"));
          long executed = System.nanoTime();
          long offset = events.lastGlobalOffset().value();
          catchUpMillis.add(
              millisUntil(
                  () ->
                      projected
                              .getLastOffset(ProjectionName.of(DefaultAliasProjection.NAME))
                              .value()
                          >= offset,
                  executed,
                  "append " + append + " must wake the projection runner"));
          await(
              () ->
                  handled.getLastOffset(ProjectionName.of("contract-woken-saga")).value() >= offset,
              "append " + append + " must wake the saga's subscription");
          await(() -> sent.contains(offset), "append " + append + " must wake the SSE feed");
        }
      }
      System.out.println(
          "[push-latency] "
              + getClass().getSimpleName()
              + " backend="
              + stores.backendName()
              + " projection catch-up after execute(), ms: "
              + catchUpMillis);
      for (long millis : catchUpMillis) {
        assertTrue(
            millis < 2_000,
            () ->
                "a projection woken by the append catches up well under a second: "
                    + catchUpMillis);
      }
      if (runsOnPostgresServer()) {
        assertEquals(
            1,
            listenSessions(database),
            "the projection runner, the saga subscription and the SSE feed share one LISTEN"
                + " connection");
        Map<String, Object> health =
            awaitHealth(
                application,
                details -> "listening".equals(details.get("relay.event-notify-listen.state")));
        assertEquals(
            "UP",
            String.valueOf(details(health).get("relay.event-notify-listen.status")),
            () -> "the health check must carry the push listener, UP: " + health);
      }
    }
    if (runsOnPostgresServer()) {
      await(
          () -> listenSessions(database) == 0,
          "the application's close must end its LISTEN session");
    }
  }

  /**
   * On PostgreSQL, {@code streamrune.subscription.listen-notify.enabled=false} turns the push
   * listener off: the {@code AppendSignal} bean is {@code NOOP}, no {@code LISTEN} session is
   * opened, the health check reports the component {@code event-notify-listen} with the state
   * {@code disabled}, and the projection still catches up, on its polling interval. On SQLite the
   * property changes nothing, so the rule is left out.
   *
   * @throws Exception if the application or the test setup fails
   */
  @Test
  public void withListenNotifyOffTheSubscriptionsPoll() throws Exception {
    if (!runsOnPostgresServer()) {
      return;
    }
    DataSource database = database();
    try (Application application =
        start(
            database,
            Map.of(
                "streamrune.subscription.listen-notify.enabled", "false",
                "streamrune.polling-interval", "200ms",
                "streamrune.polling-jitter", "0ms"),
            Set.of(
                ContractEventTypes.class,
                DefaultAliasProjection.class,
                ContractCommandRegistration.class,
                IdentifiedCallers.class))) {
      assertStarted(application);
      assertSame(
          AppendSignal.NOOP,
          application.bean(AppendSignal.class),
          "with push off the subscriptions poll");
      OffsetStore projected =
          application.bean(BackendStores.class).defaultReadModelStore().checkpoints();
      EventStore events = application.bean(EventStore.class);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("polled-1"));
      long offset = events.lastGlobalOffset().value();
      await(
          () ->
              projected.getLastOffset(ProjectionName.of(DefaultAliasProjection.NAME)).value()
                  >= offset,
          "the projection runner must catch up by polling");
      assertEquals(0, listenSessions(database), "with push off nothing listens");
      Map<String, Object> health =
          awaitHealth(
              application, details -> details.containsKey("relay.event-notify-listen.state"));
      assertEquals(
          "disabled",
          String.valueOf(details(health).get("relay.event-notify-listen.state")),
          () -> "the health check must report the push listener disabled: " + health);
      assertEquals("UP", String.valueOf(details(health).get("relay.event-notify-listen.status")));
    }
  }

  /** What an application needs to run every background loop, its own timeout runner included. */
  private static final Set<Class<?>> EVERY_BACKGROUND_LOOP =
      Set.of(
          ContractEventTypes.class,
          BackendOutboxStore.class,
          ContractOutboxMapper.class,
          AcceptingOutboxPublisher.class,
          DeadLetterQueueBean.class,
          UngatedSagaRunner.class,
          ContractBeans.TimeoutRunnerOfASagaNobodyDrives.class);

  /** The background loops that are beans; the compensation-retry sweeper is none. */
  private static final List<Class<? extends AutoCloseable>> BACKGROUND_LOOP_BEANS =
      List.of(
          OutboxPoller.class,
          DeadLetterRetryRunner.class,
          SagaTimeoutRunner.class,
          InboxRetentionSweeper.class,
          OutboxRetentionSweeper.class,
          DeadLetterRetentionSweeper.class,
          SagaDeadLetterRetentionSweeper.class);

  /**
   * {@code streamrune.background.stop-timeout} reaches every background loop, the application's
   * {@code SagaTimeoutRunner} bean that names no stop timeout included; unset, each waits 30
   * seconds.
   */
  @Test
  public void theStopTimeoutReachesEveryBackgroundLoop() {
    for (Map.Entry<Map<String, String>, Duration> configured :
        List.of(
            Map.entry(Map.<String, String>of(), Duration.ofSeconds(30)),
            Map.entry(
                Map.of("streamrune.background.stop-timeout", "1500ms"), Duration.ofMillis(1500)))) {
      Map<String, String> properties = new HashMap<>(configured.getKey());
      properties.put("streamrune.outbox.enabled", "true");
      try (Application application = start(database(), properties, EVERY_BACKGROUND_LOOP)) {
        assertStarted(application);
        for (Class<? extends AutoCloseable> loop : BACKGROUND_LOOP_BEANS) {
          assertEquals(
              configured.getValue(),
              BackgroundStopTimeout.effectiveOf(application.bean(loop)),
              () -> loop.getSimpleName() + " with " + configured.getKey());
        }
        List<SagaCompensationRetrySweeper<?>> sweepers = compensationRetrySweepers(application);
        assertEquals(1, sweepers.size(), "one sweeper for the application's saga runner");
        assertEquals(
            configured.getValue(),
            BackgroundStopTimeout.effectiveOf(sweepers.getFirst()),
            () -> "SagaCompensationRetrySweeper with " + configured.getKey());
      }
    }
  }

  /**
   * A stop timeout below one millisecond refuses the start with the property and the value, in an
   * application with every background loop and in one without any.
   */
  @Test
  public void aStopTimeoutBelowOneMillisecondRefusesStart() {
    for (Map.Entry<String, String> refused :
        List.of(Map.entry("0s", "PT0S"), Map.entry("-1s", "PT-1S"))) {
      Map<String, String> properties =
          Map.of(
              "streamrune.background.stop-timeout",
              refused.getKey(),
              "streamrune.outbox.enabled",
              "true");
      String message =
          "streamrune.background.stop-timeout must be at least 1ms, got: " + refused.getValue();
      try (Application application = start(database(), properties, EVERY_BACKGROUND_LOOP)) {
        assertRefused(application, message);
      }
      try (Application application =
          start(
              null,
              Map.of("streamrune.background.stop-timeout", refused.getKey()),
              Set.<Class<?>>of())) {
        assertRefused(application, message);
      }
    }
  }

  /**
   * On PostgreSQL, {@code streamrune.subscription.listen-notify.min-interval} reaches the {@code
   * AppendSignal} bean, which asks every loop it wakes for it ({@link
   * AppendSignal#minWakeInterval()}): 250 ms when unset. On SQLite the property changes nothing, so
   * the rule is left out.
   */
  @Test
  public void theMinimumWakeIntervalReachesTheAppendSignal() {
    if (!runsOnPostgresServer()) {
      return;
    }
    DataSource database = database();
    for (Map.Entry<Map<String, String>, Duration> configured :
        List.of(
            Map.entry(Map.<String, String>of(), Duration.ofMillis(250)),
            Map.entry(
                Map.of("streamrune.subscription.listen-notify.min-interval", "1s"),
                Duration.ofSeconds(1)))) {
      try (Application application =
          start(database, configured.getKey(), Set.of(ContractEventTypes.class))) {
        assertStarted(application);
        assertEquals(configured.getValue(), application.bean(AppendSignal.class).minWakeInterval());
      }
    }
  }

  /**
   * On PostgreSQL, an application with nothing that waits on the {@code AppendSignal} bean — no
   * continuous projection, no saga, no outbox relay, no Server-Sent Events feed — opens no {@code
   * LISTEN} session, and its health check carries no {@code event-notify-listen} component. On
   * SQLite there is no session to open, so the rule is left out.
   *
   * @throws Exception if the application or the test setup fails
   */
  @Test
  public void withoutAWaitingSubscriptionNothingListens() throws Exception {
    if (!runsOnPostgresServer()) {
      return;
    }
    DataSource database = database();
    try (Application application =
        start(
            database,
            Map.of("streamrune.sse.enabled", "false"),
            Set.of(ContractEventTypes.class))) {
      assertStarted(application);
      Thread.sleep(500);
      assertEquals(0, listenSessions(database), "nothing waits, so nothing listens");
      Map<String, Object> health = awaitHealth(application, details -> true);
      assertFalse(
          details(health).containsKey("relay.event-notify-listen.state"),
          () -> "the health check must not carry a push listener: " + health);
    }
  }

  /**
   * On PostgreSQL, a {@code LISTEN} session the server terminates ({@code pg_terminate_backend}) is
   * replaced: the listener reconnects after its backoff, the waiting subscriptions are woken once
   * when its new {@code LISTEN} takes effect, and the next append wakes the projection again, well
   * under the polling interval of an hour. On SQLite there is no connection to lose, so the rule is
   * left out.
   *
   * @throws Exception if the application or the test setup fails
   */
  @Test
  public void aTerminatedListenSessionIsReplaced() throws Exception {
    if (!runsOnPostgresServer()) {
      return;
    }
    DataSource database = database();
    try (Application application =
        start(
            database,
            WOKEN_ONLY,
            Set.of(
                ContractEventTypes.class,
                DefaultAliasProjection.class,
                ContractCommandRegistration.class,
                IdentifiedCallers.class))) {
      assertStarted(application);
      PushListenerAware listener =
          assertInstanceOf(PushListenerAware.class, application.bean(AppendSignal.class));
      await(
          () -> listener.pushListenerState() == PushListenerAware.PushListenerState.LISTENING,
          "the push listener must listen");
      OffsetStore projected =
          application.bean(BackendStores.class).defaultReadModelStore().checkpoints();
      EventStore events = application.bean(EventStore.class);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);

      bus.execute(new ContractCommand("before-loss"));
      long beforeLoss = events.lastGlobalOffset().value();
      await(
          () ->
              projected.getLastOffset(ProjectionName.of(DefaultAliasProjection.NAME)).value()
                  >= beforeLoss,
          "the append before the loss must wake the projection runner");

      assertEquals(1, terminateListenSessions(database), "one LISTEN session to terminate");
      await(
          () -> listener.pushListenerState() != PushListenerAware.PushListenerState.LISTENING,
          "the listener must notice the terminated session");
      await(
          () ->
              listener.pushListenerState() == PushListenerAware.PushListenerState.LISTENING
                  && listenSessions(database) == 1,
          "the listener must listen again on a new session");

      bus.execute(new ContractCommand("after-loss"));
      long executed = System.nanoTime();
      long afterLoss = events.lastGlobalOffset().value();
      long millis =
          millisUntil(
              () ->
                  projected.getLastOffset(ProjectionName.of(DefaultAliasProjection.NAME)).value()
                      >= afterLoss,
              executed,
              "the append after the reconnect must wake the projection runner");
      System.out.println(
          "[push-latency] "
              + getClass().getSimpleName()
              + " after reconnect, projection catch-up ms: "
              + millis);
      assertTrue(millis < 2_000, () -> "woken after the reconnect, not polled: " + millis + " ms");
    }
  }

  /**
   * Milliseconds from {@code since} until {@code condition} holds, read every millisecond; fails
   * after {@link #patience()}.
   */
  private long millisUntil(java.util.function.BooleanSupplier condition, long since, String what)
      throws InterruptedException {
    long deadline = System.nanoTime() + patience().toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        fail(what + " (waited " + patience() + ")");
      }
      Thread.sleep(1);
    }
    return (System.nanoTime() - since) / 1_000_000;
  }

  /** The LISTEN sessions of the push listener on {@code database}'s database. */
  private static int listenSessions(DataSource database) {
    return countOrTerminateListenSessions(database, "count(*)");
  }

  /** Terminates the LISTEN sessions of the push listener on {@code database}'s database. */
  private static int terminateListenSessions(DataSource database) {
    return countOrTerminateListenSessions(database, "count(pg_terminate_backend(pid))");
  }

  private static int countOrTerminateListenSessions(DataSource database, String what) {
    try (var connection = database.getConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                "SELECT "
                    + what
                    + " FROM pg_stat_activity WHERE datname = current_database()"
                    + " AND application_name LIKE '%streamrune-events-listen'"
                    + " AND pid <> pg_backend_pid()")) {
      rows.next();
      return rows.getInt(1);
    } catch (java.sql.SQLException e) {
      throw new IllegalStateException("cannot read pg_stat_activity", e);
    }
  }

  /**
   * A committed append wakes the idle outbox relay: the integration hands its {@code AppendSignal}
   * bean to the relay it builds — on SQLite the database file's signal, on PostgreSQL the push
   * listener, woken by the {@code NOTIFY} of the append whose transaction wrote the entry. The
   * flush interval is an hour here, and the relay delivers the entry of every command of a series,
   * of which its first poll can have claimed the first one only.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void anAppendWakesTheOutboxRelay() throws InterruptedException {
    if (supportsMultiInstance() && !runsOnPostgresServer()) {
      return;
    }
    try (Application application =
        start(
            database(),
            Map.of(
                "streamrune.outbox.enabled", "true",
                "streamrune.outbox.flush-interval", "1h"),
            Set.of(
                ContractEventTypes.class,
                BackendOutboxStore.class,
                ContractOutboxMapper.class,
                AcceptingOutboxPublisher.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      OutboxStore outbox = application.bean(OutboxStore.class);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      for (int append = 1; append <= 3; append++) {
        String command = "relayed-" + append;
        bus.execute(new ContractCommand(command));
        await(
            () ->
                outbox.findById(ContractOutboxMapper.entryId(command)).orElseThrow().status()
                    == OutboxStatus.DELIVERED,
            "append " + append + " must wake the outbox relay");
      }
    }
  }

  /**
   * An application's own {@code AppendSignal} bean replaces the backend's: it is the signal the
   * application resolves, and the projection runner, a saga subscription built on a {@code
   * SagaRunner} bean, the SSE feed and the outbox relay wait on it. This is how an application
   * turns the wake-up off, with {@code AppendSignal.NOOP}; the bean here signals nothing either,
   * and records who waits on it, which {@code NOOP} cannot. Every interval is an hour, so each of
   * them reaches its first idle wait after its first read.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void anApplicationsAppendSignalReplacesTheBackends() throws InterruptedException {
    ApplicationAppendSignal.reset();
    Map<String, String> properties = new HashMap<>(WOKEN_ONLY);
    properties.put("streamrune.outbox.enabled", "true");
    properties.put("streamrune.outbox.flush-interval", "1h");
    try (Application application =
        start(
            database(),
            properties,
            Set.of(
                ContractEventTypes.class,
                DefaultAliasProjection.class,
                ContractCommandRegistration.class,
                UngatedSagaRunner.class,
                IdentifiedCallers.class,
                BackendOutboxStore.class,
                ContractOutboxMapper.class,
                AcceptingOutboxPublisher.class,
                ApplicationAppendSignal.class))) {
      assertStarted(application);
      AppendSignal signal = application.bean(AppendSignal.class);
      assertSame(
          ApplicationAppendSignal.Recording.class,
          signal.getClass(),
          "the application's append signal is the one resolved");

      application
          .bean(SseEventPublisher.class)
          .subscribe(contractStream("own-signal-1"), envelope -> {});
      String saga = "contract-own-signal-saga";
      try (PollingEventSubscription subscription =
          PollingEventSubscription.builder()
              .subscriptionName(SubscriptionName.of(saga))
              .eventStore(application.bean(EventStore.class))
              .offsetStore(new InMemoryOffsetStore())
              .config(SubscriptionConfig.pollingOnly(Duration.ofHours(1)))
              .sagaRunner(application.bean(SagaRunner.class))
              .build()) {
        subscription.start();
        Map<String, Predicate<String>> consumers = new LinkedHashMap<>();
        consumers.put(
            "the projection runner",
            name ->
                name.startsWith("streamrune-poll-") && name.contains(DefaultAliasProjection.NAME));
        consumers.put("the saga's subscription", ("streamrune-poll-" + saga)::equals);
        consumers.put(
            "the SSE feed", ("streamrune-poll-" + SseEventFeed.SUBSCRIPTION_NAME.value())::equals);
        consumers.put("the outbox relay", "outbox-poller"::equals);
        for (var consumer : consumers.entrySet()) {
          await(
              () -> ApplicationAppendSignal.waiters().stream().anyMatch(consumer.getValue()),
              () ->
                  consumer.getKey()
                      + " must wait on the application's append signal; its waiters: "
                      + ApplicationAppendSignal.waiters());
        }
      }
    }
  }

  /**
   * An outbox store the application builds from the backend's stores ({@code stores.outboxStore(new
   * OutboxOptions(...))}), declared with an {@code OutboxEventMapper}, is the one the event store
   * writes in the transaction of its append: an event and its outbox entry commit together, and an
   * append whose outbox write fails leaves neither the event nor any entry behind. The application
   * registers its event types, which the test reads back.
   */
  @Test
  public void userOutboxFromBackendStoresSharesTheAppendTransaction() {
    try (Application application =
        start(
            database(),
            Map.of(),
            Set.of(
                ContractEventTypes.class,
                BackendOutboxStore.class,
                ContractOutboxMapper.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      OutboxStore outbox = application.bean(OutboxStore.class);
      assertSame(
          BackendOutboxStore.from(application.bean(BackendStores.class)),
          outbox,
          "the application's outbox store is the bundle's, built for its options");
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      EventStore events = application.bean(EventStore.class);

      bus.execute(new ContractCommand("outbox-1"));
      assertEquals(1, events.load(contractStream("outbox-1")).events().size(), "the event");
      assertTrue(
          outbox.findById(ContractOutboxMapper.entryId("outbox-1")).isPresent(),
          "the outbox entry must commit with its event");

      String refused = ContractOutboxMapper.UNORDERED + "2";
      assertThrows(
          RuntimeException.class,
          () -> bus.execute(new ContractCommand(refused)),
          "an append whose outbox write fails must fail");
      assertEquals(
          List.of(),
          events.load(contractStream(refused)).events(),
          "an append whose outbox write failed must leave no event behind");
      // On PostgreSQL this check cannot fail: the strict outbox refuses the whole batch before it
      // writes any entry, so the ordered entry is never written, rolled back or not. The event
      // check above is the one that proves the rollback there; this one stays as the portable
      // contract for a backend that writes entries one by one.
      assertEquals(
          Optional.empty(),
          outbox.findById(ContractOutboxMapper.entryId(refused)),
          "an append that failed must leave no outbox entry behind");
    }
  }

  private static StreamId contractStream(String commandId) {
    return StreamId.of(
        AggregateType.of(ContractCommandRegistration.TYPE), AggregateId.of(commandId));
  }

  // ---- tracing -----------------------------------------------------------------------------

  /**
   * The configuration of a start whose background runners poll often enough for a test, and whose
   * projection runner leads without a lease: an adapter may give an application without a database
   * a {@code DataSource} that reaches none.
   */
  private static final Map<String, String> PROMPT_RUNNERS =
      Map.of(
          "streamrune.polling-interval", "50ms",
          "streamrune.polling-jitter", "10ms",
          "streamrune.outbox.flush-interval", "50ms",
          "streamrune.subscription.single-active-consumer.enabled", "false");

  /** The stream of the outbox entries the tracing rules relay. */
  private static final StreamId OUTBOX_STREAM =
      StreamId.of(AggregateType.of(ContractCommandRegistration.TYPE), AggregateId.of("outbox-1"));

  /** The span name of a projection's batch, for {@link ContractProjection}. */
  private static final String PROJECTION_SPAN =
      TraceAttributes.projectionProcessSpanName(ProjectionName.of(ContractProjection.NAME));

  /** The span name of an inline projection's batch, for {@link ContractInlineProjection}. */
  private static final String INLINE_PROJECTION_SPAN =
      TraceAttributes.projectionProcessSpanName(ProjectionName.of(ContractInlineProjection.NAME));

  /** The beans of a start that traces every area the integration wires on its own. */
  private static final Set<Class<?>> TRACED_APPLICATION =
      Set.of(
          OpenTelemetryBean.class,
          ContractCommandRegistration.class,
          ContractProjection.class,
          ContractInlineProjection.class,
          OutboxStoreBean.class,
          AcceptingOutboxPublisher.class);

  /**
   * With an {@code OpenTelemetry} bean, a command on the event store the integration builds on the
   * selected backend produces the tree of a command: {@code command/…} holds {@code lock/acquire},
   * {@code eventstore/load} and {@code eventstore/append}, the append holds {@code
   * eventstore/append/serialize}. The integration's command bus has no interceptor bean for tracing
   * in its chain and adds the interceptor itself.
   */
  @Test
  public void aCommandOnTheIntegrationsStoreIsTracedThroughTheOpenTelemetryBean() {
    OpenTelemetryBean.reset();
    try (Application application =
        start(
            database(),
            Map.of(),
            Set.of(
                OpenTelemetryBean.class,
                ContractEventTypes.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("traced-1"));

      List<SpanData> spans = OpenTelemetryBean.spans();
      SpanData command = onlySpan(spans, s -> s.getName().startsWith("command/"));
      assertTrue(
          command.getName().endsWith(ContractCommand.class.getSimpleName()), command::getName);
      for (String child :
          List.of(
              TraceAttributes.LOCK_ACQUIRE,
              TraceAttributes.EVENT_STORE_LOAD,
              TraceAttributes.EVENT_STORE_APPEND)) {
        SpanData span = onlySpan(spans, s -> s.getName().equals(child));
        assertEquals(
            command.getSpanId(), span.getParentSpanId(), child + " must be a child of the command");
      }
      SpanData append =
          onlySpan(spans, s -> s.getName().equals(TraceAttributes.EVENT_STORE_APPEND));
      SpanData serialize =
          onlySpan(spans, s -> s.getName().equals(TraceAttributes.EVENT_STORE_APPEND_SERIALIZE));
      assertEquals(append.getSpanId(), serialize.getParentSpanId());
    }
  }

  /**
   * A command the integration's bus runs through {@code executeAsync} continues the caller's trace,
   * with no bean and no setting: its {@code command/…} span is a child of the span current on the
   * submitting thread, as a synchronous command's is.
   *
   * @throws Exception if the application or the test setup fails
   */
  @Test
  public void anAsyncCommandContinuesTheCallersTrace() throws Exception {
    OpenTelemetryBean.reset();
    try (Application application =
        start(null, Map.of(), Set.of(OpenTelemetryBean.class, ContractCommandRegistration.class))) {
      assertStarted(application);
      io.opentelemetry.api.trace.Span caller =
          OpenTelemetryBean.view().getTracer("caller").spanBuilder("caller").startSpan();
      try (var _ = caller.makeCurrent()) {
        application
            .bean(VirtualThreadCommandBus.class)
            .executeAsync(new ContractCommand("async-1"))
            .get(30, java.util.concurrent.TimeUnit.SECONDS);
      } finally {
        caller.end();
      }

      List<SpanData> spans = OpenTelemetryBean.spans();
      SpanData callerSpan = onlySpan(spans, s -> s.getName().equals("caller"));
      SpanData command = onlySpan(spans, s -> s.getName().startsWith("command/"));
      assertEquals(callerSpan.getTraceId(), command.getTraceId(), "the caller's trace");
      assertEquals(callerSpan.getSpanId(), command.getParentSpanId(), "a child of the caller");
    }
  }

  /**
   * {@code streamrune.tracing.event-store.enabled=false} removes every {@code eventstore/…} span of
   * the event store the integration builds on the selected backend, and the command and its lock
   * are still traced.
   */
  @Test
  public void theEventStoreSwitchRemovesTheStoresSpansOnly() {
    OpenTelemetryBean.reset();
    try (Application application =
        start(
            database(),
            Map.of("streamrune.tracing.event-store.enabled", "false"),
            Set.of(
                OpenTelemetryBean.class,
                ContractEventTypes.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("untraced-1"));

      List<String> names = spanNames();
      assertTrue(names.stream().anyMatch(n -> n.startsWith("command/")), names::toString);
      assertTrue(names.contains(TraceAttributes.LOCK_ACQUIRE), names::toString);
      assertTrue(names.stream().noneMatch(n -> n.startsWith("eventstore/")), names::toString);
    }
  }

  /**
   * Each area the integration wires has its switch: with every area on, a command, its lock, the
   * projection runner, the inline projection and the outbox relay are traced; {@code
   * streamrune.tracing.<area>.enabled= false} removes exactly that area's spans. The application's
   * {@code StreamRuneTracing} bean, which the application hands to the components it builds itself,
   * answers every area's switch, the subscription and saga areas included.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void eachAreaSwitchRemovesExactlyThatArea() throws InterruptedException {
    Map<TracingArea, Predicate<String>> areaSpans = new LinkedHashMap<>();
    areaSpans.put(TracingArea.COMMAND, n -> n.startsWith("command/"));
    areaSpans.put(TracingArea.LOCK, TraceAttributes.LOCK_ACQUIRE::equals);
    areaSpans.put(
        TracingArea.PROJECTION, n -> n.equals(PROJECTION_SPAN) || n.equals(INLINE_PROJECTION_SPAN));
    areaSpans.put(TracingArea.OUTBOX, TraceAttributes.OUTBOX_RELAY::equals);

    List<TracingArea> runs = new ArrayList<>();
    runs.add(null);
    runs.addAll(List.of(TracingArea.values()));
    for (TracingArea off : runs) {
      OpenTelemetryBean.reset();
      Map<String, String> properties = new LinkedHashMap<>(PROMPT_RUNNERS);
      properties.put("streamrune.outbox.enabled", "true");
      if (off != null) {
        properties.put(areaKey(off), "false");
      }
      try (Application application = start(null, properties, TRACED_APPLICATION)) {
        assertStarted(application);
        StreamRuneTracing tracing = application.bean(StreamRuneTracing.class);
        for (TracingArea area : TracingArea.values()) {
          assertEquals(
              area != off, tracing.enabled(area), () -> area + " with " + areaKey(off) + " off");
        }
        application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("areas-1"));
        OutboxStore outbox = application.bean(OutboxStore.class);
        outbox.save(
            OutboxEntry.pending(
                OutboxEntryId.of("areas-entry"), "{}", "ContractPayload", OUTBOX_STREAM));
        OffsetStore offsets = application.bean(OffsetStore.class);
        await(
            () ->
                outbox.findById(OutboxEntryId.of("areas-entry")).orElseThrow().status()
                        == OutboxStatus.DELIVERED
                    && offsets.getLastOffset(ProjectionName.of(ContractProjection.NAME)).value()
                        > 0,
            "the outbox relay must deliver the entry and the projection runner process the event");

        for (Map.Entry<TracingArea, Predicate<String>> area : areaSpans.entrySet()) {
          if (area.getKey() != off) {
            await(
                () -> spanNames().stream().anyMatch(area.getValue()),
                () ->
                    area.getKey()
                        + " must be traced with "
                        + areaKey(off)
                        + " off: "
                        + spanNames());
          }
        }
        if (off != TracingArea.PROJECTION) {
          for (String projectionSpan : List.of(INLINE_PROJECTION_SPAN, PROJECTION_SPAN)) {
            await(
                () -> spanNames().contains(projectionSpan),
                () -> projectionSpan + " with " + areaKey(off) + " off: " + spanNames());
          }
        }
        if (off != null && areaSpans.containsKey(off)) {
          // The spans of the work just awaited end right after it: give them the time to.
          Thread.sleep(200);
          List<String> names = spanNames();
          assertTrue(
              names.stream().noneMatch(areaSpans.get(off)),
              () -> areaKey(off) + "=false must remove its spans: " + names);
        }
      }
    }
  }

  /**
   * {@code streamrune.tracing.enabled=false}: StreamRune starts no span at all, though the
   * application has an {@code OpenTelemetry} bean, and its tracing bean is {@code
   * StreamRuneTracing.NOOP}.
   *
   * @throws InterruptedException if the test thread is interrupted while it waits
   */
  @Test
  public void theMasterSwitchOffStartsNoSpan() throws InterruptedException {
    OpenTelemetryBean.reset();
    Map<String, String> properties = new LinkedHashMap<>(PROMPT_RUNNERS);
    properties.put("streamrune.outbox.enabled", "true");
    properties.put("streamrune.tracing.enabled", "false");
    try (Application application = start(null, properties, TRACED_APPLICATION)) {
      assertStarted(application);
      assertSame(StreamRuneTracing.NOOP, application.bean(StreamRuneTracing.class));
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("off-1"));
      OutboxStore outbox = application.bean(OutboxStore.class);
      outbox.save(
          OutboxEntry.pending(
              OutboxEntryId.of("off-entry"), "{}", "ContractPayload", OUTBOX_STREAM));
      await(
          () ->
              outbox.findById(OutboxEntryId.of("off-entry")).orElseThrow().status()
                  == OutboxStatus.DELIVERED,
          "the outbox relay must deliver the entry");
      assertEquals(List.of(), spanNames());
    }
  }

  /**
   * An OpenTelemetry SDK that is present but switched off by the SDK's own setting ({@code
   * otel.sdk.disabled=true}) is no OpenTelemetry to StreamRune: the tracing bean is {@code
   * StreamRuneTracing.NOOP}, so no span starts and the command bus, which then holds no
   * command-span interceptor, writes no span context into an event.
   */
  @Test
  public void anOpenTelemetrySwitchedOffBySdkSettingsStartsNoSpan() {
    for (Map.Entry<String, String> off :
        List.of(Map.entry("otel.sdk.disabled", "true"), Map.entry("otel.sdk.disabled", "TRUE"))) {
      OpenTelemetryBean.reset();
      try (Application application =
          start(
              null,
              Map.ofEntries(off),
              Set.of(OpenTelemetryBean.class, ContractCommandRegistration.class))) {
        assertStarted(application);
        assertSame(
            StreamRuneTracing.NOOP, application.bean(StreamRuneTracing.class), off::toString);
        VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
        assertTrue(
            bus.interceptors().stream().noneMatch(TracingCommandInterceptor.class::isInstance),
            off::toString);
        bus.execute(new ContractCommand("switched-off-1"));
        assertEquals(List.of(), spanNames(), off::toString);
      }
    }
  }

  /**
   * The application's own {@code StreamRuneTracing} bean wins over the one the integration would
   * build from the {@code OpenTelemetry} bean: the integration's components trace through it.
   */
  @Test
  public void theApplicationsTracingBeanWins() {
    OpenTelemetryBean.reset();
    ApplicationTracing.reset();
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                OpenTelemetryBean.class,
                ApplicationTracing.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("own-1"));

      List<String> names = ApplicationTracing.spanNames();
      assertTrue(names.stream().anyMatch(n -> n.startsWith("command/")), names::toString);
      assertTrue(names.contains(TraceAttributes.LOCK_ACQUIRE), names::toString);
      assertEquals(List.of(), spanNames());
    }
  }

  /**
   * A tracing that throws fails nothing and is counted: the application's own {@code
   * StreamRuneTracing} bean, whose every {@code start} throws, costs the spans and no command, and
   * each failure is counted in the application's metrics as {@code streamrune.tracing.failures}, by
   * the operation that threw. One whose {@code enabled} throws as well fails no startup: the
   * integration asks it through the guard, as every component does.
   */
  @Test
  public void aTracingThatThrowsFailsNothingAndIsCounted() {
    ContractBeans.ThrowingApplicationTracing.reset();
    ContractBeans.ApplicationMetrics.reset();
    Set<Class<?>> beans =
        Set.of(
            ContractBeans.ThrowingApplicationTracing.class,
            ContractBeans.ApplicationMetrics.class,
            ContractCommandRegistration.class);
    try (Application application = start(null, Map.of(), beans)) {
      assertStarted(application);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      assertEquals(1, bus.execute(new ContractCommand("throwing-1")).events().size());
      assertEquals(1, bus.execute(new ContractCommand("throwing-1")).events().size());

      int thrown = ContractBeans.ThrowingApplicationTracing.thrown();
      assertTrue(thrown >= 2, () -> "the tracing must have thrown for each command: " + thrown);
      assertEquals(
          thrown,
          ContractBeans.ApplicationMetrics.recorded()
              .total(
                  org.streamrune.core.metrics.MetricNames.TRACING_FAILURES,
                  org.streamrune.core.metrics.MetricNames.TAG_OPERATION,
                  "start"),
          "every failure of the tracing is counted once, in the application's metrics");
    }

    ContractBeans.ThrowingApplicationTracing.reset();
    ContractBeans.ApplicationMetrics.reset();
    ContractBeans.ThrowingApplicationTracing.enabledThrows(true);
    try (Application application = start(null, Map.of(), beans)) {
      assertStarted(application);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      assertEquals(1, bus.execute(new ContractCommand("throwing-2")).events().size());
      int enabledThrown = ContractBeans.ThrowingApplicationTracing.thrown();
      assertTrue(enabledThrown > 0, "enabled() must have thrown while the application started");
      assertEquals(
          enabledThrown,
          ContractBeans.ApplicationMetrics.recorded()
              .total(
                  org.streamrune.core.metrics.MetricNames.TRACING_FAILURES,
                  org.streamrune.core.metrics.MetricNames.TAG_OPERATION,
                  "enabled"),
          "every enabled() that throws is counted, whichever component asked");
    } finally {
      ContractBeans.ThrowingApplicationTracing.reset();
    }
  }

  /**
   * A {@code TracingCommandInterceptor} the application declares is the one the command bus runs:
   * one command is one {@code command/…} span, never two.
   */
  @Test
  public void theApplicationsCommandInterceptorIsNotDoubled() {
    OpenTelemetryBean.reset();
    try (Application application =
        start(
            null,
            Map.of(),
            Set.of(
                OpenTelemetryBean.class,
                ApplicationCommandInterceptor.class,
                ContractCommandRegistration.class))) {
      assertStarted(application);
      VirtualThreadCommandBus bus = application.bean(VirtualThreadCommandBus.class);
      List<CommandInterceptor> tracingInterceptors =
          bus.interceptors().stream().filter(TracingCommandInterceptor.class::isInstance).toList();
      assertEquals(
          List.of(application.bean(TracingCommandInterceptor.class)),
          tracingInterceptors,
          "the bus runs the application's interceptor, and no other");
      bus.execute(new ContractCommand("once-1"));

      List<String> names = spanNames();
      assertEquals(
          1, names.stream().filter(n -> n.startsWith("command/")).count(), names::toString);
    }
  }

  /**
   * An {@code AggregateLocker} the application declares in the place of the integration's default,
   * a framework locker built without a tracing, is traced by the integration's command bus on its
   * own locks: one command is one {@code lock/acquire} span, and {@code
   * streamrune.tracing.lock.enabled=false} leaves none.
   */
  @Test
  public void anApplicationsLockerIsTracedOnItsOwnLocks() {
    for (boolean lockArea : List.of(true, false)) {
      OpenTelemetryBean.reset();
      Map<String, String> properties =
          lockArea ? Map.of() : Map.of("streamrune.tracing.lock.enabled", "false");
      try (Application application =
          start(
              null,
              properties,
              Set.of(
                  OpenTelemetryBean.class,
                  ApplicationLocker.class,
                  ContractCommandRegistration.class))) {
        assertStarted(application);
        application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("locked-1"));

        List<String> names = spanNames();
        assertEquals(
            lockArea ? 1 : 0,
            names.stream().filter(TraceAttributes.LOCK_ACQUIRE::equals).count(),
            () -> "lock area " + (lockArea ? "on" : "off") + ": " + names);
      }
    }
  }

  /**
   * Without an {@code OpenTelemetry} bean the integration takes the global OpenTelemetry, which the
   * OpenTelemetry Java agent or an SDK registered globally sets: a command is traced through it.
   */
  @Test
  public void withoutABeanTheGlobalOpenTelemetryTraces() {
    OpenTelemetryBean.reset();
    GlobalOpenTelemetry.resetForTest();
    GlobalOpenTelemetry.set(OpenTelemetryBean.view());
    try (Application application =
        start(null, Map.of(), Set.of(ContractCommandRegistration.class))) {
      assertStarted(application);
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("global-1"));

      List<String> names = spanNames();
      assertTrue(names.stream().anyMatch(n -> n.startsWith("command/")), names::toString);
      assertTrue(names.contains(TraceAttributes.LOCK_ACQUIRE), names::toString);
    } finally {
      GlobalOpenTelemetry.resetForTest();
    }
  }

  /**
   * Without an {@code OpenTelemetry} bean and with no global OpenTelemetry registered, the
   * integration's tracing is {@code StreamRuneTracing.NOOP}: nothing is traced, at no cost, and a
   * command runs.
   */
  @Test
  public void withoutOpenTelemetryTheTracingIsNoop() {
    OpenTelemetryBean.reset();
    GlobalOpenTelemetry.resetForTest();
    try (Application application =
        start(null, Map.of(), Set.of(ContractCommandRegistration.class))) {
      assertStarted(application);
      assertSame(StreamRuneTracing.NOOP, application.bean(StreamRuneTracing.class));
      application.bean(VirtualThreadCommandBus.class).execute(new ContractCommand("noop-1"));
      assertEquals(List.of(), spanNames());
    } finally {
      GlobalOpenTelemetry.resetForTest();
    }
  }

  /** The key of an area's switch, {@code streamrune.tracing.<area>.enabled}. */
  static String areaKey(TracingArea area) {
    if (area == null) {
      return "no area";
    }
    return "streamrune.tracing."
        + area.name().toLowerCase(Locale.ROOT).replace('_', '-')
        + ".enabled";
  }

  private static List<String> spanNames() {
    return OpenTelemetryBean.spans().stream().map(SpanData::getName).toList();
  }

  private static SpanData onlySpan(List<SpanData> spans, Predicate<SpanData> which) {
    List<SpanData> matching = spans.stream().filter(which).toList();
    assertEquals(
        1,
        matching.size(),
        () ->
            "exactly one span must match; spans: "
                + spans.stream().map(SpanData::getName).toList());
    return matching.getFirst();
  }

  // ---- assertions --------------------------------------------------------------------------

  static void assertStarted(Application application) {
    assertTrue(
        application.started(),
        () ->
            "the application must start; its start failed with:\n"
                + application.startupFailureMessage());
  }

  static void assertRefused(Application application, String... fragments) {
    assertFalse(application.started(), "the integration must refuse the start");
    String message = application.startupFailureMessage();
    assertNotNull(message, "a refused start must say why");
    for (String fragment : fragments) {
      assertTrue(
          message.contains(fragment),
          () -> "the refusal must say \"" + fragment + "\"; it says:\n" + message);
    }
  }

  /** Polls {@code condition} until it holds or {@link #patience()} has passed. */
  private void await(java.util.function.BooleanSupplier condition, String what)
      throws InterruptedException {
    await(condition, () -> what);
  }

  /** Polls {@code condition} until it holds or {@link #patience()} has passed. */
  private void await(
      java.util.function.BooleanSupplier condition, java.util.function.Supplier<String> what)
      throws InterruptedException {
    long deadline = System.nanoTime() + patience().toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        fail(what.get() + " (waited " + patience() + ")");
      }
      Thread.sleep(20);
    }
  }

  /**
   * The health check once its flattened details satisfy {@code ready}, or its last answer when
   * {@link #patience()} passes first.
   */
  private Map<String, Object> awaitHealth(
      Application application, Predicate<Map<String, Object>> ready) {
    long deadline = System.nanoTime() + patience().toNanos();
    Map<String, Object> health = application.health();
    while (!ready.test(details(health)) && System.nanoTime() < deadline) {
      try {
        Thread.sleep(50);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        break;
      }
      health = application.health();
    }
    return health;
  }

  /**
   * The details of a health check, nested maps flattened into dotted keys: Spring and Micronaut
   * nest a subscription's entries under {@code subscription.<name>}, Quarkus writes {@code
   * subscription.<name>.role} as one key, and both read as the latter.
   */
  static Map<String, Object> details(Map<String, Object> health) {
    Map<String, Object> flat = new LinkedHashMap<>();
    if (health.get("details") instanceof Map<?, ?> details) {
      flatten("", details, flat);
    }
    return flat;
  }

  private static void flatten(String prefix, Map<?, ?> map, Map<String, Object> into) {
    map.forEach(
        (key, value) -> {
          String name = prefix + key;
          if (value instanceof Map<?, ?> nested) {
            flatten(name + ".", nested, into);
          } else {
            into.put(name, value);
          }
        });
  }

  // ---- what the guides state ---------------------------------------------------------------

  /** The {@code Check name} column of the production guide's table of health checks. */
  static List<String> documentedCheckNames() {
    List<String> names = new ArrayList<>();
    int column = -1;
    for (String line : guide("docs/guide/production.md").split("\n", -1)) {
      List<String> cells = cells(line);
      if (cells.contains("Check name")) {
        column = cells.indexOf("Check name");
      } else if (column >= 0 && cells.size() > column) {
        String cell = cells.get(column);
        if (!cell.startsWith("-")) {
          names.add(cell.replace("`", ""));
        }
      } else {
        column = -1;
      }
    }
    return names;
  }

  /**
   * The {@code WARN} the production guide quotes for a saga runner without a lease, its saga type
   * written as {@code X}.
   */
  static String documentedUngatedSagaWarning() {
    Matcher quoted =
        Pattern.compile("\"(Saga type X is delivered on every replica)\"")
            .matcher(guide("docs/guide/production.md"));
    assertTrue(quoted.find(), "the production guide must quote the WARN of an ungated saga runner");
    return quoted.group(1);
  }

  /** Every key the configuration reference states a default for, with that default. */
  static Map<String, String> configurationReference() {
    Map<String, String> stated = new TreeMap<>();
    boolean inTable = false;
    for (String line : guide("docs/guide/configuration.md").split("\n", -1)) {
      List<String> cells = cells(line);
      if (cells.size() >= 2
          && "Property".equals(cells.getFirst())
          && "Default".equals(cells.get(1))) {
        inTable = true;
      } else if (inTable && cells.size() >= 2) {
        String key = cells.getFirst().replace("`", "");
        if (key.startsWith("streamrune.")) {
          stated.put(key, cells.get(1).replace("`", ""));
        }
      } else {
        inTable = false;
      }
    }
    assertTrue(
        stated.size() > 50, () -> "the configuration reference's tables must be found: " + stated);
    return stated;
  }

  private static List<String> cells(String line) {
    String row = line.strip();
    if (!row.startsWith("|")) {
      return List.of();
    }
    List<String> cells = new ArrayList<>();
    for (String cell : row.substring(1).split("\\|", -1)) {
      cells.add(cell.strip());
    }
    if (!cells.isEmpty() && cells.getLast().isEmpty()) {
      cells.removeLast();
    }
    return cells;
  }

  private static String guide(String file) {
    Path path = ConfigurationDocs.repositoryRoot().resolve(file);
    try {
      return Files.readString(path);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
