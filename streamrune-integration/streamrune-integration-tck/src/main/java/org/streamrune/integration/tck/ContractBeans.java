package org.streamrune.integration.tck;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.AggregateState;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Cacheable;
import org.streamrune.core.Command;
import org.streamrune.core.CommandAuthorizationPolicy;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.Query;
import org.streamrune.core.QueryAuthorizer;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditStore;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.OutboxOptions;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.SpanAttributes;
import org.streamrune.core.tracing.SpanBaggage;
import org.streamrune.core.tracing.SpanKind;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceScope;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.UserId;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.integration.SseAuthorizer;
import org.streamrune.runtime.CacheAwareProjection;
import org.streamrune.runtime.CacheInvalidator;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.InlineProjectionInterceptor;
import org.streamrune.runtime.LocalStripedLocker;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.OpenTelemetryTracing;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaStepLock;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.ScheduledProjectionRunner;
import org.streamrune.runtime.TracingCommandInterceptor;
import org.streamrune.runtime.TracingSettings;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryOutboxStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * The beans {@link IntegrationWiringContract} adds to an application: what an application declares
 * besides the beans the integration configures. Each is a class with a public no-argument
 * constructor. A class that implements {@link Supplier} stands for the bean its {@link
 * Supplier#get()} returns, whose bean type is the type it supplies; any other class stands for an
 * instance of itself. {@link #beanType(Class)} and {@link #create(Class)} read a class that way, so
 * an adapter declares the bean the way an application of its framework declares one.
 *
 * <p>A class whose public constructors all take arguments ({@link #injected(Class)}) stands for a
 * bean the application's container builds, injecting the application's beans into its constructor:
 * an adapter declares it as its framework declares a constructor-injected bean, not through {@link
 * #create(Class)}.
 */
public final class ContractBeans {

  private ContractBeans() {}

  /**
   * The bean type a bean class stands for.
   *
   * @param beanClass a class of the contract's beans
   * @return the type argument of its {@link Supplier} interface, or the class itself
   * @throws IllegalArgumentException for a supplier whose supplied type is not declared
   */
  public static Type beanType(Class<?> beanClass) {
    if (!Supplier.class.isAssignableFrom(beanClass)) {
      return beanClass;
    }
    for (Type implemented : beanClass.getGenericInterfaces()) {
      if (implemented instanceof ParameterizedType supplier
          && supplier.getRawType() == Supplier.class) {
        return supplier.getActualTypeArguments()[0];
      }
    }
    throw new IllegalArgumentException(
        beanClass.getName() + " must implement Supplier<T> with the bean type as T");
  }

  /**
   * The raw class of {@link #beanType(Class)}.
   *
   * @param beanClass a class of the contract's beans
   * @return the class of the bean type, without its type arguments
   */
  public static Class<?> beanClassOf(Class<?> beanClass) {
    Type type = beanType(beanClass);
    return type instanceof ParameterizedType parameterized
        ? (Class<?>) parameterized.getRawType()
        : (Class<?>) type;
  }

  /**
   * Whether a bean class stands for a bean the application's container builds with the
   * application's beans injected into its constructor: a class that is not a {@link Supplier} and
   * has public constructors, none of them without arguments.
   *
   * @param beanClass a class of the contract's beans
   * @return {@code true} when an adapter declares it as a constructor-injected bean
   */
  public static boolean injected(Class<?> beanClass) {
    if (Supplier.class.isAssignableFrom(beanClass)) {
      return false;
    }
    var constructors = beanClass.getConstructors();
    for (var constructor : constructors) {
      if (constructor.getParameterCount() == 0) {
        return false;
      }
    }
    return constructors.length > 0;
  }

  /**
   * Marks a bean class whose bean the container prefers to the other beans of its type: a
   * {@code @Primary} bean on Spring and Micronaut, a selected alternative on Quarkus.
   */
  public interface Preferred {}

  /**
   * Whether an adapter declares the bean of {@code beanClass} as the preferred one of its type.
   *
   * @param beanClass a class of the contract's beans
   * @return whether it is {@link Preferred}
   */
  public static boolean preferred(Class<?> beanClass) {
    return Preferred.class.isAssignableFrom(beanClass);
  }

  /**
   * Creates the bean a bean class stands for.
   *
   * @param beanClass a class of the contract's beans
   * @return a new instance of the class, or what a new instance of a supplier supplies
   * @throws IllegalArgumentException when the class has no public no-argument constructor
   */
  public static Object create(Class<?> beanClass) {
    Object instance;
    try {
      instance = beanClass.getConstructor().newInstance();
    } catch (NoSuchMethodException | InstantiationException | IllegalAccessException e) {
      throw new IllegalArgumentException(
          beanClass.getName() + " needs a public no-argument constructor", e);
    } catch (InvocationTargetException e) {
      throw new IllegalStateException(beanClass.getName() + " failed to construct", e.getCause());
    }
    return instance instanceof Supplier<?> supplier ? supplier.get() : instance;
  }

  /**
   * A real {@link SubscriptionLeadership}, not {@link SubscriptionLeadership#NOOP}: it grants no
   * lease to anyone. One of the two leaderships of {@code twoLeadershipBeansRefuseStart}, and the
   * leadership under which {@code sagaRunnerWithoutLeadershipLogsTheDocumentedWarn} reports an
   * ungated saga runner.
   */
  public static final class FirstLeadership implements SubscriptionLeadership {
    /** Creates the test fixture. */
    public FirstLeadership() {}

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      return Optional.empty();
    }

    @Override
    public boolean heldByAnother(SubscriptionName consumerName) {
      return false;
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return Optional.empty();
    }

    @Override
    public void resign(SubscriptionName consumerName) {}

    @Override
    public void close() {}
  }

  /** A second leadership, of another class than {@link FirstLeadership}, that grants no lease. */
  public static final class SecondLeadership implements SubscriptionLeadership {
    /** Creates the test fixture. */
    public SecondLeadership() {}

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      return Optional.empty();
    }

    @Override
    public boolean heldByAnother(SubscriptionName consumerName) {
      return false;
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return Optional.empty();
    }

    @Override
    public void resign(SubscriptionName consumerName) {}

    @Override
    public void close() {}
  }

  /**
   * The leadership of a process beside a live replica of another release: it grants this process no
   * lease, and answers that another holder holds the lease of {@link #SAGA_NOBODY_DRIVES} live.
   */
  public static final class LeadershipOfAnotherRelease implements SubscriptionLeadership {
    /** Creates the test fixture. */
    public LeadershipOfAnotherRelease() {}

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      return Optional.empty();
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return Optional.empty();
    }

    @Override
    public boolean heldByAnother(SubscriptionName consumerName) {
      return consumerName.value().equals("saga:" + SAGA_NOBODY_DRIVES.value());
    }

    @Override
    public void resign(SubscriptionName consumerName) {}

    @Override
    public void close() {}
  }

  /**
   * An {@link SseAuthorizer} that admits every caller the request edge identified and refuses an
   * anonymous one: whether a request reaches its stream depends on its identity alone.
   */
  public static final class IdentifiedCallers implements SseAuthorizer {
    /** Creates the test fixture. */
    public IdentifiedCallers() {}

    @Override
    public boolean isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId) {
      return caller.userId() != null;
    }
  }

  /**
   * A route of the application: a {@code POST} to {@value #PATH}{@code /<id>} executes {@link
   * ContractCommand} with that id through the integration's command bus and answers {@code 200},
   * binding no request context itself. The class marks the route in a start's beans: an adapter
   * declares in its place the route its framework serves — a Spring controller, a Quarkus resource,
   * a Micronaut controller — the way an application declares one.
   */
  public static final class DispatchingRoute {

    /** The path of the route; the id of the command follows it. */
    public static final String PATH = "/contract/commands";

    /** Creates the test fixture. */
    public DispatchingRoute() {}
  }

  /**
   * A {@code CommandAuthorizationPolicy} that refuses every command, with a message that holds
   * {@value #MARKER}: a response that carries the word gives the message away.
   */
  public static final class DenyingPolicy implements CommandAuthorizationPolicy {

    /** A word of the message that no answer of an application carries. */
    public static final String MARKER = "vault-keeper";

    /** Creates the test fixture. */
    public DenyingPolicy() {}

    @Override
    public void authorize(UserId userId, Command command) {
      throw new AuthorizationException("Required role: " + MARKER);
    }
  }

  /**
   * A handler of the application for {@code AuthorizationException}, answering {@value #STATUS}.
   * The class marks the handler in a start's beans: an adapter declares in its place the handler an
   * application of its framework writes — a {@code @RestControllerAdvice}, an {@code
   * ExceptionMapper}, an {@code ExceptionHandler}.
   */
  public static final class ApplicationAuthorizationHandler {

    /** The status the handler answers. */
    public static final int STATUS = 418;

    /** Creates the test fixture. */
    public ApplicationAuthorizationHandler() {}
  }

  /**
   * A handler of the application for {@code DomainException}, the supertype of {@code
   * AuthorizationException}, answering {@value #STATUS}: a marker, as {@link
   * ApplicationAuthorizationHandler} is.
   */
  public static final class ApplicationDomainExceptionHandler {

    /** The status the handler answers. */
    public static final int STATUS = 422;

    /** Creates the test fixture. */
    public ApplicationDomainExceptionHandler() {}
  }

  /**
   * The command {@link DispatchingRoute} executes, on the aggregate its id names.
   *
   * @param id the aggregate id
   */
  public record ContractCommand(String id) implements Command {}

  /**
   * The event {@link ContractCommand} stores.
   *
   * @param id the id of the command
   */
  public record ContractCommandExecuted(String id) implements DomainEvent {}

  /** The state of a contract command's aggregate, which keeps nothing. */
  public record ContractCommandState() implements AggregateState {}

  /**
   * The application's registration of {@link ContractCommand}, under the aggregate type {@value
   * #TYPE}: each command stores one {@link ContractCommandExecuted}.
   */
  public static final class ContractCommandRegistration
      implements Supplier<
          DeciderRegistration<ContractCommand, ContractCommandState, ContractCommandExecuted>> {

    /** The aggregate type of the contract command. */
    public static final String TYPE = "contract_command";

    /** Creates the test fixture. */
    public ContractCommandRegistration() {}

    @Override
    public DeciderRegistration<ContractCommand, ContractCommandState, ContractCommandExecuted>
        get() {
      return new DeciderRegistration<>(
          AggregateType.of(TYPE),
          ContractCommand.class,
          command -> AggregateId.of(command.id()),
          new ContractCommandDecider());
    }
  }

  /** Stores one event per command and keeps no state. */
  static final class ContractCommandDecider
      implements Decider<ContractCommand, ContractCommandState, ContractCommandExecuted> {
    @Override
    public ContractCommandState initialState() {
      return new ContractCommandState();
    }

    @Override
    public List<ContractCommandExecuted> decide(
        ContractCommand command, ContractCommandState state) {
      return List.of(new ContractCommandExecuted(command.id()));
    }

    @Override
    public ContractCommandState evolve(ContractCommandState state, ContractCommandExecuted event) {
      return state;
    }
  }

  /**
   * A command that declares a Jakarta constraint on its record component, and carries nothing a
   * framework reads besides: no Micronaut introspection, so only a validator that reads the record
   * by reflection checks it.
   *
   * @param id the aggregate id, at most {@value #MAX_ID_LENGTH} characters
   */
  public record ConstrainedCommand(
      @jakarta.validation.constraints.Size(max = MAX_ID_LENGTH) String id) implements Command {

    /** The longest id the constraint accepts. */
    public static final int MAX_ID_LENGTH = 8;
  }

  /**
   * The application's registration of {@link ConstrainedCommand}, under the aggregate type {@value
   * #TYPE}: each command stores one {@link ContractCommandExecuted}, so the event types of {@link
   * ContractCommandRegistration} name its events too.
   */
  public static final class ConstrainedCommandRegistration
      implements Supplier<
          DeciderRegistration<ConstrainedCommand, ContractCommandState, ContractCommandExecuted>> {

    /** The aggregate type of the constrained command. */
    public static final String TYPE = "constrained_command";

    /** Creates the test fixture. */
    public ConstrainedCommandRegistration() {}

    @Override
    public DeciderRegistration<ConstrainedCommand, ContractCommandState, ContractCommandExecuted>
        get() {
      return new DeciderRegistration<>(
          AggregateType.of(TYPE),
          ConstrainedCommand.class,
          command -> AggregateId.of(command.id()),
          new ConstrainedCommandDecider());
    }
  }

  /** Stores one event per constrained command and keeps no state. */
  static final class ConstrainedCommandDecider
      implements Decider<ConstrainedCommand, ContractCommandState, ContractCommandExecuted> {
    @Override
    public ContractCommandState initialState() {
      return new ContractCommandState();
    }

    @Override
    public List<ContractCommandExecuted> decide(
        ConstrainedCommand command, ContractCommandState state) {
      return List.of(new ContractCommandExecuted(command.id()));
    }

    @Override
    public ContractCommandState evolve(ContractCommandState state, ContractCommandExecuted event) {
      return state;
    }
  }

  /**
   * The application's event types: {@link ContractCommandExecuted}, the event of {@link
   * ContractCommandRegistration}, and {@link ContractCommandState}. The command bus names the
   * contract command's event through it, and the event store the integration builds reads it back
   * with it. An application that registers {@link ContractCommandRegistration} declares it.
   */
  public static final class ContractEventTypes implements Supplier<EventTypeRegistry> {
    /** Creates the test fixture. */
    public ContractEventTypes() {}

    @Override
    public EventTypeRegistry get() {
      return SimpleEventTypeRegistry.builder()
          .registerEvent(ContractCommandExecuted.class)
          .registerState("ContractCommandState", ContractCommandState.class)
          .build();
    }
  }

  /** An upcaster for an event type {@link ContractEventTypes} does not register. */
  public static final class UpcasterOfAnUnknownType implements Supplier<EventUpcaster> {

    /** The event type. */
    public static final String TYPE = "ContractComandExecuted";

    /** Creates the test fixture. */
    public UpcasterOfAnUnknownType() {}

    @Override
    public EventUpcaster get() {
      return new IdentityUpcaster(new EventType(TYPE), 2);
    }
  }

  /** An upcaster for the contract command's event that counts its schema versions from 0. */
  public static final class UpcasterBelowVersionOne implements Supplier<EventUpcaster> {
    /** Creates the test fixture. */
    public UpcasterBelowVersionOne() {}

    @Override
    public EventUpcaster get() {
      return new IdentityUpcaster(
          new ContractEventTypes().get().eventTypeOf(ContractCommandExecuted.class), 0);
    }
  }

  private record IdentityUpcaster(EventType eventType, int currentVersion)
      implements EventUpcaster {
    @Override
    public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
      return eventData;
    }
  }

  /**
   * An application's event types in a registry that only resolves names: it resolves the contract
   * command's event and state and enumerates them, and leaves {@link EventTypeRegistry#eventTypeOf}
   * to its default, so it cannot name the event the contract command's decider returns. List it
   * with {@link NoEventTypeRegistry}, so that it is the only registry the application declares.
   */
  public static final class NameResolvingEventTypes implements Supplier<EventTypeRegistry> {
    /** Creates the test fixture. */
    public NameResolvingEventTypes() {}

    @Override
    public EventTypeRegistry get() {
      return new NameResolvingRegistry();
    }
  }

  /** The registry {@link NameResolvingEventTypes} supplies. */
  static final class NameResolvingRegistry implements EventTypeRegistry {
    private final EventTypeRegistry names = new ContractEventTypes().get();

    @Override
    public Class<?> resolveEventType(EventType eventType) {
      return names.resolveEventType(eventType);
    }

    @Override
    public Class<?> resolveStateType(String stateType) {
      return names.resolveStateType(stateType);
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return names.registeredTypes();
    }
  }

  /**
   * The application's command names: {@link ContractCommand} is stored under {@value #NAME} in
   * place of its simple class name. Every instance supplies the same {@code CommandNames}, so a
   * command bus the application builds itself ({@link ApplicationCommandBusWithTheNames}) is built
   * with the bean.
   */
  public static final class ContractCommandNames implements Supplier<CommandNames> {

    /** The name {@link ContractCommand} is stored under. */
    public static final String NAME = "contract.Command";

    /** Creates the test fixture. */
    public ContractCommandNames() {}

    private static final CommandNames NAMES =
        CommandNames.builder().name(NAME, ContractCommand.class).build();

    @Override
    public CommandNames get() {
      return NAMES;
    }
  }

  /**
   * A second {@code CommandNames} of the application, beside {@link ContractCommandNames}: it keeps
   * {@value #ALIAS} as a former name of {@link ContractCommand}.
   */
  public static final class OtherContractCommandNames implements Supplier<CommandNames> {

    /** The former name of {@link ContractCommand}. */
    public static final String ALIAS = "ContractCommandV1";

    /** Creates the test fixture. */
    public OtherContractCommandNames() {}

    @Override
    public CommandNames get() {
      return CommandNames.builder().alias(ALIAS, ContractCommand.class).build();
    }
  }

  /**
   * The application's explicit command registry: it names {@link ContractCommand} {@value #NAME}.
   * Every instance supplies the same registry.
   */
  public static final class ContractCommandTypes implements Supplier<CommandTypeRegistry> {

    /** The name {@link ContractCommand} is stored under. */
    public static final String NAME = "contract.ExplicitCommand";

    /** Creates the test fixture. */
    public ContractCommandTypes() {}

    private static final CommandTypeRegistry TYPES =
        SimpleCommandTypeRegistry.builder().registerCommand(NAME, ContractCommand.class).build();

    @Override
    public CommandTypeRegistry get() {
      return TYPES;
    }
  }

  /**
   * A {@link VirtualThreadCommandBus} the application builds itself, over the test kit's in-memory
   * event store, with {@link ContractCommandRegistration} and no command names: it replaces the
   * integration's bus, and names {@link ContractCommand} by the default rule.
   */
  public static final class ApplicationCommandBus implements Supplier<VirtualThreadCommandBus> {
    /** Creates the test fixture. */
    public ApplicationCommandBus() {}

    @Override
    public VirtualThreadCommandBus get() {
      return applicationCommandBus(null);
    }
  }

  /**
   * A {@link VirtualThreadCommandBus} the application builds itself, as {@link
   * ApplicationCommandBus}, with the command names {@link ContractCommandNames} supplies.
   */
  public static final class ApplicationCommandBusWithTheNames
      implements Supplier<VirtualThreadCommandBus> {
    /** Creates the test fixture. */
    public ApplicationCommandBusWithTheNames() {}

    @Override
    public VirtualThreadCommandBus get() {
      return applicationCommandBus(new ContractCommandNames().get());
    }
  }

  /**
   * A {@link VirtualThreadCommandBus} the application builds itself, as {@link
   * ApplicationCommandBus}, with command names of its own that no bean declares: it stores {@link
   * ContractCommand} under {@value #NAME}.
   */
  public static final class ApplicationCommandBusNamedOtherwise
      implements Supplier<VirtualThreadCommandBus> {

    /** The name this bus stores {@link ContractCommand} under. */
    public static final String NAME = "contract.OtherCommand";

    /** Creates the test fixture. */
    public ApplicationCommandBusNamedOtherwise() {}

    @Override
    public VirtualThreadCommandBus get() {
      return applicationCommandBus(
          CommandNames.builder().name(NAME, ContractCommand.class).build());
    }
  }

  /**
   * A second explicit command registry of the application, beside {@link ContractCommandTypes}: it
   * names {@link ContractCommand} by its simple name.
   */
  public static final class OtherContractCommandTypes implements Supplier<CommandTypeRegistry> {
    /** Creates the test fixture. */
    public OtherContractCommandTypes() {}

    @Override
    public CommandTypeRegistry get() {
      return SimpleCommandTypeRegistry.builder().registerCommand(ContractCommand.class).build();
    }
  }

  /** Another bounded context of the application, with a command of the same simple name. */
  public static final class OtherContext {

    private OtherContext() {}

    /**
     * A command whose simple name is the one of the contract's {@link
     * ContractBeans.ContractCommand}.
     *
     * @param id the command id
     */
    public record ContractCommand(String id) implements Command {}
  }

  /**
   * A {@link VirtualThreadCommandBus} the application builds itself for {@link
   * OtherContext.ContractCommand}, without command names: it writes that class under the name the
   * contract's own {@link ContractCommand} is written under on {@link ApplicationCommandBus}.
   */
  public static final class ApplicationCommandBusOfAnotherContext
      implements Supplier<VirtualThreadCommandBus> {
    /** Creates the test fixture. */
    public ApplicationCommandBusOfAnotherContext() {}

    @Override
    public VirtualThreadCommandBus get() {
      return otherContextBus(builder -> builder);
    }
  }

  /**
   * {@link ApplicationCommandBusOfAnotherContext} with command names of its own, no bean's: it
   * stores {@link OtherContext.ContractCommand} under {@value #NAME}, a name {@link
   * ApplicationCommandBus} gives no class.
   */
  public static final class ApplicationCommandBusOfAnotherContextNamedApart
      implements Supplier<VirtualThreadCommandBus> {

    /** The name this bus stores {@link OtherContext.ContractCommand} under. */
    public static final String NAME = "other.ContractCommand";

    /** Creates the test fixture. */
    public ApplicationCommandBusOfAnotherContextNamedApart() {}

    @Override
    public VirtualThreadCommandBus get() {
      return otherContextBus(
          builder ->
              builder.commandNames(
                  CommandNames.builder().name(NAME, OtherContext.ContractCommand.class).build()));
    }
  }

  /**
   * One explicit command registry that names the commands of both contexts: {@link ContractCommand}
   * by its simple name, {@link OtherContext.ContractCommand} as {@value
   * ApplicationCommandBusOfAnotherContextNamedApart#NAME}. Every instance supplies the same
   * registry, which {@link ApplicationCommandBusWithBothContextsTypes} and {@link
   * ApplicationCommandBusOfAnotherContextWithBothContextsTypes} are built with.
   */
  public static final class BothContextsCommandTypes implements Supplier<CommandTypeRegistry> {

    /** Creates the test fixture. */
    public BothContextsCommandTypes() {}

    private static final CommandTypeRegistry TYPES =
        SimpleCommandTypeRegistry.builder()
            .registerCommand(ContractCommand.class)
            .registerCommand(
                ApplicationCommandBusOfAnotherContextNamedApart.NAME,
                OtherContext.ContractCommand.class)
            .build();

    @Override
    public CommandTypeRegistry get() {
      return TYPES;
    }
  }

  /**
   * {@link ApplicationCommandBus} built with the registry {@link BothContextsCommandTypes} gives.
   */
  public static final class ApplicationCommandBusWithBothContextsTypes
      implements Supplier<VirtualThreadCommandBus> {
    /** Creates the test fixture. */
    public ApplicationCommandBusWithBothContextsTypes() {}

    @Override
    public VirtualThreadCommandBus get() {
      var registration = new ContractCommandRegistration().get();
      var types = new ContractEventTypes().get();
      return VirtualThreadCommandBus.builder()
          .eventStore(new InMemoryEventStore(types))
          .eventTypeRegistry(types)
          .commandTypeRegistry(new BothContextsCommandTypes().get())
          .register(
              registration.aggregateType(),
              registration.commandType(),
              registration.idExtractor(),
              registration.decider())
          .build();
    }
  }

  /**
   * {@link ApplicationCommandBusOfAnotherContext} built with the registry {@link
   * BothContextsCommandTypes} gives.
   */
  public static final class ApplicationCommandBusOfAnotherContextWithBothContextsTypes
      implements Supplier<VirtualThreadCommandBus> {
    /** Creates the test fixture. */
    public ApplicationCommandBusOfAnotherContextWithBothContextsTypes() {}

    @Override
    public VirtualThreadCommandBus get() {
      return otherContextBus(
          builder -> builder.commandTypeRegistry(new BothContextsCommandTypes().get()));
    }
  }

  private static VirtualThreadCommandBus otherContextBus(
      java.util.function.UnaryOperator<VirtualThreadCommandBus.Builder> names) {
    var types = new ContractEventTypes().get();
    return names
        .apply(
            VirtualThreadCommandBus.builder()
                .eventStore(new InMemoryEventStore(types))
                .eventTypeRegistry(types))
        .register(
            AggregateType.of("other_context"),
            OtherContext.ContractCommand.class,
            command -> AggregateId.of(command.id()),
            new OtherContextDecider())
        .build();
  }

  /** Stores one event per command of the other context and keeps no state. */
  static final class OtherContextDecider
      implements Decider<
          OtherContext.ContractCommand, ContractCommandState, ContractCommandExecuted> {
    @Override
    public ContractCommandState initialState() {
      return new ContractCommandState();
    }

    @Override
    public List<ContractCommandExecuted> decide(
        OtherContext.ContractCommand command, ContractCommandState state) {
      return List.of(new ContractCommandExecuted(command.id()));
    }

    @Override
    public ContractCommandState evolve(ContractCommandState state, ContractCommandExecuted event) {
      return state;
    }
  }

  private static VirtualThreadCommandBus applicationCommandBus(CommandNames names) {
    var registration = new ContractCommandRegistration().get();
    var types = new ContractEventTypes().get();
    var bus =
        VirtualThreadCommandBus.builder()
            .eventStore(new InMemoryEventStore(types))
            .eventTypeRegistry(types)
            .commandNames(names)
            .register(
                registration.aggregateType(),
                registration.commandType(),
                registration.idExtractor(),
                registration.decider());
    return bus.build();
  }

  /**
   * Stands for no bean: an application without a database that lists it declares no {@link
   * EventTypeRegistry}. Without it, such an application declares the registry its in-memory event
   * store reads with, beside that store; an application on a database declares a registry only
   * through {@link ContractEventTypes}.
   */
  public static final class NoEventTypeRegistry {
    /** Creates the test fixture. */
    public NoEventTypeRegistry() {}
  }

  /**
   * Declares nothing: an adapter whose start lists it leaves out the {@code OffsetStore} it
   * declares for an application without a database.
   */
  public static final class NoOffsetStore {
    /** Creates the test fixture. */
    public NoOffsetStore() {}
  }

  /**
   * The application's audit store: the integration audits its commands into it, and it keeps them.
   */
  public static final class RecordingAuditStore implements AuditStore {

    private final List<AuditEntry> entries = new CopyOnWriteArrayList<>();

    /** Creates the test fixture. */
    public RecordingAuditStore() {}

    @Override
    public void save(AuditEntry entry) {
      entries.add(entry);
    }

    /**
     * The entries saved so far, in the order they were saved.
     *
     * @return a copy of the entries
     */
    public List<AuditEntry> entries() {
      return List.copyOf(entries);
    }
  }

  /** The application's outbox store, the test kit's in-memory one. */
  public static final class OutboxStoreBean implements Supplier<OutboxStore> {
    /** Creates the test fixture. */
    public OutboxStoreBean() {}

    @Override
    public OutboxStore get() {
      return new InMemoryOutboxStore();
    }
  }

  /**
   * The application's outbox store, built from the backend's stores as an application declares
   * optional infrastructure: {@code stores.outboxStore(new OutboxOptions(...))}, so the event store
   * can write it in the transaction of its own append. The class marks the bean in a start's beans:
   * an adapter declares in its place a bean of type {@link OutboxStore} that its framework builds
   * from the application's {@link BackendStores} bean with {@link #from(BackendStores)} — a Spring
   * {@code @Bean} method, a Quarkus producer, a Micronaut factory method — the way an application
   * declares one.
   */
  public static final class BackendOutboxStore {

    /** Creates the test fixture. */
    public BackendOutboxStore() {}

    /** The options the application builds its outbox with: the default lease, strict ordering. */
    public static final OutboxOptions OPTIONS =
        new OutboxOptions(
            OutboxOptions.DEFAULT_CLAIM_LEASE, OutboxOrderingMode.STRICT_PER_AGGREGATE);

    /**
     * The outbox store the bean is.
     *
     * @param stores the application's backend stores
     * @return {@code stores.outboxStore(OPTIONS)}
     */
    public static OutboxStore from(BackendStores stores) {
      return stores.outboxStore(OPTIONS);
    }
  }

  /**
   * The application's {@code OutboxEventMapper}: one entry per event, on the event's stream, with
   * the id {@link #entryId(String)} of the aggregate's id — the id of the {@link ContractCommand}
   * that stored it. The event of a command whose id starts with {@value #UNORDERED} gets a second
   * entry without a stream, which a {@code STRICT_PER_AGGREGATE} outbox refuses, so the append of
   * that command's event fails.
   */
  public static final class ContractOutboxMapper implements Supplier<OutboxEventMapper> {

    /** The prefix of a command id whose append the outbox refuses. */
    public static final String UNORDERED = "unordered-";

    /** Creates the test fixture. */
    public ContractOutboxMapper() {}

    /**
     * The id of the entry the mapper writes for the event of a command.
     *
     * @param commandId the id of the contract command
     * @return the entry id
     */
    public static OutboxEntryId entryId(String commandId) {
      return OutboxEntryId.of("contract-" + commandId);
    }

    @Override
    public OutboxEventMapper get() {
      return event -> {
        String commandId = event.streamId().aggregateId().value();
        OutboxEntry ordered =
            OutboxEntry.pending(
                entryId(commandId), "{}", "ContractCommandExecuted", event.streamId());
        return commandId.startsWith(UNORDERED)
            ? List.of(
                ordered,
                OutboxEntry.pending(
                    OutboxEntryId.of("stream-less-" + commandId), "{}", "ContractCommandExecuted"))
            : List.of(ordered);
      };
    }
  }

  /**
   * The application's {@code OutboxPublisher}: it accepts every entry and keeps nothing, so the
   * integration's outbox poller relays each entry the application's outbox store holds.
   */
  public static final class AcceptingOutboxPublisher implements OutboxPublisher {
    /** Creates the test fixture. */
    public AcceptingOutboxPublisher() {}

    @Override
    public void publish(OutboxEntry entry) {}
  }

  /**
   * The application's {@code OpenTelemetry} bean: an SDK whose spans {@link #spans()} returns.
   * Every bean of every start is a view of the one SDK of the test JVM, a view that cannot be
   * closed, so the container that closes its beans with the application leaves the SDK running for
   * the next start.
   */
  public static final class OpenTelemetryBean implements Supplier<OpenTelemetry> {

    private static final InMemorySpanExporter EXPORTER = InMemorySpanExporter.create();

    /** Creates the test fixture. */
    public OpenTelemetryBean() {}

    private static final OpenTelemetrySdk SDK =
        OpenTelemetrySdk.builder()
            .setTracerProvider(
                SdkTracerProvider.builder()
                    .addSpanProcessor(SimpleSpanProcessor.create(EXPORTER))
                    .build())
            .build();

    @Override
    public OpenTelemetry get() {
      return view();
    }

    /**
     * A view of the SDK that cannot be closed: what the bean supplies, and what a test registers as
     * the global OpenTelemetry.
     *
     * @return the view
     */
    public static OpenTelemetry view() {
      return new OpenTelemetry() {
        @Override
        public TracerProvider getTracerProvider() {
          return SDK.getTracerProvider();
        }

        @Override
        public ContextPropagators getPropagators() {
          return SDK.getPropagators();
        }
      };
    }

    /**
     * The spans the SDK ended since the last {@link #reset()}, in the order they ended.
     *
     * @return the spans
     */
    public static List<SpanData> spans() {
      return EXPORTER.getFinishedSpanItems();
    }

    /** Forgets the spans ended so far. */
    public static void reset() {
      EXPORTER.reset();
    }
  }

  /**
   * The application's own {@code AppendSignal}: it signals nothing, so every wait on it lasts its
   * whole timeout, as with {@code AppendSignal.NOOP}, and it records the name of each thread that
   * waits on it, for {@link #waiters()}. One record serves the test JVM; a test clears it with
   * {@link #reset()}.
   */
  public static final class ApplicationAppendSignal implements Supplier<AppendSignal> {

    private static final Set<String> WAITERS = ConcurrentHashMap.newKeySet();

    /** Creates the test fixture. */
    public ApplicationAppendSignal() {}

    @Override
    public AppendSignal get() {
      return new Recording();
    }

    /**
     * The names of the threads that waited on the signal since the last {@link #reset()}.
     *
     * @return the thread names
     */
    public static Set<String> waiters() {
      return Set.copyOf(WAITERS);
    }

    /** Forgets the waiters so far. */
    public static void reset() {
      WAITERS.clear();
    }

    /** The signal the bean supplies. */
    static final class Recording implements AppendSignal {
      @Override
      public long current() {
        return 0;
      }

      @Override
      public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
        WAITERS.add(Thread.currentThread().getName());
        Thread.sleep(timeout);
        return false;
      }
    }
  }

  /**
   * The application's own {@code StreamRuneTracing}: it traces every area and records the name of
   * each span it starts, for {@link #spanNames()}. One record serves the test JVM; a test clears it
   * with {@link #reset()}.
   */
  public static final class ApplicationTracing implements Supplier<StreamRuneTracing> {

    private static final List<String> STARTED = new CopyOnWriteArrayList<>();

    /** Creates the test fixture. */
    public ApplicationTracing() {}

    @Override
    public StreamRuneTracing get() {
      return new Recording();
    }

    /**
     * The names of the spans started since the last {@link #reset()}, in the order they started.
     *
     * @return the span names
     */
    public static List<String> spanNames() {
      return List.copyOf(STARTED);
    }

    /** Forgets the spans started so far. */
    public static void reset() {
      STARTED.clear();
    }

    /** The tracing the bean supplies. */
    static final class Recording implements StreamRuneTracing {
      @Override
      public boolean enabled(TracingArea area) {
        return true;
      }

      @Override
      public TraceScope start(
          TracingArea area,
          String spanName,
          SpanKind kind,
          SpanAttributes attributes,
          SpanLink link,
          SpanBaggage baggage) {
        java.util.Objects.requireNonNull(link, "link");
        java.util.Objects.requireNonNull(baggage, "baggage");
        STARTED.add(spanName);
        return TraceScope.NOOP;
      }
    }
  }

  /**
   * An application's own {@code StreamRuneTracing} that breaks the seam's contract: it traces every
   * area, and every {@code start} throws. {@link #enabledThrows(boolean)} makes its {@code enabled}
   * throw as well. It counts what it threw.
   */
  public static final class ThrowingApplicationTracing implements Supplier<StreamRuneTracing> {

    /** Creates the test fixture. */
    public ThrowingApplicationTracing() {}

    private static final java.util.concurrent.atomic.AtomicInteger THROWN =
        new java.util.concurrent.atomic.AtomicInteger();
    private static volatile boolean enabledThrows;

    @Override
    public StreamRuneTracing get() {
      return new Throwing();
    }

    /**
     * How many times the tracing threw since the last {@link #reset()}.
     *
     * @return the number of exceptions thrown
     */
    public static int thrown() {
      return THROWN.get();
    }

    /**
     * Whether {@code enabled} throws too, from now on.
     *
     * @param value {@code true} to make {@code enabled} throw
     */
    public static void enabledThrows(boolean value) {
      enabledThrows = value;
    }

    /** Forgets what was thrown so far; {@code enabled} answers again. */
    public static void reset() {
      THROWN.set(0);
      enabledThrows = false;
    }

    /** The tracing the bean supplies. */
    static final class Throwing implements StreamRuneTracing {
      @Override
      public boolean enabled(TracingArea area) {
        if (enabledThrows) {
          THROWN.incrementAndGet();
          throw new IllegalStateException("the application's tracing failed in enabled");
        }
        return true;
      }

      @Override
      public TraceScope start(
          TracingArea area,
          String spanName,
          SpanKind kind,
          SpanAttributes attributes,
          SpanLink link,
          SpanBaggage baggage) {
        THROWN.incrementAndGet();
        throw new IllegalStateException("the application's tracing failed in start");
      }
    }
  }

  /**
   * The application's own {@code StreamRuneMetrics}: one recording instance serves the test JVM; a
   * test clears it with {@link #reset()}.
   */
  public static final class ApplicationMetrics
      implements Supplier<org.streamrune.core.StreamRuneMetrics> {

    /** Creates the test fixture. */
    public ApplicationMetrics() {}

    private static final org.streamrune.test.RecordingStreamRuneMetrics RECORDED =
        new org.streamrune.test.RecordingStreamRuneMetrics();

    @Override
    public org.streamrune.core.StreamRuneMetrics get() {
      return RECORDED;
    }

    /**
     * What the application's metrics recorded since the last {@link #reset()}.
     *
     * @return the recording metrics
     */
    public static org.streamrune.test.RecordingStreamRuneMetrics recorded() {
      return RECORDED;
    }

    /** Forgets what was recorded so far. */
    public static void reset() {
      RECORDED.reset();
    }
  }

  /**
   * The application's own {@code TracingCommandInterceptor}, over {@link OpenTelemetryBean}'s SDK
   * with every area on: the integration's command bus runs it in the place of the interceptor it
   * adds itself.
   */
  public static final class ApplicationCommandInterceptor
      implements Supplier<TracingCommandInterceptor> {
    /** Creates the test fixture. */
    public ApplicationCommandInterceptor() {}

    @Override
    public TracingCommandInterceptor get() {
      return new TracingCommandInterceptor(
          OpenTelemetryTracing.of(OpenTelemetryBean.view(), TracingSettings.allEnabled()));
    }
  }

  /**
   * The application's own {@code AggregateLocker}, which replaces the integration's default: an
   * untraced {@code LocalStripedLocker} the integration's command bus traces on its own locks.
   */
  public static final class ApplicationLocker implements Supplier<AggregateLocker> {
    /** Creates the test fixture. */
    public ApplicationLocker() {}

    @Override
    public AggregateLocker get() {
      return new LocalStripedLocker(16);
    }
  }

  /** The application's crypto engine, the test kit's in-memory one. */
  public static final class CryptoEngineBean implements Supplier<CryptoEngine> {
    /** Creates the test fixture. */
    public CryptoEngineBean() {}

    @Override
    public CryptoEngine get() {
      return new InMemoryCryptoEngine();
    }
  }

  /** The application's command inbox, the test kit's in-memory one. */
  public static final class CommandInboxBean implements Supplier<CommandInbox> {
    /** Creates the test fixture. */
    public CommandInboxBean() {}

    @Override
    public CommandInbox get() {
      return new InMemoryCommandInbox();
    }
  }

  /** The application's command dead-letter queue, the test kit's in-memory one. */
  public static final class DeadLetterQueueBean implements Supplier<DeadLetterQueue> {
    /** Creates the test fixture. */
    public DeadLetterQueueBean() {}

    @Override
    public DeadLetterQueue get() {
      return new InMemoryDeadLetterQueue();
    }
  }

  /**
   * A continuous projection the integration discovers and runs, named {@value #NAME}. It reads
   * every event and keeps nothing, so applying an event twice is harmless.
   */
  @ProjectionConfig(
      name = ContractProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class ContractProjection implements Projection {

    /** The projection's name, the name of its subscription. */
    public static final String NAME = "contract_projection";

    /** Creates the test fixture. */
    public ContractProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * A continuous projection the integration discovers and runs, named {@value #NAME}, that declares
   * the alias {@link ReadModelStore#DEFAULT} as its read-model store: the integration routes it to
   * the default store, whose checkpoints hold its position. It reads every event and keeps nothing.
   */
  @ProjectionConfig(
      name = DefaultAliasProjection.NAME,
      readModelStore = ReadModelStore.DEFAULT,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class DefaultAliasProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_default_alias_projection";

    /** Creates the test fixture. */
    public DefaultAliasProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * An inline projection the integration discovers and runs in the command bus, named {@value
   * #NAME}. It reads every event and keeps nothing.
   */
  @ProjectionConfig(
      name = ContractInlineProjection.NAME,
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class ContractInlineProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_inline_projection";

    /** Creates the test fixture. */
    public ContractInlineProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * A scheduled projection the integration discovers and runs, named {@value #NAME}. Its cron fires
   * once a year; it keeps nothing.
   */
  @ProjectionConfig(
      name = ContractScheduledProjection.NAME,
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "0 0 0 1 1 *",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class ContractScheduledProjection implements Projection {

    /** The projection's name, the name of its subscription. */
    public static final String NAME = "contract_scheduled_projection";

    /** Creates the test fixture. */
    public ContractScheduledProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** A projection that keeps how many events each batch it is handed holds, and nothing else. */
  public abstract static class BatchRecordingProjection implements Projection {

    private final List<Integer> batches = new CopyOnWriteArrayList<>();

    /** Creates the test fixture. */
    public BatchRecordingProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {
      batches.add(batch.size());
    }

    /**
     * The sizes of the batches, in the order it was handed them.
     *
     * @return the sizes
     */
    public List<Integer> batches() {
      return List.copyOf(batches);
    }

    /** Forgets the batches. */
    public void forget() {
      batches.clear();
    }
  }

  /**
   * A continuous projection, named {@value #NAME}, that declares batches of 3 events and pages of
   * 4.
   */
  @ProjectionConfig(
      name = SizedProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      batchSize = 3,
      fetchSize = 4)
  public static final class SizedProjection extends BatchRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_sized_projection";

    /** Creates the test fixture. */
    public SizedProjection() {}
  }

  /**
   * A scheduled projection, named {@value #NAME}, that declares batches of 3 events and pages of 4.
   * Its cron fires every second.
   */
  @ProjectionConfig(
      name = SizedScheduledProjection.NAME,
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "* * * * * *",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      batchSize = 3,
      fetchSize = 4)
  public static final class SizedScheduledProjection extends BatchRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_sized_scheduled_projection";

    /** Creates the test fixture. */
    public SizedScheduledProjection() {}
  }

  /**
   * An inline projection, named {@value #NAME}, that declares batches of 3 events and pages of 4,
   * which an inline projection does not have: its batch is the events of one command.
   */
  @ProjectionConfig(
      name = SizedInlineProjection.NAME,
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      batchSize = 3,
      fetchSize = 4)
  public static final class SizedInlineProjection extends BatchRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_sized_inline_projection";

    /** Creates the test fixture. */
    public SizedInlineProjection() {}
  }

  /**
   * A projection with external effects that keeps the offsets of the events it is handed, which
   * stand for the effects it causes.
   */
  public abstract static class EffectRecordingProjection implements Projection {

    private final List<Long> offsets = new CopyOnWriteArrayList<>();

    /** Creates the test fixture. */
    public EffectRecordingProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {
      batch.forEach(event -> offsets.add(event.globalOffset().value()));
    }

    @Override
    public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
      process(batch);
    }

    @Override
    public boolean writesThroughRepository() {
      return true;
    }

    /**
     * The global offsets of the events it was handed, in their order.
     *
     * @return the offsets
     */
    public List<Long> offsets() {
      return List.copyOf(offsets);
    }
  }

  /** A continuous external-effect projection, named {@value #NAME}, that starts at the head. */
  @ProjectionConfig(
      name = HeadStartProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT,
      startAt = ProjectionConfig.Start.HEAD)
  public static final class HeadStartProjection extends EffectRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_head_start_projection";

    /** Creates the test fixture. */
    public HeadStartProjection() {}
  }

  /**
   * A scheduled external-effect projection, named {@value #NAME}, that starts at the head. Its cron
   * fires every second.
   */
  @ProjectionConfig(
      name = HeadStartScheduledProjection.NAME,
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "* * * * * *",
      deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT,
      startAt = ProjectionConfig.Start.HEAD)
  public static final class HeadStartScheduledProjection extends EffectRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_head_start_scheduled_projection";

    /** Creates the test fixture. */
    public HeadStartScheduledProjection() {}
  }

  /** A continuous external-effect projection, named {@value #NAME}, that states no start. */
  @ProjectionConfig(
      name = UnstatedStartProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT)
  public static final class UnstatedStartProjection extends EffectRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_unstated_start_projection";

    /** Creates the test fixture. */
    public UnstatedStartProjection() {}
  }

  /**
   * A scheduled external-effect projection, named {@value #NAME}, that states no start. Its cron
   * fires every second.
   */
  @ProjectionConfig(
      name = UnstatedStartScheduledProjection.NAME,
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "* * * * * *",
      deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT)
  public static final class UnstatedStartScheduledProjection extends EffectRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_unstated_start_scheduled_projection";

    /** Creates the test fixture. */
    public UnstatedStartScheduledProjection() {}
  }

  /** An inline projection, named {@value #NAME}, that states a start, which it cannot have. */
  @ProjectionConfig(
      name = HeadStartInlineProjection.NAME,
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      startAt = ProjectionConfig.Start.HEAD)
  public static final class HeadStartInlineProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_head_start_inline_projection";

    /** Creates the test fixture. */
    public HeadStartInlineProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** A continuous projection, named {@value #NAME}, that declares no size. */
  @ProjectionConfig(
      name = UnsizedProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class UnsizedProjection extends BatchRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_unsized_projection";

    /** Creates the test fixture. */
    public UnsizedProjection() {}
  }

  /**
   * A scheduled projection, named {@value #NAME}, that declares no size. Its cron fires every
   * second.
   */
  @ProjectionConfig(
      name = UnsizedScheduledProjection.NAME,
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "* * * * * *",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class UnsizedScheduledProjection extends BatchRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_unsized_scheduled_projection";

    /** Creates the test fixture. */
    public UnsizedScheduledProjection() {}
  }

  /** A continuous projection, named {@value #NAME}, that declares batches of no event. */
  @ProjectionConfig(
      name = ZeroSizedProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      batchSize = 0)
  public static final class ZeroSizedProjection extends BatchRecordingProjection {

    /** The projection's name. */
    public static final String NAME = "contract_zero_sized_projection";

    /** Creates the test fixture. */
    public ZeroSizedProjection() {}
  }

  /**
   * The application's own {@link CacheInvalidator}: it evicts nothing and records each batch it is
   * notified of.
   */
  public static final class RecordingCacheInvalidator implements CacheInvalidator {

    private final List<List<DomainEvent>> batches = new CopyOnWriteArrayList<>();

    /** Creates the test fixture. */
    public RecordingCacheInvalidator() {}

    @Override
    public void onEventsProcessed(List<EventEnvelope> batch) {
      batches.add(batch.stream().map(EventEnvelope::event).toList());
    }

    /**
     * The batches it was notified of.
     *
     * @return the events of each batch, in the order of the notifications
     */
    public List<List<DomainEvent>> batches() {
      return List.copyOf(batches);
    }

    /**
     * The events of every batch it was notified of.
     *
     * @return the events, one entry per notification that carried the event
     */
    public List<DomainEvent> events() {
      return batches.stream().flatMap(List::stream).toList();
    }
  }

  /** A second {@link CacheInvalidator} of the application: with both, none is the default. */
  public static final class SecondCacheInvalidator implements CacheInvalidator {
    /** Creates the test fixture. */
    public SecondCacheInvalidator() {}

    @Override
    public void onEventsProcessed(List<EventEnvelope> batch) {}
  }

  /**
   * The application's {@link QueryAuthorizer}, which needs the command bus when the container
   * creates it. The query cache's {@link CacheInvalidator} needs the caching query bus and, through
   * it, this bean. It is a constructor-injected bean ({@link #injected(Class)}).
   */
  public static final class BusQueryAuthorizer implements QueryAuthorizer {

    /**
     * An authorizer on the application's command bus.
     *
     * @param bus the application's command bus
     */
    public BusQueryAuthorizer(CommandBus bus) {
      java.util.Objects.requireNonNull(bus, "bus");
    }

    @Override
    public void authorize(UserId user, Query<?> query) {}
  }

  /**
   * How many events {@link EvictingProjection} has processed: cached for an hour for every caller,
   * and evicted by {@link ContractCommandExecuted}.
   */
  @Cacheable(
      ttlSeconds = 3600,
      scope = Cacheable.Scope.GLOBAL,
      invalidateOn = ContractCommandExecuted.class)
  public record EventsProcessed() implements Query<Long> {}

  /**
   * A continuous projection, named {@value #NAME}, that declares {@link
   * ProjectionConfig#invalidatesQueryCache()}. It counts the events it processes.
   */
  @ProjectionConfig(
      name = EvictingProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      invalidatesQueryCache = true)
  public static final class EvictingProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_evicting_projection";

    private final AtomicLong processed = new AtomicLong();

    /** Creates the test fixture. */
    public EvictingProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {
      processed.addAndGet(batch.size());
    }

    /**
     * How many events it has processed.
     *
     * @return the count
     */
    public long processed() {
      return processed.get();
    }
  }

  /**
   * A scheduled projection, named {@value #NAME}, that declares {@link
   * ProjectionConfig#invalidatesQueryCache()}. Its cron fires every second; it keeps nothing.
   */
  @ProjectionConfig(
      name = EvictingScheduledProjection.NAME,
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "* * * * * *",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      invalidatesQueryCache = true)
  public static final class EvictingScheduledProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_evicting_scheduled_projection";

    /** Creates the test fixture. */
    public EvictingScheduledProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * An inline projection, named {@value #NAME}, that declares {@link
   * ProjectionConfig#invalidatesQueryCache()}. It keeps nothing.
   */
  @ProjectionConfig(
      name = EvictingInlineProjection.NAME,
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      invalidatesQueryCache = true)
  public static final class EvictingInlineProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_evicting_inline_projection";

    /** Creates the test fixture. */
    public EvictingInlineProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * A continuous projection, named {@value #NAME}, that declares {@link
   * ProjectionConfig#invalidatesQueryCache()} and the default error strategy, {@code HALT}, and
   * fails on each batch that carries the event of the command {@value #REFUSED_ID}.
   */
  @ProjectionConfig(
      name = RefusingEvictingProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      invalidatesQueryCache = true)
  public static final class RefusingEvictingProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_refusing_evicting_projection";

    /** The id of the command whose event it fails on. */
    public static final String REFUSED_ID = "refused";

    /** Creates the test fixture. */
    public RefusingEvictingProjection() {}

    @Override
    public void process(List<EventEnvelope> batch) {
      if (batch.stream().anyMatch(e -> new ContractCommandExecuted(REFUSED_ID).equals(e.event()))) {
        throw new IllegalStateException("the projection refuses the event of " + REFUSED_ID);
      }
    }
  }

  /**
   * A {@link CacheAwareProjection} the application declares as a bean, around an {@link
   * EvictingProjection} that is no bean of its own.
   */
  public static final class CacheAwareProjectionBean implements Supplier<CacheAwareProjection> {
    /** Creates the test fixture. */
    public CacheAwareProjectionBean() {}

    @Override
    public CacheAwareProjection get() {
      return new CacheAwareProjection(new EvictingProjection(), batch -> {});
    }
  }

  /**
   * A {@link MultiProjectionRunner} the application builds itself, over the test kit's in-memory
   * stores and a projection that is no bean. It replaces the integration's runner, so the
   * integration runs no {@code CONTINUOUS} projection; the application never starts this one.
   */
  public static final class ApplicationContinuousRunner implements Supplier<MultiProjectionRunner> {
    /** Creates the test fixture. */
    public ApplicationContinuousRunner() {}

    @Override
    public MultiProjectionRunner get() {
      return MultiProjectionRunner.builder()
          .eventStore(new InMemoryEventStore(applicationRunnerTypes()))
          .offsetStore(new InMemoryOffsetStore())
          .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
          .register(
              ProjectionName.of("application_continuous_projection"),
              batch -> {},
              ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
          .build();
    }
  }

  /**
   * A {@link ScheduledProjectionRunner} the application builds itself, as {@link
   * ApplicationContinuousRunner} is built. It replaces the integration's runner, so the integration
   * runs no {@code SCHEDULED} projection.
   */
  public static final class ApplicationScheduledRunner
      implements Supplier<ScheduledProjectionRunner> {
    /** Creates the test fixture. */
    public ApplicationScheduledRunner() {}

    @Override
    public ScheduledProjectionRunner get() {
      return ScheduledProjectionRunner.builder()
          .eventStore(new InMemoryEventStore(applicationRunnerTypes()))
          .offsetStore(new InMemoryOffsetStore())
          .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
          .register(
              ProjectionName.of("application_scheduled_projection"),
              batch -> {},
              "0 0 0 1 1 *",
              ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
          .build();
    }
  }

  /**
   * An {@link InlineProjectionInterceptor} the application builds itself. It replaces the
   * integration's interceptor, so the integration runs no {@code INLINE} projection.
   */
  public static final class ApplicationInlineInterceptor
      implements Supplier<InlineProjectionInterceptor> {
    /** Creates the test fixture. */
    public ApplicationInlineInterceptor() {}

    @Override
    public InlineProjectionInterceptor get() {
      return InlineProjectionInterceptor.builder()
          .register(ProjectionName.of("application_inline_projection"), batch -> {})
          .build();
    }
  }

  private static SimpleEventTypeRegistry applicationRunnerTypes() {
    return SimpleEventTypeRegistry.builder().build();
  }

  /**
   * An inline projection that needs the command bus when the container creates it, named {@value
   * #NAME}: a projection that dispatches commands, declared with the bus as an ordinary constructor
   * dependency. It is a constructor-injected bean ({@link #injected(Class)}).
   */
  @ProjectionConfig(
      name = BusInlineProjection.NAME,
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class BusInlineProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_bus_inline_projection";

    /**
     * A projection on the application's command bus.
     *
     * @param bus the application's command bus
     */
    public BusInlineProjection(CommandBus bus) {
      java.util.Objects.requireNonNull(bus, "bus");
    }

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * A continuous projection that needs the command bus when the container creates it, named {@value
   * #NAME}. It is a constructor-injected bean ({@link #injected(Class)}).
   */
  @ProjectionConfig(
      name = BusContinuousProjection.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  public static final class BusContinuousProjection implements Projection {

    /** The projection's name. */
    public static final String NAME = "contract_bus_continuous_projection";

    /**
     * A projection on the application's command bus.
     *
     * @param bus the application's command bus
     */
    public BusContinuousProjection(CommandBus bus) {
      java.util.Objects.requireNonNull(bus, "bus");
    }

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /**
   * The state of the contract's saga.
   *
   * @param status the saga status
   */
  public record ContractSagaState(SagaStatus status) implements SagaState {}

  /** The name the contract's saga declares. */
  public static final SagaType CONTRACT_SAGA = SagaType.of("contract-saga");

  /** The name of a saga no runner of the contract drives. */
  public static final SagaType SAGA_NOBODY_DRIVES = SagaType.of("refund");

  /**
   * A {@link SagaStore}, the test kit's in-memory one, that holds one running saga of {@link
   * #SAGA_NOBODY_DRIVES}: a saga renamed without draining, or of a release the application rolled
   * back from.
   */
  public static final class SagaStoreWithASagaNobodyDrives implements Supplier<SagaStore> {
    /** Creates the test fixture. */
    public SagaStoreWithASagaNobodyDrives() {}

    @Override
    public SagaStore get() {
      var store = new InMemorySagaStore();
      store.create(
          SagaId.of("refund-1"),
          SAGA_NOBODY_DRIVES,
          new ContractSagaState(SagaStatus.RUNNING),
          SagaStatus.RUNNING);
      return store;
    }
  }

  /**
   * A {@link SagaStore} whose saga types cannot be read, as a store over an unreachable database or
   * a schema that does not exist answers.
   */
  public static final class UnreadableSagaStore implements Supplier<SagaStore> {
    /** Creates the test fixture. */
    public UnreadableSagaStore() {}

    @Override
    public SagaStore get() {
      return new org.streamrune.test.FaultInjectingSagaStore(new InMemorySagaStore()) {
        @Override
        public java.util.Set<String> storedSagaTypes() {
          throw new EventStoreException("Failed to read the stored saga types");
        }
      };
    }
  }

  /**
   * A {@link SagaTimeoutRunner} of {@link #SAGA_NOBODY_DRIVES}, built with {@code stepLock(...)}:
   * beside the contract's saga runner, its saga type matches no runner. Its stores are the test
   * kit's in-memory ones and its command bus executes nothing; it is never started.
   */
  public static final class TimeoutRunnerOfASagaNobodyDrives
      implements Supplier<SagaTimeoutRunner<ContractSagaState>> {
    /** Creates the test fixture. */
    public TimeoutRunnerOfASagaNobodyDrives() {}

    @Override
    public SagaTimeoutRunner<ContractSagaState> get() {
      return SagaTimeoutRunner.<ContractSagaState>builder()
          .decider(new RefundDecider())
          .sagaStore(new InMemorySagaStore())
          .commandBus(new NoCommandBus())
          .stepLock(new SagaStepLock())
          .build();
    }
  }

  /** The logic of {@link #SAGA_NOBODY_DRIVES}, for its timeout runner. */
  static final class RefundDecider implements SagaDecider<ContractSagaState> {
    @Override
    public SagaType sagaType() {
      return SAGA_NOBODY_DRIVES;
    }

    @Override
    public Class<ContractSagaState> stateType() {
      return ContractSagaState.class;
    }

    @Override
    public ContractSagaState initialState(SagaId sagaId) {
      return new ContractSagaState(SagaStatus.STARTED);
    }

    @Override
    public ContractSagaState evolve(ContractSagaState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(ContractSagaState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofHours(1));
    }
  }

  /**
   * A {@link SagaRunner} built without a lease: its saga type is delivered on every replica. Its
   * stores are the test kit's in-memory ones and its command bus executes nothing.
   */
  public static final class UngatedSagaRunner implements Supplier<SagaRunner<ContractSagaState>> {
    /** Creates the test fixture. */
    public UngatedSagaRunner() {}

    @Override
    public SagaRunner<ContractSagaState> get() {
      return contractSagaRunner().build();
    }
  }

  /**
   * A {@link SagaRunner} that names no parallelism, delivered through a subscription named {@value
   * #SUBSCRIPTION}. Building the bean also builds that subscription, a {@code
   * PollingEventSubscription} over the test kit's in-memory event store and offset store with
   * {@code .sagaRunner(runner)}, which binds the name to the runner; the subscription is never
   * started. Its stores are the test kit's in-memory ones and its command bus executes nothing.
   */
  public static final class SagaWithSubscription
      implements Supplier<SagaRunner<ContractSagaState>> {

    /** The name of the subscription the runner is bound to. */
    public static final String SUBSCRIPTION = "contract-saga";

    /** Creates the test fixture. */
    public SagaWithSubscription() {}

    @Override
    public SagaRunner<ContractSagaState> get() {
      return boundToTheContractSubscription(contractSagaRunner().build());
    }
  }

  /**
   * {@link SagaWithSubscription} with {@code SagaRunner.Builder.parallelism(2)}: the runner names
   * its parallelism, {@value #PARALLELISM}.
   */
  public static final class SagaWithBuilderParallelism
      implements Supplier<SagaRunner<ContractSagaState>> {

    /** The parallelism the runner's builder names. */
    public static final int PARALLELISM = 2;

    /** Creates the test fixture. */
    public SagaWithBuilderParallelism() {}

    @Override
    public SagaRunner<ContractSagaState> get() {
      return boundToTheContractSubscription(contractSagaRunner().parallelism(PARALLELISM).build());
    }
  }

  /** The builder of {@link UngatedSagaRunner}'s runner, with no parallelism named. */
  private static SagaRunner.Builder<ContractSagaState> contractSagaRunner() {
    var sagaStore = new InMemorySagaStore();
    return SagaRunner.<ContractSagaState>builder()
        .orchestrator(new ContractSagaOrchestrator())
        .sagaStore(sagaStore)
        .commandBus(new NoCommandBus())
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(sagaStore))
        .forwardFence(false);
  }

  /**
   * Builds the never-started subscription {@value SagaWithSubscription#SUBSCRIPTION} with {@code
   * .sagaRunner(runner)}, which binds its name to the runner, and returns the runner.
   */
  private static SagaRunner<ContractSagaState> boundToTheContractSubscription(
      SagaRunner<ContractSagaState> runner) {
    PollingEventSubscription.builder()
        .subscriptionName(SubscriptionName.of(SagaWithSubscription.SUBSCRIPTION))
        .eventStore(new InMemoryEventStore(SimpleEventTypeRegistry.builder().build()))
        .offsetStore(new InMemoryOffsetStore())
        .config(SubscriptionConfig.pollingOnly(Duration.ofHours(1)))
        .sagaRunner(runner)
        .build();
    return runner;
  }

  /** A saga that no event starts. */
  static class ContractSagaOrchestrator implements SagaOrchestrator<ContractSagaState> {
    @Override
    public SagaType sagaType() {
      return CONTRACT_SAGA;
    }

    @Override
    public Class<ContractSagaState> stateType() {
      return ContractSagaState.class;
    }

    @Override
    public ContractSagaState initialState(SagaId sagaId) {
      return new ContractSagaState(SagaStatus.STARTED);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return false;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SagaId.of("contract-saga");
    }

    @Override
    public ContractSagaState evolve(ContractSagaState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(ContractSagaState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        ContractSagaState state, Throwable failure, SagaCommand failedCommand) {
      return List.of();
    }
  }

  /**
   * The runner of a saga that no event starts, for a subscription the test builds; {@code handled}
   * is told the global offset of every event the subscription hands it.
   */
  static SagaRunner<ContractSagaState> sagaRunnerHandling(LongConsumer handled) {
    var orchestrator =
        new ContractSagaOrchestrator() {
          @Override
          public boolean isStartEvent(EventEnvelope event) {
            handled.accept(event.globalOffset().value());
            return false;
          }
        };
    var sagaStore = new InMemorySagaStore();
    return SagaRunner.<ContractSagaState>builder()
        .orchestrator(orchestrator)
        .sagaStore(sagaStore)
        .commandBus(new NoCommandBus())
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(sagaStore))
        .forwardFence(false)
        .build();
  }

  /** A command bus that executes nothing: the contract's saga sends no command. */
  static final class NoCommandBus implements CommandBus {
    @Override
    public boolean supportsIdempotentExecution() {
      return true;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      throw new UnsupportedOperationException("the contract's saga sends no command");
    }
  }
}
