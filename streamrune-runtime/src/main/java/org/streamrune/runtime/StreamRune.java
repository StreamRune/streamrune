package org.streamrune.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.Decider;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.SnapshotPolicy;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ProjectionRunner;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.upcasting.EventUpcaster;

/**
 * A bootstrap convenience: one builder that creates a {@link VirtualThreadCommandBus} over an event
 * store, registers deciders and projections, and runs the projections. The facade is itself the
 * {@link CommandBus}.
 *
 * <p>Its builder passes the common options through to {@link VirtualThreadCommandBus.Builder}. The
 * complete option set of the command bus is that builder's, which the Spring, Quarkus and Micronaut
 * integrations use; an application that needs an option the facade lacks builds the bus and its
 * runners directly.
 */
public final class StreamRune implements CommandBus, AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(StreamRune.class);

  private final VirtualThreadCommandBus commandBus;
  private final List<ProjectionRegistration> projections;

  // Exactly one of these two is non-null, matching resolveProjectionRunners()'s mutual exclusion of
  // projectionRunner(...) / projectionRunnerFactory(...). projectionRunner is the caller-supplied
  // SHARED instance used for every registration (the caller's responsibility to supply one capable
  // of multiplexing distinct projection names if there is more than one registration).
  // projectionRunnersByRegistration is populated ONLY for the factory form — one FRESH instance per
  // registerProjection call, same order/size as `projections` — so a one-projection-per-instance
  // runner (the only shipped continuous runner, ContinuousProjectionRunner) works correctly with
  // more than one registration through the factory. A factory invoked once would leave
  // startProjections() calling run() on that single instance for every registration, so
  // registration #2 (and any later one) would always hit IllegalStateException("Runner already
  // running") and never run.
  private final ProjectionRunner projectionRunner;
  private final List<ProjectionRunner> projectionRunnersByRegistration;

  // Threads spawned by startProjections(), one per registration — populated there,
  // interrupted and joined by stopProjections(). A plain ArrayList is not safe for the
  // add-during-start / iterate-during-stop split across calls; CopyOnWriteArrayList is cheap here
  // (writes are rare — one burst per startProjections() call — and stop's iteration must not race
  // a concurrent start on another thread).
  private final List<Thread> projectionThreads = new CopyOnWriteArrayList<>();

  /** Makes {@link #startProjections()} and the start of {@link #close()} exclude each other. */
  private final ReentrantLock startLock = new ReentrantLock();

  /** Set once by {@link #close()}; guarded by {@link #startLock}. */
  private boolean closed;

  // The EventStoreFactory passed to Builder#eventStoreFactory(EventStoreFactory), when it
  // is itself AutoCloseable (a factory that owns resources, such as a pool it built) — retained
  // ONLY for that overload; see ConfiguredEventStoreFactory's javadoc for why a factory constructed
  // inside a settings-lambda cannot be retained here. Null when not applicable.
  private final AutoCloseable eventStoreFactory;

  // The event store the facade created from one of the three factory forms, when it is
  // AutoCloseable (a PostgreSQL store, whose group-commit mode holds a thread until it is closed).
  // Null for a store passed to Builder#eventStore(EventStore), which stays its owner's.
  private final AutoCloseable createdEventStore;

  private StreamRune(
      VirtualThreadCommandBus commandBus,
      List<ProjectionRegistration> projections,
      ProjectionRunner projectionRunner,
      List<ProjectionRunner> projectionRunnersByRegistration,
      AutoCloseable createdEventStore,
      AutoCloseable eventStoreFactory) {
    this.commandBus = commandBus;
    this.projections = List.copyOf(projections);
    this.projectionRunner = projectionRunner;
    this.projectionRunnersByRegistration =
        projectionRunnersByRegistration == null
            ? null
            : List.copyOf(projectionRunnersByRegistration);
    this.createdEventStore = createdEventStore;
    this.eventStoreFactory = eventStoreFactory;
  }

  /**
   * Creates a new builder for configuring StreamRune.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  @Override
  public <C extends Command> CommandResult execute(C command) {
    return commandBus.execute(command);
  }

  @Override
  public <C extends Command> CommandResult execute(C command, IdempotencyKey idempotencyKey) {
    return commandBus.execute(command, idempotencyKey);
  }

  @Override
  public boolean supportsIdempotentExecution() {
    return commandBus.supportsIdempotentExecution();
  }

  @Override
  public Object sagaFenceStorageIdentity() {
    return commandBus.sagaFenceStorageIdentity();
  }

  /**
   * Returns the underlying command bus for direct access if needed.
   *
   * <p>Most users should use {@link #execute(Command)} directly on this facade. This accessor is
   * useful for advanced use cases like registering interceptors after the facade is built, or
   * accessing bus-specific operations.
   *
   * @return the underlying command bus
   */
  public CommandBus commandBus() {
    return commandBus;
  }

  /**
   * Returns the registry the facade's command bus names every command through: the one given to
   * {@link Builder#commandTypeRegistry}, or the one derived from the decider registrations and the
   * {@link Builder#commandNames CommandNames} ({@link VirtualThreadCommandBus#commandTypes()}). A
   * {@link DeadLetterRetryRunner} that replays on this facade reads it.
   *
   * @return the registry in use; never {@code null}
   */
  public CommandTypeRegistry commandTypes() {
    return commandBus.commandTypes();
  }

  /**
   * Starts every registered projection, each on its own virtual thread, and returns without waiting
   * for any of them to complete.
   *
   * <p>A live/continuous {@link ProjectionRunner} (e.g. {@link ContinuousProjectionRunner}) never
   * returns from {@link ProjectionRunner#run} while running — calling it in a synchronous loop
   * would mean the SECOND registration's {@code run} call is never even issued until the first one
   * stops, which for a live runner is never. Mirrors {@link MultiProjectionRunner#start()}'s
   * per-registration virtual thread.
   *
   * <p>Every registered projection's {@code run} call is issued exactly once per call to this
   * method, regardless of whether earlier ones block.
   *
   * <p><b>Per-registration runners.</b> When built via {@link Builder#projectionRunnerFactory},
   * each registration already has its OWN runner instance (one {@code create(...)} call per {@link
   * Builder#registerProjection} — see {@link Builder#projectionRunnerFactory}), so a
   * one-projection-per-instance runner such as {@link ContinuousProjectionRunner} works correctly
   * with any number of registrations. When built via the single-instance {@link
   * Builder#projectionRunner}, every registration still shares that ONE caller-supplied instance —
   * whether it can itself correctly service more than one concurrent {@code run} call for different
   * projection names is then that implementation's responsibility, not this method's; a plain
   * {@link ContinuousProjectionRunner} passed this way still fails every registration past the
   * first fast with an {@link IllegalStateException}, logged here rather than thrown.
   *
   * <p><b>No health surface.</b> The facade exposes no liveness accessor for these threads. A
   * {@code run} call that throws (any {@link Throwable}) is logged at ERROR ({@code "Projection
   * '<name>' failed"}) and its thread ends; nothing restarts it and nothing else reports it, and a
   * {@code run} call that returns ends its thread without a log line. To alert on a stopped
   * projection, observe the runner itself — the {@link ProjectionRunnerFactory} is application
   * code, so it can keep each instance it builds (e.g. {@link ContinuousProjectionRunner#state()}
   * and {@link ContinuousProjectionRunner#lastError()}) or wire a health contributor into it.
   *
   * @throws IllegalStateException if a projection started by an earlier call still runs, or if the
   *     facade is closed. After {@link #stopProjections()}, or once every {@code run} call has
   *     returned, the projections can be started again.
   * @see #stopProjections()
   * @deprecated build a {@link MultiProjectionRunner} beside the facade and call its {@link
   *     MultiProjectionRunner#start()}.
   */
  @Deprecated(since = "1.1.0")
  public void startProjections() {
    startLock.lock();
    try {
      if (closed) {
        throw new IllegalStateException("StreamRune is closed: its projections cannot be started");
      }
      if (projectionThreads.stream().anyMatch(Thread::isAlive)) {
        throw new IllegalStateException(
            "The projections are already started. Call stopProjections() before starting them"
                + " again");
      }
      projectionThreads.clear();
      if (projectionRunner != null) {
        for (var reg : projections) {
          spawnProjectionThread(reg, projectionRunner);
        }
      } else if (projectionRunnersByRegistration != null) {
        for (int i = 0; i < projections.size(); i++) {
          spawnProjectionThread(projections.get(i), projectionRunnersByRegistration.get(i));
        }
      }
    } finally {
      startLock.unlock();
    }
  }

  private void spawnProjectionThread(ProjectionRegistration reg, ProjectionRunner runner) {
    // stopProjections() closes every runner, idle ones included, and a ContinuousProjectionRunner
    // holds a stop that finds it idle for its next run(). That stop was meant for the run that had
    // already ended (or never started), so drop it before starting this one: a stop issued after
    // this point is still held for the new run.
    if (runner instanceof ContinuousProjectionRunner continuous) {
      continuous.discardHeldStop();
    }
    Thread thread =
        Thread.ofVirtual()
            .name("streamrune-projection-" + reg.name().value())
            .start(
                () -> {
                  try {
                    if (!reg.options().equals(ProjectionOptions.DEFAULT)) {
                      runner.run(
                          reg.name(),
                          reg.projection(),
                          reg.deliveryMode(),
                          reg.target(),
                          reg.options());
                    } else if (reg.target() == null) {
                      runner.run(reg.name(), reg.projection(), reg.deliveryMode());
                    } else {
                      runner.run(reg.name(), reg.projection(), reg.deliveryMode(), reg.target());
                    }
                  } catch (SubscriptionStartRefusedException refused) {
                    // A continuous runner has logged it.
                    if (!(runner instanceof ContinuousProjectionRunner)) {
                      logger.error("Projection '{}' failed", reg.name().value(), refused);
                    }
                  } catch (Throwable e) {
                    // Mirrors MultiProjectionRunner#start(): catch Throwable, not just Exception,
                    // so an Error unwinding the virtual thread is still logged rather than
                    // silently killing it with no trace.
                    logger.error("Projection '{}' failed", reg.name().value(), e);
                  }
                });
    projectionThreads.add(thread);
  }

  /**
   * Stops all projections: closes every managed {@link ProjectionRunner} that is {@link
   * AutoCloseable} (the shared instance, or every distinct per-registration instance when built via
   * {@link Builder#projectionRunnerFactory}), then interrupts and joins every thread {@link
   * #startProjections()} spawned — up to {@link MultiProjectionRunner#DEFAULT_STOP_TIMEOUT} per
   * thread — so this method does not return while a projection thread it started is still alive on
   * a cooperative runner. A thread that does not exit within the timeout (e.g. a stuck projection)
   * is logged and left running; this method still returns, and {@link #startProjections()} is
   * refused until that thread has ended. A start and a stop called at the same time run one after
   * the other. Closing is exception-isolated (a failure closing one runner does not skip the
   * others, and threads are still joined afterward even if a close failed) — the first failure is
   * thrown, every later one attached to it as a suppressed exception.
   *
   * @deprecated build a {@link MultiProjectionRunner} beside the facade and call its {@link
   *     MultiProjectionRunner#stop()} before {@link #close()}.
   */
  @Deprecated(since = "1.1.0")
  public void stopProjections() {
    startLock.lock();
    try {
      RuntimeException failure = closeProjectionRunners();
      joinProjectionThreads();
      if (failure != null) {
        throw failure;
      }
    } finally {
      startLock.unlock();
    }
  }

  private RuntimeException closeProjectionRunners() {
    if (projectionRunner instanceof AutoCloseable closeable) {
      try {
        closeable.close();
      } catch (Exception e) {
        return new RuntimeException("Failed to stop projections", e);
      }
      return null;
    }
    if (projectionRunnersByRegistration == null) {
      return null;
    }
    RuntimeException failure = null;
    for (ProjectionRunner runner : projectionRunnersByRegistration) {
      if (runner instanceof AutoCloseable closeable) {
        try {
          closeable.close();
        } catch (Exception e) {
          if (failure == null) {
            failure = new RuntimeException("Failed to stop projections", e);
          } else {
            failure.addSuppressed(e);
          }
        }
      }
    }
    return failure;
  }

  private void joinProjectionThreads() {
    long timeoutMillis = MultiProjectionRunner.DEFAULT_STOP_TIMEOUT.toMillis();
    for (Thread thread : projectionThreads) {
      // The runner's own close() (above) already signals a cooperative AutoCloseable runner, but
      // this facade owns these threads regardless of what the runner supports, so interrupt
      // unconditionally too — wakes a plain Thread.sleep/wait-based runner that isn't
      // AutoCloseable, and is a harmless no-op on a thread that has already exited.
      thread.interrupt();
      try {
        thread.join(timeoutMillis);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        logger.warn("Interrupted while waiting for a projection thread to stop");
      }
      if (thread.isAlive()) {
        logger.error(
            "A projection thread did not stop within {} ms — it may still be processing",
            timeoutMillis);
      }
    }
    projectionThreads.removeIf(thread -> !thread.isAlive());
  }

  /**
   * Stops projections, closes the command bus, closes the event store the facade created when it is
   * {@link AutoCloseable}, and — when the facade retains one (see {@link
   * ConfiguredEventStoreFactory}'s javadoc for when it does not) — closes the {@link AutoCloseable}
   * event store factory passed to {@link Builder#eventStoreFactory(EventStoreFactory)} or produced
   * by {@link Builder#eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)}.
   *
   * <p>The facade created the event store when it came from any of the three factory forms ({@link
   * Builder#eventStoreFactory(EventStoreFactory)}, {@link
   * Builder#eventStoreFactory(ConfiguredEventStoreFactory)}, {@link
   * Builder#eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)}): a PostgreSQL store in
   * group-commit mode holds its batcher thread until it is closed.
   *
   * <p>The steps are exception-isolated: a failure in one must not skip the others or leave a later
   * resource open behind a "closed" facade. The event store is closed after the command bus has
   * drained its in-flight commands, and the event store factory LAST — closing its connection pool
   * first could pull it out from under a command still in flight. The first failure is thrown;
   * every later failure is attached to it as a suppressed exception.
   *
   * <p><b>What this does NOT close.</b> An {@link EventStore} passed directly via {@link
   * Builder#eventStore(EventStore)}, which stays with the code that built it, and a factory
   * constructed INSIDE a {@link Builder#eventStoreFactory(ConfiguredEventStoreFactory)} lambda,
   * which is invisible to the facade (the lambda returns only the constructed {@link EventStore},
   * which the facade does close). See {@link ConfiguredEventStoreFactory}'s javadoc for the pattern
   * that gets the factory closed too.
   */
  @Override
  public void close() {
    startLock.lock();
    try {
      closed = true;
    } finally {
      startLock.unlock();
    }
    RuntimeException failure = null;
    try {
      stopProjections();
    } catch (RuntimeException e) {
      failure = e;
    }
    try {
      commandBus.close();
    } catch (RuntimeException e) {
      if (failure == null) {
        failure = e;
      } else {
        failure.addSuppressed(e);
      }
    }
    failure = closeIsolated(createdEventStore, "event store", failure);
    failure = closeIsolated(eventStoreFactory, "event store factory", failure);
    if (failure != null) {
      throw failure;
    }
  }

  /**
   * Closes {@code resource} when there is one, and returns the first failure of {@link #close()}:
   * {@code failure}, with a failure of this close suppressed in it, or this close's failure.
   */
  private static RuntimeException closeIsolated(
      AutoCloseable resource, String what, RuntimeException failure) {
    if (resource == null) {
      return failure;
    }
    try {
      resource.close();
      return failure;
    } catch (Exception e) {
      RuntimeException wrapped =
          e instanceof RuntimeException re
              ? re
              : new RuntimeException("Failed to close " + what, e);
      if (failure == null) {
        return wrapped;
      }
      failure.addSuppressed(wrapped);
      return failure;
    }
  }

  /**
   * Event-store settings collected by {@link Builder}: the event/state type registry, given to
   * {@link Builder#eventTypeRegistry(EventTypeRegistry)} or populated via {@link
   * Builder#registerEventType(String, Class)} / {@link Builder#registerStateType(String, Class)},
   * the crypto engine from {@link Builder#cryptoEngine(CryptoEngine)}, the upcasters from {@link
   * Builder#upcasters(List)} and the tracing from {@link Builder#tracing(StreamRuneTracing)}.
   * Handed to a {@link ConfiguredEventStoreFactory} so the factory can apply them when constructing
   * the store, for example {@code PostgresEventStoreFactory.tracing(settings.tracing())}.
   *
   * @param typeRegistry the registry of event and state types (never null, possibly empty): the
   *     same instance the facade's command bus names its events through, so a store built with it
   *     reads back every name the bus writes
   * @param cryptoEngine the configured crypto engine, or {@code null} if none was configured
   * @param upcasters the configured upcasters (never null, possibly empty)
   * @param tracing the configured tracing, guarded: the tracing given to {@link
   *     Builder#tracing(StreamRuneTracing)} behind the guard the facade's own components hold, so
   *     it is not the instance the application passed; {@link StreamRuneTracing#NOOP} when none was
   *     configured (never null)
   */
  public record EventStoreSettings(
      EventTypeRegistry typeRegistry,
      CryptoEngine cryptoEngine,
      List<EventUpcaster> upcasters,
      StreamRuneTracing tracing) {

    /**
     * Validates the settings.
     *
     * @throws IllegalArgumentException if {@code typeRegistry} is {@code null}
     * @throws NullPointerException if {@code tracing} is {@code null}
     */
    public EventStoreSettings {
      if (typeRegistry == null) {
        throw new IllegalArgumentException("typeRegistry is required");
      }
      upcasters = upcasters == null ? List.of() : List.copyOf(upcasters);
      Objects.requireNonNull(
          tracing, "tracing is required; StreamRuneTracing.NOOP when nothing is traced");
    }
  }

  /**
   * Factory that constructs the event store from the builder's collected {@link
   * EventStoreSettings}. This is the seam through which {@link Builder#cryptoEngine(CryptoEngine)},
   * {@link Builder#upcasters(List)} and the type registrations reach the store.
   *
   * <p><b>Resource ownership.</b> This interface returns only the constructed {@link EventStore},
   * so a factory object created INSIDE the lambda below is invisible to the facade: it is NOT
   * retained, and {@link StreamRune#close()} does NOT close it. If the factory owns resources (a
   * connection pool it built, for instance), closing it is the caller's responsibility. {@code
   * PostgresEventStoreFactory} owns none: its store borrows from the application's {@code
   * DataSource}, which the application closes. The store the lambda returns is the facade's: {@link
   * StreamRune#close()} closes it when it is {@link AutoCloseable}.
   *
   * <p>When the type registry, crypto engine or upcasters must be accumulated through {@link
   * Builder#registerEventType(String, Class)} / {@link Builder#registerStateType(String, Class)} /
   * {@link Builder#cryptoEngine(CryptoEngine)} / {@link Builder#upcasters(List)} spread across the
   * fluent chain AND the constructed factory owns resources that need closing, use {@link
   * Builder#eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)} instead — its lambda
   * returns the {@link EventStoreFactory} itself (not yet {@code .create()}d), which the facade
   * DOES retain and close automatically, exactly like the plain {@link
   * Builder#eventStoreFactory(EventStoreFactory)} form below:
   *
   * <pre>{@code
   * StreamRune.builder()
   *     .eventStoreFactoryProvider(settings ->
   *         new PostgresEventStoreFactory(dataSource, settings.typeRegistry())
   *             .cryptoEngine(settings.cryptoEngine())
   *             .upcasters(settings.upcasters()))       // no .create() — the FACTORY is returned
   *     .cryptoEngine(engine)
   *     .upcasters(List.of(new OrderCreatedV1ToV2Upcaster()))
   *     .registerEventType("OrderCreated", OrderCreated.class)
   *     .build();                     // app.close() closes the factory if it is AutoCloseable
   * }</pre>
   *
   * <p>This interface ({@code ConfiguredEventStoreFactory}, returning the constructed {@link
   * EventStore} directly) remains available for when the store genuinely has nothing to close (an
   * in-memory or otherwise non-{@link AutoCloseable} factory), or the caller wants to build and
   * close the factory entirely outside the facade for some other reason. When settings are not
   * needed at all, build and configure the factory OUTSIDE the builder chain — its own fluent
   * setters cover the crypto engine, upcasters and type registry directly — and pass it to {@link
   * Builder#eventStoreFactory(EventStoreFactory)}:
   *
   * <pre>{@code
   * var factory =
   *     new PostgresEventStoreFactory(dataSource, typeRegistry)
   *         .cryptoEngine(engine)
   *         .upcasters(List.of(new OrderCreatedV1ToV2Upcaster()));
   * StreamRune app =
   *     StreamRune.builder()
   *         .eventStoreFactory(factory) // retained; closed by app.close() if AutoCloseable
   *         .eventTypeRegistry(typeRegistry) // the registry the factory's store reads with
   *         .register(...)
   *         .build();
   * }</pre>
   */
  @FunctionalInterface
  public interface ConfiguredEventStoreFactory {

    /**
     * Creates the event store, applying the given settings.
     *
     * @param settings the settings collected by the builder
     * @return the event store (must not be null)
     */
    EventStore create(EventStoreSettings settings);
  }

  /**
   * Provides an {@link EventStoreFactory} built from the builder's collected {@link
   * EventStoreSettings} — the settings-threaded counterpart of {@link
   * Builder#eventStoreFactory(EventStoreFactory)} that DOES get automatic cleanup, unlike {@link
   * ConfiguredEventStoreFactory} (see its javadoc). The lambda returns the {@link
   * EventStoreFactory} itself rather than an already-constructed {@link EventStore} — the facade
   * calls {@link EventStoreFactory#create()} on it, retains the factory, and — when it is {@link
   * AutoCloseable} (a factory that owns resources, such as a pool it built) — closes it from {@link
   * StreamRune#close()}, in the same retained field and at the same point in the close sequence as
   * the plain {@link Builder#eventStoreFactory(EventStoreFactory)} form.
   */
  @FunctionalInterface
  public interface ConfiguredEventStoreFactoryProvider {

    /**
     * Creates the event store factory, applying the given settings. The facade calls {@link
     * EventStoreFactory#create()} on the result itself — do not call it here.
     *
     * @param settings the settings collected by the builder
     * @return the event store factory (must not be null)
     */
    EventStoreFactory create(EventStoreSettings settings);
  }

  /**
   * Factory that constructs the projection runner from the built event store and the {@link
   * Builder#subscriptionConfig(SubscriptionConfig)}. This is the seam through which the
   * subscription config reaches the subscription the runner creates, and the only way to reference
   * the event store when it is itself created by a factory inside {@link Builder#build()}.
   *
   * @deprecated build a {@link MultiProjectionRunner} beside the facade. It needs the event store:
   *     where a factory given to the builder creates it, create it yourself instead and pass it to
   *     both.
   */
  @FunctionalInterface
  @Deprecated(since = "1.1.0")
  public interface ProjectionRunnerFactory {

    /**
     * Creates the projection runner.
     *
     * @param eventStore the event store the facade was built with
     * @param subscriptionConfig the configured subscription config (defaults to {@link
     *     SubscriptionConfig#DEFAULT})
     * @return the projection runner (must not be null)
     */
    ProjectionRunner create(EventStore eventStore, SubscriptionConfig subscriptionConfig);
  }

  /** Fluent builder for the StreamRune facade. */
  public static final class Builder {

    private final VirtualThreadCommandBus.Builder busBuilder = VirtualThreadCommandBus.builder();
    private final SimpleEventTypeRegistry.Builder typeRegistryBuilder =
        SimpleEventTypeRegistry.builder();
    private final List<ProjectionRegistration> projections = new ArrayList<>();
    private ProjectionRunner projectionRunner;
    private ProjectionRunnerFactory projectionRunnerFactory;
    private SubscriptionConfig subscriptionConfig = SubscriptionConfig.DEFAULT;
    private boolean subscriptionConfigSet;
    private CryptoEngine cryptoEngine;
    private List<EventUpcaster> upcasters;
    private boolean hasTypeRegistrations;
    private EventTypeRegistry eventTypeRegistry;
    private EventStoreFactory eventStoreFactory;
    private ConfiguredEventStoreFactory configuredEventStoreFactory;
    private ConfiguredEventStoreFactoryProvider configuredEventStoreFactoryProvider;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;

    Builder() {}

    // ==================== Event Store Configuration ====================

    /**
     * Sets the event store for persistence. The facade cannot read the store's registry, so this
     * form needs {@link #eventTypeRegistry(EventTypeRegistry)} as well: the registry the store was
     * built with.
     *
     * @param eventStore the event store to persist to
     * @return this builder
     */
    public Builder eventStore(EventStore eventStore) {
      busBuilder.eventStore(eventStore);
      return this;
    }

    /**
     * Sets a custom event store factory. The factory receives no settings from this builder; if you
     * configure {@link #cryptoEngine(CryptoEngine)}, {@link #upcasters(List)} or register
     * event/state types, use {@link #eventStoreFactory(ConfiguredEventStoreFactory)} instead so
     * those settings reach the store.
     *
     * @param factory the factory that creates the event store
     * @return this builder
     */
    public Builder eventStoreFactory(EventStoreFactory factory) {
      this.eventStoreFactory = factory;
      return this;
    }

    /**
     * Sets an event store factory that receives the builder's {@link EventStoreSettings} (type
     * registry, crypto engine, upcasters) so it can apply them when constructing the store. A
     * factory object constructed inside the lambda is not retained by the facade — see {@link
     * ConfiguredEventStoreFactory}'s javadoc for why, and for {@link
     * #eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)} when the factory needs
     * closing too; the constructed {@link EventStore} is closed by {@link StreamRune#close()} when
     * it is {@link AutoCloseable}.
     *
     * @param factory the factory that receives the builder's settings and creates the event store
     * @return this builder
     */
    public Builder eventStoreFactory(ConfiguredEventStoreFactory factory) {
      this.configuredEventStoreFactory = factory;
      return this;
    }

    /**
     * Sets a PROVIDER of the event store factory, receiving the builder's {@link
     * EventStoreSettings} (type registry, crypto engine, upcasters) so it can apply them when
     * building the factory. Unlike {@link #eventStoreFactory(ConfiguredEventStoreFactory)}, whose
     * lambda returns the constructed {@link EventStore} directly, this lambda returns the {@link
     * EventStoreFactory} itself — the facade calls {@link EventStoreFactory#create()} on it,
     * retains the factory, and closes it from {@link StreamRune#close()} when it is {@link
     * AutoCloseable}, exactly like {@link #eventStoreFactory(EventStoreFactory)}. This is the
     * primary way to combine builder-accumulated settings with a factory, and the one that cleans
     * up a factory owning resources (a pool it built, for instance). See {@link
     * ConfiguredEventStoreFactoryProvider}'s javadoc for an example.
     *
     * @param provider the provider of the event store factory
     * @return this builder
     */
    public Builder eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider provider) {
      this.configuredEventStoreFactoryProvider = provider;
      return this;
    }

    /**
     * Sets the event type registry the command bus names every event through, and, for a store
     * created via {@link #eventStoreFactory(ConfiguredEventStoreFactory)} or {@link
     * #eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)}, the one {@link
     * EventStoreSettings#typeRegistry()} hands to the store, so the store reads back every name the
     * bus writes. Use it for a registry built outside the facade, with aliases or {@code
     * SimpleEventTypeRegistry.Builder#registerSealed}, for example.
     *
     * <p>Required with a pre-built {@link #eventStore(EventStore)} or a plain {@link
     * #eventStoreFactory(EventStoreFactory)}: pass the registry that store reads with. Exclusive
     * with {@link #registerEventType(String, Class)} and {@link #registerStateType(String, Class)},
     * which accumulate a registry of the facade's own; {@link #build()} refuses both together.
     *
     * <p>With a decider registered, {@link #build()} asks the registry to name a class before it
     * creates an event store, and refuses a registry that answers {@link
     * EventTypeRegistry#eventTypeOf} with {@link UnsupportedOperationException}, as its default
     * does.
     *
     * @param eventTypeRegistry the registry; not {@code null}
     * @return this builder
     */
    public Builder eventTypeRegistry(EventTypeRegistry eventTypeRegistry) {
      this.eventTypeRegistry =
          Objects.requireNonNull(eventTypeRegistry, "eventTypeRegistry is required");
      return this;
    }

    /**
     * Registers an event type: the command bus stores events of {@code eventClass} under {@code
     * name}, and the event store reads {@code name} back as {@code eventClass}. Honored only when
     * the event store is created via {@link #eventStoreFactory(ConfiguredEventStoreFactory)} or
     * {@link #eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)} — {@link #build()}
     * throws otherwise, because the facade cannot inject the registry into a pre-built store — and
     * exclusive with {@link #eventTypeRegistry(EventTypeRegistry)}.
     *
     * @param name the name the event type is stored under
     * @param eventClass the event class
     * @return this builder
     */
    public Builder registerEventType(String name, Class<?> eventClass) {
      typeRegistryBuilder.registerEvent(name, eventClass);
      hasTypeRegistrations = true;
      return this;
    }

    /**
     * Registers a state type for snapshots. Honored only when the event store is created via {@link
     * #eventStoreFactory(ConfiguredEventStoreFactory)} or {@link
     * #eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)} — {@link #build()} throws
     * otherwise, because the facade cannot inject the registry into a pre-built store — and
     * exclusive with {@link #eventTypeRegistry(EventTypeRegistry)}.
     *
     * <p>A state type configures the facade's registry as an event type does: a facade with a
     * decider and state types only passes {@link #build()}, and its first command whose decider
     * returns an event is refused with {@code UnregisteredEventClassException} before anything is
     * written. Register the events with {@link #registerEventType(String, Class)} too.
     *
     * @param name the name the state type is stored under
     * @param stateClass the state class
     * @return this builder
     */
    public Builder registerStateType(String name, Class<?> stateClass) {
      typeRegistryBuilder.registerState(name, stateClass);
      hasTypeRegistrations = true;
      return this;
    }

    // ==================== Encryption & Upcasting ====================

    /**
     * Sets the crypto engine for encryption. Honored only when the event store is created via
     * {@link #eventStoreFactory(ConfiguredEventStoreFactory)} or {@link
     * #eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)} — {@link #build()} throws
     * otherwise, because the facade cannot retrofit encryption onto a pre-built store.
     *
     * @param cryptoEngine the crypto engine that encrypts the event fields
     * @return this builder
     */
    public Builder cryptoEngine(CryptoEngine cryptoEngine) {
      this.cryptoEngine = cryptoEngine;
      return this;
    }

    /**
     * Sets event upcasters for schema evolution. Honored only when the event store is created via
     * {@link #eventStoreFactory(ConfiguredEventStoreFactory)} or {@link
     * #eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)} — {@link #build()} throws
     * otherwise, because the facade cannot retrofit upcasting onto a pre-built store.
     *
     * @param upcasters the upcasters, empty for none; not {@code null}
     * @return this builder
     */
    public Builder upcasters(List<EventUpcaster> upcasters) {
      this.upcasters = Objects.requireNonNull(upcasters, "upcasters is required");
      return this;
    }

    // ==================== Command Processing ====================

    /**
     * Sets the aggregate locker for concurrency control.
     *
     * @param locker the aggregate locker
     * @return this builder
     */
    public Builder locker(AggregateLocker locker) {
      busBuilder.locker(locker);
      return this;
    }

    /**
     * Sets the retry policy for optimistic lock conflicts.
     *
     * @param retryPolicy the retry policy for an optimistic lock conflict
     * @return this builder
     */
    public Builder retryPolicy(RetryPolicy retryPolicy) {
      busBuilder.retryPolicy(retryPolicy);
      return this;
    }

    /**
     * Sets the snapshot policy.
     *
     * @param snapshotPolicy the snapshot policy
     * @return this builder
     */
    public Builder snapshotPolicy(SnapshotPolicy snapshotPolicy) {
      busBuilder.snapshotPolicy(snapshotPolicy);
      return this;
    }

    /**
     * The clock the command bus stamps each event's {@link
     * org.streamrune.core.EventMetadata#timestamp()} with ({@link
     * VirtualThreadCommandBus.Builder#clock}). Optional; defaults to {@link Clock#systemUTC()}. The
     * projection runners are built by the {@link #projectionRunnerFactory} or given to {@link
     * #projectionRunner}: pass the clock to their builders there.
     *
     * @param clock the clock; not {@code null}
     * @return this builder
     */
    public Builder clock(Clock clock) {
      busBuilder.clock(Objects.requireNonNull(clock, "clock is required"));
      return this;
    }

    /**
     * The {@link CommandInbox} the command bus executes keyed commands with ({@link
     * VirtualThreadCommandBus.Builder#commandInbox}): {@link StreamRune#execute(Command,
     * IdempotencyKey)} records each key in it and answers a repeated key with the recorded result.
     * A saga runner and the dead-letter retry runner need it, and {@link
     * StreamRune#supportsIdempotentExecution()} reports {@code true} only with it. Optional;
     * without it a keyed call is refused. The event store must store the inbox rows in the
     * transaction of the append (for PostgreSQL, a {@code PostgresCommandInbox} over the store's
     * {@code DataSource}).
     *
     * @param commandInbox the inbox; {@code null} removes it
     * @return this builder
     */
    public Builder commandInbox(CommandInbox commandInbox) {
      busBuilder.commandInbox(commandInbox);
      return this;
    }

    /**
     * Sets the command names the application chooses itself (see {@link
     * VirtualThreadCommandBus.Builder#commandNames}). Optional; cannot be combined with {@link
     * #commandTypeRegistry}.
     *
     * @param commandNames the command names of the application
     * @return this builder
     */
    public Builder commandNames(CommandNames commandNames) {
      busBuilder.commandNames(commandNames);
      return this;
    }

    /**
     * Sets the registry the command bus names every command through, in place of the one it derives
     * from the decider registrations (see {@link
     * VirtualThreadCommandBus.Builder#commandTypeRegistry}). Optional; cannot be combined with
     * {@link #commandNames}.
     *
     * @param commandTypeRegistry the command type registry
     * @return this builder
     */
    public Builder commandTypeRegistry(CommandTypeRegistry commandTypeRegistry) {
      busBuilder.commandTypeRegistry(commandTypeRegistry);
      return this;
    }

    /**
     * Sets the lock timeout for aggregate locking. Defaults to 5 seconds.
     *
     * @param lockTimeout the time to wait for an aggregate lock
     * @return this builder
     */
    public Builder lockTimeout(Duration lockTimeout) {
      busBuilder.lockTimeout(lockTimeout);
      return this;
    }

    /**
     * Sets the stripe count for the default striped locker. Defaults to 1024.
     *
     * @param stripeCount the number of stripes of the default striped locker
     * @return this builder
     */
    public Builder stripeCount(int stripeCount) {
      busBuilder.stripeCount(stripeCount);
      return this;
    }

    // ==================== Decider Registration ====================

    /**
     * Registers a decider for a command type under an aggregate type: the type names the streams
     * the decider's commands write to ({@code <type>:<id>}).
     *
     * @throws IllegalArgumentException at this call, before anything is stored or created, if
     *     {@code aggregateType} is outside {@link AggregateType#SYNTAX}, {@code commandType} is
     *     already registered, it overlaps a registered command type under a different aggregate
     *     type, {@code decider} is already registered under a different aggregate type, or any
     *     argument is null
     * @param <C> the command type
     * @param aggregateType the aggregate type the command type is registered under
     * @param commandType the command type
     * @param idExtractor the function that reads the aggregate id from a command
     * @param decider the decider of the command type
     * @return this builder
     */
    public <C extends Command> Builder register(
        AggregateType aggregateType,
        Class<C> commandType,
        Function<C, AggregateId> idExtractor,
        Decider<C, ?, ?> decider) {
      busBuilder.register(aggregateType, commandType, idExtractor, decider);
      return this;
    }

    // ==================== Projection Configuration ====================

    /**
     * Registers a projection to run via {@link #startProjections()}, with the delivery guarantee it
     * declares, on the runner's own checkpoints and processor. The runner the factory builds
     * validates the mode against its processor at {@code run()}. To name where the projection's
     * checkpoint lives instead, use {@link #registerProjection(ProjectionName, Projection,
     * ProjectionDeliveryMode, ReadModelStore)} or {@link #registerProjection(ProjectionName,
     * Projection, ProjectionDeliveryMode, CheckpointTarget)}.
     *
     * @deprecated build a {@link MultiProjectionRunner} beside the facade and register the
     *     projection there. It needs the event store: where a factory given to this builder creates
     *     it, create it yourself instead and pass it to both.
     * @param name the name of the projection
     * @param projection the projection to run
     * @param mode how the projection is delivered
     * @return this builder
     */
    @Deprecated(since = "1.1.0")
    public Builder registerProjection(
        ProjectionName name, Projection projection, ProjectionDeliveryMode mode) {
      return addProjection(name, projection, mode, null, ProjectionOptions.DEFAULT);
    }

    /**
     * Registers a projection whose read models live in {@code store}: its checkpoint is read from
     * and committed through {@link ReadModelStore#checkpointTarget()}, so a {@code
     * TRANSACTIONAL_LOCAL} projection's read-model writes and its checkpoint commit in one
     * transaction of that store. The store is the explicit declaration — nothing is looked up by
     * name — and the runner checks the mode against the store's processor, not its own. {@link
     * #startProjections()} calls {@link ProjectionRunner#run(ProjectionName, Projection,
     * ProjectionDeliveryMode, CheckpointTarget)}; a runner that cannot route a projection to a
     * target refuses it there (logged, by projection name), and never runs it on its own pair.
     *
     * @throws IllegalArgumentException if {@code name}, {@code mode} or {@code store} is {@code
     *     null}, or the projection exposes a {@link Projection#writeTarget()} that is not {@code
     *     store}'s repository (the declaration and the code disagree)
     * @deprecated build a {@link MultiProjectionRunner} beside the facade and register the
     *     projection there. It needs the event store: where a factory given to this builder creates
     *     it, create it yourself instead and pass it to both.
     * @param name the name of the projection
     * @param projection the projection to run
     * @param mode how the projection is delivered
     * @param store the read-model store that holds the checkpoint
     * @return this builder
     */
    @Deprecated(since = "1.1.0")
    public Builder registerProjection(
        ProjectionName name,
        Projection projection,
        ProjectionDeliveryMode mode,
        ReadModelStore store) {
      if (name == null) {
        throw new IllegalArgumentException("name is required");
      }
      if (store == null) {
        throw new IllegalArgumentException(
            "store is required for projection '" + LogSanitizer.sanitizeForLog(name.value()) + "'");
      }
      if (projection != null
          && projection
              .writeTarget()
              .map(
                  target ->
                      !target
                          .writeTargetIdentity()
                          .equals(store.repository().writeTargetIdentity()))
              .orElse(false)) {
        throw new IllegalArgumentException(
            "projection '"
                + LogSanitizer.sanitizeForLog(name.value())
                + "' is registered on read-model store '"
                + LogSanitizer.sanitizeForLog(store.name())
                + "', but its writeTarget() is not that store's repository: the declaration and"
                + " the code disagree. Register it on the store its writeTarget() belongs to, or"
                + " make the projection write to store.repository().");
      }
      return addProjection(
          name, projection, mode, store.checkpointTarget(), ProjectionOptions.DEFAULT);
    }

    /**
     * Registers a projection whose checkpoint is read from and committed through {@code target} —
     * typically the event store's subscription checkpoint ({@link
     * org.streamrune.core.projection.OffsetStore#subscriptionCheckpoint()}) for an {@code
     * AT_LEAST_ONCE_IDEMPOTENT} projection that keeps its read models outside any read-model store.
     * The target is the explicit declaration; the runner checks the mode against its processor.
     * Routing at {@link #startProjections()} works as for {@link
     * #registerProjection(ProjectionName, Projection, ProjectionDeliveryMode, ReadModelStore)}.
     *
     * @throws IllegalArgumentException if {@code name}, {@code mode} or {@code target} is {@code
     *     null}
     * @deprecated build a {@link MultiProjectionRunner} beside the facade and register the
     *     projection there. It needs the event store: where a factory given to this builder creates
     *     it, create it yourself instead and pass it to both.
     * @param name the name of the projection
     * @param projection the projection to run
     * @param mode how the projection is delivered
     * @param target the checkpoint target
     * @return this builder
     */
    @Deprecated(since = "1.1.0")
    public Builder registerProjection(
        ProjectionName name,
        Projection projection,
        ProjectionDeliveryMode mode,
        CheckpointTarget target) {
      if (name == null) {
        throw new IllegalArgumentException("name is required");
      }
      if (target == null) {
        throw new IllegalArgumentException(
            "target is required for projection '"
                + LogSanitizer.sanitizeForLog(name.value())
                + "'");
      }
      return addProjection(name, projection, mode, target, ProjectionOptions.DEFAULT);
    }

    /**
     * Registers a projection with settings of its own: its start position, its batch size and its
     * fetch size. {@link #startProjections()} calls {@link ProjectionRunner#run(ProjectionName,
     * Projection, ProjectionDeliveryMode, CheckpointTarget, ProjectionOptions)}; a runner that does
     * not know the options refuses the projection there (logged, by projection name).
     *
     * <p>It is for an application of {@code 1.0.0} that keeps the facade's projections and has to
     * state a start. Like them it needs a projection runner and {@link #startProjections()}, which
     * are deprecated; a new application registers the projection on a {@link MultiProjectionRunner}
     * built beside the facade.
     *
     * @param name unique projection name
     * @param projection the projection
     * @param mode the delivery guarantee this projection declares
     * @param target the checkpoints of this projection, a {@link ReadModelStore#checkpointTarget()}
     *     for one whose read models live in that store; {@code null} for the runner's own pair
     * @param options the settings; {@code null} states nothing
     * @return this builder
     * @throws IllegalArgumentException if {@code name} or {@code mode} is {@code null}
     */
    public Builder registerProjection(
        ProjectionName name,
        Projection projection,
        ProjectionDeliveryMode mode,
        CheckpointTarget target,
        ProjectionOptions options) {
      return addProjection(name, projection, mode, target, options);
    }

    private Builder addProjection(
        ProjectionName name,
        Projection projection,
        ProjectionDeliveryMode mode,
        CheckpointTarget target,
        ProjectionOptions options) {
      if (name == null) {
        throw new IllegalArgumentException("name is required");
      }
      if (mode == null) {
        throw new IllegalArgumentException(
            "deliveryMode is required for projection '"
                + LogSanitizer.sanitizeForLog(name.value())
                + "'");
      }
      projections.add(
          new ProjectionRegistration(
              name,
              projection,
              mode,
              target,
              options == null ? ProjectionOptions.DEFAULT : options));
      return this;
    }

    /**
     * Sets the projection runner to use. Mutually exclusive with projectionRunnerFactory().
     *
     * @deprecated build a {@link MultiProjectionRunner} beside the facade and register the
     *     projections there. It needs the event store: where a factory given to this builder
     *     creates it, create it yourself instead and pass it to both.
     * @param runner the projection runner
     * @return this builder
     */
    @Deprecated(since = "1.1.0")
    public Builder projectionRunner(ProjectionRunner runner) {
      this.projectionRunner = runner;
      return this;
    }

    /**
     * Sets a factory that creates the projection runner from the built event store and the
     * configured {@link #subscriptionConfig(SubscriptionConfig)}. Mutually exclusive with {@link
     * #projectionRunner(ProjectionRunner)}. Example — each registration names where its checkpoint
     * lives, so the runners need no pair of their own:
     *
     * <pre>{@code
     * ReadModelStore readModels =
     *     PostgresReadModelStore.create("postgres", dataSource, objectMapper, true, true);
     * OffsetStore subscriptionCheckpoints = new PostgresOffsetStore(dataSource);
     *
     * StreamRune.builder()
     *     // ...
     *     .projectionRunnerFactory((store, config) ->
     *         ContinuousProjectionRunner.builder()
     *             .eventStore(store)
     *             .subscriptionConfig(config)
     *             .build())
     *     // Read models and checkpoint commit in one transaction of the read-model store.
     *     .registerProjection(
     *         ORDER_SUMMARY,
     *         new OrderSummaryProjection(readModels.repository()),
     *         ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
     *         readModels)
     *     // An idempotent side effect: its position lives in the event store's subscription
     *     // checkpoint.
     *     .registerProjection(
     *         WELCOME_MAIL,
     *         welcomeMailer,
     *         ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
     *         subscriptionCheckpoints.subscriptionCheckpoint())
     *     .build();
     * }</pre>
     *
     * <p><b>One instance PER registration.</b> The factory is invoked once for EACH {@link
     * #registerProjection}-ed projection, and {@link #startProjections()} pairs each registration
     * with its own runner instance, each on its own thread — so a plain {@link
     * ContinuousProjectionRunner}, as in the example above (which owns exactly one projection's
     * lifecycle per instance), works correctly with any number of registrations: each gets a fresh
     * instance rather than being asked to multiplex a shared one. {@link #stopProjections()} closes
     * every {@link AutoCloseable} instance the factory produced. Supply a {@link ProjectionRunner}
     * capable of multiplexing distinct projection names itself only if you want to share ONE
     * instance across registrations yourself — via {@link #projectionRunner(ProjectionRunner)}, not
     * this method.
     *
     * @deprecated build a {@link MultiProjectionRunner} beside the facade and register the
     *     projections there. It needs the event store: where a factory given to this builder
     *     creates it, create it yourself instead and pass it to both.
     * @param factory the factory that creates the projection runner
     * @return this builder
     */
    @Deprecated(since = "1.1.0")
    public Builder projectionRunnerFactory(ProjectionRunnerFactory factory) {
      this.projectionRunnerFactory = factory;
      return this;
    }

    /**
     * Sets the subscription config for live projections. Honored only when the projection runner is
     * created via {@link #projectionRunnerFactory(ProjectionRunnerFactory)} — {@link #build()}
     * throws otherwise, because the facade cannot inject the config into a pre-built runner.
     *
     * @deprecated give it to {@link MultiProjectionRunner.Builder#subscriptionConfig} of a runner
     *     built beside the facade.
     * @param config the subscription configuration
     * @return this builder
     */
    @Deprecated(since = "1.1.0")
    public Builder subscriptionConfig(SubscriptionConfig config) {
      this.subscriptionConfig = config;
      this.subscriptionConfigSet = true;
      return this;
    }

    /**
     * Sets the Jackson ObjectMapper that serializes a command when the bus dead-letters it.
     * Required when deadLetterQueue is configured. A command type that can be dead-lettered must
     * round-trip through it, because the dead-letter retry runner rebuilds the command from that
     * JSON on replay (a {@code record} does by default; see {@link Command}).
     *
     * @param objectMapper the object mapper that serializes a dead-lettered command
     * @return this builder
     */
    public Builder objectMapper(ObjectMapper objectMapper) {
      busBuilder.objectMapper(objectMapper);
      return this;
    }

    /**
     * Sets the dead letter queue for failed commands. When a command exhausts all retry attempts,
     * it is published here before the exception propagates.
     *
     * @param deadLetterQueue the queue that receives the failed commands
     * @return this builder
     */
    public Builder deadLetterQueue(DeadLetterQueue deadLetterQueue) {
      busBuilder.deadLetterQueue(deadLetterQueue);
      return this;
    }

    /**
     * Sets the metrics collector. If not set, metrics are not recorded. Use {@code
     * org.streamrune.integration.MicrometerStreamRuneMetrics} for Micrometer-backed metrics.
     *
     * @param metrics the metrics collector
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      busBuilder.metrics(metrics);
      return this;
    }

    /**
     * Adds command interceptors for cross-cutting concerns (audit logging, rate limiting, etc.).
     * Repeated calls accumulate: interceptors from every call (either overload) run in the order
     * they were added — a later call never silently replaces earlier ones.
     *
     * @param interceptors the interceptors to add
     * @return this builder
     */
    public Builder interceptors(List<CommandInterceptor> interceptors) {
      busBuilder.interceptors(interceptors);
      return this;
    }

    /**
     * Adds command interceptors. Convenience varargs overload; repeated calls accumulate — see
     * {@link #interceptors(List)}.
     *
     * @param interceptors the interceptors to add
     * @return this builder
     */
    public Builder interceptors(CommandInterceptor... interceptors) {
      busBuilder.interceptors(List.of(interceptors));
      return this;
    }

    /**
     * The tracing StreamRune emits its spans through (default {@link StreamRuneTracing#NOOP}, which
     * traces nothing). It reaches everything this builder builds: the command bus starts the span
     * {@code command/{CommandType}} and its default locker the span {@code lock/acquire} (see
     * {@link VirtualThreadCommandBus.Builder#tracing}), and every projection registered with {@link
     * #registerProjection} is decorated with a {@link TracingProjectionDecorator} when the {@link
     * TracingArea#PROJECTION} area is on. A projection runner the application builds, or its {@link
     * ProjectionRunnerFactory} builds, takes the tracing on its own builder; a runner given the
     * same tracing does not decorate a projection twice. A store built from {@link
     * EventStoreSettings} receives it as {@link EventStoreSettings#tracing()}: hand it to the store
     * ({@code PostgresEventStoreFactory.tracing(settings.tracing())}). So do a locker, an outbox
     * poller and a saga runner the application builds: {@code PgAdvisoryLocker.traced}, {@link
     * OutboxPoller.Builder#tracing}, {@link SagaRunner.Builder#tracing}.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      busBuilder.tracing(tracing);
      return this;
    }

    /**
     * Sets a wrapper applied to tasks spawned by {@code executeAsync} on the underlying command
     * bus. Invoked on the submitting thread, so it can capture thread-bound caller context (e.g.
     * the current OpenTelemetry context) that does not cross {@code Thread.start()}. See {@link
     * VirtualThreadCommandBus.Builder#asyncTaskWrapper(UnaryOperator)}.
     *
     * @param asyncTaskWrapper the wrapper applied to each task
     * @return this builder
     */
    public Builder asyncTaskWrapper(UnaryOperator<Runnable> asyncTaskWrapper) {
      busBuilder.asyncTaskWrapper(asyncTaskWrapper);
      return this;
    }

    /**
     * Sets where the underlying command bus takes the caller's request context from for a command
     * dispatched on a thread where {@link StreamRuneContext#CURRENT} is not bound. See {@link
     * VirtualThreadCommandBus.Builder#unboundRequestContext(java.util.function.Supplier)}.
     *
     * @param unboundRequestContext the source; {@code null} removes it
     * @return this builder
     */
    public Builder unboundRequestContext(
        java.util.function.Supplier<StreamRuneContext.RequestContext> unboundRequestContext) {
      busBuilder.unboundRequestContext(unboundRequestContext);
      return this;
    }

    /**
     * Builds the StreamRune instance.
     *
     * @throws IllegalStateException if no event store source is configured, if more than one is
     *     configured, if a configured setting (cryptoEngine, upcasters, registerEventType /
     *     registerStateType, subscriptionConfig) cannot be honored, if the event type registry is
     *     configured both by eventTypeRegistry(...) and by registerEventType / registerStateType,
     *     if a pre-built store or a plain EventStoreFactory comes without eventTypeRegistry(...),
     *     if a decider is registered and no event type registry is configured (neither
     *     eventTypeRegistry(...) nor a registerEventType / registerStateType call), or if
     *     registerProjection(...) was called but no projectionRunner(...) /
     *     projectionRunnerFactory(...) is configured to run it — the builder fails loudly instead
     *     of silently discarding it; or if a registered command type declares
     *     {@code @RequireRole}/{@code @RequirePermission} and no {@link
     *     AnnotationAuthorizationInterceptor} is among the interceptors, or if a decider is
     *     registered and the registry given to eventTypeRegistry(...) answers {@link
     *     EventTypeRegistry#eventTypeOf} with {@link UnsupportedOperationException}, or if the
     *     command names cannot be resolved (see {@link
     *     VirtualThreadCommandBus.Builder#commandTypeRegistry} and {@link
     *     VirtualThreadCommandBus.Builder#commandNames}), all of which are refused before any event
     *     store is created
     * @return the StreamRune instance
     */
    public StreamRune build() {
      // The tracing meets the metrics here: one guard, bound once, for everything the facade
      // builds — the bus and its locker, the event store, the projections.
      tracing = GuardedTracing.of(tracing, metrics);
      busBuilder.tracing(tracing);
      busBuilder.requireAuthorizationEnforcement();
      busBuilder.resolveCommandTypes();
      if (eventTypeRegistry != null && busBuilder.hasDeciders()) {
        VirtualThreadCommandBus.Builder.requireRegistryNamesEvents(eventTypeRegistry);
      }
      ResolvedEventStore resolvedEventStore = resolveEventStore();
      EventStore eventStore = resolvedEventStore.store();
      ResolvedProjectionRunners runners = null;
      try {
        busBuilder.eventStore(eventStore);
        busBuilder.eventTypeRegistry(resolvedEventStore.eventTypes());
        runners = resolveProjectionRunners(eventStore);
        return new StreamRune(
            busBuilder.build(),
            tracedProjections(),
            runners.shared(),
            runners.perRegistration(),
            resolvedEventStore.created(),
            resolvedEventStore.retainedFactory());
      } catch (RuntimeException refused) {
        // No facade owns what this build created: nobody else can reach it to close it. In the
        // order of close(). A factory or a runner the application built stays its owner's.
        RuntimeException closing =
            runners == null ? null : closeAll(runners.perRegistration(), null);
        closing = closeIsolated(resolvedEventStore.created(), "event store", closing);
        if (configuredEventStoreFactoryProvider != null) {
          closing =
              closeIsolated(resolvedEventStore.retainedFactory(), "event store factory", closing);
        }
        suppress(refused, closing);
        throw refused;
      }
    }

    /** Closes every runner that can be closed; the first failure carries the later ones. */
    private static RuntimeException closeAll(
        List<ProjectionRunner> runners, RuntimeException failure) {
      if (runners == null) {
        return failure;
      }
      RuntimeException first = failure;
      for (ProjectionRunner runner : runners) {
        if (runner instanceof AutoCloseable closeable) {
          first = closeIsolated(closeable, "projection runner", first);
        }
      }
      return first;
    }

    private static void suppress(RuntimeException refused, RuntimeException closing) {
      if (closing != null && closing != refused) {
        refused.addSuppressed(closing);
      }
    }

    /** The registered projections, each decorated with the projection span when traced. */
    private List<ProjectionRegistration> tracedProjections() {
      return projections.stream()
          .map(
              reg ->
                  new ProjectionRegistration(
                      reg.name(),
                      TracingProjectionDecorator.traced(reg.name(), reg.projection(), tracing),
                      reg.deliveryMode(),
                      reg.target(),
                      reg.options()))
          .toList();
    }

    /**
     * {@code created} is the store when the facade created it from a factory and it is {@link
     * AutoCloseable}; {@code null} for a pre-built {@link #eventStore(EventStore)}, which stays its
     * owner's. {@code retainedFactory} is the {@link AutoCloseable} {@link EventStoreFactory}
     * {@link StreamRune#close()} must close — from the plain {@link
     * #eventStoreFactory(EventStoreFactory)} form, or the one {@link
     * #eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider)} produced. {@code null} for a
     * pre-built {@link #eventStore(EventStore)} or the settings-lambda {@link
     * #eventStoreFactory(ConfiguredEventStoreFactory)} form, which the facade never sees a factory
     * object for at all (see that interface's javadoc).
     */
    private record ResolvedEventStore(
        EventStore store,
        AutoCloseable created,
        AutoCloseable retainedFactory,
        EventTypeRegistry eventTypes) {

      /** A store the facade created from a factory: closed with the facade when it can be. */
      static ResolvedEventStore created(
          EventStore store, AutoCloseable retainedFactory, EventTypeRegistry eventTypes) {
        return new ResolvedEventStore(
            store,
            store instanceof AutoCloseable closeable ? closeable : null,
            retainedFactory,
            eventTypes);
      }
    }

    private ResolvedEventStore resolveEventStore() {
      int sources = 0;
      if (busBuilder.eventStore() != null) {
        sources++;
      }
      if (eventStoreFactory != null) {
        sources++;
      }
      if (configuredEventStoreFactory != null) {
        sources++;
      }
      if (configuredEventStoreFactoryProvider != null) {
        sources++;
      }
      if (sources == 0) {
        throw new IllegalStateException(
            "Either eventStoreFactory or eventStore must be configured. "
                + "Use eventStoreFactory() with a PostgresEventStoreFactory or InMemoryEventStoreFactory.");
      }
      if (sources > 1) {
        throw new IllegalStateException(
            "Exactly one event store source must be configured, but multiple were set. "
                + "Configure only one of eventStore(...), eventStoreFactory(EventStoreFactory), "
                + "eventStoreFactory(ConfiguredEventStoreFactory) or "
                + "eventStoreFactoryProvider(ConfiguredEventStoreFactoryProvider).");
      }

      if (configuredEventStoreFactoryProvider != null) {
        // Unlike ConfiguredEventStoreFactory below, this form's lambda returns the FACTORY,
        // not the store — call create() on it ourselves, and retain the factory (closed exactly
        // like the plain eventStoreFactory(EventStoreFactory) form) so builder-accumulated
        // settings and automatic cleanup are not mutually exclusive.
        EventTypeRegistry eventTypes = settingsEventTypes();
        var settings = new EventStoreSettings(eventTypes, cryptoEngine, upcasters, tracing);
        EventStoreFactory factory = configuredEventStoreFactoryProvider.create(settings);
        if (factory == null) {
          throw new IllegalStateException("ConfiguredEventStoreFactoryProvider returned null");
        }
        AutoCloseable retained = factory instanceof AutoCloseable closeable ? closeable : null;
        EventStore store;
        try {
          store = factory.create();
          if (store == null) {
            throw new IllegalStateException("EventStoreFactory returned null");
          }
        } catch (RuntimeException refused) {
          suppress(refused, closeIsolated(retained, "event store factory", null));
          throw refused;
        }
        return ResolvedEventStore.created(store, retained, eventTypes);
      }

      if (configuredEventStoreFactory != null) {
        EventTypeRegistry eventTypes = settingsEventTypes();
        var settings = new EventStoreSettings(eventTypes, cryptoEngine, upcasters, tracing);
        EventStore store = configuredEventStoreFactory.create(settings);
        if (store == null) {
          throw new IllegalStateException("ConfiguredEventStoreFactory returned null");
        }
        return ResolvedEventStore.created(store, null, eventTypes);
      }

      // Pre-built store or no-settings factory: the facade cannot thread these settings into the
      // store, so refuse to discard them silently.
      requireNotConfigured(
          cryptoEngine != null,
          "cryptoEngine",
          "configure the engine on the store itself (e.g. PostgresEventStoreFactory.cryptoEngine(...))");
      requireNotConfigured(
          upcasters != null,
          "upcasters",
          "configure the upcasters on the store itself (e.g. PostgresEventStoreFactory.upcasters(...))");
      requireNotConfigured(
          hasTypeRegistrations,
          "registerEventType/registerStateType",
          "pass the registry to the store itself (e.g. new PostgresEventStoreFactory(dataSource,"
              + " typeRegistry)) and to eventTypeRegistry(...)");
      if (eventTypeRegistry == null) {
        throw new IllegalStateException(
            "eventTypeRegistry(...) is required with eventStore(...) or"
                + " eventStoreFactory(EventStoreFactory): the command bus names every event"
                + " through it, and the facade cannot read the store's own. Pass the registry the"
                + " store reads with.");
      }

      if (eventStoreFactory != null) {
        // Retain the plain EventStoreFactory (not the settings-threaded
        // ConfiguredEventStoreFactory — see its javadoc) for close() to release, when it is itself
        // AutoCloseable (a factory that owns resources, such as a pool it built).
        AutoCloseable retained =
            eventStoreFactory instanceof AutoCloseable closeable ? closeable : null;
        return ResolvedEventStore.created(eventStoreFactory.create(), retained, eventTypeRegistry);
      }
      return new ResolvedEventStore(busBuilder.eventStore(), null, null, eventTypeRegistry);
    }

    /**
     * The one registry a settings-receiving factory and the command bus share, built once: the one
     * given to {@link #eventTypeRegistry(EventTypeRegistry)}, otherwise the one {@link
     * #registerEventType} / {@link #registerStateType} accumulated.
     */
    private EventTypeRegistry settingsEventTypes() {
      if (eventTypeRegistry != null) {
        if (hasTypeRegistrations) {
          throw new IllegalStateException(
              "The event type registry is configured twice, by eventTypeRegistry(...) and by"
                  + " registerEventType/registerStateType. Configure one: register the types on"
                  + " the registry given to eventTypeRegistry(...), or leave it out.");
        }
        return eventTypeRegistry;
      }
      if (!hasTypeRegistrations && busBuilder.hasDeciders()) {
        throw new IllegalStateException(
            "A decider is registered and no event type is: the command bus names every event a"
                + " decider returns through the event type registry. Configure it with"
                + " eventTypeRegistry(...) or registerEventType(...).");
      }
      return typeRegistryBuilder.build();
    }

    /**
     * {@code shared} is set for the single-instance {@link #projectionRunner} form (used for every
     * registration — the caller's own responsibility to supply a multiplexing-capable runner for
     * more than one registration); {@code perRegistration} is set for the {@link
     * #projectionRunnerFactory} form (one distinct instance per registration, same order/size as
     * {@code projections}). Exactly one of the two is non-null, mirroring {@link
     * #resolveProjectionRunners}'s mutual exclusion.
     */
    private record ResolvedProjectionRunners(
        ProjectionRunner shared, List<ProjectionRunner> perRegistration) {}

    private ResolvedProjectionRunners resolveProjectionRunners(EventStore eventStore) {
      if (projectionRunner != null && projectionRunnerFactory != null) {
        throw new IllegalStateException(
            "Only one of projectionRunner(...) and projectionRunnerFactory(...) may be configured.");
      }
      if (projectionRunnerFactory != null) {
        // One factory call per registration, so a one-projection-per-instance runner (e.g.
        // ContinuousProjectionRunner) gets its OWN instance per registered projection instead of
        // being asked to multiplex — a factory invoked once, its single instance reused for every
        // registration, would make registration #2 (and any later one) always hit that runner's own
        // "already running" guard and never run. At least ONE call regardless of registration
        // count, so build() still eagerly validates the factory (null-check below) and threads
        // eventStore/subscriptionConfig into it even with zero registrations — that lone result is
        // simply never paired with a registration to run, and is still closed like any other on
        // stopProjections()/close().
        int runnerCount = Math.max(1, projections.size());
        List<ProjectionRunner> perRegistration = new ArrayList<>(runnerCount);
        try {
          for (int i = 0; i < runnerCount; i++) {
            ProjectionRunner runner =
                projectionRunnerFactory.create(eventStore, subscriptionConfig);
            if (runner == null) {
              throw new IllegalStateException("ProjectionRunnerFactory returned null");
            }
            perRegistration.add(runner);
          }
        } catch (RuntimeException refused) {
          suppress(refused, closeAll(perRegistration, null));
          throw refused;
        }
        return new ResolvedProjectionRunners(null, perRegistration);
      }
      if (subscriptionConfigSet) {
        throw new IllegalStateException(
            "subscriptionConfig was configured but cannot be honored: the facade only threads it "
                + "into projection runners it constructs. Build a MultiProjectionRunner "
                + "beside the facade and give it the config "
                + "(MultiProjectionRunner.builder().subscriptionConfig(...)).");
      }
      if (projectionRunner == null && !projections.isEmpty()) {
        throw new IllegalStateException(
            "registerProjection(...) registered "
                + projections.size()
                + " projection(s), but no projection runner is configured: startProjections() "
                + "would silently do nothing and the registered projection(s) would never run, "
                + "leaving their read models permanently stale. Register them on a "
                + "MultiProjectionRunner built beside the facade over the same event store, and "
                + "call its start().");
      }
      return new ResolvedProjectionRunners(projectionRunner, null);
    }

    private static void requireNotConfigured(boolean configured, String setting, String guidance) {
      if (configured) {
        throw new IllegalStateException(
            setting
                + " was configured but cannot be honored: the facade only threads it into event "
                + "stores it constructs. Use eventStoreFactory(ConfiguredEventStoreFactory) and "
                + "apply the setting from EventStoreSettings when constructing the store, or "
                + guidance
                + ".");
      }
    }
  }

  /** A registered projection; {@code target} is {@code null} on the runner's own pair. */
  private record ProjectionRegistration(
      ProjectionName name,
      Projection projection,
      ProjectionDeliveryMode deliveryMode,
      CheckpointTarget target,
      ProjectionOptions options) {}
}
