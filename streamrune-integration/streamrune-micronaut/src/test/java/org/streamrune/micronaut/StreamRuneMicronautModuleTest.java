package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.QueryBus;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UserRoleResolver;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditStore;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.StreamRuneBackend;
import org.streamrune.core.gdpr.SubjectDataCollector;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.postgres.PostgresOutboxStore;
import org.streamrune.runtime.AuditingQueryBus;
import org.streamrune.runtime.CacheInvalidator;
import org.streamrune.runtime.CachingQueryBus;
import org.streamrune.runtime.CachingUserRoleResolver;
import org.streamrune.runtime.SimpleQueryBus;
import org.streamrune.runtime.UnboundRequestContextQueryBus;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.runtime.gdpr.ExportSubjectDataService;
import org.streamrune.runtime.gdpr.ForgetSubjectService;
import org.streamrune.test.InMemoryCryptoEngine;

/** Tests for {@link StreamRuneMicronautModule}. */
class StreamRuneMicronautModuleTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(FailingEvent.class)
          .registerEvent(PiiEvent.class)
          .registerEvent(RegistryTestEvent.class)
          .registerState("FailingState", FailingState.class)
          .registerState("PiiState", PiiState.class)
          .registerState("RegistryTestState", RegistryTestState.class)
          .build();

  /** Properties stating that the application stores no snapshots (the forget's opt-out). */
  private static final StreamRuneMicronautProperties NO_SNAPSHOTS = noSnapshots();

  private static StreamRuneMicronautProperties noSnapshots() {
    try (var ctx =
        io.micronaut.context.ApplicationContext.run(
            java.util.Map.of("streamrune.gdpr.snapshot-purge", "none"))) {
      return ctx.getBean(StreamRuneMicronautProperties.class);
    }
  }

  @Test
  void virtualThreadCommandBus_refusesADeciderWithoutAnEventTypeRegistry() {
    var module = new StreamRuneMicronautModule();
    var registrations =
        List.<org.streamrune.runtime.DeciderRegistration<?, ?, ?>>of(
            new org.streamrune.runtime.DeciderRegistration<>(
                org.streamrune.core.types.AggregateType.of("pii"),
                PiiCommand.class,
                cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                new PiiDecider()));

    var ex =
        assertThrows(
            IllegalStateException.class, () -> busWith(module, null, registrations).close());
    assertEquals(
        org.streamrune.integration.EventTypeRegistryWiringMessages.noRegistry(1), ex.getMessage());
  }

  @Test
  void virtualThreadCommandBus_withoutDecidersOrRegistry_isBuilt() {
    var module = new StreamRuneMicronautModule();
    try (VirtualThreadCommandBus bus = busWith(module, null, List.of())) {
      assertNotNull(bus);
    }
  }

  private static VirtualThreadCommandBus busWith(
      StreamRuneMicronautModule module,
      EventTypeRegistry registry,
      List<org.streamrune.runtime.DeciderRegistration<?, ?, ?>> registrations) {
    return module.virtualThreadCommandBus(
        mock(EventStore.class),
        registry,
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null),
        StreamRuneMicronautProperties.withDefaults(),
        null, // no application SnapshotPolicy bean
        List.of(),
        registrations,
        List.of(),
        null,
        null,
        null,
        false,
        org.streamrune.core.tracing.StreamRuneTracing.NOOP,
        List.of(),
        List.of());
  }

  @Test
  void aggregateLockerBuiltFromProperties() {
    var module = new StreamRuneMicronautModule();
    AggregateLocker locker =
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);
    assertNotNull(locker);
  }

  @Test
  void virtualThreadCommandBusBuilt() {
    var module = new StreamRuneMicronautModule();
    EventStore eventStore = mock(EventStore.class);
    AggregateLocker locker =
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);

    VirtualThreadCommandBus bus =
        module.virtualThreadCommandBus(
            eventStore,
            TYPES,
            locker,
            StreamRuneMicronautProperties.withDefaults(),
            null, // no application SnapshotPolicy bean
            List.of(),
            List.of(),
            List.of(),
            null,
            null,
            null,
            false,
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            List.of(),
            List.of());
    assertNotNull(bus);
    bus.close();
  }

  /**
   * Fail-fast proof: the command bus factory must reject a registered command type carrying an
   * {@code @Encrypted} field when no {@link org.streamrune.core.crypto.CryptoEngine} bean is
   * present, naming the offending command class — otherwise that PII would be dead-lettered as
   * plaintext.
   */
  @Test
  void virtualThreadCommandBusFailsFast_whenEncryptedCommandHasNoCryptoEngine() {
    var module = new StreamRuneMicronautModule();
    EventStore eventStore = mock(EventStore.class);
    AggregateLocker locker =
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);
    var registrations =
        List.<org.streamrune.runtime.DeciderRegistration<?, ?, ?>>of(
            new org.streamrune.runtime.DeciderRegistration<>(
                org.streamrune.core.types.AggregateType.of("pii"),
                PiiCommand.class,
                cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                new PiiDecider()));

    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                module.virtualThreadCommandBus(
                    eventStore,
                    TYPES,
                    locker,
                    StreamRuneMicronautProperties.withDefaults(),
                    null, // no application SnapshotPolicy bean
                    List.of(),
                    registrations,
                    List.of(),
                    null,
                    null,
                    null,
                    false,
                    org.streamrune.core.tracing.StreamRuneTracing.NOOP,
                    List.of(),
                    List.of()));
    assertTrue(ex.getMessage().contains("PiiCommand"), ex.getMessage());
    assertTrue(ex.getMessage().contains("email"), ex.getMessage());
  }

  /**
   * Companion to {@link #virtualThreadCommandBusFailsFast_whenEncryptedCommandHasNoCryptoEngine}:
   * the identical wiring WITH a {@link org.streamrune.core.crypto.CryptoEngine} bean builds
   * cleanly.
   */
  @Test
  void virtualThreadCommandBusBuilds_whenEncryptedCommandHasCryptoEngine() {
    var module = new StreamRuneMicronautModule();
    EventStore eventStore = mock(EventStore.class);
    AggregateLocker locker =
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);
    var registrations =
        List.<org.streamrune.runtime.DeciderRegistration<?, ?, ?>>of(
            new org.streamrune.runtime.DeciderRegistration<>(
                org.streamrune.core.types.AggregateType.of("pii"),
                PiiCommand.class,
                cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                new PiiDecider()));

    var bus =
        module.virtualThreadCommandBus(
            eventStore,
            TYPES,
            locker,
            StreamRuneMicronautProperties.withDefaults(),
            null, // no application SnapshotPolicy bean
            List.of(),
            registrations,
            List.of(new InMemoryCryptoEngine()),
            null,
            null,
            null,
            false,
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            List.of(),
            List.of());
    assertNotNull(bus);
    bus.close();
  }

  @Test
  void virtualThreadCommandBusRejectsMultipleCryptoEngines() {
    var module = new StreamRuneMicronautModule();
    EventStore eventStore = mock(EventStore.class);
    AggregateLocker locker =
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);
    assertThrows(
        IllegalStateException.class,
        () ->
            module.virtualThreadCommandBus(
                eventStore,
                TYPES,
                locker,
                StreamRuneMicronautProperties.withDefaults(),
                null, // no application SnapshotPolicy bean
                List.of(),
                List.of(),
                List.of(new InMemoryCryptoEngine(), new InMemoryCryptoEngine()),
                null,
                null,
                null,
                false,
                org.streamrune.core.tracing.StreamRuneTracing.NOOP,
                List.of(),
                List.of()));
  }

  /**
   * Two registrations of one command type are refused by the factory itself, with the registration
   * rule's message — a second registration never silently replaces the first.
   */
  @Test
  void virtualThreadCommandBus_refusesTwoRegistrationsOfOneCommandType() {
    var module = new StreamRuneMicronautModule();
    var type = org.streamrune.core.types.AggregateType.of("pii");
    var registrations =
        List.<org.streamrune.runtime.DeciderRegistration<?, ?, ?>>of(
            new org.streamrune.runtime.DeciderRegistration<>(
                type,
                PiiCommand.class,
                cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                new PiiDecider()),
            new org.streamrune.runtime.DeciderRegistration<>(
                type,
                PiiCommand.class,
                cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                new PiiDecider()));

    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                module.virtualThreadCommandBus(
                    mock(EventStore.class),
                    TYPES,
                    module.aggregateLocker(
                        StreamRuneMicronautProperties.withDefaults(),
                        org.streamrune.core.tracing.StreamRuneTracing.NOOP,
                        null),
                    StreamRuneMicronautProperties.withDefaults(),
                    null, // no application SnapshotPolicy bean
                    List.of(),
                    registrations,
                    List.of(new InMemoryCryptoEngine()),
                    null,
                    null,
                    null,
                    false,
                    org.streamrune.core.tracing.StreamRuneTracing.NOOP,
                    List.of(),
                    List.of()));
    assertTrue(
        ex.getMessage().contains("is already registered (aggregate type 'pii')"), ex.getMessage());
    assertTrue(ex.getMessage().contains(PiiCommand.class.getName()), ex.getMessage());
  }

  /**
   * The AUTO-CONFIGURED command bus must publish a failed command to a resolvable {@link
   * org.streamrune.core.DeadLetterQueue} THROUGH THE BUS (not written directly), mirroring Spring's
   * {@code
   * DeadLetterWiringAutoConfigurationTest#commandBusPublishesFailedCommandsToDeadLetterQueue}. A
   * decider that throws a non-domain {@link IllegalStateException} exhausts retries; the produced
   * bus must dead-letter the command exactly once AND record the DLQ-published meter — proving both
   * the DeadLetterQueue and StreamRuneMetrics wiring. Before the fix the factory never called
   * {@code .deadLetterQueue()}/{@code .metrics()}, so the entry vanished and the meter NOOPed, so
   * this test fails against the unwired factory.
   */
  @Test
  void commandBusPublishesFailedCommandToDeadLetterQueue() {
    var module = new StreamRuneMicronautModule();
    var dlq = new org.streamrune.test.InMemoryDeadLetterQueue();
    var metrics = new CountingMetrics();
    var eventStore = new org.streamrune.test.InMemoryEventStore(TYPES);
    var locker =
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);
    var registrations =
        List.<org.streamrune.runtime.DeciderRegistration<?, ?, ?>>of(
            new org.streamrune.runtime.DeciderRegistration<>(
                org.streamrune.core.types.AggregateType.of("failing"),
                FailingCommand.class,
                cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                new FailingDecider()));

    var bus =
        module.virtualThreadCommandBus(
            eventStore,
            TYPES,
            locker,
            StreamRuneMicronautProperties.withDefaults(),
            null, // no application SnapshotPolicy bean
            List.of(),
            registrations,
            List.of(), // no CryptoEngine
            null, // no CommandInbox
            dlq,
            metrics,
            false,
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            List.of(),
            List.of());

    var command = new FailingCommand("agg-1");
    assertThrows(RuntimeException.class, () -> bus.execute(command));

    assertEquals(
        1, dlq.all().size(), "exactly one DLQ entry must be published through the auto-wired bus");
    // The DLQ stores the command's registered name: by default its simple class name.
    assertEquals("FailingCommand", dlq.all().getFirst().commandType());
    assertEquals(
        1,
        metrics.dlqPublished.get(),
        "the command-bus DLQ-published meter must be wired (not NOOP)");
    bus.close();
  }

  /**
   * The module's command bus answers a keyed command that fails again under its key by the retry
   * runner's rules, read from the same {@code streamrune.dead-letter.max-retries} and {@code
   * streamrune.inbox.retention-max-age}: an entry whose replays exhausted their attempts, and one
   * first received longer ago than the inbox window, are answered as awaiting an operator, and no
   * second entry is stored.
   */
  @Test
  void commandBusAnswersAReSendByTheRetryRunnersPolicyAndInboxWindow() {
    StreamRuneMicronautProperties properties;
    try (var ctx =
        io.micronaut.context.ApplicationContext.run(
            java.util.Map.of("streamrune.dead-letter.max-retries", "1"))) {
      properties = ctx.getBean(StreamRuneMicronautProperties.class);
    }
    var module = new StreamRuneMicronautModule();
    var dlq = new org.streamrune.test.InMemoryDeadLetterQueue();
    var key = org.streamrune.core.types.IdempotencyKey.of("op-wired");
    dlq.publish(failedEntry("cmd-exhausted", "agg-exhausted", key, java.time.Instant.now()));
    dlq.updateAttempts(
        org.streamrune.core.types.CommandId.of("cmd-exhausted"), 1, java.time.Instant.now());
    dlq.publish(
        failedEntry(
            "cmd-stale",
            "agg-stale",
            key,
            java.time.Instant.now().minus(java.time.Duration.ofDays(8))));
    dlq.publish(failedEntry("cmd-fresh", "agg-fresh", key, java.time.Instant.now()));
    var inbox = new org.streamrune.test.InMemoryCommandInbox();
    var bus =
        module.virtualThreadCommandBus(
            new org.streamrune.test.InMemoryEventStore(TYPES).withCommandInbox(inbox),
            TYPES,
            module.aggregateLocker(
                properties, org.streamrune.core.tracing.StreamRuneTracing.NOOP, null),
            properties,
            null,
            List.of(),
            List.of(
                new org.streamrune.runtime.DeciderRegistration<>(
                    org.streamrune.core.types.AggregateType.of("failing"),
                    FailingCommand.class,
                    cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                    new FailingDecider())),
            List.of(),
            inbox,
            dlq,
            null,
            false,
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            List.of(),
            List.of());

    assertEquals(
        org.streamrune.runtime.CommandDeadLetteredException.PendingOutcome.AWAITING_OPERATOR,
        reSent(bus, "agg-exhausted", key).pendingOutcome());
    assertEquals(
        org.streamrune.runtime.CommandDeadLetteredException.PendingOutcome.AWAITING_OPERATOR,
        reSent(bus, "agg-stale", key).pendingOutcome());
    assertEquals(
        org.streamrune.runtime.CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY,
        reSent(bus, "agg-fresh", key).pendingOutcome());
    assertEquals(3, dlq.all().size(), "a re-send stores no second entry");
    bus.close();
  }

  private static org.streamrune.runtime.CommandDeadLetteredException reSent(
      org.streamrune.runtime.VirtualThreadCommandBus bus,
      String id,
      org.streamrune.core.types.IdempotencyKey key) {
    return assertThrows(
        org.streamrune.runtime.CommandDeadLetteredException.class,
        () -> bus.execute(new FailingCommand(id), key));
  }

  private static org.streamrune.core.DeadLetterQueue.DeadLetterPublishRequest failedEntry(
      String commandId,
      String aggregateId,
      org.streamrune.core.types.IdempotencyKey key,
      java.time.Instant at) {
    return new org.streamrune.core.DeadLetterQueue.DeadLetterPublishRequest(
        "{}",
        FailingCommand.class.getSimpleName(),
        org.streamrune.core.types.CommandId.of(commandId),
        org.streamrune.core.types.StreamId.of(
            org.streamrune.core.types.AggregateType.of("failing"),
            org.streamrune.core.types.AggregateId.of(aggregateId)),
        IllegalStateException.class.getName(),
        "boom",
        1,
        at,
        null,
        null,
        null,
        key);
  }

  record FailingCommand(String id) implements org.streamrune.core.Command {}

  record FailingState() implements org.streamrune.core.AggregateState {}

  record FailingEvent() implements org.streamrune.core.DomainEvent {}

  static class FailingDecider
      implements org.streamrune.core.Decider<FailingCommand, FailingState, FailingEvent> {
    @Override
    public FailingState initialState() {
      return new FailingState();
    }

    @Override
    public List<FailingEvent> decide(FailingCommand command, FailingState state) {
      throw new IllegalStateException("boom");
    }

    @Override
    public FailingState evolve(FailingState state, FailingEvent event) {
      return state;
    }
  }

  /**
   * Records the DLQ-published meter so a test can prove {@code .metrics()} was wired (not NOOP).
   */
  static final class CountingMetrics implements org.streamrune.core.StreamRuneMetrics {
    final java.util.concurrent.atomic.AtomicInteger dlqPublished =
        new java.util.concurrent.atomic.AtomicInteger();

    @Override
    public void recordDeadLetterPublished(String commandType) {
      dlqPublished.incrementAndGet();
    }
  }

  record PiiCommand(String id, @org.streamrune.core.crypto.Encrypted(subjectId = "id") String email)
      implements org.streamrune.core.Command {}

  record PiiState() implements org.streamrune.core.AggregateState {}

  record PiiEvent() implements org.streamrune.core.DomainEvent {}

  static class PiiDecider implements org.streamrune.core.Decider<PiiCommand, PiiState, PiiEvent> {
    @Override
    public PiiState initialState() {
      return new PiiState();
    }

    @Override
    public List<PiiEvent> decide(PiiCommand command, PiiState state) {
      return List.of();
    }

    @Override
    public PiiState evolve(PiiState state, PiiEvent event) {
      return state;
    }
  }

  @Test
  void postgresEventStoreFactoryBuilt() {
    var module = new StreamRuneMicronautModule();
    EventStoreFactory factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(),
            null,
            null,
            null,
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void shouldProduceQueryBus() {
    var module = new StreamRuneMicronautModule();
    QueryBus bus = module.simpleQueryBus(null);
    assertNotNull(bus);
    assertInstanceOf(org.streamrune.runtime.SimpleQueryBus.class, bus);
  }

  @Test
  void eventStoreDelegatesToFactory() {
    var module = new StreamRuneMicronautModule();
    EventStoreFactory factory = mock(EventStoreFactory.class);
    EventStore stub = mock(EventStore.class);
    when(factory.create()).thenReturn(stub);

    EventStore result = module.eventStore(factory);
    assertSame(stub, result);
    verify(factory).create();
  }

  @Test
  void authorizationInterceptorCreated_whenPolicyProvided() {
    var module = new StreamRuneMicronautModule();
    org.streamrune.core.CommandAuthorizationPolicy policy =
        org.streamrune.core.CommandAuthorizationPolicy.allowAll();

    var interceptor = module.authorizationCommandInterceptor(policy);

    assertNotNull(interceptor);
    assertInstanceOf(org.streamrune.runtime.AuthorizationCommandInterceptor.class, interceptor);
  }

  @Test
  void auditStoreCreated_whenDataSourceProvided() {
    var module = new StreamRuneMicronautModule();
    var store = module.auditStore(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(store);
    assertInstanceOf(org.streamrune.postgres.PostgresAuditStore.class, store);
  }

  @Test
  void auditCommandInterceptorCreated_whenStoreProvided() {
    var module = new StreamRuneMicronautModule();
    org.streamrune.core.audit.AuditStore store = mock(org.streamrune.core.audit.AuditStore.class);

    var interceptor = module.auditCommandInterceptor(store);

    assertNotNull(interceptor);
    assertInstanceOf(org.streamrune.runtime.AuditCommandInterceptor.class, interceptor);
  }

  @Test
  void micronautSecurityUserRoleResolverCreated_whenSecurityServiceProvided() {
    var module = new StreamRuneMicronautModule();
    io.micronaut.security.utils.SecurityService securityService =
        mock(io.micronaut.security.utils.SecurityService.class);

    var resolver = module.micronautSecurityUserRoleResolver(securityService);

    assertNotNull(resolver);
    assertInstanceOf(MicronautSecurityUserRoleResolver.class, resolver);
  }

  @Test
  void annotationAuthorizationInterceptorCreated_whenResolverProvided() {
    var module = new StreamRuneMicronautModule();
    org.streamrune.core.UserRoleResolver resolver =
        mock(org.streamrune.core.UserRoleResolver.class);

    var interceptor = module.annotationAuthorizationInterceptor(resolver);

    assertNotNull(interceptor);
    assertInstanceOf(org.streamrune.runtime.AnnotationAuthorizationInterceptor.class, interceptor);
  }

  @Test
  void forgetSubjectServiceCreated_withoutAuditStore() {
    var module = new StreamRuneMicronautModule();
    ForgetSubjectService service =
        module.forgetSubjectService(
            new InMemoryCryptoEngine(), null, List.of(), null, null, NO_SNAPSHOTS);
    assertNotNull(service);
  }

  @Test
  void forgetSubjectServiceCreated_withAuditStore() {
    var module = new StreamRuneMicronautModule();
    AuditStore auditStore = mock(AuditStore.class);
    ForgetSubjectService service =
        module.forgetSubjectService(
            new InMemoryCryptoEngine(), auditStore, List.of(), null, null, NO_SNAPSHOTS);
    assertNotNull(service);
    service.forget(SubjectId.of("user-1"), UserId.of("admin"));
    verify(auditStore, Mockito.atLeastOnce()).save(any(AuditEntry.class));
  }

  @Test
  void forgetSubjectService_auditsAReinstateBesideTheForgetItReverses() {
    var module = new StreamRuneMicronautModule();
    AuditStore auditStore = mock(AuditStore.class);
    ForgetSubjectService service =
        module.forgetSubjectService(
            new InMemoryCryptoEngine(), auditStore, List.of(), null, null, NO_SNAPSHOTS);

    service.forget(SubjectId.of("user-1"), UserId.of("dpo"));
    service.reinstate(SubjectId.of("user-1"), UserId.of("dpo"));

    var captor = org.mockito.ArgumentCaptor.forClass(AuditEntry.class);
    verify(auditStore, times(2)).save(captor.capture());
    assertEquals(
        List.of("GDPR_FORGET", "GDPR_REINSTATE"),
        captor.getAllValues().stream().map(AuditEntry::commandType).toList());
  }

  @Test
  void exportSubjectDataServiceCreated_withoutAuditStore() {
    var module = new StreamRuneMicronautModule();
    SubjectDataCollector collector = mock(SubjectDataCollector.class);
    ExportSubjectDataService service = module.exportSubjectDataService(List.of(collector), null);
    assertNotNull(service);
  }

  @Test
  void exportSubjectDataServiceCreated_withAuditStore() {
    var module = new StreamRuneMicronautModule();
    SubjectDataCollector collector =
        new SubjectDataCollector() {
          @Override
          public String name() {
            return "profile";
          }

          @Override
          public Object collect(SubjectId subjectId) {
            return Map.of();
          }
        };
    AuditStore auditStore = mock(AuditStore.class);
    ExportSubjectDataService service =
        module.exportSubjectDataService(List.of(collector), auditStore);
    assertNotNull(service);
    service.export(SubjectId.of("user-1"), UserId.of("admin"));
    verify(auditStore, Mockito.atLeastOnce()).save(any(AuditEntry.class));
  }

  @Test
  void postgresEventStoreFactoryWiresAuditStore_whenPresent() {
    var module = new StreamRuneMicronautModule();
    var auditStore = new org.streamrune.postgres.PostgresEventAuditStore(mock(DataSource.class));
    EventStoreFactory factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(),
            auditStore,
            null,
            null,
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void circuitBreakerCommandInterceptorBuilt() {
    var module = new StreamRuneMicronautModule();
    var interceptor =
        module.circuitBreakerCommandInterceptor(StreamRuneMicronautProperties.withDefaults());
    assertNotNull(interceptor);
  }

  @Test
  void sseEventPublisherBuilt() {
    var module = new StreamRuneMicronautModule();
    assertNotNull(module.sseEventPublisher());
  }

  @Test
  void beanValidationInterceptor_buildsDefaultValidator_whenNoBean() {
    var module = new StreamRuneMicronautModule();
    try {
      // With a JSR-380 provider on the classpath the fallback builds a real validator.
      var interceptor = module.beanValidationInterceptor(null);
      assertNotNull(interceptor);
    } catch (jakarta.validation.ValidationException e) {
      // Without a provider the fallback fails loudly instead of silently skipping validation.
      assertNotNull(e.getMessage());
    }
  }

  @Test
  void beanValidationInterceptorBuilt_withValidator() {
    var module = new StreamRuneMicronautModule();
    var interceptor = module.beanValidationInterceptor(mock(jakarta.validation.Validator.class));
    assertNotNull(interceptor);
  }

  @Test
  void cachingQueryBusBuilt() {
    var module = new StreamRuneMicronautModule();
    var bus = module.cachingQueryBus(new SimpleQueryBus(), null, null);
    assertNotNull(bus);
    assertInstanceOf(CachingQueryBus.class, bus);
  }

  @Test
  void cacheInvalidatorBuilt() {
    var module = new StreamRuneMicronautModule();
    var bus = CachingQueryBus.builder().delegate(new SimpleQueryBus()).build();
    CacheInvalidator invalidator = module.cacheInvalidator(bus);
    assertNotNull(invalidator);
  }

  @Test
  void queryBus_withCachingAndAudit() {
    var module = new StreamRuneMicronautModule();
    var simpleBus = new SimpleQueryBus();
    var cachingBus = CachingQueryBus.builder().delegate(simpleBus).build();
    AuditStore auditStore = mock(AuditStore.class);

    QueryBus result = module.queryBus(simpleBus, cachingBus, auditStore);
    assertInstanceOf(
        AuditingQueryBus.class,
        assertInstanceOf(UnboundRequestContextQueryBus.class, result).delegate());
  }

  @Test
  void queryBus_withoutCachingOrAudit() {
    var module = new StreamRuneMicronautModule();
    var simpleBus = new SimpleQueryBus();

    QueryBus result = module.queryBus(simpleBus, null, null);
    assertSame(simpleBus, assertInstanceOf(UnboundRequestContextQueryBus.class, result).delegate());
  }

  @Test
  void queryBus_withAuditOnly() {
    var module = new StreamRuneMicronautModule();
    var simpleBus = new SimpleQueryBus();
    AuditStore auditStore = mock(AuditStore.class);

    QueryBus result = module.queryBus(simpleBus, null, auditStore);
    assertInstanceOf(
        AuditingQueryBus.class,
        assertInstanceOf(UnboundRequestContextQueryBus.class, result).delegate());
  }

  @Test
  void queryBus_withCachingOnly() {
    var module = new StreamRuneMicronautModule();
    var simpleBus = new SimpleQueryBus();
    var cachingBus = CachingQueryBus.builder().delegate(simpleBus).build();

    QueryBus result = module.queryBus(simpleBus, cachingBus, null);
    assertSame(
        cachingBus, assertInstanceOf(UnboundRequestContextQueryBus.class, result).delegate());
  }

  @Test
  void postgresEventAuditStoreBuilt() {
    var module = new StreamRuneMicronautModule();
    var store = module.postgresEventAuditStore(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(store);
  }

  @Test
  void postgresEventAuditQueryBuilt() {
    var module = new StreamRuneMicronautModule();
    var query = module.postgresEventAuditQuery(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(query);
  }

  @Test
  void postgresProjectionDeadLetterStoreBuilt() {
    var module = new StreamRuneMicronautModule();
    var store =
        module.postgresProjectionDeadLetterStore(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(store);
  }

  @Test
  void postgresProjectionDeadLetterStore_backsOffWhenAUserStoreExists() throws Exception {
    // The default projection DLQ store must declare
    // @Requires(missingBeans = ProjectionDeadLetterStore) so a user-supplied store cleanly REPLACES
    // it. Without it, the user store AND the framework default both register; ProjectionFactory's
    // List<ProjectionDeadLetterStore> collection injection exposes BOTH, and resolveSingleDlq
    // hard-fails boot with "Multiple ProjectionDeadLetterStore" — and its @Primary
    // remediation advice cannot reduce a collection-injected List. @Secondary alone does not filter
    // collection injection. Spring uses @ConditionalOnMissingBean and Quarkus @DefaultBean; this
    // restores that parity on Micronaut.
    var m =
        StreamRuneMicronautModule.class.getDeclaredMethod(
            "postgresProjectionDeadLetterStore", BackendStores.class);
    boolean guarded =
        java.util.Arrays.stream(
                m.getAnnotationsByType(io.micronaut.context.annotation.Requires.class))
            .anyMatch(
                r ->
                    java.util.Arrays.asList(r.missingBeans())
                        .contains(org.streamrune.core.projection.ProjectionDeadLetterStore.class));
    assertTrue(
        guarded,
        "the default projection DLQ store must @Requires(missingBeans = ProjectionDeadLetterStore)"
            + " so a user-supplied store replaces it instead of both registering");
  }

  @Test
  void sagaStoreBuilt() {
    var module = new StreamRuneMicronautModule();
    var store = module.sagaStore(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(store);
  }

  @Test
  void sagaStoreWiresCryptoEngine_whenPresent() throws Exception {
    var module = new StreamRuneMicronautModule();
    var crypto = new InMemoryCryptoEngine();

    var store = module.sagaStore(TestBackends.stores(mock(DataSource.class), crypto));

    assertNotNull(store);
    var field = store.getClass().getDeclaredField("objectMapper");
    field.setAccessible(true);
    var mapper = (ObjectMapper) field.get(store);
    assertTrue(mapper.getRegisteredModuleIds().contains("CryptoShreddingModule"));
  }

  @Test
  void sagaStoreMapperIsCryptoBlind_whenNoCryptoEngine() throws Exception {
    var module = new StreamRuneMicronautModule();

    var store = module.sagaStore(TestBackends.stores(mock(DataSource.class)));

    assertNotNull(store);
    var field = store.getClass().getDeclaredField("objectMapper");
    field.setAccessible(true);
    var mapper = (ObjectMapper) field.get(store);
    assertFalse(mapper.getRegisteredModuleIds().contains("CryptoShreddingModule"));
  }

  // The default read-model store's mapper wiring (CryptoShreddingModule with a CryptoEngine,
  // crypto-blind without) needs a real database to create the store on:
  // MicronautReadModelStoreWiringTest.

  @Test
  void projectionRepository_isTheRepositoryOfTheStoreNamedPostgres() {
    var module = new StreamRuneMicronautModule();
    var postgres = new org.streamrune.test.InMemoryProjectionRepository();
    var other = new org.streamrune.test.InMemoryProjectionRepository();
    var context = storesContext(memoryStore("other", other), memoryStore("postgres", postgres));

    assertSame(
        postgres,
        module.projectionRepository(
            module.readModelStores(context, new org.streamrune.postgres.PostgresBackend())));
  }

  @Test
  void projectionRepository_withoutAStoreNamedPostgres_failsNamingTheStores() {
    var module = new StreamRuneMicronautModule();
    var context =
        storesContext(
            memoryStore("memory", new org.streamrune.test.InMemoryProjectionRepository()));

    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                module.projectionRepository(
                    module.readModelStores(
                        context, new org.streamrune.postgres.PostgresBackend())));
    assertTrue(
        ex.getMessage().contains("No read-model store is named 'postgres'"), ex.getMessage());
    assertTrue(ex.getMessage().contains("'memory'"), ex.getMessage());
  }

  @Test
  void subscriptionCheckpoint_ofAPostgresOffsetStore_isFencedOnItsDataSource() throws Exception {
    var module = new StreamRuneMicronautModule();
    var dataSource = mock(DataSource.class);
    var offsetStore = new org.streamrune.postgres.PostgresOffsetStore(dataSource);

    var target = module.subscriptionCheckpoint(offsetStore);

    assertEquals(org.streamrune.core.projection.OffsetStore.SUBSCRIPTION_CHECKPOINT, target.name());
    assertSame(offsetStore, target.checkpoints());
    var processor =
        assertInstanceOf(
            org.streamrune.postgres.PostgresSubscriptionCheckpointProcessor.class,
            target.processor());
    var field = processor.getClass().getDeclaredField("dataSource");
    field.setAccessible(true);
    assertSame(dataSource, field.get(processor), "the processor commits where the store reads");
  }

  @Test
  void subscriptionCheckpoint_ofAnotherOffsetStore_isItWithTheNonatomicProcessor() {
    var module = new StreamRuneMicronautModule();
    var offsetStore = new org.streamrune.test.InMemoryOffsetStore();

    var target = module.subscriptionCheckpoint(offsetStore);

    assertEquals(org.streamrune.core.projection.OffsetStore.SUBSCRIPTION_CHECKPOINT, target.name());
    assertSame(offsetStore, target.checkpoints());
    assertSame(
        org.streamrune.core.projection.AtomicBatchProcessor.nonAtomicAtLeastOnce(),
        target.processor());
  }

  private static org.streamrune.core.projection.ReadModelStore memoryStore(
      String name, org.streamrune.test.InMemoryProjectionRepository repo) {
    return org.streamrune.core.projection.ReadModelStore.of(name, repo, repo, repo);
  }

  /** A context holding the application's {@code stores} and no default store. */
  private static io.micronaut.context.BeanContext storesContext(
      org.streamrune.core.projection.ReadModelStore... stores) {
    var context = mock(io.micronaut.context.BeanContext.class);
    when(context.getBeansOfType(
            org.mockito.ArgumentMatchers.eq(org.streamrune.core.projection.ReadModelStore.class),
            org.mockito.ArgumentMatchers
                .<io.micronaut.context.Qualifier<org.streamrune.core.projection.ReadModelStore>>
                    any()))
        .thenReturn(List.of(stores));
    when(context.findBean(
            org.mockito.ArgumentMatchers.eq(org.streamrune.core.projection.ReadModelStore.class),
            org.mockito.ArgumentMatchers
                .<io.micronaut.context.Qualifier<org.streamrune.core.projection.ReadModelStore>>
                    any()))
        .thenReturn(java.util.Optional.empty());
    return context;
  }

  @Test
  void complianceReportQueryBuilt() {
    var module = new StreamRuneMicronautModule();
    var query = module.complianceReportQuery(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(query);
  }

  @Test
  void commandAuditQueryBuilt() {
    var module = new StreamRuneMicronautModule();
    var query = module.commandAuditQuery(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(query);
    assertInstanceOf(org.streamrune.postgres.PostgresCommandAuditQuery.class, query);
  }

  @Test
  void offsetStoreDefaultsToPostgres_whenDataSourceProvided() {
    var module = new StreamRuneMicronautModule();
    var offsetStore = module.offsetStore(TestBackends.stores(mock(DataSource.class)));
    assertNotNull(offsetStore);
    assertInstanceOf(org.streamrune.postgres.PostgresOffsetStore.class, offsetStore);
  }

  @Test
  void subscriptionHealthContributorBuilt() {
    var module = new StreamRuneMicronautModule();
    var contributor =
        module.subscriptionHealthContributor(
            mock(EventStore.class),
            mock(org.streamrune.core.projection.OffsetStore.class),
            null,
            2_500L);
    assertNotNull(contributor);
    assertEquals(2_500L, contributor.lagThreshold());
  }

  /**
   * Upcaster beans reach the store through the event store factory; the module publishes no chain
   * bean of its own, whose type is not part of the public API.
   */
  @Test
  void noBeanMethodPublishesAnUpcasterChain() {
    assertEquals(
        List.of(),
        java.util.Arrays.stream(StreamRuneMicronautModule.class.getMethods())
            .filter(m -> m.getReturnType() == org.streamrune.core.upcasting.UpcasterChain.class)
            .map(java.lang.reflect.Method::getName)
            .toList());
  }

  @Test
  void annotationAuthorizationInterceptorUsesRawResolver_notWrappedInCaching() {
    // The resolver must be used AS-IS, never auto-wrapped in CachingUserRoleResolver
    // — a cache hit (keyed only by UserId) would skip the delegate and bypass its fail-closed
    // principal-match check. Mirrors Spring's deliberate non-wrap.
    var module = new StreamRuneMicronautModule();
    var raw = mock(UserRoleResolver.class);
    var interceptor = module.annotationAuthorizationInterceptor(raw);
    assertNotNull(interceptor);
    var wired = getField(interceptor, "resolver");
    assertSame(raw, wired, "the interceptor must use the raw resolver, not a wrapped copy");
    assertFalse(
        wired instanceof CachingUserRoleResolver,
        "the resolver must NOT be auto-wrapped in CachingUserRoleResolver (cross-principal bypass)");
  }

  @Test
  void annotationAuthorizationInterceptorUsesExplicitCachingResolverAsIs() {
    // Opt-in caching: an application that explicitly provides a CachingUserRoleResolver (a
    // pure-function resolver by the app's own choice) gets it used verbatim, not double-wrapped.
    var module = new StreamRuneMicronautModule();
    var cachedResolver = new CachingUserRoleResolver(mock(UserRoleResolver.class));
    var interceptor = module.annotationAuthorizationInterceptor(cachedResolver);
    assertNotNull(interceptor);
    assertSame(cachedResolver, getField(interceptor, "resolver"));
  }

  @Test
  void resolverIsNotCached_soPrincipalMatchAlwaysReRuns() {
    // Behavior proof: the auto-configured resolver must re-invoke the delegate on
    // EVERY call. A CachingUserRoleResolver wrap (keyed only by UserId) would serve one principal's
    // cached authorities to a different caller presenting the same X-User-Id header within the TTL.
    // The ambient authenticated principal is simulated with a mutable ref; the resolver fail-closes
    // unless the requested userId matches it.
    var module = new StreamRuneMicronautModule();
    var ambientPrincipal = new java.util.concurrent.atomic.AtomicReference<String>();
    UserRoleResolver ambient =
        userId ->
            userId != null && userId.value().equals(ambientPrincipal.get())
                ? new org.streamrune.core.UserAuthority(
                    java.util.Set.of("ADMIN"), java.util.Set.of())
                : org.streamrune.core.UserAuthority.EMPTY;

    var interceptor = module.annotationAuthorizationInterceptor(ambient);
    var resolver = (UserRoleResolver) getField(interceptor, "resolver");

    // Alice legitimately authenticated, header X-User-Id=alice -> receives her roles.
    ambientPrincipal.set("alice");
    assertTrue(
        resolver.resolve(UserId.of("alice")).hasRole("ADMIN"),
        "the legitimately-authenticated principal must receive their roles");

    // Bob authenticated, spoofs X-User-Id=alice within the TTL -> must get EMPTY (delegate
    // re-runs).
    ambientPrincipal.set("bob");
    assertFalse(
        resolver.resolve(UserId.of("alice")).hasRole("ADMIN"),
        "a CachingUserRoleResolver wrap would serve Alice's cached roles to Bob — cross-principal"
            + " authorization bypass");
  }

  // micrometerStreamRuneMetrics requires MeterRegistry on test classpath — tested via integration

  @Test
  void deadLetterRetryRunnerBuilt() {
    var module = new StreamRuneMicronautModule();
    var runner =
        module.deadLetterRetryRunner(
            mock(org.streamrune.core.DeadLetterQueue.class),
            mock(org.streamrune.core.CommandBus.class),
            List.of(),
            List.of(),
            List.of(org.streamrune.core.SimpleCommandTypeRegistry.builder().build()),
            null,
            null,
            null,
            StreamRuneMicronautProperties.withDefaults());
    assertNotNull(runner);
    // No leadership bean (null) -> the runner defaults to NOOP (always leader = single-instance).
    var leadership = getField(runner, "leadership");
    assertSame(
        org.streamrune.core.subscription.SubscriptionLeadership.NOOP,
        leadership,
        "with no leadership bean the DLQ runner must default to SubscriptionLeadership.NOOP");
  }

  @Test
  void deadLetterRetryRunnerReceivesLeadership_whenBeanPresent() {
    // Wiring proof: a non-null SubscriptionLeadership bean must be threaded into the DLQ retry
    // runner so only the leader replica polls/retries. Mirrors how the projection factory threads
    // the same bean into projection runners.
    var module = new StreamRuneMicronautModule();
    var leadership = org.streamrune.core.subscription.SubscriptionLeadership.NOOP;
    var runner =
        module.deadLetterRetryRunner(
            mock(org.streamrune.core.DeadLetterQueue.class),
            mock(org.streamrune.core.CommandBus.class),
            List.of(),
            List.of(),
            List.of(org.streamrune.core.SimpleCommandTypeRegistry.builder().build()),
            leadership,
            null,
            null,
            StreamRuneMicronautProperties.withDefaults());
    assertNotNull(runner);
    assertSame(
        leadership,
        getField(runner, "leadership"),
        "the DLQ runner must receive the injected SubscriptionLeadership bean");
  }

  @Test
  void deadLetterRetryRunnerRejectsMultipleCryptoEngines() {
    var module = new StreamRuneMicronautModule();
    var engines =
        List.of(
            (org.streamrune.core.crypto.CryptoEngine)
                new org.streamrune.test.InMemoryCryptoEngine(),
            new org.streamrune.test.InMemoryCryptoEngine());
    assertThrows(
        IllegalStateException.class,
        () ->
            module.deadLetterRetryRunner(
                mock(org.streamrune.core.DeadLetterQueue.class),
                mock(org.streamrune.core.CommandBus.class),
                engines,
                List.of(),
                List.of(org.streamrune.core.SimpleCommandTypeRegistry.builder().build()),
                null,
                null,
                null,
                StreamRuneMicronautProperties.withDefaults()));
  }

  @Test
  void deadLetterRetryRunnerWiresCryptoEngine_whenPresent() throws Exception {
    var module = new StreamRuneMicronautModule();
    var crypto = new org.streamrune.test.InMemoryCryptoEngine();

    var runner =
        module.deadLetterRetryRunner(
            mock(org.streamrune.core.DeadLetterQueue.class),
            mock(org.streamrune.core.CommandBus.class),
            List.of(crypto),
            List.of(),
            List.of(org.streamrune.core.SimpleCommandTypeRegistry.builder().build()),
            null,
            null,
            null,
            StreamRuneMicronautProperties.withDefaults());

    assertNotNull(runner);
    var field = runner.getClass().getDeclaredField("objectMapper");
    field.setAccessible(true);
    var mapper = (ObjectMapper) field.get(runner);
    assertTrue(mapper.getRegisteredModuleIds().contains("CryptoShreddingModule"));
    runner.close();
  }

  @Test
  void deadLetterRetryRunnerMapperIsCryptoBlind_whenNoCryptoEngine() throws Exception {
    var module = new StreamRuneMicronautModule();

    var runner =
        module.deadLetterRetryRunner(
            mock(org.streamrune.core.DeadLetterQueue.class),
            mock(org.streamrune.core.CommandBus.class),
            List.of(),
            List.of(),
            List.of(org.streamrune.core.SimpleCommandTypeRegistry.builder().build()),
            null,
            null,
            null,
            StreamRuneMicronautProperties.withDefaults());

    assertNotNull(runner);
    var field = runner.getClass().getDeclaredField("objectMapper");
    field.setAccessible(true);
    var mapper = (ObjectMapper) field.get(runner);
    assertFalse(mapper.getRegisteredModuleIds().contains("CryptoShreddingModule"));
    runner.close();
  }

  /**
   * Reproduces the "empty commandTypeRegistry" defect: the auto-configured {@link
   * org.streamrune.runtime.DeadLetterRetryRunner} must resolve a DLQ entry's command type using the
   * SAME {@link org.streamrune.runtime.DeciderRegistration} instances the auto-configured command
   * bus already consumes. A DLQ entry is published directly (bypassing the bus) keyed exactly the
   * way {@code VirtualThreadCommandBus.publishToDeadLetterQueue} keys it — {@code
   * command.getClass().getName()} — then a single on-demand {@code retry(CommandId)} is invoked on
   * the factory's runner. Before the fix, the runner's command-type registry is empty, so the entry
   * is "unknown command type" and only its failed-attempt count is bumped — the decider never runs
   * and the entry survives. After the fix, the registry is populated from the injected {@link
   * org.streamrune.runtime.DeciderRegistration}, so the command resolves, the decider actually
   * executes, and the entry is discarded on success.
   */
  @Test
  void deadLetterRetryRunnerIsBuiltWithTheConfiguredUnkeyedReplayAndInboxWindow() throws Exception {
    var module = new StreamRuneMicronautModule();
    var defaults = StreamRuneMicronautProperties.withDefaults();
    var bus =
        module.virtualThreadCommandBus(
            new org.streamrune.test.InMemoryEventStore(TYPES),
            TYPES,
            module.aggregateLocker(
                defaults, org.streamrune.core.tracing.StreamRuneTracing.NOOP, null),
            defaults,
            null,
            List.of(),
            List.of(),
            List.of(),
            null,
            null,
            null,
            false,
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            List.of(),
            List.of());
    var dlq = new org.streamrune.test.InMemoryDeadLetterQueue();

    var byDefault =
        module.deadLetterRetryRunner(
            dlq, bus, List.of(), List.of(), List.of(), null, null, null, defaults);
    assertEquals(
        org.streamrune.core.DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY,
        byDefault.policy().unkeyedReplay());
    assertEquals(java.time.Duration.ofDays(7), byDefault.inboxRetentionMaxAge());

    var configured =
        MicronautPropertiesTestSupport.with(
            MicronautPropertiesTestSupport.with(defaults, "deadLetterUnkeyedReplay", "automatic"),
            "inboxRetentionMaxAge",
            java.time.Duration.ofDays(14));
    var custom =
        module.deadLetterRetryRunner(
            dlq, bus, List.of(), List.of(), List.of(), null, null, null, configured);
    assertEquals(
        org.streamrune.core.DeadLetterRetryPolicy.UnkeyedReplay.AUTOMATIC,
        custom.policy().unkeyedReplay());
    assertEquals(java.time.Duration.ofDays(14), custom.inboxRetentionMaxAge());
  }

  @Test
  void theRetryRunnerOverAnotherBusReadsTheRegistryBeanElseTheCommandBusBeans() {
    var busTypes = org.streamrune.core.SimpleCommandTypeRegistry.builder().build();
    var bus = mock(VirtualThreadCommandBus.class);
    when(bus.commandTypes()).thenReturn(busTypes);
    var declared = org.streamrune.core.SimpleCommandTypeRegistry.builder().build();
    var decorator = mock(org.streamrune.core.CommandBus.class);

    // The runner reads a VirtualThreadCommandBus itself.
    assertNull(StreamRuneMicronautModule.replayRegistry(bus, List.of(bus), List.of(declared)));
    assertSame(
        declared,
        StreamRuneMicronautModule.replayRegistry(decorator, List.of(bus), List.of(declared)));
    assertSame(
        busTypes, StreamRuneMicronautModule.replayRegistry(decorator, List.of(bus), List.of()));
    // Several buses and no registry bean, or neither: the start is refused with what to declare.
    assertEquals(
        org.streamrune.integration.CommandNamesWiring.replayRegistryAmbiguous(
            decorator.getClass(), 2),
        assertThrows(
                IllegalStateException.class,
                () ->
                    StreamRuneMicronautModule.replayRegistry(
                        decorator, List.of(bus, bus), List.of()))
            .getMessage());
    assertEquals(
        org.streamrune.integration.CommandNamesWiring.noReplayRegistry(decorator.getClass()),
        assertThrows(
                IllegalStateException.class,
                () -> StreamRuneMicronautModule.replayRegistry(decorator, List.of(), List.of()))
            .getMessage());
  }

  @Test
  void deadLetterRetryRunnerResolvesCommandTypeFromDeciderRegistry() throws Exception {
    var module = new StreamRuneMicronautModule();
    var executed = new java.util.concurrent.atomic.AtomicBoolean(false);
    var dlq = new org.streamrune.test.InMemoryDeadLetterQueue();
    var objectMapper = new ObjectMapper();
    var eventStore = new org.streamrune.test.InMemoryEventStore(TYPES);
    var locker =
        module.aggregateLocker(
            StreamRuneMicronautProperties.withDefaults(),
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);

    var registrations =
        List.<org.streamrune.runtime.DeciderRegistration<?, ?, ?>>of(
            new org.streamrune.runtime.DeciderRegistration<>(
                org.streamrune.core.types.AggregateType.of("registry_test"),
                RegistryTestCommand.class,
                cmd -> org.streamrune.core.types.AggregateId.of(cmd.id()),
                new RegistryTestDecider(executed)));

    VirtualThreadCommandBus commandBus =
        module.virtualThreadCommandBus(
            eventStore,
            TYPES,
            locker,
            StreamRuneMicronautProperties.withDefaults(),
            null, // no application SnapshotPolicy bean
            List.of(),
            registrations,
            List.of(),
            null,
            null,
            null,
            false,
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            List.of(),
            List.of());

    var runner =
        module.deadLetterRetryRunner(
            dlq,
            commandBus,
            List.of(),
            List.of(),
            List.of(),
            null,
            null,
            null,
            StreamRuneMicronautProperties.withDefaults());
    assertNotNull(runner);

    var commandId = org.streamrune.core.types.CommandId.of("dlq-cmd-1");
    var command = new RegistryTestCommand("agg-1");
    dlq.publish(
        new org.streamrune.core.DeadLetterQueue.DeadLetterPublishRequest(
            objectMapper.writeValueAsString(command),
            // What the bus stores: the command's registered name, by default its simple class
            // name.
            RegistryTestCommand.class.getSimpleName(),
            commandId,
            org.streamrune.core.types.StreamId.of(
                org.streamrune.core.types.AggregateType.of("registry_test"),
                org.streamrune.core.types.AggregateId.of("agg-1")),
            "java.lang.IllegalStateException",
            "boom",
            1,
            java.time.Instant.now(),
            null,
            null,
            null,
            null));

    var retried = runner.retry(commandId, true);

    assertEquals(org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome.REPLAYED, retried);
    assertTrue(
        executed.get(),
        "decider must actually execute — the command type must resolve via the decider registry,"
            + " not be skipped as unknown");
    assertTrue(
        dlq.all().isEmpty(),
        "a successfully-retried entry is discarded, not left behind as unresolvable");

    runner.close();
    commandBus.close();
  }

  record RegistryTestCommand(String id) implements org.streamrune.core.Command {}

  record RegistryTestState() implements org.streamrune.core.AggregateState {}

  record RegistryTestEvent() implements org.streamrune.core.DomainEvent {}

  static class RegistryTestDecider
      implements org.streamrune.core.Decider<
          RegistryTestCommand, RegistryTestState, RegistryTestEvent> {
    private final java.util.concurrent.atomic.AtomicBoolean executed;

    RegistryTestDecider(java.util.concurrent.atomic.AtomicBoolean executed) {
      this.executed = executed;
    }

    @Override
    public RegistryTestState initialState() {
      return new RegistryTestState();
    }

    @Override
    public List<RegistryTestEvent> decide(RegistryTestCommand command, RegistryTestState state) {
      executed.set(true);
      return List.of(new RegistryTestEvent());
    }

    @Override
    public RegistryTestState evolve(RegistryTestState state, RegistryTestEvent event) {
      return state;
    }
  }

  @Test
  void outboxPollerBuilt() {
    var module = new StreamRuneMicronautModule();
    var store = mock(org.streamrune.core.outbox.OutboxStore.class);
    // An un-stubbed mock returns null from orderingMode(), which OutboxPoller.build() refuses, and
    // Duration.ZERO from claimLease(), which opts the poller out of its lease guard.
    when(store.orderingMode())
        .thenReturn(org.streamrune.core.outbox.OutboxOrderingMode.AVAILABILITY_FIRST);
    when(store.claimLease()).thenReturn(java.time.Duration.ofMinutes(4));
    var poller =
        module.outboxPoller(
            store,
            mock(org.streamrune.core.outbox.OutboxPublisher.class),
            StreamRuneMicronautProperties.withDefaults(),
            null,
            null,
            org.streamrune.core.tracing.StreamRuneTracing.NOOP,
            null);
    assertNotNull(poller);
  }

  // === parity gap tests: crypto, upcasters, outbox, retention, schema.auto-initialize ===

  @Test
  void postgresEventStoreFactory_wiresCryptoEngine_whenPresent() {
    var module = new StreamRuneMicronautModule();
    var crypto = new InMemoryCryptoEngine();
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class), crypto),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(),
            null,
            null,
            null,
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void postgresEventStoreFactory_wiresUpcasters_whenPresent() {
    var module = new StreamRuneMicronautModule();
    var upcaster = mock(EventUpcaster.class);
    when(upcaster.eventType()).thenReturn(new EventType("TestEvent"));
    when(upcaster.currentVersion()).thenReturn(2);
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(upcaster),
            List.of(),
            null,
            null,
            null,
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void postgresEventStoreFactory_wiresSnapshotMigrations_whenPresent() throws Exception {
    var module = new StreamRuneMicronautModule();
    var migration = mock(org.streamrune.core.SnapshotMigration.class);
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(migration),
            null,
            null,
            null,
            null,
            null);
    var field = factory.getClass().getDeclaredField("snapshotMigrations");
    field.setAccessible(true);
    assertEquals(List.of(migration), field.get(factory));
  }

  @Test
  void backendStoresThrow_whenCryptoEngineAmbiguous_beforeTouchingTheDatabase() {
    // The event store, the saga store and the default read-model store take their engine from the
    // bundle, so the bundle refuses two engines once for all three.
    var module = new StreamRuneMicronautModule();
    var dataSource = mock(DataSource.class);
    var ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                module.streamRuneBackendStores(
                    new org.streamrune.postgres.PostgresBackend(),
                    dataSource,
                    StreamRuneMicronautProperties.withDefaults(),
                    List.of(new InMemoryCryptoEngine(), new InMemoryCryptoEngine()),
                    null,
                    org.streamrune.core.tracing.StreamRuneTracing.NOOP));
    assertTrue(ex.getMessage().contains("Multiple CryptoEngine beans found"), ex.getMessage());
    assertTrue(
        ex.getMessage()
            .contains("the event store, the saga store and the default read-model store"),
        ex.getMessage());
    org.mockito.Mockito.verifyNoInteractions(dataSource);
  }

  @Test
  void backendStoresCarryTheEngineAndTheSchemaSwitches() {
    var module = new StreamRuneMicronautModule();
    var dataSource = mock(DataSource.class);
    var crypto = new InMemoryCryptoEngine();
    var metrics = mock(org.streamrune.core.StreamRuneMetrics.class);
    var tracing = mock(org.streamrune.core.tracing.StreamRuneTracing.class);
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.autoInitializeSchema()).thenReturn(false);
    when(properties.readModelAutoInitialize()).thenReturn(true);
    var opened = new java.util.concurrent.atomic.AtomicReference<BackendContext>();
    StreamRuneBackend backend =
        new StreamRuneBackend() {
          @Override
          public String name() {
            return "postgres";
          }

          @Override
          public void verify(DataSource ds) {}

          @Override
          public BackendStores open(BackendContext context) {
            opened.set(context);
            BackendStores stores = mock(BackendStores.class);
            when(stores.backendName()).thenReturn("postgres");
            return stores;
          }
        };

    module.streamRuneBackendStores(
        backend, dataSource, properties, List.of(crypto), metrics, tracing);

    BackendContext context = opened.get();
    assertSame(dataSource, context.dataSource());
    assertSame(crypto, context.cryptoEngine());
    assertSame(metrics, context.metrics());
    assertSame(tracing, context.tracing());
    assertFalse(context.migrateSchema());
    assertTrue(context.migrateReadModelSchema());
    assertTrue(context.validateSchema());

    module.streamRuneBackendStores(
        backend,
        dataSource,
        StreamRuneMicronautProperties.withDefaults(),
        List.of(),
        null,
        org.streamrune.core.tracing.StreamRuneTracing.NOOP);
    assertNull(opened.get().cryptoEngine());
    assertSame(org.streamrune.core.StreamRuneMetrics.NOOP, opened.get().metrics());
    assertTrue(opened.get().migrateSchema());
  }

  @Test
  void theBackendIsTheOneStreamruneBackendNames() {
    var module = new StreamRuneMicronautModule();
    assertInstanceOf(
        org.streamrune.postgres.PostgresBackend.class,
        module.streamRuneBackend(StreamRuneMicronautProperties.withDefaults()));
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.backend()).thenReturn("oracle");
    var ex = assertThrows(IllegalStateException.class, () -> module.streamRuneBackend(properties));
    assertEquals(
        "streamrune.backend='oracle' is not a backend; valid values: postgres, sqlite",
        ex.getMessage());
  }

  @Test
  void anotherOptionRefusalIsRethrownAsIs() {
    var module = new StreamRuneMicronautModule();
    var stores = mock(BackendStores.class);
    var refusal =
        new org.streamrune.core.backend.BackendOptionException("upcasters", "not supported", null);
    when(stores.eventStoreFactory(org.mockito.ArgumentMatchers.any())).thenThrow(refusal);
    var ex =
        assertThrows(
            org.streamrune.core.backend.BackendOptionException.class,
            () ->
                module.postgresEventStoreFactory(
                    stores,
                    null, // no application registry: the store reads with an empty one
                    StreamRuneMicronautProperties.withDefaults(),
                    List.of(),
                    List.of(),
                    null,
                    null,
                    null,
                    null,
                    null));
    assertSame(refusal, ex);
  }

  @Test
  void postgresEventStoreFactory_wiresOutbox_whenBothMapperAndStorePresent() {
    var module = new StreamRuneMicronautModule();
    var outboxMapper = mock(OutboxEventMapper.class);
    var outboxStore = mock(PostgresOutboxStore.class);
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(),
            null,
            outboxMapper,
            outboxStore,
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void postgresEventStoreFactory_warnAndSucceed_whenOnlyMapperPresent() {
    var module = new StreamRuneMicronautModule();
    var outboxMapper = mock(OutboxEventMapper.class);
    // mapper-only: should warn but still return a non-null factory (both-or-neither warn path)
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(),
            null,
            outboxMapper,
            null,
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void postgresEventStoreFactory_warnAndSucceed_whenOnlyStorePresent() {
    var module = new StreamRuneMicronautModule();
    var outboxStore = mock(PostgresOutboxStore.class);
    // store-only: should warn but still return a non-null factory (both-or-neither warn path)
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(),
            null,
            null,
            outboxStore,
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void postgresEventStoreFactory_appliesTheConfiguredStatementTimeout() throws Exception {
    var module = new StreamRuneMicronautModule();
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(4);
    when(properties.eventStoreStatementTimeout()).thenReturn(java.time.Duration.ofMinutes(2));
    assertEquals(
        java.time.Duration.ofMinutes(2),
        statementTimeoutOf(eventStoreFactoryWith(module, properties)));

    // An explicit null keeps the factory's own default.
    when(properties.eventStoreStatementTimeout()).thenReturn(null);
    assertEquals(
        java.time.Duration.ofSeconds(30),
        statementTimeoutOf(eventStoreFactoryWith(module, properties)));
  }

  @Test
  void postgresEventStoreFactory_refusesAnInvalidStatementTimeoutNamingTheProperty() {
    var module = new StreamRuneMicronautModule();
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(4);
    when(properties.eventStoreStatementTimeout()).thenReturn(java.time.Duration.ofSeconds(-1));
    var ex =
        assertThrows(IllegalStateException.class, () -> eventStoreFactoryWith(module, properties));
    assertTrue(
        ex.getMessage().startsWith("streamrune.event-store.statement-timeout"), ex.getMessage());
  }

  @Test
  void postgresEventStoreFactory_appliesTheConfiguredMaxConcurrentAppends() throws Exception {
    var module = new StreamRuneMicronautModule();
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.eventStoreStatementTimeout()).thenReturn(java.time.Duration.ofSeconds(30));
    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(8);
    assertEquals(8, maxConcurrentAppendsOf(eventStoreFactoryWith(module, properties)));

    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(4);
    assertEquals(4, maxConcurrentAppendsOf(eventStoreFactoryWith(module, properties)));
  }

  @Test
  void postgresEventStoreFactory_refusesAMaxConcurrentAppendsBelowOneNamingTheProperty() {
    var module = new StreamRuneMicronautModule();
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.eventStoreStatementTimeout()).thenReturn(java.time.Duration.ofSeconds(30));
    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(0);
    var ex =
        assertThrows(IllegalStateException.class, () -> eventStoreFactoryWith(module, properties));
    assertTrue(
        ex.getMessage().startsWith("streamrune.event-store.max-concurrent-appends"),
        ex.getMessage());
  }

  @Test
  void postgresEventStoreFactory_appliesTheConfiguredAppendMode() throws Exception {
    var module = new StreamRuneMicronautModule();
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.eventStoreStatementTimeout()).thenReturn(java.time.Duration.ofSeconds(30));
    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(4);

    when(properties.eventStoreAppendMode()).thenReturn("single-flight");
    assertEquals(
        org.streamrune.core.backend.AppendMode.SINGLE_FLIGHT,
        appendModeOf(eventStoreFactoryWith(module, properties)));
    for (var value : List.of("group-commit", "GROUP-COMMIT")) {
      when(properties.eventStoreAppendMode()).thenReturn(value);
      assertEquals(
          org.streamrune.core.backend.AppendMode.GROUP_COMMIT,
          appendModeOf(eventStoreFactoryWith(module, properties)));
    }
  }

  @Test
  void postgresEventStoreFactory_refusesAnUnknownAppendModeNamingThePropertyAndBothValues() {
    var module = new StreamRuneMicronautModule();
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.eventStoreStatementTimeout()).thenReturn(java.time.Duration.ofSeconds(30));
    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(4);
    when(properties.eventStoreAppendMode()).thenReturn("batch");
    var ex =
        assertThrows(IllegalStateException.class, () -> eventStoreFactoryWith(module, properties));
    assertTrue(ex.getMessage().startsWith("streamrune.event-store.append-mode"), ex.getMessage());
    assertTrue(ex.getMessage().contains("single-flight"), ex.getMessage());
    assertTrue(ex.getMessage().contains("group-commit"), ex.getMessage());
  }

  @Test
  void postgresEventStoreFactory_handsGroupCommitALimitOnlyWhenTheApplicationSetIt()
      throws Exception {
    var module = new StreamRuneMicronautModule();
    var properties = mock(StreamRuneMicronautProperties.class);
    when(properties.eventStoreStatementTimeout()).thenReturn(java.time.Duration.ofSeconds(30));
    when(properties.eventStoreMaxConcurrentAppends()).thenReturn(4);
    when(properties.eventStoreAppendMode()).thenReturn("group-commit");
    assertNull(maxConcurrentAppendsOf(eventStoreFactoryWith(module, properties)));

    var environment = mock(io.micronaut.context.env.Environment.class);
    when(environment.getProperty(
            org.streamrune.integration.BackendStartup.MAX_CONCURRENT_APPENDS_PROPERTY,
            String.class))
        .thenReturn(java.util.Optional.of("4"));
    when(environment.getProperty(
            org.streamrune.integration.BackendStartup.STATEMENT_TIMEOUT_PROPERTY, String.class))
        .thenReturn(java.util.Optional.empty());
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            properties,
            List.of(),
            List.of(),
            null,
            null,
            null,
            null,
            environment);
    assertEquals(4, maxConcurrentAppendsOf(factory));
  }

  private static Object appendModeOf(EventStoreFactory factory) throws Exception {
    var field = factory.getClass().getDeclaredField("appendMode");
    field.setAccessible(true);
    return field.get(factory);
  }

  private static Object maxConcurrentAppendsOf(EventStoreFactory factory) throws Exception {
    var field = factory.getClass().getDeclaredField("maxConcurrentAppends");
    field.setAccessible(true);
    return field.get(factory);
  }

  private static EventStoreFactory eventStoreFactoryWith(
      StreamRuneMicronautModule module, StreamRuneMicronautProperties properties) {
    return module.postgresEventStoreFactory(
        TestBackends.stores(mock(DataSource.class)),
        null, // no application registry: the store reads with an empty one
        properties,
        List.of(),
        List.of(),
        null,
        null,
        null,
        null,
        null);
  }

  private static Object statementTimeoutOf(EventStoreFactory factory) throws Exception {
    var field = factory.getClass().getDeclaredField("statementTimeout");
    field.setAccessible(true);
    return field.get(factory);
  }

  @Test
  void postgresEventStoreFactory_refusesAMapperWithAStoreItCannotWriteInTheAppendTransaction() {
    var module = new StreamRuneMicronautModule();
    var ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                module.postgresEventStoreFactory(
                    TestBackends.stores(mock(DataSource.class)),
                    null, // no application registry: the store reads with an empty one
                    StreamRuneMicronautProperties.withDefaults(),
                    List.of(),
                    List.of(),
                    null,
                    mock(OutboxEventMapper.class),
                    new org.streamrune.test.InMemoryOutboxStore(),
                    null,
                    null));
    // The backend's foreign-store refusal, as in the Spring and Quarkus integrations.
    assertEquals(
        "outbox store of backend 'InMemoryOutboxStore' cannot share the 'postgres' event store's"
            + " transaction; build it from this backend's BackendStores",
        ex.getMessage());
  }

  @Test
  void postgresEventStoreFactory_warnAndSucceed_whenOnlyAnotherStoreIsPresent() {
    var module = new StreamRuneMicronautModule();
    // No mapper, so nothing is emitted and the store's type does not matter: warn, still build.
    var factory =
        module.postgresEventStoreFactory(
            TestBackends.stores(mock(DataSource.class)),
            null, // no application registry: the store reads with an empty one
            StreamRuneMicronautProperties.withDefaults(),
            List.of(),
            List.of(),
            null,
            null,
            new org.streamrune.test.InMemoryOutboxStore(),
            null,
            null);
    assertNotNull(factory);
  }

  @Test
  void outboxRetentionSweeperBuilt() {
    var module = new StreamRuneMicronautModule();
    var outboxStore = mock(PostgresOutboxStore.class);
    var sweeper =
        module.outboxRetentionSweeper(
            outboxStore, StreamRuneMicronautProperties.withDefaults(), null, null);
    assertNotNull(sweeper);
  }

  @Test
  void outboxRetentionSweeperWiresMetricsBean_whenPresent() {
    var module = new StreamRuneMicronautModule();
    var outboxStore = mock(PostgresOutboxStore.class);
    var metrics = mock(org.streamrune.core.StreamRuneMetrics.class);
    var sweeper =
        module.outboxRetentionSweeper(
            outboxStore, StreamRuneMicronautProperties.withDefaults(), metrics, null);
    assertNotNull(sweeper);
  }

  @Test
  void inboxRetentionSweeperBuilt() {
    var module = new StreamRuneMicronautModule();
    var commandInbox = mock(org.streamrune.postgres.PostgresCommandInbox.class);
    var sweeper =
        module.inboxRetentionSweeper(
            commandInbox, null, StreamRuneMicronautProperties.withDefaults(), null, null);
    assertNotNull(sweeper);
  }

  @Test
  void inboxRetentionSweeperWiresMetricsBean_whenPresent() {
    var module = new StreamRuneMicronautModule();
    var commandInbox = mock(org.streamrune.postgres.PostgresCommandInbox.class);
    var metrics = mock(org.streamrune.core.StreamRuneMetrics.class);
    var sweeper =
        module.inboxRetentionSweeper(
            commandInbox, null, StreamRuneMicronautProperties.withDefaults(), metrics, null);
    assertNotNull(sweeper);
  }

  @Test
  void sagaDeadLetterRetentionSweeperBuilt() {
    var module = new StreamRuneMicronautModule();
    var store = mock(org.streamrune.postgres.PostgresSagaDeadLetterStore.class);
    var sweeper =
        module.sagaDeadLetterRetentionSweeper(
            store, null, StreamRuneMicronautProperties.withDefaults(), null, null);
    assertNotNull(sweeper);
  }

  @Test
  void sagaDeadLetterRetentionSweeperWiresMetricsBean_whenPresent() {
    var module = new StreamRuneMicronautModule();
    var store = mock(org.streamrune.postgres.PostgresSagaDeadLetterStore.class);
    var metrics = mock(org.streamrune.core.StreamRuneMetrics.class);
    var sweeper =
        module.sagaDeadLetterRetentionSweeper(
            store, null, StreamRuneMicronautProperties.withDefaults(), metrics, null);
    assertNotNull(sweeper);
  }

  @Test
  void theRetentionSweepersSweepTheBundlesStoresWithoutAnApplicationPostgresStore()
      throws Exception {
    var module = new StreamRuneMicronautModule();
    var stores = TestBackends.stores(mock(DataSource.class));
    var inboxSweeper =
        module.inboxRetentionSweeper(
            null, stores, StreamRuneMicronautProperties.withDefaults(), null, null);
    assertSame(stores.commandInbox(), field(inboxSweeper, "inbox"));
    var sagaSweeper =
        module.sagaDeadLetterRetentionSweeper(
            null, stores, StreamRuneMicronautProperties.withDefaults(), null, null);
    assertSame(stores.sagaDeadLetterStore(), field(sagaSweeper, "store"));
  }

  @Test
  void theRetentionSweepersPreferAnApplicationPostgresStoreToTheBundles() throws Exception {
    var module = new StreamRuneMicronautModule();
    var stores = TestBackends.stores(mock(DataSource.class));
    var inbox = mock(org.streamrune.postgres.PostgresCommandInbox.class);
    var store = mock(org.streamrune.postgres.PostgresSagaDeadLetterStore.class);
    assertSame(
        inbox,
        field(
            module.inboxRetentionSweeper(
                inbox, stores, StreamRuneMicronautProperties.withDefaults(), null, null),
            "inbox"));
    assertSame(
        store,
        field(
            module.sagaDeadLetterRetentionSweeper(
                store, stores, StreamRuneMicronautProperties.withDefaults(), null, null),
            "store"));
  }

  @Test
  void theSweeperConditionsMatchTheFrameworksStoreOrAnApplicationPostgresStore() {
    var inboxCondition = new StreamRuneMicronautModule.FrameworkOrPostgresCommandInbox();
    var sagaCondition = new StreamRuneMicronautModule.FrameworkOrPostgresSagaDeadLetterStore();

    var beans = mock(io.micronaut.context.BeanContext.class);
    var context = mock(io.micronaut.context.condition.ConditionContext.class);
    when(context.getBeanContext()).thenReturn(beans);
    assertFalse(inboxCondition.matches(context), "no bundle, no application Postgres store");
    assertFalse(sagaCondition.matches(context), "no bundle, no application Postgres store");

    when(beans.containsBean(org.streamrune.postgres.PostgresCommandInbox.class)).thenReturn(true);
    when(beans.containsBean(org.streamrune.postgres.PostgresSagaDeadLetterStore.class))
        .thenReturn(true);
    assertTrue(inboxCondition.matches(context), "an application PostgresCommandInbox");
    assertTrue(sagaCondition.matches(context), "an application PostgresSagaDeadLetterStore");

    var withBundle = mock(io.micronaut.context.BeanContext.class);
    when(withBundle.containsBean(BackendStores.class)).thenReturn(true);
    when(context.getBeanContext()).thenReturn(withBundle);
    assertTrue(inboxCondition.matches(context), "the framework's own inbox");
    assertTrue(sagaCondition.matches(context), "the framework's own saga dead-letter store");
  }

  @Test
  void theLeadershipIsTheBundlesForTheLeaseTtl_15sForAnExplicitNull() {
    var module = new StreamRuneMicronautModule();
    var stores = TestBackends.stores(mock(DataSource.class));
    try {
      assertSame(
          stores.leadership(java.time.Duration.ofSeconds(15)),
          module.subscriptionLeadership(stores, StreamRuneMicronautProperties.withDefaults()));
      var properties = mock(StreamRuneMicronautProperties.class);
      when(properties.subscriptionLeaseTtl()).thenReturn(java.time.Duration.ofSeconds(9));
      assertSame(
          stores.leadership(java.time.Duration.ofSeconds(9)),
          module.subscriptionLeadership(stores, properties));
      when(properties.subscriptionLeaseTtl()).thenReturn(null);
      assertSame(
          stores.leadership(java.time.Duration.ofSeconds(15)),
          module.subscriptionLeadership(stores, properties));
    } finally {
      stores.close();
    }
  }

  @Test
  void deadLetterRetentionSweeperBuilt() {
    var module = new StreamRuneMicronautModule();
    var dlq = mock(org.streamrune.core.DeadLetterQueue.class);
    var sweeper =
        module.deadLetterRetentionSweeper(
            dlq, StreamRuneMicronautProperties.withDefaults(), null, null);
    assertNotNull(sweeper);
  }

  @Test
  void deadLetterRetentionSweeperWiresMetricsBean_whenPresent() {
    var module = new StreamRuneMicronautModule();
    var dlq = mock(org.streamrune.core.DeadLetterQueue.class);
    var metrics = mock(org.streamrune.core.StreamRuneMetrics.class);
    var sweeper =
        module.deadLetterRetentionSweeper(
            dlq, StreamRuneMicronautProperties.withDefaults(), metrics, null);
    assertNotNull(sweeper);
  }

  @Test
  void autoInitializeSchemaProperty_defaultsTrue() {
    var props = StreamRuneMicronautProperties.withDefaults();
    assertTrue(props.autoInitializeSchema(), "autoInitializeSchema must default to true");
  }

  @Test
  void outboxRetentionMaxAgeProperty_defaults7Days() {
    var props = StreamRuneMicronautProperties.withDefaults();
    assertEquals(
        java.time.Duration.ofDays(7),
        props.outboxRetentionMaxAge(),
        "outboxRetentionMaxAge must default to 7 days");
  }

  @Test
  void inboxRetentionMaxAgeProperty_defaults7Days() {
    var props = StreamRuneMicronautProperties.withDefaults();
    assertEquals(
        java.time.Duration.ofDays(7),
        props.inboxRetentionMaxAge(),
        "inboxRetentionMaxAge must default to 7 days");
  }

  @Test
  void sagaDeadLetterRetentionMaxAgeProperty_defaults7Days() {
    // Defaults to the inbox retention window (7d), not longer — a dead-letter must not
    // outlive the inbox dedup keys its replay re-derives.
    var props = StreamRuneMicronautProperties.withDefaults();
    assertEquals(
        java.time.Duration.ofDays(7),
        props.sagaDeadLetterRetentionMaxAge(),
        "sagaDeadLetterRetentionMaxAge must default to 7 days");
  }

  @Test
  void deadLetterRetentionMaxAgeProperty_defaultsToTheInboxWindow() {
    var props = StreamRuneMicronautProperties.withDefaults();
    assertEquals(
        java.time.Duration.ofDays(7),
        props.deadLetterRetentionMaxAge(),
        "deadLetterRetentionMaxAge must default to 7 days, the inbox retention window");
  }

  /**
   * Reflectively reads a private field — used to assert wiring the runner exposes no getter for.
   */
  private static Object getField(Object target, String fieldName) {
    try {
      var field = target.getClass().getDeclaredField(fieldName);
      field.setAccessible(true);
      return field.get(target);
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException(e);
    }
  }

  /** A private field of {@code target}, searched up its class hierarchy. */
  private static Object field(Object target, String name) throws Exception {
    for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
      try {
        var field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
      } catch (NoSuchFieldException _) {
        // up the hierarchy
      }
    }
    throw new NoSuchFieldException(target.getClass().getName() + "." + name);
  }
}
