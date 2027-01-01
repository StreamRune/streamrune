package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.NoDeciderException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StopSignal;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.integration.tck.SqliteTestDatabases;
import org.streamrune.postgres.PostgresCommandInbox;
import org.streamrune.postgres.PostgresEventStoreFactory;
import org.streamrune.postgres.PostgresSagaDeadLetterStore;
import org.streamrune.postgres.PostgresSagaStore;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.runtime.SagaDeadLetterReplayer.ResumeOutcome;
import org.streamrune.sqlite.SqliteCommandInbox;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.sqlite.SqliteEventStoreFactory;
import org.streamrune.sqlite.SqliteSagaDeadLetterStore;
import org.streamrune.sqlite.SqliteSagaStore;
import org.streamrune.test.MutableClock;
import org.streamrune.test.TestEventTypes;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * {@code SagaReplayPastInboxWindowTest} on PostgreSQL and SQLite: a saga command is sent again
 * under its key while the command inbox still answers for it, and waits until the retention sweeper
 * has pruned the key. On every path that sends one again, the command that ran is not run a second
 * time, and the saga ends where a saga with an expired key ends: halted for an operator, whose
 * {@code force} goes on.
 */
class SagaReplayDatabaseIT {
  @TempDir Path temp;
  static final PostgreSQLContainer pg = PostgresTestImage.container();

  @AfterAll
  static void stop() {
    pg.close();
  }

  record Stores(
      CommandInbox inbox,
      SagaStore sagas,
      EventStore events,
      SagaDeadLetterStore letters,
      AutoCloseable closeAll) {}

  Stores open(String backend, MutableClock clock) throws Exception {
    var mapper = new ObjectMapper().findAndRegisterModules();
    if (backend.equals("sqlite")) {
      var files = new SqliteTestDatabases(temp);
      var pool = files.create();
      var db = SqliteDatabase.open(pool);
      var inbox = new SqliteCommandInbox(db, clock);
      var events = new SqliteEventStoreFactory(db, TYPES).clock(clock).commandInbox(inbox).create();
      return new Stores(
          inbox,
          new SqliteSagaStore(db, mapper, clock),
          events,
          new SqliteSagaDeadLetterStore(db),
          () -> {
            db.close();
            files.close();
          });
    }
    if (!pg.isRunning()) pg.start();
    var ds = new PGSimpleDataSource();
    ds.setUrl(pg.getJdbcUrl());
    ds.setUser(pg.getUsername());
    ds.setPassword(pg.getPassword());
    var inbox = new PostgresCommandInbox(ds);
    var events = new PostgresEventStoreFactory(ds, TYPES).commandInbox(inbox).create();
    try (var conn = ds.getConnection();
        var stmt = conn.createStatement()) {
      for (String table :
          List.of("saga_dead_letters", "saga_state", "command_inbox", "event_stream")) {
        stmt.execute("DELETE FROM " + table);
      }
      try (var rows = stmt.executeQuery("SELECT clock_timestamp()")) {
        rows.next();
        clock.setInstant(rows.getTimestamp(1).toInstant());
      }
    }
    return new Stores(
        inbox,
        new PostgresSagaStore(ds, mapper),
        events,
        new PostgresSagaDeadLetterStore(ds),
        events::close);
  }

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Opened.class)
          .registerEvent(Advanced.class)
          .registerEvent(Done.class)
          .registerState("Untouched", Untouched.class)
          .build();

  record Opened(String orderId) implements DomainEvent {}

  record Advanced(String orderId) implements DomainEvent {}

  record Done(String what) implements DomainEvent {}

  record Ship(String orderId) implements Command {}

  record Invoice(String orderId) implements Command {}

  record Refund(String orderId) implements Command {}

  record Restock(String orderId) implements Command {}

  record Untouched() implements AggregateState {}

  record State(SagaStatus status) implements SagaState {}

  private static final String ORDER = "42";
  private static final SagaId SAGA = SagaId.of("order-saga-" + ORDER);
  private static final SagaType TYPE = SagaType.of("state");
  private static final Duration TIMEOUT = Duration.ofMinutes(5);
  private static final Duration RETRY_INTERVAL = Duration.ofSeconds(30);
  private static final Duration WINDOW = Duration.ofDays(7);

  /** Stores one event per command; {@code failure}, while set, makes {@code decide} throw. */
  static final class OneEventDecider<C extends Command>
      implements Decider<C, Untouched, DomainEvent> {
    volatile Supplier<RuntimeException> failure;

    @Override
    public Untouched initialState() {
      return new Untouched();
    }

    @Override
    public List<DomainEvent> decide(C command, Untouched state) {
      Supplier<RuntimeException> failing = failure;
      if (failing != null) {
        throw failing.get();
      }
      return List.of(new Done(command.getClass().getSimpleName()));
    }

    @Override
    public Untouched evolve(Untouched state, DomainEvent event) {
      return state;
    }
  }

  /** Ships and invoices on the second event; refunds and restocks to compensate. */
  static final class OrderSagaDecider implements SagaDecider<State> {
    @Override
    public SagaType sagaType() {
      return TYPE;
    }

    @Override
    public Class<State> stateType() {
      return State.class;
    }

    @Override
    public State initialState(SagaId sagaId) {
      return new State(SagaStatus.STARTED);
    }

    @Override
    public State evolve(State state, EventEnvelope event) {
      return new State(SagaStatus.RUNNING);
    }

    @Override
    public List<SagaCommand> handle(State state, EventEnvelope event) {
      return event.event() instanceof Advanced
          ? List.of(
              SagaCommand.of(new Ship(ORDER), AggregateId.of(ORDER)),
              SagaCommand.of(new Invoice(ORDER), AggregateId.of(ORDER)))
          : List.of();
    }

    @Override
    public List<SagaCommand> compensate(State state, Throwable failure, SagaCommand failedCommand) {
      return List.of(
          SagaCommand.of(new Refund(ORDER), AggregateId.of(ORDER)),
          SagaCommand.of(new Restock(ORDER), AggregateId.of(ORDER)));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(TIMEOUT);
    }
  }

  final class Harness implements AutoCloseable {
    final MutableClock clock =
        MutableClock.startingAt(Instant.now().truncatedTo(ChronoUnit.MICROS));
    final Stores stores;
    final CommandInbox inbox;
    final SagaStore sagaStore;
    final EventStore eventStore;
    final SagaDeadLetterStore deadLetters;
    final OneEventDecider<Ship> ship = new OneEventDecider<>();
    final OneEventDecider<Invoice> invoice = new OneEventDecider<>();
    final OneEventDecider<Refund> refund = new OneEventDecider<>();
    final OneEventDecider<Restock> restock = new OneEventDecider<>();
    final OrderSagaDecider saga = new OrderSagaDecider();

    /** What the bus's interceptor does before each command. */
    Runnable beforeCommand = () -> {};

    final VirtualThreadCommandBus bus;
    final SagaRunner<State> runner;
    final SagaDeadLetterReplayer replayer;
    final SagaCompensationRetrySweeper<State> sweeper;
    final SagaTimeoutRunner<State> timeoutRunner;

    Harness(String backend) throws Exception {
      stores = open(backend, clock);
      inbox = stores.inbox();
      sagaStore = stores.sagas();
      eventStore = stores.events();
      deadLetters = stores.letters();
      bus =
          VirtualThreadCommandBus.builder()
              .eventTypeRegistry(TestEventTypes.simpleNames())
              .eventStore(eventStore)
              .locker(new LocalStripedLocker(16))
              .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
              .objectMapper(new ObjectMapper())
              .commandInbox(inbox)
              .interceptors(
                  new CommandInterceptor() {
                    @Override
                    public boolean before(CommandInterceptor.CommandContext context) {
                      beforeCommand.run();
                      return true;
                    }
                  })
              .register(
                  AggregateType.of("shipment"), Ship.class, c -> AggregateId.of(c.orderId()), ship)
              .register(
                  AggregateType.of("invoice"),
                  Invoice.class,
                  c -> AggregateId.of(c.orderId()),
                  invoice)
              .register(
                  AggregateType.of("refund"),
                  Refund.class,
                  c -> AggregateId.of(c.orderId()),
                  refund)
              .register(
                  AggregateType.of("stock"),
                  Restock.class,
                  c -> AggregateId.of(c.orderId()),
                  restock)
              .build();
      runner =
          SagaRunner.<State>builder()
              .decider(saga)
              .startWhen(e -> e.event() instanceof Opened)
              .extractSagaId(e -> SAGA)
              .correlateByEventData(
                  (streamId, e) -> e instanceof Advanced ? Optional.of(SAGA) : Optional.empty())
              .sagaStore(sagaStore)
              .commandBus(bus)
              .sagaDeadLetterStore(deadLetters)
              .inboxRetentionMaxAge(WINDOW)
              .clock(clock)
              .build();
      replayer =
          SagaDeadLetterReplayer.builder()
              .sagaDeadLetterStore(deadLetters)
              .sagaStore(sagaStore)
              .eventStore(eventStore)
              .sagaRunner(runner)
              .inboxRetentionMaxAge(WINDOW)
              .clock(clock)
              .build();
      sweeper =
          SagaCompensationRetrySweeper.<State>builder()
              .sagaRunner(runner)
              .sagaStore(sagaStore)
              .leadership(SubscriptionLeadership.NOOP)
              .retryInterval(RETRY_INTERVAL)
              .giveUpAfter(Duration.ofHours(1))
              .inboxRetentionMaxAge(WINDOW)
              .clock(clock)
              .build();
      timeoutRunner =
          SagaTimeoutRunner.<State>builder()
              .sagaRunner(runner)
              .decider(saga)
              .sagaStore(sagaStore)
              .commandBus(bus)
              .inboxRetentionMaxAge(WINDOW)
              .clock(clock)
              .build();
    }

    EventEnvelope deliver(DomainEvent event) {
      StreamId streamId =
          StreamId.of(AggregateType.of("trigger"), AggregateId.of("t-" + UUID.randomUUID()));
      var appended =
          eventStore.append(
              streamId,
              List.of(
                  new EventEnvelope(
                      GlobalOffset.initial(),
                      streamId,
                      new Version(1),
                      TestEventTypes.simpleName(event.getClass()),
                      event,
                      new EventMetadata(
                          EventId.of("evt-" + UUID.randomUUID()),
                          CommandId.of("cmd-" + UUID.randomUUID()),
                          null,
                          CorrelationId.of("request-" + UUID.randomUUID()),
                          null,
                          null,
                          clock.instant()))),
              Version.initial());
      EventEnvelope stored =
          eventStore
              .readGlobalStream(GlobalOffset.of(appended.globalOffsets().getFirst().value() - 1), 1)
              .getFirst();
      runner.asEventListener().onEvents(List.of(stored));
      return stored;
    }

    LoadedSaga<State> row() {
      return sagaStore.load(SAGA, TYPE, State.class).orElseThrow();
    }

    int runs(String aggregateType) {
      return eventStore
          .readStream(
              StreamId.of(AggregateType.of(aggregateType), AggregateId.of(ORDER)),
              Version.initial(),
              100)
          .size();
    }

    /**
     * The refund is stored, the restock failed once: the episode is open, just inside its window.
     */
    void refundedAndAboutToGoStale() {
      deliver(new Opened(ORDER));
      ship.failure = () -> new IllegalArgumentException("address rejected");
      restock.failure = () -> new IllegalStateException("connection reset");
      deliver(new Advanced(ORDER));
      assertThat(row().status()).isEqualTo(SagaStatus.COMPENSATING);
      assertThat(runs("refund")).isEqualTo(1);
      restock.failure = null;
      advanceTo(row().episodeClaimedAt().plus(WINDOW).minusMillis(1));
    }

    void advanceTo(Instant instant) {
      clock.advance(Duration.between(clock.instant(), instant));
    }

    /** The next command waits a minute, and the sweeper prunes every key meanwhile. */
    void theNextCommandWaitsWhileTheKeysArePruned() {
      beforeCommand =
          () -> {
            beforeCommand = () -> {};
            clock.advance(Duration.ofMinutes(1));
            assertThat(inbox.deleteProcessedBefore(clock.instant().minus(WINDOW), StopSignal.NEVER))
                .isPositive();
          };
    }

    void assertRefundedOnceAndNothingElse() {
      assertThat(runs("refund")).as("refunds").isEqualTo(1);
      assertThat(runs("stock")).as("restocks").isZero();
    }

    void assertAForcedResumeGoesOn() {
      assertThat(row().status()).isEqualTo(SagaStatus.FAULTED);
      assertThat(replayer.resumeFaulted(SAGA)).isEqualTo(ResumeOutcome.STALE_COMPENSATION_BLOCKED);
      assertThat(replayer.resumeFaulted(SAGA, true)).isEqualTo(ResumeOutcome.RESUMED);
      assertThat(row().status()).isEqualTo(SagaStatus.COMPENSATED);
      assertThat(runs("stock")).isEqualTo(1);
    }

    @Override
    public void close() throws Exception {
      bus.close();
      stores.closeAll().close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void theCompensationSweeper(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      h.refundedAndAboutToGoStale();
      h.theNextCommandWaitsWhileTheKeysArePruned();

      h.sweeper.sweepOnce();

      h.assertRefundedOnceAndNothingElse();
      assertThat(h.row().status()).isEqualTo(SagaStatus.COMPENSATING);
      h.clock.advance(RETRY_INTERVAL.plusSeconds(1));
      h.sweeper.sweepOnce();
      h.assertRefundedOnceAndNothingElse();
      h.assertAForcedResumeGoesOn();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void theTimeoutRunner(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      h.refundedAndAboutToGoStale();
      h.theNextCommandWaitsWhileTheKeysArePruned();

      h.timeoutRunner.pollOnce();

      h.assertRefundedOnceAndNothingElse();
      h.timeoutRunner.pollOnce();
      h.assertRefundedOnceAndNothingElse();
      h.assertAForcedResumeGoesOn();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void anEventThatResumesTheEpisode(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      h.refundedAndAboutToGoStale();
      h.theNextCommandWaitsWhileTheKeysArePruned();

      h.deliver(new Advanced(ORDER));

      h.assertRefundedOnceAndNothingElse();
      assertThat(h.row().status()).isEqualTo(SagaStatus.COMPENSATING);
      h.sweeper.sweepOnce();
      h.assertRefundedOnceAndNothingElse();
      h.assertAForcedResumeGoesOn();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void anOperatorsResumeOfAFaultedEpisode(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      h.refundedAndAboutToGoStale();
      assertThat(h.runner.sweepCompensation(SAGA, true)).isEqualTo(StepOutcome.FAULTED);
      h.theNextCommandWaitsWhileTheKeysArePruned();

      assertThat(h.replayer.resumeFaulted(SAGA))
          .isEqualTo(ResumeOutcome.STALE_COMPENSATION_BLOCKED);

      h.assertRefundedOnceAndNothingElse();
      h.assertAForcedResumeGoesOn();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void aForcedResumeThatWaits_runsTheCommandAgain(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      h.refundedAndAboutToGoStale();
      assertThat(h.runner.sweepCompensation(SAGA, true)).isEqualTo(StepOutcome.FAULTED);
      h.theNextCommandWaitsWhileTheKeysArePruned();

      assertThat(h.replayer.resumeFaulted(SAGA, true)).isEqualTo(ResumeOutcome.RESUMED);

      assertThat(h.runs("refund")).isEqualTo(2);
      assertThat(h.runs("stock")).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void aResumeThatWaitsWhileTheKeysAreStillThere_isAnsweredFromTheInbox(String backend)
      throws Exception {
    try (var h = new Harness(backend)) {
      h.refundedAndAboutToGoStale();
      h.clock.advance(Duration.ofMillis(1));

      h.sweeper.sweepOnce();

      assertThat(h.row().status()).isEqualTo(SagaStatus.COMPENSATED);
      assertThat(h.runs("refund")).isEqualTo(1);
      assertThat(h.runs("stock")).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void aReplayOfAForwardStep(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      EventEnvelope advanced = shippedAndAboutToGoStale(h);
      h.theNextCommandWaitsWhileTheKeysArePruned();

      assertThat(h.replayer.replay(SAGA, advanced.globalOffset()))
          .isEqualTo(ReplayOutcome.STALE_REDRIVE_BLOCKED);

      assertThat(h.runs("shipment")).isEqualTo(1);
      assertThat(h.runs("invoice")).isZero();
      assertThat(h.row().status()).isEqualTo(SagaStatus.FAULTED);
      assertThat(h.deadLetters.findBySaga(SAGA)).hasSize(1);

      assertThat(h.replayer.replay(SAGA, advanced.globalOffset(), true))
          .isEqualTo(ReplayOutcome.REPLAYED);
      assertThat(h.runs("invoice")).isEqualTo(1);
      assertThat(h.row().status()).isEqualTo(SagaStatus.RUNNING);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void aReplayOfAnEventThatResumesAFaultedEpisode(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      h.refundedAndAboutToGoStale();
      assertThat(h.runner.sweepCompensation(SAGA, true)).isEqualTo(StepOutcome.FAULTED);
      EventEnvelope held = h.deliver(new Advanced(ORDER));
      assertThat(h.deadLetters.findBySaga(SAGA)).hasSize(1);
      h.theNextCommandWaitsWhileTheKeysArePruned();

      assertThat(h.replayer.replay(SAGA, held.globalOffset()))
          .isEqualTo(ReplayOutcome.STALE_COMPENSATION_BLOCKED);

      h.assertRefundedOnceAndNothingElse();
      assertThat(h.deadLetters.findBySaga(SAGA)).hasSize(1);
    }
  }

  /**
   * The shipment is stored and the invoice's name refused: a dead letter, just inside its window.
   */
  private static EventEnvelope shippedAndAboutToGoStale(Harness h) {
    h.deliver(new Opened(ORDER));
    h.invoice.failure = () -> new NoDeciderException(Invoice.class, List.of());
    EventEnvelope advanced = h.deliver(new Advanced(ORDER));
    assertThat(h.row().status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(h.runs("shipment")).isEqualTo(1);
    h.invoice.failure = null;
    h.advanceTo(
        h.deadLetters
            .findBySaga(SAGA)
            .getFirst()
            .firstReplayStartedAt()
            .plus(WINDOW)
            .minusMillis(1));
    return advanced;
  }

  /** The refund is applied by the resume that is refused at the restock. */
  @ParameterizedTest
  @ValueSource(strings = {"postgres", "sqlite"})
  void anEpisodeThatExpiresBetweenTwoCompensations(String backend) throws Exception {
    try (var h = new Harness(backend)) {
      h.deliver(new Opened(ORDER));
      h.ship.failure = () -> new IllegalArgumentException("address rejected");
      h.refund.failure = () -> new IllegalStateException("connection reset");
      h.deliver(new Advanced(ORDER));
      assertThat(h.row().status()).isEqualTo(SagaStatus.COMPENSATING);
      assertThat(h.runs("refund")).isZero();
      assertThat(h.runs("stock")).isEqualTo(1);
      h.refund.failure = null;
      assertThat(h.runner.sweepCompensation(SAGA, true)).isEqualTo(StepOutcome.FAULTED);
      var faulted = h.row();
      h.advanceTo(faulted.episodeClaimedAt().plus(WINDOW).minusMillis(1));
      h.beforeCommand = h::theNextCommandWaitsWhileTheKeysArePruned;
      var outcome = h.replayer.resumeFaulted(SAGA);
      assertThat(outcome).isEqualTo(ResumeOutcome.STALE_COMPENSATION_BLOCKED);
      assertThat(h.runs("refund")).isEqualTo(1);
      assertThat(h.runs("stock")).isEqualTo(1);
      assertThat(h.row().version()).isEqualTo(faulted.version());
      assertThat(h.row().status()).isEqualTo(SagaStatus.FAULTED);
    }
  }
}
