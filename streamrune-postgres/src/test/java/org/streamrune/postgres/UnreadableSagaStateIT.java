package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaCompensationRetrySweeperTestAccess;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaStepLock;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Saga rows whose stored state the running release cannot read, such as an enum constant that is
 * gone: the deadlines and the compensation retries of the other sagas of the type go on, the
 * unreadable rows are left as they are, and each is acted on once its state is readable.
 */
@Testcontainers
class UnreadableSagaStateIT {

  private static final int BATCH = 5;

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  enum Delivery {
    COURIER
  }

  /** The state as the running release reads it. */
  record OrderState(SagaStatus status, Delivery delivery) implements SagaState {}

  /** The state as an earlier release wrote it. */
  record FormerOrderState(SagaStatus status, String delivery) implements SagaState {}

  record Cancel(String id) implements Command {}

  record OrderSaga(SagaType sagaType) implements SagaDecider<OrderState> {
    @Override
    public Class<OrderState> stateType() {
      return OrderState.class;
    }

    @Override
    public OrderState initialState(SagaId sagaId) {
      return new OrderState(SagaStatus.STARTED, Delivery.COURIER);
    }

    @Override
    public OrderState evolve(OrderState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(OrderState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        OrderState state, Throwable failure, SagaCommand failedCommand) {
      return List.of(SagaCommand.of(new Cancel("1"), AggregateId.of("1")));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofHours(1));
    }
  }

  private static final CommandBus ACCEPTING_BUS =
      new CommandBus() {
        @Override
        public boolean supportsIdempotentExecution() {
          return true;
        }

        @Override
        public <C extends Command> CommandResult execute(C command) {
          throw new UnsupportedOperationException("use keyed execute");
        }

        @Override
        public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
          return new CommandResult(
              List.of(),
              StreamId.of(AggregateType.of("order"), AggregateId.of("1")),
              Version.initial(),
              List.of());
        }
      };

  private static PGSimpleDataSource dataSource;

  private final SagaType type = SagaType.of("order-" + UUID.randomUUID());
  private final PostgresSagaStore store = new PostgresSagaStore(dataSource, new ObjectMapper());
  private final Clock inTwoHours =
      Clock.fixed(Instant.now().plus(Duration.ofHours(2)), ZoneOffset.UTC);

  @BeforeAll
  static void schema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(dataSource, SimpleEventTypeRegistry.builder().build()).create();
  }

  private SagaId readable(SagaStatus status) {
    var id = SagaId.of("readable-" + UUID.randomUUID());
    store.create(id, type, new OrderState(status, Delivery.COURIER), status);
    return id;
  }

  private List<SagaId> unreadable(int count, SagaStatus status) {
    return IntStream.range(0, count)
        .mapToObj(
            i -> {
              var id = SagaId.of("unreadable-" + i + "-" + UUID.randomUUID());
              store.create(id, type, new FormerOrderState(status, "PICKUP"), status);
              return id;
            })
        .toList();
  }

  private SagaStatus status(SagaId id) {
    return store.loadRowFacts(id, type).orElseThrow().status();
  }

  /** Writes a state the running release reads, as a repair or an earlier release would. */
  private void repair(SagaId id, SagaStatus status) {
    long version = store.load(id, type, FormerOrderState.class).orElseThrow().version();
    store.update(id, type, new OrderState(status, Delivery.COURIER), status, version);
  }

  private void pollThreeTimes() {
    var timeouts =
        SagaTimeoutRunner.<OrderState>builder()
            .decider(new OrderSaga(type))
            .sagaStore(store)
            .commandBus(ACCEPTING_BUS)
            .stepLock(new SagaStepLock())
            .batchSize(BATCH)
            .clock(inTwoHours)
            .build();
    for (int i = 0; i < 3; i++) {
      timeouts.pollOnce();
    }
  }

  private void sweepThreeTimes() {
    var runner =
        SagaRunner.<OrderState>builder()
            .decider(new OrderSaga(type))
            .startWhen(event -> false)
            .extractSagaId(event -> SagaId.of("none"))
            .sagaStore(store)
            .sagaDeadLetterStore(new PostgresSagaDeadLetterStore(dataSource))
            .commandBus(ACCEPTING_BUS)
            .clock(inTwoHours)
            .forwardFence(false)
            .build();
    var sweeper =
        SagaCompensationRetrySweeper.<OrderState>builder()
            .sagaRunner(runner)
            .sagaStore(store)
            .retryInterval(Duration.ofSeconds(1))
            .giveUpAfter(Duration.ofMinutes(1))
            .batchSize(BATCH)
            .clock(inTwoHours)
            .build();
    for (int i = 0; i < 3; i++) {
      SagaCompensationRetrySweeperTestAccess.sweepOnce(sweeper);
    }
  }

  @Test
  void aDeadlineBehindOneUnreadableSagaIsActedOn() {
    unreadable(1, SagaStatus.RUNNING);
    var overdue = readable(SagaStatus.RUNNING);

    pollThreeTimes();

    assertThat(status(overdue)).isEqualTo(SagaStatus.COMPENSATED);
  }

  @Test
  void aDeadlineBehindBatchesOfUnreadableSagasIsActedOn() {
    unreadable(4 * BATCH, SagaStatus.RUNNING);
    var overdue = readable(SagaStatus.RUNNING);

    pollThreeTimes();

    assertThat(status(overdue)).isEqualTo(SagaStatus.COMPENSATED);
  }

  @Test
  void anUnreadableSagaPastItsDeadlineIsLeft_andCompensatedOnceReadable() {
    var id = unreadable(1, SagaStatus.RUNNING).getFirst();

    pollThreeTimes();
    assertThat(status(id)).isEqualTo(SagaStatus.RUNNING);

    repair(id, SagaStatus.RUNNING);
    pollThreeTimes();
    assertThat(status(id)).isEqualTo(SagaStatus.COMPENSATED);
  }

  @Test
  void aCompensationBehindOneUnreadableSagaIsRetried() {
    unreadable(1, SagaStatus.COMPENSATING);
    var stuck = readable(SagaStatus.COMPENSATING);

    sweepThreeTimes();

    assertThat(status(stuck)).isEqualTo(SagaStatus.COMPENSATED);
  }

  @Test
  void aCompensationBehindBatchesOfUnreadableSagasIsRetried() {
    unreadable(4 * BATCH, SagaStatus.COMPENSATING);
    var stuck = readable(SagaStatus.COMPENSATING);

    sweepThreeTimes();

    assertThat(status(stuck)).isEqualTo(SagaStatus.COMPENSATED);
  }

  @Test
  void anUnreadableCompensatingSagaIsLeftPastTheGiveUp_andCompensatedOnceReadable() {
    var id = unreadable(1, SagaStatus.COMPENSATING).getFirst();

    sweepThreeTimes();
    assertThat(status(id)).isEqualTo(SagaStatus.COMPENSATING);

    repair(id, SagaStatus.COMPENSATING);
    sweepThreeTimes();
    assertThat(status(id)).isEqualTo(SagaStatus.COMPENSATED);
  }
}
