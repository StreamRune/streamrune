package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.SAGA_TYPE;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.NamingQuarantineFixtures.FlowState;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.OrderShipped;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.TestEventTypes;

/**
 * The name a saga declares is what every stored value of the saga carries: its row, the origin and
 * the correlation id in the metadata of the events its commands produce, its idempotency keys and
 * its lease; and a runner routes a reply by that name.
 */
class SagaNameInStoredValuesTest {

  @Test
  void theSagaNameIsInTheRowTheOriginTheCorrelationIdTheKeysAndTheLease() {
    World world = new World();
    Node node = world.node(FIXED);

    node.place("o-1", false);
    node.deliver();

    assertThat(world.row("o-1").status()).isEqualTo(SagaStatus.RUNNING);
    EventEnvelope reserved =
        world
            .events
            .readStream(StreamId.of(STOCK, AggregateId.of("o-1")), Version.initial(), 1)
            .getFirst();
    assertThat(reserved.metadata().sagaOrigin())
        .isEqualTo(SagaOrigin.dispatchedBy(SAGA_TYPE, sagaId("o-1")));
    assertThat(reserved.metadata().sagaOrigin().sagaType().value()).isEqualTo("flow-state");
    assertThat(reserved.metadata().correlationId())
        .isEqualTo(CorrelationId.of("streamrune:saga:flow-state:saga-o-1"));

    long trigger =
        world
            .events
            .readStream(
                StreamId.of(NamingQuarantineFixtures.ORDERS, AggregateId.of("o-1")),
                Version.initial(),
                1)
            .getFirst()
            .globalOffset()
            .value();
    for (int index = 0; index < 3; index++) {
      assertThat(
              world.inbox.find(
                  new IdempotencyKey("saga:flow-state:saga-o-1:" + trigger + ":" + index)))
          .as("forward command %d is keyed under the saga name", index)
          .isPresent();
    }
    assertThat(node.runner().lease().name()).isEqualTo(SubscriptionName.of("saga:flow-state"));
    assertThat(node.runner().sagaType()).isEqualTo(SAGA_TYPE);
  }

  /**
   * A reply routes by the origin's saga type, compared with the runner's name: an origin of another
   * name is not this saga's, whatever its saga id.
   */
  @Test
  void aReplyRoutesByTheSagaNameOfItsOrigin() {
    World world = new World();
    Node node = world.node(FIXED);

    assertThat(node.runner().resolveTarget(reply(SAGA_TYPE)))
        .contains(new SagaRunner.ReplayTarget(sagaId("o-1"), false));
    assertThat(node.runner().resolveTarget(reply(SagaType.of("flow-state-v2"))))
        .as("an origin of another name falls through to correlateByEventData")
        .isEmpty();
  }

  private static EventEnvelope reply(SagaType origin) {
    DomainEvent event = new OrderShipped("o-1");
    return new EventEnvelope(
        GlobalOffset.of(40L),
        StreamId.of(NamingQuarantineFixtures.SHIPMENTS, AggregateId.of("o-1")),
        new Version(1L),
        TestEventTypes.simpleName(event.getClass()),
        event,
        new EventMetadata(
            EventId.of("evt-reply"),
            CommandId.of("cmd-reply"),
            null,
            CorrelationId.of("corr-reply"),
            null,
            null,
            Instant.now(),
            Map.of(),
            SagaOrigin.dispatchedBy(origin, sagaId("o-1"))));
  }

  /** A saga that counts the reads of its name. */
  static final class Counted implements SagaOrchestrator<FlowState>, SagaDecider<FlowState> {
    final NamingQuarantineFixtures.Flow flow = new NamingQuarantineFixtures.Flow();
    final AtomicInteger reads = new AtomicInteger();
    SagaType name = SAGA_TYPE;
    RuntimeException failure;

    @Override
    public SagaType sagaType() {
      reads.incrementAndGet();
      if (failure != null) {
        throw failure;
      }
      return name;
    }

    @Override
    public Class<FlowState> stateType() {
      return flow.stateType();
    }

    @Override
    public FlowState initialState(SagaId sagaId) {
      return flow.initialState(sagaId);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return flow.isStartEvent(event);
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return flow.extractSagaId(event);
    }

    @Override
    public FlowState evolve(FlowState state, EventEnvelope event) {
      return flow.evolve(state, event);
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      return flow.handle(state, event);
    }

    @Override
    public List<SagaCommand> compensate(FlowState state, Throwable failure, SagaCommand failed) {
      return flow.compensate(state, failure, failed);
    }

    @Override
    public Optional<Duration> timeout() {
      return flow.timeout();
    }
  }

  private static SagaRunner<FlowState> runnerOf(Counted saga, Node node, InMemorySagaStore store) {
    return SagaRunner.<FlowState>builder()
        .orchestrator(saga)
        .sagaStore(store)
        .commandBus(node.bus())
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(store))
        .build();
  }

  /** Each runner reads the name once, when it is built; no step, claim or replay asks again. */
  @Test
  void eachRunnerReadsTheNameOnce() {
    World world = new World();
    Node node = world.node(FIXED);
    Counted saga = new Counted();

    SagaRunner<FlowState> runner = runnerOf(saga, node, world.sagas);
    assertThat(saga.reads).hasValue(1);
    SagaTimeoutRunner<FlowState> timeouts =
        SagaTimeoutRunner.<FlowState>builder()
            .decider(saga)
            .sagaStore(world.sagas)
            .commandBus(node.bus())
            .sagaRunner(runner)
            .build();
    assertThat(saga.reads).hasValue(2);
    SagaCompensationRetrySweeper.<FlowState>builder()
        .sagaRunner(runner)
        .sagaStore(world.sagas)
        .leadership(SubscriptionLeadership.NOOP)
        .build();
    SagaDeadLetterReplayer.builder()
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(world.sagas))
        .sagaStore(world.sagas)
        .eventStore(world.events)
        .sagaRunner(runner)
        .build();
    assertThat(saga.reads).as("the sweeper and the replayer take the runner's").hasValue(2);

    node.place("o-2", false);
    List<EventEnvelope> page = world.events.readGlobalStream(GlobalOffset.initial(), 100);
    runner.asEventListener().onEvents(page);
    timeouts.pollCycle(Instant.now().plus(Duration.ofDays(1)));

    assertThat(saga.reads).as("no delivery or poll reads it again").hasValue(2);
    assertThat(world.sagas.load(sagaId("o-2"), SAGA_TYPE, FlowState.class)).isPresent();
  }

  @Test
  void aSagaThatDeclaresNoName_isRefusedWhenItsRunnerIsBuilt() {
    World world = new World();
    Node node = world.node(FIXED);
    Counted nameless = new Counted();
    nameless.name = null;
    Counted failing = new Counted();
    failing.failure = new IllegalArgumentException("SagaType value must match the syntax");

    assertThatThrownBy(() -> runnerOf(nameless, node, new InMemorySagaStore()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(Counted.class.getName() + ".sagaType() returned null");
    assertThatThrownBy(() -> runnerOf(failing, node, new InMemorySagaStore()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(Counted.class.getName() + ".sagaType() failed")
        .hasCauseInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                SagaTimeoutRunner.<FlowState>builder()
                    .decider(nameless)
                    .sagaStore(world.sagas)
                    .commandBus(node.bus())
                    .stepLock(new SagaStepLock())
                    .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("sagaType() returned null");
  }
}
