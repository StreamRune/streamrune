package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.runtime.SagaForwardFenceBuilderTest.OrderSaga;
import org.streamrune.runtime.SagaForwardFenceBuilderTest.State;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * The replayer and the compensation-retry sweeper read a saga in the store they are given and step
 * it through their runner, so both must be over the same rows.
 */
class SagaComponentStoreTest {

  private final InMemorySagaStore rows = new InMemorySagaStore();
  private final InMemorySagaStore otherRows = new InMemorySagaStore();
  private final SagaRunner<State> runner =
      SagaRunner.<State>builder()
          .decider(new OrderSaga())
          .startWhen(event -> true)
          .extractSagaId(event -> SagaId.of("saga"))
          .correlateByEventData((stream, event) -> Optional.empty())
          .sagaStore(rows)
          .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(rows))
          .commandBus(bus())
          .forwardFence(false)
          .build();

  private static CommandBus bus() {
    CommandBus bus = mock(CommandBus.class);
    when(bus.supportsIdempotentExecution()).thenReturn(true);
    return bus;
  }

  private SagaDeadLetterReplayer.Builder replayer(SagaStore store) {
    return SagaDeadLetterReplayer.builder()
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(rows))
        .sagaStore(store)
        .eventStore(new InMemoryEventStore(SimpleEventTypeRegistry.builder().build()))
        .sagaRunner(runner);
  }

  private SagaCompensationRetrySweeper.Builder<State> sweeper(SagaStore store) {
    return SagaCompensationRetrySweeper.<State>builder().sagaRunner(runner).sagaStore(store);
  }

  @Test
  void aReplayerOverOtherRowsThanItsRunnerIsRefused() {
    assertThatThrownBy(() -> replayer(otherRows).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("SagaDeadLetterReplayer: sagaStore does not keep the rows")
        .hasMessageContaining("saga type 'state'");
  }

  @Test
  void aSweeperOverOtherRowsThanItsRunnerIsBuiltWithAWarning() {
    try (var log = new CapturedLog(SagaTypeOwnership.class);
        var sweeper = sweeper(otherRows).build()) {
      assertThat(sweeper).isNotNull();
      assertThat(log.warnings())
          .singleElement()
          .asString()
          .startsWith("The compensation-retry sweeper of saga type state reads a")
          .contains("another storageIdentity()");
    }
  }

  @Test
  void aStoreThatWrapsTheRowsOfTheRunnerIsAccepted() {
    var wrapped = new ForwardingSagaStore(rows);

    assertThat(replayer(wrapped).build()).isNotNull();
    try (var log = new CapturedLog(SagaTypeOwnership.class);
        var sweeper = sweeper(wrapped).build()) {
      assertThat(sweeper).isNotNull();
      assertThat(log.warnings()).isEmpty();
    }
  }
}
