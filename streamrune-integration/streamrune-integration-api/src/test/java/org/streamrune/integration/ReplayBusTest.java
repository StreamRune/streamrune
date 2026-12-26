package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;

class ReplayBusTest {

  private static final CommandBus KEYED = new Bus(true);
  private static final CommandBus PLAIN = new Bus(false);

  private record Bus(boolean supportsIdempotentExecution) implements CommandBus {
    @Override
    public <C extends Command> CommandResult execute(C command) {
      throw new UnsupportedOperationException();
    }
  }

  @Test
  void onlyABusInFrontOfTheOneThatDeduplicatesHidesIt() {
    assertThat(ReplayBus.hidesDeduplication(PLAIN, List.of(KEYED))).isTrue();
    assertThat(ReplayBus.hidesDeduplication(KEYED, List.of(KEYED))).isFalse();
    assertThat(ReplayBus.hidesDeduplication(PLAIN, List.of(PLAIN))).isFalse();
    assertThat(ReplayBus.hidesDeduplication(PLAIN, List.of())).isFalse();
    assertThat(ReplayBus.hidesDeduplication(PLAIN, List.of(KEYED, KEYED))).isFalse();
  }

  @Test
  void bothMessagesNameTheClassAndWhatItMustForward() {
    for (String message : List.of(ReplayBus.passedBy(Bus.class), ReplayBus.refused(Bus.class))) {
      assertThat(message)
          .contains(Bus.class.getName())
          .contains("extend ForwardingCommandBus")
          .contains(
              "supportsIdempotentExecution(), sagaFenceStorageIdentity() and execute(command, key)");
    }
  }
}
