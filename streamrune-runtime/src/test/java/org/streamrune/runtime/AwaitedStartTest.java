package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.runtime.AwaitedStart.Status;

/** A caller that waits for a start goes on when the consumer runs, and fails otherwise. */
class AwaitedStartTest {

  @Test
  void aConsumerThatRuns_passes_withOrWithoutARecordedStart() {
    var begun = AwaitedStart.begun(GlobalOffset.of(3));

    assertThat(begun.orElseThrow()).isSameAs(begun);
    assertThat(begun.offset()).contains(GlobalOffset.of(3));
    assertThat(AwaitedStart.runsWithoutRecord().orElseThrow().offset()).isEmpty();
  }

  @Test
  void aTimeoutAndAnEndedConsumer_throw() {
    assertThatThrownBy(() -> AwaitedStart.timedOut().orElseThrow())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("No start is recorded yet");
    assertThatThrownBy(() -> AwaitedStart.ended().orElseThrow())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("The consumer has stopped without a start");
  }

  @Test
  void anOffsetBelongsToBegunAlone() {
    Optional<GlobalOffset> none = Optional.empty();
    Optional<GlobalOffset> some = Optional.of(GlobalOffset.initial());

    assertThatThrownBy(() -> new AwaitedStart(Status.BEGUN, none))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new AwaitedStart(Status.ENDED, some))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
