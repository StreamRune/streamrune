package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.runtime.NamingQuarantineFixtures.BROKEN;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.NamingQuarantineFixtures.CorrelatedFlow;
import org.streamrune.runtime.NamingQuarantineFixtures.FlowState;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.test.FaultInjectingSagaDeadLetterStore;

/**
 * A naming quarantine of a correlated step: the start event's command commits, its reply {@code
 * StockReserved} dispatches {@code NotifyCustomer}, which commits, and {@code ShipOrder}, which is
 * refused. The saga is {@code FAULTED} out of {@code RUNNING}, its entry anchored at the reply's
 * timestamp; the replay evolves the reply from the stored state, answers {@code NotifyCustomer}
 * from the inbox, runs the rest once and restarts the deadline.
 */
class SagaCorrelatedStepQuarantineTest {

  /** A process stopping at a point. */
  static final class Crash extends Error {
    Crash(String point) {
      super("crash " + point);
    }
  }

  @Test
  void aCorrelatedStepStoppedBetweenTheEntryAndTheFaultConvergesAndItsReplayCompletes() {
    World w = new World(FIXED, new CorrelatedFlow());
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();
    LoadedSaga<FlowState> started = w.row("a");
    assertThat(started.genesisApplied()).isTrue();
    Instant createdDeadline = started.deadlineFrom();

    Node crashing = w.node(BROKEN, bus -> bus, w.sagas, crashAfterPublish(w.sagaDeadLetters));
    assertThatThrownBy(crashing::deliver).isInstanceOf(Crash.class);
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(w.row("a").deadLetterPending()).isTrue();

    w.node(BROKEN).deliver();

    LoadedSaga<FlowState> faulted = w.row("a");
    assertThat(faulted.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(faulted.preFaultStatus()).isEqualTo(SagaStatus.RUNNING);
    assertThat(faulted.deadlineFrom()).isEqualTo(createdDeadline);
    EventEnvelope trigger = firstOf(w, STOCK, "a");
    SagaDeadLetterEntry poison =
        w.entries("a").stream()
            .filter(e -> e.eventOffset().equals(trigger.globalOffset()))
            .findFirst()
            .orElseThrow();
    assertThat(poison.errorType()).isEqualTo(UnregisteredEventClassException.class.getName());
    assertThat(poison.firstReplayStartedAt()).isEqualTo(trigger.metadata().timestamp());
    assertThat(w.deciders.ship.decisions).as("the redelivery completed the fault").hasValue(1);
    assertThat(w.deciders.notify.decisions).hasValue(1);
    assertThat(w.deciders.refund.decisions).hasValue(0);

    w.clock.advance(Duration.ofMinutes(10));
    broken.timeouts().pollCycle(cutoff(w));
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.FAULTED);

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsOnly(ReplayOutcome.REPLAYED);
    LoadedSaga<FlowState> replayed = w.row("a");
    assertThat(replayed.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(replayed.deadlineFrom()).isEqualTo(w.clock.instant());
    assertThat(replayed.deadLetterPending()).isFalse();
    assertThat(w.entries("a")).isEmpty();
    fixed.timeouts().pollCycle(cutoff(w));
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);

    fixed.deliver();
    assertCompletedOnce(w);
  }

  @Test
  void aReplayOfACorrelatedStepStoppedAfterItsEventWriteConvergesWhenRunAgain() {
    World w = new World(FIXED, new CorrelatedFlow());
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();
    broken.deliver();
    broken.deliver(); // the reply of NotifyCustomer is held behind the entry
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.FAULTED);

    Node crashing =
        w.node(
            FIXED,
            bus -> bus,
            SagaNamingQuarantineCrashPointTest.crashAfterReplayedEventWrite(w.sagas),
            w.sagaDeadLetters);
    assertThatThrownBy(() -> crashing.replayer().replayAll(sagaId("a")))
        .isInstanceOf(SagaNamingQuarantineCrashPointTest.Crash.class);

    Node rerun = w.node(FIXED);
    rerun.deliver(); // a live event arriving before the rerun is held behind the backlog
    assertThat(rerun.replayer().replayAll(sagaId("a"))).isNotEmpty();
    assertThat(w.entries("a")).isEmpty();
    rerun.deliver();
    assertCompletedOnce(w);
  }

  private static void assertCompletedOnce(World w) {
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(w.deciders.reserve.decisions).hasValue(1);
    assertThat(w.deciders.notify.decisions).hasValue(1);
    assertThat(w.deciders.ship.decisions).as("refused once, committed once").hasValue(2);
    assertThat(w.deciders.open.decisions).hasValue(1);
    assertThat(w.deciders.refund.decisions).hasValue(0);
  }

  private static EventEnvelope firstOf(
      World w, org.streamrune.core.types.AggregateType type, String id) {
    return w.events
        .readStream(StreamId.of(type, AggregateId.of(id)), Version.initial(), 1)
        .getFirst();
  }

  private static Instant cutoff(World w) {
    return w.clock.instant().minus(Duration.ofMinutes(5));
  }

  private static SagaDeadLetterStore crashAfterPublish(SagaDeadLetterStore store) {
    return new FaultInjectingSagaDeadLetterStore(store) {
      @Override
      public void publishShielded(SagaDeadLetterEntry entry) {
        super.publishShielded(entry);
        throw new Crash("after publishShielded");
      }
    };
  }
}
