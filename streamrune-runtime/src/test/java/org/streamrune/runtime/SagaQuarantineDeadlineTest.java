package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.NamingQuarantineFixtures.BROKEN;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.runtime.NamingQuarantineFixtures.FlowState;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.test.FaultInjectingCommandBus;
import org.streamrune.test.FaultInjectingSagaStore;

/**
 * A quarantined saga's forward deadline restarts when the replay takes it out of {@code FAULTED}:
 * time spent quarantined does not count against its {@code timeout()} (five minutes here), so a
 * saga replayed after its deadline is not claimed by the next timeout poll, completes on its next
 * events, and is claimed only a whole timeout after the replay. A timeout claim made from a row
 * read before the quarantine loses its compare-and-swap after the replay.
 */
class SagaQuarantineDeadlineTest {

  @Test
  void aSagaReplayedPastItsDeadlineIsNotClaimedAndCompletes() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();
    Instant createdAt = w.clock.instant();

    w.clock.advance(Duration.ofMinutes(10));
    broken.timeouts().pollCycle(cutoff(w));
    assertThat(w.row("a").status()).as("FAULTED is not claimed").isEqualTo(SagaStatus.FAULTED);
    assertThat(w.row("a").deadlineFrom()).isEqualTo(createdAt);

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsOnly(ReplayOutcome.REPLAYED);
    LoadedSaga<FlowState> replayed = w.row("a");
    assertThat(replayed.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(replayed.deadlineFrom()).as("restarted by the replay").isEqualTo(w.clock.instant());

    fixed.timeouts().pollCycle(cutoff(w));
    w.clock.advance(Duration.ofMinutes(1));
    fixed.timeouts().pollCycle(cutoff(w));
    assertThat(w.row("a").status()).as("not claimed").isEqualTo(SagaStatus.RUNNING);
    assertThat(w.deciders.refund.decisions).hasValue(0);

    fixed.deliver();
    SagaNamingQuarantineTest.assertCompletedOnce(w, "a");
  }

  @Test
  void aReplayedSagaIsClaimedOnlyAWholeTimeoutAfterTheReplay() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();
    w.clock.advance(Duration.ofMinutes(10));
    Node fixed = w.node(FIXED);
    fixed.replayer().replayAll(sagaId("a"));

    w.clock.advance(Duration.ofMinutes(4));
    fixed.timeouts().pollCycle(cutoff(w));
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);

    w.clock.advance(Duration.ofMinutes(2));
    fixed.timeouts().pollCycle(cutoff(w));
    assertThat(w.row("a").status().isTerminal() || w.row("a").status() == SagaStatus.COMPENSATING)
        .as("claimed once a whole timeout has passed since the replay")
        .isTrue();
    assertThat(w.deciders.refund.decisions).hasValue(1);
  }

  /** The deadline restarts for every un-fault of a forward fault, an orchestrator poison's too. */
  @Test
  void anOrchestratorPoisonReplayedPastTheDeadlineGetsAFreshDeadline() {
    World w = new World();
    w.flow.handleFailure = new IllegalStateException("handle defect");
    Node node = w.node(FIXED);
    node.place("a", false);
    node.deliver();
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(w.entries("a").getFirst().firstReplayStartedAt())
        .as("an orchestrator poison is raised before any dispatch: no anchor")
        .isNull();

    w.clock.advance(Duration.ofMinutes(10));
    w.flow.handleFailure = null;
    assertThat(node.replayer().replayAll(sagaId("a"))).containsOnly(ReplayOutcome.REPLAYED);
    assertThat(w.row("a").deadlineFrom()).isEqualTo(w.clock.instant());

    node.timeouts().pollCycle(cutoff(w));
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);
    node.deliver();
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(w.deciders.refund.decisions).hasValue(0);
  }

  /**
   * A timeout runner read the row while it was forward, before the quarantine; it claims after the
   * replay. The fault and the un-fault each moved the version, so the claim's compare-and-swap
   * fails and nothing is compensated.
   */
  @Test
  void aClaimFromARowReadBeforeTheQuarantineLosesItsCompareAndSwapAfterTheReplay() {
    World w = new World();
    AtomicReference<LoadedSaga<FlowState>> beforeTheFault = new AtomicReference<>();
    SagaStore watching =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public boolean markFaulted(SagaId sagaId, SagaType sagaType, long expectedVersion) {
            beforeTheFault.compareAndSet(
                null, w.sagas.load(sagaId, sagaType, FlowState.class).orElseThrow());
            return super.markFaulted(sagaId, sagaType, expectedVersion);
          }
        };
    Node broken = w.node(BROKEN, bus -> bus, watching, w.sagaDeadLetters);
    broken.place("a", true);
    broken.deliver();
    assertThat(beforeTheFault.get().status()).isEqualTo(SagaStatus.RUNNING);

    w.clock.advance(Duration.ofMinutes(10));
    Node fixed = w.node(FIXED);
    fixed.replayer().replayAll(sagaId("a"));
    long replayedVersion = w.row("a").version();

    SagaStore stale =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          @SuppressWarnings("unchecked")
          public <S extends SagaState> Optional<LoadedSaga<S>> load(
              SagaId sagaId, SagaType sagaType, Class<S> stateType) {
            return Optional.of((LoadedSaga<S>) beforeTheFault.get());
          }
        };
    Node lateTimeouts = w.node(FIXED, bus -> bus, w.sagas, w.sagaDeadLetters, stale);
    lateTimeouts.timeouts().processTimedOutSaga(sagaId("a"));

    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(w.row("a").version()).isEqualTo(replayedVersion);
    assertThat(w.deciders.refund.decisions).as("the stale claim compensated nothing").hasValue(0);
  }

  /**
   * A poll selects a saga past its deadline while it is forward; before the poll claims it, the
   * saga is quarantined and replayed, which restarts its deadline. The poll leaves it alone.
   */
  @Test
  void aSelectionMadeBeforeTheQuarantineIsNotClaimedAfterTheReplay() {
    World w = new World();
    Node stopped =
        w.node(
            BROKEN,
            bus ->
                new FaultInjectingCommandBus(bus) {
                  @Override
                  public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
                    throw new SagaNamingQuarantineCrashPointTest.Crash("before " + command);
                  }
                },
            w.sagas,
            w.sagaDeadLetters);
    stopped.place("a", true);
    try {
      stopped.deliver();
    } catch (SagaNamingQuarantineCrashPointTest.Crash expected) {
      // the process stopped before the step's first command: the genesis-pending row, RUNNING
    }
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);
    w.clock.advance(Duration.ofMinutes(10));

    AtomicBoolean once = new AtomicBoolean(true);
    SagaStore quarantinedAndReplayedAfterTheQuery =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public List<SagaId> findTimedOut(SagaType sagaType, Instant cutoff, int limit) {
            List<SagaId> selected = super.findTimedOut(sagaType, cutoff, limit);
            if (once.getAndSet(false)) {
              w.node(BROKEN).deliver();
              w.node(FIXED).replayer().replayAll(sagaId("a"));
            }
            return selected;
          }
        };
    Node poll =
        w.node(FIXED, bus -> bus, w.sagas, w.sagaDeadLetters, quarantinedAndReplayedAfterTheQuery);
    poll.timeouts().pollCycle(cutoff(w));

    assertThat(once).as("the poll's query selected the saga").isFalse();
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(w.deciders.refund.decisions).as("nothing compensated").hasValue(0);
    poll.deliver();
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPLETED);
  }

  /**
   * Two poll cycles of one runner overlap: the first selects the saga past its deadline, the saga
   * is quarantined and replayed, and a second cycle runs to its end before the first claims. Each
   * cycle keeps its own cutoff, so the first still leaves the restarted saga alone.
   */
  @Test
  void anOverlappingPollCycleDoesNotTakeTheFirstCyclesCutoff() {
    World w = new World();
    Node stopped =
        w.node(
            BROKEN,
            bus ->
                new FaultInjectingCommandBus(bus) {
                  @Override
                  public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
                    throw new SagaNamingQuarantineCrashPointTest.Crash("before " + command);
                  }
                },
            w.sagas,
            w.sagaDeadLetters);
    stopped.place("a", true);
    try {
      stopped.deliver();
    } catch (SagaNamingQuarantineCrashPointTest.Crash expected) {
      // the genesis-pending row, RUNNING
    }
    w.clock.advance(Duration.ofMinutes(10));

    AtomicReference<Node> poll = new AtomicReference<>();
    AtomicBoolean once = new AtomicBoolean(true);
    SagaStore secondCycleInsideTheFirst =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public List<SagaId> findTimedOut(SagaType sagaType, Instant cutoff, int limit) {
            List<SagaId> selected = super.findTimedOut(sagaType, cutoff, limit);
            if (once.getAndSet(false)) {
              w.node(BROKEN).deliver();
              w.node(FIXED).replayer().replayAll(sagaId("a"));
              poll.get().timeouts().pollCycle(cutoff); // a second cycle, run to its end
            }
            return selected;
          }
        };
    poll.set(w.node(FIXED, bus -> bus, w.sagas, w.sagaDeadLetters, secondCycleInsideTheFirst));
    poll.get().timeouts().pollCycle(cutoff(w));

    assertThat(once).isFalse();
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(w.deciders.refund.decisions).as("nothing compensated").hasValue(0);
  }

  /** The cutoff of a poll now: the saga's five-minute timeout before the clock. */
  private static Instant cutoff(World w) {
    return w.clock.instant().minus(Duration.ofMinutes(5));
  }
}
