package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.SagaType;
import org.streamrune.runtime.NamingQuarantineFixtures.Flow;
import org.streamrune.runtime.NamingQuarantineFixtures.FlowState;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.World;

/**
 * A saga's name changed by drain-and-switch, end to end over one set of stores, and rolled back:
 * the saga's subscription is renamed with the saga, so each name's replies wait behind a checkpoint
 * of their own.
 */
class SagaRenameAcrossReleasesTest {

  static final SagaType OLD = SagaType.of("flow-state");
  static final SagaType NEW = SagaType.of("flow-renamed");

  /** The flow, whose declared name a test switches between two releases. */
  static final class RenamableFlow extends Flow {
    volatile SagaType name = OLD;

    @Override
    public SagaType sagaType() {
      return name;
    }
  }

  private static int[] decisions(World w) {
    return new int[] {
      w.deciders.reserve.decisions.get(),
      w.deciders.ship.decisions.get(),
      w.deciders.notify.decisions.get(),
      w.deciders.refund.decisions.get()
    };
  }

  /**
   * A rollback across a rename, with the subscription renamed with the saga: the old release reads
   * its own subscription from its own checkpoint, quarantines nothing of its own and runs nothing
   * twice; on its return the new release reads the reply of the saga it started and completes it.
   */
  @Test
  void aRollbackAcrossARename_withTheSubscriptionRenamedWithTheSaga_completesTheNewNamesSaga() {
    var flow = new RenamableFlow();
    var w = new World(NamingQuarantineFixtures.FIXED, flow);
    Node old = w.node(NamingQuarantineFixtures.FIXED);
    old.place("a", false);
    old.deliver();
    old.deliver();
    long checkpointOfTheOldSubscription = w.checkpoint;
    // The drain-and-switch: saga a ended under the old name; its row is retyped.
    var rowA =
        w.sagas.load(NamingQuarantineFixtures.sagaId("a"), OLD, FlowState.class).orElseThrow();
    assertThat(rowA.status()).isEqualTo(SagaStatus.COMPLETED);
    w.sagas.delete(NamingQuarantineFixtures.sagaId("a"), OLD);
    w.sagas.create(NamingQuarantineFixtures.sagaId("a"), NEW, rowA.state(), SagaStatus.COMPLETED);
    // N+1 on the renamed subscription, its checkpoint at the head: saga b starts.
    flow.name = NEW;
    Node renamed = w.node(NamingQuarantineFixtures.FIXED);
    renamed.place("b", false);
    renamed.deliver();
    long checkpointOfTheNewSubscription = w.checkpoint;
    assertThat(
            w.sagas
                .load(NamingQuarantineFixtures.sagaId("b"), NEW, FlowState.class)
                .orElseThrow()
                .status())
        .isEqualTo(SagaStatus.RUNNING);
    int[] beforeTheRollback = decisions(w);

    // The rollback: N runs its own subscription from its own checkpoint.
    flow.name = OLD;
    Node again = w.node(NamingQuarantineFixtures.FIXED);
    w.checkpoint = checkpointOfTheOldSubscription;
    again.deliver();
    again.deliver();
    assertThat(decisions(w)).as("nothing runs twice").isEqualTo(beforeTheRollback);

    // The old release quarantined b's start as a collision of its own type, with a target: the
    // start check of N+1 refuses it until the old release discards it (nothing ran for it).
    var collision = w.sagaDeadLetters.findAll(10);
    assertThat(collision)
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.sagaType()).isEqualTo(OLD);
              assertThat(e.targetSagaId()).isEqualTo(NamingQuarantineFixtures.sagaId("b"));
            });
    flow.name = NEW;
    Node back = w.node(NamingQuarantineFixtures.FIXED);
    assertThat(
            org.assertj.core.api.Assertions.catchThrowable(
                () ->
                    SagaTypeOwnership.requireNoUnclaimedRows(
                        java.util.List.of(back.runner()),
                        java.util.List.of(),
                        java.util.List.of(w.sagas),
                        java.util.List.of(w.sagaDeadLetters),
                        null,
                        java.util.List.of())))
        .hasMessageContaining("flow-state: no saga that is not over; saga dead letters");
    assertThat(again.replayer().discard(null, collision.getFirst().eventOffset())).isTrue();
    SagaTypeOwnership.requireNoUnclaimedRows(
        java.util.List.of(back.runner()),
        java.util.List.of(),
        java.util.List.of(w.sagas),
        java.util.List.of(w.sagaDeadLetters),
        null,
        java.util.List.of());

    // N+1 returns on its own subscription, at its own checkpoint.
    w.checkpoint = checkpointOfTheNewSubscription;
    back.deliver();
    back.deliver();

    assertThat(
            w.sagas
                .load(NamingQuarantineFixtures.sagaId("b"), NEW, FlowState.class)
                .orElseThrow()
                .status())
        .isEqualTo(SagaStatus.COMPLETED);
    assertThat(w.deciders.refund.decisions.get()).as("nothing compensated").isZero();
    assertThat(decisions(w)).isEqualTo(beforeTheRollback);
  }

  /**
   * The drain-and-switch with the ended row retyped and the subscription renamed, its checkpoint at
   * offset 0: every old start meets a terminal row of its own name, so nothing runs again and
   * nothing is quarantined.
   */
  @Test
  void aDrainAndSwitchWithTheRowRetyped_runsNothingAgain() {
    var flow = new RenamableFlow();
    var w = new World(NamingQuarantineFixtures.FIXED, flow);
    Node old = w.node(NamingQuarantineFixtures.FIXED);
    old.place("a", false);
    old.deliver();
    old.deliver();
    int[] drained = decisions(w);
    var row =
        w.sagas.load(NamingQuarantineFixtures.sagaId("a"), OLD, FlowState.class).orElseThrow();
    w.sagas.delete(NamingQuarantineFixtures.sagaId("a"), OLD);
    w.sagas.create(NamingQuarantineFixtures.sagaId("a"), NEW, row.state(), SagaStatus.COMPLETED);

    flow.name = NEW;
    Node renamed = w.node(NamingQuarantineFixtures.FIXED);
    w.checkpoint = 0;
    renamed.deliver();
    renamed.deliver();

    assertThat(decisions(w)).isEqualTo(drained);
    assertThat(w.sagaDeadLetters.findAll(10)).isEmpty();
  }
}
