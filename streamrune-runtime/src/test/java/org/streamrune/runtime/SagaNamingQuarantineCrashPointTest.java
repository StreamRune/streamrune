package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.runtime.NamingQuarantineFixtures.BROKEN;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.saga.SagaStore.AppliedEvent;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.ReserveStock;
import org.streamrune.runtime.NamingQuarantineFixtures.ShipOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.test.FaultInjectingCommandBus;
import org.streamrune.test.FaultInjectingSagaDeadLetterStore;
import org.streamrune.test.FaultInjectingSagaStore;

/**
 * The crash points of a naming quarantine and of its replay: a process stops at one of them (the
 * decorated call throws {@link Crash}, an {@link Error} no classifier reads), and a fresh process
 * over the same stores delivers the event again from the unmoved checkpoint, or runs {@code
 * replayAll} again. Every rerun converges: the saga is {@code FAULTED} with one dead-letter entry,
 * nothing compensated and the committed command stored once; after the fix the replay completes the
 * saga, each command storing its event once.
 */
class SagaNamingQuarantineCrashPointTest {

  /** A process stopping at a point. */
  static final class Crash extends Error {
    Crash(String point) {
      super("crash " + point);
    }
  }

  /** Where the first delivery stops. */
  enum DeliveryPoint {
    /** Nothing of the step is stored: the genesis-pending row only. */
    BEFORE_FIRST_COMMAND,
    /** The first command committed (its event and inbox row); the refused one is not reached. */
    AFTER_FIRST_COMMAND,
    /** The refusal is classified; the entry and the shield (one write) are not written. */
    BEFORE_POISON_ENTRY,
    /** The entry and the shield are written; the fault write is not. */
    AFTER_POISON_ENTRY,
    /** The saga is FAULTED; the checkpoint is not moved. */
    AFTER_FAULT_WRITE
  }

  @ParameterizedTest
  @EnumSource(DeliveryPoint.class)
  void aDeliveryStoppedAtAnyPointConvergesOnTheQuarantineAndTheReplayCompletesIt(
      DeliveryPoint point) {
    World w = new World();
    Node crashing = crashingDelivery(w, point);
    crashing.place("a", true);

    assertThatThrownBy(crashing::deliver).isInstanceOf(Crash.class);
    assertThat(w.checkpoint).as("the checkpoint is not moved").isZero();

    Node redelivery = w.node(BROKEN);
    redelivery.deliver();

    SagaNamingQuarantineTest.assertQuarantined(w, "a", UnregisteredEventClassException.class);
    assertThat(w.deciders.reserve.decisions)
        .as("a command committed before the stop answers from the inbox")
        .hasValue(1);

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a")))
        .isNotEmpty()
        .containsOnly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    SagaNamingQuarantineTest.assertCompletedOnce(w, "a");
    assertThat(w.deciders.reserve.decisions).hasValue(1);
    assertThat(w.deciders.notify.decisions).hasValue(1);
  }

  /** Where the replay after the fix stops. */
  enum ReplayPoint {
    /** The refused command of the first delivery committed; the next one is not reached. */
    AFTER_REFUSED_COMMAND,
    /** Every command committed; the saga row did not record the event. */
    BEFORE_EVENT_WRITE,
    /** The saga row recorded the event (un-faulted); the entry is not discarded. */
    AFTER_EVENT_WRITE
  }

  @ParameterizedTest
  @EnumSource(ReplayPoint.class)
  void aReplayStoppedAtAnyPointConvergesWhenRunAgain(ReplayPoint point) {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();
    SagaNamingQuarantineTest.assertQuarantined(w, "a", UnregisteredEventClassException.class);

    Node crashing = crashingReplay(w, point);
    assertThatThrownBy(() -> crashing.replayer().replayAll(sagaId("a"))).isInstanceOf(Crash.class);
    assertThat(w.entries("a")).as("the entry stays until the replay completes").hasSize(1);

    Node rerun = w.node(FIXED);
    assertThat(rerun.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.REPLAYED);
    rerun.deliver();
    SagaNamingQuarantineTest.assertCompletedOnce(w, "a");
    assertThat(w.deciders.reserve.decisions).hasValue(1);
    assertThat(w.deciders.ship.decisions).as("refused once, committed once").hasValue(2);
    assertThat(w.deciders.notify.decisions).hasValue(1);
  }

  /** A replay before the fix is still poison; the entry stays and the fixed replay completes. */
  @Test
  void aStillPoisonReplayKeepsTheEntryAndTheCommittedCommand() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();

    assertThat(broken.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STILL_POISON);
    assertThat(broken.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STILL_POISON);
    SagaNamingQuarantineTest.assertQuarantined(w, "a", UnregisteredEventClassException.class);
    assertThat(w.deciders.reserve.decisions).hasValue(1);

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    SagaNamingQuarantineTest.assertCompletedOnce(w, "a");
  }

  private static Node crashingDelivery(World w, DeliveryPoint point) {
    return switch (point) {
      case BEFORE_FIRST_COMMAND ->
          w.node(BROKEN, crashOnCommand(ReserveStock.class, false), w.sagas, w.sagaDeadLetters);
      case AFTER_FIRST_COMMAND ->
          w.node(BROKEN, crashOnCommand(ReserveStock.class, true), w.sagas, w.sagaDeadLetters);
      case BEFORE_POISON_ENTRY ->
          w.node(BROKEN, bus -> bus, w.sagas, crashOnPublish(w.sagaDeadLetters, false));
      case AFTER_POISON_ENTRY ->
          w.node(BROKEN, bus -> bus, w.sagas, crashOnPublish(w.sagaDeadLetters, true));
      case AFTER_FAULT_WRITE ->
          w.node(BROKEN, bus -> bus, crashAfterFault(w.sagas), w.sagaDeadLetters);
    };
  }

  private static Node crashingReplay(World w, ReplayPoint point) {
    return switch (point) {
      case AFTER_REFUSED_COMMAND ->
          w.node(FIXED, crashOnCommand(ShipOrder.class, true), w.sagas, w.sagaDeadLetters);
      case BEFORE_EVENT_WRITE ->
          w.node(FIXED, bus -> bus, crashBeforeEventWrite(w.sagas), w.sagaDeadLetters);
      case AFTER_EVENT_WRITE ->
          w.node(FIXED, bus -> bus, crashAfterReplayedEventWrite(w.sagas), w.sagaDeadLetters);
    };
  }

  /** A bus that stops at the first command of {@code type}, before or after it ran. */
  private static Function<CommandBus, CommandBus> crashOnCommand(
      Class<? extends Command> type, boolean afterItRan) {
    return bus ->
        new FaultInjectingCommandBus(bus) {
          @Override
          public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
            if (type.isInstance(command) && !afterItRan) {
              throw new Crash("before " + type.getSimpleName());
            }
            CommandResult result = super.execute(command, key);
            if (type.isInstance(command)) {
              throw new Crash("after " + type.getSimpleName());
            }
            return result;
          }
        };
  }

  private static SagaDeadLetterStore crashOnPublish(SagaDeadLetterStore store, boolean after) {
    return new FaultInjectingSagaDeadLetterStore(store) {
      @Override
      public void publishShielded(SagaDeadLetterEntry entry) {
        if (!after) {
          throw new Crash("before publishShielded");
        }
        super.publishShielded(entry);
        throw new Crash("after publishShielded");
      }
    };
  }

  private static SagaStore crashAfterFault(SagaStore store) {
    return new FaultInjectingSagaStore(store) {
      @Override
      public boolean markFaulted(SagaId sagaId, SagaType sagaType, long expectedVersion) {
        super.markFaulted(sagaId, sagaType, expectedVersion);
        throw new Crash("after markFaulted");
      }
    };
  }

  /** A store that stops after the first event write of a replay. */
  static SagaStore crashAfterReplayedEventWrite(SagaStore store) {
    return new FaultInjectingSagaStore(store) {
      private boolean crashed;

      @Override
      public void applyEvent(
          SagaId sagaId,
          SagaType sagaType,
          SagaState state,
          SagaStatus status,
          long expectedVersion,
          AppliedEvent applied) {
        super.applyEvent(sagaId, sagaType, state, status, expectedVersion, applied);
        if (applied.replayRedrive() && !crashed) {
          crashed = true;
          throw new Crash("after applyEvent");
        }
      }
    };
  }

  private static SagaStore crashBeforeEventWrite(SagaStore store) {
    return new FaultInjectingSagaStore(store) {
      @Override
      public void applyEvent(
          SagaId sagaId,
          SagaType sagaType,
          SagaState state,
          SagaStatus status,
          long expectedVersion,
          AppliedEvent applied) {
        throw new Crash("before applyEvent");
      }
    };
  }
}
