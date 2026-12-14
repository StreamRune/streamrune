package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.runtime.NamingQuarantineFixtures.BROKEN;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.REFUND_UNNAMED;
import static org.streamrune.runtime.NamingQuarantineFixtures.SAGA_TYPE;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StopSignal;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.saga.SagaStore.AppliedEvent;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.ShipOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.runtime.SagaDeadLetterReplayer.ResumeOutcome;
import org.streamrune.test.FaultInjectingCommandBus;
import org.streamrune.test.FaultInjectingSagaDeadLetterStore;
import org.streamrune.test.FaultInjectingSagaStore;

/**
 * Every poison raised after forward commands of its trigger may have been stored publishes its
 * dead-letter entry anchored at the trigger's timestamp, and the stores keep that anchor when the
 * entry is refreshed: a naming quarantine, the fence-contract poison, and a deterministic state
 * conversion failure of the event write or of the compensation claim. A compensation command
 * refused for an event type name keeps its episode open, counts the re-drive, logs at ERROR, is
 * faulted at the give-up horizon, and {@code resumeFaulted} completes it after the fix.
 */
class SagaAfterDispatchPoisonTest {

  private final ListAppender<ILoggingEvent> executorLog = new ListAppender<>();
  private Logger executorLogger;

  @BeforeEach
  void captureTheExecutorsLog() {
    executorLogger = (Logger) LoggerFactory.getLogger(SagaStepExecutor.class);
    executorLog.start();
    executorLogger.addAppender(executorLog);
  }

  @AfterEach
  void releaseTheExecutorsLog() {
    executorLogger.detachAppender(executorLog);
    executorLog.stop();
  }

  /**
   * The quarantine's entry is anchored at the trigger. A replay that poisons for another reason
   * refreshes the entry and keeps the anchor, so a replay past the inbox window from the trigger is
   * refused, and {@code force} re-drives it.
   */
  @Test
  void aRefreshForAnotherReasonKeepsTheTriggerAnchor() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();

    Node fixed = w.node(FIXED);
    w.flow.handleFailure = new IllegalStateException("handle defect");
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.STILL_POISON);
    SagaDeadLetterEntry refreshed = w.entries("a").getFirst();
    assertThat(refreshed.errorType()).isEqualTo(IllegalStateException.class.getName());
    assertThat(refreshed.firstReplayStartedAt()).isEqualTo(w.placedAt("a"));

    w.flow.handleFailure = null;
    w.clock.advance(Duration.ofDays(8));
    assertThat(fixed.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STALE_REDRIVE_BLOCKED);
    assertThat(w.deciders.notify.decisions).as("nothing dispatched").hasValue(0);

    assertThat(fixed.replayer().replayAll(sagaId("a"), true))
        .containsExactly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    SagaNamingQuarantineTest.assertCompletedOnce(w, "a");
  }

  /** The fence-contract poison: a forward command refused as fenced over a row in forward phase. */
  @Test
  void theFenceContractPoisonIsAnchoredAtTheTrigger() {
    World w = new World();
    AtomicBoolean fenceOnce = new AtomicBoolean(true);
    Function<CommandBus, CommandBus> fencing =
        bus ->
            new FaultInjectingCommandBus(bus) {
              @Override
              public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
                if (command instanceof ShipOrder && fenceOnce.getAndSet(false)) {
                  throw new SagaForwardFencedException(
                      SagaOrigin.dispatchedBy(SAGA_TYPE, sagaId("a")));
                }
                return super.execute(command, key);
              }
            };
    Node node = w.node(FIXED, fencing, w.sagas, w.sagaDeadLetters);
    node.place("a", true);
    node.deliver();

    assertPoisonAnchoredAtTheTrigger(w, IllegalStateException.class.getName());
    assertThat(node.replayer().replayAll(sagaId("a"))).containsOnly(ReplayOutcome.REPLAYED);
    node.deliver();
    SagaNamingQuarantineTest.assertCompletedOnce(w, "a");
  }

  /** The event write after the forward loop fails its state conversion deterministically. */
  @Test
  void aConversionFailureOfTheEventWriteIsAnchoredAtTheTrigger() {
    World w = new World();
    AtomicBoolean failOnce = new AtomicBoolean(true);
    SagaStore failingWrite =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public void applyEvent(
              SagaId sagaId,
              SagaType sagaType,
              SagaState state,
              SagaStatus status,
              long expectedVersion,
              AppliedEvent applied) {
            if (failOnce.getAndSet(false)) {
              throw deterministicConversionFailure(sagaId);
            }
            super.applyEvent(sagaId, sagaType, state, status, expectedVersion, applied);
          }
        };
    Node node = w.node(FIXED, bus -> bus, failingWrite, w.sagaDeadLetters);
    node.place("a", true);
    node.deliver();

    assertPoisonAnchoredAtTheTrigger(w, SagaStateSerializationException.class.getName());
    assertThat(w.deciders.notify.decisions).as("the whole forward loop ran").hasValue(1);
    assertThat(node.replayer().replayAll(sagaId("a"))).containsOnly(ReplayOutcome.REPLAYED);
    node.deliver();
    SagaNamingQuarantineTest.assertCompletedOnce(w, "a");
  }

  /** The claim after a rejected forward command fails its state conversion deterministically. */
  @Test
  void aConversionFailureOfTheCompensationClaimIsAnchoredAtTheTrigger() {
    World w = new World();
    w.deciders.rejectShipping = true;
    SagaStore failingClaim =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public void claimCompensating(
              SagaId sagaId,
              SagaType sagaType,
              SagaState state,
              long expectedVersion,
              EventId episodeCause) {
            throw deterministicConversionFailure(sagaId);
          }
        };
    Node node = w.node(FIXED, bus -> bus, failingClaim, w.sagaDeadLetters);
    node.place("a", false);
    node.deliver();

    assertPoisonAnchoredAtTheTrigger(w, SagaStateSerializationException.class.getName());
    assertThat(w.deciders.refund.decisions).as("claim-first: nothing compensated").hasValue(0);
  }

  /**
   * A compensation command whose event has no name: the episode stays open, the re-drive counts,
   * the line is ERROR; past the give-up horizon the episode is faulted, and {@code resumeFaulted}
   * completes it once the class is registered.
   */
  @Test
  void aCompensationRefusedForAnEventNameIsFaultedAtTheHorizonAndResumedAfterTheFix() {
    World w = new World();
    w.deciders.rejectShipping = true;
    Node broken = w.node(REFUND_UNNAMED);
    broken.place("a", false);
    broken.deliver();

    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPENSATING);
    assertThat(errorLines())
        .anySatisfy(
            line ->
                assertThat(line)
                    .contains("saga-a")
                    .contains("RefundPayment")
                    .contains("was refused for a type name or a registration"));

    w.clock.advance(Duration.ofSeconds(31));
    broken.sweeper().sweepOnce();
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPENSATING);

    w.clock.advance(Duration.ofMinutes(61));
    broken.sweeper().sweepOnce();
    assertThat(w.row("a").status())
        .as("the counted re-drives reach the give-up horizon")
        .isEqualTo(SagaStatus.FAULTED);
    assertThat(w.row("a").effectiveStatus()).isEqualTo(SagaStatus.COMPENSATING);

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().resumeFaulted(sagaId("a"))).isEqualTo(ResumeOutcome.RESUMED);
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPENSATED);
    assertThat(w.stored(NamingQuarantineFixtures.PAYMENTS, "a")).containsExactly("PaymentRefunded");
  }

  /**
   * The first delivery of a start event is an orchestrator poison (no anchor), and the process
   * stops between the entry and the fault. The next release fixes the orchestrator and has a naming
   * mistake: the redelivered step stores its first command, is refused at the second, and the
   * poison raised after dispatch is published over the stored entry. The stored entry takes the
   * anchor, so a replay past the inbox window from the event is refused and the stored command does
   * not run again.
   */
  @Test
  void aPoisonRaisedAfterDispatchAnchorsAnEntryStoredWithoutOne() {
    World w = new World();
    w.flow.handleFailure = new IllegalStateException("handle defect");
    Node crashing = w.node(BROKEN, bus -> bus, w.sagas, crashAfterPublish(w.sagaDeadLetters));
    crashing.place("a", true);
    assertThatThrownBy(crashing::deliver).isInstanceOf(Crash.class);
    assertThat(w.entries("a").getFirst().firstReplayStartedAt()).isNull();

    w.flow.handleFailure = null;
    w.node(BROKEN).deliver();
    SagaDeadLetterEntry entry = w.entries("a").getFirst();
    assertThat(entry.errorType()).isEqualTo(UnregisteredEventClassException.class.getName());
    assertThat(entry.firstReplayStartedAt()).isEqualTo(w.placedAt("a"));

    w.clock.advance(Duration.ofDays(8));
    w.inbox.deleteProcessedBefore(Instant.now().plusSeconds(60), StopSignal.NEVER);
    assertThat(w.node(FIXED).replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STALE_REDRIVE_BLOCKED);
    assertThat(w.deciders.reserve.decisions).as("the stored command did not run again").hasValue(1);
    assertThat(w.stored(NamingQuarantineFixtures.STOCK, "a")).containsExactly("StockReserved");
  }

  /**
   * The write of an event whose step dispatched nothing (an evolve to a terminal status) fails its
   * conversion: the poison is not raised after dispatch, the entry carries no anchor, and a replay
   * later than the inbox window runs.
   */
  @Test
  void aConversionFailureOfAWriteWithoutAForwardLoopIsNotAnchored() {
    World w = new World();
    AtomicBoolean failTerminalWrites = new AtomicBoolean();
    SagaStore failing =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public void applyEvent(
              SagaId sagaId,
              SagaType sagaType,
              SagaState state,
              SagaStatus status,
              long expectedVersion,
              AppliedEvent applied) {
            if (status == SagaStatus.COMPLETED && failTerminalWrites.get()) {
              throw deterministicConversionFailure(sagaId);
            }
            super.applyEvent(sagaId, sagaType, state, status, expectedVersion, applied);
          }
        };
    Node node = w.node(FIXED, bus -> bus, failing, w.sagaDeadLetters);
    node.place("a", false);
    node.deliver();
    failTerminalWrites.set(true);
    node.deliver();

    SagaDeadLetterEntry entry =
        w.entries("a").stream()
            .filter(e -> e.eventType().value().equals("OrderShipped"))
            .findFirst()
            .orElseThrow();
    assertThat(entry.firstReplayStartedAt()).isNull();

    failTerminalWrites.set(false);
    w.clock.advance(Duration.ofDays(8));
    assertThat(node.replayer().replayAll(sagaId("a")))
        .doesNotContain(ReplayOutcome.STALE_REDRIVE_BLOCKED);
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPLETED);
  }

  /**
   * The step's event write loses its compare-and-swap after every forward command committed, and
   * the step run again fails to read the row. That poison is raised on the second attempt of a step
   * whose first attempt stored commands, so it is flagged after dispatch and anchored at the
   * trigger, and a replay past the window from it is refused.
   */
  @Test
  void aPoisonOfAStepRunAgainAfterALostCompareAndSwapIsAnchoredAtTheTrigger() {
    World w = new World();
    AtomicBoolean failLoads = new AtomicBoolean();
    AtomicBoolean loseOnce = new AtomicBoolean(true);
    SagaStore losing =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public void applyEvent(
              SagaId sagaId,
              SagaType sagaType,
              SagaState state,
              SagaStatus status,
              long expectedVersion,
              AppliedEvent applied) {
            if (loseOnce.getAndSet(false)) {
              failLoads.set(true);
              throw new OptimisticLockException("lost to another writer");
            }
            super.applyEvent(sagaId, sagaType, state, status, expectedVersion, applied);
          }

          @Override
          public <T extends SagaState> Optional<LoadedSaga<T>> load(
              SagaId sagaId, SagaType sagaType, Class<T> stateType) {
            if (failLoads.get()) {
              throw deterministicConversionFailure(sagaId);
            }
            return super.load(sagaId, sagaType, stateType);
          }
        };
    Node node = w.node(FIXED, bus -> bus, losing, w.sagaDeadLetters);
    node.place("a", true);
    node.deliver();
    failLoads.set(false);

    SagaDeadLetterEntry entry = w.entries("a").getFirst();
    assertThat(entry.errorType()).isEqualTo(SagaStateSerializationException.class.getName());
    assertThat(entry.firstReplayStartedAt()).isEqualTo(w.placedAt("a"));
    assertThat(w.deciders.notify.decisions).as("the first attempt stored its commands").hasValue(1);

    w.clock.advance(Duration.ofDays(8));
    assertThat(node.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STALE_REDRIVE_BLOCKED);
  }

  /**
   * A forward command is refused as fenced, and the row read after the refusal fails its
   * conversion: the commands before the refused one are stored, so the poison is anchored at the
   * trigger.
   */
  @Test
  void aConversionFailureOfTheReadAfterAFenceRefusalIsAnchoredAtTheTrigger() {
    World w = new World();
    AtomicBoolean failLoads = new AtomicBoolean();
    AtomicBoolean fenceOnce = new AtomicBoolean(true);
    Function<CommandBus, CommandBus> fencing =
        bus ->
            new FaultInjectingCommandBus(bus) {
              @Override
              public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
                if (command instanceof ShipOrder && fenceOnce.getAndSet(false)) {
                  failLoads.set(true);
                  throw new SagaForwardFencedException(
                      SagaOrigin.dispatchedBy(SAGA_TYPE, sagaId("a")));
                }
                return super.execute(command, key);
              }
            };
    SagaStore unreadable =
        new FaultInjectingSagaStore(w.sagas) {
          @Override
          public <T extends SagaState> Optional<LoadedSaga<T>> load(
              SagaId sagaId, SagaType sagaType, Class<T> stateType) {
            if (failLoads.get()) {
              throw deterministicConversionFailure(sagaId);
            }
            return super.load(sagaId, sagaType, stateType);
          }
        };
    Node node = w.node(FIXED, fencing, unreadable, w.sagaDeadLetters);
    node.place("a", true);
    node.deliver();
    failLoads.set(false);

    SagaDeadLetterEntry entry = w.entries("a").getFirst();
    assertThat(entry.errorType()).isEqualTo(SagaStateSerializationException.class.getName());
    assertThat(entry.firstReplayStartedAt()).isEqualTo(w.placedAt("a"));

    w.clock.advance(Duration.ofDays(8));
    assertThat(node.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STALE_REDRIVE_BLOCKED);
  }

  /**
   * An event timestamped ahead of the runner's clock: the anchor is the runner's instant, so the
   * guard still counts the window from the first run, and a replay a window later is refused.
   */
  @Test
  void anEventTimestampedAheadOfTheRunnersClockIsAnchoredAtTheRunnersInstant() {
    World w = new World();
    Instant runnerNow = w.clock.instant();
    w.clock.advance(Duration.ofDays(1));
    Node broken = w.node(BROKEN);
    broken.place("a", true); // the event carries a timestamp one day ahead
    w.clock.setInstant(runnerNow);
    broken.deliver();

    SagaDeadLetterEntry entry = w.entries("a").getFirst();
    assertThat(w.placedAt("a")).isAfter(runnerNow);
    assertThat(entry.firstReplayStartedAt()).isEqualTo(runnerNow);

    w.clock.advance(Duration.ofDays(7).plusHours(1));
    assertThat(w.node(FIXED).replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STALE_REDRIVE_BLOCKED);
  }

  /** A process stopping at a point. */
  static final class Crash extends Error {
    Crash(String point) {
      super("crash " + point);
    }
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

  private static void assertPoisonAnchoredAtTheTrigger(World w, String errorType) {
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.FAULTED);
    SagaDeadLetterEntry entry = w.entries("a").getFirst();
    assertThat(entry.errorType()).isEqualTo(errorType);
    assertThat(entry.firstReplayStartedAt())
        .as("raised after dispatch: anchored at the trigger")
        .isEqualTo(w.placedAt("a"));
  }

  private static SagaStateSerializationException deterministicConversionFailure(SagaId sagaId) {
    return new SagaStateSerializationException(
        "state cannot be converted", sagaId, new UncheckedIOException(new IOException("shape")));
  }

  private java.util.List<String> errorLines() {
    return executorLog.list.stream()
        .filter(event -> event.getLevel() == Level.ERROR)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }
}
