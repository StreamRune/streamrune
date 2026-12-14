package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.streamrune.runtime.SagaStartFixtures.TYPE;
import static org.streamrune.runtime.SagaStartFixtures.advanceOfAnotherCause;
import static org.streamrune.runtime.SagaStartFixtures.startEvent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StopSignal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaStartFixtures.CorrelatingStartOrchestrator;
import org.streamrune.runtime.SagaStartFixtures.ScriptedBus;
import org.streamrune.runtime.SagaStartFixtures.StartState;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * Live routing and the single poison handler.
 *
 * <p>Every case runs twice, once for each way a correlated event reaches its saga, because what the
 * runner does with a routed event must not depend on how it was routed:
 *
 * <ul>
 *   <li>{@link SagaRunnerHoldByOriginTest}: the event carries the saga's origin, as the reply to a
 *       command the saga dispatched does, and the orchestrator routes nothing by event data;
 *   <li>{@link SagaRunnerHoldByEventDataTest}: the event carries no origin, as an event somebody
 *       else wrote does, and the orchestrator's {@code correlateByEventData} names the saga.
 * </ul>
 */
abstract class SagaRunnerHoldTest {

  /** How the correlated events of a run reach their saga. */
  enum Route {
    /** By the saga origin in the event's metadata; the orchestrator routes nothing by data. */
    ORIGIN,
    /** By {@code correlateByEventData}; the event carries no origin. */
    EVENT_DATA
  }

  private final Route route;

  SagaRunnerHoldTest(Route route) {
    this.route = route;
    orchestrator.routesAdvanceByEventData = route == Route.EVENT_DATA;
  }

  /** A correlated event at {@code globalOffset}, built for the route under test. */
  private EventEnvelope correlatedEvent(long globalOffset) {
    return route == Route.ORIGIN
        ? SagaStartFixtures.correlatedEvent(globalOffset)
        : advanceOfAnotherCause(globalOffset);
  }

  private static final AggregateType STREAM_TYPE = AggregateType.of("other");
  private final SagaId sagaId = SagaId.of("saga-1");
  private final InMemorySagaStore inner = new InMemorySagaStore();
  private final ForwardingSagaStore store = new ForwardingSagaStore(inner);
  private final InMemorySagaDeadLetterStore dlq = new InMemorySagaDeadLetterStore(inner);
  private final ScriptedBus bus = new ScriptedBus();
  private final CorrelatingStartOrchestrator orchestrator = new CorrelatingStartOrchestrator();
  private final Map<String, AtomicInteger> held = new ConcurrentHashMap<>();
  private final AtomicInteger skippedWhileFaulted = new AtomicInteger();
  private final AtomicInteger faulted = new AtomicInteger();
  private final AtomicInteger quarantined = new AtomicInteger();
  private final AtomicInteger casConflicts = new AtomicInteger();
  private final AtomicInteger deliveryRetried = new AtomicInteger();

  private SagaRunner<StartState> runner() {
    return runner(store, orchestrator);
  }

  private SagaRunner<StartState> runner(
      ForwardingSagaStore sagaStore, SagaOrchestrator<StartState> sagaOrchestrator) {
    return SagaRunner.<StartState>builder()
        .orchestrator(sagaOrchestrator)
        .sagaStore(sagaStore)
        .commandBus(bus)
        .sagaDeadLetterStore(dlq)
        .metrics(
            new StreamRuneMetrics() {
              @Override
              public void recordSagaEventHeld(String sagaType, String reason) {
                held.computeIfAbsent(reason, r -> new AtomicInteger()).incrementAndGet();
              }

              @Override
              public void recordSagaSkippedWhileFaulted(String sagaType) {
                skippedWhileFaulted.incrementAndGet();
              }

              @Override
              public void recordSagaFaulted(String sagaType) {
                faulted.incrementAndGet();
              }

              @Override
              public void recordSagaQuarantined(String sagaType) {
                quarantined.incrementAndGet();
              }

              @Override
              public void recordSagaCasConflict(String sagaType) {
                casConflicts.incrementAndGet();
              }

              @Override
              public void recordSagaDeliveryRetried(String sagaType) {
                deliveryRetried.incrementAndGet();
              }
            })
        // The bus is a test double that stores nothing; the fence is tested in
        // SagaForwardFence*Test.
        .forwardFence(false)
        .build();
  }

  private void deliver(SagaRunner<StartState> runner, EventEnvelope event) {
    runner.asEventListener().onEvents(List.of(event));
  }

  private List<SagaDeadLetterEntry> entries() {
    return dlq.findBySaga(sagaId);
  }

  @Test
  void correlatedEventOverAGenesisPendingRow_isHeld_recorded_shielded_rowUntouched() {
    inner.createGenesisPending(
        sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING, false);
    var runner = runner();

    deliver(runner, correlatedEvent(5L));

    assertThat(orchestrator.consumedCorrelatedOffsets).isEmpty();
    assertThat(entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType()).isEqualTo(SagaEventHeldException.class.getName());
              assertThat(e.errorMessage()).contains("GENESIS_PENDING");
            });
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(row.version()).isEqualTo(1L);
    assertThat(held.get("GENESIS_PENDING").get()).isEqualTo(1);
  }

  @Test
  void correlatedEventOverAShieldedRow_isHeldBehindTheBacklog() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true);
    var runner = runner();

    deliver(runner, correlatedEvent(9L));

    assertThat(orchestrator.consumedCorrelatedOffsets).isEmpty();
    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.errorMessage()).contains("BACKLOG_PENDING"));
    assertThat(held.get("BACKLOG_PENDING").get()).isEqualTo(1);
  }

  @Test
  void correlatedEventOnAnAbsentRow_isHeldOnlyWhenTheSagaOwnsARecord() {
    var runner = runner();
    deliver(runner, correlatedEvent(5L));
    assertThat(entries()).as("never started: silent drop").isEmpty();
    assertThat(held).isEmpty();

    dlq.publish(
        new SagaDeadLetterEntry(
            sagaId,
            TYPE,
            correlatedEvent(1L).globalOffset(),
            correlatedEvent(1L).eventType(),
            "x",
            "y",
            Instant.now()));
    deliver(runner, correlatedEvent(6L));
    assertThat(entries()).hasSize(2);
    assertThat(
            entries().stream()
                .anyMatch(
                    e -> e.errorMessage() != null && e.errorMessage().contains("BEFORE_START")))
        .isTrue();
    assertThat(held.get("BEFORE_START").get()).isEqualTo(1);
  }

  @Test
  void correlatedEventOverACompensatingGenesisPendingRow_resumesInsteadOfHolding() {
    inner.createGenesisPending(
        sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING, false);
    inner.claimCompensating(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), 1L);
    var runner = runner();

    deliver(runner, correlatedEvent(5L));

    assertThat(entries()).isEmpty();
    assertThat(bus.count("undo-1")).as("the executor resumed the claimed episode").isEqualTo(1);
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().status())
        .isEqualTo(SagaStatus.COMPENSATED);
  }

  @Test
  void correlatedEventOverAFaultedRow_isRecordedAsSkippedWhileFaulted_andShielded() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.markFaulted(sagaId, TYPE, 1L);
    var runner = runner();

    deliver(runner, correlatedEvent(5L));

    assertThat(entries())
        .singleElement()
        .satisfies(
            e ->
                assertThat(e.errorType())
                    .isEqualTo(SagaSkippedWhileFaultedException.class.getName()));
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().deadLetterPending())
        .isTrue();
    assertThat(skippedWhileFaulted.get()).isEqualTo(1);
  }

  @Test
  void poisonOnAnExistingRow_entryAndShieldThenFault_recordsThePreFaultStatus() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var runner = runner();

    deliver(runner, correlatedEvent(5L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.preFaultStatus()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(entries()).hasSize(1);
    assertThat(faulted.get()).isEqualTo(1);

    deliver(runner, correlatedEvent(6L)); // still faulted: held, never a second faulted sample
    assertThat(faulted.get()).isEqualTo(1);
  }

  /**
   * A correlated poison whose page is delivered again meets its own FAULTED row. The entry already
   * exists, so the hold writes nothing: the entry keeps the poison's own error type, message and
   * fault time however often the event comes again, and no hold or quarantine is counted for it.
   */
  @Test
  void correlatedPoison_redeliveredNTimes_keepsThePoisonsOwnCauseOnItsEntry() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelatedAt = 5L;
    var runner = runner();
    deliver(runner, correlatedEvent(5L));
    SagaDeadLetterEntry recorded = entries().getFirst();
    assertThat(recorded.errorType()).isEqualTo(IllegalStateException.class.getName());
    assertThat(recorded.errorMessage()).isEqualTo("poison at 5");
    int quarantinedByThePoison = quarantined.get();

    for (int redelivery = 0; redelivery < 3; redelivery++) {
      deliver(runner, correlatedEvent(5L));
    }

    assertThat(entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType()).isEqualTo(IllegalStateException.class.getName());
              assertThat(e.errorMessage()).isEqualTo("poison at 5");
              assertThat(e.faultedAt()).isEqualTo(recorded.faultedAt());
            });
    assertThat(skippedWhileFaulted.get()).as("a redelivery is not a new skip").isZero();
    assertThat(quarantined.get()).isEqualTo(quarantinedByThePoison);
    assertThat(faulted.get()).isEqualTo(1);
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().status())
        .isEqualTo(SagaStatus.FAULTED);
  }

  /** A start-event poison redelivered: the executor skips the live start, the entry is kept. */
  @Test
  void startPoison_redeliveredNTimes_keepsThePoisonsOwnCauseOnItsEntry() {
    orchestrator.poisonStart = true;
    var runner = runner();
    deliver(runner, startEvent(3L));
    SagaDeadLetterEntry recorded = entries().getFirst();

    for (int redelivery = 0; redelivery < 3; redelivery++) {
      deliver(runner, startEvent(3L));
    }

    assertThat(entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType()).isEqualTo(RuntimeException.class.getName());
              assertThat(e.errorMessage()).isEqualTo("simulated poison");
              assertThat(e.faultedAt()).isEqualTo(recorded.faultedAt());
            });
    assertThat(faulted.get()).isEqualTo(1);
  }

  /**
   * A held event delivered again keeps the entry its first hold wrote: no second hold sample, no
   * second quarantine, the fault time of the first hold.
   */
  @Test
  void heldEvent_redelivered_keepsItsEntry_andCountsNothing() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true); // an older backlog: live events are held
    var runner = runner();
    deliver(runner, correlatedEvent(5L));
    SagaDeadLetterEntry recorded = entries().getFirst();

    deliver(runner, correlatedEvent(5L));
    deliver(runner, correlatedEvent(5L));

    assertThat(entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType()).isEqualTo(SagaEventHeldException.class.getName());
              assertThat(e.faultedAt()).isEqualTo(recorded.faultedAt());
            });
    assertThat(held.get("BACKLOG_PENDING").get()).isEqualTo(1);
    assertThat(quarantined.get()).isEqualTo(1);
    assertThat(orchestrator.consumedCorrelatedOffsets).isEmpty();
  }

  /**
   * The redelivery check precedes the holds. A redelivered correlated event at or below the
   * recorded {@code last_applied_offset} was delivered before — applied, held (its entry already
   * exists) or dropped — so over a FAULTED row it is dedup-skipped, never recorded as a NEW entry
   * that the drain would then feed a second time (the double-evolve this guard exists to close). A
   * genuinely new event over the same row is still held.
   */
  @Test
  void alreadyAppliedRedelivery_overAFaultedRow_isDedupSkipped_notHeld() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    var runner = runner();
    deliver(runner, correlatedEvent(5L)); // event 5 applies
    assertThat(orchestrator.consumedCorrelatedOffsets).containsExactly(5L);
    orchestrator.poisonCorrelated = true;
    deliver(runner, correlatedEvent(6L)); // event 6 poisons: shield, entry, FAULTED
    var faultedRow = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(faultedRow.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(faultedRow.lastAppliedOffset()).isEqualTo(5L);

    deliver(runner, correlatedEvent(5L)); // the batch is redelivered: event 5 arrives again

    assertThat(entries())
        .as("no second entry: event 5 was applied, so its redelivery is moot")
        .extracting(e -> e.eventOffset().value())
        .containsExactly(6L);
    assertThat(skippedWhileFaulted.get()).isZero();
    assertThat(orchestrator.consumedCorrelatedOffsets).containsExactly(5L);
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().version())
        .isEqualTo(faultedRow.version());

    deliver(runner, correlatedEvent(7L)); // a genuinely new event over the same FAULTED row: held
    assertThat(entries())
        .extracting(e -> e.eventOffset().value())
        .containsExactlyInAnyOrder(6L, 7L);
    assertThat(skippedWhileFaulted.get()).isEqualTo(1);
    assertThat(orchestrator.consumedCorrelatedOffsets).containsExactly(5L);
  }

  /**
   * The shielded-ACTIVE twin of the redelivery case: the BACKLOG_PENDING hold never records an
   * applied redelivery.
   */
  @Test
  void alreadyAppliedRedelivery_overAShieldedActiveRow_isDedupSkipped_notHeld() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    var runner = runner();
    deliver(runner, correlatedEvent(5L)); // applied
    inner.setDeadLetterPending(
        sagaId, TYPE, true); // a shield (the crashed-drain shape, or an older hold)

    deliver(runner, correlatedEvent(5L)); // redelivered

    assertThat(entries()).as("the applied redelivery is dropped, not held").isEmpty();
    assertThat(held).isEmpty();
    assertThat(orchestrator.consumedCorrelatedOffsets).containsExactly(5L);

    deliver(runner, correlatedEvent(7L)); // a genuinely new event: held behind the backlog
    assertThat(entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.eventOffset().value()).isEqualTo(7L);
              assertThat(e.errorMessage()).contains("BACKLOG_PENDING");
            });
    assertThat(held.get("BACKLOG_PENDING").get()).isEqualTo(1);
    assertThat(orchestrator.consumedCorrelatedOffsets).containsExactly(5L);
  }

  /**
   * Live channel: after the first half of a fresh-start poison (entry only, row absent) and a
   * correlated event held BEFORE_START, the start's redelivery after a hot fix creates the row —
   * which must be born SHIELDED because the saga already owns entries, so the next live event is
   * held behind them instead of applied ahead of them.
   */
  @Test
  void liveStartOverARowlessResidual_createsTheRowShielded_andHoldsTheNextLiveEvent() {
    orchestrator.poisonStart = true;
    var crashBeforeCreate =
        new ForwardingSagaStore(inner) {
          private boolean crashed;

          @Override
          public void createFaulted(SagaId id, SagaType t, SagaState initial) {
            if (!crashed) {
              crashed = true;
              throw new ForwardingSagaStore.SimulatedCrash("publish, before createFaulted");
            }
            super.createFaulted(id, t, initial);
          }
        };
    var runner = runner(crashBeforeCreate, orchestrator);
    assertThat(catchThrowable(() -> deliver(runner, startEvent(3L))))
        .isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);
    deliver(runner, correlatedEvent(5L)); // held BEFORE_START: the saga owns E_S and E_5, no row
    assertThat(held.get("BEFORE_START").get()).isEqualTo(1);
    orchestrator.poisonStart = false; // the operator ships the fix

    deliver(runner, startEvent(3L)); // the start's redelivery creates the row

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.genesisApplied()).isTrue();
    assertThat(row.deadLetterPending())
        .as("born shielded — the saga already owns E_S and E_5")
        .isTrue();
    assertThat(entries()).hasSize(2);

    deliver(runner, correlatedEvent(7L));
    assertThat(orchestrator.consumedCorrelatedOffsets)
        .as("held behind the backlog, never applied ahead of E_5")
        .isEmpty();
    assertThat(held.get("BACKLOG_PENDING").get()).isEqualTo(1);
    assertThat(entries()).hasSize(3);
  }

  /**
   * After the hold read the shielded row, a concurrent drain's conditional clear (C) may
   * legitimately observe an empty backlog and write FALSE. The hold's write then lands the entry
   * AND the shield in one write, so the entry is never left unshielded and prunable. C is simulated
   * right before the hold's write delegates.
   */
  @Test
  void hold_writesTheEntryAndTheShieldTogether_soAClearBeforeTheWriteCannotStrandTheEntry() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true); // an older backlog: the next live event is held
    var clearBetweenShieldAndPublish =
        new ForwardingSagaDeadLetterStore(dlq) {
          @Override
          public HoldResult publishShieldedIfAbsent(SagaDeadLetterEntry entry) {
            inner.setDeadLetterPending(
                sagaId, TYPE, false); // C: the drain observed nothing pending
            return super.publishShieldedIfAbsent(entry); // the entry + the shield, one write
          }
        };
    var runner =
        SagaRunner.<StartState>builder()
            .orchestrator(orchestrator)
            .sagaStore(store)
            .commandBus(bus)
            .sagaDeadLetterStore(clearBetweenShieldAndPublish)
            // The bus is a test double that stores nothing; the fence is tested in
            // SagaForwardFence*Test.
            .forwardFence(false)
            .build();

    deliver(runner, correlatedEvent(5L)); // read -> [C] -> entry+shield

    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.errorMessage()).contains("BACKLOG_PENDING"));
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().deadLetterPending())
        .as("the shield lands with the entry")
        .isTrue();
    assertThat(dlq.deleteOlderThan(Instant.now().plusSeconds(3600), StopSignal.NEVER))
        .as("retention follows the shield: the held entry is not prunable")
        .isZero();
  }

  /**
   * A concurrent drain's conditional clear C lands between the hold's read of the shielded row and
   * its write P, and the process dies RIGHT AFTER the write committed. The entry must not be left
   * on an unshielded row: the redelivery would then be APPLIED live (nothing blocks it any more —
   * the shield C cleared WAS the hold's condition, and {@code 9 > last_applied}) while the entry
   * survives as the record of an already-applied event, which the next drain evolves a second time
   * — the double-evolve by another route. With the entry and the shield in ONE durable write there
   * is no such window: after the crash the entry and the shield exist together, the redelivery is
   * held (the entry kept), and the drain feeds it exactly once.
   */
  @Test
  void hold_crashRightAfterTheWrite_afterAClearBeforeIt_leavesTheEntryShielded() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true); // an older backlog entry: live events are held
    var clearBetweenShieldAndPublish =
        new ForwardingSagaDeadLetterStore(dlq) {
          @Override
          public HoldResult publishShieldedIfAbsent(SagaDeadLetterEntry entry) {
            inner.setDeadLetterPending(
                sagaId, TYPE, false); // C: the drain discarded that entry, cleared
            // the entry + the shield — then the crash seam fires
            return super.publishShieldedIfAbsent(entry);
          }
        };
    clearBetweenShieldAndPublish.crashOnceAfter("publish");
    var runner =
        SagaRunner.<StartState>builder()
            .orchestrator(orchestrator)
            .sagaStore(store)
            .commandBus(bus)
            .sagaDeadLetterStore(clearBetweenShieldAndPublish)
            // The bus is a test double that stores nothing; the fence is tested in
            // SagaForwardFence*Test.
            .forwardFence(false)
            .build();

    Throwable crash = catchThrowable(() -> deliver(runner, correlatedEvent(9L)));
    assertThat(crash).isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);

    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.eventOffset().value()).isEqualTo(9L));
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().deadLetterPending())
        .as("across the crash: the entry and the shield land together")
        .isTrue();

    deliver(runner, correlatedEvent(9L)); // the redelivery: held behind its own entry, not applied
    assertThat(orchestrator.consumedCorrelatedOffsets).as("never applied live").isEmpty();
    assertThat(entries()).hasSize(1);

    assertThat(runner.feedReplay(sagaId, correlatedEvent(9L), false, /* operatorForced= */ false))
        .isEqualTo(StepOutcome.FORWARD_PROGRESSED);
    assertThat(orchestrator.consumedCorrelatedOffsets)
        .as("evolved exactly once")
        .containsExactly(9L);
  }

  /**
   * The poison handler writes no shield before its entry: the entry and the shield are one write. A
   * process that stops before that write leaves the row as it was — not shielded, no entry — so the
   * redelivery runs the event again, meets the poison again and ends where an uninterrupted
   * delivery ends.
   */
  @Test
  void correlatedPoison_crashBeforeTheEntry_leavesNothing_andTheRedeliveryFaultsTheSaga() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var crashBeforeTheEntry =
        new ForwardingSagaDeadLetterStore(dlq) {
          private boolean crashed;

          @Override
          public void publishShielded(SagaDeadLetterEntry entry) {
            if (!crashed) {
              crashed = true;
              throw new ForwardingSagaStore.SimulatedCrash("nothing: before the entry");
            }
            super.publishShielded(entry);
          }
        };
    var runner =
        SagaRunner.<StartState>builder()
            .orchestrator(orchestrator)
            .sagaStore(store)
            .commandBus(bus)
            .sagaDeadLetterStore(crashBeforeTheEntry)
            // The bus is a test double that stores nothing; the fence is tested in
            // SagaForwardFence*Test.
            .forwardFence(false)
            .build();

    Throwable crash = catchThrowable(() -> deliver(runner, correlatedEvent(5L)));
    assertThat(crash).isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);
    var afterCrash = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(afterCrash.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(afterCrash.deadLetterPending()).as("no shield without its entry").isFalse();
    assertThat(entries()).isEmpty();
    assertThat(store.calls()).doesNotContain("setDeadLetterPending");

    deliver(runner, correlatedEvent(5L)); // the redelivery runs the event again
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.preFaultStatus()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.errorType()).isEqualTo(RuntimeException.class.getName()));
    assertThat(row.version()).as("one fault write").isEqualTo(2L);
  }

  @Test
  void concurrentCreateBetweenThePoisonLoadAndCreateFaulted_leavesTheRowFaultedAndShielded() {
    orchestrator.poisonStart = true;
    var racing =
        new ForwardingSagaStore(inner) {
          @Override
          public void createFaulted(SagaId id, SagaType t, SagaState initial) {
            inner.create(id, t, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
            throw new OptimisticLockException("a concurrent deliverer created the row first");
          }
        };
    var runner =
        SagaRunner.<StartState>builder()
            .orchestrator(orchestrator)
            .sagaStore(racing)
            .commandBus(bus)
            .sagaDeadLetterStore(dlq)
            // The bus is a test double that stores nothing; the fence is tested in
            // SagaForwardFence*Test.
            .forwardFence(false)
            .build();

    deliver(runner, startEvent(3L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.deadLetterPending()).as("shield on the concurrent-create race").isTrue();
    assertThat(entries()).hasSize(1);
  }

  @Test
  void evolvePoisonOnAFreshStart_publishesTheEntryBeforeTheFaultedRow() {
    orchestrator.poisonStart = true;
    store.crashOnceAfter("createFaulted");
    var runner = runner();

    Throwable crash = catchThrowable(() -> deliver(runner, startEvent(3L)));
    assertThat(crash).isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);
    assertThat(entries()).as("the entry lands first: no FAULTED row without its entry").hasSize(1);
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.genesisApplied()).isFalse();
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(row.preFaultStatus()).isNull();

    // a live redelivery over the artifact is SKIPPED_HALTED (FAULTED and not a replay re-drive):
    // nothing re-runs, the row stays at v1
    deliver(runner, startEvent(3L));
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().version()).isEqualTo(1L);
    assertThat(entries()).hasSize(1);
  }

  @Test
  void faultWriteLosesTwice_rowStaysLive_entryAndShieldRecorded() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var alwaysConflicting =
        new ForwardingSagaStore(inner) {
          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            throw new OptimisticLockException("concurrent step keeps winning");
          }
        };
    var runner =
        SagaRunner.<StartState>builder()
            .orchestrator(orchestrator)
            .sagaStore(alwaysConflicting)
            .commandBus(bus)
            .sagaDeadLetterStore(dlq)
            // The bus is a test double that stores nothing; the fence is tested in
            // SagaForwardFence*Test.
            .forwardFence(false)
            .build();

    deliver(runner, correlatedEvent(5L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(entries()).hasSize(1);
    deliver(runner, correlatedEvent(6L)); // the shield holds the next live event
    assertThat(entries()).hasSize(2);
  }

  // ===== The handler's remaining crash points (a)-(c), the GENESIS_PENDING window closure
  // end-to-end, the terminal short-circuit on the fault
  // ===== reload, and the still-poison refresh of an already-FAULTED row.

  /**
   * Crash point (a): crash after {@code publish}, before {@code markFaulted} (row present). The row
   * is shielded and carries the poison's own entry. The redelivery is held behind the shield, keeps
   * that entry and makes the fault write: the rerun ends {@code FAULTED} with the poison's own
   * cause, as an uninterrupted delivery does.
   */
  @Test
  void poisonOnAnExistingRow_crashAfterTheEntry_beforeTheFault_rerunConverges() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var crashBeforeFault =
        new ForwardingSagaStore(inner) {
          private boolean crashed;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (!crashed) {
              crashed = true;
              throw new ForwardingSagaStore.SimulatedCrash("publish, before markFaulted");
            }
            return super.markFaulted(id, t, v);
          }
        };
    var runner = runner(crashBeforeFault, orchestrator);

    Throwable crash = catchThrowable(() -> deliver(runner, correlatedEvent(5L)));
    assertThat(crash).isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);
    var afterCrash = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(afterCrash.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(afterCrash.version()).isEqualTo(1L);
    assertThat(afterCrash.deadLetterPending()).isTrue();
    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.errorType()).isEqualTo(RuntimeException.class.getName()));

    deliver(runner, correlatedEvent(5L)); // rerun: held behind the shield, completes the fault
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.preFaultStatus()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.version()).isEqualTo(2L);
    assertThat(entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType())
                  .as("the hold keeps the poison's own entry")
                  .isEqualTo(RuntimeException.class.getName());
              assertThat(e.errorMessage()).isEqualTo("simulated poison");
            });
    assertThat(held).as("a redelivery of a recorded event is not a new hold").isEmpty();
    assertThat(faulted.get()).isEqualTo(1);

    deliver(runner, correlatedEvent(5L)); // and again: the FAULTED row keeps the entry
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().version()).isEqualTo(2L);
    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.errorType()).isEqualTo(RuntimeException.class.getName()));
    assertThat(faulted.get()).isEqualTo(1);
  }

  /**
   * An entry a hold wrote over a shielded live row is an event held before: its redelivery keeps it
   * held and never faults the saga.
   */
  @Test
  void heldEntryOverAShieldedLiveRow_redelivered_staysHeld_neverFaultsTheSaga() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true);
    var runner = runner();
    deliver(runner, correlatedEvent(5L));
    deliver(runner, correlatedEvent(5L));
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.version()).isEqualTo(1L);
    assertThat(faulted.get()).isZero();
  }

  /**
   * The stores key a named entry by saga id, saga type and offset: a hold beside another type's
   * poison entry at the same saga id and offset writes its own entry, leaves the other type's entry
   * as stored, and faults nothing.
   */
  @Test
  void aHoldBesideAnotherTypesEntryAtTheKey_writesItsOwn_keepsTheOther_andFaultsNothing() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true);
    dlq.publish(otherTypesPoisonAt(5L));
    var runner = runner();
    deliver(runner, correlatedEvent(5L));
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().status())
        .isEqualTo(SagaStatus.RUNNING);
    assertThat(entriesOf(TYPE))
        .singleElement()
        .satisfies(
            e -> assertThat(e.errorType()).isEqualTo(SagaEventHeldException.class.getName()));
    assertThat(entriesOf(SagaType.of("other")))
        .singleElement()
        .satisfies(e -> assertThat(e.errorMessage()).isEqualTo("the other type's poison"));
    assertThat(faulted.get()).isZero();
  }

  /**
   * The poison of this saga is recorded with its shield and the process stops before the fault
   * write; another saga type deriving the same saga id then records an entry at the same offset.
   * The rerun still finds this type's poison entry, keeps it and makes the fault write; the other
   * type's entry is left as stored. A further redelivery changes nothing.
   */
  @Test
  void poisonCrashBeforeTheFault_thenAnotherTypesEntryAtTheKey_rerunStillFaultsTheSaga() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var crashBeforeFault =
        new ForwardingSagaStore(inner) {
          private boolean crashed;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (!crashed) {
              crashed = true;
              throw new ForwardingSagaStore.SimulatedCrash("publish, before markFaulted");
            }
            return super.markFaulted(id, t, v);
          }
        };
    var runner = runner(crashBeforeFault, orchestrator);
    Throwable crash = catchThrowable(() -> deliver(runner, correlatedEvent(5L)));
    assertThat(crash).isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);

    dlq.publish(otherTypesPoisonAt(5L)); // the colliding type's record at the same key

    deliver(runner, correlatedEvent(5L)); // rerun
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(entriesOf(TYPE))
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType()).isEqualTo(RuntimeException.class.getName());
              assertThat(e.errorMessage()).isEqualTo("simulated poison");
            });
    assertThat(entriesOf(SagaType.of("other")))
        .singleElement()
        .satisfies(e -> assertThat(e.errorMessage()).isEqualTo("the other type's poison"));
    assertThat(row.version()).isEqualTo(2L);
    assertThat(held).as("a redelivery of a recorded event is not a new hold").isEmpty();
    assertThat(faulted.get()).isEqualTo(1);

    var ownAfterRerun = entriesOf(TYPE);
    var otherAfterRerun = entriesOf(SagaType.of("other"));
    deliver(runner, correlatedEvent(5L)); // and again: the FAULTED row keeps both entries
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().version()).isEqualTo(2L);
    assertThat(entriesOf(TYPE)).isEqualTo(ownAfterRerun);
    assertThat(entriesOf(SagaType.of("other"))).isEqualTo(otherAfterRerun);
    assertThat(held).isEmpty();
    assertThat(faulted.get()).isEqualTo(1);
  }

  /**
   * A store that breaks the key rule can hand back another type's poison entry as the entry it
   * kept. The completion takes only an entry of this runner's saga type for this saga's unfinished
   * poison: the event stays held and nothing is faulted.
   */
  @Test
  void aKeptPoisonEntryOfAnotherSagaType_isNotThisSagasPoison_theEventStaysHeld() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true);
    var keepsTheOtherTypesEntry =
        new ForwardingSagaDeadLetterStore(dlq) {
          @Override
          public HoldResult publishShieldedIfAbsent(SagaDeadLetterEntry entry) {
            return new HoldResult.Kept(otherTypesPoisonAt(entry.eventOffset().value()));
          }
        };
    var runner =
        SagaRunner.<StartState>builder()
            .orchestrator(orchestrator)
            .sagaStore(store)
            .commandBus(bus)
            .sagaDeadLetterStore(keepsTheOtherTypesEntry)
            .forwardFence(false)
            .build();

    deliver(runner, correlatedEvent(5L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.version()).isEqualTo(1L);
    assertThat(store.calls()).doesNotContain("markFaulted");
    assertThat(orchestrator.consumedCorrelatedOffsets).isEmpty();
  }

  private List<SagaDeadLetterEntry> entriesOf(SagaType type) {
    return entries().stream().filter(e -> e.sagaType().equals(type)).toList();
  }

  private SagaDeadLetterEntry otherTypesPoisonAt(long offset) {
    return new SagaDeadLetterEntry(
        sagaId,
        SagaType.of("other"),
        GlobalOffset.of(offset),
        EventType.of("Advance"),
        IllegalStateException.class.getName(),
        "the other type's poison",
        Instant.parse("2026-01-01T00:00:00Z"));
  }

  /**
   * The fault write lost its compare-and-swap twice, so the row was left live with the poison's
   * entry and the shield. When the page is delivered again, the hold keeps the entry and the
   * redelivery makes the fault write: the saga ends FAULTED with the poison's own cause.
   */
  @Test
  void faultWriteLosesTwice_thenTheRedeliveryOfThePoisonFaultsTheSaga() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelatedAt = 5L;
    var conflictsTwice =
        new ForwardingSagaStore(inner) {
          private int conflicts;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (conflicts < 2) {
              conflicts++;
              throw new OptimisticLockException("a concurrent step won");
            }
            return super.markFaulted(id, t, v);
          }
        };
    var runner = runner(conflictsTwice, orchestrator);

    deliver(runner, correlatedEvent(5L));
    var live = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(live.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(live.deadLetterPending()).isTrue();

    deliver(runner, correlatedEvent(5L)); // the page is delivered again

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.preFaultStatus()).isEqualTo(SagaStatus.RUNNING);
    assertThat(entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType()).isEqualTo(IllegalStateException.class.getName());
              assertThat(e.errorMessage()).isEqualTo("poison at 5");
            });
    assertThat(faulted.get()).isEqualTo(1);
    assertThat(held).as("a redelivery of a recorded event is not a new hold").isEmpty();
  }

  /**
   * The completion of an interrupted fault loses its compare-and-swap to a writer that leaves the
   * row live (a drain that fed an older entry, a step of another process). The event is routed
   * again on the row that won — still shielded, still carrying the poison's entry — and the second
   * attempt writes the fault: the saga ends FAULTED after two fault writes, one of them lost.
   */
  @Test
  void interruptedFault_lostToAWriterThatLeavesTheRowLive_isRoutedAgainAndFaultsTheSaga() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelatedAt = 5L;
    var crashBeforeFault =
        new ForwardingSagaStore(inner) {
          private boolean crashed;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (!crashed) {
              crashed = true;
              throw new ForwardingSagaStore.SimulatedCrash("the entry, before markFaulted");
            }
            return super.markFaulted(id, t, v);
          }
        };
    assertThat(
            catchThrowable(
                () -> deliver(runner(crashBeforeFault, orchestrator), correlatedEvent(5L))))
        .isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);
    var interrupted = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(interrupted.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(interrupted.deadLetterPending()).isTrue();

    var markFaultedCalls = new AtomicInteger();
    var anotherWriterFirst =
        new ForwardingSagaStore(inner) {
          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (markFaultedCalls.incrementAndGet() == 1) {
              // another writer moves the row on and leaves it live, before this write lands
              inner.update(
                  id, t, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING, v);
            }
            return super.markFaulted(id, t, v);
          }
        };
    deliver(runner(anotherWriterFirst, orchestrator), correlatedEvent(5L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.preFaultStatus()).isEqualTo(SagaStatus.RUNNING);
    assertThat(markFaultedCalls.get()).as("the lost write, then the routed-again one").isEqualTo(2);
    assertThat(deliveryRetried.get()).isEqualTo(1);
    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.errorMessage()).isEqualTo("poison at 5"));
    assertThat(orchestrator.consumedCorrelatedOffsets).isEmpty();
  }

  /**
   * The error types a hold writes are persisted, documented values, and every other error type on a
   * kept entry is read as a poison's: they are exactly these two names.
   */
  @Test
  void theHoldErrorTypes_areTheTwoDocumentedClassNames() {
    assertThat(SagaRunner.HOLD_ERROR_TYPES)
        .containsExactlyInAnyOrder(
            "org.streamrune.runtime.SagaEventHeldException",
            "org.streamrune.runtime.SagaSkippedWhileFaultedException");
  }

  /**
   * The two stored hold error types are pinned as text, so moving or renaming either class changes
   * nothing stored; today they equal the class names, so the rows stored so far read the same.
   */
  @Test
  void theHoldErrorTypes_arePinnedConstants_equalToTheCurrentClassNames() {
    assertThat(SagaRunner.HELD_ERROR_TYPE).isEqualTo(SagaEventHeldException.class.getName());
    assertThat(SagaRunner.SKIPPED_WHILE_FAULTED_ERROR_TYPE)
        .isEqualTo(SagaSkippedWhileFaultedException.class.getName());
    assertThat(
            SagaRunner.errorTypeOf(
                new SagaEventHeldException(
                    sagaId,
                    GlobalOffset.of(5L),
                    SagaEventHeldException.HoldReason.BACKLOG_PENDING)))
        .isSameAs(SagaRunner.HELD_ERROR_TYPE);
    assertThat(
            SagaRunner.errorTypeOf(
                new SagaSkippedWhileFaultedException(sagaId, GlobalOffset.of(5L))))
        .isSameAs(SagaRunner.SKIPPED_WHILE_FAULTED_ERROR_TYPE);
    assertThat(SagaRunner.COLLISION_ERROR_TYPE)
        .isEqualTo(org.streamrune.core.saga.SagaTypeCollisionException.class.getName());
    assertThat(
            SagaRunner.errorTypeOf(
                new org.streamrune.core.saga.SagaTypeCollisionException(
                    sagaId,
                    org.streamrune.core.types.SagaType.of("a"),
                    org.streamrune.core.types.SagaType.of("b"))))
        .isSameAs(SagaRunner.COLLISION_ERROR_TYPE);
    assertThat(SagaRunner.errorTypeOf(new IllegalStateException("x")))
        .isEqualTo(IllegalStateException.class.getName());
  }

  /** A hold cause outside the hold error types is refused: its entries would read as a poison's. */
  @Test
  void aHoldCauseOutsideTheHoldErrorTypes_isRefused() {
    SagaRunner.requireHoldCause(
        new SagaEventHeldException(
            sagaId, GlobalOffset.of(5L), SagaEventHeldException.HoldReason.BACKLOG_PENDING));
    SagaRunner.requireHoldCause(new SagaSkippedWhileFaultedException(sagaId, GlobalOffset.of(5L)));
    assertThat(catchThrowable(() -> SagaRunner.requireHoldCause(new IllegalStateException("x"))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("java.lang.IllegalStateException");
  }

  /**
   * Crash point (b) — first half of a fresh-start poison: crash after {@code publish}, before
   * {@code createFaulted}. Entry only, row absent; a correlated event in the window is held
   * BEFORE_START (the entry is the ownership signal); the start's redelivery re-drives, meets the
   * poison again and creates the FAULTED row.
   */
  @Test
  void evolvePoisonOnAFreshStart_crashAfterTheEntry_beforeTheFaultedRow_rerunConverges() {
    orchestrator.poisonStart = true;
    var crashBeforeCreate =
        new ForwardingSagaStore(inner) {
          private boolean crashed;

          @Override
          public void createFaulted(SagaId id, SagaType t, SagaState initial) {
            if (!crashed) {
              crashed = true;
              throw new ForwardingSagaStore.SimulatedCrash("publish, before createFaulted");
            }
            super.createFaulted(id, t, initial);
          }
        };
    var runner = runner(crashBeforeCreate, orchestrator);

    Throwable crash = catchThrowable(() -> deliver(runner, startEvent(3L)));
    assertThat(crash).isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);
    assertThat(inner.load(sagaId, TYPE, StartState.class)).as("entry only, row absent").isEmpty();
    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.eventOffset().value()).isEqualTo(3L));

    deliver(runner, correlatedEvent(5L)); // in the window: the entry makes the saga a known one
    assertThat(held.get("BEFORE_START").get()).isEqualTo(1);
    assertThat(inner.load(sagaId, TYPE, StartState.class)).isEmpty();

    deliver(runner, startEvent(3L)); // the start's redelivery
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.genesisApplied()).isFalse();
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(row.preFaultStatus()).isNull();
    assertThat(row.version()).isEqualTo(1L);
    assertThat(entries()).as("the refreshed start entry + the held correlated one").hasSize(2);
    assertThat(entries().stream().filter(e -> e.eventOffset().value() == 3L).toList())
        .as("the redelivery refreshed the start entry; no duplicate")
        .singleElement()
        .satisfies(e -> assertThat(e.errorType()).isEqualTo(RuntimeException.class.getName()));
    assertThat(faulted.get()).isEqualTo(1);
  }

  /**
   * Start-handle poison: a START-path {@code handle} poison over the genesis-pending row, with the
   * process stopping before the entry write. The poison handler writes no shield before its entry,
   * so the row is left genesis-pending and unshielded with no entry: a correlated event delivered
   * now is held GENESIS_PENDING; the start's redelivery re-drives the genesis through the executor,
   * meets the poison again and faults the row with {@code pre_fault_status = NULL} — a
   * genesis-pending forward fault has nothing to resume (a replay re-evolves from {@code
   * initialState}); both stores record NULL for it.
   */
  @Test
  void startHandlePoison_crashBeforeTheEntry_rerunConverges() {
    orchestrator.poisonStartHandle = true;
    var crashBeforeTheEntry =
        new ForwardingSagaDeadLetterStore(dlq) {
          private boolean crashed;

          @Override
          public void publishShielded(SagaDeadLetterEntry entry) {
            if (!crashed) {
              crashed = true;
              throw new ForwardingSagaStore.SimulatedCrash("nothing: before the entry");
            }
            super.publishShielded(entry);
          }
        };
    var runner =
        SagaRunner.<StartState>builder()
            .orchestrator(orchestrator)
            .sagaStore(store)
            .commandBus(bus)
            .sagaDeadLetterStore(crashBeforeTheEntry)
            .metrics(
                new StreamRuneMetrics() {
                  @Override
                  public void recordSagaEventHeld(String sagaType, String reason) {
                    held.computeIfAbsent(reason, r -> new AtomicInteger()).incrementAndGet();
                  }

                  @Override
                  public void recordSagaFaulted(String sagaType) {
                    faulted.incrementAndGet();
                  }
                })
            // The bus is a test double that stores nothing; the fence is tested in
            // SagaForwardFence*Test.
            .forwardFence(false)
            .build();

    Throwable crash = catchThrowable(() -> deliver(runner, startEvent(3L)));
    assertThat(crash).isInstanceOf(ForwardingSagaStore.SimulatedCrash.class);
    var afterCrash = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(afterCrash.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(afterCrash.version()).isEqualTo(1L);
    assertThat(afterCrash.genesisApplied()).isFalse();
    assertThat(afterCrash.deadLetterPending()).as("no shield without its entry").isFalse();
    assertThat(entries()).isEmpty();
    assertThat(bus.count("step-1")).as("handle threw before any dispatch").isZero();

    deliver(runner, correlatedEvent(5L)); // in the window
    assertThat(held.get("GENESIS_PENDING").get()).isEqualTo(1);
    assertThat(held.containsKey("BACKLOG_PENDING")).isFalse();
    assertThat(orchestrator.consumedCorrelatedOffsets).isEmpty();

    deliver(runner, startEvent(3L)); // the start's redelivery re-drives the genesis
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.preFaultStatus())
        .as("genesis-pending forward fault: nothing to resume")
        .isNull();
    assertThat(row.genesisApplied()).isFalse();
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(row.version()).isEqualTo(2L);
    assertThat(entries()).hasSize(2);
    assertThat(entries().stream().filter(e -> e.eventOffset().value() == 3L).toList())
        .singleElement()
        .satisfies(e -> assertThat(e.errorType()).isEqualTo(RuntimeException.class.getName()));
    assertThat(entries().stream().filter(e -> e.eventOffset().value() == 5L).toList())
        .singleElement()
        .satisfies(e -> assertThat(e.errorMessage()).contains("GENESIS_PENDING"));
    assertThat(faulted.get()).isEqualTo(1);
    assertThat(bus.count("step-1")).isZero();
  }

  /**
   * The genesis-pending window, closed end-to-end: a live correlated event over a genesis-pending
   * row is held (not applied, so the start's redelivery has nothing to clobber), the redelivery
   * commits the genesis, and the drain applies the held event in order.
   */
  @Test
  void genesisPendingWindow_heldEvent_isNotClobberedByTheStartRedelivery_andDrainsInOrder() {
    inner.createGenesisPending(
        sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING, false);
    var runner = runner();

    deliver(runner, correlatedEvent(5L));
    assertThat(held.get("GENESIS_PENDING").get()).isEqualTo(1);
    assertThat(orchestrator.consumedCorrelatedOffsets).isEmpty();

    deliver(runner, startEvent(3L)); // the start's redelivery re-drives and commits the genesis
    var applied = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(applied.version()).isEqualTo(2L);
    assertThat(applied.genesisApplied()).isTrue();
    assertThat(applied.lastAppliedOffset()).isEqualTo(3L);
    assertThat(applied.deadLetterPending())
        .as("the shield outlives the genesis commit: only the drain clears it")
        .isTrue();
    assertThat(orchestrator.consumedCorrelatedOffsets)
        .as("nothing was applied out of order, so the redelivery clobbered nothing")
        .isEmpty();
    assertThat(bus.count("step-1")).isEqualTo(1);
    assertThat(bus.count("step-2")).isEqualTo(1);

    assertThat(runner.feedReplay(sagaId, correlatedEvent(5L), false, /* operatorForced= */ false))
        .isEqualTo(StepOutcome.FORWARD_PROGRESSED);
    assertThat(orchestrator.consumedCorrelatedOffsets).containsExactly(5L);
    var drained = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(drained.lastReplayedOffset()).isEqualTo(5L);
    assertThat(drained.lastAppliedOffset()).isEqualTo(5L);
    assertThat(drained.version()).isEqualTo(3L);
    assertThat(entries()).as("the runner never discards; that is the replayer's write").hasSize(1);
  }

  /**
   * The fault write conflicts because a concurrent path TERMINALIZED the saga (a sweeper, a timeout
   * runner, another replica). The reload sees the terminal row and stops: no second {@code
   * markFaulted} (both stores would refuse it), no spurious cas-conflict sample, no misleading
   * WARN. The entry is kept for the drain's discard.
   */
  @Test
  void faultWriteConflictsOnce_reloadShowsAConcurrentTerminalRow_noSecondWrite_noSecondConflict() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var terminalizedUnderneath =
        new ForwardingSagaStore(inner) {
          private boolean first = true;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (first) {
              first = false;
              inner.update(
                  id, t, new StartState(SagaStatus.COMPLETED, "order-1"), SagaStatus.COMPLETED, v);
              throw new OptimisticLockException("lost to a concurrent terminalization");
            }
            throw new AssertionError("a terminal row must not be written again");
          }
        };
    var runner = runner(terminalizedUnderneath, orchestrator);

    Throwable thrown = catchThrowable(() -> deliver(runner, correlatedEvent(5L)));

    assertThat(thrown).isNull();
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(row.version()).isEqualTo(2L);
    assertThat(row.deadLetterPending())
        .as("the shield was set before the write; the drain's discard clears it")
        .isTrue();
    assertThat(entries()).hasSize(1);
    assertThat(casConflicts.get())
        .as("exactly the first conflict; no refused second write")
        .isEqualTo(1);
    assertThat(faulted.get()).isZero();
  }

  /**
   * A still-poison {@code feedReplay} onto an ALREADY-FAULTED row refreshes the entry and bumps the
   * version, but {@code markFaulted} returns {@code false} — no transition, so no second {@code
   * saga.faulted} sample.
   */
  @Test
  void stillPoisonFeedReplay_ontoAnAlreadyFaultedRow_refreshesTheEntry_noSecondFaultedSample() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var runner = runner();
    deliver(runner, correlatedEvent(5L)); // the live poison: FAULTED v2, one entry, one sample
    assertThat(faulted.get()).isEqualTo(1);

    assertThat(runner.feedReplay(sagaId, correlatedEvent(5L), false, /* operatorForced= */ false))
        .isEqualTo(StepOutcome.FAULTED);

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.version())
        .as("the idempotent markFaulted still bumps the version")
        .isEqualTo(3L);
    assertThat(row.preFaultStatus())
        .as("a still-poison refresh keeps the recorded status")
        .isEqualTo(SagaStatus.RUNNING);
    assertThat(faulted.get())
        .as("markFaulted returned false: no transition, no sample")
        .isEqualTo(1);
    assertThat(entries()).hasSize(1);
    assertThat(quarantined.get())
        .as("the entry was refreshed (upsert), and counted as such")
        .isEqualTo(2);
  }

  // ===== The remaining durable-write branches of the single poison handler, the
  // ===== replay feed's two paths, the router contract, and the metric contract.

  /**
   * Row-less residual, second spelling: {@code initialState} RETURNS null (the SPI violation the
   * executor already quarantines) instead of throwing. The old {@code markFaulted} guarded this
   * with {@code if (genesis != null)}; without the guard {@code createFaulted(null)} throws IAE out
   * of the poison handler and wedges the subscription. Entry only, no row, no throw.
   */
  @Test
  void nullInitialStateOnAStartPoison_recordsTheEntryOnly_noRow_noThrow() {
    var nullGenesis =
        new DelegatingOrchestrator(orchestrator) {
          @Override
          public StartState initialState(SagaId id) {
            return null;
          }
        };
    var runner = runner(store, nullGenesis);

    Throwable thrown = catchThrowable(() -> deliver(runner, startEvent(3L)));

    assertThat(thrown).isNull();
    assertThat(inner.load(sagaId, TYPE, StartState.class)).isEmpty();
    assertThat(entries())
        .singleElement()
        .satisfies(e -> assertThat(e.errorType()).isEqualTo(NullPointerException.class.getName()));
    assertThat(faulted.get()).isZero();
    assertThat(held).isEmpty();
  }

  /** First half: the fault write conflicts once and the reload shows a concurrent fault. */
  @Test
  void faultWriteConflictsOnce_reloadShowsAConcurrentFault_noSecondWrite_noOwnFaultedSample() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var concurrentFaultWins =
        new ForwardingSagaStore(inner) {
          private boolean first = true;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (first) {
              first = false;
              inner.markFaulted(id, t, v); // the concurrent path's fault lands first
              throw new OptimisticLockException("lost to the concurrent fault");
            }
            throw new AssertionError("a row already FAULTED must not be written again");
          }
        };
    var runner = runner(concurrentFaultWins, orchestrator);

    deliver(runner, correlatedEvent(5L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.version()).as("exactly one fault write landed").isEqualTo(2L);
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(entries()).hasSize(1);
    assertThat(casConflicts.get()).isEqualTo(1);
    assertThat(faulted.get()).as("the transition was the concurrent path's, not ours").isZero();
  }

  /** Second half: the fault write conflicts once, then wins at the reloaded version. */
  @Test
  void faultWriteConflictsOnce_thenWinsAtTheReloadedVersion() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var advancedOnce =
        new ForwardingSagaStore(inner) {
          private boolean first = true;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            if (first) {
              first = false;
              // a concurrent forward step advanced the row (v1 -> v2, still RUNNING)
              inner.update(
                  id, t, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING, v);
              throw new OptimisticLockException("stale version");
            }
            return super.markFaulted(id, t, v);
          }
        };
    var runner = runner(advancedOnce, orchestrator);

    deliver(runner, correlatedEvent(5L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.version()).as("v1 -> v2 (concurrent) -> v3 (our fault)").isEqualTo(3L);
    assertThat(row.preFaultStatus()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(entries()).hasSize(1);
    assertThat(casConflicts.get()).isEqualTo(1);
    assertThat(faulted.get()).isEqualTo(1);
  }

  /**
   * The fault write conflicts and the reload cannot read the row back (deterministic): logged,
   * never re-raised as poison from inside the handler; the entry and the shield stand.
   */
  @Test
  void faultWriteConflicts_andTheReloadIsUnreadable_isLoggedNotThrown() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var conflictThenUnreadable =
        new ForwardingSagaStore(inner) {
          private int loads;

          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            throw new OptimisticLockException("stale version");
          }

          @Override
          public <T extends SagaState> Optional<LoadedSaga<T>> load(
              SagaId id, SagaType t, Class<T> type) {
            if (++loads
                == 3) { // 1: the live delivery, 2: recordPoison, 3: the post-conflict reload
              throw new SagaStateSerializationException(
                  "Failed to load saga state: " + id,
                  id,
                  new UncheckedIOException(new IOException("unmappable stored state")));
            }
            return super.load(id, t, type);
          }
        };
    var runner = runner(conflictThenUnreadable, orchestrator);

    Throwable thrown = catchThrowable(() -> deliver(runner, correlatedEvent(5L)));

    assertThat(thrown).isNull();
    assertThat(entries()).hasSize(1);
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.deadLetterPending()).isTrue();
    assertThat(faulted.get()).isZero();
    assertThat(casConflicts.get()).isEqualTo(1);
  }

  /**
   * The poison handler's OWN load cannot read the row back (deterministic conversion failure): the
   * shield and the entry are recorded, the fault write is skipped loudly, nothing is thrown (thrown
   * from inside the handler it would escape the listener's catch).
   */
  @Test
  void poisonHandlerLoadUnreadable_recordsShieldAndEntry_skipsTheFaultWrite() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var unreadableOnPoison =
        new ForwardingSagaStore(inner) {
          private int loads;

          @Override
          public <T extends SagaState> Optional<LoadedSaga<T>> load(
              SagaId id, SagaType t, Class<T> type) {
            if (++loads == 2) { // 1: the live delivery, 2: recordPoison's own load
              throw new SagaStateSerializationException(
                  "Failed to load saga state: " + id,
                  id,
                  new UncheckedIOException(new IOException("unmappable stored state")));
            }
            return super.load(id, t, type);
          }
        };
    var runner = runner(unreadableOnPoison, orchestrator);

    Throwable thrown = catchThrowable(() -> deliver(runner, correlatedEvent(5L)));

    assertThat(thrown).isNull();
    assertThat(entries()).singleElement();
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.deadLetterPending()).as("the shield is set before the fault write").isTrue();
    assertThat(row.status())
        .as("the fault write was skipped, loudly")
        .isEqualTo(SagaStatus.RUNNING);
    assertThat(row.version()).isEqualTo(1L);
    assertThat(faulted.get()).isZero();
    assertThat(casConflicts.get()).isZero();
  }

  /** The row vanished between the poison load and the fault write: the FAULTED row is created. */
  @Test
  void faultWriteConflicts_andTheRowVanishedOnReload_createsTheFaultedRow() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    orchestrator.poisonCorrelated = true;
    var deletedUnderneath =
        new ForwardingSagaStore(inner) {
          @Override
          public boolean markFaulted(SagaId id, SagaType t, long v) {
            inner.delete(id, t);
            throw new OptimisticLockException("row deleted underneath the fault write");
          }
        };
    var runner = runner(deletedUnderneath, orchestrator);

    deliver(runner, correlatedEvent(5L));

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.version()).isEqualTo(1L);
    assertThat(row.genesisApplied()).isFalse();
    assertThat(row.preFaultStatus()).isNull();
    assertThat(row.deadLetterPending()).as("createFaulted carries the shield").isTrue();
    assertThat(entries()).hasSize(1);
    assertThat(faulted.get()).isEqualTo(1);
  }

  /**
   * The post-conflict reload inside the poison handler (a concurrent deliverer won the FAULTED-row
   * create) must not turn a deterministic conversion failure into poison — thrown from INSIDE the
   * handler it would escape the listener's catch and wedge the subscription. The shield is already
   * set; the fault write is skipped, loudly.
   */
  @Test
  void concurrentCreateRace_unreadableRowOnTheReload_isLoggedNotThrown() {
    orchestrator.poisonStart = true;
    var racing =
        new ForwardingSagaStore(inner) {
          private int loads;

          @Override
          public void createFaulted(SagaId id, SagaType t, SagaState initial) {
            inner.create(id, t, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
            throw new OptimisticLockException("a concurrent deliverer created the row first");
          }

          @Override
          public <T extends SagaState> Optional<LoadedSaga<T>> load(
              SagaId id, SagaType t, Class<T> type) {
            if (++loads
                == 3) { // 1: the live delivery, 2: recordPoison, 3: the post-conflict reload
              throw new SagaStateSerializationException(
                  "Failed to load saga state: " + id,
                  id,
                  new UncheckedIOException(new IOException("unmappable stored state")));
            }
            return super.load(id, t, type);
          }
        };
    var runner = runner(racing, orchestrator);

    Throwable thrown = catchThrowable(() -> deliver(runner, startEvent(3L)));

    assertThat(thrown).isNull();
    assertThat(entries()).hasSize(1);
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.deadLetterPending()).as("the shield was set before the reload").isTrue();
    assertThat(row.status())
        .as("the fault write was skipped, loudly")
        .isEqualTo(SagaStatus.RUNNING);
    assertThat(faulted.get()).isZero();
    assertThat(casConflicts.get()).isEqualTo(1);
  }

  /** The replay feed IS the recovery channel: it never applies the live hold rules. */
  @Test
  void feedReplay_neverAppliesTheLiveHoldRules_appliesOverAShieldedRow() {
    inner.create(sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING);
    inner.setDeadLetterPending(sagaId, TYPE, true);
    var runner = runner();

    assertThat(runner.feedReplay(sagaId, correlatedEvent(7L), false, /* operatorForced= */ false))
        .isEqualTo(StepOutcome.FORWARD_PROGRESSED);

    assertThat(orchestrator.consumedCorrelatedOffsets).containsExactly(7L);
    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.lastReplayedOffset()).isEqualTo(7L);
    assertThat(row.lastAppliedOffset()).isEqualTo(7L);
    assertThat(row.deadLetterPending()).as("only the drain clears the shield").isTrue();
    assertThat(entries()).isEmpty();
    assertThat(held).isEmpty();
  }

  /** The start-path contract: a replayed START entry re-drives a FAULTED genesis-pending row. */
  @Test
  void feedReplay_startPath_reDrivesAFaultedGenesisPendingRow_onceTheOrchestratorIsFixed() {
    orchestrator.poisonStart = true;
    var runner = runner();
    deliver(
        runner,
        startEvent(3L)); // fresh-start poison end state: FAULTED row, genesis pending, one entry
    assertThat(inner.load(sagaId, TYPE, StartState.class).orElseThrow().status())
        .isEqualTo(SagaStatus.FAULTED);
    orchestrator.poisonStart = false; // the operator shipped the fix

    assertThat(runner.feedReplay(sagaId, startEvent(3L), true, /* operatorForced= */ false))
        .isEqualTo(StepOutcome.FORWARD_PROGRESSED);

    var row = inner.load(sagaId, TYPE, StartState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row.genesisApplied()).isTrue();
    assertThat(row.preFaultStatus()).as("the success CAS clears the fault").isNull();
    assertThat(row.version()).isEqualTo(2L);
    assertThat(row.lastReplayedOffset()).isEqualTo(3L);
    assertThat(bus.count("step-1")).isEqualTo(1);
    assertThat(bus.count("step-2")).isEqualTo(1);
    assertThat(entries()).as("the runner never discards; that is the replayer's write").hasSize(1);
  }

  /**
   * The router contract: live routing, and a throwing router is null-saga poison. An event that
   * carries the saga's origin is routed by it and the application's router is not asked, so a
   * broken router leaves such an event alone; it is poison only for an event it is asked about.
   * This case names both routes itself, whatever the route of the run.
   */
  @Test
  void resolveTarget_routesLikeLiveDelivery_andAThrowingRouterIsNullSagaPoison() {
    orchestrator.routesAdvanceByEventData = true;
    var runner = runner();

    assertThat(runner.resolveTarget(startEvent(3L)))
        .contains(new SagaRunner.ReplayTarget(sagaId, true));
    assertThat(runner.resolveTarget(SagaStartFixtures.correlatedEvent(5L)))
        .contains(new SagaRunner.ReplayTarget(sagaId, false));
    assertThat(runner.resolveTarget(advanceOfAnotherCause(5L)))
        .contains(new SagaRunner.ReplayTarget(sagaId, false));
    assertThat(runner.resolveTarget(unrelatedEvent(8L))).isEmpty();

    var brokenRouter =
        new DelegatingOrchestrator(orchestrator) {
          @Override
          public Optional<SagaId> correlateByEventData(StreamId streamId, DomainEvent event) {
            throw new IllegalStateException("router broken");
          }
        };
    var broken = runner(store, brokenRouter);
    assertThat(broken.resolveTarget(SagaStartFixtures.correlatedEvent(5L)))
        .as("an event with the saga's origin does not reach the router")
        .contains(new SagaRunner.ReplayTarget(sagaId, false));
    Throwable poison = catchThrowable(() -> broken.resolveTarget(advanceOfAnotherCause(5L)));
    assertThat(poison).isInstanceOf(SagaPoisonException.class);
    assertThat(((SagaPoisonException) poison).sagaId()).isNull();

    // through the listener: a null-saga entry, nothing else
    deliver(broken, advanceOfAnotherCause(5L));
    assertThat(dlq.findAll(10))
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.sagaId()).isNull();
              assertThat(e.sagaType()).isEqualTo(TYPE);
              assertThat(e.errorType()).isEqualTo(IllegalStateException.class.getName());
            });
    assertThat(inner.load(sagaId, TYPE, StartState.class)).isEmpty();
    assertThat(faulted.get()).isZero();
  }

  /** Metric contract: {@code saga.event_held} is a strict subset of {@code saga.quarantined}. */
  @Test
  void everyHoldAlsoCountsAsAQuarantine() {
    inner.createGenesisPending(
        sagaId, TYPE, new StartState(SagaStatus.RUNNING, "order-1"), SagaStatus.RUNNING, false);
    var runner = runner();

    deliver(runner, correlatedEvent(5L));
    deliver(runner, correlatedEvent(6L));

    assertThat(held.get("GENESIS_PENDING").get()).isEqualTo(2);
    assertThat(quarantined.get()).isEqualTo(2);
    assertThat(entries()).hasSize(2);
  }

  // ===== helpers

  /** Forwards every SPI call to {@code inner}; subclasses override one method at a time. */
  private static class DelegatingOrchestrator implements SagaOrchestrator<StartState> {
    @Override
    public SagaType sagaType() {
      return inner.sagaType();
    }

    private final SagaOrchestrator<StartState> inner;

    DelegatingOrchestrator(SagaOrchestrator<StartState> inner) {
      this.inner = inner;
    }

    @Override
    public Class<StartState> stateType() {
      return inner.stateType();
    }

    @Override
    public StartState initialState(SagaId id) {
      return inner.initialState(id);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return inner.isStartEvent(event);
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return inner.extractSagaId(event);
    }

    @Override
    public Optional<SagaId> correlateByEventData(StreamId streamId, DomainEvent event) {
      return inner.correlateByEventData(streamId, event);
    }

    @Override
    public StartState evolve(StartState state, EventEnvelope event) {
      return inner.evolve(state, event);
    }

    @Override
    public List<SagaCommand> handle(StartState state, EventEnvelope event) {
      return inner.handle(state, event);
    }

    @Override
    public List<SagaCommand> compensate(
        StartState state, Throwable failure, SagaCommand failedCommand) {
      return inner.compensate(state, failure, failedCommand);
    }
  }

  private record Unrelated() implements DomainEvent {}

  /** An event neither router claims. */
  private static EventEnvelope unrelatedEvent(long globalOffset) {
    return new EventEnvelope(
        GlobalOffset.of(globalOffset),
        StreamId.of(STREAM_TYPE, AggregateId.of("other-stream")),
        Version.initial(),
        new EventType("Unrelated"),
        new Unrelated(),
        new EventMetadata(
            EventId.of("evt-" + UUID.randomUUID()),
            CommandId.of("cmd-" + UUID.randomUUID()),
            null,
            CorrelationId.of("saga-1"),
            null,
            null,
            Instant.now()));
  }
}
