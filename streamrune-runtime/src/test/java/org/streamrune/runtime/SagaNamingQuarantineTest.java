package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.NamingQuarantineFixtures.BROKEN;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.PAYMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.SHIPMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.EventType;
import org.streamrune.runtime.NamingQuarantineFixtures.ExpressShipped;
import org.streamrune.runtime.NamingQuarantineFixtures.Node;
import org.streamrune.runtime.NamingQuarantineFixtures.OpenShipment;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;

/**
 * A forward command that a naming or registration mistake refuses quarantines its saga: the saga is
 * {@code FAULTED}, the triggering event is a saga dead-letter entry whose error type is the
 * refusal, nothing is compensated, the other sagas of the type go on, and the timeout runner does
 * not claim it. After the fix, {@code replayAll} runs the step again under the same forward keys:
 * the commands stored before the refusal answer from the command inbox, the rest run once, and the
 * saga completes.
 *
 * <p>Each variant refuses the second of the step's three forward commands ({@code ShipOrder}) after
 * the first ({@code ReserveStock}) committed: the bus has no name for the event it returns, the
 * store does not know the name the bus gives it, the registry cannot name its class, or the load of
 * the shipment meets a stored name the release does not resolve. The entry is anchored at the
 * trigger's timestamp, so the replay's key-age guard counts the inbox window from the event's
 * timestamp.
 */
class SagaNamingQuarantineTest {

  @Test
  void aForwardCommandWhoseEventHasNoNameQuarantinesItsSagaAndAReplayAfterTheFixCompletesIt() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.place("b", false);

    broken.deliver();

    assertQuarantined(w, "a", UnregisteredEventClassException.class);
    assertThat(w.entries("a").getFirst().errorMessage()).contains(ExpressShipped.class.getName());
    assertThat(w.row("b").status())
        .as("a saga of the same type, in the same page, goes on")
        .isEqualTo(SagaStatus.RUNNING);

    broken.deliver(); // the replies: b completes, a's reply is held behind its entry
    assertThat(w.row("b").status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(w.entries("a")).hasSize(2);

    w.clock.advance(Duration.ofMinutes(10));
    broken.timeouts().pollCycle(w.clock.instant());
    assertThat(w.row("a").status())
        .as("the timeout runner does not claim a FAULTED saga")
        .isEqualTo(SagaStatus.FAULTED);
    assertThat(w.deciders.refund.decisions).hasValue(0);

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.REPLAYED, ReplayOutcome.REPLAYED);
    fixed.deliver();

    assertCompletedOnce(w, "a");
    assertThat(w.deciders.reserve.decisions).as("a and b").hasValue(2);
    assertThat(w.deciders.ship.decisions).as("a refused, b, a replayed").hasValue(3);
    assertThat(w.deciders.notify.decisions).as("b, a replayed").hasValue(2);
  }

  @Test
  void aForwardCommandTheStoreRefusesForItsEventNameIsQuarantined() {
    World w = new World(FIXED);
    Node mismatched = w.node(NamingQuarantineFixtures.registry(false, true, true));
    mismatched.place("a", true);

    mismatched.deliver();

    assertQuarantined(w, "a", UnknownEventTypeException.class);
    assertThat(w.entries("a").getFirst().errorMessage()).contains("'express.shipped'");

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    assertCompletedOnce(w, "a");
  }

  @Test
  void aForwardCommandWhoseEventClassTheRegistryCannotNameIsQuarantined() {
    World w = new World();
    Node partial = w.node(new NamingQuarantineFixtures.CannotNameExpress(FIXED));
    partial.place("a", true);

    partial.deliver();

    assertQuarantined(w, "a", UnregisteredEventClassException.class);
    assertThat(w.entries("a").getFirst().errorMessage()).contains("cannot name");

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    assertCompletedOnce(w, "a");
  }

  @Test
  void aStoredNameTheLoadOfTheTargetDoesNotResolveIsQuarantined() {
    World w = new World(FIXED);
    Node node = w.node(FIXED);
    node.bus().execute(new OpenShipment("a"));
    node.deliver();
    w.storeNames.current = NamingQuarantineFixtures.registry(true, false, false);
    node.place("a", true);

    node.deliver();

    assertQuarantined(w, "a", UnknownEventTypeException.class);

    w.storeNames.current = FIXED;
    assertThat(node.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.REPLAYED);
    node.deliver();
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(w.stored(STOCK, "a")).containsExactly("StockReserved");
    assertThat(w.deciders.reserve.decisions).hasValue(1);
    assertThat(w.deciders.refund.decisions).hasValue(0);
  }

  /**
   * The re-drive guard of a naming quarantine is measured from the triggering event, the entry's
   * anchor: the commands the step ran on its first delivery were recorded then, and the inbox
   * prunes them a window later. The first replay comes past the window from the event, so it is
   * refused with nothing dispatched; {@code force} re-drives it.
   */
  @Test
  void aReplayPastTheInboxWindowFromTheTriggeringEventIsRefusedUntilForced() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();
    assertQuarantined(w, "a", UnregisteredEventClassException.class);

    w.clock.advance(Duration.ofDays(8));
    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STALE_REDRIVE_BLOCKED);
    assertThat(w.deciders.ship.decisions).as("nothing dispatched").hasValue(1);
    assertThat(w.row("a").status()).isEqualTo(SagaStatus.FAULTED);

    assertThat(fixed.replayer().replayAll(sagaId("a"), true))
        .containsExactly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    assertCompletedOnce(w, "a");
  }

  /** Inside the window from the triggering event, the replay runs. */
  @Test
  void aReplayInsideTheInboxWindowFromTheTriggeringEventRuns() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();

    w.clock.advance(Duration.ofDays(6));
    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    assertCompletedOnce(w, "a");
  }

  /**
   * A release that is still broken answers the replay with {@code STILL_POISON}: the step runs
   * again, the stored command answers from the inbox, and the entry stays.
   */
  @Test
  void aReplayBeforeTheFixLeavesTheEntry() {
    World w = new World();
    Node broken = w.node(BROKEN);
    broken.place("a", true);
    broken.deliver();

    assertThat(broken.replayer().replayAll(sagaId("a")))
        .containsExactly(ReplayOutcome.STILL_POISON);
    assertQuarantined(w, "a", UnregisteredEventClassException.class);

    Node fixed = w.node(FIXED);
    assertThat(fixed.replayer().replayAll(sagaId("a"))).containsExactly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    assertCompletedOnce(w, "a");
  }

  /** The saga of {@code orderId} is quarantined at its start event, and nothing was undone. */
  static void assertQuarantined(World w, String orderId, Class<? extends Throwable> refusal) {
    assertThat(w.row(orderId).status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(w.row(orderId).preFaultStatus()).as("faulted on its genesis-pending row").isNull();
    List<SagaDeadLetterEntry> entries = w.entries(orderId);
    // Entries of one fault instant come in no particular order: the refusal's is the one that is
    // not a hold.
    List<SagaDeadLetterEntry> refusals =
        entries.stream().filter(e -> !SagaRunner.HOLD_ERROR_TYPES.contains(e.errorType())).toList();
    assertThat(refusals)
        .as("one entry for the refusal; a later event of the saga delivered with it is held")
        .hasSize(1);
    SagaDeadLetterEntry entry = refusals.getFirst();
    assertThat(entry.errorType()).isEqualTo(refusal.getName());
    assertThat(entry.eventType()).isEqualTo(new EventType("OrderPlaced"));
    assertThat(entry.firstReplayStartedAt())
        .as("anchored at the trigger: commands of its step may be keyed since then")
        .isEqualTo(w.placedAt(orderId));
    assertThat(w.deciders.refund.decisions).as("nothing compensated").hasValue(0);
    assertThat(w.stored(PAYMENTS, orderId)).isEmpty();
    assertThat(w.stored(STOCK, orderId))
        .as("the command before the refused one committed")
        .containsExactly("StockReserved");
    assertThat(w.deadLetters.all()).as("a saga's command is not dead-lettered").isEmpty();
  }

  /** The saga of {@code orderId} completed and each of its commands stored its event once. */
  static void assertCompletedOnce(World w, String orderId) {
    assertThat(w.row(orderId).status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(w.entries(orderId)).isEmpty();
    assertThat(w.stored(STOCK, orderId)).containsExactly("StockReserved");
    assertThat(w.stored(SHIPMENTS, orderId)).containsExactly("ExpressShipped");
    assertThat(w.stored(NamingQuarantineFixtures.CUSTOMERS, orderId))
        .containsExactly("CustomerNotified");
    assertThat(w.stored(PAYMENTS, orderId)).isEmpty();
    assertThat(w.deciders.refund.decisions).hasValue(0);
  }
}
