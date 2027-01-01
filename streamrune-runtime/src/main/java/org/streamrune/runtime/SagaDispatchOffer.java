package org.streamrune.runtime;

import java.util.function.BooleanSupplier;
import org.streamrune.core.Command;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.IdempotencyKey;

/**
 * The saga a dispatch is made for, handed from {@link SagaCommandDispatch} to {@link
 * VirtualThreadCommandBus} in a field of the dispatching thread, beside the scoped values the
 * dispatch binds.
 *
 * <p>The bus takes the offer at the start of the keyed dispatch it was made for, which empties the
 * field, so a command dispatched inside that command is not compared with it. It compares the offer
 * with the bindings it reads, and the events of the command then carry the offer's origin,
 * causation id and correlation id, and a fenced forward command is fenced against the offer's saga
 * ({@code VirtualThreadCommandBus.EventProvenance}, {@code VirtualThreadCommandBus.fenceOrigin}).
 * Saga dispatch withdraws an offer the bus did not take when the call returns (a bus of another
 * kind, or one that failed before it reached the dispatch), so no later dispatch of the thread
 * meets it.
 *
 * <p><b>Only the saga's own command takes it.</b> A keyed dispatch of another command on the same
 * thread before the saga's — a bus decorator in front of the bus that dispatches an audit or
 * metering command of its own and then delegates — leaves the offer in place: the dispatch takes it
 * only when it carries the saga's command: the same instance, or a command of its class under the
 * saga's key (a copy a decorator rebuilds). That other command — of another class, also under the
 * saga's key, on this bus or another — like any command dispatched while the saga's runs, is not
 * the saga's: the bus binds the saga marker to {@code false} for it, so it is authorized as any
 * command is, with no saga system principal. Its events carry the bound saga provenance and it is
 * not fenced, since the forward marker names the saga's key, not its own. The saga's command still
 * takes the offer, is compared with it and is fenced against it, also when a decorator hands it to
 * the bus under another key. A decorator that hands the bus another command object under another
 * key, or that runs it through {@code executeAsync}, makes it an ordinary dispatch: not compared,
 * not fenced and not the saga's, so a gated command is refused. A decorator forwards the command
 * instance or its key, on the calling thread.
 *
 * <p><b>Taken for the run of the dispatch.</b> The dispatch that takes the offer gives it back when
 * it returns, so a decorator that dispatches the saga's command again — a retry after a transient
 * failure — dispatches the saga's command again; what is dispatched while a dispatch of it runs
 * finds no offer. Saga dispatch withdraws the offer when its own call returns.
 *
 * @param origin the saga the dispatch is made for
 * @param causationId the causation id of the dispatch's cause: the event that caused it, or {@code
 *     null}
 * @param command the saga's command the dispatch is made for
 * @param key the idempotency key of the command
 * @param forwardFenced whether the command is a forward command fenced at its commit, so the
 *     forward marker of {@code key} is bound
 * @param outlivedItsKey whether, at the time it is asked, the inbox may have pruned the row of an
 *     earlier run of the command; the bus asks after a lookup that found none
 */
record SagaDispatchOffer(
    SagaOrigin origin,
    CausationId causationId,
    Command command,
    IdempotencyKey key,
    boolean forwardFenced,
    BooleanSupplier outlivedItsKey) {

  private static final ThreadLocal<SagaDispatchOffer> OFFERED = new ThreadLocal<>();

  /** Offers this dispatch to the next keyed dispatch of the command bus on this thread. */
  void offer() {
    OFFERED.set(this);
  }

  /**
   * Takes the offer of this thread for the keyed dispatch of {@code command} under {@code key}:
   * when the offer was made for that command (the same instance) or for that key. An offer made for
   * another command and another key stays in place for the dispatch it was made for.
   *
   * @return the offer, which no later call returns; {@code null} when there is none for this
   *     dispatch
   */
  static SagaDispatchOffer take(Command command, IdempotencyKey key) {
    SagaDispatchOffer offer = OFFERED.get();
    if (offer == null) {
      return null;
    }
    // The saga's command: the instance, or a copy of its class rebuilt under the saga's key.
    boolean theSagas =
        offer.command() == command
            || (offer.key().equals(key) && offer.command().getClass() == command.getClass());
    if (!theSagas) {
      return null;
    }
    OFFERED.remove();
    return offer;
  }

  /**
   * Gives the offer back when the dispatch that took it returns, unless another one waits: a second
   * dispatch of the saga's command by a decorator is the saga's again, and saga dispatch withdraws
   * the offer when its call returns.
   */
  void giveBack() {
    if (OFFERED.get() == null) {
      OFFERED.set(this);
    }
  }

  /** Withdraws an offer of this thread that was not taken. */
  static void withdraw() {
    OFFERED.remove();
  }

  /** Whether an offer of this thread is waiting; for tests. */
  static boolean pending() {
    return OFFERED.get() != null;
  }
}
