package org.streamrune.core;

import java.util.function.Predicate;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.core.saga.SagaForwardFencedException;

/**
 * The single answer to "what does this command failure say about the system?" — split along two
 * independent axes that its two consumers ask about:
 *
 * <ul>
 *   <li>the <b>dead letter queue</b> asks "could a replay ever succeed, and is recording the entry
 *       safe?" — a permanent rejection must not be dead-lettered, because a replay can only
 *       re-reject it, forever;
 *   <li>the <b>circuit breaker</b> asks "is the shared infrastructure unhealthy?" — a failure that
 *       says nothing about infrastructure health must not count toward the threshold, because
 *       opening the circuit would reject healthy traffic for every unrelated aggregate on the bus.
 * </ul>
 *
 * <p><b>The classification matrix.</b> Treating the two questions as one is right for two of the
 * three failure families and wrong for the third:
 *
 * <table border="1">
 *   <caption>failure family &rarr; consumer verdicts</caption>
 *   <tr><th>family</th><th>DLQ-eligible</th><th>breaker-eligible</th><th>caller sees</th></tr>
 *   <tr><td>permanent rejection ({@link #isPermanentRejection}: {@link DomainException},
 *       top-level {@link IllegalArgumentException} (an {@link IdempotencyKeyConflictException}
 *       among them), top-level {@link UnregisteredCommandClassException}, top-level {@link
 *       ReservedCorrelationIdException}, top-level {@link SagaForwardFencedException}, {@link
 *       SubjectForgottenException} anywhere)
 *       </td><td>no</td><td>no</td><td>the typed rejection</td></tr>
 *   <tr><td>deterministic per-aggregate stored-data failure ({@link #isDeterministicPerAggregate}:
 *       {@link EventDeserializationException} / {@link UnknownEventTypeException} / {@link
 *       UnregisteredEventClassException} anywhere)</td>
 *       <td><b>YES</b></td><td><b>NO</b></td><td>a typed {@link EventStoreException}</td></tr>
 *   <tr><td>reader behind the stored schema ({@link #isReaderBehindStoredSchema}: {@link
 *       EventSchemaAheadException} anywhere)</td>
 *       <td><b>YES</b></td><td><b>NO</b></td><td>the typed {@link EventSchemaAheadException}</td></tr>
 *   <tr><td>infrastructure (everything else)</td><td>yes</td><td>yes</td><td>the failure</td></tr>
 * </table>
 *
 * <p>Where a failure is dead-lettered, the caller of {@code VirtualThreadCommandBus.execute} gets
 * it as the cause of a {@code CommandDeadLetteredException} once the entry is stored: the command's
 * outcome is then pending, not final.
 *
 * <p>Why the reader-behind row splits the same way, for a different reason: a replica on the
 * previous release reads an event the next release wrote at a higher {@code schema_version} and
 * refuses it. The store answered, so the refusal carries no infrastructure-health evidence, and
 * during a rolling deployment it fails every command of that replica that loads such an aggregate —
 * counting it would open the bus-global circuit and reject the replica's healthy traffic for the
 * whole rollout (breaker: NO). Unlike the deterministic row it heals by itself: the same command
 * succeeds on an upgraded replica, so the dead-letter entry replays fine once the rollout is done
 * (DLQ: YES).
 *
 * <p>Why the middle row diverges: a corrupt stored payload or a missing event-type registration is
 * a final fact about ONE aggregate's stored data — the store, pool and network answered perfectly,
 * so it carries <em>zero</em> infrastructure-health evidence, and one wedged aggregate hammered by
 * a client retry loop or a DLQ replayer must never open the bus-global circuit (breaker: NO). But
 * it is also not a business rejection: nothing about the COMMAND is wrong, and excluding it from
 * the DLQ as well would make the defect vanish from every operational surface — precisely the
 * silent-exclusion failure the dedicated exception type exists to prevent. So it IS dead-lettered
 * (DLQ: YES); the entry's {@code errorType} column records the typed exception's class name, which
 * is how replay tooling can tell that replaying this entry re-fails until a code/data/registration
 * fix ships. The caller still gets a loud, typed failure either way.
 *
 * <p>The predicates are not inline lambdas of the two consumers, because two copies drift: a DLQ
 * predicate that excludes a crypto-shredded ({@link SubjectForgottenException}) subject beside a
 * breaker predicate that does not reads as a mirror and is not. That asymmetry would be reachable:
 * a batch replay or client retry loop over commands for GDPR-erased subjects would produce
 * consecutive failures that the DLQ correctly refuses to record and such a breaker would count,
 * opening the global circuit against infrastructure that was never unhealthy. Both consumers derive
 * from this one class — {@link #DLQ_ELIGIBLE} and {@link #BREAKER_ELIGIBLE} share {@link
 * #isPermanentRejection}, and their only difference is the deliberate, documented middle row above
 * — so a clause cannot be added to one and forgotten in the other.
 *
 * <p>What counts as a permanent rejection:
 *
 * <ul>
 *   <li>{@link DomainException} (including {@code AuthorizationException} and {@code
 *       ValidationException}) — the domain gave a correct, final answer;
 *   <li>top-level {@link IllegalArgumentException} (including {@code NoDeciderException} and the
 *       idempotency-key-collision guard) — the caller's input is wrong and will stay wrong.
 *       Top-level only: an IAE buried under an {@link EventDeserializationException} was thrown by
 *       Jackson against STORED data, not by validation against the caller's input;
 *   <li>top-level {@link IdempotencyKeyConflictException}, named on its own although it is an
 *       {@link IllegalArgumentException}: a key recorded for another command or stream is refused
 *       again on every retry and replay, whatever {@link
 *       IdempotencyKeyConflictException#recordedName()} the command bus stamped on it. A saga reads
 *       the stamp to tell a missing pin or alias apart from a reused key; this classification does
 *       not;
 *   <li>top-level {@link UnregisteredCommandClassException} — the command class has no name in the
 *       {@link CommandTypeRegistry}, so it is refused at dispatch before anything is written, as a
 *       missing decider is. It is not dead-lettered, because an entry has no name to be stored
 *       under, and it says nothing about the health of the infrastructure;
 *   <li>top-level {@link ReservedCorrelationIdException} — the dispatch ran under a reserved
 *       correlation id that is not its saga origin's, a wiring error of the code that bound the
 *       context. A retry or a replay under the same bindings is refused again;
 *   <li>top-level {@link SagaForwardFencedException} — the event store refused a saga's forward
 *       command because the saga left its forward phase: its row carries a compensation episode
 *       stamp, is terminal, or is gone. Each is final for that row (a stamp is never cleared, a
 *       terminal saga never resumes), so a retry or a replay is refused again, and the refusal says
 *       nothing about the health of the infrastructure;
 *   <li>{@link SubjectForgottenException} anywhere in the cause chain — the subject's key was
 *       crypto-shredded by a GDPR erasure and the engine refuses to re-encrypt. No retry can ever
 *       succeed, and dead-lettering it would persist the subject's identifier in {@code
 *       dead_letter_queue.error_message}, so the erasure flow would re-materialize the data it
 *       erased.
 * </ul>
 */
public final class CommandFailureClassification {

  /** Maximum cause-chain depth walked, so a self-referential chain terminates. */
  private static final int MAX_CAUSE_DEPTH = 50;

  /** {@link #isPermanentRejection} as a predicate. */
  public static final Predicate<Throwable> PERMANENT_REJECTION =
      CommandFailureClassification::isPermanentRejection;

  /**
   * The DLQ's question, answered: everything except a permanent rejection is worth recording for
   * replay/inspection — including a {@link #isDeterministicPerAggregate deterministic per-aggregate
   * stored-data failure}, whose DLQ entry (marked by its {@code errorType}) is the durable operator
   * signal that one aggregate's stored data needs a fix. The default for {@code
   * VirtualThreadCommandBus.DEFAULT_DLQ_ELIGIBLE}.
   */
  public static final Predicate<Throwable> DLQ_ELIGIBLE = PERMANENT_REJECTION.negate();

  /**
   * The breaker's question, answered: a failure counts toward the threshold only when it carries
   * actual infrastructure-health evidence — so neither a permanent rejection, nor a {@link
   * #isDeterministicPerAggregate deterministic per-aggregate stored-data failure} (a final fact
   * about one aggregate's stored bytes, produced by a perfectly healthy store), nor a {@link
   * #isReaderBehindStoredSchema reader behind the stored schema} (this replica's code is older than
   * the stored event) counts. The default for {@code
   * CircuitBreakerCommandInterceptor.INFRASTRUCTURE_FAILURES}. See the class javadoc's matrix for
   * why this deliberately differs from {@link #DLQ_ELIGIBLE}.
   */
  public static final Predicate<Throwable> BREAKER_ELIGIBLE =
      DLQ_ELIGIBLE.and(t -> !isDeterministicPerAggregate(t) && !isReaderBehindStoredSchema(t));

  private CommandFailureClassification() {}

  /**
   * True when {@code error} is a permanent rejection — a correct, final "no" that no retry, replay
   * or cooldown can turn into a success. See the class javadoc for the exact set.
   *
   * @param error the failure to classify
   * @return {@code true} if the failure is a permanent rejection
   */
  public static boolean isPermanentRejection(Throwable error) {
    return error instanceof DomainException
        || error instanceof IdempotencyKeyConflictException
        || error instanceof IllegalArgumentException
        || error instanceof UnregisteredCommandClassException
        || error instanceof ReservedCorrelationIdException
        || error instanceof SagaForwardFencedException
        || hasSubjectForgottenCause(error);
  }

  /**
   * True when {@code error}'s cause chain (bounded) carries the typed deterministic stored-data
   * family: {@link EventDeserializationException} (a stored payload that deterministically cannot
   * be bound — corrupt bytes, a malformed or throwing upcaster) or {@link
   * UnknownEventTypeException} (a stored or appended type name with no registered class — strictly
   * per-event-type rather than per-aggregate, but equally a fact about stored data and a registry,
   * not about infrastructure), or {@link UnregisteredEventClassException} (an event or state class
   * the registry has no name to store it under: the command is valid, nothing was written, and a
   * replay succeeds once a deployment registers the class). Such a failure re-fails identically on
   * every retry <em>of that aggregate</em> while saying nothing about the health of anything shared
   * — see the class javadoc's matrix for how the two consumers split on it.
   *
   * @param error the failure to classify
   * @return {@code true} if the cause chain holds a deterministic per-aggregate failure
   */
  public static boolean isDeterministicPerAggregate(Throwable error) {
    Throwable c = error;
    for (int depth = 0; c != null && depth < MAX_CAUSE_DEPTH; depth++, c = c.getCause()) {
      if (c instanceof EventDeserializationException
          || c instanceof UnknownEventTypeException
          || c instanceof UnregisteredEventClassException) {
        return true;
      }
    }
    return false;
  }

  /**
   * True when {@code error}'s cause chain (bounded) carries an {@link EventSchemaAheadException}:
   * the store answered, but a stored event of the aggregate is at a {@code schema_version} above
   * the one this reader's upcaster chain reaches — the replica runs an older release than the one
   * that wrote the event (a rolling deployment of a schema bump), or is missing an upcaster. The
   * command succeeds on a reader that is not behind, so it is dead-lettered for replay; it carries
   * no infrastructure-health evidence, so it does not count toward the circuit breaker. For the
   * same reason the dead-letter retry runner counts no attempt for a replay that fails with it, the
   * saga runner treats a forward command that fails with it as retry-later, and the compensation
   * retry sweeper does not count a compensation re-drive that fails with it toward its give-up.
   *
   * @param error the failure to classify
   * @return {@code true} if the cause chain holds an {@link EventSchemaAheadException}
   */
  public static boolean isReaderBehindStoredSchema(Throwable error) {
    Throwable c = error;
    for (int depth = 0; c != null && depth < MAX_CAUSE_DEPTH; depth++, c = c.getCause()) {
      if (c instanceof EventSchemaAheadException) {
        return true;
      }
    }
    return false;
  }

  /**
   * True when {@code t} or any exception in its cause chain is a {@link SubjectForgottenException}.
   * The rejection surfaces WRAPPED on the append path (Jackson {@code JsonMappingException} →
   * {@code EventStoreException}) rather than as a top-level {@code SubjectForgottenException}, so
   * the chain is walked. Bounded to guard against a self-referential/cyclic cause chain.
   *
   * @param t the exception to inspect
   * @return {@code true} if {@code t} or its cause chain holds a {@link SubjectForgottenException}
   */
  public static boolean hasSubjectForgottenCause(Throwable t) {
    Throwable c = t;
    for (int depth = 0; c != null && depth < MAX_CAUSE_DEPTH; depth++, c = c.getCause()) {
      if (c instanceof SubjectForgottenException) {
        return true;
      }
    }
    return false;
  }
}
