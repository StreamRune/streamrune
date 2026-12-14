package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.SagaCommandDispatch.ForwardVerdict.COMPENSATE;
import static org.streamrune.runtime.SagaCommandDispatch.ForwardVerdict.QUARANTINE;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.Command;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.IdempotencyKeyConflictException.RecordedName;
import org.streamrune.core.NoDeciderException;
import org.streamrune.core.UnregisteredCommandClassException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.runtime.SagaCommandDispatch.CompensationOutcome;

/**
 * The saga verdicts on the command naming refusals: a command class without a name or a decider,
 * and a key conflict on the command's own stream whose recorded name this release does not know,
 * quarantine a forward step and re-drive a compensation (counted); any other key conflict keeps its
 * verdict, compensate and fail.
 */
class SagaCommandNameVerdictTest {

  record Ship(String id) implements Command {}

  static final StreamId ORDER = StreamId.of(AggregateType.of("order"), AggregateId.of("a"));
  static final StreamId OTHER = StreamId.of(AggregateType.of("order"), AggregateId.of("b"));

  private static IdempotencyKeyConflictException conflict(StreamId presented, RecordedName stamp) {
    var conflict =
        new IdempotencyKeyConflictException(
            new IdempotencyKey("saga:s:1:0"), "ShipOrder", ORDER, "Dispatch", presented);
    return stamp == RecordedName.UNSTAMPED ? conflict : conflict.withRecordedName(stamp);
  }

  @Test
  void aSameStreamConflictWhoseRecordedNameIsUnknownIsQuarantinedAndRetriedOnCompensation() {
    var lostName = conflict(ORDER, RecordedName.UNKNOWN);

    assertThat(SagaCommandDispatch.forwardVerdict(lostName)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.compensationVerdict(lostName))
        .isEqualTo(CompensationOutcome.RETRY);
  }

  @Test
  void theQuarantineOfALostNameOutranksPermanentAndRetryLaterEvidenceInTheChain() {
    var lostName = conflict(ORDER, RecordedName.UNKNOWN);
    var mixed = new IllegalArgumentException("outer", new EventStoreException("x", lostName));
    mixed.addSuppressed(new CircuitBreakerOpenException("open"));
    var retryLaterAbove = new EventStoreException("y", (Throwable) withCause(lostName));

    assertThat(SagaCommandDispatch.forwardVerdict(mixed)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.forwardVerdict(retryLaterAbove)).isEqualTo(QUARANTINE);
  }

  /** A retry-later marker (a lock conflict) whose cause is {@code cause}. */
  private static Throwable withCause(Throwable cause) {
    var lock = new org.streamrune.core.OptimisticLockException("busy");
    lock.initCause(cause);
    return lock;
  }

  @Test
  void anyOtherKeyConflictCompensatesAForwardStepAndFailsACompensation() {
    for (var other :
        List.of(
            conflict(ORDER, RecordedName.KNOWN),
            conflict(ORDER, RecordedName.UNSTAMPED),
            conflict(OTHER, RecordedName.UNKNOWN),
            conflict(OTHER, RecordedName.KNOWN))) {
      assertThat(SagaCommandDispatch.forwardVerdict(other))
          .as(other.getMessage())
          .isEqualTo(COMPENSATE);
      assertThat(SagaCommandDispatch.compensationVerdict(other))
          .as(other.getMessage())
          .isEqualTo(CompensationOutcome.FAILED);
    }
  }

  @Test
  void aCommandClassWithoutANameOrADeciderIsQuarantinedAndRetriedOnCompensation() {
    var unnamed = UnregisteredCommandClassException.forCommand(Ship.class);
    var noDecider = new NoDeciderException(Ship.class, List.of());

    assertThat(SagaCommandDispatch.forwardVerdict(unnamed)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.forwardVerdict(noDecider)).isEqualTo(QUARANTINE);
    assertThat(SagaCommandDispatch.compensationVerdict(unnamed))
        .isEqualTo(CompensationOutcome.RETRY);
    assertThat(SagaCommandDispatch.compensationVerdict(noDecider))
        .isEqualTo(CompensationOutcome.RETRY);
    assertThat(SagaCommandDispatch.namingRefusal(new EventStoreException("wrapped", noDecider)))
        .isSameAs(noDecider);
  }
}
