package org.streamrune.runtime;

import java.util.Objects;
import java.util.Optional;
import org.streamrune.core.types.GlobalOffset;

/**
 * What {@code awaitBegun} of a subscription or a projection runner found out about a start.
 *
 * <p>A caller that waits before it accepts commands goes on when the consumer runs, and fails
 * otherwise:
 *
 * <pre>{@code
 * subscription.start();
 * subscription.awaitBegun(Duration.ofSeconds(30)).orElseThrow();
 * }</pre>
 *
 * @param status the answer
 * @param offset the global offset the consumer began after: present for {@link Status#BEGUN} only
 */
public record AwaitedStart(Status status, Optional<GlobalOffset> offset) {

  /** The four answers. */
  public enum Status {
    /**
     * The start is recorded, by this instance or another one. Every event appended after this
     * answer is handled.
     */
    BEGUN,

    /**
     * The consumer runs, and no start is recorded or will be: its checkpoint comes from a {@code
     * saveOffset} before its first start, or its store records no starts. It goes on from its
     * checkpoint, so every event appended after this answer is handled.
     */
    RUNS_WITHOUT_RECORD,

    /**
     * No start is recorded yet, and the consumer may still begin. The answer in these cases:
     *
     * <ul>
     *   <li>The time is up. A timeout of zero looks once.
     *   <li>The waiting thread was interrupted. Its interrupt status is set.
     *   <li>The {@link MultiProjectionRunner} or {@link ScheduledProjectionRunner} is not started,
     *       or was stopped. It answers at once, whatever the timeout.
     *   <li>The consumer is a standby over a store that records no starts, and its checkpoint is at
     *       0. The instance that leads answers {@link #RUNS_WITHOUT_RECORD}.
     * </ul>
     */
    NOT_YET,

    /** The consumer has stopped, and no start is recorded. {@code startRefusal()} may say why. */
    ENDED
  }

  private static final AwaitedStart RUNS_WITHOUT_RECORD =
      new AwaitedStart(Status.RUNS_WITHOUT_RECORD, Optional.empty());
  private static final AwaitedStart NOT_YET = new AwaitedStart(Status.NOT_YET, Optional.empty());
  private static final AwaitedStart ENDED = new AwaitedStart(Status.ENDED, Optional.empty());

  /** Checks that an offset is given for {@link Status#BEGUN}, and for no other status. */
  public AwaitedStart {
    Objects.requireNonNull(status, "status is required");
    Objects.requireNonNull(offset, "offset is required");
    if (offset.isPresent() != (status == Status.BEGUN)) {
      throw new IllegalArgumentException("offset is present for BEGUN, and for no other status");
    }
  }

  /** The answer {@link Status#BEGUN}. */
  static AwaitedStart begun(GlobalOffset offset) {
    return new AwaitedStart(Status.BEGUN, Optional.of(offset));
  }

  static AwaitedStart runsWithoutRecord() {
    return RUNS_WITHOUT_RECORD;
  }

  static AwaitedStart notYet() {
    return NOT_YET;
  }

  static AwaitedStart ended() {
    return ENDED;
  }

  /** One look at a consumer that is not started: the start its store holds, or none yet. */
  static AwaitedStart recorded(Optional<GlobalOffset> start) {
    return start.map(AwaitedStart::begun).orElse(NOT_YET);
  }

  /**
   * This answer, when the consumer handles every event appended from now on.
   *
   * @return this answer, {@link Status#BEGUN} or {@link Status#RUNS_WITHOUT_RECORD}
   * @throws IllegalStateException for {@link Status#NOT_YET} and {@link Status#ENDED}
   */
  public AwaitedStart orElseThrow() {
    return switch (status) {
      case BEGUN, RUNS_WITHOUT_RECORD -> this;
      case NOT_YET -> throw new IllegalStateException("No start is recorded yet");
      case ENDED -> throw new IllegalStateException("The consumer has stopped without a start");
    };
  }
}
