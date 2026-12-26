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
     * No start is recorded yet: the time is up, or the waiting thread was interrupted, and its
     * interrupt status is then set. The consumer may still begin.
     */
    TIMED_OUT,

    /** The consumer has stopped, and no start is recorded. {@code startRefusal()} may say why. */
    ENDED
  }

  private static final AwaitedStart RUNS_WITHOUT_RECORD =
      new AwaitedStart(Status.RUNS_WITHOUT_RECORD, Optional.empty());
  private static final AwaitedStart TIMED_OUT =
      new AwaitedStart(Status.TIMED_OUT, Optional.empty());
  private static final AwaitedStart ENDED = new AwaitedStart(Status.ENDED, Optional.empty());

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

  static AwaitedStart timedOut() {
    return TIMED_OUT;
  }

  static AwaitedStart ended() {
    return ENDED;
  }

  /** One look at a consumer that is not started: the start its store holds, or none yet. */
  static AwaitedStart recorded(Optional<GlobalOffset> start) {
    return start.map(AwaitedStart::begun).orElse(TIMED_OUT);
  }

  /**
   * This answer, when the consumer handles every event appended from now on.
   *
   * @return this answer, {@link Status#BEGUN} or {@link Status#RUNS_WITHOUT_RECORD}
   * @throws IllegalStateException for {@link Status#TIMED_OUT} and {@link Status#ENDED}
   */
  public AwaitedStart orElseThrow() {
    return switch (status) {
      case BEGUN, RUNS_WITHOUT_RECORD -> this;
      case TIMED_OUT -> throw new IllegalStateException("No start is recorded yet");
      case ENDED -> throw new IllegalStateException("The consumer has stopped without a start");
    };
  }
}
