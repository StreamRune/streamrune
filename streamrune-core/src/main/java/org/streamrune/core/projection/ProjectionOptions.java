package org.streamrune.core.projection;

import java.util.Objects;
import java.util.Optional;
import org.streamrune.core.subscription.StartPosition;

/**
 * The settings of one projection that have a default: a registration that needs none of them leaves
 * them out. Immutable; each method that takes a value returns a copy with that value.
 *
 * <pre>{@code
 * runner.register(
 *     ORDER_MAILS,
 *     orderMails,
 *     ProjectionErrorStrategy.HALT,
 *     ProjectionDeliveryMode.EXTERNAL_EFFECT,
 *     readModels.checkpointTarget(),
 *     ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD));
 * }</pre>
 */
public final class ProjectionOptions {

  /** States nothing: the runner's sizes, and no start position. */
  public static final ProjectionOptions DEFAULT = new ProjectionOptions(null, null);

  private final ProjectionBatching batching;
  private final StartPosition startAt;

  private ProjectionOptions(ProjectionBatching batching, StartPosition startAt) {
    this.batching = batching;
    this.startAt = startAt;
  }

  /**
   * The sizes this projection is read and processed with, instead of its runner's.
   *
   * @param sizes the sizes; not {@code null}
   * @return a copy of these options with the sizes
   */
  public ProjectionOptions batching(ProjectionBatching sizes) {
    return new ProjectionOptions(Objects.requireNonNull(sizes, "sizes is required"), startAt);
  }

  /**
   * Where the projection begins when it has never run: at the first event of the global stream, or
   * at its head, so that only events appended from then on reach it. The start is recorded once, in
   * the checkpoint of the projection; one that has begun goes on from its checkpoint, whatever is
   * stated here.
   *
   * <p>A projection that states nothing begins at the first event. Except an {@link
   * ProjectionDeliveryMode#EXTERNAL_EFFECT} one: when it has never begun and the oldest stored
   * event was recorded more than an hour before its runner was built or started, that runner
   * refuses it, because it would repeat its effects for all of history.
   *
   * <p>A read model that begins at the head does not contain the events before it. Its runner logs
   * one {@code WARN} that says so.
   *
   * @param position the position; not {@code null}
   * @return a copy of these options with the position
   */
  public ProjectionOptions startAt(StartPosition position) {
    return new ProjectionOptions(
        batching, Objects.requireNonNull(position, "position is required"));
  }

  /**
   * The projection's own sizes; empty for its runner's.
   *
   * @return the projection's own batch sizes, or empty for its runner's
   */
  public Optional<ProjectionBatching> batching() {
    return Optional.ofNullable(batching);
  }

  /**
   * The stated start position; empty when none is stated.
   *
   * @return the stated start position, or empty if none is stated
   */
  public Optional<StartPosition> startAt() {
    return Optional.ofNullable(startAt);
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof ProjectionOptions that
        && Objects.equals(batching, that.batching)
        && startAt == that.startAt;
  }

  @Override
  public int hashCode() {
    return Objects.hash(batching, startAt);
  }

  @Override
  public String toString() {
    return "ProjectionOptions[batching=" + batching + ", startAt=" + startAt + "]";
  }
}
