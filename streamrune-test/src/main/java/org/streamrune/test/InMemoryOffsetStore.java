package org.streamrune.test;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * Thread-safe in-memory {@link OffsetStore} for unit tests. Returns {@link GlobalOffset#initial()}
 * for any projection that has not yet had an offset stored.
 *
 * <p>This is the offset store for a runner on {@link
 * org.streamrune.core.projection.AtomicBatchProcessor#nonAtomicAtLeastOnce()}. For a {@code
 * TRANSACTIONAL_LOCAL} runner pass the {@link InMemoryProjectionRepository} itself as the offset
 * store: its checkpoint is the one its processor advances.
 *
 * <p>Mirrors the production monotonic guard: {@link #saveOffset} rejects a backward/sideways move
 * as a silent no-op, so tests exercise the same semantics as the PostgreSQL/JDBC stores. A genuine
 * rewind must go through {@link #reset}, which bypasses the guard. {@link #beginAt} records where a
 * name begins, once, as those stores do.
 */
public final class InMemoryOffsetStore implements OffsetStore {

  /** A name's checkpoint; {@code start} is {@code null} while no start is recorded. */
  private record Position(GlobalOffset last, GlobalOffset start) {}

  private final ConcurrentHashMap<String, Position> positions = new ConcurrentHashMap<>();

  /** Creates an empty store: every projection starts at {@link GlobalOffset#initial()}. */
  public InMemoryOffsetStore() {
    // Nothing to initialise: an absent name reads as the initial offset.
  }

  @Override
  public GlobalOffset getLastOffset(ProjectionName projectionName) {
    Position position = positions.get(projectionName.value());
    return position == null ? GlobalOffset.initial() : position.last();
  }

  @Override
  public void saveOffset(ProjectionName projectionName, GlobalOffset offset) {
    // Monotonic guard parity with PostgresOffsetStore: only a strictly-forward move is stored.
    positions.merge(
        projectionName.value(),
        new Position(offset, null),
        (existing, candidate) ->
            candidate.last().value() > existing.last().value()
                ? new Position(candidate.last(), existing.start())
                : existing);
  }

  @Override
  public void reset(ProjectionName projectionName) {
    // Unguarded rewind — bypasses the monotonic guard so a reset actually rewinds to 0. The replay
    // begins at the first event, so 0 is the recorded start too.
    positions.put(
        projectionName.value(), new Position(GlobalOffset.initial(), GlobalOffset.initial()));
  }

  @Override
  public boolean beginAt(ProjectionName projectionName, GlobalOffset start) {
    Objects.requireNonNull(start, "start is required");
    Position begun = new Position(start, start);
    // compute is atomic per name, and the instance tells whose start stands.
    return positions.compute(
            projectionName.value(),
            (name, existing) ->
                existing == null || (existing.start() == null && existing.last().value() == 0)
                    ? begun
                    : existing)
        == begun;
  }

  @Override
  public Optional<GlobalOffset> startOffset(ProjectionName projectionName) {
    return Optional.ofNullable(positions.get(projectionName.value())).map(Position::start);
  }

  @Override
  public void discard(ProjectionName projectionName) {
    positions.remove(projectionName.value());
  }
}
