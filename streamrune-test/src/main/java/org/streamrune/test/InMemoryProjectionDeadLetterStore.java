package org.streamrune.test;

import static org.streamrune.runtime.jdbc.StoreArguments.requireArgument;
import static org.streamrune.runtime.jdbc.StoreArguments.requirePositiveLimit;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * In-memory {@link ProjectionDeadLetterStore} for unit tests.
 *
 * <p>Thread-safe: reads run against a {@link CopyOnWriteArrayList} snapshot, and every mutator
 * ({@link #save}, {@link #discard}) is synchronized on the store so its index-based update cannot
 * interleave with another. Not suitable for production use.
 *
 * <p>Use {@link #all()} in assertions to inspect all stored entries directly.
 */
public final class InMemoryProjectionDeadLetterStore implements ProjectionDeadLetterStore {

  /** Creates an empty store. */
  public InMemoryProjectionDeadLetterStore() {}

  private final CopyOnWriteArrayList<ProjectionDeadLetterEntry> entries =
      new CopyOnWriteArrayList<>();

  @Override
  public synchronized void save(ProjectionDeadLetterEntry entry) {
    requireArgument(entry, "entry");
    for (int i = 0; i < entries.size(); i++) {
      ProjectionDeadLetterEntry stored = entries.get(i);
      if (stored.projectionName().equals(entry.projectionName())
          && stored.fromOffset().equals(entry.fromOffset())) {
        // The same batch failed again: refresh it, keeping attempts monotonic like the upsert of
        // the PostgreSQL store, and the longer of the two ranges.
        ProjectionDeadLetterEntry longer =
            stored.toOffset().value() > entry.toOffset().value() ? stored : entry;
        entries.set(
            i,
            new ProjectionDeadLetterEntry(
                entry.projectionName(),
                entry.fromOffset(),
                longer.toOffset(),
                longer.batchSize(),
                entry.errorType(),
                entry.errorMessage(),
                Math.max(Math.min(stored.attempts(), Integer.MAX_VALUE - 1) + 1, entry.attempts()),
                entry.failedAt()));
        return;
      }
    }
    entries.add(entry);
  }

  private static final Comparator<ProjectionDeadLetterEntry> OLDEST_FIRST =
      Comparator.comparing(ProjectionDeadLetterEntry::failedAt)
          .thenComparingLong(e -> e.fromOffset().value());

  @Override
  public List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit) {
    requireArgument(projectionName, "projectionName");
    requirePositiveLimit(limit);
    return entries.stream()
        .filter(e -> e.projectionName().equals(projectionName))
        .sorted(OLDEST_FIRST)
        .limit(limit)
        .toList();
  }

  @Override
  public List<ProjectionDeadLetterEntry> readAll(int limit) {
    requirePositiveLimit(limit);
    return entries.stream().sorted(OLDEST_FIRST).limit(limit).toList();
  }

  @Override
  public synchronized void discard(ProjectionName projectionName, GlobalOffset fromOffset) {
    requireArgument(projectionName, "projectionName");
    requireArgument(fromOffset, "fromOffset");
    entries.removeIf(
        e -> e.projectionName().equals(projectionName) && e.fromOffset().equals(fromOffset));
  }

  @Override
  public synchronized boolean discard(ProjectionDeadLetterEntry replayed) {
    requireArgument(replayed, "replayed");
    return entries.removeIf(
        e ->
            e.projectionName().equals(replayed.projectionName())
                && e.fromOffset().equals(replayed.fromOffset())
                && e.toOffset().value() <= replayed.toOffset().value());
  }

  /** {@inheritDoc} Total entries across all projections. */
  @Override
  public long countPending() {
    return entries.size();
  }

  /**
   * Returns all entries regardless of projection. Use in test assertions.
   *
   * @return all entries, in the order they were saved
   */
  public List<ProjectionDeadLetterEntry> all() {
    return List.copyOf(entries);
  }
}
