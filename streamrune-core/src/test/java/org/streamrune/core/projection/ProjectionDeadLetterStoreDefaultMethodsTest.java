package org.streamrune.core.projection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * {@link ProjectionDeadLetterStore#countPending()} is a defaulted SPI method that throws {@link
 * UnsupportedOperationException} for a store that does not override it — matching the fail-loudly
 * default-method policy the framework applies across its SPIs (e.g. {@code
 * DeadLetterQueue.countPending()}), so the projection runners disable the depth gauge gracefully
 * instead of a silent false 0.
 */
class ProjectionDeadLetterStoreDefaultMethodsTest {

  /** A minimal store that implements ONLY the abstract methods, inheriting every default. */
  static class AbstractOnlyStore implements ProjectionDeadLetterStore {
    @Override
    public void save(ProjectionDeadLetterEntry entry) {}

    @Override
    public List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit) {
      return List.of();
    }

    @Override
    public List<ProjectionDeadLetterEntry> readAll(int limit) {
      return List.of();
    }

    @Override
    public void discard(ProjectionName projectionName, GlobalOffset fromOffset) {}
  }

  @Test
  void countPendingDefaultThrowsUnsupportedOperation() {
    var store = new AbstractOnlyStore();
    assertThatThrownBy(store::countPending)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("countPending()")
        .hasMessageContaining("streamrune.projections.dead_letter_backlog");
  }

  @Test
  void messageNamesTheImplementingClass() {
    assertThatThrownBy(new AbstractOnlyStore()::countPending)
        .hasMessageContaining(AbstractOnlyStore.class.getName());
  }

  @Test
  void overridingStoreDoesNotThrow() {
    ProjectionDeadLetterStore counting =
        new AbstractOnlyStore() {
          @Override
          public long countPending() {
            return 7L;
          }
        };
    assertThat(counting.countPending()).isEqualTo(7L);
  }

  @Test
  void discardOfAReplayedEntry_thatIsGone_removesNothing() {
    ProjectionDeadLetterStore store =
        new AbstractOnlyStore() {
          @Override
          public void discard(ProjectionName projectionName, GlobalOffset fromOffset) {
            throw new AssertionError("nothing to remove");
          }
        };

    assertThat(store.discard(range(3, 5))).isFalse();
    assertThatThrownBy(() -> store.discard((ProjectionDeadLetterEntry) null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * {@code read} promises at most the limit, and not that the same answer twice is all there is.
   */
  @Test
  void discardOfAReplayedEntry_looksOnAfterTheSameShortAnswerTwice() {
    List<ProjectionDeadLetterEntry> backlog =
        LongStream.rangeClosed(1, 150).mapToObj(offset -> range(offset, offset)).toList();
    List<GlobalOffset> discarded = new ArrayList<>();
    ProjectionDeadLetterStore store =
        new AbstractOnlyStore() {
          @Override
          public List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit) {
            return backlog.subList(0, limit < 2_000 ? 100 : 150);
          }

          @Override
          public void discard(ProjectionName projectionName, GlobalOffset fromOffset) {
            discarded.add(fromOffset);
          }
        };

    assertThat(store.discard(range(101, 101))).isTrue();
    assertThat(discarded).containsExactly(GlobalOffset.of(101));
  }

  /** {@code read} promises at most the limit, and not that a shorter answer is all there is. */
  @Test
  void discardOfAReplayedEntry_looksOnAfterAShortAnswer() {
    List<ProjectionDeadLetterEntry> backlog =
        LongStream.rangeClosed(1, 150).mapToObj(offset -> range(offset, offset)).toList();
    ProjectionDeadLetterStore store =
        new AbstractOnlyStore() {
          @Override
          public List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit) {
            return backlog.subList(0, Math.min(limit - 1, backlog.size()));
          }
        };

    assertThat(store.discard(range(100, 100))).isTrue();
    assertThat(store.discard(range(151, 151))).isFalse();
  }

  /** A replay takes the oldest entries, which a store returns first. Kept ones lie before it. */
  @Test
  void discardOfAReplayedEntry_readsNoFurtherThanTheEntry() {
    List<ProjectionDeadLetterEntry> backlog =
        LongStream.rangeClosed(1, 2500).mapToObj(offset -> range(offset, offset)).toList();
    var limits = new ArrayList<Integer>();
    ProjectionDeadLetterStore store =
        new AbstractOnlyStore() {
          @Override
          public List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit) {
            limits.add(limit);
            return backlog.subList(0, Math.min(limit, backlog.size()));
          }
        };

    assertThat(store.discard(range(40, 40))).isTrue();
    assertThat(limits).containsExactly(100);
    limits.clear();
    assertThat(store.discard(range(2400, 2400))).isTrue();
    assertThat(limits).containsExactly(100, 1000, 10000);
  }

  @Test
  void discardOfAReplayedEntry_keepsOneThatReadsLongerByNow() {
    var removed = new ArrayList<GlobalOffset>();
    ProjectionDeadLetterStore store =
        new AbstractOnlyStore() {
          @Override
          public List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit) {
            return List.of(range(1, 9), range(3, 6));
          }

          @Override
          public void discard(ProjectionName projectionName, GlobalOffset fromOffset) {
            removed.add(fromOffset);
          }
        };

    assertThat(store.discard(range(3, 5))).isFalse();
    assertThat(removed).isEmpty();
    assertThat(store.discard(range(3, 6))).isTrue();
    assertThat(removed).containsExactly(GlobalOffset.of(3));
  }

  private static ProjectionDeadLetterEntry range(long from, long to) {
    return new ProjectionDeadLetterEntry(
        ProjectionName.of("orders"),
        GlobalOffset.of(from),
        GlobalOffset.of(to),
        (int) (to - from + 1),
        "java.lang.IllegalStateException",
        "boom",
        1,
        Instant.EPOCH);
  }
}
