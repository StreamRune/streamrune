package org.streamrune.core.projection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The working set of a batch: what it answers, and what it hands to {@code writeRows}. */
class ReadModelRowsTest {

  /** "a" is loaded with a row, "missing" is loaded without one. */
  private final ReadModelRows<String> rows = loaded(Map.of("a", "loaded"), "a", "missing");

  private static ReadModelRows<String> loaded(Map<String, String> found, String... ids) {
    var rows = new ReadModelRows<>(String.class);
    rows.loaded(List.of(ids), found);
    return rows;
  }

  @Test
  void getAnswersFromTheLoadedRows() {
    assertThat(rows.get("a")).contains("loaded");
    assertThat(rows.get("missing")).isEmpty();
  }

  @Test
  void loadedRowsAloneAreNeitherChangedNorRemoved() {
    assertThat(rows.changed()).isEmpty();
    assertThat(rows.removed()).isEmpty();
  }

  @Test
  void getOfAnIdThatWasNotLoadedThrowsAndNamesTheId() {
    assertThatIllegalStateException()
        .isThrownBy(() -> rows.get("other"))
        .withMessage("Row 'other' was not loaded: pass its id to loadRows or loadMore before get");
  }

  @Test
  void theIdInTheMessageCannotForgeALogLine() {
    assertThatIllegalStateException()
        .isThrownBy(() -> rows.get("x\nERROR forged"))
        .withMessageNotContaining("\n");
  }

  @Test
  void getSeesTheLastPut() {
    rows.put("a", "first");
    rows.put("a", "second");

    assertThat(rows.get("a")).contains("second");
    assertThat(rows.changed()).isEqualTo(Map.of("a", "second"));
    assertThat(rows.removed()).isEmpty();
  }

  @Test
  void putAndRemoveNeedNoLoad() {
    rows.put("new", "value");
    rows.remove("gone");

    assertThat(rows.get("new")).contains("value");
    assertThat(rows.get("gone")).isEmpty();
    assertThat(rows.changed()).isEqualTo(Map.of("new", "value"));
    assertThat(rows.removed()).containsExactly("gone");
  }

  @Test
  void removeThenPutEndsInChangedOnly() {
    rows.remove("a");
    rows.put("a", "again");

    assertThat(rows.get("a")).contains("again");
    assertThat(rows.changed()).isEqualTo(Map.of("a", "again"));
    assertThat(rows.removed()).isEmpty();
  }

  @Test
  void putThenRemoveEndsInRemovedOnly() {
    rows.put("a", "changed");
    rows.remove("a");

    assertThat(rows.get("a")).isEmpty();
    assertThat(rows.changed()).isEmpty();
    assertThat(rows.removed()).containsExactly("a");
  }

  @Test
  void aPutOfAnEqualValueIsAChange() {
    rows.put("a", "loaded");

    assertThat(rows.changed()).isEqualTo(Map.of("a", "loaded"));
  }

  @Test
  void aMutableReadModelChangedInPlaceIsSavedOnlyAfterPut() {
    var mutable = new ReadModelRows<List<String>>(null);
    mutable.loaded(List.of("a"), Map.of("a", new ArrayList<>()));

    mutable.get("a").orElseThrow().add("line");

    assertThat(mutable.get("a")).contains(List.of("line"));
    assertThat(mutable.changed()).isEmpty();

    mutable.put("a", mutable.get("a").orElseThrow());

    assertThat(mutable.changed()).isEqualTo(Map.of("a", List.of("line")));
  }

  @Test
  void aNullValueIsRefusedAndLeavesTheRow() {
    assertThatNullPointerException()
        .isThrownBy(() -> rows.put("a", null))
        .withMessage("readModel is required; use remove to delete a row");

    assertThat(rows.get("a")).contains("loaded");
    assertThat(rows.changed()).isEmpty();
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", " "})
  void aNullOrBlankIdIsRefused(String id) {
    assertThatIllegalArgumentException().isThrownBy(() -> rows.get(id));
    assertThatIllegalArgumentException().isThrownBy(() -> rows.put(id, "value"));
    assertThatIllegalArgumentException().isThrownBy(() -> rows.remove(id));
    assertThat(rows.changed()).isEmpty();
    assertThat(rows.removed()).isEmpty();
  }

  @Test
  void changedAndRemovedAreUnmodifiableCopies() {
    rows.put("a", "changed");
    rows.remove("b");
    var changed = rows.changed();
    var removed = rows.removed();

    rows.put("c", "later");
    rows.remove("d");

    assertThat(changed).containsOnlyKeys("a");
    assertThat(removed).containsExactly("b");
    assertThatThrownBy(() -> changed.put("x", "y"))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> removed.add("x")).isInstanceOf(UnsupportedOperationException.class);
  }
}
