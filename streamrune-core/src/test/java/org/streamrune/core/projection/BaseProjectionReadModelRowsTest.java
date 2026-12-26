package org.streamrune.core.projection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.types.ProjectionName;

/** {@code loadRows}, {@code loadMore} and {@code writeRows}: which calls reach which repository. */
class BaseProjectionReadModelRowsTest {

  private final CallRecordingRepository batch = new CallRecordingRepository();
  private final CallRecordingRepository captured = new CallRecordingRepository();

  @Test
  void aBatchIsOneReadOneSaveAndOneDeleteOnTheBatchsRepository() {
    batch.store.put("orders:a", "A");
    batch.store.put("orders:b", "B");

    process(
        projection -> {
          var rows = projection.loadRows(List.of("b", "a", "c", "b"), String.class);
          rows.put("a", rows.get("a").orElseThrow() + "1");
          rows.put("c", rows.get("c").orElse("new"));
          rows.remove("b");
          projection.writeRows(rows);
        });

    assertThat(batch.calls)
        .containsExactly("findAllById[b, a, c]", "saveAll{a=A1, c=new}", "deleteAllById[b]");
    assertThat(captured.calls).isEmpty();
  }

  @Test
  void outsideABatchTheCapturedRepositoryIsUsed() {
    captured.store.put("orders:a", "A");
    var projection = new RowsProjection(captured, p -> {});

    var rows = projection.loadRows(List.of("a"), String.class);
    projection.loadMore(rows, List.of("b"));
    rows.put("b", "B");
    projection.writeRows(rows);

    assertThat(captured.calls)
        .containsExactly("findAllById[a]", "findAllById[b]", "saveAll{b=B}", "deleteAllById[]");
  }

  @Test
  void loadMoreReadsOnlyIdsItDoesNotKnow() {
    batch.store.put("orders:loaded", "L");
    batch.store.put("orders:changed", "C");
    batch.store.put("orders:removed", "R");
    batch.store.put("orders:blind", "stored");
    batch.store.put("orders:new", "N");

    process(
        projection -> {
          var rows =
              projection.loadRows(List.of("loaded", "changed", "removed", "missing"), String.class);
          rows.put("changed", "C1");
          rows.remove("removed");
          rows.put("blind", "put without load");
          batch.store.put("orders:missing", "written behind the batch");

          projection.loadMore(
              rows, List.of("loaded", "changed", "new", "removed", "missing", "blind", "new"));

          assertThat(rows.get("loaded")).contains("L");
          assertThat(rows.get("changed")).contains("C1");
          assertThat(rows.get("removed")).isEmpty();
          assertThat(rows.get("missing")).isEmpty();
          assertThat(rows.get("blind")).contains("put without load");
          assertThat(rows.get("new")).contains("N");
          assertThat(rows.changed()).containsOnlyKeys("changed", "blind");
          assertThat(rows.removed()).containsExactly("removed");
        });

    assertThat(batch.calls)
        .containsExactly("findAllById[loaded, changed, removed, missing]", "findAllById[new]");
  }

  @Test
  void loadMoreOfKnownIdsReadsNothing() {
    process(
        projection -> {
          var rows = projection.loadRows(List.of("a"), String.class);
          projection.loadMore(rows, List.of("a"));
        });

    assertThat(batch.calls).containsExactly("findAllById[a]");
  }

  @Test
  void aSecondWriteRowsIsRefused() {
    process(
        projection -> {
          var rows = projection.loadRows(List.of(), String.class);
          rows.put("a", "A");
          rows.remove("b");
          projection.writeRows(rows);
          assertThatIllegalStateException()
              .isThrownBy(() -> projection.writeRows(rows))
              .withMessageContaining("loadRows");
        });

    assertThat(batch.calls).containsExactly("findAllById[]", "saveAll{a=A}", "deleteAllById[b]");
  }

  @Test
  void aWriteRowsThatFailedCanBeRepeated() {
    batch.failNextDelete = true;
    process(
        projection -> {
          var rows = projection.loadRows(List.of(), String.class);
          rows.put("a", "A");
          rows.remove("b");
          assertThatThrownBy(() -> projection.writeRows(rows))
              .isInstanceOf(UncheckedIOException.class);
          projection.writeRows(rows);
        });

    assertThat(batch.calls)
        .containsExactly(
            "findAllById[]",
            "saveAll{a=A}",
            "deleteAllById[b]",
            "saveAll{a=A}",
            "deleteAllById[b]");
  }

  @Test
  void theRowsDoNotGoThroughTheOverridableHelpers() {
    var projection =
        new RowsProjection(
            captured,
            p -> {
              var rows = p.loadRows(List.of("a"), String.class);
              p.loadMore(rows, List.of("b"));
              rows.put("a", "A");
              p.writeRows(rows);
            }) {
          @Override
          protected <T> Map<String, T> findAllById(Collection<String> ids, Class<T> type) {
            throw new AssertionError("findAllById");
          }

          @Override
          protected <T> void saveAll(Map<String, T> readModels) {
            throw new AssertionError("saveAll");
          }

          @Override
          protected void deleteAllById(Collection<String> ids) {
            throw new AssertionError("deleteAllById");
          }
        };

    projection.process(List.of(), batch);

    assertThat(batch.calls).hasSize(4);
  }

  @Test
  void illegalArgumentsAreRefusedBeforeTheRepositoryIsCalled() {
    process(
        projection -> {
          var rows = new ReadModelRows<>(String.class);
          var nullId = Arrays.asList("a", null);
          assertThatNullPointerException()
              .isThrownBy(() -> projection.loadRows(null, String.class));
          assertThatNullPointerException()
              .isThrownBy(() -> projection.loadRows(List.of("a"), null));
          assertThatIllegalArgumentException()
              .isThrownBy(() -> projection.loadRows(nullId, String.class));
          assertThatNullPointerException()
              .isThrownBy(() -> projection.loadMore(null, List.of("a")))
              .withMessage("rows is required");
          assertThatNullPointerException().isThrownBy(() -> projection.loadMore(rows, null));
          assertThatIllegalArgumentException()
              .isThrownBy(() -> projection.loadMore(rows, List.of(" ")));
          assertThatNullPointerException()
              .isThrownBy(() -> projection.writeRows(null))
              .withMessage("rows is required");
        });

    assertThat(batch.calls).isEmpty();
  }

  private void process(Consumer<RowsProjection> body) {
    new RowsProjection(captured, body).process(List.of(), batch);
  }

  private static class RowsProjection extends BaseProjection {

    private final Consumer<RowsProjection> body;

    RowsProjection(ProjectionRepository repository, Consumer<RowsProjection> body) {
      super(repository, "orders");
      this.body = body;
    }

    @Override
    public void process(List<EventEnvelope> events) {
      body.accept(this);
    }
  }

  private static final class CallRecordingRepository
      extends BaseProjectionTest.RecordingRepository {

    final List<String> calls = new ArrayList<>();
    boolean failNextDelete;

    @Override
    public <T> Map<String, T> findAllById(
        ProjectionName projectionName, Collection<String> ids, Class<T> type) {
      calls.add("findAllById" + ids);
      return super.findAllById(projectionName, ids, type);
    }

    @Override
    public <T> void saveAll(ProjectionName projectionName, Map<String, T> readModels) {
      calls.add("saveAll" + readModels);
      super.saveAll(projectionName, readModels);
    }

    @Override
    public void deleteAllById(ProjectionName projectionName, Collection<String> ids) {
      calls.add("deleteAllById" + ids);
      if (failNextDelete) {
        failNextDelete = false;
        throw new UncheckedIOException(new IOException("connection lost"));
      }
      super.deleteAllById(projectionName, ids);
    }
  }
}
