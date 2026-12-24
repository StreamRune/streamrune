package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.ProjectionBatchSize;
import org.streamrune.core.projection.ProjectionDeliveryMode;

class ProjectionBatchSizeSettingTest {

  @ProjectionConfig(name = "p", deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  private static final class Plain {}

  @ProjectionConfig(
      name = "p",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      batchSize = 200,
      fetchSize = 400)
  private static final class Sized {}

  @ProjectionConfig(
      name = "p",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      batchSize = -2)
  private static final class NegativeBatch {}

  @ProjectionConfig(
      name = "p",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
      fetchSize = 0)
  private static final class ZeroFetch {}

  @ProjectionConfig(name = "a\nb", deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  private static final class ForgedName {}

  @ParameterizedTest
  @CsvSource({
    ",,50,100",
    "10,,10,100",
    "100,,100,100",
    "500,,500,500",
    "2147483647,,2147483647,2147483647",
    ",500,50,500",
    ",50,50,50",
    ",20,20,20",
    "200,200,200,200",
    "' 7 ',' ',7,100"
  })
  void theSizesOfAProjectionThatDeclaresNone(String batch, String fetch, int size, int page) {
    assertThat(resolve(Plain.class, batch, fetch)).isEqualTo(new ProjectionBatchSize(size, page));
  }

  @ParameterizedTest
  @CsvSource({",,200,400", "300,,300,400", ",250,200,250", "10,20,10,20", "'','',200,400"})
  void aPropertyWinsOverTheAnnotation(String batch, String fetch, int size, int page) {
    assertThat(resolve(Sized.class, batch, fetch)).isEqualTo(new ProjectionBatchSize(size, page));
  }

  @Test
  void aBatchAboveThePageNamesTheProjectionAndBothSources() {
    assertThatThrownBy(() -> resolve(Sized.class, "401", null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Projection 'p': the batch size 401 (streamrune.projections.p.batch-size) is above the"
                + " fetch size 400 (@ProjectionConfig.fetchSize). A projection that catches up"
                + " reads at most the fetch size at a time, so no batch could be that large: raise"
                + " the fetch size, or remove it to have it follow the batch size.");
    assertThatThrownBy(() -> resolve(Sized.class, null, "199"))
        .hasMessageContaining("200 (@ProjectionConfig.batchSize)")
        .hasMessageContaining("199 (streamrune.projections.p.fetch-size)");
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-1", "1.5", "ten", "2147483648"})
  void aPropertyThatIsNoPositiveWholeNumberIsRefused(String text) {
    assertThatThrownBy(() -> resolve(Sized.class, text, null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Projection 'p': streamrune.projections.p.batch-size must be a whole number between 1"
                + " and 2147483647; got: '"
                + text
                + "'");
    assertThatThrownBy(() -> resolve(Sized.class, null, text))
        .hasMessageContaining("streamrune.projections.p.fetch-size must be");
  }

  @Test
  void anAnnotationThatIsNoPositiveNumberIsRefusedUnlessAPropertyTakesItsPlace() {
    assertThatThrownBy(() -> resolve(NegativeBatch.class, null, null))
        .hasMessageContaining("@ProjectionConfig.batchSize must be")
        .hasMessageEndingWith("got: '-2'");
    assertThatThrownBy(() -> resolve(ZeroFetch.class, null, null))
        .hasMessageContaining("@ProjectionConfig.fetchSize must be");
    assertThat(resolve(ZeroFetch.class, null, "60")).isEqualTo(new ProjectionBatchSize(50, 60));
  }

  @Test
  void whatTheApplicationWroteCannotForgeALogLine() {
    ProjectionConfig config = ForgedName.class.getAnnotation(ProjectionConfig.class);
    assertThatThrownBy(() -> ProjectionBatchSizeSetting.resolve(config, _ -> "x\nforged"))
        .message()
        .doesNotContain("\n");
  }

  private static ProjectionBatchSize resolve(Class<?> projection, String batch, String fetch) {
    Map<String, String> properties = new HashMap<>();
    properties.put("streamrune.projections.p.batch-size", batch);
    properties.put("streamrune.projections.p.fetch-size", fetch);
    return ProjectionBatchSizeSetting.resolve(
        projection.getAnnotation(ProjectionConfig.class), properties::get);
  }
}
