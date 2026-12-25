package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.subscription.StartPosition;

/** Where a discovered projection starts, and the statements that refuse the start. */
class ProjectionStartSettingTest {

  private static final String KEY = "streamrune.projections.p.start-at";
  private static final ProjectionOptions SIZED =
      ProjectionOptions.DEFAULT.batching(new ProjectionBatching(2, 4));

  @ProjectionConfig(name = "p", deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT)
  private static final class Unstated {}

  @ProjectionConfig(
      name = "p",
      deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT,
      startAt = ProjectionConfig.Start.HEAD)
  private static final class AtTheHead {}

  @ProjectionConfig(
      name = "p",
      deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT,
      startAt = ProjectionConfig.Start.BEGINNING)
  private static final class AtTheBeginning {}

  @ProjectionConfig(name = "a\nb", deliveryMode = ProjectionDeliveryMode.EXTERNAL_EFFECT)
  private static final class ForgedName {}

  @Test
  void theAnnotationAlone() {
    assertThat(resolve(Unstated.class, null)).isEqualTo(SIZED);
    assertThat(resolve(AtTheHead.class, null)).isEqualTo(SIZED.startAt(StartPosition.HEAD));
    assertThat(resolve(AtTheBeginning.class, " "))
        .isEqualTo(SIZED.startAt(StartPosition.BEGINNING));
  }

  @ParameterizedTest
  @CsvSource({"head,HEAD", "' Head ',HEAD", "beginning,BEGINNING", "BEGINNING,BEGINNING"})
  void aPropertyWinsOverTheAnnotation(String text, StartPosition position) {
    for (Class<?> projection : new Class<?>[] {Unstated.class, AtTheHead.class}) {
      assertThat(resolve(projection, text)).isEqualTo(SIZED.startAt(position));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"now", "0", "not_stated"})
  void anUnreadablePropertyIsRefused(String text) {
    assertThatThrownBy(() -> resolve(AtTheHead.class, text))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Projection 'p': " + KEY + " must be 'beginning' or 'head'; got: '" + text + "'");
  }

  @Test
  void aStartOfAnInlineProjectionIsRefusedNamingWhereItIsStated() {
    assertThatThrownBy(() -> requireNoneInline(AtTheHead.class, null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Projection 'p': @ProjectionConfig.startAt states a start");
    assertThatThrownBy(() -> requireNoneInline(AtTheHead.class, "anything"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Projection 'p': " + KEY + " states a start");
    assertThatCode(() -> requireNoneInline(Unstated.class, " ")).doesNotThrowAnyException();
  }

  @Test
  void whatTheApplicationWroteCannotForgeALogLine() {
    ProjectionConfig config = ForgedName.class.getAnnotation(ProjectionConfig.class);
    assertThatThrownBy(() -> ProjectionStartSetting.applyTo(SIZED, config, _ -> "x\nforged"))
        .message()
        .doesNotContain("\n");
    assertThatThrownBy(() -> ProjectionStartSetting.requireNoneInline(config, _ -> "x"))
        .message()
        .doesNotContain("\n");
  }

  private static ProjectionOptions resolve(Class<?> projection, String text) {
    return ProjectionStartSetting.applyTo(
        SIZED, projection.getAnnotation(ProjectionConfig.class), key -> property(key, text));
  }

  private static void requireNoneInline(Class<?> projection, String text) {
    ProjectionStartSetting.requireNoneInline(
        projection.getAnnotation(ProjectionConfig.class), key -> property(key, text));
  }

  private static String property(String key, String text) {
    return text == null ? null : Map.of(KEY, text).get(key);
  }
}
