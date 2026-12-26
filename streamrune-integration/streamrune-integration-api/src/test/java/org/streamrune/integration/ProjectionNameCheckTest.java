package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ProjectionNameCheckTest {

  @ParameterizedTest
  @ValueSource(
      strings = {
        "streamrune.projections.orders.batch-size",
        "streamrune.projections.orders.v2.start-at",
        "streamrune.projections.orders.batchSize",
        "streamrune.projections.orders.fetch_size",
        "streamrune.projections.ORDERS.START-AT",
        "StreamRune.Projections.orders.startAt",
        "streamrune.projections[orders.v2].batch-size",
        "streamrune.projections.\"orders.v2\".batch-size",
        "STREAMRUNE_PROJECTIONS_ORDERS_BATCHSIZE"
      })
  void aCheckedKeyIsFoundInEverySpelling(String key) {
    assertThat(ProjectionNameCheck.resembles(key)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "streamrune.projections.orders.enabled",
        "streamrune.projections.auto-discovery.enabled",
        "streamrune.outbox.batch-size",
        "orders.streamrune.projections.batch-size"
      })
  void anyOtherKeyIsNot(String key) {
    assertThat(ProjectionNameCheck.resembles(key)).isFalse();
  }

  @Test
  void everyKeyReadForNoProjectionIsRefusedWithTheKnownNames() {
    List<String> keys =
        List.of(
            "streamrune.projections.total.batch-size",
            "streamrune.projections.orders.start-at",
            "streamrune.projections.order.start-at");
    assertThatThrownBy(
            () ->
                ProjectionNameCheck.require(keys, List.of("totals", "orders"), key -> key::equals))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "streamrune.projections.order.start-at, streamrune.projections.total.batch-size name"
                + " no @ProjectionConfig projection of this application; the projections are"
                + " orders, totals. Write the name as the projection declares it, and set a key of"
                + " a projection that exists only under a profile or a condition in the"
                + " configuration of that profile.");
  }

  @Test
  void anApplicationWithoutProjectionsIsToldSo() {
    assertThat(ProjectionNameCheck.unknown(List.of("streamrune.projections.a.start-at"), List.of()))
        .startsWith(
            "streamrune.projections.a.start-at names no @ProjectionConfig projection of this"
                + " application; the projections are none.");
  }

  @Test
  void theLookUpSaysWhichSpellingsAreRead() {
    assertThatCode(
            () ->
                ProjectionNameCheck.require(
                    List.of("streamrune.projections.ORDERS.start-at"),
                    List.of("orders"),
                    key -> key::equalsIgnoreCase))
        .doesNotThrowAnyException();
  }
}
