package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ProjectionNameCheckTest {

  @Test
  void theNameIsWhatStandsBeforeAKnownSuffix() {
    List<String> suffixes = ProjectionNameCheck.CHECKED_SUFFIXES;
    assertThat(ProjectionNameCheck.nameOf("orders.batch-size", suffixes)).isEqualTo("orders");
    assertThat(ProjectionNameCheck.nameOf("orders.v2.start-at", suffixes)).isEqualTo("orders.v2");
    assertThat(ProjectionNameCheck.nameOf("orders.enabled", suffixes)).isNull();
    assertThat(ProjectionNameCheck.nameOf(".batch-size", suffixes)).isNull();
  }

  @Test
  void everyKeyOfAnUnknownNameIsRefusedWithTheKnownNames() {
    Map<String, String> named =
        Map.of(
            "streamrune.projections.order.start-at", "order",
            "streamrune.projections.orders.start-at", "orders",
            "streamrune.projections.total.batch-size", "total");
    assertThatThrownBy(
            () -> ProjectionNameCheck.require(named, List.of("totals", "orders"), String::equals))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "streamrune.projections.order.start-at, streamrune.projections.total.batch-size name"
                + " no @ProjectionConfig projection; the projections are orders, totals.");
  }

  @Test
  void anApplicationWithoutProjectionsIsToldSo() {
    assertThat(ProjectionNameCheck.unknown(List.of("streamrune.projections.a.start-at"), List.of()))
        .isEqualTo(
            "streamrune.projections.a.start-at names no @ProjectionConfig projection; the"
                + " projections are none");
  }

  @Test
  void theCallerSaysWhichSpellingsAreOneName() {
    assertThatCode(
            () ->
                ProjectionNameCheck.require(
                    Map.of("k", "ORDERS"), List.of("orders"), String::equalsIgnoreCase))
        .doesNotThrowAnyException();
  }
}
