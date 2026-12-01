package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class StoreArgumentsTest {

  @Test
  void requireArgumentNamesTheMissingArgument() {
    assertThatThrownBy(() -> StoreArguments.requireArgument(null, "commandId"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("commandId is required");
    assertThatCode(() -> StoreArguments.requireArgument("x", "commandId"))
        .doesNotThrowAnyException();
  }

  @Test
  void requirePositiveLimitRefusesZeroAndNegative() {
    assertThatThrownBy(() -> StoreArguments.requirePositiveLimit(0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("limit must be > 0");
    assertThatThrownBy(() -> StoreArguments.requirePositiveLimit(-1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("limit must be > 0");
    assertThatCode(() -> StoreArguments.requirePositiveLimit(1)).doesNotThrowAnyException();
  }
}
