package org.streamrune.core.backend;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class AppendModeTest {

  @ParameterizedTest
  @ValueSource(strings = {"single-flight", "SINGLE-FLIGHT", "Single-Flight"})
  void singleFlight_isParsedInAnyCase(String value) {
    assertThat(AppendMode.parse(value)).isEqualTo(AppendMode.SINGLE_FLIGHT);
  }

  @ParameterizedTest
  @ValueSource(strings = {"group-commit", "GROUP-COMMIT", "Group-Commit"})
  void groupCommit_isParsedInAnyCase(String value) {
    assertThat(AppendMode.parse(value)).isEqualTo(AppendMode.GROUP_COMMIT);
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"batch", "group_commit", "GROUP_COMMIT", " group-commit"})
  void anythingElse_isRefusedNamingBothValues(String value) {
    assertThatThrownBy(() -> AppendMode.parse(value))
        .isExactlyInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "The append mode must be single-flight or group-commit; got: "
                + (value == null ? "null" : "'" + value + "'"));
  }
}
