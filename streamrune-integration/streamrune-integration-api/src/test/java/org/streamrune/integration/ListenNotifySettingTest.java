package org.streamrune.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ListenNotifySettingTest {

  @Test
  void unsetIsOn_andTrueAndFalseAreRead() {
    assertTrue(ListenNotifySetting.enabled(null));
    assertTrue(ListenNotifySetting.enabled("true"));
    assertFalse(ListenNotifySetting.enabled("false"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"off", "on", "yes", "0", "TRUE", " true ", "maybe", ""})
  void anyOtherSpellingIsRefused_namingThePropertyAndTheValue(String value) {
    var refused =
        assertThrows(IllegalArgumentException.class, () -> ListenNotifySetting.enabled(value));
    assertEquals(
        ListenNotifySetting.PROPERTY + "=" + value + ": a switch is true or false, in lower case",
        refused.getMessage());
  }

  @Test
  void appliesToPostgresOnly() {
    assertTrue(ListenNotifySetting.appliesTo("postgres"));
    assertFalse(ListenNotifySetting.appliesTo("sqlite"));
    assertFalse(ListenNotifySetting.appliesTo(null));
  }
}
