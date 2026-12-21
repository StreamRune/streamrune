package org.streamrune.integration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ListenNotifySettingTest {

  @Test
  void unsetOrBlankIsOn() {
    assertTrue(ListenNotifySetting.enabled(null));
    assertTrue(ListenNotifySetting.enabled("  "));
  }

  @Test
  void readsTheRelaxedBooleanSpellings() {
    assertTrue(ListenNotifySetting.enabled(" TRUE "));
    assertFalse(ListenNotifySetting.enabled("false"));
    assertFalse(ListenNotifySetting.enabled("off"));
  }

  @Test
  void anUnknownSpellingNamesThePropertyAndTheValue() {
    var refused =
        assertThrows(IllegalArgumentException.class, () -> ListenNotifySetting.enabled("maybe"));
    assertTrue(refused.getMessage().contains(ListenNotifySetting.PROPERTY));
    assertTrue(refused.getMessage().contains("'maybe'"));
  }

  @Test
  void appliesToPostgresOnly() {
    assertTrue(ListenNotifySetting.appliesTo("postgres"));
    assertFalse(ListenNotifySetting.appliesTo("sqlite"));
    assertFalse(ListenNotifySetting.appliesTo(null));
  }
}
