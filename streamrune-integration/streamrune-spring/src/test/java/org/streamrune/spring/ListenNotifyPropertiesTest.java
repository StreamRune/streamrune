package org.streamrune.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.streamrune.integration.ListenNotifySetting;

/** How Spring reads {@code streamrune.subscription.listen-notify.min-interval}. */
class ListenNotifyPropertiesTest {

  private static MockEnvironment with(String value) {
    return new MockEnvironment().withProperty(ListenNotifySetting.MIN_INTERVAL_PROPERTY, value);
  }

  @Test
  void readsADurationWithItsUnit() {
    assertEquals(
        Optional.of(Duration.ofSeconds(1)), ListenNotifyProperties.minInterval(with("1s")));
    assertEquals(Optional.of(Duration.ZERO), ListenNotifyProperties.minInterval(with("0s")));
    assertEquals(
        Optional.of(Duration.ofMillis(100)), ListenNotifyProperties.minInterval(with("PT0.1S")));
  }

  @Test
  void anUnsetOrBlankValueLeavesTheDefault() {
    assertEquals(Optional.empty(), ListenNotifyProperties.minInterval(new MockEnvironment()));
    assertEquals(Optional.empty(), ListenNotifyProperties.minInterval(with("")));
  }

  @Test
  void refusesABareNumberAndAnUnreadableValueNamingTheProperty() {
    for (String value : List.of("0", "1", "250", "abc")) {
      var refused =
          assertThrows(
              IllegalStateException.class, () -> ListenNotifyProperties.minInterval(with(value)));
      assertTrue(
          refused.getMessage().startsWith(ListenNotifySetting.MIN_INTERVAL_PROPERTY + "=" + value),
          refused::getMessage);
      assertTrue(refused.getMessage().contains("a duration needs its unit"), refused::getMessage);
    }
  }
}
