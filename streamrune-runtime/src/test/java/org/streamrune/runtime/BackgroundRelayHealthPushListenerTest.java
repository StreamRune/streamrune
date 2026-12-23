package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.streamrune.runtime.BackgroundRelayHealthContributor.ComponentHealth;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.runtime.PushListenerAware.PushListenerState;
import org.streamrune.runtime.health.RelayComponentNames;

/** The {@code event-notify-listen} component of {@link BackgroundRelayHealthContributor}. */
class BackgroundRelayHealthPushListenerTest {

  private final BackgroundRelayHealthContributor health = new BackgroundRelayHealthContributor();
  private final AtomicReference<PushListenerState> state =
      new AtomicReference<>(PushListenerState.CONNECTING);
  private final PushListenerAware listener = state::get;

  private ComponentHealth component() {
    assertThat(health.components()).hasSize(1);
    ComponentHealth component = health.components().getFirst();
    assertThat(component.name()).isEqualTo(RelayComponentNames.EVENT_NOTIFY_LISTEN);
    return component;
  }

  @Test
  void readsUpWhileItListensOrConnectsWithinItsGrace() {
    health.registerPushListener(listener);
    for (PushListenerState upState :
        new PushListenerState[] {PushListenerState.CONNECTING, PushListenerState.LISTENING}) {
      state.set(upState);
      ComponentHealth component = component();
      assertThat(component.status()).isEqualTo(Status.UP);
      assertThat(component.started()).isTrue();
      assertThat(component.alive()).isTrue();
      assertThat(component.consecutiveFailures()).isZero();
      assertThat(component.details())
          .isEqualTo(
              Map.of(
                  BackgroundRelayHealthContributor.PUSH_LISTENER_STATE,
                  upState.name().toLowerCase(java.util.Locale.ROOT)));
    }
    assertThat(health.overallStatus()).isEqualTo(Status.UP);
  }

  @Test
  void readsDegradedNeverDownWhileReconnectingPastItsGraceOrStopped() {
    health.registerPushListener(listener);
    state.set(PushListenerState.RECONNECTING);
    assertThat(component().status()).isEqualTo(Status.DEGRADED);
    assertThat(component().details()).containsEntry("state", "reconnecting");
    state.set(PushListenerState.STOPPED);
    assertThat(component().status()).isEqualTo(Status.DEGRADED);
    assertThat(component().alive()).isFalse();
    assertThat(health.overallStatus()).isEqualTo(Status.DEGRADED);
  }

  @Test
  void aDisabledListenerReadsUpAndNotStarted() {
    health.registerPushListener(PushListenerAware.DISABLED);
    ComponentHealth component = component();
    assertThat(component.status()).isEqualTo(Status.UP);
    assertThat(component.started()).isFalse();
    assertThat(component.details()).containsEntry("state", "disabled");
  }

  @Test
  void aListenerIsReportedOnceAndNullIsIgnored() {
    health.registerPushListener(null);
    assertThat(health.components()).isEmpty();
    health.registerPushListener(listener);
    health.registerPushListener(listener);
    assertThat(health.components()).hasSize(1);
  }
}
