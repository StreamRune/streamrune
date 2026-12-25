package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.SagaStepLockFixture.Advanced;
import org.streamrune.runtime.SagaStepLockFixture.Opened;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InjectedFaultException;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A saga's subscription does not begin at the first event of a store with history unless its
 * builder says so: it delivers nothing, records nothing and stops with a message that names the two
 * positions. Every other saga subscription starts as one without a position does.
 */
class SagaSubscriptionStartTest {

  private static final SubscriptionName NAME = SubscriptionName.of("order-saga");
  private static final ProjectionName KEY = ProjectionName.of("order-saga");

  private final ScriptedSubscriptionLeadership leadership = new ScriptedSubscriptionLeadership();
  private final SagaStepLockFixture process = new SagaStepLockFixture();
  private final SagaStepLockFixture leased =
      new SagaStepLockFixture(leadership, Duration.ofHours(1));
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final List<AutoCloseable> opened = new ArrayList<>();

  @AfterEach
  void closeEverything() throws Exception {
    for (AutoCloseable subscription : opened) {
      subscription.close();
    }
    process.close();
    leased.close();
  }

  @Test
  void withHistory_noCheckpointAndNoPosition_itStops_andDeliversNothing() {
    process.append(new Opened("1"));
    process.append(new Opened("2"));
    var health = new SubscriptionHealthContributor(process.eventStore, offsets);
    var subscription = subscription(process, offsets, b -> b.healthContributor(health));

    subscription.start();

    await().until(() -> subscription.state() == SubscriptionLifecycleState.STOPPED);
    assertThat(subscription.startRefusal())
        .hasMessageContaining("Saga subscription 'order-saga' has no recorded start")
        .hasMessageContaining("the event store holds events up to offset 2")
        .hasMessageContaining("Nothing was delivered")
        .hasMessageContaining(
            "startAt(StartPosition.HEAD) handles only events appended from now on")
        .hasMessageContaining("startAt(StartPosition.BEGINNING) handles every stored event")
        .hasMessageContaining("save its offset with OffsetStore.saveOffset");
    assertThat(health.health())
        .singleElement()
        .satisfies(entry -> assertThat(entry.status()).isEqualTo(SubscriptionHealth.Status.DOWN));
    assertThat(process.eventStore.lastGlobalOffset().value()).isEqualTo(2);
    assertThat(offsets.startOffset(KEY)).isEmpty();
    assertThat(offsets.getLastOffset(KEY)).isEqualTo(GlobalOffset.initial());
  }

  @Test
  void afterARefusal_theCorrectedApplicationStarts_atTheHeadOrAtTheFirstEvent() {
    process.append(new Opened("1"));
    refused(process, offsets, b -> b);

    subscription(process, offsets, b -> b.startAt(StartPosition.HEAD)).pollOnce();
    assertThat(process.storedOrder("1")).isEmpty();

    var second = new InMemoryOffsetStore();
    subscription(process, second, b -> b.startAt(StartPosition.BEGINNING)).pollOnce();
    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void aRestoredStoreWithoutItsCheckpoints_isRefused_andGoesOnFromASavedOffset() {
    var before = subscription(process, offsets, b -> b);
    before.pollOnce();
    long handled = process.append(new Opened("1")).globalOffset().value();
    before.pollOnce();
    process.append(new Opened("2"));
    var restored = new InMemoryOffsetStore();

    refused(process, restored, b -> b);
    restored.saveOffset(KEY, GlobalOffset.of(handled));
    subscription(process, restored, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
    assertThat(process.storedOrder("2")).containsExactly("Reserved");
  }

  @Test
  void onAnEmptyStore_itStarts_andGoesOnAfterARestart_withEventsStoredInBetween() {
    subscription(process, offsets, b -> b).pollOnce();
    process.append(new Opened("1"));

    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void withACheckpoint_itStartsAsBefore_whetherItsRowIsMarkedOrNot() {
    long first = process.append(new Opened("1")).globalOffset().value();
    process.append(new Opened("2"));
    offsets.saveOffset(KEY, GlobalOffset.of(first));

    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).isEmpty();
    assertThat(process.storedOrder("2")).containsExactly("Reserved");
  }

  @Test
  void withARowAt0ThatHasAStart_itStarts() {
    // What the migration leaves of a row at 0, and what a reset leaves of any.
    process.append(new Opened("1"));
    offsets.reset(KEY);

    subscription(process, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void aStoreThatDoesNotAnswer_isNoRefusal_theSubscriptionAsksAgain() {
    var outage = FaultSchedule.none().failOnce("lastGlobalOffset");
    var subscription =
        subscription(
            process, new FaultInjectingEventStore(process.eventStore, outage), offsets, b -> b);

    assertThatThrownBy(subscription::pollOnce).isInstanceOf(InjectedFaultException.class);
    assertThat(subscription.startRefusal()).isNull();
    subscription.pollOnce();
    process.append(new Opened("1"));
    subscription.pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void anAcceptedStartThatCouldNotBeRecorded_isNotRefusedLater() {
    var refusing = FaultSchedule.none().failAt("beginAt", 1);
    var subscription =
        subscription(process, new FaultInjectingOffsetStore(offsets, refusing), b -> b);
    subscription.pollOnce();
    process.append(new Opened("1"));

    subscription.pollOnce();

    assertThat(subscription.startRefusal()).isNull();
    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void anotherInstanceThatRecordsItsStartMeanwhile_isNoRefusal() {
    var store =
        new FaultInjectingEventStore(process.eventStore) {
          @Override
          public GlobalOffset lastGlobalOffset() {
            offsets.beginAt(KEY, GlobalOffset.initial());
            process.append(new Opened("1"));
            return super.lastGlobalOffset();
          }
        };

    subscription(process, store, offsets, b -> b).pollOnce();

    assertThat(process.storedOrder("1")).containsExactly("Reserved");
  }

  @Test
  void onAStoreThatReportsNoHead_theStoredEventsDecide() {
    var store =
        new FaultInjectingEventStore(process.eventStore) {
          @Override
          public GlobalOffset lastGlobalOffset() {
            throw new UnsupportedOperationException("no head");
          }
        };
    subscription(process, store, new InMemoryOffsetStore(), b -> b).pollOnce();
    process.append(new Opened("1"));

    var subscription = subscription(process, store, offsets, b -> b);

    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class)
        .hasMessageContaining("the event store holds events.");
  }

  @Test
  void aStandby_isNotRefused_andTakesOverTheCheckpointOfTheLeader() {
    leased.append(new Opened("1"));
    var subscription = subscription(leased, offsets, b -> b);
    subscription.start();
    await().until(() -> leadership.attempts() > 2);
    assertThat(subscription.isRunning()).isTrue();

    // The leader, of 1.0.0 say, saves its page and leaves.
    offsets.saveOffset(KEY, leased.eventStore.lastGlobalOffset());
    leadership.grant();
    leased.append(new Opened("2"));

    leased.awaitRow("2");
    assertThat(subscription.startRefusal()).isNull();
  }

  @Test
  void aRefusedLeader_givesItsLeaseBack() {
    leadership.grant();
    leased.append(new Opened("1"));
    var subscription = subscription(leased, offsets, b -> b);

    subscription.start();

    await().until(() -> leadership.resignations() > 0);
    assertThat(subscription.state()).isEqualTo(SubscriptionLifecycleState.STOPPED);
  }

  @Test
  void atTheHead_anEventOfASagaThatBeganBefore_isDroppedAndCounted() {
    process.append(new Opened("1"));
    var subscription = subscription(process, offsets, b -> b.startAt(StartPosition.HEAD));
    subscription.pollOnce();

    process.append(new Advanced("1"));
    process.append(new Opened("2"));
    process.append(new Advanced("2"));
    subscription.pollOnce();

    assertThat(process.droppedEventSamples).containsExactly("state");
    assertThat(process.storedOrder("1")).isEmpty();
    assertThat(process.storedOrder("2")).containsExactly("Reserved", "Shipped");
  }

  private void refused(
      SagaStepLockFixture process,
      OffsetStore offsetStore,
      UnaryOperator<PollingEventSubscription.Builder> settings) {
    var subscription = subscription(process, offsetStore, settings);
    assertThatThrownBy(subscription::pollOnce)
        .isInstanceOf(SubscriptionStartRefusedException.class);
  }

  private PollingEventSubscription subscription(
      SagaStepLockFixture process,
      OffsetStore offsetStore,
      UnaryOperator<PollingEventSubscription.Builder> settings) {
    return subscription(process, process.eventStore, offsetStore, settings);
  }

  private PollingEventSubscription subscription(
      SagaStepLockFixture process,
      EventStore eventStore,
      OffsetStore offsetStore,
      UnaryOperator<PollingEventSubscription.Builder> settings) {
    var subscription =
        settings
            .apply(
                PollingEventSubscription.builder()
                    .subscriptionName(NAME)
                    .eventStore(eventStore)
                    .offsetStore(offsetStore)
                    .sagaRunner(process.runner)
                    .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(10))))
            .build();
    opened.add(subscription);
    return subscription;
  }
}
