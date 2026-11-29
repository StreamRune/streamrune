package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/** The builders' shared rules for the sources of a subscription's listener and lease. */
class SubscriptionSourcesTest {

  private static final String PREFIX = "Some.Builder";
  private static final SubscriptionName NAME = SubscriptionName.of("orders");

  private final SagaStepLockFixture process = new SagaStepLockFixture();
  private final SagaRunner<?> runner = process.runner;
  private final EventListener listener = events -> {};
  private final SubscriptionLeadership leadership = new ScriptedSubscriptionLeadership();
  private final SubscriptionLease lease = SubscriptionLease.of(leadership, NAME);

  @AfterEach
  void closeProcess() {
    process.close();
  }

  @Test
  void sagaRunnerWithListenerIsRefusedUnderThePrefix() {
    assertThatThrownBy(
            () ->
                SubscriptionSources.refuseTwoSources(
                    PREFIX, runner, listener, null, SubscriptionLeadership.NOOP))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Some.Builder: sagaRunner(...) and listener(...) are both set — sagaRunner(runner)"
                + " delivers to runner.asEventListener(); name one of them");
  }

  @Test
  void sagaRunnerWithLeaseIsRefusedUnderThePrefix() {
    assertThatThrownBy(
            () ->
                SubscriptionSources.refuseTwoSources(
                    PREFIX, runner, null, lease, SubscriptionLeadership.NOOP))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Some.Builder: sagaRunner(...) and lease(...) are both set — sagaRunner(runner) takes"
                + " runner.lease(); name one of them");
  }

  @Test
  void sagaRunnerWithLeadershipIsRefusedUnderThePrefix() {
    assertThatThrownBy(
            () -> SubscriptionSources.refuseTwoSources(PREFIX, runner, null, null, leadership))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Some.Builder: sagaRunner(...) and leadership(...) are both set — sagaRunner(runner)"
                + " takes runner.lease(); name one of them");
  }

  @Test
  void leaseWithLeadershipIsRefusedUnderThePrefix() {
    assertThatThrownBy(
            () -> SubscriptionSources.refuseTwoSources(PREFIX, null, listener, lease, leadership))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Some.Builder: lease(...) and leadership(...) are both set — leadership(l) is"
                + " lease(SubscriptionLease.of(l, subscriptionName)); name one of them");
  }

  @Test
  void eachSourceAloneIsAccepted() {
    assertThatCode(
            () ->
                SubscriptionSources.refuseTwoSources(
                    PREFIX, runner, null, null, SubscriptionLeadership.NOOP))
        .doesNotThrowAnyException();
    assertThatCode(
            () ->
                SubscriptionSources.refuseTwoSources(
                    PREFIX, null, listener, lease, SubscriptionLeadership.NOOP))
        .doesNotThrowAnyException();
    assertThatCode(
            () -> SubscriptionSources.refuseTwoSources(PREFIX, null, listener, null, leadership))
        .doesNotThrowAnyException();
    assertThatCode(
            () ->
                SubscriptionSources.refuseTwoSources(
                    PREFIX, null, null, null, SubscriptionLeadership.NOOP))
        .doesNotThrowAnyException();
  }

  @Test
  void theSagaRunnersLeaseComesFirst() {
    assertThat(SubscriptionSources.resolvedLease(runner, lease, leadership, NAME))
        .isSameAs(runner.lease());
  }

  @Test
  void theNamedLeaseComesBeforeTheLeadership() {
    assertThat(SubscriptionSources.resolvedLease(null, lease, leadership, NAME)).isSameAs(lease);
  }

  @Test
  void aLeadershipLeasesUnderTheSubscriptionName() {
    SubscriptionLease resolved = SubscriptionSources.resolvedLease(null, null, leadership, NAME);

    assertThat(resolved.isGated()).isTrue();
    assertThat(resolved.name()).isEqualTo(NAME);
  }

  @Test
  void aLeadershipWithoutASubscriptionNameIsUngated() {
    assertThat(SubscriptionSources.resolvedLease(null, null, leadership, null))
        .isSameAs(SubscriptionLease.ungated());
  }

  @Test
  void noSourceIsUngated() {
    assertThat(SubscriptionSources.resolvedLease(null, null, SubscriptionLeadership.NOOP, NAME))
        .isSameAs(SubscriptionLease.ungated());
  }
}
