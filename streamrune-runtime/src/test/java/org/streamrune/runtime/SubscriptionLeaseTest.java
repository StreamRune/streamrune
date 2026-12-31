package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;

class SubscriptionLeaseTest {

  private static final String NAME = "saga:orders";

  private final RecordingLeadership leadership = new RecordingLeadership();

  @Test
  void anUngatedLeaseLeadsEverywhereAndCallsNothing() {
    for (SubscriptionLease lease :
        new SubscriptionLease[] {
          SubscriptionLease.ungated(),
          SubscriptionLease.of(SubscriptionLeadership.NOOP, SubscriptionName.of("x"))
        }) {
      assertThat(lease.isGated()).isFalse();
      assertThat(lease.isLeadingHere()).isTrue();
      assertThat(lease.role()).isEqualTo(LeaseRole.UNGATED);
      assertThatThrownBy(lease::anchor)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("ungated");
    }
    assertThat(SubscriptionLease.of(SubscriptionLeadership.NOOP, SubscriptionName.of("x")).name())
        .isEqualTo(SubscriptionName.of("x"));
  }

  @Test
  void aLeaseNeedsALeadershipAndAName() {
    assertThatThrownBy(() -> SubscriptionLease.of(null, SubscriptionName.of(NAME)))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("leadership is required");
    assertThatThrownBy(() -> SubscriptionLease.of(leadership, null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("name is required");
    assertThatThrownBy(() -> SubscriptionLease.of(leadership, SubscriptionName.of(NAME), null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("nanoTime is required");
  }

  @Test
  void aGatedLeaseWithoutAnAnchorDoesNotLeadHere() {
    leadership.grant(NAME);
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));

    assertThat(lease.isGated()).isTrue();
    assertThat(lease.isLeadingHere()).isFalse();
    assertThat(lease.role()).isEqualTo(LeaseRole.STANDBY);
    assertThat(lease.everAnchored()).isFalse();
    assertThat(leadership.tryAcquires(NAME)).isZero();
  }

  @Test
  void anAnchorThatLeads_makesTheLeaseLeadHere() {
    leadership.grant(NAME);
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));

    SubscriptionLease.Anchor anchor = lease.anchor();

    assertThat(lease.everAnchored()).isTrue();
    assertThat(lease.role()).isEqualTo(LeaseRole.STANDBY);
    assertThat(anchor.lead(Duration.ofHours(1))).isTrue();
    assertThat(lease.isLeadingHere()).isTrue();
    assertThat(lease.role()).isEqualTo(LeaseRole.LEADING);
    assertThat(anchor.stillLeads()).isTrue();
  }

  @Test
  void oneAnchorAtATime() {
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor first = lease.anchor();

    assertThatThrownBy(lease::anchor)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("already has a delivering subscription in this process");

    first.close();
    SubscriptionLease.Anchor third = lease.anchor();
    assertThat(third.isClosed()).isFalse();
    // Closing the first anchor again leaves the slot of the third one alone.
    first.close();
    assertThatThrownBy(lease::anchor).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void followersNeverAcquireOrResign() {
    leadership.grant(NAME);
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor anchor = lease.anchor();
    anchor.lead(Duration.ofHours(1));

    for (int i = 0; i < 100; i++) {
      assertThat(lease.isLeadingHere()).isTrue();
      assertThat(lease.role()).isEqualTo(LeaseRole.LEADING);
    }

    assertThat(leadership.tryAcquires(NAME)).isEqualTo(1);
    assertThat(leadership.resigns(NAME)).isZero();
  }

  @Test
  void leadTakesAnIntervalLongerThanALongOfNanoseconds() {
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor anchor = lease.anchor();

    assertThat(anchor.lead(Duration.ofSeconds(Long.MAX_VALUE))).isFalse();
    assertThat(anchor.lead(Duration.ofSeconds(Long.MAX_VALUE))).isFalse();

    assertThat(leadership.tryAcquires(NAME)).isEqualTo(1);
  }

  @Test
  void leadAsksTheLeadershipOncePerInterval() {
    AtomicLong now = new AtomicLong(1_000_000_000L);
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME), now::get);
    SubscriptionLease.Anchor anchor = lease.anchor();

    assertThat(anchor.lead(Duration.ofSeconds(5))).isFalse();
    assertThat(anchor.lead(Duration.ofSeconds(5))).isFalse();
    assertThat(leadership.tryAcquires(NAME)).isEqualTo(1);

    now.addAndGet(Duration.ofSeconds(5).toNanos() - 1);
    assertThat(anchor.lead(Duration.ofSeconds(5))).isFalse();
    assertThat(leadership.tryAcquires(NAME)).isEqualTo(1);

    now.addAndGet(1);
    leadership.grant(NAME);
    assertThat(anchor.lead(Duration.ofSeconds(5))).isTrue();
    assertThat(leadership.tryAcquires(NAME)).isEqualTo(2);
  }

  @Test
  void leadIsALocalReadWhileTheLeaseIsHeld() {
    leadership.grant(NAME);
    SubscriptionLease.Anchor anchor =
        SubscriptionLease.of(leadership, SubscriptionName.of(NAME)).anchor();

    for (int i = 0; i < 10; i++) {
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
    }

    assertThat(leadership.tryAcquires(NAME)).isEqualTo(1);
    assertThat(leadership.currents(NAME)).isGreaterThanOrEqualTo(10);
    assertThatThrownBy(() -> anchor.lead(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("minAttemptInterval is required");
  }

  @Test
  void closeResignsOnce_andIsIdempotent() {
    leadership.grant(NAME);
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor anchor = lease.anchor();
    assertThat(anchor.lead(Duration.ZERO)).isTrue();

    anchor.close();
    anchor.close();

    assertThat(leadership.resigns(NAME)).isEqualTo(1);
    assertThat(anchor.isClosed()).isTrue();
    assertThat(anchor.lead(Duration.ZERO)).isFalse();
    assertThat(anchor.stillLeads()).isFalse();
    assertThat(leadership.tryAcquires(NAME)).isEqualTo(1);
    assertThat(lease.isLeadingHere()).isFalse();
    assertThat(lease.everAnchored()).isTrue();
  }

  @Test
  void closeDuringAnAcquire_givesTheGrantBack() throws Exception {
    leadership.grant(NAME);
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor anchor = lease.anchor();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    leadership.blockInsideTryAcquire(entered, release);

    CompletableFuture<Boolean> led =
        CompletableFuture.supplyAsync(() -> anchor.lead(Duration.ZERO), Thread::startVirtualThread);
    assertThat(entered.await(20, TimeUnit.SECONDS)).isTrue();
    anchor.close();
    release.countDown();

    assertThat(led.get(20, TimeUnit.SECONDS)).isFalse();
    assertThat(leadership.resigns(NAME)).isEqualTo(2);
    assertThat(leadership.current(SubscriptionName.of(NAME))).isEmpty();
  }

  @Test
  void aGrantThatArrivesAfterANewerAnchorOpened_isLeftToTheNewerAnchor() throws Exception {
    leadership.grant(NAME);
    SubscriptionLease lease = SubscriptionLease.of(leadership, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor first = lease.anchor();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    leadership.blockInsideTryAcquire(entered, release);

    CompletableFuture<Boolean> led =
        CompletableFuture.supplyAsync(() -> first.lead(Duration.ZERO), Thread::startVirtualThread);
    assertThat(entered.await(20, TimeUnit.SECONDS)).isTrue();
    first.close();
    SubscriptionLease.Anchor second = lease.anchor();
    assertThat(second.lead(Duration.ZERO)).isTrue();
    release.countDown();

    assertThat(led.get(20, TimeUnit.SECONDS)).isFalse();
    assertThat(leadership.resigns(NAME)).isEqualTo(1);
    assertThat(second.stillLeads()).isTrue();
    assertThat(lease.isLeadingHere()).isTrue();
  }

  /** A close is through with the lease once its resign has returned, and the next one waits. */
  @Test
  void aNewAnchorStandsByWhileTheOneBeforeItGivesTheLeaseBack() throws Exception {
    var resign = new BlockedResign(1, null);
    SubscriptionLease lease = SubscriptionLease.of(resign, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor first = lease.anchor();
    assertThat(first.lead(Duration.ZERO)).isTrue();
    CompletableFuture<Void> closed =
        CompletableFuture.runAsync(first::close, Thread::startVirtualThread);
    assertThat(resign.entered.await(20, TimeUnit.SECONDS)).isTrue();

    SubscriptionLease.Anchor second = lease.anchor();
    assertStandsBy(lease, second);
    assertThat(resign.tryAcquires(NAME)).as("no attempt beside the resign").isEqualTo(1);

    resign.release.countDown();
    closed.get(20, TimeUnit.SECONDS);
    assertThat(second.lead(Duration.ofHours(1))).as("standing by was no attempt").isTrue();
    assertThat(second.stillLeads()).isTrue();
    assertThat(lease.isLeadingHere()).isTrue();
    assertThat(resign.resigns(NAME)).isEqualTo(1);
  }

  /** The grant that arrives after the close is given back by a second resign. */
  @Test
  void aNewAnchorStandsByWhileALateGrantIsGivenBack() throws Exception {
    var resign = new BlockedResign(2, null);
    SubscriptionLease lease = SubscriptionLease.of(resign, SubscriptionName.of(NAME));
    SubscriptionLease.Anchor first = lease.anchor();
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    resign.blockInsideTryAcquire(entered, release);
    CompletableFuture<Boolean> led =
        CompletableFuture.supplyAsync(() -> first.lead(Duration.ZERO), Thread::startVirtualThread);
    assertThat(entered.await(20, TimeUnit.SECONDS)).isTrue();
    first.close();
    release.countDown();
    assertThat(resign.entered.await(20, TimeUnit.SECONDS)).isTrue();

    SubscriptionLease.Anchor second = lease.anchor();
    assertStandsBy(lease, second);

    resign.release.countDown();
    assertThat(led.get(20, TimeUnit.SECONDS)).isFalse();
    assertThat(second.lead(Duration.ZERO)).isTrue();
    assertThat(second.stillLeads()).isTrue();
  }

  @Test
  void aResignThatThrowsDoesNotKeepTheNextAnchorFromLeading() {
    var failure = new AssertionError("the resign");
    var resign = new BlockedResign(1, failure);
    resign.release.countDown();
    SubscriptionLease lease = SubscriptionLease.of(resign, SubscriptionName.of(NAME));

    assertThatThrownBy(lease.anchor()::close).isSameAs(failure);

    assertThat(lease.anchor().lead(Duration.ZERO)).isTrue();
  }

  private static void assertStandsBy(SubscriptionLease lease, SubscriptionLease.Anchor anchor) {
    assertThat(anchor.lead(Duration.ZERO)).isFalse();
    assertThat(anchor.stillLeads()).isFalse();
    assertThat(lease.isLeadingHere()).isFalse();
    assertThat(lease.role()).isEqualTo(LeaseRole.STANDBY);
  }

  /** Grants the lease, and holds one resign before it does anything. */
  private static final class BlockedResign extends RecordingLeadership {
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final AtomicInteger untilTheBlocked;
    private final Error failure;

    BlockedResign(int blocked, Error failure) {
      this.untilTheBlocked = new AtomicInteger(blocked);
      this.failure = failure;
      grant(NAME);
    }

    @Override
    public void resign(SubscriptionName consumer) {
      if (untilTheBlocked.decrementAndGet() == 0) {
        entered.countDown();
        try {
          if (!release.await(20, TimeUnit.SECONDS)) {
            throw new AssertionError("the test never released the resign");
          }
        } catch (InterruptedException _) {
          Thread.currentThread().interrupt();
        }
        if (failure != null) {
          throw failure;
        }
      }
      super.resign(consumer);
    }
  }

  @Test
  void stillLeadsFollowsTheLeadership() {
    leadership.grant(NAME);
    SubscriptionLease.Anchor anchor =
        SubscriptionLease.of(leadership, SubscriptionName.of(NAME)).anchor();
    assertThat(anchor.lead(Duration.ZERO)).isTrue();

    leadership.revoke(NAME);

    assertThat(anchor.stillLeads()).isFalse();
    assertThat(leadership.tryAcquires(NAME)).isEqualTo(1);
  }
}
