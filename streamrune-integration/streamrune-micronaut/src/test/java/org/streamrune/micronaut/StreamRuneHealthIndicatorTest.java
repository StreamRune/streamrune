package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.*;

import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.HealthResult;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.HealthReport;
import org.streamrune.runtime.SubscriptionHealthContributor;
import reactor.core.publisher.Mono;

class StreamRuneHealthIndicatorTest {

  @Test
  void shouldReturnUpWhenDatabaseIsAvailable() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    var indicator = new StreamRuneHealthIndicator(ds, null);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
  }

  @Test
  void shouldReturnDownWhenConnectionValidationTimesOut() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(false);

    var indicator = new StreamRuneHealthIndicator(ds, null);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.DOWN, result.getStatus());
  }

  @Test
  void shouldReturnDownWhenDatabaseFails() throws Exception {
    DataSource ds = mock(DataSource.class);
    when(ds.getConnection()).thenThrow(new SQLException("Refused"));

    var indicator = new StreamRuneHealthIndicator(ds, null);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.DOWN, result.getStatus());
    assertNotNull(result.getDetails(), "Expected error details");
  }

  @Test
  void shouldIncludeEventStoreDetailsWhenEventStorePresent() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenReturn(GlobalOffset.of(42L));

    var indicator = new StreamRuneHealthIndicator(ds, null, eventStore);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
    assertNotNull(result.getDetails(), "Expected event store details");
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    assertEquals(42L, details.get("eventStore.lastGlobalOffset"));
  }

  @Test
  void shouldHandleEmptyEventStream() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenReturn(GlobalOffset.of(0L));

    var indicator = new StreamRuneHealthIndicator(ds, null, eventStore);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
    assertNotNull(result.getDetails());
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    assertEquals(0L, details.get("eventStore.lastGlobalOffset"));
  }

  @Test
  void shouldHandleEventStoreError() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenThrow(new RuntimeException("store error"));

    var indicator = new StreamRuneHealthIndicator(ds, null, eventStore);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
    assertNotNull(result.getDetails());
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    assertTrue(details.containsKey("eventStore.error"));
  }

  @Test
  void shouldFallBackToZeroWhenLastGlobalOffsetUnsupported() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenThrow(new UnsupportedOperationException("no head"));

    var indicator = new StreamRuneHealthIndicator(ds, null, eventStore);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
    assertNotNull(result.getDetails());
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    assertEquals(0L, details.get("eventStore.lastGlobalOffset"));
  }

  @Test
  void shouldReportSubscriptionHealthUp() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    SubscriptionHealthContributor contributor = mock(SubscriptionHealthContributor.class);
    var sub =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("orders"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.RUNNING,
            5L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.UP,
            org.streamrune.core.subscription.LeaseRole.NOT_REPORTED);
    when(contributor.report(any())).thenReturn(new HealthReport(List.of(sub), 0, null));
    when(contributor.overallStatus())
        .thenReturn(org.streamrune.core.subscription.SubscriptionHealth.Status.UP);

    var indicator = new StreamRuneHealthIndicator(ds, contributor);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
    assertNotNull(result.getDetails());
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    assertTrue(details.containsKey("subscription.orders"));
  }

  @Test
  void rendersTheRoleOfEachSubscription() throws Exception {
    DataSource ds = validDataSource();
    SubscriptionHealthContributor contributor = mock(SubscriptionHealthContributor.class);
    var leading =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("orders-saga"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.RUNNING,
            5L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.UP,
            org.streamrune.core.subscription.LeaseRole.LEADING);
    var notReported =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("orders"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.RUNNING,
            5L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.UP,
            org.streamrune.core.subscription.LeaseRole.NOT_REPORTED);
    when(contributor.report(any()))
        .thenReturn(new HealthReport(List.of(leading, notReported), 0, null));

    var indicator = new StreamRuneHealthIndicator(ds, contributor);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    @SuppressWarnings("unchecked")
    Map<String, Object> sagaDetails = (Map<String, Object>) details.get("subscription.orders-saga");
    @SuppressWarnings("unchecked")
    Map<String, Object> ordersDetails = (Map<String, Object>) details.get("subscription.orders");
    assertEquals("LEADING", sagaDetails.get("role"));
    assertEquals("NOT_REPORTED", ordersDetails.get("role"));
  }

  @Test
  void rendersTheStoreOfAProjection_andNoneForAnEntryWithout() throws Exception {
    DataSource ds = validDataSource();
    SubscriptionHealthContributor contributor = mock(SubscriptionHealthContributor.class);
    var routed =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("order-summary"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.RUNNING,
            0L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.UP,
            org.streamrune.core.subscription.LeaseRole.LEADING,
            "postgres");
    var listener =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("listener"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.RUNNING,
            0L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.UP,
            org.streamrune.core.subscription.LeaseRole.NOT_REPORTED);
    when(contributor.report(any()))
        .thenReturn(new HealthReport(List.of(routed, listener), 0, null));

    var indicator = new StreamRuneHealthIndicator(ds, contributor);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    @SuppressWarnings("unchecked")
    Map<String, Object> routedDetails =
        (Map<String, Object>) details.get("subscription.order-summary");
    @SuppressWarnings("unchecked")
    Map<String, Object> listenerDetails =
        (Map<String, Object>) details.get("subscription.listener");
    assertEquals("postgres", routedDetails.get("store"));
    assertFalse(listenerDetails.containsKey("store"));
  }

  @Test
  void rendersWhereASubscriptionBegan_andThatOneHasNotBegun() throws Exception {
    DataSource ds = validDataSource();
    SubscriptionHealthContributor contributor = mock(SubscriptionHealthContributor.class);
    var routed =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("order-summary"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.RUNNING,
            0L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.UP,
            org.streamrune.core.subscription.LeaseRole.LEADING,
            "postgres",
            org.streamrune.core.types.GlobalOffset.of(42));
    var listener =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("listener"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.RUNNING,
            0L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.UP,
            org.streamrune.core.subscription.LeaseRole.NOT_REPORTED);
    when(contributor.report(any()))
        .thenReturn(new HealthReport(List.of(routed, listener), 0, null));

    var indicator = new StreamRuneHealthIndicator(ds, contributor);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    @SuppressWarnings("unchecked")
    Map<String, Object> details = (Map<String, Object>) result.getDetails();
    @SuppressWarnings("unchecked")
    Map<String, Object> routedDetails =
        (Map<String, Object>) details.get("subscription.order-summary");
    @SuppressWarnings("unchecked")
    Map<String, Object> listenerDetails =
        (Map<String, Object>) details.get("subscription.listener");
    assertEquals(true, routedDetails.get("begun"));
    assertEquals(42L, routedDetails.get("startOffset"));
    assertEquals(false, listenerDetails.get("begun"));
    assertFalse(listenerDetails.containsKey("startOffset"));
  }

  @Test
  void shouldReportSubscriptionHealthDown() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    SubscriptionHealthContributor contributor = mock(SubscriptionHealthContributor.class);
    var sub =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("orders"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.STOPPED,
            0L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.DOWN,
            org.streamrune.core.subscription.LeaseRole.NOT_REPORTED);
    when(contributor.report(any())).thenReturn(new HealthReport(List.of(sub), 0, null));
    when(contributor.overallStatus())
        .thenReturn(org.streamrune.core.subscription.SubscriptionHealth.Status.DOWN);

    var indicator = new StreamRuneHealthIndicator(ds, contributor);
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.DOWN, result.getStatus());
  }

  private static DataSource validDataSource() throws SQLException {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);
    return ds;
  }

  /**
   * A real contributor over a store whose head is {@code head} and a shared checkpoint at {@code
   * checkpoint} for the {@code orders} subscription, which reports RUNNING.
   */
  private static SubscriptionHealthContributor contributorWithOrdersAt(long head, long checkpoint) {
    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenReturn(GlobalOffset.of(head));
    OffsetStore offsetStore = mock(OffsetStore.class);
    when(offsetStore.getLastOffset(ProjectionName.of("orders")))
        .thenReturn(GlobalOffset.of(checkpoint));
    SubscriptionLifecycle orders = mock(SubscriptionLifecycle.class);
    when(orders.state()).thenReturn(SubscriptionLifecycleState.RUNNING);
    var contributor = new SubscriptionHealthContributor(eventStore, offsetStore);
    contributor.register(SubscriptionName.of("orders"), orders);
    return contributor;
  }

  @Test
  @SuppressWarnings("unchecked")
  void aSubscriptionFarBehindTheHeadKeepsTheCheckUp_withItsLagInTheDetails() throws Exception {
    // Micronaut's /health/readiness runs every indicator not annotated @Liveness, this one
    // included. A projection replaying the store from offset 0 (new, or reset for a rebuild) is
    // behind on every replica alike, because lag is measured against the shared checkpoint — a
    // lag-driven DOWN would take every replica out of service at once. Lag is reported as a
    // DEGRADED subscription detail (and through the lag gauge) instead.
    var indicator =
        new StreamRuneHealthIndicator(validDataSource(), contributorWithOrdersAt(50_000, 0));
    HealthResult result = Mono.from(indicator.getResult()).block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
    var details = (Map<String, Object>) result.getDetails();
    var orders = (Map<String, Object>) details.get("subscription.orders");
    assertEquals(50_000L, orders.get("lag"));
    assertEquals("DEGRADED", orders.get("status"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aSubscriptionWhoseReadsFailKeepsTheCheckUp_withTheFailedReadsInItsDetails()
      throws Exception {
    // A subscription that cannot read the next page is still running and retries the read: like
    // lag it is a DEGRADED detail, never a DOWN check, and its failed reads are its errors.
    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenReturn(GlobalOffset.of(10));
    OffsetStore offsetStore = mock(OffsetStore.class);
    when(offsetStore.getLastOffset(ProjectionName.of("orders"))).thenReturn(GlobalOffset.of(10));
    SubscriptionLifecycle orders =
        mock(
            SubscriptionLifecycle.class,
            org.mockito.Mockito.withSettings()
                .extraInterfaces(org.streamrune.runtime.ReadFailureAware.class));
    when(orders.state()).thenReturn(SubscriptionLifecycleState.RUNNING);
    when(((org.streamrune.runtime.ReadFailureAware) orders).consecutiveReadFailures())
        .thenReturn(3);
    var contributor = new SubscriptionHealthContributor(eventStore, offsetStore);
    contributor.register(SubscriptionName.of("orders"), orders);

    HealthResult result =
        Mono.from(new StreamRuneHealthIndicator(validDataSource(), contributor).getResult())
            .block();

    assertNotNull(result);
    assertEquals(HealthStatus.UP, result.getStatus());
    var details = (Map<String, Object>) result.getDetails();
    var subscription = (Map<String, Object>) details.get("subscription.orders");
    assertEquals(3, subscription.get("errorCount"));
    assertEquals("DEGRADED", subscription.get("status"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aTerminallyHaltedSubscriptionTurnsTheCheckDown() throws Exception {
    var contributor = contributorWithOrdersAt(10, 10);
    contributor.markTerminalError(SubscriptionName.of("orders"));

    HealthResult result =
        Mono.from(new StreamRuneHealthIndicator(validDataSource(), contributor).getResult())
            .block();

    assertNotNull(result);
    assertEquals(HealthStatus.DOWN, result.getStatus());
    var details = (Map<String, Object>) result.getDetails();
    assertEquals("DOWN", ((Map<String, Object>) details.get("subscription.orders")).get("status"));
  }

  @Test
  void theOverallStatusFollowsTheSubscriptionDetailsItReports() throws Exception {
    // The contributor computes health afresh on every call; the indicator reads it once, so it can
    // never be UP while its own details show a DOWN subscription (or the reverse).
    SubscriptionHealthContributor contributor = mock(SubscriptionHealthContributor.class);
    when(contributor.report(any()))
        .thenReturn(
            new HealthReport(
                List.of(
                    new org.streamrune.core.subscription.SubscriptionHealth(
                        SubscriptionName.of("orders"),
                        SubscriptionLifecycleState.STOPPED,
                        0L,
                        0,
                        org.streamrune.core.subscription.SubscriptionHealth.Status.DOWN,
                        org.streamrune.core.subscription.LeaseRole.NOT_REPORTED)),
                0,
                null));
    when(contributor.overallStatus())
        .thenReturn(org.streamrune.core.subscription.SubscriptionHealth.Status.UP);

    HealthResult result =
        Mono.from(new StreamRuneHealthIndicator(validDataSource(), contributor).getResult())
            .block();

    assertNotNull(result);
    assertEquals(HealthStatus.DOWN, result.getStatus());
    verify(contributor, times(1)).report(any());
  }
}
