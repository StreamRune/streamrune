package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.*;

import jakarta.enterprise.inject.Instance;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import javax.sql.DataSource;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.BackgroundRelayHealthContributor;
import org.streamrune.runtime.HealthReport;
import org.streamrune.runtime.SubscriptionHealthContributor;

class StreamRuneHealthCheckTest {

  @SuppressWarnings("unchecked")
  private Instance<SubscriptionHealthContributor> noHealthContributor() {
    Instance<SubscriptionHealthContributor> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(true);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private Instance<EventStore> noEventStore() {
    Instance<EventStore> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(true);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private Instance<BackgroundRelayHealthContributor> noRelay() {
    Instance<BackgroundRelayHealthContributor> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(true);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private Instance<DataSource> dataSource(DataSource ds) {
    Instance<DataSource> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(false);
    when(instance.get()).thenReturn(ds);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private Instance<DataSource> noDataSource() {
    Instance<DataSource> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(true);
    return instance;
  }

  @Test
  void shouldReturnUpAndSkipDatabaseCheckWhenNoDataSourceBean() {
    var check =
        new StreamRuneHealthCheck(noDataSource(), noHealthContributor(), noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertTrue(response.getData().get().containsKey("database"));
  }

  @Test
  void shouldReturnDownWhenDataSourceThrowsRuntimeException() throws Exception {
    // e.g. an Agroal datasource bean that exists but was never activated by configuration
    DataSource ds = mock(DataSource.class);
    when(ds.getConnection()).thenThrow(new IllegalStateException("Datasource not activated"));

    var check =
        new StreamRuneHealthCheck(dataSource(ds), noHealthContributor(), noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertTrue(response.getData().get().containsKey("error"));
  }

  @Test
  void shouldReturnUpWhenDatabaseIsAvailable() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    var check =
        new StreamRuneHealthCheck(dataSource(ds), noHealthContributor(), noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
  }

  @Test
  void shouldReturnDownWhenDatabaseFails() throws Exception {
    DataSource ds = mock(DataSource.class);
    when(ds.getConnection()).thenThrow(new SQLException("Timeout"));

    var check =
        new StreamRuneHealthCheck(dataSource(ds), noHealthContributor(), noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertTrue(response.getData().get().containsKey("error"));
  }

  @Test
  void shouldReturnDownWhenConnectionIsInvalid() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(false);

    var check =
        new StreamRuneHealthCheck(dataSource(ds), noHealthContributor(), noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldIncludeEventStoreDetailsWhenEventStorePresent() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenReturn(GlobalOffset.of(42L));

    Instance<EventStore> eventStoreInstance = mock(Instance.class);
    when(eventStoreInstance.isUnsatisfied()).thenReturn(false);
    when(eventStoreInstance.get()).thenReturn(eventStore);

    var check =
        new StreamRuneHealthCheck(
            dataSource(ds), noHealthContributor(), eventStoreInstance, noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertEquals(42L, response.getData().get().get("eventStore.lastGlobalOffset"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldHandleEmptyEventStream() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenReturn(GlobalOffset.of(0L));

    Instance<EventStore> eventStoreInstance = mock(Instance.class);
    when(eventStoreInstance.isUnsatisfied()).thenReturn(false);
    when(eventStoreInstance.get()).thenReturn(eventStore);

    var check =
        new StreamRuneHealthCheck(
            dataSource(ds), noHealthContributor(), eventStoreInstance, noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertEquals(0L, response.getData().get().get("eventStore.lastGlobalOffset"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldHandleEventStoreError() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenThrow(new RuntimeException("store down"));

    Instance<EventStore> eventStoreInstance = mock(Instance.class);
    when(eventStoreInstance.isUnsatisfied()).thenReturn(false);
    when(eventStoreInstance.get()).thenReturn(eventStore);

    var check =
        new StreamRuneHealthCheck(
            dataSource(ds), noHealthContributor(), eventStoreInstance, noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertTrue(response.getData().get().containsKey("eventStore.error"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldFallBackToZeroWhenLastGlobalOffsetUnsupported() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);

    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenThrow(new UnsupportedOperationException("no head"));

    Instance<EventStore> eventStoreInstance = mock(Instance.class);
    when(eventStoreInstance.isUnsatisfied()).thenReturn(false);
    when(eventStoreInstance.get()).thenReturn(eventStore);

    var check =
        new StreamRuneHealthCheck(
            dataSource(ds), noHealthContributor(), eventStoreInstance, noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertEquals(0L, response.getData().get().get("eventStore.lastGlobalOffset"));
  }

  @Test
  @SuppressWarnings("unchecked")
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

    Instance<SubscriptionHealthContributor> healthInstance = mock(Instance.class);
    when(healthInstance.isUnsatisfied()).thenReturn(false);
    when(healthInstance.get()).thenReturn(contributor);

    var check =
        new StreamRuneHealthCheck(dataSource(ds), healthInstance, noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertTrue(response.getData().get().containsKey("subscription.orders.state"));
    assertTrue(response.getData().get().containsKey("subscription.orders.lag"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void rendersTheRoleOfEachSubscription() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);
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
    Instance<SubscriptionHealthContributor> healthInstance = mock(Instance.class);
    when(healthInstance.isUnsatisfied()).thenReturn(false);
    when(healthInstance.get()).thenReturn(contributor);

    var check =
        new StreamRuneHealthCheck(dataSource(ds), healthInstance, noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    var data = response.getData().orElseThrow();
    assertEquals("LEADING", data.get("subscription.orders-saga.role"));
    assertEquals("NOT_REPORTED", data.get("subscription.orders.role"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void rendersTheStoreOfAProjection_andNoneForAnEntryWithout() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);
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
    Instance<SubscriptionHealthContributor> healthInstance = mock(Instance.class);
    when(healthInstance.isUnsatisfied()).thenReturn(false);
    when(healthInstance.get()).thenReturn(contributor);

    var check =
        new StreamRuneHealthCheck(dataSource(ds), healthInstance, noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    var data = response.getData().orElseThrow();
    assertEquals("postgres", data.get("subscription.order-summary.store"));
    assertFalse(data.containsKey("subscription.listener.store"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void rendersWhereASubscriptionBegan_andThatOneHasNotBegun() throws Exception {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);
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
    Instance<SubscriptionHealthContributor> healthInstance = mock(Instance.class);
    when(healthInstance.isUnsatisfied()).thenReturn(false);
    when(healthInstance.get()).thenReturn(contributor);

    var check =
        new StreamRuneHealthCheck(dataSource(ds), healthInstance, noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    var data = response.getData().orElseThrow();
    assertEquals(true, data.get("subscription.order-summary.begun"));
    assertEquals(42L, data.get("subscription.order-summary.startOffset"));
    assertEquals(false, data.get("subscription.listener.begun"));
    assertFalse(data.containsKey("subscription.listener.startOffset"));
  }

  @Test
  @SuppressWarnings("unchecked")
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

    Instance<SubscriptionHealthContributor> healthInstance = mock(Instance.class);
    when(healthInstance.isUnsatisfied()).thenReturn(false);
    when(healthInstance.get()).thenReturn(contributor);

    var check =
        new StreamRuneHealthCheck(dataSource(ds), healthInstance, noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
  }

  @Test
  @SuppressWarnings("unchecked")
  void theOverallStatusFollowsTheSubscriptionDetailsItReports() throws Exception {
    // The contributor computes health afresh on every call: a subscription that goes DOWN between
    // two calls must not yield an UP check whose own details show a DOWN subscription.
    SubscriptionHealthContributor contributor = mock(SubscriptionHealthContributor.class);
    var down =
        new org.streamrune.core.subscription.SubscriptionHealth(
            SubscriptionName.of("orders"),
            org.streamrune.core.subscription.SubscriptionLifecycleState.STOPPED,
            0L,
            0,
            org.streamrune.core.subscription.SubscriptionHealth.Status.DOWN,
            org.streamrune.core.subscription.LeaseRole.NOT_REPORTED);
    when(contributor.report(any())).thenReturn(new HealthReport(List.of(down), 0, null));
    when(contributor.overallStatus())
        .thenReturn(org.streamrune.core.subscription.SubscriptionHealth.Status.UP);
    Instance<SubscriptionHealthContributor> healthInstance = mock(Instance.class);
    when(healthInstance.isUnsatisfied()).thenReturn(false);
    when(healthInstance.get()).thenReturn(contributor);

    var check =
        new StreamRuneHealthCheck(
            dataSource(validDataSource()), healthInstance, noEventStore(), noRelay());
    HealthCheckResponse response = check.call();

    assertEquals("DOWN", response.getData().get().get("subscription.orders.status"));
    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
  }

  @Test
  @SuppressWarnings("unchecked")
  void theOverallStatusFollowsTheRelayDetailsItReports() throws Exception {
    // Same single-snapshot rule for the background relays: a relay thread that dies between two
    // calls must not yield an UP check whose own details show a DOWN relay.
    var contributor =
        new BackgroundRelayHealthContributor() {
          @Override
          public Status overallStatus() {
            return Status.UP;
          }

          @Override
          public List<ComponentHealth> components() {
            return List.of(new ComponentHealth("outbox-relay", Status.DOWN, true, false, 0));
          }
        };
    Instance<BackgroundRelayHealthContributor> relay = mock(Instance.class);
    when(relay.isUnsatisfied()).thenReturn(false);
    when(relay.get()).thenReturn(contributor);

    var check =
        new StreamRuneHealthCheck(
            dataSource(validDataSource()), noHealthContributor(), noEventStore(), relay);
    HealthCheckResponse response = check.call();

    assertEquals("DOWN", response.getData().get().get("relay.outbox-relay.status"));
    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
  }

  private static DataSource validDataSource() throws SQLException {
    DataSource ds = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(ds.getConnection()).thenReturn(conn);
    when(conn.isValid(anyInt())).thenReturn(true);
    return ds;
  }

  @SuppressWarnings("unchecked")
  private Instance<BackgroundRelayHealthContributor> relayInstance(
      BackgroundRelayHealthContributor.Status status) {
    var contributor =
        new BackgroundRelayHealthContributor() {
          @Override
          public Status overallStatus() {
            return status;
          }

          @Override
          public List<ComponentHealth> components() {
            return List.of(
                new ComponentHealth("outbox-relay", status, true, status != Status.DOWN, 0));
          }
        };
    Instance<BackgroundRelayHealthContributor> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(false);
    when(instance.get()).thenReturn(contributor);
    return instance;
  }

  /**
   * A real contributor over a store whose head is {@code head} and a shared checkpoint at {@code
   * checkpoint} for the {@code orders} subscription, which reports RUNNING.
   */
  @SuppressWarnings("unchecked")
  private static Instance<SubscriptionHealthContributor> contributorWithOrdersAt(
      SubscriptionHealthContributor[] out, long head, long checkpoint) {
    EventStore eventStore = mock(EventStore.class);
    when(eventStore.lastGlobalOffset()).thenReturn(GlobalOffset.of(head));
    OffsetStore offsetStore = mock(OffsetStore.class);
    when(offsetStore.getLastOffset(ProjectionName.of("orders")))
        .thenReturn(GlobalOffset.of(checkpoint));
    SubscriptionLifecycle orders = mock(SubscriptionLifecycle.class);
    when(orders.state()).thenReturn(SubscriptionLifecycleState.RUNNING);
    var contributor = new SubscriptionHealthContributor(eventStore, offsetStore);
    contributor.register(SubscriptionName.of("orders"), orders);
    out[0] = contributor;
    Instance<SubscriptionHealthContributor> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(false);
    when(instance.get()).thenReturn(contributor);
    return instance;
  }

  @Test
  void aSubscriptionFarBehindTheHeadKeepsTheReadinessCheckUp_withItsLagInTheData()
      throws Exception {
    // This check is @Readiness. A projection replaying the store from offset 0 (new, or reset for
    // a rebuild) is behind on every replica alike, because lag is measured against the shared
    // checkpoint — a lag-driven DOWN would take every replica out of service at once. Lag is
    // reported as a DEGRADED subscription in the data (and through the lag gauge) instead.
    var holder = new SubscriptionHealthContributor[1];
    var check =
        new StreamRuneHealthCheck(
            dataSource(validDataSource()),
            contributorWithOrdersAt(holder, 50_000, 0),
            noEventStore(),
            noRelay());
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertEquals(50_000L, response.getData().get().get("subscription.orders.lag"));
    assertEquals("DEGRADED", response.getData().get().get("subscription.orders.status"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aSubscriptionWhoseReadsFailKeepsTheReadinessCheckUp_withTheFailedReadsInTheData()
      throws Exception {
    // A subscription that cannot read the next page is still running and retries the read: like
    // lag it is a DEGRADED subscription in the data, never a DOWN check, and its failed reads are
    // its errors.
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
    Instance<SubscriptionHealthContributor> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(false);
    when(instance.get()).thenReturn(contributor);

    HealthCheckResponse response =
        new StreamRuneHealthCheck(
                dataSource(validDataSource()), instance, noEventStore(), noRelay())
            .call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertEquals(3L, response.getData().get().get("subscription.orders.errorCount"));
    assertEquals("DEGRADED", response.getData().get().get("subscription.orders.status"));
  }

  @Test
  void aTerminallyHaltedSubscriptionTurnsTheReadinessCheckDown() throws Exception {
    var holder = new SubscriptionHealthContributor[1];
    var instance = contributorWithOrdersAt(holder, 10, 10);
    holder[0].markTerminalError(SubscriptionName.of("orders"));

    HealthCheckResponse response =
        new StreamRuneHealthCheck(
                dataSource(validDataSource()), instance, noEventStore(), noRelay())
            .call();

    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
    assertEquals("DOWN", response.getData().get().get("subscription.orders.status"));
  }

  @Test
  void shouldReturnDownWhenBackgroundRelayIsDown() throws Exception {
    // A started relay whose poll thread died flips /q/health/ready to DOWN with details.
    var check =
        new StreamRuneHealthCheck(
            dataSource(validDataSource()),
            noHealthContributor(),
            noEventStore(),
            relayInstance(BackgroundRelayHealthContributor.Status.DOWN));
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.DOWN, response.getStatus());
    assertTrue(response.getData().isPresent());
    assertTrue(response.getData().get().containsKey("relay.outbox-relay.status"));
  }

  @Test
  void shouldStayUpAndReportRelayDetailsWhenBackgroundRelayHealthy() throws Exception {
    var check =
        new StreamRuneHealthCheck(
            dataSource(validDataSource()),
            noHealthContributor(),
            noEventStore(),
            relayInstance(BackgroundRelayHealthContributor.Status.UP));
    HealthCheckResponse response = check.call();

    assertEquals(HealthCheckResponse.Status.UP, response.getStatus());
    assertTrue(response.getData().get().containsKey("relay.outbox-relay.started"));
  }
}
