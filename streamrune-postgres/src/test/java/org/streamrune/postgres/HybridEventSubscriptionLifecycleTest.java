package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateHistory;
import org.streamrune.core.AggregateState;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;

/** Lifecycle state-machine tests for HybridEventSubscription. */
class HybridEventSubscriptionLifecycleTest {

  private final SubscriptionConfig config =
      new SubscriptionConfig(true, Duration.ofMillis(100), Duration.ofMillis(10));

  // ── State assertions ──────────────────────────────────────────────────────

  @Test
  void state_isCreated_beforeStart() {
    var sub = createSubscription();

    assertEquals(SubscriptionLifecycleState.CREATED, sub.state());
  }

  @Test
  void state_isRunning_afterStart() {
    var sub = createSubscription();

    sub.start();
    try (sub) {
      assertEquals(SubscriptionLifecycleState.RUNNING, sub.state());
      assertTrue(sub.isRunning());
    }
  }

  @Test
  void state_isPaused_afterPause() {
    var sub = createSubscription();
    sub.start();
    try (sub) {
      sub.pause();
      assertEquals(SubscriptionLifecycleState.PAUSED, sub.state());
      assertFalse(sub.isRunning());
    }
  }

  @Test
  void state_isRunning_afterResume() {
    var sub = createSubscription();
    sub.start();
    try (sub) {
      sub.pause();
      sub.resume();
      assertEquals(SubscriptionLifecycleState.RUNNING, sub.state());
      assertTrue(sub.isRunning());
    }
  }

  @Test
  void state_isStopped_afterClose() {
    var sub = createSubscription();
    sub.start();

    sub.close();

    assertEquals(SubscriptionLifecycleState.STOPPED, sub.state());
    assertFalse(sub.isRunning());
  }

  @Test
  void state_isStopped_afterClose_fromPaused() {
    var sub = createSubscription();
    sub.start();
    sub.pause();

    sub.close();

    assertEquals(SubscriptionLifecycleState.STOPPED, sub.state());
    assertFalse(sub.isRunning());
  }

  // ── Illegal-state guards ──────────────────────────────────────────────────

  @Test
  void pause_throwsIllegalStateException_whenNotRunning() {
    var sub = createSubscription();
    // still CREATED — pause must reject

    assertThrows(IllegalStateException.class, sub::pause);
  }

  @Test
  void resume_throwsIllegalStateException_whenNotPaused() {
    var sub = createSubscription();
    sub.start();
    try (sub) {
      // RUNNING — resume must reject
      assertThrows(IllegalStateException.class, sub::resume);
    }
  }

  @Test
  void resume_throwsIllegalStateException_whenStopped() {
    var sub = createSubscription();
    sub.start();
    sub.close();

    // STOPPED — resume must reject
    assertThrows(IllegalStateException.class, sub::resume);
  }

  @Test
  void start_throwsIllegalStateException_whenAlreadyRunning() {
    var sub = createSubscription();
    sub.start();
    try (sub) {
      assertThrows(IllegalStateException.class, sub::start);
    }
  }

  @Test
  void start_throwsIllegalStateException_whenStopped() {
    var sub = createSubscription();
    sub.start();
    sub.close();

    // STOPPED — start must reject
    assertThrows(IllegalStateException.class, sub::start);
  }

  @Test
  void pause_throwsIllegalStateException_whenStopped() {
    var sub = createSubscription();
    sub.start();
    sub.close();

    // STOPPED — pause must reject
    assertThrows(IllegalStateException.class, sub::pause);
  }

  // ── Push-path liveness ────────────────────────────────────────────────────

  @Test
  void pushHealthy_trueWhileStarted_despiteFailingConnection() throws Exception {
    // MockDataSource.getConnection() always throws. A listener that gave up after 5 reconnect
    // attempts would flip pushHealthy() to false within seconds. With unbounded
    // reconnect the listener is kept alive, so the push path stays observable as healthy while it
    // keeps retrying (delivery meanwhile continues via polling).
    var sub = createSubscription();
    sub.start();
    try (sub) {
      assertTrue(sub.pushHealthy(), "listener kept alive by unbounded reconnect while started");
      // Still healthy after a short spell (would have exceeded the old 5-attempt cap by now).
      Thread.sleep(200);
      assertTrue(
          sub.pushHealthy(), "listener must not permanently give up on a failing connection");
    }
  }

  @Test
  void pushHealthy_falseAfterClose() {
    var sub = createSubscription();
    sub.start();
    sub.close();

    assertFalse(sub.pushHealthy(), "closed subscription reports the push path as not healthy");
  }

  // ── pollingOnly disables LISTEN/NOTIFY ──────────────────────

  @Test
  void pollingOnly_opensNoListenConnection() throws Exception {
    // SubscriptionConfig.pollingOnly(...) is documented as the PgBouncer mitigation
    // ("disable LISTEN/NOTIFY and fall back to polling"), but HybridEventSubscription ignored the
    // flag and unconditionally built + started PgNotificationListener — thrashing its unbounded
    // reconnect loop behind the pooler (a dedicated single-connection pool, WARN spam) while the
    // operator believed push was off. Honoring the flag means NO LISTEN connection is ever opened.
    var connectionAttempts = new AtomicInteger(0);
    DataSource counting = new CountingDataSource(connectionAttempts);
    var sub =
        HybridEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("polling-only-sub"))
            .dataSource(counting)
            .eventStore(mockEventStore())
            .offsetStore(mockOffsetStore())
            .listener(mockListener())
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
            .fetchSize(100)
            .build();
    sub.start();
    try (sub) {
      // Give a would-be reconnect loop ample time to try opening LISTEN connections.
      Thread.sleep(300);
      assertEquals(
          0,
          connectionAttempts.get(),
          "pollingOnly must open NO LISTEN connection (LISTEN/NOTIFY disabled)");
      assertTrue(sub.isRunning(), "polling delivery must still be running");
      assertFalse(sub.pushHealthy(), "with LISTEN/NOTIFY disabled the push path is not active");
    }
  }

  /**
   * A polling-only subscription builds no listener, so the {@link ListenDataSource} it was handed
   * has no listener to close it: the subscription closes it, started or not, and its pool does not
   * outlive the subscription.
   */
  @Test
  void pollingOnly_closesAHandedListenDataSource_startedOrNot() {
    var started = new ClosableListenDataSource();
    var subscription = pollingOnlyOn(started);
    subscription.start();
    subscription.close();
    assertEquals(1, started.closes.get(), "closed with the started subscription");

    var neverStarted = new ClosableListenDataSource();
    pollingOnlyOn(neverStarted).close();
    assertEquals(1, neverStarted.closes.get(), "closed although the subscription never started");
  }

  /** A data source that is not a {@link ListenDataSource} belongs to the application: left open. */
  @Test
  void pollingOnly_leavesAPlainDataSourceOpen() {
    var plain = new ClosableDataSource();
    pollingOnlyOn(plain).close();
    assertEquals(0, plain.closes.get());
  }

  private HybridEventSubscription pollingOnlyOn(DataSource dataSource) {
    return HybridEventSubscription.builder()
        .subscriptionName(SubscriptionName.of("polling-only-owner"))
        .dataSource(dataSource)
        .eventStore(mockEventStore())
        .offsetStore(mockOffsetStore())
        .listener(mockListener())
        .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
        .build();
  }

  /** A listen data source whose connections are the mock's, counting its closes. */
  private static final class ClosableListenDataSource extends MockDataSource
      implements ListenDataSource {
    final AtomicInteger closes = new AtomicInteger();

    @Override
    public void close() {
      closes.incrementAndGet();
    }
  }

  /** A closable data source that is not a listen data source. */
  private static final class ClosableDataSource extends MockDataSource implements AutoCloseable {
    final AtomicInteger closes = new AtomicInteger();

    @Override
    public void close() {
      closes.incrementAndGet();
    }
  }

  // ── Idempotent close ─────────────────────────────────────────────────────

  @Test
  void close_isIdempotent() {
    var sub = createSubscription();
    sub.start();

    sub.close();
    // Second close must not throw
    assertDoesNotThrow(sub::close);
    assertEquals(SubscriptionLifecycleState.STOPPED, sub.state());
  }

  // ── Helpers ───────────────────────────────────────────────────────────────

  private HybridEventSubscription createSubscription() {
    return HybridEventSubscription.builder()
        .subscriptionName(SubscriptionName.of("lifecycle-test-sub"))
        .dataSource(mockDataSource())
        .eventStore(mockEventStore())
        .offsetStore(mockOffsetStore())
        .listener(mockListener())
        .config(config)
        .fetchSize(100)
        .build();
  }

  private DataSource mockDataSource() {
    return new MockDataSource();
  }

  private EventStore mockEventStore() {
    return new MockEventStore();
  }

  private OffsetStore mockOffsetStore() {
    return new MockOffsetStore();
  }

  private EventListener mockListener() {
    return event -> {};
  }

  /**
   * Mock DataSource that throws on getConnection() — safe because the listener runs on a daemon
   * thread that never blocks the test.
   */
  private static class MockDataSource implements DataSource {
    @Override
    public java.sql.Connection getConnection() {
      throw new UnsupportedOperationException();
    }

    @Override
    public java.sql.Connection getConnection(String username, String password) {
      throw new UnsupportedOperationException();
    }

    @Override
    public java.io.PrintWriter getLogWriter() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void setLogWriter(java.io.PrintWriter out) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void setLoginTimeout(int seconds) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getLoginTimeout() {
      return 0;
    }

    @Override
    public java.util.logging.Logger getParentLogger() {
      throw new UnsupportedOperationException();
    }

    @Override
    public <T> T unwrap(Class<T> iface) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
      return false;
    }
  }

  /**
   * DataSource that counts every {@code getConnection()} attempt (then throws, like {@link
   * MockDataSource}). A LISTEN connection is opened only through this method, so a count of zero
   * proves LISTEN/NOTIFY was never activated.
   */
  private static final class CountingDataSource extends MockDataSource {
    private final AtomicInteger attempts;

    CountingDataSource(AtomicInteger attempts) {
      this.attempts = attempts;
    }

    @Override
    public java.sql.Connection getConnection() {
      attempts.incrementAndGet();
      return super.getConnection();
    }

    @Override
    public java.sql.Connection getConnection(String username, String password) {
      attempts.incrementAndGet();
      return super.getConnection(username, password);
    }
  }

  private static class MockEventStore implements EventStore {
    @Override
    public AggregateHistory load(StreamId streamId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public AppendResult append(
        StreamId streamId, List<EventEnvelope> events, Version expectedVersion) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void saveSnapshot(StreamId streamId, Version version, AggregateState state) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean saveSnapshot(
        StreamId streamId,
        Version version,
        AggregateState state,
        int snapshotVersion,
        long snapshotPurgeGeneration) {
      throw new UnsupportedOperationException("this test store keeps no snapshots");
    }

    @Override
    public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
      return List.of();
    }

    @Override
    public List<EventEnvelope> readStream(StreamId streamId, Version afterVersion, int maxCount) {
      throw new UnsupportedOperationException();
    }
  }

  private static class MockOffsetStore implements OffsetStore {
    @Override
    public GlobalOffset getLastOffset(ProjectionName projectionName) {
      return GlobalOffset.initial();
    }

    @Override
    public void saveOffset(ProjectionName projectionName, GlobalOffset offset) {}
  }
}
