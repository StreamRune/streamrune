package org.streamrune.quarkus;

import jakarta.enterprise.inject.Instance;
import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;
import org.eclipse.microprofile.health.Readiness;
import org.streamrune.core.EventStore;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.runtime.BackgroundRelayHealthContributor;
import org.streamrune.runtime.HealthReport;
import org.streamrune.runtime.SubscriptionHealthContributor;

/**
 * Quarkus {@link HealthCheck} for StreamRune. Annotated {@code @Readiness} — included in {@code
 * /q/health/ready} (and {@code /q/health}) beside every other readiness check of the application,
 * such as the datasource check Quarkus registers by default.
 *
 * <p>A bean only in an application with the Quarkus MicroProfile Health extension ({@code
 * quarkus-smallrye-health}): {@code @Readiness} is its only bean-defining annotation, and the
 * extension makes it one, with {@code @Singleton} as the scope. Without the extension Arc does not
 * discover the class, so an application without MicroProfile Health on its classpath never loads
 * it.
 *
 * <p>Deliberately not {@code @DefaultBean}: SmallRye Health collects its checks through an {@code
 * Instance<HealthCheck>}, and Arc resolves that iteration like a single injection point — a
 * {@code @DefaultBean} candidate is dropped as soon as any other readiness check exists, which
 * would hide this check exactly in the deployments that have one. To turn it off, set {@code
 * quarkus.smallrye-health.check."org.streamrune.quarkus.StreamRuneHealthCheck".enabled=false}; to
 * replace it, turn it off and declare your own {@code @Readiness} check.
 *
 * <p>Reports UP when the application's DataSource (PostgreSQL or SQLite) accepts connections, no
 * subscription is DOWN and no started background relay has lost its thread. A subscription is DOWN
 * only when it is stopped or terminally halted; one that is behind (lag) or failing (consecutive
 * errors) is DEGRADED in the response data and leaves the check UP. Lag is measured against the
 * checkpoint all replicas share, so a lag-driven DOWN would take every replica out of readiness
 * during a catch-up or rebuild. The DataSource is optional: a health check is unremovable, so a
 * direct injection would fail the build for applications that use a custom (non-JDBC) {@link
 * EventStore} and have no DataSource bean at all. When no DataSource exists the connectivity check
 * is skipped and that is reported explicitly in the response data.
 *
 * <p>A projection's entry also names the checkpoint target its checkpoint lives in ({@code
 * subscription.<name>.store}: the read-model store it is routed to, or {@code
 * subscription_checkpoint}); its lag is measured against that checkpoint.
 */
@Readiness
public class StreamRuneHealthCheck implements HealthCheck {

  private static final String SUBSCRIPTION_DATA_PREFIX = "subscription.";
  private static final String RELAY_DATA_PREFIX = "relay.";

  private static final int VALIDATION_TIMEOUT_SECONDS = 3;

  private final DataSource dataSource;
  private final SubscriptionHealthContributor subscriptionHealthContributor;
  private final EventStore eventStore;
  private final BackgroundRelayHealthContributor relayHealthContributor;

  /**
   * Creates the health check from the instances of its dependencies, which may be absent.
   *
   * @param dataSourceInstance the data source, if one exists
   * @param healthContributor the subscription health contributor, if one exists
   * @param eventStoreInstance the event store, if one exists
   * @param relayHealthContributor the relay health contributor, if one exists
   */
  @jakarta.inject.Inject
  public StreamRuneHealthCheck(
      Instance<DataSource> dataSourceInstance,
      Instance<SubscriptionHealthContributor> healthContributor,
      Instance<EventStore> eventStoreInstance,
      Instance<BackgroundRelayHealthContributor> relayHealthContributor) {
    this.dataSource = dataSourceInstance.isUnsatisfied() ? null : dataSourceInstance.get();
    this.eventStore = eventStoreInstance.isUnsatisfied() ? null : eventStoreInstance.get();
    if (healthContributor.isUnsatisfied()) {
      // Without subscriptions to report, one of its own reads the head.
      this.subscriptionHealthContributor =
          eventStore == null ? null : new SubscriptionHealthContributor(eventStore, null);
    } else {
      this.subscriptionHealthContributor = healthContributor.get();
    }
    this.relayHealthContributor =
        relayHealthContributor.isUnsatisfied() ? null : relayHealthContributor.get();
  }

  @Override
  public HealthCheckResponse call() {
    HealthCheckResponse databaseDown = databaseDown();
    if (databaseDown != null) {
      return databaseDown;
    }

    // DB is up (or there is none to check) — add the details
    HealthCheckResponseBuilder builder = HealthCheckResponse.named("streamrune");
    if (dataSource == null) {
      builder.withData("database", "no DataSource bean - connectivity check skipped");
    }
    addSubscriptionHealth(builder);
    addRelayHealth(builder);
    return builder.build();
  }

  /**
   * The DOWN response when the DataSource does not hand out a valid connection, or {@code null}
   * when it does or there is no DataSource to check.
   */
  private HealthCheckResponse databaseDown() {
    if (dataSource == null) {
      return null;
    }
    try (Connection conn = dataSource.getConnection()) {
      if (!conn.isValid(VALIDATION_TIMEOUT_SECONDS)) {
        return HealthCheckResponse.named("streamrune")
            .down()
            .withData("error", "Connection validation timed out")
            .build();
      }
    } catch (SQLException | RuntimeException e) {
      // RuntimeException covers client-proxy failures such as an Agroal datasource
      // that exists as a bean but was not activated by configuration.
      return HealthCheckResponse.named("streamrune").down().withData("error", messageOf(e)).build();
    }
    return null;
  }

  /** The event store's last global offset, or the error reading it. */
  private void addEventStoreData(HealthCheckResponseBuilder builder, HealthReport report) {
    if (eventStore == null) {
      return;
    }
    if (report.headError() != null) {
      builder.withData("eventStore.error", report.headError());
    } else {
      builder.withData("eventStore.lastGlobalOffset", report.head());
    }
  }

  /**
   * The check's status from the subscriptions, with the head of the event store and each
   * subscription's entry.
   */
  private void addSubscriptionHealth(HealthCheckResponseBuilder builder) {
    if (subscriptionHealthContributor == null) {
      builder.up();
      return;
    }
    // One snapshot: the overall status is derived from the very entries reported below, so the
    // check can never be UP while its own details show a DOWN subscription. The head of the event
    // store comes with it, read within the limits of the subscriptions' health.
    HealthReport report = subscriptionHealthContributor.report(eventStore);
    addEventStoreData(builder, report);
    var subscriptions = report.subscriptions();
    if (SubscriptionHealthContributor.overallStatus(subscriptions)
        == SubscriptionHealth.Status.DOWN) {
      builder.down();
    } else {
      builder.up();
    }
    for (var sub : subscriptions) {
      addSubscriptionData(builder, sub);
    }
  }

  /** One subscription's entries in the check's data. */
  private static void addSubscriptionData(
      HealthCheckResponseBuilder builder, SubscriptionHealth sub) {
    builder.withData(SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".state", sub.state().name());
    builder.withData(SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".lag", sub.lag());
    builder.withData(
        SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".errorCount", sub.errorCount());
    builder.withData(
        SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".status", sub.status().name());
    builder.withData(SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".role", sub.role().name());
    builder.withData(
        SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".begun", sub.startOffset() != null);
    if (sub.startOffset() != null) {
      builder.withData(
          SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".startOffset",
          sub.startOffset().value());
    }
    if (sub.store() != null) {
      builder.withData(SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".store", sub.store());
    }
    if (sub.reason() != null) {
      builder.withData(SUBSCRIPTION_DATA_PREFIX + sub.name().value() + ".reason", sub.reason());
    }
  }

  /**
   * Background relay liveness (outbox relay + DLQ retry runner): only ever DOWNGRADES to DOWN if a
   * started relay's poll thread has died; never upgrades an already-down status. One snapshot, like
   * the subscriptions.
   */
  private void addRelayHealth(HealthCheckResponseBuilder builder) {
    if (relayHealthContributor == null) {
      return;
    }
    var components = relayHealthContributor.components();
    if (components.stream()
        .anyMatch(c -> c.status() == BackgroundRelayHealthContributor.Status.DOWN)) {
      builder.down();
    }
    for (var component : components) {
      builder.withData(RELAY_DATA_PREFIX + component.name() + ".status", component.status().name());
      builder.withData(RELAY_DATA_PREFIX + component.name() + ".started", component.started());
      builder.withData(RELAY_DATA_PREFIX + component.name() + ".alive", component.alive());
      builder.withData(
          RELAY_DATA_PREFIX + component.name() + ".consecutiveFailures",
          component.consecutiveFailures());
      component
          .details()
          .forEach(
              (key, value) ->
                  builder.withData(RELAY_DATA_PREFIX + component.name() + "." + key, value));
    }
  }

  /** The exception's message, or its class name when it has none. */
  private static String messageOf(Exception e) {
    return e.getMessage() != null ? e.getMessage() : e.getClass().getName();
  }
}
