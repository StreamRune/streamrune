package org.streamrune.quarkus;

import io.quarkus.runtime.annotations.RegisterForReflection;
import org.streamrune.core.AggregateHistory;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.LockMode;
import org.streamrune.core.Page;
import org.streamrune.core.PageRequest;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.UserAuthority;
import org.streamrune.core.ValidationError;
import org.streamrune.core.Versioned;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.audit.ComplianceReport;
import org.streamrune.core.audit.EventAuditEntry;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.EventStoreOptions;
import org.streamrune.core.backend.OutboxOptions;
import org.streamrune.core.gdpr.GdprAction;
import org.streamrune.core.gdpr.SubjectExport;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.FieldEquals;
import org.streamrune.core.projection.LateDataPolicy;
import org.streamrune.core.projection.PartitionPage;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.projection.StreamPartition;
import org.streamrune.core.projection.Window;
import org.streamrune.core.projection.WindowResult;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.tracing.SpanKind;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.SpanId;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.TraceId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.gdpr.ForgetResult;

/**
 * Registers StreamRune core types for GraalVM native image reflection.
 *
 * <p>All value types and core records need constructor and field access for JSON serialisation and
 * ORM mapping when compiled to a native image.
 *
 * <p><b>HikariCP.</b> The framework builds small HikariCP pools of its own for its dedicated
 * connections (the notification subscription's and the crypto forget signal's LISTEN connections,
 * and the advisory locker's opt-in dedicated pool); the event store itself borrows from the
 * application's Agroal DataSource. {@code new HikariDataSource(config)} copies the configuration by
 * iterating {@code HikariConfig.class.getDeclaredFields()}, and the pool instantiates arrays and a
 * {@code Connection} proxy reflectively. Spring Boot ships HikariCP hints; Quarkus pools with
 * Agroal and does not, so this module ships them as {@code
 * META-INF/native-image/org.streamrune/streamrune-quarkus/reachability-metadata.json} (each entry
 * conditional on the HikariCP type that needs it). Without them the pool copies an empty
 * configuration and the application refuses to start ({@code Failed to initialize pool: null}).
 *
 * <p><b>The SQLite driver.</b> A Quarkus native image is built without GraalVM's service-loader
 * feature, so {@code DriverManager} discovers no JDBC driver there, and a HikariCP pool on SQLite
 * names its driver class ({@code HikariConfig.setDriverClassName("org.sqlite.JDBC")}). HikariCP
 * loads that class by name and creates it through its no-argument constructor; the same metadata
 * file registers the constructor, without a condition, since any pool that creates the driver by
 * name needs it. The driver's own metadata covers its JNI calls and native library, not this.
 */
@RegisterForReflection(
    targets = {
      // Value types — every @JsonValue record in org.streamrune.core.types (18)
      AggregateId.class,
      AggregateType.class,
      CausationId.class,
      CommandId.class,
      CorrelationId.class,
      EventId.class,
      EventType.class,
      GlobalOffset.class,
      IdempotencyKey.class,
      ProjectionName.class,
      SagaType.class,
      SpanId.class,
      StreamId.class,
      SubjectId.class,
      SubscriptionName.class,
      TraceId.class,
      UserId.class,
      Version.class,
      // Core records — org.streamrune.core (11)
      AggregateHistory.class,
      DeadLetterRetryPolicy.class,
      DeadLetterRetryPolicy.UnkeyedReplay.class,
      EventEnvelope.class,
      EventMetadata.class,
      Page.class,
      PageRequest.class,
      RetryPolicy.class,
      Sort.class,
      UserAuthority.class,
      ValidationError.class,
      Versioned.class,
      // Core nested record + enum — org.streamrune.core (2)
      Sort.Order.class,
      SortDirection.class,
      // Core records — org.streamrune.core.audit (3)
      AuditEntry.class,
      ComplianceReport.class,
      EventAuditEntry.class,
      // Core enum — org.streamrune.core.audit (1)
      AuditOutcome.class,
      // Core records — org.streamrune.core.gdpr (1)
      SubjectExport.class,
      // Runtime records — org.streamrune.runtime.gdpr (2)
      ForgetResult.class,
      ForgetResult.PurgeOutcome.class,
      // Core records — org.streamrune.core.outbox (3)
      OutboxEntry.class,
      OutboxEntry.SkipRecord.class,
      OutboxEntryId.class,
      // Core enums — org.streamrune.core.outbox (2)
      OutboxStatus.class,
      OutboxOrderingMode.class,
      // Core records — org.streamrune.core.projection (9)
      CheckpointTarget.class,
      FieldEquals.class,
      PartitionPage.class,
      ProjectionBatching.class,
      ProjectionDeadLetterEntry.class,
      ProjectionIndex.class,
      StreamPartition.class,
      Window.class,
      WindowResult.class,
      // Core records — org.streamrune.core.saga (3)
      SagaCommand.class,
      SagaId.class,
      SagaOrigin.class,
      // Core records — org.streamrune.core.subscription (2)
      SubscriptionConfig.class,
      SubscriptionHealth.class,
      // Core enums — org.streamrune.core.subscription (3)
      SubscriptionHealth.Status.class,
      SubscriptionLifecycleState.class,
      LeaseRole.class,
      StartPosition.class,
      // Top-level core enums/records the exhaustive scan demands; the
      // ProjectionDeliveryMode @ProjectionConfig declares joins them (8)
      LockMode.class,
      GdprAction.class,
      LateDataPolicy.class,
      ProjectionErrorClass.class,
      ProjectionErrorStrategy.class,
      ProjectionDeliveryMode.class,
      LoadedSaga.class,
      SagaStatus.class,
      // Top-level core enums/records of the tracing seam (3)
      SpanKind.class,
      SpanLink.class,
      TracingArea.class,
      // Top-level core records and enum of the backend SPI (4). Configuration an integration builds
      // and hands to a backend; StreamRune never serializes them. Registered because the exhaustive
      // scan in NativeReflectionTypes demands every top-level public core record and enum and
      // deliberately has no opt-out list.
      AppendMode.class,
      BackendContext.class,
      EventStoreOptions.class,
      OutboxOptions.class,
    })
public final class StreamRuneReflectionConfig {

  /** Creates the holder of the reflection registrations. It has nothing to configure. */
  public StreamRuneReflectionConfig() {}
}
