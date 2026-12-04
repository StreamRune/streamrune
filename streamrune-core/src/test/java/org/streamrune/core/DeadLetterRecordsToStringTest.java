package org.streamrune.core;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.TraceId;
import org.streamrune.core.types.UserId;

/**
 * The dead-letter and audit records name what failed and show neither what it holds nor the text of
 * the failure: an object a caller logs, or a web framework cannot serialize, is rendered by its
 * {@code toString()}.
 */
class DeadLetterRecordsToStringTest {

  private static final String SECRET = "ada@example.com";
  private static final Instant AT = Instant.parse("2026-01-01T00:00:00Z");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("o-1"));

  @Test
  void aPublishRequestShowsNoPayloadNoErrorTextNoUserAndNoKey() {
    var request =
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"email\":\"" + SECRET + "\"}",
            "com.example.Place\nOrder",
            CommandId.of("cmd-1"),
            STREAM,
            "java.lang.IllegalStateException",
            "refused " + SECRET,
            3,
            AT,
            CorrelationId.of("corr-1"),
            UserId.of(SECRET),
            TraceId.of("0af7651916cd43dd8448eb211c80319c"),
            IdempotencyKey.of("order|" + SECRET));

    assertThat(request.toString())
        .doesNotContain(SECRET)
        .isEqualTo(
            "DeadLetterPublishRequest[commandId=cmd-1, commandType=com.example.Place Order,"
                + " streamId=order:o-1, errorType=java.lang.IllegalStateException, attempts=3,"
                + " timestamp=2026-01-01T00:00:00Z, correlationId=corr-1,"
                + " traceId=0af7651916cd43dd8448eb211c80319c]");
  }

  @Test
  void anEntryShowsNoPayloadNoErrorTextNoUserAndNoKey() {
    var entry =
        new DeadLetterQueue.DeadLetterEntry(
            CommandId.of("cmd-1"),
            "com.example.Place\nOrder",
            "{\"email\":\"" + SECRET + "\"}",
            STREAM,
            "java.lang.IllegalStateException",
            "refused " + SECRET,
            3,
            AT,
            AT.plusSeconds(1),
            2,
            AT.plusSeconds(2),
            CorrelationId.of("corr-1"),
            UserId.of(SECRET),
            TraceId.of("0af7651916cd43dd8448eb211c80319c"),
            IdempotencyKey.of("order|" + SECRET));

    assertThat(entry.toString())
        .doesNotContain(SECRET)
        .isEqualTo(
            "DeadLetterEntry[commandId=cmd-1, commandType=com.example.Place Order,"
                + " streamId=order:o-1, errorType=java.lang.IllegalStateException, attempts=3,"
                + " firstAttemptAt=2026-01-01T00:00:00Z, publishedAt=2026-01-01T00:00:01Z,"
                + " dlqAttempts=2, lastAttemptAt=2026-01-01T00:00:02Z, correlationId=corr-1,"
                + " traceId=0af7651916cd43dd8448eb211c80319c]");
  }

  @Test
  void absentPartsAreRenderedAsNull() {
    var request =
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{}", "T", CommandId.of("cmd-1"), null, "E", null, 0, AT, null, null, null, null);
    var entry =
        new DeadLetterQueue.DeadLetterEntry(
            CommandId.of("cmd-1"),
            "T",
            "{}",
            null,
            "E",
            null,
            0,
            AT,
            AT,
            0,
            null,
            null,
            null,
            null,
            null);

    assertThat(request.toString())
        .contains("streamId=null")
        .contains("correlationId=null")
        .contains("traceId=null");
    assertThat(entry.toString())
        .contains("streamId=null")
        .contains("lastAttemptAt=null")
        .contains("correlationId=null")
        .contains("traceId=null");
  }

  @Test
  void aSagaEntryShowsNoErrorText() {
    var entry =
        new SagaDeadLetterStore.SagaDeadLetterEntry(
            SagaId.of("saga-1"),
            SagaType.of("Fulfillment"),
            GlobalOffset.of(7),
            new EventType("Order\nPlaced"),
            "java.lang.IllegalStateException",
            "refused " + SECRET,
            AT,
            AT.plusSeconds(1),
            AT.plusSeconds(2),
            SagaId.of("saga-2"));

    assertThat(entry)
        .hasToString(
            "SagaDeadLetterEntry[sagaId=saga-1, sagaType=Fulfillment, eventOffset="
                + GlobalOffset.of(7)
                + ", eventType=Order Placed, errorType=java.lang.IllegalStateException,"
                + " faultedAt=2026-01-01T00:00:00Z, firstFaultedAt=2026-01-01T00:00:01Z,"
                + " firstReplayStartedAt=2026-01-01T00:00:02Z, targetSagaId=saga-2]");
  }

  @Test
  void aProjectionEntryShowsNoErrorText() {
    var entry =
        new ProjectionDeadLetterEntry(
            ProjectionName.of("orders"),
            GlobalOffset.of(7),
            GlobalOffset.of(9),
            3,
            "java.lang.Illegal\nStateException",
            "refused " + SECRET,
            2,
            AT);

    assertThat(entry)
        .hasToString(
            "ProjectionDeadLetterEntry[projectionName=orders, fromOffset="
                + GlobalOffset.of(7)
                + ", toOffset="
                + GlobalOffset.of(9)
                + ", batchSize=3, errorType=java.lang.Illegal StateException, attempts=2,"
                + " failedAt=2026-01-01T00:00:00Z]");
  }

  @Test
  void anAuditEntryShowsNoErrorText() {
    var entry =
        new AuditEntry(
            CommandId.of("cmd-1"),
            "Place\nOrder",
            AggregateType.of("order"),
            AggregateId.of("o-1"),
            UserId.of("user-1"),
            AT,
            AuditOutcome.FAILURE,
            "refused " + SECRET,
            0,
            CorrelationId.of("corr-1"));

    assertThat(entry)
        .hasToString(
            "AuditEntry[commandId=cmd-1, commandType=Place Order, aggregateType=order,"
                + " aggregateId=o-1, userId=user-1, occurredAt=2026-01-01T00:00:00Z,"
                + " outcome=FAILURE, eventCount=0, correlationId=corr-1]");
  }
}
