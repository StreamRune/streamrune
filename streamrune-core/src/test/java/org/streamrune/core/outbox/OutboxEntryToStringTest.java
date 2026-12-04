package org.streamrune.core.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;

/** An outbox entry's rendering identifies the message and shows nothing it holds. */
class OutboxEntryToStringTest {

  private static final String SECRET = "ada@example.com";
  private static final Instant AT = Instant.parse("2026-01-01T00:00:00Z");

  @Test
  void theRenderingShowsNoPayloadNoErrorTextAndNoSkipText() {
    var entry =
        new OutboxEntry(
            OutboxEntryId.of("e-1"),
            "{\"email\":\"" + SECRET + "\"}",
            "Order\nPlaced",
            StreamId.of(AggregateType.of("order"), AggregateId.of("o-1")),
            OutboxStatus.SKIPPED,
            2,
            "refused " + SECRET,
            AT,
            AT.plusSeconds(1),
            AT.plusSeconds(2),
            new OutboxEntry.SkipRecord(AT.plusSeconds(3), SECRET, "asked by " + SECRET),
            SpanLink.NONE);

    assertThat(entry.toString())
        .doesNotContain(SECRET)
        .isEqualTo(
            "OutboxEntry[id=e-1, payloadType=Order Placed, streamId=order:o-1, status=SKIPPED,"
                + " attempts=2, createdAt=2026-01-01T00:00:00Z, processedAt=2026-01-01T00:00:01Z,"
                + " nextRetryAt=2026-01-01T00:00:02Z,"
                + " skip=SkipRecord[skippedAt=2026-01-01T00:00:03Z], traceLink="
                + SpanLink.NONE
                + "]");
  }

  @Test
  void absentPartsAreRenderedAsNull() {
    assertThat(OutboxEntry.pending(OutboxEntryId.of("e-1"), "{}", "T").toString())
        .contains("streamId=null", "processedAt=null", "nextRetryAt=null", "skip=null");
  }
}
