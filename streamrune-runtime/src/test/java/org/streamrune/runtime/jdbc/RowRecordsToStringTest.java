package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.Version;

/** The records of stored rows identify the row and never show the JSON it holds. */
class RowRecordsToStringTest {

  private static final String SECRET = "{\"email\":\"ada@example.com\"}";

  @Test
  void anEventRow() {
    assertThat(new EventAppendSupport.EventRow(3, "Order\nPlaced", SECRET, SECRET, 2))
        .hasToString("EventRow[version=3, eventType=OrderPlaced, schemaVersion=2]");
  }

  @Test
  void aSnapshotPayload() {
    assertThat(new EventAppendSupport.SnapshotPayload("OrderState", SECRET))
        .hasToString("SnapshotPayload[stateType=OrderState]");
  }

  @Test
  void aRawEventRow() {
    assertThat(
            new EventReadPath.RawEventRow(7, "order", "o-1", 3, "Order\nPlaced", SECRET, SECRET, 2))
        .hasToString(
            "RawEventRow[globalOffset=7, stream=order:o-1, version=3, eventType=OrderPlaced,"
                + " schemaVersion=2]");
  }

  @Test
  void aStoredSnapshot() {
    assertThat(new EventReadPath.StoredSnapshot(true, SECRET, String.class, new Version(3), -1, 4))
        .hasToString(
            "StoredSnapshot[stored=true, stateClass=java.lang.String, version="
                + new Version(3)
                + ", migrateFromVersion=-1, purgeGeneration=4]");
    assertThat(EventReadPath.StoredSnapshot.NONE.toString()).contains("stateClass=null");
  }

  @Test
  void aStoredSagaRow() {
    var at = Instant.parse("2026-01-01T00:00:00Z");
    assertThat(
            new SagaRows.StoredRow(
                SECRET,
                SagaStatus.FAULTED,
                5,
                at,
                4L,
                at.plusSeconds(1),
                new EventId("evt\n-1"),
                true,
                SagaStatus.RUNNING,
                false,
                9L,
                8L,
                at.plusSeconds(2)))
        .hasToString(
            "StoredRow[status=FAULTED, version=5, updatedAt=2026-01-01T00:00:00Z,"
                + " episodeVersion=4, episodeClaimedAt=2026-01-01T00:00:01Z, episodeCause=evt -1,"
                + " genesisApplied=true, preFaultStatus=RUNNING, deadLetterPending=false,"
                + " lastAppliedOffset=9, lastReplayedOffset=8,"
                + " deadlineFrom=2026-01-01T00:00:02Z]");
  }
}
