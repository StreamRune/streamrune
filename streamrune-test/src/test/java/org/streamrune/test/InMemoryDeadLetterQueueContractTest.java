package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterQueue.DeadLetterPublishRequest;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.types.CommandId;

class InMemoryDeadLetterQueueContractTest extends DeadLetterQueueContract {
  @Override
  protected DeadLetterQueue newQueue() {
    return new InMemoryDeadLetterQueue();
  }

  @Override
  protected int retentionDeleteBatchSize() {
    return InMemoryRetention.DELETE_BATCH_SIZE;
  }

  /** What the {@code jsonb} column of the PostgreSQL queue refuses is refused here too. */
  @Test
  void aPayloadJsonbRefusesIsRefusedAndNothingIsStored() {
    var queue = new InMemoryDeadLetterQueue();
    for (String payload :
        List.of("payload", "", "{\"id\":\"\\u0000\"}", "[1E+200000]", "[\"\\ud83d\"]")) {
      var refused =
          assertThrows(
              UnstorableValueException.class, () -> queue.publish(request(payload)), payload);
      assertTrue(refused.getMessage().startsWith("Failed to publish to dead letter queue: c-1: "));
    }
    assertEquals(List.of(), queue.all());

    queue.publish(request("null"));
    assertEquals(1, queue.all().size());
  }

  private static DeadLetterPublishRequest request(String payload) {
    return new DeadLetterPublishRequest(
        payload,
        "Note",
        CommandId.of("c-1"),
        null,
        "E",
        "boom",
        1,
        Instant.parse("2026-01-01T00:00:00Z"),
        null,
        null,
        null,
        null);
  }
}
