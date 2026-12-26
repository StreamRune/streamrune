package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Nested;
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

  /** JSON the PostgreSQL and SQLite queues cannot store is refused here too. */
  @Test
  void aJsonPayloadJsonbRefusesIsRefusedAndNothingIsStored() {
    var queue = new InMemoryDeadLetterQueue();
    for (String payload : List.of("{\"id\":\"\\u0000\"}", "[1E+200000]", "[\"\\ud83d\"]")) {
      var refused =
          assertThrows(
              UnstorableValueException.class, () -> queue.publish(request(payload)), payload);
      assertTrue(refused.getMessage().startsWith("Failed to publish to dead letter queue: c-1: "));
    }
    assertEquals(List.of(), queue.all());

    queue.publish(request("null"));
    assertEquals(1, queue.all().size());
  }

  /** The message the PostgreSQL and SQLite queues give, on every Jackson version. */
  @Test
  void aPropertyNameWithAnEscapedHalfOfASurrogatePairIsRefusedByItsPlace() {
    var queue = new InMemoryDeadLetterQueue();
    var refused =
        assertThrows(
            UnstorableValueException.class, () -> queue.publish(request("{\"\\ude00\":1}")));
    assertEquals(
        "Failed to publish to dead letter queue: c-1: the property name at the root holds half of"
            + " a surrogate pair written as an escape, which PostgreSQL's jsonb cannot store",
        refused.getMessage());
    assertEquals(List.of(), queue.all());
  }

  /** The databases refuse such text; a placeholder in a test says nothing about storage. */
  @Test
  void textThatIsNotJsonIsStoredAsItIs() {
    for (String payload : List.of("payload", "", "{", "\"\\u0000\" and more")) {
      var queue = new InMemoryDeadLetterQueue();
      queue.publish(request(payload));
      assertEquals(payload, queue.all().getFirst().commandPayload());
    }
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

  /** {@link DeadLetterQueueValueContract} on the same queue. */
  @Nested
  class StoredValues extends DeadLetterQueueValueContract {
    @Override
    protected DeadLetterQueue newQueue() {
      return InMemoryDeadLetterQueueContractTest.this.newQueue();
    }
  }
}
