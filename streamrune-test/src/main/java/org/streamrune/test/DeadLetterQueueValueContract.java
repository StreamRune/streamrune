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

/**
 * What a {@link DeadLetterQueue} does with a payload that PostgreSQL's {@code jsonb} refuses,
 * beside {@link DeadLetterQueueContract}: every queue refuses it, with the same exception. A
 * command that a test dead-letters in memory is then one that production can dead-letter too.
 *
 * <p>To run it on a queue of your own, extend it and implement {@link #newQueue} as for {@link
 * DeadLetterQueueContract}. The shipped queues run it as a nested class of their {@code
 * DeadLetterQueueContract} tests.
 */
public abstract class DeadLetterQueueValueContract {

  /** For a subclass that supplies the queue under test through the hook. */
  protected DeadLetterQueueValueContract() {}

  /**
   * A fresh, empty queue.
   *
   * @return the queue
   */
  protected abstract DeadLetterQueue newQueue();

  /**
   * A JSON payload with U+0000, with a number beyond {@code numeric} or with half of a surrogate
   * pair written as an escape is refused with {@link UnstorableValueException}, and the queue stays
   * empty. The message names the command and not the value.
   */
  @Test
  public void aPayloadJsonbRefusesIsRefusedAndNothingIsStored() {
    DeadLetterQueue queue = newQueue();

    for (String payload :
        List.of(
            "{\"a\":\"secret\\u0000\"}",
            "{\"\\u0000\":1}",
            "{\"a\":1E+200000}",
            "{\"a\":\"\\ud83d\"}",
            "{\"\\ude00\":1}")) {
      var refused =
          assertThrows(
              UnstorableValueException.class, () -> queue.publish(request(payload)), payload);
      assertTrue(refused.getMessage().contains("c-1"), refused.getMessage());
      assertTrue(!refused.getMessage().contains("secret"), refused.getMessage());
    }

    assertTrue(queue.read(10).isEmpty(), "nothing is stored");
  }

  /** A whole surrogate pair, an escaped backslash and a large number are stored. */
  @Test
  public void aPayloadJsonbTakesIsStored() {
    DeadLetterQueue queue = newQueue();

    queue.publish(request("{\"a\":\"\\ud83d\\ude00\",\"b\":\"\\\\u0000\",\"c\":1E+1000}"));

    assertEquals(1, queue.read(10).size());
  }

  private static DeadLetterPublishRequest request(String payload) {
    return new DeadLetterPublishRequest(
        payload,
        "Note",
        CommandId.of("c-1"),
        null,
        "java.lang.IllegalStateException",
        "boom",
        1,
        Instant.parse("2026-01-01T00:00:00Z"),
        null,
        null,
        null,
        null);
  }
}
