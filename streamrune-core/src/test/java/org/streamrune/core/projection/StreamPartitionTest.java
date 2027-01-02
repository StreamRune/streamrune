package org.streamrune.core.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;

class StreamPartitionTest {

  /**
   * The function is frozen: another bucket for a stream moves it to another partition, whose reader
   * may already be past its events. The buckets were computed with Python's {@code hashlib}.
   */
  @ParameterizedTest
  @CsvSource(
      textBlock =
          """
          Order,    1,                                    272437168
          Order,    2,                                    220645932
          order,    1,                                    1220372871
          Customer, 6f9619ff-8b86-d011-b42d-00c04fc964ff, 88666148
          a,        b:c,                                  820905208
          Invoice,  \u010D. 2027/15,                      1500822312
          Invoice,  \uD83D\uDCE6-7,                       1022242259
          """)
  void theBucketOfAStreamIsFrozen(String type, String id, int bucket) {
    assertEquals(
        bucket,
        StreamPartition.bucketOf(StreamId.of(new AggregateType(type), new AggregateId(id))));
  }

  @Test
  void theBucketOfTheLongestIdIsFrozen() {
    assertEquals(
        1144933443,
        StreamPartition.bucketOf(
            StreamId.of(new AggregateType("x"), new AggregateId("y".repeat(255)))));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 7, 8, 63, StreamPartition.MAX_COUNT})
  void everyStreamIsInExactlyOnePartition(int count) {
    for (int i = 0; i < 500; i++) {
      StreamId stream = StreamId.of(new AggregateType("Order"), new AggregateId("order-" + i));
      assertEquals(
          1,
          IntStream.range(0, count)
              .filter(index -> new StreamPartition(count, index).contains(stream))
              .count());
      assertTrue(
          new StreamPartition(count, StreamPartition.bucketOf(stream) % count).contains(stream));
    }
  }

  @Test
  void refusesACountOrAnIndexOutOfRange() {
    assertThrows(IllegalArgumentException.class, () -> new StreamPartition(0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new StreamPartition(StreamPartition.MAX_COUNT + 1, 0));
    assertThrows(IllegalArgumentException.class, () -> new StreamPartition(4, -1));
    assertThrows(IllegalArgumentException.class, () -> new StreamPartition(4, 4));
  }

  @Test
  void refusesANullStream() {
    assertThrows(NullPointerException.class, () -> StreamPartition.bucketOf(null));
    assertThrows(NullPointerException.class, () -> new StreamPartition(1, 0).contains(null));
  }
}
