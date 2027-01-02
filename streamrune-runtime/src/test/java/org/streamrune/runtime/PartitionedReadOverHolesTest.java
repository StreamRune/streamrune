package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.projection.PartitionPage;
import org.streamrune.core.projection.StreamPartition;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * The default {@link EventStore#readGlobalStream(GlobalOffset, int, StreamPartition)} over a store
 * whose pages stop at a hole in the offsets: a short page is not taken for the end of the stream.
 */
class PartitionedReadOverHolesTest {

  @Test
  void theReadersOfAllPartitionsTogetherReadPastEveryHole() {
    List<EventEnvelope> stored = new ArrayList<>();
    for (long offset : new long[] {2, 3, 7, 8, 9, 20, 41}) {
      stored.add(envelope(offset));
    }
    EventStore store = new ContiguityTruncatingEventStore(stored);

    List<Long> read = new ArrayList<>();
    for (int index = 0; index < 3; index++) {
      GlobalOffset after = GlobalOffset.initial();
      PartitionPage page;
      do {
        page = store.readGlobalStream(after, 10, new StreamPartition(3, index));
        page.events().forEach(event -> read.add(event.globalOffset().value()));
        after = page.scannedTo();
      } while (!page.drained());
      assertEquals(GlobalOffset.of(41), after);
    }

    assertEquals(List.of(2L, 3L, 7L, 8L, 9L, 20L, 41L), read.stream().sorted().toList());
  }

  private record TestEvent() implements DomainEvent {}

  private static EventEnvelope envelope(long offset) {
    return new EventEnvelope(
        GlobalOffset.of(offset),
        StreamId.of(AggregateType.of("order"), AggregateId.of("order-" + offset)),
        new Version(1),
        new EventType("TestEvent"),
        new TestEvent(),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("holes"),
            null,
            null,
            Instant.EPOCH));
  }
}
