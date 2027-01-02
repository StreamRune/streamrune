package org.streamrune.core.projection;

import java.util.List;
import java.util.Objects;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.types.GlobalOffset;

/**
 * The events of one partition after an offset, and how far the store looked: the result of {@link
 * org.streamrune.core.EventStore#readGlobalStream(GlobalOffset, int, StreamPartition)}.
 *
 * <p>A page can be empty although the partition has events further on. A reader goes on from {@code
 * scannedTo}, not from its last event, and is at the end only on a page that is {@code drained}.
 *
 * @param events the events, ordered by global offset; never null, stored as an immutable copy
 * @param scannedTo the offset up to which every event of the partition was returned; the next read
 *     starts after it
 * @param drained whether the read came to the end of the global stream
 */
public record PartitionPage(List<EventEnvelope> events, GlobalOffset scannedTo, boolean drained) {

  /** Checks that the events and the offset are present, and copies the events. */
  public PartitionPage {
    events = List.copyOf(Objects.requireNonNull(events, "events is required"));
    Objects.requireNonNull(scannedTo, "scannedTo is required");
  }
}
