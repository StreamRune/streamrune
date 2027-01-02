package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.streamrune.test.EventStoreContract.A;
import static org.streamrune.test.EventStoreContract.B;
import static org.streamrune.test.EventStoreContract.ORDER;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.PartitionPage;
import org.streamrune.core.projection.StreamPartition;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * What {@link EventStore#readGlobalStream(GlobalOffset, int, StreamPartition)} promises, for a
 * store that keeps the default of the interface and for one that has a read of its own:
 *
 * <ul>
 *   <li>The partitions of one count together hold every event once, each event in the partition
 *       {@link StreamPartition} names for its stream, in the order of the global stream.
 *   <li>A page holds at most {@code maxCount} events, all of the partition and all in ({@code
 *       afterOffset}, {@code scannedTo}]. No event of the partition at or below {@code scannedTo}
 *       is missing from it, and none becomes readable there later, also while appends run.
 *   <li>A reader that goes on from {@code scannedTo} comes to a page that is {@code drained}, also
 *       in a partition with no event at all. An empty page on the way there is not {@code drained}.
 *   <li>{@code scannedTo} never lies before {@code afterOffset}.
 *   <li>{@code maxCount} {@code 0} reads nothing and reports nothing scanned; a negative one and a
 *       {@code null} argument are refused.
 * </ul>
 *
 * <p>It stands beside {@link EventStoreContract}, which does not ask for it. To run it on a store
 * of your own, extend it and implement {@link #newStore(EventStoreContract.Setup)} as for that
 * suite. The shipped stores run it as a nested class of their {@code EventStoreContract} tests.
 */
public abstract class PartitionedReadContract {

  /** For a subclass that supplies the store under test through the hook. */
  protected PartitionedReadContract() {}

  /**
   * A new store over empty storage, built with {@code setup}, as {@link
   * EventStoreContract#newStore(EventStoreContract.Setup)} describes.
   *
   * @param setup the registry, crypto engine, upcasters and migrations of the store
   * @return the store
   */
  protected abstract EventStore newStore(EventStoreContract.Setup setup);

  /** Counts that are no power of two among them: a wrong remainder can hide behind those. */
  private static final int[] COUNTS = {1, 2, 3, 5, 6, 7, 8, 12, 63};

  private EventStore store;

  @BeforeEach
  void freshStore() {
    store = newStore(EventStoreContract.Setup.defaults());
  }

  private static StreamId stream(int i) {
    return StreamId.of(ORDER, AggregateId.of("partitioned-" + i));
  }

  /** Two rounds over {@code streams} streams, so that the events of one stream lie apart. */
  private void fill(int streams) {
    for (int round = 0; round < 2; round++) {
      for (int i = 0; i < streams; i++) {
        store.append(
            stream(i), EventStoreContract.events(stream(i), round + 1L, 1), new Version(round));
      }
    }
  }

  private List<EventEnvelope> all() {
    return store.readGlobalStream(GlobalOffset.initial(), Integer.MAX_VALUE);
  }

  private static List<Long> offsets(List<EventEnvelope> events) {
    return events.stream().map(e -> e.globalOffset().value()).toList();
  }

  /** Reads on until a page is drained and {@code ended} holds, checking every page on its own. */
  private List<EventEnvelope> walk(StreamPartition partition, int maxCount, BooleanSupplier ended) {
    List<EventEnvelope> read = new ArrayList<>();
    GlobalOffset after = GlobalOffset.initial();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (true) {
      if (System.nanoTime() > deadline) {
        fail("partition " + partition + " did not come to its end, at " + after);
      }
      boolean last = ended.getAsBoolean();
      PartitionPage page = store.readGlobalStream(after, maxCount, partition);
      assertTrue(page.events().size() <= maxCount, "at most maxCount events");
      long from = after.value();
      for (EventEnvelope event : page.events()) {
        assertTrue(partition.contains(event.streamId()), event.streamId() + " in " + partition);
        assertTrue(event.globalOffset().value() > from, "in ascending order, after " + from);
        from = event.globalOffset().value();
      }
      assertTrue(page.scannedTo().value() >= from, "scannedTo covers every returned event");
      assertTrue(
          page.drained() || page.scannedTo().value() > after.value(),
          "a page that is not drained moves the reader on, at " + after);
      read.addAll(page.events());
      after = page.scannedTo();
      if (page.drained() && last) {
        return read;
      }
    }
  }

  /** The partitions of every count hold each event once, where Java says it belongs. */
  @Test
  public void thePartitionsOfACountHoldEveryEventOnce() {
    fill(60);
    List<EventEnvelope> all = all();
    for (int count : COUNTS) {
      for (int index = 0; index < count; index++) {
        var partition = new StreamPartition(count, index);
        assertEquals(
            offsets(all.stream().filter(e -> partition.contains(e.streamId())).toList()),
            offsets(walk(partition, 7, () -> true)),
            partition.toString());
      }
    }
  }

  /** The events of a partition read back as the whole stream returns them. */
  @Test
  public void anEventReadsBackAsInTheWholeStream() {
    fill(3);

    assertEquals(all(), walk(new StreamPartition(1, 0), 2, () -> true));
  }

  /** No event of the partition at or below {@code scannedTo} is missing from the page. */
  @Test
  public void aPageHoldsEveryEventOfItsPartitionUpToScannedTo() {
    fill(40);
    List<EventEnvelope> all = all();
    for (int maxCount : new int[] {1, 3, 1000}) {
      for (long after = 0; after <= all.size(); after += 9) {
        long from = after;
        var partition = new StreamPartition(5, 2);
        PartitionPage page = store.readGlobalStream(GlobalOffset.of(after), maxCount, partition);
        assertEquals(
            offsets(
                all.stream()
                    .filter(e -> partition.contains(e.streamId()))
                    .filter(e -> e.globalOffset().value() > from)
                    .filter(e -> e.globalOffset().value() <= page.scannedTo().value())
                    .toList()),
            offsets(page.events()),
            "after " + after + ", at most " + maxCount + " events");
      }
    }
  }

  /** A partition with no event of its own is read to the end of the stream, and not before it. */
  @Test
  public void aPartitionWithoutEventsIsReadToTheEndOfTheStream() {
    for (long version = 0; version < 50; version++) {
      store.append(A, EventStoreContract.events(A, version + 1, 1), new Version(version));
    }
    GlobalOffset end = all().getLast().globalOffset();
    var empty = new StreamPartition(2, 1 - StreamPartition.bucketOf(A) % 2);

    GlobalOffset after = GlobalOffset.initial();
    PartitionPage page = store.readGlobalStream(after, 1, empty);
    while (!page.drained()) {
      assertEquals(List.of(), page.events());
      assertTrue(page.scannedTo().value() > after.value(), "moves on from " + after);
      after = page.scannedTo();
      page = store.readGlobalStream(after, 1, empty);
    }

    assertEquals(List.of(), page.events());
    assertEquals(end, page.scannedTo());
  }

  /** An empty store is drained at once. */
  @Test
  public void anEmptyStoreIsDrained() {
    PartitionPage page =
        store.readGlobalStream(GlobalOffset.initial(), 10, new StreamPartition(4, 3));

    assertEquals(List.of(), page.events());
    assertEquals(GlobalOffset.initial(), page.scannedTo());
    assertTrue(page.drained());
  }

  /** A reader beyond the last event is not sent back. */
  @Test
  public void aReadPastTheLastEventStaysWhereItIs() {
    fill(5);
    GlobalOffset beyond = GlobalOffset.of(all().getLast().globalOffset().value() + 100);

    PartitionPage page = store.readGlobalStream(beyond, 10, new StreamPartition(1, 0));

    assertEquals(List.of(), page.events());
    assertEquals(beyond, page.scannedTo());
    assertTrue(page.drained());
  }

  /** {@code maxCount} {@code 0} reads nothing, so it says nothing of the events ahead. */
  @Test
  public void aReadOfNoEventsReportsNothingScanned() {
    fill(5);

    PartitionPage page = store.readGlobalStream(GlobalOffset.of(2), 0, new StreamPartition(1, 0));

    assertEquals(List.of(), page.events());
    assertEquals(GlobalOffset.of(2), page.scannedTo());
    assertFalse(page.drained());
  }

  /** A negative {@code maxCount} and a {@code null} argument are refused. */
  @Test
  public void refusesANegativeMaxCountAndNullArguments() {
    var partition = new StreamPartition(2, 0);

    assertThrows(
        IllegalArgumentException.class,
        () -> store.readGlobalStream(GlobalOffset.initial(), -1, partition));
    assertThrows(NullPointerException.class, () -> store.readGlobalStream(null, 10, partition));
    assertThrows(
        NullPointerException.class, () -> store.readGlobalStream(GlobalOffset.initial(), 10, null));
  }

  /** The events of one stream come in version order, whatever lies between them. */
  @Test
  public void theEventsOfAStreamKeepTheirOrder() {
    fill(30);
    store.append(B, EventStoreContract.events(B, 1, 3), Version.initial());

    List<EventEnvelope> read =
        walk(new StreamPartition(3, StreamPartition.bucketOf(B) % 3), 2, () -> true);

    assertEquals(
        List.of(1L, 2L, 3L),
        read.stream().filter(e -> e.streamId().equals(B)).map(e -> e.version().value()).toList());
  }

  /**
   * One reader per partition follows the stream while four writers append. Together they read every
   * event once: an event that became readable at or below a {@code scannedTo} would be missing.
   *
   * @throws Exception if an append or a read fails
   */
  @Test
  public void readersThatFollowRunningAppendsMissNothing() throws Exception {
    int writers = 4;
    int appendsEach = 40;
    int count = 3;
    var start = new CountDownLatch(1);
    var written = new CountDownLatch(writers);
    ExecutorService pool = Executors.newFixedThreadPool(writers + count);
    try {
      List<Future<?>> done = new ArrayList<>();
      for (int w = 0; w < writers; w++) {
        int writer = w;
        done.add(
            pool.submit(
                () -> {
                  start.await();
                  try {
                    for (int i = 0; i < appendsEach; i++) {
                      StreamId stream = stream(writer * appendsEach + i);
                      store.append(
                          stream, EventStoreContract.events(stream, 1, 2), Version.initial());
                    }
                  } finally {
                    written.countDown();
                  }
                  return null;
                }));
      }
      List<Future<List<EventEnvelope>>> readers = new ArrayList<>();
      for (int index = 0; index < count; index++) {
        var partition = new StreamPartition(count, index);
        readers.add(
            pool.submit(
                () -> {
                  start.await();
                  return walk(partition, 5, () -> written.getCount() == 0);
                }));
      }
      start.countDown();
      for (var writer : done) {
        writer.get(60, TimeUnit.SECONDS);
      }
      List<Long> read = new ArrayList<>();
      for (var reader : readers) {
        read.addAll(offsets(reader.get(90, TimeUnit.SECONDS)));
      }

      assertEquals(writers * appendsEach * 2, read.size());
      assertEquals(offsets(all()), read.stream().sorted().toList());
    } finally {
      WorkerPools.stop(pool);
    }
  }
}
