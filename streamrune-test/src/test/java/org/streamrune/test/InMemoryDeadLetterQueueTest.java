package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.StopSignal;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.TraceId;
import org.streamrune.core.types.UserId;

class InMemoryDeadLetterQueueTest {

  private static final AggregateType TYPE = AggregateType.of("order");

  InMemoryDeadLetterQueue dlq;

  @BeforeEach
  void setUp() {
    dlq = new InMemoryDeadLetterQueue();
  }

  private DeadLetterQueue.DeadLetterPublishRequest request(String id, String type) {
    return new DeadLetterQueue.DeadLetterPublishRequest(
        "{}",
        type,
        CommandId.of(id),
        StreamId.of(TYPE, AggregateId.of("s1")),
        "Err",
        "msg",
        1,
        Instant.now(),
        null,
        null,
        null,
        null);
  }

  /**
   * A retry runner that counts an attempt while an operator discards other entries loses none of
   * the entries that stay, brings no discarded one back and gets no exception.
   */
  @Test
  void updateAttemptsWhileOtherEntriesAreDiscarded_losesNoEntry() throws Exception {
    CommandId retried = CommandId.of("retried");
    CommandId neighbour = CommandId.of("neighbour");
    for (int round = 0; round < 200; round++) {
      dlq = new InMemoryDeadLetterQueue();
      int discarded = 200;
      for (int i = 0; i < discarded; i++) {
        dlq.publish(request("discarded-" + i, "CreateOrder"));
      }
      dlq.publish(request(retried.value(), "CreateOrder"));
      dlq.publish(request(neighbour.value(), "CreateOrder"));
      var start = new CountDownLatch(1);
      var done = new AtomicBoolean();
      try (var executor = Executors.newFixedThreadPool(2)) {
        var retries =
            executor.submit(
                () -> {
                  start.await();
                  for (int attempt = 1; !done.get(); attempt++) {
                    dlq.updateAttempts(retried, attempt, Instant.EPOCH);
                  }
                  return null;
                });
        var discards =
            executor.submit(
                () -> {
                  start.await();
                  try {
                    for (int i = 0; i < discarded; i++) {
                      dlq.discard(CommandId.of("discarded-" + i));
                    }
                  } finally {
                    done.set(true);
                  }
                  return null;
                });
        start.countDown();
        discards.get(30, TimeUnit.SECONDS);
        retries.get(30, TimeUnit.SECONDS);
      }
      assertEquals(
          List.of(retried, neighbour),
          dlq.all().stream().map(DeadLetterQueue.DeadLetterEntry::commandId).toList());
    }
  }

  /** The same while the retention sweep deletes the old entries. */
  @Test
  void updateAttemptsWhileOldEntriesAreSwept_losesNoEntry() throws Exception {
    CommandId retried = CommandId.of("retried");
    CommandId neighbour = CommandId.of("neighbour");
    Instant cutoff = Instant.parse("2026-01-01T00:00:00Z");
    try (var executor = Executors.newSingleThreadExecutor()) {
      for (int round = 0; round < 3000; round++) {
        var clock = MutableClock.startingAt(cutoff.minusSeconds(1));
        var queue = new InMemoryDeadLetterQueue(clock);
        queue.publish(request("old-1", "CreateOrder"));
        queue.publish(request("old-2", "CreateOrder"));
        clock.advance(Duration.ofSeconds(1));
        queue.publish(request(retried.value(), "CreateOrder"));
        queue.publish(request(neighbour.value(), "CreateOrder"));
        var running = new CountDownLatch(1);
        var done = new AtomicBoolean();
        var retries =
            executor.submit(
                () -> {
                  for (int attempt = 1; !done.get(); attempt++) {
                    queue.updateAttempts(retried, attempt, cutoff);
                    running.countDown();
                  }
                });
        assertTrue(running.await(30, TimeUnit.SECONDS), "the retries run");
        int deleted = queue.deleteOlderThan(cutoff, StopSignal.NEVER);
        done.set(true);
        retries.get(30, TimeUnit.SECONDS);

        assertEquals(2, deleted);
        assertEquals(
            List.of(retried, neighbour),
            queue.all().stream().map(DeadLetterQueue.DeadLetterEntry::commandId).toList());
      }
    }
  }

  @Test
  void publishAndReadRoundTrip() {
    dlq.publish(request("cmd-1", "CreateOrder"));
    var entries = dlq.read(10);
    assertEquals(1, entries.size());
    assertEquals("CreateOrder", entries.getFirst().commandType());
  }

  @Test
  void readReturnsNewestFirst() {
    dlq.publish(request("cmd-1", "First"));
    dlq.publish(request("cmd-2", "Second"));
    var entries = dlq.read(10);
    assertEquals("Second", entries.getFirst().commandType());
    assertEquals("First", entries.get(1).commandType());
  }

  @Test
  void readRespectsLimit() {
    for (int i = 0; i < 5; i++) {
      dlq.publish(request("cmd-" + i, "Cmd"));
    }
    assertEquals(3, dlq.read(3).size());
  }

  @Test
  void discardRemovesEntry() {
    var cmdId = CommandId.of("cmd-1");
    dlq.publish(request("cmd-1", "Cmd"));
    dlq.discard(cmdId);
    assertTrue(dlq.read(10).isEmpty());
  }

  @Test
  void updateAttemptsPersists() {
    dlq.publish(request("cmd-1", "Cmd"));
    Instant retryTime = Instant.parse("2026-03-01T12:00:00Z");
    dlq.updateAttempts(CommandId.of("cmd-1"), 2, retryTime);

    var entry = dlq.read(10).getFirst();
    assertEquals(2, entry.dlqAttempts());
    assertEquals(retryTime, entry.lastAttemptAt());
  }

  @Test
  void publishCarriesRequestContextAndUpdateAttemptsPreservesIt() {
    dlq.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{}",
            "Cmd",
            CommandId.of("cmd-ctx"),
            StreamId.of(TYPE, AggregateId.of("s1")),
            "Err",
            "msg",
            1,
            Instant.now(),
            CorrelationId.of("corr-1"),
            UserId.of("user-1"),
            TraceId.of("trace-1"),
            null));

    var published = dlq.read(10).getFirst();
    assertEquals("corr-1", published.correlationId().value());
    assertEquals("user-1", published.userId().value());
    assertEquals("trace-1", published.traceId().value());

    // updateAttempts must not drop the persisted context when rewriting the entry.
    dlq.updateAttempts(CommandId.of("cmd-ctx"), 2, Instant.now());
    var afterUpdate = dlq.read(10).getFirst();
    assertEquals(2, afterUpdate.dlqAttempts());
    assertEquals("corr-1", afterUpdate.correlationId().value());
    assertEquals("user-1", afterUpdate.userId().value());
    assertEquals("trace-1", afterUpdate.traceId().value());
  }

  @Test
  void findByIdempotencyKeyReturnsTheEntriesStoredUnderTheKey_oldestFirst() {
    MutableClock clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
    var queue = new InMemoryDeadLetterQueue(clock);
    queue.publish(keyedRequest("cmd-a", "k-1"));
    clock.advance(Duration.ofSeconds(1));
    queue.publish(keyedRequest("cmd-other", "k-2"));
    queue.publish(request("cmd-unkeyed", "Cmd"));
    clock.advance(Duration.ofSeconds(1));
    queue.publish(keyedRequest("cmd-b", "k-1", "s2"));

    assertEquals(
        java.util.List.of(CommandId.of("cmd-a"), CommandId.of("cmd-b")),
        queue.findByIdempotencyKey(IdempotencyKey.of("k-1")).stream()
            .map(DeadLetterQueue.DeadLetterEntry::commandId)
            .toList());
    assertTrue(queue.findByIdempotencyKey(IdempotencyKey.of("k-none")).isEmpty());
    assertThrows(IllegalArgumentException.class, () -> queue.findByIdempotencyKey(null));
  }

  @Test
  void aKeyedRequestForACommandHeldUnderTheKey_storesNothing_butAnotherCommandUnderItIsStored() {
    var queue = new InMemoryDeadLetterQueue();
    queue.publish(keyedRequest("cmd-first", "k-1"));

    queue.publish(keyedRequest("cmd-again", "k-1"));
    queue.publish(keyedRequest("cmd-other-stream", "k-1", "s2"));
    queue.publish(request("cmd-unkeyed-1", "Keyed"));
    queue.publish(request("cmd-unkeyed-2", "Keyed"));

    assertEquals(
        java.util.Set.of(
            CommandId.of("cmd-first"),
            CommandId.of("cmd-other-stream"),
            CommandId.of("cmd-unkeyed-1"),
            CommandId.of("cmd-unkeyed-2")),
        queue.all().stream()
            .map(DeadLetterQueue.DeadLetterEntry::commandId)
            .collect(java.util.stream.Collectors.toSet()));
  }

  private DeadLetterQueue.DeadLetterPublishRequest keyedRequest(String id, String key) {
    return keyedRequest(id, key, "s1");
  }

  private DeadLetterQueue.DeadLetterPublishRequest keyedRequest(
      String id, String key, String stream) {
    return new DeadLetterQueue.DeadLetterPublishRequest(
        "{}",
        "Keyed",
        CommandId.of(id),
        StreamId.of(TYPE, AggregateId.of(stream)),
        "Err",
        "msg",
        1,
        Instant.now(),
        null,
        null,
        null,
        IdempotencyKey.of(key));
  }

  @Test
  void readRetryableExcludesExhaustedEntries() {
    dlq.publish(request("cmd-1", "Eligible"));
    dlq.publish(request("cmd-2", "Exhausted"));
    dlq.updateAttempts(CommandId.of("cmd-2"), 3, Instant.now());

    var retryable = dlq.readRetryable(3, 10, true, null);
    assertEquals(1, retryable.size());
    assertEquals("Eligible", retryable.getFirst().commandType());
  }

  @Test
  void readRetryableWithoutUnkeyedReturnsOnlyKeyedEntries() {
    dlq.publish(request("cmd-unkeyed", "Unkeyed"));
    dlq.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{}",
            "Keyed",
            CommandId.of("cmd-keyed"),
            StreamId.of(TYPE, AggregateId.of("s1")),
            "Err",
            "msg",
            1,
            Instant.now(),
            null,
            null,
            null,
            IdempotencyKey.of("k-1")));

    var keyedOnly = dlq.readRetryable(3, 10, false, null);
    assertEquals(1, keyedOnly.size());
    assertEquals("Keyed", keyedOnly.getFirst().commandType());
    assertEquals(2, dlq.readRetryable(3, 10, true, null).size());
  }

  @Test
  void countAwaitingOperatorCountsUnkeyedAndOldKeyedEntriesButNotExhaustedOnes() {
    Instant now = Instant.now();
    dlq.publish(request("u-1", "Unkeyed"));
    dlq.publish(request("u-exhausted", "Unkeyed"));
    dlq.updateAttempts(CommandId.of("u-exhausted"), 5, now);
    for (String[] row : new String[][] {{"k-old", "8"}, {"k-fresh", "0"}}) {
      dlq.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              "{}",
              "Keyed",
              CommandId.of(row[0]),
              StreamId.of(TYPE, AggregateId.of("s1")),
              "Err",
              "msg",
              1,
              now.minus(Duration.ofDays(Long.parseLong(row[1]))),
              null,
              null,
              null,
              IdempotencyKey.of(row[0])));
    }
    Instant cutoff = now.minus(Duration.ofDays(7));

    assertEquals(2, dlq.countAwaitingOperator(5, true, cutoff));
    assertEquals(1, dlq.countAwaitingOperator(5, true, null));
    assertEquals(1, dlq.countAwaitingOperator(5, false, cutoff));
    assertEquals(0, dlq.countAwaitingOperator(5, false, null));
  }

  @Test
  void readRetryableWithACutoffLeavesOutOldKeyedEntriesButNotUnkeyedOnes() {
    Instant now = Instant.now();
    dlq.publish(request("unkeyed-old", "UnkeyedOld"));
    for (String[] row : new String[][] {{"k-old", "8"}, {"k-edge", "7"}, {"k-fresh", "0"}}) {
      dlq.publish(
          new DeadLetterQueue.DeadLetterPublishRequest(
              "{}",
              row[0],
              CommandId.of(row[0]),
              StreamId.of(TYPE, AggregateId.of("s1")),
              "Err",
              "msg",
              1,
              now.minus(Duration.ofDays(Long.parseLong(row[1]))),
              null,
              null,
              null,
              IdempotencyKey.of(row[0])));
    }
    Instant cutoff = now.minus(Duration.ofDays(7));

    var types =
        dlq.readRetryable(5, 10, true, cutoff).stream()
            .map(DeadLetterQueue.DeadLetterEntry::commandType)
            .toList();
    assertFalse(types.contains("k-old"), "a keyed entry before the cutoff is left out");
    assertTrue(types.contains("k-edge"), "the cutoff itself is included");
    assertTrue(types.contains("k-fresh"));
    assertTrue(types.contains("UnkeyedOld"), "the cutoff does not apply to unkeyed entries");
    assertEquals(4, dlq.readRetryable(5, 10, true, null).size());
  }

  @Test
  void readRetryableOrdersOldestFirst() {
    dlq.publish(request("cmd-1", "First"));
    dlq.publish(request("cmd-2", "Second"));

    var retryable = dlq.readRetryable(5, 10, true, null);
    assertEquals("First", retryable.getFirst().commandType());
    assertEquals("Second", retryable.get(1).commandType());
  }

  @Test
  void readRetryableRespectsLimit() {
    for (int i = 0; i < 5; i++) {
      dlq.publish(request("cmd-" + i, "Cmd"));
    }
    assertEquals(3, dlq.readRetryable(5, 3, true, null).size());
  }

  @Test
  void readRetryableDoesNotClaimSoASecondSequentialPollReturnsTheSameEntry() {
    // Documented divergence: PostgresDeadLetterQueue uses FOR UPDATE SKIP LOCKED, a
    // transaction-scoped lock released on commit — NOT a persistent claim. So in both production
    // and this double a sequential second readRetryable returns the same entry. Deduplication
    // across retry cycles is driven by dlqAttempts gating (and discard), not by claiming.
    dlq.publish(request("cmd-1", "Eligible"));

    assertEquals(
        1, dlq.readRetryable(3, 10, true, null).size(), "first poll returns the eligible entry");
    assertEquals(
        1,
        dlq.readRetryable(3, 10, true, null).size(),
        "a second sequential poll returns it again — readRetryable does not claim");

    // Bumping dlqAttempts to the limit is what removes it from the retryable set.
    dlq.updateAttempts(CommandId.of("cmd-1"), 3, Instant.now());
    assertTrue(
        dlq.readRetryable(3, 10, true, null).isEmpty(),
        "exhausted entry drops out of the retryable set via dlqAttempts gating");
  }

  @Test
  void allReturnsAllEntries() {
    dlq.publish(request("cmd-1", "A"));
    dlq.publish(request("cmd-2", "B"));
    assertEquals(2, dlq.all().size());
  }

  @Test
  void constructorRejectsNullClock() {
    assertThrows(NullPointerException.class, () -> new InMemoryDeadLetterQueue(null));
  }

  @Test
  void deleteOlderThanRemovesStrictlyOlderEntriesAndReturnsCount() {
    var clock = MutableClock.startingAt(Instant.parse("2026-06-21T00:00:00Z"));
    var q = new InMemoryDeadLetterQueue(clock);

    q.publish(request("cmd-old", "Old")); // published_at = 2026-06-21T00:00:00Z
    clock.advance(Duration.ofDays(2));
    q.publish(request("cmd-fresh", "Fresh")); // published_at = 2026-06-23T00:00:00Z

    Instant cutoff = Instant.parse("2026-06-22T00:00:00Z");
    int deleted = q.deleteOlderThan(cutoff, StopSignal.NEVER);

    assertEquals(1, deleted);
    var remaining = q.all();
    assertEquals(1, remaining.size());
    assertEquals("Fresh", remaining.getFirst().commandType());
  }

  @Test
  void deleteOlderThanKeepsEntriesExactlyAtCutoff() {
    var clock = MutableClock.startingAt(Instant.parse("2026-06-21T00:00:00Z"));
    var q = new InMemoryDeadLetterQueue(clock);
    q.publish(request("cmd-at-cutoff", "AtCutoff"));

    int deleted = q.deleteOlderThan(Instant.parse("2026-06-21T00:00:00Z"), StopSignal.NEVER);

    assertEquals(0, deleted, "strictly-before semantics: entry at cutoff must be retained");
    assertEquals(1, q.all().size());
  }

  @Test
  void deleteOlderThanWithNoEligibleEntriesReturnsZero() {
    dlq.publish(request("cmd-1", "Cmd"));
    int deleted = dlq.deleteOlderThan(Instant.EPOCH, StopSignal.NEVER);
    assertEquals(0, deleted);
    assertEquals(1, dlq.all().size());
  }

  @Test
  void publishedAtIsStampedFromTheInjectedClock() {
    var clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
    var q = new InMemoryDeadLetterQueue(clock);
    q.publish(request("cmd-1", "First"));
    clock.advance(Duration.ofSeconds(1));
    q.publish(request("cmd-2", "Second"));

    var entries = q.read(10); // newest first
    assertEquals("Second", entries.getFirst().commandType());
    assertEquals(Instant.parse("2026-01-01T00:00:01Z"), entries.getFirst().publishedAt());
    assertEquals("First", entries.get(1).commandType());
    assertEquals(Instant.parse("2026-01-01T00:00:00Z"), entries.get(1).publishedAt());
  }
}
